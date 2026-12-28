//! Text to syntax tree: one `SELECT`, nothing a model cannot hold, and the one
//! table it reads. Names and types are checked later, against the source.

use std::path::Path;

use sqlparser::ast::{
    BinaryOperator, CaseWhen, CastKind, CeilFloorKind, Cte, CteAsMaterialized, DataType,
    DateTimeField, Distinct, ExactNumberInfo, Expr, Function, FunctionArg, FunctionArgExpr,
    FunctionArgumentList, FunctionArguments, GroupByExpr, Ident, Interval, LimitClause, LockType,
    NamedWindowDefinition, NamedWindowExpr, ObjectName, ObjectNamePart, OrderByKind, Query, Select,
    SelectFlavor, SelectItem, SelectItemQualifiedWildcardKind, SetExpr, SetOperator, Spanned,
    Statement, TableAlias, TableFactor, TableWithJoins, TimezoneInfo, UnaryOperator, Value,
    ValueWithSpan, WildcardAdditionalOptions, WindowFrameBound, WindowSpec, WindowType, With,
};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::keywords::Keyword;
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::{Location, Span, Token, TokenWithSpan, Tokenizer};

use super::ModelProblem;
use super::expr::{MAX_DEPTH, too_deep};
use crate::change::ValueKind;
use crate::config::TableName;

/// A model's syntax tree and the table it reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Parsed {
    pub query: Box<Query>,
    pub table: TableName,
    /// Where the table is first named.
    pub line: usize,
    /// The database written before the table's name, if any.
    pub database: Option<String>,
}

/// Every problem of `sql`, in line order, or its tree. Templating, a lexical
/// error, or a syntax error stops at the first.
pub(super) fn parse(path: &Path, sql: &str) -> Result<Parsed, Vec<ModelProblem>> {
    read(sql).map_err(|mut problems| {
        problems.sort_by_key(|(line, _)| *line);
        problems
            .into_iter()
            .map(|(line, message)| ModelProblem {
                path: path.to_path_buf(),
                line,
                message,
            })
            .collect()
    })
}

/// A problem's line and message.
pub(super) type Found = (usize, String);

fn read(sql: &str) -> Result<Parsed, Vec<Found>> {
    if let Some((at, mark)) = ["{{", "{%"]
        .iter()
        .filter_map(|mark| sql.find(mark).map(|at| (at, *mark)))
        .min()
    {
        let line = 1 + sql[..at].matches('\n').count();
        return Err(vec![(
            line,
            format!(
                "`{mark}` is templating, and slip-stream reads compiled SQL: for dbt, the files in target/compiled"
            ),
        )]);
    }
    let dialect = PostgreSqlDialect {};
    let tokens = Tokenizer::new(&dialect, sql)
        .tokenize_with_location()
        .map_err(|error| {
            let line = error.location.line as usize;
            vec![(line, format!("syntax error: {}", error.message))]
        })?;
    let tokens = split_operators(tokens);
    let mut reader = Reader::new(sql, &tokens);
    if let Some(found) = reader.number_with_a_tail() {
        return Err(vec![found]);
    }

    // sqlparser reads `==` as `=`, which Postgres does not have.
    for token in tokens.iter().filter(|t| t.token == Token::DoubleEq) {
        let line = token.span.start.line as usize;
        reader.unsupported(line, "the operator `==`");
    }

    let rewritten = reader.rewrite_misread_words();
    // After a rewrite the parser's message could quote words the file does not
    // hold, so the words already reported stand for it.
    let respelled = rewritten != tokens;
    let failed = |reader: &mut Reader<'_>, found: Found| {
        if respelled {
            std::mem::take(&mut reader.problems)
        } else {
            vec![found]
        }
    };
    let mut parser = Parser::new(&dialect).with_tokens_with_locations(rewritten);
    let statement = parser.parse_statement().map_err(|error| {
        let found = reader.syntax_error(error);
        failed(&mut reader, found)
    })?;
    let mut ended = false;
    while parser.consume_token(&Token::SemiColon) {
        ended = true;
    }
    let next = parser.peek_token();
    if next.token != Token::EOF {
        let line = next.span.start.line as usize;
        if !ended {
            let message = format!("syntax error: Expected: end of statement, found: {next}");
            return Err(failed(&mut reader, (line, message)));
        }
        reader.report(
            line,
            "a model is one SELECT; a second statement starts here".into(),
        );
    }
    match &statement {
        Statement::Query(query) => reader.query(query, 0),
        _ => reader.not_a_select(),
    }
    reader.finish(statement)
}

/// Ends an operator where Postgres does: it cannot end in `+` or `-` unless it
/// holds one of ``~!@#^&|`?%``. sqlparser reads `>-1` as an operator `>-`.
fn split_operators(tokens: Vec<TokenWithSpan>) -> Vec<TokenWithSpan> {
    let mut split = Vec::with_capacity(tokens.len());
    for token in tokens {
        let Token::CustomBinaryOperator(written) = &token.token else {
            split.push(token);
            continue;
        };
        // Postgres starts a comment there, so what follows is not an operand:
        // the operator stays whole and is refused.
        if written.contains("--") || written.contains("/*") {
            split.push(token);
            continue;
        }
        let mut operator = written.as_str();
        let mut signs = Vec::new();
        while operator.len() > 1
            && !operator.contains(['~', '!', '@', '#', '^', '&', '|', '`', '?', '%'])
        {
            let sign = match operator.as_bytes().last() {
                Some(b'+') => Token::Plus,
                Some(b'-') => Token::Minus,
                _ => break,
            };
            signs.push(sign);
            operator = &operator[..operator.len() - 1];
        }
        if signs.is_empty() {
            split.push(token);
            continue;
        }
        let rest = match operator {
            "=" => Token::Eq,
            "<>" => Token::Neq,
            "<" => Token::Lt,
            ">" => Token::Gt,
            "<=" => Token::LtEq,
            ">=" => Token::GtEq,
            "+" => Token::Plus,
            "-" => Token::Minus,
            "*" => Token::Mul,
            "/" => Token::Div,
            other => Token::CustomBinaryOperator(other.into()),
        };
        // An operator is ASCII on one line, so a byte is a column.
        let start = token.span.start;
        let mut column = start.column + operator.len() as u64;
        let mut at = Location::new(start.line, column);
        split.push(TokenWithSpan::new(rest, Span::new(start, at)));
        for sign in signs.into_iter().rev() {
            column += 1;
            let end = Location::new(start.line, column);
            split.push(TokenWithSpan::new(sign, Span::new(at, end)));
            at = end;
        }
    }
    split
}

/// Walks one statement, collecting its problems and the tables it names.
struct Reader<'a> {
    sql: &'a str,
    tokens: &'a [TokenWithSpan],
    problems: Vec<Found>,
    /// Every table named, with the database before it and its line.
    tables: Vec<(TableName, Option<String>, usize)>,
    /// A join or a comma has been reported, which says enough about tables.
    joined: bool,
    /// The CTEs in scope where the walk is.
    ctes: Vec<String>,
    /// An expression nests too deep to be worked with.
    too_deep: bool,
}

impl<'a> Reader<'a> {
    fn new(sql: &'a str, tokens: &'a [TokenWithSpan]) -> Self {
        Reader {
            sql,
            tokens,
            problems: Vec::new(),
            tables: Vec::new(),
            joined: false,
            ctes: Vec::new(),
            too_deep: false,
        }
    }

    fn report(&mut self, line: usize, message: String) {
        let found = (line, message);
        if !self.problems.contains(&found) {
            self.problems.push(found);
        }
    }

    fn unsupported(&mut self, line: usize, what: impl std::fmt::Display) {
        self.report(line, format!("{what} is not supported in a model"));
    }

    fn join(&mut self, line: usize) {
        self.joined = true;
        self.report(
            line,
            "a model reads one table; joins are not supported yet".into(),
        );
    }

    /// Refuses a number that only some versions read.
    fn number(&mut self, line: usize, written: &str) {
        self.unsupported(line, format_args!("the number `{written}`"));
    }

    fn finish(mut self, statement: Statement) -> Result<Parsed, Vec<Found>> {
        // Stable, so the first use of a line's tables stays first.
        self.tables.sort_by_key(|(_, _, line)| *line);
        let mut database: Option<String> = None;
        let mut second = None;
        for (table, its_database, line) in &self.tables {
            let elsewhere = matches!((&database, its_database), (Some(a), Some(b)) if a != b);
            if *table != self.tables[0].0 || elsewhere {
                second.get_or_insert(*line);
            }
            database = database.or_else(|| its_database.clone());
        }
        if let Some(line) = second
            && !self.joined
        {
            self.join(line);
        }
        match (statement, self.tables.first()) {
            (Statement::Query(query), Some((table, _, line))) if self.problems.is_empty() => {
                Ok(Parsed {
                    query,
                    table: table.clone(),
                    line: *line,
                    database,
                })
            }
            (statement, _) => {
                // Every `SELECT` has a `FROM` or is reported, so this is only
                // a guard against a tree the walk did not foresee.
                if self.problems.is_empty() {
                    self.report(1, NO_TABLE.into());
                }
                if self.too_deep {
                    // Dropping it could take more stack than there is. The run
                    // ends with this problem.
                    std::mem::forget(statement);
                }
                Err(self.problems)
            }
        }
    }

    fn syntax_error(&self, error: ParserError) -> Found {
        let text = match error {
            ParserError::TokenizerError(text) | ParserError::ParserError(text) => text,
            ParserError::RecursionLimitExceeded => "recursion limit exceeded".into(),
        };
        // sqlparser ends a message with its position, except at the end of the
        // file.
        let (message, line) = match text.rsplit_once(" at Line: ") {
            Some((message, position)) => {
                let line = position.split(',').next().and_then(|n| n.parse().ok());
                (message, line)
            }
            None => (text.as_str(), None),
        };
        let line = line.unwrap_or_else(|| {
            let last = self
                .tokens
                .iter()
                .rfind(|t| !matches!(t.token, Token::Whitespace(_)));
            last.map_or(1, |t| t.span.start.line as usize)
        });
        (line, format!("syntax error: {message}"))
    }

    /// The first word of a statement that is not a query.
    fn not_a_select(&mut self) {
        let first = self.tokens.iter().find_map(|t| match &t.token {
            Token::Word(word) => Some((word.value.to_ascii_uppercase(), t.span.start.line)),
            _ => None,
        });
        if let Some((word, line)) = first {
            self.report_not_a_select(line as usize, &word);
        }
    }

    fn report_not_a_select(&mut self, line: usize, keyword: &str) {
        self.report(line, format!("a model is a SELECT, not `{keyword}`"));
    }

    /// Postgres refuses `0o7x`, and reads `0b101` as one number. sqlparser
    /// reads either as a number and an alias, so this looks before it parses.
    fn number_with_a_tail(&self) -> Option<Found> {
        self.tokens.windows(2).find_map(|pair| {
            let number = match &pair[0].token {
                Token::Number(..) => true,
                Token::HexStringLiteral(_) => is_prefixed_hex(self.written(pair[0].span)),
                _ => false,
            };
            let tail = matches!(&pair[1].token, Token::Word(w) if w.keyword == Keyword::NoKeyword && w.quote_style.is_none());
            (number && tail).then(|| {
                let written = self.written(Span::new(pair[0].span.start, pair[1].span.end));
                (
                    pair[0].span.start.line as usize,
                    format!("the number `{written}` is not supported in a model"),
                )
            })
        })
    }

    /// The tokens to parse, without the words that Postgres reserves and
    /// sqlparser would read as names. They are refused here:
    /// - `isnull` becomes `IS NULL`. Unquoted it is the operator, except after
    ///   `AS` or a `.`, and before a `(`, where it is left to be refused as a
    ///   function.
    /// - `symmetric` or `asymmetric` after `BETWEEN` is left out. In
    ///   `between symmetric -3 and 1` it would be a column, minus 3.
    fn rewrite_misread_words(&mut self) -> Vec<TokenWithSpan> {
        let mut rewritten = Vec::with_capacity(self.tokens.len());
        let mut names_follow = false;
        // The line of a `BETWEEN` that nothing has followed yet.
        let mut between = None;
        for (index, token) in self.tokens.iter().enumerate() {
            let call = || {
                let next = self.tokens[index + 1..]
                    .iter()
                    .find(|t| !matches!(t.token, Token::Whitespace(_)));
                next.is_some_and(|t| t.token == Token::LParen)
            };
            match &token.token {
                Token::Word(word)
                    if !names_follow
                        && word.quote_style.is_none()
                        && word.value.eq_ignore_ascii_case("isnull")
                        && !call() =>
                {
                    let line = token.span.start.line as usize;
                    self.unsupported(line, format_args!("the operator `{}`", word.value));
                    for word in ["IS", "NULL"] {
                        let word = Token::make_keyword(word);
                        rewritten.push(TokenWithSpan::new(word, token.span));
                    }
                }
                Token::Word(word)
                    if word.quote_style.is_none()
                        && ["symmetric", "asymmetric"]
                            .contains(&word.value.to_ascii_lowercase().as_str())
                        && let Some(line) = between =>
                {
                    let word = word.value.to_ascii_uppercase();
                    self.unsupported(line, format_args!("BETWEEN {word}"));
                }
                _ => rewritten.push(token.clone()),
            }
            between = match &token.token {
                Token::Whitespace(_) => between,
                Token::Word(word) if word.keyword == Keyword::BETWEEN => {
                    Some(token.span.start.line as usize)
                }
                _ => None,
            };
            names_follow = match &token.token {
                Token::Whitespace(_) => names_follow,
                Token::Word(word) => word.keyword == Keyword::AS,
                other => *other == Token::Period,
            };
        }
        rewritten
    }

    /// The file's text from `span`'s start to its end.
    fn written(&self, span: Span) -> &'a str {
        let offset = |at: Location| {
            let line_start: usize = self
                .sql
                .split_inclusive('\n')
                .take(at.line.saturating_sub(1) as usize)
                .map(str::len)
                .sum();
            let rest = &self.sql[line_start..];
            let column = at.column.saturating_sub(1) as usize;
            line_start
                + rest
                    .char_indices()
                    .nth(column)
                    .map_or(rest.len(), |(i, _)| i)
        };
        &self.sql[offset(span.start)..offset(span.end)]
    }

    /// The index of the token that starts at `at`.
    fn token_at(&self, at: Location) -> Option<usize> {
        self.tokens
            .binary_search_by_key(&(at.line, at.column), |t| {
                (t.span.start.line, t.span.start.column)
            })
            .ok()
    }

    fn line_at(&self, index: usize) -> usize {
        self.tokens
            .get(index)
            .map_or(1, |t| t.span.start.line as usize)
    }

    /// The line of the first `keyword` from the token at `from` on, for the
    /// constructs the tree gives no position. A keyword inside parentheses that
    /// open after `from` belongs to something else, unless `inside` is set.
    fn keyword_line(&self, from: usize, keyword: Keyword, inside: bool) -> usize {
        let (mut depth, mut lowest) = (0i32, 0i32);
        for token in self.tokens.iter().skip(from) {
            match &token.token {
                Token::LParen => depth += 1,
                Token::RParen => {
                    depth -= 1;
                    lowest = lowest.min(depth);
                }
                Token::Word(word) if word.keyword == keyword && (inside || depth <= lowest) => {
                    return token.span.start.line as usize;
                }
                _ => {}
            }
        }
        self.line_at(from)
    }

    /// The line of the last string literal that reads `text`.
    fn string_line(&self, text: &str) -> usize {
        self.tokens
            .iter()
            .rfind(|t| matches!(&t.token, Token::SingleQuotedString(s) if s == text))
            .map_or(1, |t| t.span.start.line as usize)
    }

    /// An identifier as Postgres reads it. Reports one it would not take, or
    /// would cut.
    fn name(&mut self, ident: &Ident) -> String {
        let line = match ident.span.start.line {
            // sqlparser gives an alias written as a string no position.
            0 => self.string_line(&ident.value),
            line => line as usize,
        };
        // sqlparser takes a string for an alias; Postgres does not, and would
        // join it to a string on the line before.
        if !matches!(ident.quote_style, None | Some('"')) {
            self.report(
                line,
                format!("syntax error: Expected: an identifier, found: {ident}"),
            );
        }
        let name = name_of(ident);
        if name.len() > 63 {
            self.report(
                line,
                format!("the name `{name}` is longer than 63 bytes, where Postgres cuts names"),
            );
        }
        name
    }

    fn alias(&mut self, alias: &TableAlias) -> String {
        let TableAlias {
            explicit: _,
            name,
            columns,
            at,
        } = alias;
        for column in columns {
            self.name(&column.name);
            if column.data_type.is_some() {
                self.unsupported(column.name.span.start.line as usize, "a column type");
            }
        }
        if let Some(at) = at {
            self.unsupported(at.span.start.line as usize, "AT");
        }
        self.name(name)
    }

    /// Walks `query`, which starts at or after the token at `start`.
    fn query(&mut self, query: &Query, start: usize) {
        let Query {
            with,
            body,
            order_by,
            limit_clause,
            fetch,
            locks,
            for_clause,
            settings,
            format_clause,
            pipe_operators,
        } = query;
        let in_scope = self.ctes.len();
        if let Some(With {
            with_token: _,
            recursive,
            cte_tables,
        }) = with
        {
            if *recursive {
                let line = self.keyword_line(start, Keyword::RECURSIVE, true);
                self.unsupported(line, "WITH RECURSIVE");
            }
            for cte in cte_tables {
                self.cte(cte, *recursive);
            }
        }
        // Where the clauses after the body are looked for.
        let anchor = first_select(body)
            .and_then(|select| self.token_at(select.select_token.0.span.start))
            .unwrap_or(start);
        self.body(body, anchor);
        self.ctes.truncate(in_scope);

        if let Some(order_by) = order_by {
            let line = self.keyword_line(anchor, Keyword::ORDER, false);
            self.unsupported(line, "ORDER BY");
            if let OrderByKind::Expressions(items) = &order_by.kind {
                for item in items {
                    self.expr(&item.expr, line);
                }
            }
        }
        if let Some(clause) = limit_clause {
            let (limit, offset) = match clause {
                LimitClause::LimitOffset {
                    limit,
                    offset,
                    limit_by,
                } => {
                    if !limit_by.is_empty() {
                        let line = self.keyword_line(anchor, Keyword::LIMIT, false);
                        self.unsupported(line, "LIMIT BY");
                    }
                    (limit.as_ref(), offset.as_ref().map(|offset| &offset.value))
                }
                LimitClause::OffsetCommaLimit { offset, limit } => (Some(limit), Some(offset)),
            };
            // `LIMIT ALL` means no limit. sqlparser gives no clause for it, so it
            // does not come here, and is accepted.
            if limit.is_some() || offset.is_none() {
                let line = self.keyword_line(anchor, Keyword::LIMIT, false);
                self.unsupported(line, "LIMIT");
                limit.into_iter().for_each(|e| self.expr(e, line));
            }
            if let Some(offset) = offset {
                let line = self.keyword_line(anchor, Keyword::OFFSET, false);
                self.unsupported(line, "OFFSET");
                self.expr(offset, line);
            }
        }
        if fetch.is_some() {
            let line = self.keyword_line(anchor, Keyword::FETCH, false);
            self.unsupported(line, "FETCH");
        }
        for lock in locks {
            let line = self.keyword_line(anchor, Keyword::FOR, false);
            match lock.lock_type {
                LockType::Update => self.unsupported(line, "FOR UPDATE"),
                LockType::Share => self.unsupported(line, "FOR SHARE"),
            }
        }
        let others = [
            (for_clause.is_some(), Keyword::FOR, "FOR"),
            (settings.is_some(), Keyword::SETTINGS, "SETTINGS"),
            (format_clause.is_some(), Keyword::FORMAT, "FORMAT"),
            (!pipe_operators.is_empty(), Keyword::NoKeyword, "|>"),
        ];
        for (present, keyword, what) in others {
            if present {
                let line = self.keyword_line(anchor, keyword, false);
                self.unsupported(line, what);
            }
        }
    }

    fn cte(&mut self, cte: &Cte, recursive: bool) {
        let Cte {
            alias,
            query,
            from,
            materialized,
            closing_paren_token: _,
        } = cte;
        let name = self.alias(alias);
        let line = alias.name.span.start.line as usize;
        // Whether Postgres materializes a CTE changes no row it gives.
        match materialized {
            None | Some(CteAsMaterialized::Materialized | CteAsMaterialized::NotMaterialized) => {}
        }
        if from.is_some() {
            self.unsupported(line, "FROM after a CTE");
        }
        // A CTE sees itself only in `WITH RECURSIVE`, which is refused; this
        // keeps its own name from counting as a table there.
        if recursive {
            self.ctes.push(name.clone());
        }
        let start = self.token_at(alias.name.span.start).unwrap_or(0);
        self.query(query, start);
        self.ctes.push(name);
    }

    /// The `SELECT`s of a query's body, from left to right.
    fn body(&mut self, body: &SetExpr, anchor: usize) {
        let mut rest = vec![body];
        while let Some(body) = rest.pop() {
            match body {
                SetExpr::Select(select) => self.select(select),
                SetExpr::Query(query) => self.query(query, anchor),
                SetExpr::SetOperation {
                    left,
                    op,
                    set_quantifier: _,
                    right,
                } => {
                    let (keyword, what) = match op {
                        SetOperator::Union => (Keyword::UNION, "UNION"),
                        SetOperator::Except => (Keyword::EXCEPT, "EXCEPT"),
                        SetOperator::Intersect => (Keyword::INTERSECT, "INTERSECT"),
                        SetOperator::Minus => (Keyword::MINUS, "MINUS"),
                    };
                    let line = self.keyword_line(anchor, keyword, false);
                    self.unsupported(line, what);
                    rest.push(right);
                    rest.push(left);
                }
                SetExpr::Values(values) => {
                    let line = self.keyword_line(anchor, Keyword::VALUES, true);
                    self.unsupported(line, "VALUES");
                    for row in &values.rows {
                        row.content.iter().for_each(|e| self.expr(e, line));
                    }
                }
                SetExpr::Insert(_) => self.dml(anchor, Keyword::INSERT, "INSERT"),
                SetExpr::Update(_) => self.dml(anchor, Keyword::UPDATE, "UPDATE"),
                SetExpr::Delete(_) => self.dml(anchor, Keyword::DELETE, "DELETE"),
                SetExpr::Merge(_) => self.dml(anchor, Keyword::MERGE, "MERGE"),
                SetExpr::Table(_) => self.dml(anchor, Keyword::TABLE, "TABLE"),
            }
        }
    }

    fn dml(&mut self, from: usize, keyword: Keyword, name: &str) {
        let line = self.keyword_line(from, keyword, true);
        self.report_not_a_select(line, name);
    }

    fn select(&mut self, select: &Select) {
        let Select {
            select_token,
            // Postgres reads a hint as a comment.
            optimizer_hints: _,
            distinct,
            select_modifiers,
            top,
            top_before_distinct: _,
            projection,
            exclude,
            into,
            from,
            lateral_views,
            prewhere,
            selection,
            connect_by,
            group_by,
            cluster_by,
            distribute_by,
            sort_by,
            having,
            named_window,
            qualify,
            window_before_qualify: _,
            value_table_mode,
            flavor,
        } = select;
        let start = select_token.0.span.start;
        let line = start.line as usize;
        let at = self.token_at(start).unwrap_or(0);

        match distinct {
            None | Some(Distinct::All) => {}
            Some(Distinct::Distinct | Distinct::On(_)) => {
                let line = self.keyword_line(at, Keyword::DISTINCT, false);
                self.unsupported(line, "DISTINCT");
            }
        }
        match flavor {
            SelectFlavor::Standard => {}
            SelectFlavor::FromFirst | SelectFlavor::FromFirstNoSelect => {
                self.unsupported(line, "FROM before SELECT");
            }
        }
        let group_by = match group_by {
            GroupByExpr::Expressions(by, modifiers) if by.is_empty() && modifiers.is_empty() => {
                None
            }
            GroupByExpr::Expressions(by, _) => Some(by.as_slice()),
            GroupByExpr::All(_) => Some(&[][..]),
        };
        let clauses = [
            (group_by.is_some(), Keyword::GROUP, "GROUP BY"),
            (having.is_some(), Keyword::HAVING, "HAVING"),
            (!named_window.is_empty(), Keyword::WINDOW, "WINDOW"),
            (qualify.is_some(), Keyword::QUALIFY, "QUALIFY"),
            (into.is_some(), Keyword::INTO, "SELECT INTO"),
            (top.is_some(), Keyword::TOP, "TOP"),
            (exclude.is_some(), Keyword::EXCLUDE, "EXCLUDE"),
            (!lateral_views.is_empty(), Keyword::LATERAL, "LATERAL"),
            (prewhere.is_some(), Keyword::PREWHERE, "PREWHERE"),
            (!connect_by.is_empty(), Keyword::CONNECT, "CONNECT BY"),
            (!cluster_by.is_empty(), Keyword::CLUSTER, "CLUSTER BY"),
            (
                !distribute_by.is_empty(),
                Keyword::DISTRIBUTE,
                "DISTRIBUTE BY",
            ),
            (!sort_by.is_empty(), Keyword::SORT, "SORT BY"),
            (value_table_mode.is_some(), Keyword::AS, "SELECT AS"),
            (
                select_modifiers.as_ref().is_some_and(|m| m.is_any_set()),
                Keyword::SELECT,
                "a SELECT modifier",
            ),
        ];
        for (present, keyword, what) in clauses {
            if present {
                let line = self.keyword_line(at, keyword, false);
                self.unsupported(line, what);
            }
        }
        for expr in group_by.unwrap_or_default().iter().chain(having) {
            self.expr(expr, line);
        }
        if let Some(Distinct::On(on)) = distinct {
            for expr in on {
                self.expr(expr, line);
            }
        }
        for NamedWindowDefinition(_, window) in named_window {
            if let NamedWindowExpr::WindowSpec(window) = window {
                for expr in window_parts(window) {
                    self.expr(expr, line);
                }
            }
        }

        self.outputs(projection, line);
        match from.as_slice() {
            [] => self.report(line, NO_TABLE.into()),
            [first, rest @ ..] => {
                self.joined_table(first, at, line);
                for next in rest {
                    self.join(self.factor_line(&next.relation, line));
                    self.joined_table(next, at, line);
                }
            }
        }
        if let Some(condition) = selection {
            self.expr(condition, line);
        }
    }

    /// Walks the output list and checks the names it gives.
    fn outputs(&mut self, projection: &[SelectItem], select_line: usize) {
        let mut names: Vec<String> = Vec::new();
        for item in projection {
            let (name, line) = match item {
                SelectItem::UnnamedExpr(expr) => {
                    self.expr(expr, select_line);
                    let line = line_of(expr, select_line);
                    let name = match unnest(expr) {
                        Expr::Identifier(ident) => Some(ident),
                        Expr::CompoundIdentifier(parts) => parts.last(),
                        _ => None,
                    };
                    let Some(name) = name else {
                        self.report(
                            line,
                            format!("`{expr}` needs a name: write `{expr} AS <name>`"),
                        );
                        continue;
                    };
                    // Already checked, as part of the expression.
                    (self.name(name), line)
                }
                SelectItem::ExprWithAlias { expr, alias } => {
                    self.expr(expr, select_line);
                    (self.name(alias), alias.span.start.line as usize)
                }
                SelectItem::ExprWithAliases { expr, aliases: _ } => {
                    self.expr(expr, select_line);
                    self.unsupported(line_of(expr, select_line), "a list of aliases");
                    continue;
                }
                SelectItem::QualifiedWildcard(kind, options) => {
                    match kind {
                        SelectItemQualifiedWildcardKind::ObjectName(name) => {
                            self.object_name(name, select_line);
                        }
                        SelectItemQualifiedWildcardKind::Expr(expr) => {
                            self.refuse_expr(expr, line_of(expr, select_line));
                        }
                    }
                    self.wildcard(options);
                    continue;
                }
                SelectItem::Wildcard(options) => {
                    self.wildcard(options);
                    continue;
                }
            };
            if names.contains(&name) {
                self.report(line, format!("two output columns are named `{name}`"));
            }
            names.push(name);
        }
    }

    fn wildcard(&mut self, options: &WildcardAdditionalOptions) {
        let WildcardAdditionalOptions {
            wildcard_token,
            opt_ilike,
            opt_exclude,
            opt_except,
            opt_replace,
            opt_rename,
            opt_alias,
        } = options;
        if opt_ilike.is_some()
            || opt_exclude.is_some()
            || opt_except.is_some()
            || opt_replace.is_some()
            || opt_rename.is_some()
            || opt_alias.is_some()
        {
            let line = wildcard_token.0.span.start.line as usize;
            self.unsupported(line, "`*` with options");
        }
    }

    /// The parts of a name, each as Postgres reads it.
    fn object_name(&mut self, name: &ObjectName, line: usize) -> Option<Vec<String>> {
        name.0
            .iter()
            .map(|part| match part {
                ObjectNamePart::Identifier(ident) => Some(self.name(ident)),
                ObjectNamePart::Function(_) => {
                    self.unsupported(line, format_args!("the name `{name}`"));
                    None
                }
            })
            .collect()
    }

    fn factor_line(&self, factor: &TableFactor, fallback: usize) -> usize {
        let line = factor.span().start.line as usize;
        if line == 0 { fallback } else { line }
    }

    /// A `FROM` item and what is joined to it. Join conditions are not walked:
    /// the join they belong to is refused whole.
    fn joined_table(&mut self, table: &TableWithJoins, at: usize, line: usize) {
        let TableWithJoins { relation, joins } = table;
        self.factor(relation, at, line);
        for join in joins {
            self.join(self.factor_line(&join.relation, line));
            self.factor(&join.relation, at, line);
        }
    }

    fn factor(&mut self, factor: &TableFactor, at: usize, select_line: usize) {
        let line = self.factor_line(factor, select_line);
        match factor {
            TableFactor::Table {
                name,
                alias,
                args,
                with_hints,
                version,
                with_ordinality,
                partitions,
                json_path,
                sample,
                index_hints,
            } => {
                if let Some(alias) = alias {
                    self.alias(alias);
                }
                // sqlparser reads `only t` as a table `only` with an alias.
                if let [ObjectNamePart::Identifier(only)] = name.0.as_slice()
                    && only.quote_style.is_none()
                    && only.value.eq_ignore_ascii_case("only")
                {
                    self.unsupported(line, "ONLY");
                    return;
                }
                if args.is_some() {
                    self.unsupported(line, "a function in FROM");
                    return;
                }
                if sample.is_some() {
                    let line = self.keyword_line(at, Keyword::TABLESAMPLE, false);
                    self.unsupported(line, "TABLESAMPLE");
                }
                let others = [
                    (!with_hints.is_empty(), "a table hint"),
                    (version.is_some(), "a table version"),
                    (*with_ordinality, "WITH ORDINALITY"),
                    (!partitions.is_empty(), "PARTITION"),
                    (json_path.is_some(), "a JSON path"),
                    (!index_hints.is_empty(), "an index hint"),
                ];
                for (present, what) in others {
                    if present {
                        self.unsupported(line, what);
                    }
                }
                self.table(name, line);
            }
            TableFactor::Derived {
                lateral,
                subquery,
                alias,
                sample,
            } => {
                if *lateral {
                    let line = self.keyword_line(at, Keyword::LATERAL, false);
                    self.unsupported(line, "LATERAL");
                }
                if sample.is_some() {
                    let line = self.keyword_line(at, Keyword::TABLESAMPLE, false);
                    self.unsupported(line, "TABLESAMPLE");
                }
                if let Some(alias) = alias {
                    self.alias(alias);
                }
                self.query(subquery, at);
            }
            TableFactor::NestedJoin {
                table_with_joins,
                alias: _,
            } => {
                self.join(line);
                self.joined_table(table_with_joins, at, line);
            }
            TableFactor::Function { lateral: true, .. } => {
                let line = self.keyword_line(at, Keyword::LATERAL, false);
                self.unsupported(line, "LATERAL");
            }
            TableFactor::Function { .. }
            | TableFactor::TableFunction { .. }
            | TableFactor::UNNEST { .. } => self.unsupported(line, "a function in FROM"),
            other => self.unsupported(line, format_args!("`{other}`")),
        }
    }

    /// A name in `FROM`: a CTE in scope, or the table the model reads.
    fn table(&mut self, name: &ObjectName, line: usize) {
        let Some(mut parts) = self.object_name(name, line) else {
            return;
        };
        if parts.len() == 1 && self.ctes.contains(&parts[0]) {
            return;
        }
        if parts.len() > 3 {
            self.unsupported(line, format_args!("the table `{name}`"));
            return;
        }
        let Some(table) = parts.pop() else {
            return;
        };
        let schema = parts.pop().unwrap_or_else(|| "public".into());
        let name = TableName {
            schema,
            name: table,
        };
        self.tables.push((name, parts.pop(), line));
    }

    /// Walks an expression on a stack of its own: a long chain of `AND`s is a
    /// tree as deep as it is long. `fallback` is the line for a node without a
    /// position.
    fn expr(&mut self, root: &Expr, fallback: usize) {
        let mut rest = vec![root];
        // The operations around each of `rest`.
        let mut depths = vec![0];
        let mut deep = false;
        while let (Some(expr), Some(depth)) = (rest.pop(), depths.pop()) {
            if depth > MAX_DEPTH {
                if !deep {
                    self.report(line_of(expr, fallback), too_deep());
                }
                deep = true;
                self.too_deep = true;
                continue;
            }
            match expr {
                Expr::Identifier(ident) => {
                    let name = self.name(ident);
                    // Functions written without parentheses, which sqlparser
                    // reads as columns.
                    if ident.quote_style.is_none() && BARE_FUNCTIONS.contains(&name.as_str()) {
                        let line = ident.span.start.line as usize;
                        self.unsupported(line, format_args!("the function `{ident}`"));
                    }
                }
                Expr::CompoundIdentifier(parts) => {
                    for part in parts {
                        self.name(part);
                    }
                }
                Expr::Nested(inner)
                | Expr::IsFalse(inner)
                | Expr::IsNotFalse(inner)
                | Expr::IsTrue(inner)
                | Expr::IsNotTrue(inner)
                | Expr::IsNull(inner)
                | Expr::IsNotNull(inner)
                | Expr::IsUnknown(inner)
                | Expr::IsNotUnknown(inner) => rest.push(inner),
                Expr::IsDistinctFrom(left, right) | Expr::IsNotDistinctFrom(left, right) => {
                    rest.extend([&**right, &**left]);
                }
                Expr::InList {
                    expr,
                    list,
                    negated: _,
                } => {
                    rest.extend(list.iter().rev());
                    rest.push(expr);
                }
                Expr::Between {
                    expr,
                    negated: _,
                    low,
                    high,
                } => rest.extend([&**high, &**low, &**expr]),
                // The checks read the interval themselves.
                Expr::BinaryOp {
                    left,
                    op: BinaryOperator::Plus | BinaryOperator::Minus,
                    right,
                } if interval_text(right).is_some() => rest.push(left),
                Expr::BinaryOp {
                    left,
                    op: BinaryOperator::Plus,
                    right,
                } if interval_text(left).is_some() => rest.push(right),
                Expr::Interval(_) => {
                    let line = line_of(expr, fallback);
                    self.unsupported(line, INTERVAL);
                }
                Expr::BinaryOp { left, op, right } => {
                    match op {
                        BinaryOperator::Plus
                        | BinaryOperator::Minus
                        | BinaryOperator::Multiply
                        | BinaryOperator::Divide
                        | BinaryOperator::Modulo
                        | BinaryOperator::Eq
                        | BinaryOperator::NotEq
                        | BinaryOperator::Lt
                        | BinaryOperator::LtEq
                        | BinaryOperator::Gt
                        | BinaryOperator::GtEq
                        | BinaryOperator::And
                        | BinaryOperator::Or
                        | BinaryOperator::StringConcat => {}
                        other => {
                            let line = line_of(expr, fallback);
                            self.unsupported(line, format_args!("the operator `{other}`"));
                        }
                    }
                    rest.extend([&**right, &**left]);
                }
                Expr::UnaryOp { op, expr: inner } => match op {
                    UnaryOperator::Not => rest.push(inner),
                    UnaryOperator::Minus => rest.push(inner),
                    other => {
                        let line = line_of(expr, fallback);
                        self.unsupported(line, format_args!("the operator `{other}`"));
                        rest.push(inner);
                    }
                },
                Expr::Case {
                    case_token: _,
                    end_token: _,
                    operand,
                    conditions,
                    else_result,
                } => {
                    rest.extend(else_result.as_deref());
                    for CaseWhen { condition, result } in conditions.iter().rev() {
                        rest.extend([result, condition]);
                    }
                    rest.extend(operand.as_deref());
                }
                Expr::Cast {
                    kind,
                    expr: inner,
                    data_type,
                    format,
                } => {
                    let line = line_of(expr, fallback);
                    match kind {
                        CastKind::Cast | CastKind::DoubleColon if format.is_none() => {
                            if matches!(data_type, DataType::Interval { .. }) {
                                self.unsupported(line, INTERVAL);
                            } else if cast_to(data_type).is_none() {
                                self.unsupported(line, format_args!("a cast to `{data_type}`"));
                            }
                        }
                        _ => self.refuse_expr(expr, line),
                    }
                    rest.push(inner);
                }
                Expr::Value(value) => self.value(value),
                Expr::TypedString(typed)
                    if !typed.uses_odbc_syntax
                        && matches!(cast_to(&typed.data_type), Some(CastTo::Kind(_)))
                        && matches!(typed.value.value, Value::SingleQuotedString(_)) => {}
                Expr::Like {
                    any: false,
                    expr,
                    pattern,
                    escape_char,
                    ..
                }
                | Expr::ILike {
                    any: false,
                    expr,
                    pattern,
                    escape_char,
                    ..
                } => {
                    rest.extend(escape_char.as_deref());
                    rest.extend([&**pattern, &**expr]);
                }
                Expr::Collate {
                    expr: inner,
                    collation,
                } => {
                    if !is_c(collation) {
                        let line = line_of(expr, fallback);
                        self.unsupported(
                            line,
                            format_args!("the collation `{collation}`: only `\"C\"`"),
                        );
                    }
                    rest.push(inner);
                }
                Expr::AtTimeZone {
                    timestamp,
                    time_zone,
                } => {
                    let is_utc = matches!(
                        unnest(time_zone),
                        Expr::Value(ValueWithSpan { value: Value::SingleQuotedString(zone), .. })
                            if zone.eq_ignore_ascii_case("utc")
                    );
                    if !is_utc {
                        let line = line_of(expr, fallback);
                        self.unsupported(line, "a time zone other than 'UTC'");
                        rest.push(time_zone);
                    }
                    rest.push(timestamp);
                }
                Expr::Extract { expr, .. } => rest.push(expr),
                Expr::Ceil {
                    expr,
                    field: CeilFloorKind::DateTimeField(DateTimeField::NoDateTime),
                }
                | Expr::Floor {
                    expr,
                    field: CeilFloorKind::DateTimeField(DateTimeField::NoDateTime),
                } => rest.push(expr),
                Expr::Position { expr, r#in } => rest.extend([&**r#in, &**expr]),
                Expr::Substring {
                    expr,
                    substring_from,
                    substring_for,
                    ..
                } if substring_from.is_some() || substring_for.is_some() => {
                    rest.extend(substring_for.as_deref());
                    rest.extend(substring_from.as_deref());
                    rest.push(expr);
                }
                Expr::Trim {
                    expr,
                    trim_what,
                    trim_characters,
                    ..
                } => {
                    rest.extend(trim_characters.iter().flatten());
                    rest.extend(trim_what.as_deref());
                    rest.push(expr);
                }
                Expr::Function(function) => {
                    let line = line_of(expr, fallback);
                    self.function(function, line, &mut rest);
                }
                Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. } => {
                    self.unsupported(line_of(expr, fallback), SUBQUERY);
                }
                Expr::AnyOp { right, .. } | Expr::AllOp { right, .. }
                    if matches!(unnest(right), Expr::Subquery(_)) =>
                {
                    self.unsupported(line_of(expr, fallback), SUBQUERY);
                }
                _ => {
                    let line = line_of(expr, fallback);
                    match by_name(expr) {
                        Some((what, parts)) => {
                            self.unsupported(line, what);
                            rest.extend(parts.into_iter().rev());
                        }
                        None => self.refuse_expr(expr, line),
                    }
                }
            }
            let inside = match expr {
                Expr::Nested(_)
                | Expr::BinaryOp {
                    op: BinaryOperator::And | BinaryOperator::Or,
                    ..
                } => depth,
                _ => depth + 1,
            };
            depths.resize(rest.len(), inside);
        }
    }

    fn refuse_expr(&mut self, expr: &Expr, line: usize) {
        self.unsupported(line, format_args!("the expression `{expr}`"));
    }

    fn value(&mut self, value: &ValueWithSpan) {
        let line = value.span.start.line as usize;
        match &value.value {
            Value::Number(..) => {
                let written = self.written(value.span);
                // Later versions read `1_000` too, and earlier ones otherwise.
                let is_number = |b: u8| matches!(b, b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-');
                if !written.bytes().all(is_number) {
                    self.number(line, written);
                }
            }
            // `0x1F` is a number to Postgres, `X'1F'` a bit string.
            Value::HexStringLiteral(_) if is_prefixed_hex(self.written(value.span)) => {
                let written = self.written(value.span);
                self.number(line, written);
            }
            Value::Boolean(_) | Value::SingleQuotedString(_) | Value::DollarQuotedString(_) => {}
            Value::Null => self.unsupported(line, "NULL as a value"),
            Value::Placeholder(_) => {
                self.unsupported(line, format_args!("the query parameter `{value}`"));
            }
            _ => self.unsupported(line, format_args!("the literal `{value}`")),
        }
    }

    /// Refuses every call but those of `FUNCTIONS`, and leaves the arguments of any
    /// call on `rest`.
    fn function<'e>(&mut self, function: &'e Function, line: usize, rest: &mut Vec<&'e Expr>) {
        let Function {
            name,
            uses_odbc_syntax,
            parameters,
            args,
            within_group,
            filter,
            null_treatment,
            over,
        } = function;
        let (arguments, plain) = match args {
            FunctionArguments::None => (Vec::new(), false),
            FunctionArguments::Subquery(_) => {
                self.unsupported(line, SUBQUERY);
                return;
            }
            FunctionArguments::List(list) => {
                let FunctionArgumentList {
                    duplicate_treatment,
                    args,
                    clauses,
                } = list;
                let mut plain = duplicate_treatment.is_none() && clauses.is_empty();
                let mut arguments = Vec::new();
                for arg in args {
                    let arg = match arg {
                        FunctionArg::Unnamed(arg) => arg,
                        FunctionArg::Named { arg, .. } | FunctionArg::ExprNamed { arg, .. } => {
                            plain = false;
                            arg
                        }
                    };
                    match arg {
                        FunctionArgExpr::Expr(expr) => arguments.push(expr),
                        FunctionArgExpr::QualifiedWildcard(_)
                        | FunctionArgExpr::Wildcard
                        | FunctionArgExpr::WildcardWithOptions(_) => plain = false,
                    }
                }
                (arguments, plain)
            }
        };

        let lowercase = match name.0.last() {
            Some(ObjectNamePart::Identifier(ident)) => ident.value.to_ascii_lowercase(),
            _ => String::new(),
        };
        let unqualified = matches!(
            name.0.as_slice(),
            [ObjectNamePart::Identifier(ident)] if ident.quote_style.is_none()
        );
        let plain = plain
            && unqualified
            && !*uses_odbc_syntax
            && matches!(parameters, FunctionArguments::None)
            && within_group.is_empty()
            && filter.is_none()
            && null_treatment.is_none();
        let accepted = plain
            && FUNCTIONS.iter().any(|(name, least, most)| {
                *name == lowercase && (*least..=*most).contains(&arguments.len())
            });
        let aggregate = AGGREGATES.contains(&lowercase.as_str())
            || filter.is_some()
            || !within_group.is_empty();
        if over.is_some() {
            self.unsupported(line, format_args!("the window function `{name}`"));
        } else if aggregate {
            self.unsupported(line, format_args!("the aggregate `{name}`"));
        } else if !accepted {
            self.unsupported(line, format_args!("the function `{name}`"));
        }

        if let Some(WindowType::WindowSpec(window)) = over {
            rest.extend(window_parts(window));
        }
        rest.extend(filter.as_deref());
        rest.extend(within_group.iter().map(|item| &item.expr));
        rest.extend(arguments.into_iter().rev());
    }
}

const NO_TABLE: &str = "a model needs a table: add FROM";
const SUBQUERY: &str = "a subquery in an expression";
const INTERVAL: &str =
    "an interval that is not added to or subtracted from a date or a timestamp as a literal";

/// The functions a model may call, with the fewest and the most arguments. `CASE`-like
/// ones are among them, and those with a syntax of their own are not.
const FUNCTIONS: &[(&str, usize, usize)] = &[
    ("abs", 1, 1),
    ("btrim", 1, 2),
    ("ceil", 1, 1),
    ("ceiling", 1, 1),
    ("char_length", 1, 1),
    ("character_length", 1, 1),
    ("coalesce", 1, usize::MAX),
    ("concat", 1, usize::MAX),
    ("date_part", 2, 2),
    ("date_trunc", 2, 2),
    ("floor", 1, 1),
    ("left", 2, 2),
    ("length", 1, 1),
    ("lower", 1, 1),
    ("ltrim", 1, 2),
    ("nullif", 2, 2),
    ("replace", 3, 3),
    ("right", 2, 2),
    ("round", 1, 2),
    ("rtrim", 1, 2),
    ("sign", 1, 1),
    ("split_part", 3, 3),
    ("starts_with", 2, 2),
    ("strpos", 2, 2),
    ("substr", 2, 3),
    ("substring", 2, 3),
    ("trunc", 1, 2),
    ("upper", 1, 1),
];

/// Names Postgres reserves for functions called without parentheses.
const BARE_FUNCTIONS: &[&str] = &[
    "current_catalog",
    "current_role",
    "current_schema",
    "current_user",
    "session_user",
    "system_user",
    "user",
];

/// Postgres's common aggregates, to name them as what they are.
const AGGREGATES: &[&str] = &[
    "any_value",
    "array_agg",
    "avg",
    "bit_and",
    "bit_or",
    "bit_xor",
    "bool_and",
    "bool_or",
    "corr",
    "count",
    "every",
    "json_agg",
    "json_object_agg",
    "jsonb_agg",
    "jsonb_object_agg",
    "max",
    "min",
    "mode",
    "percentile_cont",
    "percentile_disc",
    "stddev",
    "stddev_pop",
    "stddev_samp",
    "string_agg",
    "sum",
    "var_pop",
    "var_samp",
    "variance",
    "xmlagg",
];

fn is_prefixed_hex(written: &str) -> bool {
    written.starts_with("0x") || written.starts_with("0X")
}

/// An identifier as Postgres reads it: ASCII lowercase unless quoted.
pub(super) fn name_of(ident: &Ident) -> String {
    match ident.quote_style {
        None => ident.value.to_ascii_lowercase(),
        Some(_) => ident.value.clone(),
    }
}

/// What a cast gives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CastTo {
    Kind(ValueKind),
    /// `numeric(precision, scale)`.
    Numeric {
        precision: u32,
        scale: i32,
    },
}

/// What a cast to `data_type` gives, for the types a model may cast to.
pub(super) fn cast_to(data_type: &DataType) -> Option<CastTo> {
    let sized = |precision: u64, scale: i64| {
        let fits = (1..=1000).contains(&precision) && (-1000..=1000).contains(&scale);
        fits.then_some(CastTo::Numeric {
            precision: precision as u32,
            scale: scale as i32,
        })
    };
    Some(CastTo::Kind(match data_type {
        DataType::SmallInt(None) | DataType::Int2(None) => ValueKind::Int16,
        DataType::Int(None) | DataType::Int4(None) | DataType::Integer(None) => ValueKind::Int32,
        DataType::BigInt(None) | DataType::Int8(None) => ValueKind::Int64,
        DataType::Boolean | DataType::Bool => ValueKind::Boolean,
        DataType::Text => ValueKind::Text,
        DataType::Numeric(size) | DataType::Decimal(size) | DataType::Dec(size) => match size {
            ExactNumberInfo::None => ValueKind::Numeric,
            ExactNumberInfo::Precision(precision) => return sized(*precision, 0),
            ExactNumberInfo::PrecisionAndScale(precision, scale) => {
                return sized(*precision, *scale);
            }
        },
        DataType::Real | DataType::Float4 => ValueKind::Float32,
        DataType::DoublePrecision | DataType::Float8 | DataType::Float(ExactNumberInfo::None) => {
            ValueKind::Float64
        }
        DataType::Date => ValueKind::Date,
        DataType::Timestamp(None, zone) => match zone {
            TimezoneInfo::None | TimezoneInfo::WithoutTimeZone => ValueKind::Timestamp,
            TimezoneInfo::Tz | TimezoneInfo::WithTimeZone => ValueKind::TimestampTz,
        },
        DataType::Uuid => ValueKind::Uuid,
        _ => return None,
    }))
}

/// The text of an interval literal: `interval '1 day'` or `'1 day'::interval`.
pub(super) fn interval_text(expr: &Expr) -> Option<String> {
    let literal = |expr: &Expr| match unnest(expr) {
        Expr::Value(ValueWithSpan {
            value: Value::SingleQuotedString(text),
            ..
        }) => Some(text.clone()),
        _ => None,
    };
    match unnest(expr) {
        Expr::Interval(Interval {
            value,
            leading_field: None,
            leading_precision: None,
            last_field: None,
            fractional_seconds_precision: None,
        }) => literal(value),
        Expr::Cast {
            kind: CastKind::Cast | CastKind::DoubleColon,
            expr,
            data_type:
                DataType::Interval {
                    fields: None,
                    precision: None,
                },
            format: None,
        } => literal(expr),
        _ => None,
    }
}

/// Whether `collation` is `"C"`.
fn is_c(collation: &ObjectName) -> bool {
    let is = |part: &ObjectNamePart, name: &str| matches!(part, ObjectNamePart::Identifier(ident) if name_of(ident) == name);
    match collation.0.as_slice() {
        [name] => is(name, "C"),
        [schema, name] => is(schema, "pg_catalog") && is(name, "C"),
        _ => false,
    }
}

/// Parentheses around an expression change nothing about it.
pub(super) fn unnest(mut expr: &Expr) -> &Expr {
    while let Expr::Nested(inner) = expr {
        expr = inner;
    }
    expr
}

/// How to name what `expr` does, for the operators and functions that sqlparser
/// gives a syntax of their own, and the parts it is applied to.
fn by_name(expr: &Expr) -> Option<(String, Vec<&Expr>)> {
    let not = |negated: &bool| if *negated { "NOT " } else { "" };
    let operator = |name: String| format!("the operator `{name}`");
    let function = |name: &str| format!("the function `{name}`");
    Some(match expr {
        Expr::Like {
            negated,
            expr,
            pattern,
            ..
        } => (
            operator(format!("{}LIKE", not(negated))),
            vec![expr, pattern],
        ),
        Expr::ILike {
            negated,
            expr,
            pattern,
            ..
        } => (
            operator(format!("{}ILIKE", not(negated))),
            vec![expr, pattern],
        ),
        Expr::SimilarTo {
            negated,
            expr,
            pattern,
            ..
        } => (
            operator(format!("{}SIMILAR TO", not(negated))),
            vec![expr, pattern],
        ),
        Expr::AtTimeZone {
            timestamp,
            time_zone,
        } => (operator("AT TIME ZONE".into()), vec![timestamp, time_zone]),
        Expr::Collate { expr, .. } => ("COLLATE".into(), vec![expr]),
        Expr::Ceil { expr, .. } => (function("ceil"), vec![expr]),
        Expr::Extract { expr, .. } => (function("extract"), vec![expr]),
        Expr::Floor { expr, .. } => (function("floor"), vec![expr]),
        Expr::Overlay {
            expr,
            overlay_what,
            overlay_from,
            overlay_for,
        } => {
            let mut parts: Vec<&Expr> = vec![expr, overlay_what, overlay_from];
            parts.extend(overlay_for.as_deref());
            (function("overlay"), parts)
        }
        Expr::Position { expr, r#in } => (function("position"), vec![expr, r#in]),
        Expr::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => {
            let mut parts: Vec<&Expr> = vec![expr];
            parts.extend(substring_from.as_deref());
            parts.extend(substring_for.as_deref());
            (function("substring"), parts)
        }
        Expr::Trim {
            expr,
            trim_what,
            trim_characters,
            ..
        } => {
            let mut parts: Vec<&Expr> = vec![expr];
            parts.extend(trim_what.as_deref());
            parts.extend(trim_characters.iter().flatten());
            (function("trim"), parts)
        }
        _ => return None,
    })
}

/// The expressions a window is made of.
fn window_parts(window: &WindowSpec) -> Vec<&Expr> {
    let WindowSpec {
        window_name: _,
        partition_by,
        order_by,
        window_frame,
    } = window;
    let mut parts: Vec<&Expr> = partition_by.iter().collect();
    parts.extend(order_by.iter().map(|item| &item.expr));
    if let Some(frame) = window_frame {
        for bound in [Some(&frame.start_bound), frame.end_bound.as_ref()] {
            if let Some(WindowFrameBound::Preceding(offset) | WindowFrameBound::Following(offset)) =
                bound
            {
                parts.extend(offset.as_deref());
            }
        }
    }
    parts
}

/// The line where `expr` starts. It goes down the left side itself, because
/// `span` would recurse once for every link of a long chain.
pub(super) fn line_of(mut expr: &Expr, fallback: usize) -> usize {
    loop {
        expr = match expr {
            Expr::Nested(inner)
            | Expr::IsFalse(inner)
            | Expr::IsNotFalse(inner)
            | Expr::IsTrue(inner)
            | Expr::IsNotTrue(inner)
            | Expr::IsNull(inner)
            | Expr::IsNotNull(inner)
            | Expr::IsUnknown(inner)
            | Expr::IsNotUnknown(inner)
            | Expr::IsDistinctFrom(inner, _)
            | Expr::IsNotDistinctFrom(inner, _)
            | Expr::UnaryOp { expr: inner, .. }
            | Expr::Cast { expr: inner, .. }
            | Expr::InList { expr: inner, .. }
            | Expr::Between { expr: inner, .. }
            | Expr::Like { expr: inner, .. }
            | Expr::ILike { expr: inner, .. }
            | Expr::Collate { expr: inner, .. }
            | Expr::AtTimeZone {
                timestamp: inner, ..
            } => inner,
            Expr::BinaryOp { left, .. } | Expr::AnyOp { left, .. } | Expr::AllOp { left, .. } => {
                left
            }
            Expr::InSubquery { expr, .. } => expr,
            Expr::Case { case_token, .. } => {
                return case_token.0.span.start.line as usize;
            }
            _ => break,
        };
    }
    match expr.span().start.line {
        0 => fallback,
        line => line as usize,
    }
}

/// The leftmost `SELECT` of a query's body.
fn first_select(mut body: &SetExpr) -> Option<&Select> {
    loop {
        body = match body {
            SetExpr::Select(select) => return Some(select),
            SetExpr::Query(query) => &query.body,
            SetExpr::SetOperation { left, .. } => left,
            _ => return None,
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Model;

    fn read(sql: &str) -> Model {
        Model::parse("m", Path::new("m.sql"), sql)
            .unwrap_or_else(|problems| panic!("{sql:?}: {problems:?}"))
    }

    /// Each problem as its line and message.
    fn problems(sql: &str) -> Vec<(usize, String)> {
        match Model::parse("m", Path::new("m.sql"), sql) {
            Ok(_) => Vec::new(),
            Err(problems) => problems.into_iter().map(|p| (p.line, p.message)).collect(),
        }
    }

    fn table(schema: &str, name: &str) -> TableName {
        TableName {
            schema: schema.into(),
            name: name.into(),
        }
    }

    #[test]
    fn the_spec_example_is_read() {
        let model = read(
            "with source as (\n    select * from \"app\".\"public\".\"orders\"\n)\n\
             select id as order_id, status, total, quantity * 2 as doubled\n\
             from source\nwhere status = 'paid' and quantity > 0\n",
        );
        assert_eq!(model.table(), &table("public", "orders"));
        assert_eq!(model.parsed.database.as_deref(), Some("app"));
        assert_eq!(model.parsed.line, 2);
    }

    #[test]
    fn a_table_is_named_as_postgres_names_it() {
        for (written, schema, name) in [
            ("Orders", "public", "orders"),
            ("\"Orders\"", "public", "Orders"),
            ("billing.orders", "billing", "orders"),
            ("\"Order \"\"X\"\"\"", "public", "Order \"X\""),
            ("Billing.\"Order Lines\"", "billing", "Order Lines"),
            ("Å", "public", "Å"),
        ] {
            let model = read(&format!("select id from {written}"));
            assert_eq!(model.table(), &table(schema, name), "{written}");
            assert_eq!(model.parsed.database, None, "{written}");
        }
    }

    #[test]
    fn a_name_is_a_cte_only_where_that_cte_is_in_scope() {
        for sql in [
            "with orders as (select * from orders) select id from orders",
            "with a as (select * from orders), b as (select * from a) select id from b",
            "with a as (select * from orders) select id from (select * from A) x",
            "select id from (with a as (select * from orders) select * from a) x",
            "with a as (select id from orders), b as (select id from public.orders) select id from a",
        ] {
            assert_eq!(read(sql).table(), &table("public", "orders"), "{sql}");
        }
        // Outside the parentheses that define it, `a` is a table.
        assert_eq!(
            problems("select id from (with a as (select * from orders) select * from a) x, a"),
            [(
                1,
                "a model reads one table; joins are not supported yet".into()
            )]
        );
    }

    #[test]
    fn accepted_constructs_are_accepted() {
        for sql in [
            "select all id from orders",
            "(select id from orders)",
            "select o.id, public.orders.total as t from orders as o (x, y)",
            "with a(x) as materialized (select id from orders) select x from a",
            "select *, o.* from orders o",
            "select id from orders where a = 1 and b <> 2 or not c < 3 and d <= 4 or e > 5 or f >= 6",
            "select a + b - c * d / e % f as x, -a as y from orders",
            "select id from orders where a between 1 and 2 and b not in (1, 2) and c is not distinct from d",
            "select id from orders where a is null or b is not true or c is false or d is unknown",
            "select case a when 1 then 'x' else 'y' end as x, case when b then 1 end as y from orders",
            "select abs(a) as x, coalesce(a) as y, coalesce(a, b, 1) as z, nullif(a, 0) as w from orders",
            "select a::smallint as a, b::int2 as b, c::integer as c, d::int4 as d, e::int as e from orders",
            "select cast(a as bigint) as a, b::int8 as b, c::boolean as c, d::bool as d, e::text as e from orders",
            "select true as t, false as f, 9223372036854775807 as big, ((a)) from orders",
            "select -9223372036854775808 as x, -(9223372036854775808) as y from orders",
            "select id from orders where \"current_user\" = 'x'",
            "select id from orders where a>-1 and a<>-1 and a>=-1",
            "select id from orders where a<-1 and a<=-1 and a=-1 and a>- 1 and a>-b",
            "select a*-1 as x, a+-1 as y, a--1\n as z, a/-1 as w from orders",
            "select id as isnull, o.isnull as b, \"isnull\" as c from orders o",
            "select a notnull as x from orders where b notnull",
            "select id from orders where a between \"symmetric\" -3 and \"asymmetric\"",
        ] {
            assert_eq!(problems(sql), [], "{sql}");
        }
    }

    #[test]
    fn every_refused_construct_has_its_message_and_line() {
        let join = "a model reads one table; joins are not supported yet";
        let templating = |mark: &str| {
            format!(
                "`{mark}` is templating, and slip-stream reads compiled SQL: for dbt, the files in target/compiled"
            )
        };
        let not = |what: &str| format!("{what} is not supported in a model");
        let number = |written: &str| not(&format!("the number `{written}`"));
        let long = "a".repeat(64);
        let long_name =
            format!("the name `{long}` is longer than 63 bytes, where Postgres cuts names");
        let rows: Vec<(String, usize, String)> = [
            ("select id from orders\njoin customers on true", join.into()),
            ("select id from orders,\ncustomers", join.into()),
            (
                "with a as (select id from orders)\nselect id from customers",
                join.into(),
            ),
            ("select id from orders\nGROUP BY id", not("GROUP BY")),
            ("select id from orders\nhaving true", not("HAVING")),
            ("select\ndistinct id from orders", not("DISTINCT")),
            ("select id from orders\nwindow w as ()", not("WINDOW")),
            ("select id from orders\norder by id", not("ORDER BY")),
            ("select id from orders\nlimit 1", not("LIMIT")),
            ("select id from orders\noffset 1", not("OFFSET")),
            (
                "select id from orders\nfetch first 1 row only",
                not("FETCH"),
            ),
            (
                "select id from orders\nunion select id from orders",
                not("UNION"),
            ),
            (
                "select id from orders\nintersect select id from orders",
                not("INTERSECT"),
            ),
            (
                "select id from orders\nexcept select id from orders",
                not("EXCEPT"),
            ),
            ("select id from orders\nfor update", not("FOR UPDATE")),
            ("select id from orders\nfor share", not("FOR SHARE")),
            (
                "select id from orders\ntablesample bernoulli (1)",
                not("TABLESAMPLE"),
            ),
            (
                "select id from orders where a\nbetween symmetric -3 and 1",
                not("BETWEEN SYMMETRIC"),
            ),
            (
                "select id from orders where a not\nBetween /* c */\nSymmetric 3 and 1",
                not("BETWEEN SYMMETRIC"),
            ),
            (
                "select id from orders where a\nbetween asymmetric 1 and 3",
                not("BETWEEN ASYMMETRIC"),
            ),
            (
                "select id from orders where a\nnot between asymmetric -b and 3",
                not("BETWEEN ASYMMETRIC"),
            ),
            // Postgres reserves the word, so it is no column here either.
            (
                "select id from orders where a\nbetween symmetric and 3",
                not("BETWEEN SYMMETRIC"),
            ),
            (
                "select id from orders where id =\n(select 1 as x)",
                not("a subquery in an expression"),
            ),
            (
                "select id from orders where\nexists (select 1 as x)",
                not("a subquery in an expression"),
            ),
            (
                "select id from orders where\nid in (select id from orders)",
                not("a subquery in an expression"),
            ),
            (
                "select id from orders where\nid = any (select id from orders)",
                not("a subquery in an expression"),
            ),
            (
                "select id from orders where\nid = $1",
                not("the query parameter `$1`"),
            ),
            (
                "select\ncount(*) as n from orders",
                not("the aggregate `count`"),
            ),
            (
                "select\nsum(a) filter (where a > 0) as n from orders",
                not("the aggregate `sum`"),
            ),
            (
                "select\nrow_number() over () as n from orders",
                not("the window function `row_number`"),
            ),
            (
                "select\ncount(*) over () as n from orders",
                not("the window function `count`"),
            ),
            ("select\nnow() as n from orders", not("the function `now`")),
            (
                "select\npg_catalog.abs(a) as n from orders",
                not("the function `pg_catalog.abs`"),
            ),
            (
                "select\n\"abs\"(a) as n from orders",
                not("the function `\"abs\"`"),
            ),
            (
                "select\nabs(a, b) as n from orders",
                not("the function `abs`"),
            ),
            (
                "select\nnullif(a) as n from orders",
                not("the function `nullif`"),
            ),
            (
                "select\ncoalesce() as n from orders",
                not("the function `coalesce`"),
            ),
            (
                "select\nabs(distinct a) as n from orders",
                not("the function `abs`"),
            ),
            (
                "select\ncurrent_timestamp as n from orders",
                not("the function `current_timestamp`"),
            ),
            (
                "select\ncurrent_role as n from orders",
                not("the function `current_role`"),
            ),
            (
                "--\nwith recursive a as (select id from orders) select id from a",
                not("WITH RECURSIVE"),
            ),
            ("select id from (\nvalues (1)) x", not("VALUES")),
            (
                "select id from\nlateral (select id from orders) x",
                not("LATERAL"),
            ),
            ("select id from\nonly orders", not("ONLY")),
            ("select id from\nonly (orders)", not("ONLY")),
            (
                "select id from\ngenerate_series(1, 2)",
                not("a function in FROM"),
            ),
            (
                "select id from\nunnest(array[1])",
                not("a function in FROM"),
            ),
            ("select id\ninto other from orders", not("SELECT INTO")),
            ("select\n+a as c from orders", not("the operator `+`")),
            ("select\na::numeric(2000,1) as c from orders", not("a cast to `NUMERIC(2000,1)`")),
            (
                "select id,\nflag isnull as missing from orders",
                not("the operator `isnull`"),
            ),
            (
                "select id from orders where\nflag ISNULL",
                not("the operator `ISNULL`"),
            ),
            ("select id from orders where\nn>+1", not("the operator `+`")),
            (
                "select id from orders where\nn >+- 1",
                not("the operator `+`"),
            ),
            (
                "select id from orders where\nn >--m",
                not("the operator `>--`"),
            ),
            (
                "select id from orders where\na ~- 1",
                not("the operator `~-`"),
            ),
            (
                "select id from orders where\na == 1",
                not("the operator `==`"),
            ),
            ("select\na::timestamptz(3) as c from orders", not("a cast to `TIMESTAMPTZ(3)`")),
            (
                "select id from orders where\na similar to 'x'",
                not("the operator `SIMILAR TO`"),
            ),
            ("select\na collate \"de_DE\" as c from orders", not("the collation `\"de_DE\"`: only `\"C\"`")),
            ("select\na at time zone 'Europe/Paris' as c from orders", not("a time zone other than 'UTC'")),
            ("select\ninterval '1 day' as c from orders", not("an interval that is not added to or subtracted from a date or a timestamp as a literal")),
            ("select\na * '1 day'::interval as c from orders", not("an interval that is not added to or subtracted from a date or a timestamp as a literal")),
            ("select\nto_char(a, 'x') as c from orders", not("the function `to_char`")),
            ("select\nround(a, 1, 2) as c from orders", not("the function `round`")),
            ("select\nceil(a to day) as c from orders", not("the function `ceil`")),
            ("select\nfloor(a, 2) as c from orders", not("the function `floor`")),
            (
                "select\noverlay(a placing 'b' from 1) as c from orders",
                not("the function `overlay`"),
            ),
            ("select\nE'x' as c from orders", not("the literal `E'x'`")),
            ("select\nnull as c from orders", not("NULL as a value")),
            (
                "select\na[1] as c from orders",
                not("the expression `a[1]`"),
            ),
            (
                "-- no table\nselect 1 as x",
                "a model needs a table: add FROM".into(),
            ),
            (
                "select id from orders;\nselect 1",
                "a model is one SELECT; a second statement starts here".into(),
            ),
            (
                "select id from orders; -- c\n)",
                "a model is one SELECT; a second statement starts here".into(),
            ),
            (
                "--\ninsert into t values (1)",
                "a model is a SELECT, not `INSERT`".into(),
            ),
            (
                "--\nupdate t set a = 1",
                "a model is a SELECT, not `UPDATE`".into(),
            ),
            ("--\ndrop table t", "a model is a SELECT, not `DROP`".into()),
            (
                "with a as (\ndelete from orders returning *) select id from a",
                "a model is a SELECT, not `DELETE`".into(),
            ),
            (
                "select id from orders\nwhere a = '{{ x }}'",
                templating("{{"),
            ),
            ("select id from\n{% if x %} orders", templating("{%")),
            (
                "select id from orders\nwhere",
                "syntax error: Expected: an expression, found: EOF".into(),
            ),
            (
                "select id from orders\nwhere a = = 1",
                "syntax error: Expected: an expression, found: =".into(),
            ),
            (
                "select id\nfrom orders where a = 'x",
                "syntax error: Unterminated string literal".into(),
            ),
            (
                "select id from orders\nnonsense more",
                "syntax error: Expected: end of statement, found: more".into(),
            ),
            (
                "select id from orders where a = 'x'\n'y'",
                "syntax error: Expected: end of statement, found: 'y'".into(),
            ),
            (
                "select 'x'\n'y' from orders",
                "syntax error: Expected: an identifier, found: 'y'".into(),
            ),
            (
                "select id from orders as\n'o'",
                "syntax error: Expected: an identifier, found: 'o'".into(),
            ),
            (
                "select\nquantity * 2 from orders",
                "`quantity * 2` needs a name: write `quantity * 2 AS <name>`".into(),
            ),
            (
                "select status,\nid as STATUS from orders",
                "two output columns are named `status`".into(),
            ),
            ("select\n0x1F as x from orders", number("0x1F")),
            ("select\n1_000 as x from orders", number("1_000")),
            ("select\n0b101 as x from orders", number("0b101")),
            ("select\n0o7 as x from orders", number("0o7")),
            // `::` binds closer than the minus, so the cast has no sign.
        ]
        .into_iter()
        .map(|(sql, message): (&str, String)| (sql.to_string(), 2, message))
        .chain([
            (
                format!("select\nid as {long} from orders"),
                2,
                long_name.clone(),
            ),
            (format!("select id from\n{long}"), 2, long_name.clone()),
            (format!("select\n{long} as x from orders"), 2, long_name),
        ])
        .collect();
        for (sql, line, message) in rows {
            assert_eq!(problems(&sql), [(line, message)], "{sql:?}");
        }
    }

    #[test]
    fn what_stands_beside_a_refused_symmetric_is_checked_too() {
        // One word is spelled out and one left out, and neither the rest of
        // the text nor its syntax error is lost or misquoted.
        let refused = [
            (
                1,
                "the operator `isnull` is not supported in a model".into(),
            ),
            (2, "BETWEEN SYMMETRIC is not supported in a model".into()),
        ];
        let sql = "select id from orders where a isnull and b\nbetween symmetric 3 and";
        assert_eq!(problems(&format!("{sql} group")), refused);
        let mut found = problems(&format!("{sql}\nnow()"));
        assert_eq!(
            found.pop(),
            Some((3, "the function `now` is not supported in a model".into()))
        );
        assert_eq!(found, refused);
    }

    /// Read as an alias, `isnull` would copy `flag` where the model says
    /// `flag IS NULL`, and a column list would hide the alias.
    #[test]
    fn isnull_is_an_operator_and_never_an_alias() {
        for sql in [
            "with x(id, missing) as (select id,\nflag isnull from orders) select id, missing from x",
            "select id, missing from (select id,\nflag isnull from orders) as x(id, missing)",
            "select id,\nflag isnull from orders",
        ] {
            assert_eq!(
                problems(sql),
                [
                    (
                        2,
                        "the operator `isnull` is not supported in a model".into()
                    ),
                    (
                        2,
                        "`flag IS NULL` needs a name: write `flag IS NULL AS <name>`".into()
                    ),
                ],
                "{sql}"
            );
        }
    }

    #[test]
    fn isnull_before_a_parenthesis_is_a_function() {
        for sql in [
            "select\nisnull(a, 0) as x from orders",
            "select id from orders where\nisnull (a, 0) = 1",
            "select\ncoalesce(isnull(a, 0), 1) as x from orders",
        ] {
            assert_eq!(
                problems(sql),
                [(
                    2,
                    "the function `isnull` is not supported in a model".into()
                )],
                "{sql}"
            );
        }
    }

    /// The parser read `IS NULL` there, so its message would quote words the
    /// file does not hold.
    #[test]
    fn a_syntax_error_after_isnull_names_only_isnull() {
        for sql in [
            "select id from orders\nisnull",
            "with\nisnull as (select id from orders) select id from isnull",
            "select id from orders as\no where a = 1 group isnull",
        ] {
            let found = problems(sql);
            assert!(!found.is_empty(), "{sql}");
            for (_, message) in &found {
                assert_eq!(
                    message, "the operator `isnull` is not supported in a model",
                    "{sql}"
                );
            }
        }
        assert_eq!(
            problems("select id from orders\nisnull"),
            [(
                2,
                "the operator `isnull` is not supported in a model".into()
            )]
        );
    }

    #[test]
    fn notnull_is_read_as_is_not_null() {
        let model = read("select id from orders where a = b notnull");
        let SetExpr::Select(select) = model.parsed.query.body.as_ref() else {
            panic!("not a SELECT");
        };
        assert!(
            matches!(&select.selection, Some(Expr::IsNotNull(inner)) if matches!(**inner, Expr::BinaryOp { .. })),
            "{:?}",
            select.selection
        );
    }

    #[test]
    fn what_a_refused_part_holds_is_checked_too() {
        let not = |what: &str| format!("{what} is not supported in a model");
        for (condition, refused) in [
            (
                "md5(a) like $1",
                &["the function `md5`", "the query parameter `$1`"][..],
            ),
            ("a ilike md5(a)", &["the function `md5`"]),
            (
                "a similar to md5(a)",
                &["the operator `SIMILAR TO`", "the function `md5`"],
            ),
            (
                "now() at time zone md5(a) = a",
                &[
                    "a time zone other than 'UTC'",
                    "the function `now`",
                    "the function `md5`",
                ],
            ),
            ("md5(a) collate \"C\" = a", &["the function `md5`"]),
            ("trim(md5(a)) = a", &["the function `md5`"]),
            (
                "trim(both md5(a) from initcap(a)) = a",
                &["the function `md5`", "the function `initcap`"],
            ),
            (
                "substring(md5(a) from $1 for $2) = a",
                &[
                    "the function `md5`",
                    "the query parameter `$1`",
                    "the query parameter `$2`",
                ],
            ),
            (
                "position(md5(a) in initcap(a)) = 1",
                &["the function `md5`", "the function `initcap`"],
            ),
            (
                "overlay(md5(a) placing initcap(a) from $1 for $2) = a",
                &[
                    "the function `overlay`",
                    "the function `md5`",
                    "the function `initcap`",
                    "the query parameter `$1`",
                    "the query parameter `$2`",
                ],
            ),
            (
                "ceil(md5(a)) = floor(initcap(a))",
                &["the function `md5`", "the function `initcap`"],
            ),
            ("extract(year from now()) = 1", &["the function `now`"]),
        ] {
            let mut found = problems(&format!("select id from orders where {condition}"));
            let mut expected: Vec<_> = refused.iter().map(|what| (1, not(what))).collect();
            found.sort();
            expected.sort();
            assert_eq!(found, expected, "{condition}");
        }
        assert_eq!(
            problems("select distinct on (now())\nid from orders"),
            [(1, not("DISTINCT")), (1, not("the function `now`"))]
        );
        let mut found = problems(
            "select sum(a) over (partition by md5(a) order by initcap(a)\n\
             rows between $1 preceding and $2 following) as x from orders",
        );
        found.sort();
        assert_eq!(
            found,
            [
                (1, not("the function `initcap`")),
                (1, not("the function `md5`")),
                (1, not("the window function `sum`")),
                (2, not("the query parameter `$1`")),
                (2, not("the query parameter `$2`")),
            ]
        );
        assert_eq!(
            problems("select id from orders\nwindow w as (partition by now())"),
            [(2, not("WINDOW")), (2, not("the function `now`"))]
        );
    }

    #[test]
    fn a_problem_displays_with_its_file_and_line() {
        let problems =
            Model::parse("m", Path::new("/srv/m.sql"), "select id from t\nlimit 1").unwrap_err();
        assert_eq!(
            problems[0].to_string(),
            "/srv/m.sql line 2: LIMIT is not supported in a model"
        );
    }

    #[test]
    fn a_construct_in_an_unused_cte_is_refused() {
        assert_eq!(
            problems("with x as (select count(*) as n from orders) select id from orders"),
            [(
                1,
                "the aggregate `count` is not supported in a model".into()
            )]
        );
    }

    #[test]
    fn every_problem_of_a_file_is_reported_in_line_order() {
        assert_eq!(
            problems("select distinct id\nfrom orders\nlimit 1"),
            [
                (1, "DISTINCT is not supported in a model".into()),
                (3, "LIMIT is not supported in a model".into()),
            ]
        );
        // A clause after a query in parentheses, and one inside it.
        assert_eq!(
            problems("select id from (select id from orders\nlimit 1) x\norder by id\nlimit 2"),
            [
                (2, "LIMIT is not supported in a model".into()),
                (3, "ORDER BY is not supported in a model".into()),
                (4, "LIMIT is not supported in a model".into()),
            ]
        );
    }

    #[test]
    fn comments_and_one_semicolon_are_fine() {
        read("-- c\nselect id /* a /* b */ */ from orders; -- end");
    }

    /// The text the filter compares with.
    fn literal(written: &str) -> String {
        let model = read(&format!("select id from orders where a = {written}"));
        let SetExpr::Select(select) = model.parsed.query.body.as_ref() else {
            panic!("not a SELECT");
        };
        let Some(Expr::BinaryOp { right, .. }) = &select.selection else {
            panic!("not a comparison");
        };
        let Expr::Value(value) = right.as_ref() else {
            panic!("not a literal: {right:?}");
        };
        match &value.value {
            Value::SingleQuotedString(text) => text.clone(),
            Value::DollarQuotedString(text) => text.value.clone(),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn text_literals_are_read_as_postgres_reads_them() {
        assert_eq!(literal("'it''s'"), "it's");
        assert_eq!(literal(r"'a\nb'"), r"a\nb");
        assert_eq!(literal("$$x'y$$"), "x'y");
        for written in ["E'x'", "U&'x'", "B'1'", "X'1F'", "N'x'"] {
            let found = problems(&format!("select id from orders where a = {written}"));
            assert_eq!(found.len(), 1, "{written}: {found:?}");
            assert!(found[0].1.starts_with("the literal `"), "{found:?}");
        }
    }

    #[test]
    fn an_expression_that_nests_too_deep_is_refused() {
        let sum = |terms: usize| {
            let sum = vec!["a"; terms].join("\n+ ");
            format!("select id,\n{sum} as x from orders")
        };
        read(&sum(MAX_DEPTH + 1));
        // The longest could not even be dropped.
        for terms in [MAX_DEPTH + 2, 3000, 50_000] {
            assert_eq!(
                problems(&sum(terms)),
                [(
                    2,
                    "the expression nests more than 100 operations deep; split it up".into()
                )]
            );
        }
        // Parentheses, and `AND` and `OR`, are no operations here.
        let nested = format!("{}a = 1{}", "(b or (b and ".repeat(11), "))".repeat(11));
        let ands = vec![nested.as_str(); 200].join(" and ");
        read(&format!("select id from orders where {ands}"));
    }

    #[test]
    fn a_long_and_chain_is_read() {
        let conditions = vec!["a = 1"; 2000].join(" and ");
        let model = read(&format!("select id from orders where {conditions}"));
        assert_eq!(model.table(), &table("public", "orders"));
    }
}
