//! Syntax tree to checked model: every name found in its scope, every value
//! typed as Postgres types it, and every CTE and nested select folded into the
//! one table they read.

use std::rc::Rc;

use sqlparser::ast::{
    self, BinaryOperator, CaseWhen, FunctionArg, FunctionArgExpr, FunctionArguments, Ident,
    ObjectName, ObjectNamePart, Query, Select, SelectItem, SelectItemQualifiedWildcardKind,
    SetExpr, TableAlias, TableFactor, TableWithJoins, TrimWhereField, UnaryOperator,
    WildcardAdditionalOptions,
};

use super::eval::{self, FailureKind};
use super::expr::{Arith, Compare, Expr, Function, MAX_DEPTH, kind_name, too_deep};
use super::parse::{CastTo, Found, cast_to, interval_text, line_of, name_of, unnest};
use super::plan::{Catalog, CheckedModel, CollationRules, Output, SourceColumn, SourceTable, Uses};
use super::{Model, ModelProblem};
use crate::change::{ColumnSpec, DecimalSize, ValueKind};
use crate::config::problem::suggest;
use crate::value::ValueError;
use crate::value::float::Float;
use crate::value::numeric::Numeric;
use crate::value::text::Ends;
use crate::value::time::{self, Field, Interval};

/// `Collation::id` of the one that a text has unless something says otherwise.
const DEFAULT_COLLATION: u32 = 100;

/// The most parts a model may come to. `COALESCE` and its like repeat their
/// operands, so nesting them doubles the parts at each level: without a limit,
/// a line of SQL could take all the memory there is.
const MAX_PARTS: usize = 1_000_000;

/// The models that hold on the source, and every problem of the others. A model
/// whose table is in neither list of `catalog` is in neither result: the source
/// reports that table itself.
pub fn check_models(models: &[Model], catalog: &Catalog) -> (Vec<CheckedModel>, Vec<ModelProblem>) {
    let mut checked = Vec::new();
    let mut problems = Vec::new();
    for model in models {
        match check(model, models, catalog) {
            Ok(model) => checked.extend(model),
            Err(mut found) => {
                found.sort_by_key(|(line, _)| *line);
                problems.extend(found.into_iter().map(|(line, message)| ModelProblem {
                    path: model.path.clone(),
                    line,
                    message,
                }));
            }
        }
    }
    (checked, problems)
}

fn check(
    model: &Model,
    models: &[Model],
    catalog: &Catalog,
) -> Result<Option<CheckedModel>, Vec<Found>> {
    let parsed = &model.parsed;
    let database = &catalog.database;
    let refused = |message| Err(vec![(parsed.line, message)]);
    if let Some(written) = parsed.database.as_ref().filter(|name| *name != database) {
        return refused(format!(
            "{} is in database {written}, but the source reads database {database}",
            parsed.table
        ));
    }
    if let Some(missing) = catalog.missing.iter().find(|m| m.name == parsed.table) {
        let name = &missing.name.name;
        if *name != model.name && models.iter().any(|other| other.name == *name) {
            return refused(format!(
                "`{name}` is a model; one model cannot read another yet"
            ));
        }
        let hint = missing
            .near
            .as_ref()
            .map(|near| format!(" (did you mean {near}?)"))
            .unwrap_or_default();
        return refused(format!(
            "table {} does not exist in database {database}{hint}",
            parsed.table
        ));
    }
    let Some(table) = catalog.tables.iter().find(|t| t.name == parsed.table) else {
        return Ok(None);
    };

    let mut checker = Checker {
        database,
        table,
        collations: &catalog.collations,
        encoding: &catalog.encoding,
        found: Vec::new(),
        ctes: Vec::new(),
        parts: 0,
    };
    let relation = checker.query(&parsed.query);
    // A model that grew too large lost columns to that.
    let key = match checker.parts {
        0..=MAX_PARTS => checker.key(&relation),
        _ => Vec::new(),
    };
    checker.report_unreadable(&relation);
    if !checker.found.is_empty() {
        return Err(checker.found);
    }
    let outputs = relation.columns.into_iter().filter_map(|column| {
        let value = column.value?;
        Some(Output {
            own_type: value.column.and_then(|c| c.own_type.clone()),
            casts_to_text: value.column.is_some_and(|c| c.casts_to_text),
            spec: ColumnSpec {
                name: column.name,
                kind: value.kind,
                // Simplifying can leave a column alone, as in `coalesce(total)`.
                size: match &value.expr {
                    Expr::Column(name) => {
                        let mut columns = table.columns.iter();
                        let column = columns.find(|column| column.spec.name == *name);
                        column.and_then(|column| column.spec.size)
                    }
                    _ => value.size,
                },
                source_type: value.column.and_then(|c| c.spec.source_type.clone()),
            },
            expr: value.expr,
            line: column.line,
        })
    });
    Ok(Some(CheckedModel {
        name: model.name.clone(),
        path: model.path.clone(),
        sql: model.sql.clone(),
        table: table.name.clone(),
        outputs: outputs.collect(),
        conditions: relation
            .conditions
            .into_iter()
            .map(Rc::unwrap_or_clone)
            .collect(),
        key,
    }))
}

/// Walks one model, collecting its problems.
struct Checker<'a> {
    database: &'a str,
    table: &'a SourceTable,
    collations: &'a [CollationRules],
    encoding: &'a str,
    found: Vec<Found>,
    /// The CTEs in scope where the walk is. A later one hides an earlier one of
    /// its name.
    ctes: Vec<(String, Relation<'a>)>,
    /// How many parts have been made for the model so far, its CTEs' too.
    parts: usize,
}

/// What a query gives, in terms of the source table.
#[derive(Clone, Default)]
struct Relation<'a> {
    columns: Vec<Column<'a>>,
    /// What its rows have passed. A CTE shares them with each one that reads it.
    conditions: Vec<Rc<Expr>>,
    mentions: Mentions<'a>,
    /// Where its `SELECT` is.
    line: usize,
}

#[derive(Clone)]
struct Column<'a> {
    name: String,
    /// Where the name is.
    line: usize,
    /// `None` when a problem was reported instead.
    value: Option<Value<'a>>,
}

/// An expression, and what Postgres knows about it.
#[derive(Clone)]
struct Value<'a> {
    expr: Expr,
    kind: ValueKind,
    /// The column it is, when it is nothing else: then `expr` is an
    /// `Expr::Column`.
    column: Option<&'a SourceColumn>,
    /// What a cast to a `numeric` with a size gave it, until something is computed
    /// from it.
    size: Option<DecimalSize>,
    collation: TextCollation,
    /// Whether it is a text literal and nothing else, which Postgres gives the type
    /// that its place asks for.
    unknown: bool,
    mentions: Mentions<'a>,
}

/// The columns an expression or a set of conditions names.
#[derive(Clone, Default)]
struct Mentions<'a> {
    /// Whether there is any: a column of a CTE counts, even one that is a
    /// constant there.
    any: bool,
    /// Those no model can read, with the line that names each.
    unreadable: Vec<(&'a SourceColumn, usize)>,
}

impl<'a> Mentions<'a> {
    fn add(&mut self, other: Mentions<'a>) {
        self.any |= other.any;
        for found in other.unreadable {
            if !self.unreadable.contains(&found) {
                self.unreadable.push(found);
            }
        }
    }
}

/// Where the collation of a text comes from, by the rules of Postgres's
/// parse_collate.c. It matters because Postgres fails to compare texts without
/// one. Nondeterministic collations never get here.
#[derive(Clone, Copy, PartialEq, Eq)]
enum TextCollation {
    /// It has none: it is no text, or the column of an inner select where two
    /// collations met.
    Unset,
    Default,
    /// A column's own.
    Named(u32),
    /// The one that `collate "C"` gives, which wins over all others.
    Explicit,
    /// Two different ones met in it.
    Mixed,
}

impl TextCollation {
    fn of(column: &SourceColumn) -> TextCollation {
        match &column.uses {
            Uses::Text(collation) if collation.is_default => TextCollation::Default,
            Uses::Text(collation) => TextCollation::Named(collation.id),
            Uses::All | Uses::NullTest | Uses::Nothing => TextCollation::Unset,
        }
    }

    fn and(self, other: TextCollation) -> TextCollation {
        use TextCollation::{Default, Explicit, Mixed, Named, Unset};
        match (self, other) {
            (Explicit, _) | (_, Explicit) => Explicit,
            (Mixed, _) | (_, Mixed) => Mixed,
            (Unset, other) | (other, Unset) => other,
            (Default, other) | (other, Default) => other,
            (Named(a), Named(b)) if a == b => Named(a),
            (Named(_), Named(_)) => Mixed,
        }
    }
}

impl<'a> Value<'a> {
    fn column(column: &'a SourceColumn) -> Value<'a> {
        Value {
            expr: Expr::Column(column.spec.name.clone()),
            kind: column.spec.kind,
            column: Some(column),
            size: None,
            collation: TextCollation::of(column),
            unknown: false,
            mentions: Mentions::default(),
        }
    }

    fn computed(expr: Expr, kind: ValueKind, mentions: Mentions<'a>) -> Value<'a> {
        let collation = match kind {
            ValueKind::Text => TextCollation::Default,
            _ => TextCollation::Unset,
        };
        Value {
            expr,
            kind,
            column: None,
            size: None,
            collation,
            unknown: false,
            mentions,
        }
    }

    fn text_literal(text: String) -> Value<'a> {
        Value {
            unknown: true,
            ..Value::literal(Expr::Text(text), ValueKind::Text)
        }
    }

    fn literal(expr: Expr, kind: ValueKind) -> Value<'a> {
        Value::computed(expr, kind, Mentions::default())
    }

    fn boolean(expr: Expr, mentions: Mentions<'a>) -> Value<'a> {
        Value::computed(expr, ValueKind::Boolean, mentions)
    }

    /// Itself, as the column `name` that `line` names.
    fn named(mut self, name: &str, line: usize) -> Value<'a> {
        self.mentions.any = true;
        // Outside the query that wrote it, a literal is a text, and a collation is
        // the column's own.
        self.unknown = false;
        if self.collation == TextCollation::Explicit {
            self.collation = TextCollation::Named(CollationRules::c().id);
        }
        // Of an unreadable column, the message names the line that has its own
        // name last. Under another name, that is the line that renamed it.
        if let Some(column) = self.column
            && column.unreadable.is_some()
            && (column.spec.name == name || self.mentions.unreadable.is_empty())
        {
            self.mentions.unreadable = vec![(column, line)];
        }
        self
    }

    /// Itself, for Postgres to look at from outside. It settles a collation
    /// there, and leaves a text without one where two met.
    fn settled(mut self) -> Value<'a> {
        if self.collation == TextCollation::Mixed {
            self.collation = TextCollation::Unset;
        }
        self
    }

    /// Itself as an argument of a function that takes a text.
    fn into_text(self) -> Expr {
        self.into_kind(ValueKind::Text)
    }

    fn into_kind(self, kind: ValueKind) -> Expr {
        if self.kind == kind {
            self.expr
        } else {
            Expr::cast(self.expr, kind)
        }
    }
}

/// What a `SELECT` reads from.
#[derive(Default)]
struct Scope<'a> {
    /// The names it goes by: `o.x` finds a path that ends in `o`.
    path: Vec<String>,
    /// How a message names it.
    label: String,
    relation: Relation<'a>,
    /// The line of the `SELECT`, for what has no position of its own.
    line: usize,
}

impl<'a> Checker<'a> {
    fn report(&mut self, line: usize, message: String) {
        let found = (line, message);
        if !self.found.contains(&found) {
            self.found.push(found);
        }
    }

    /// For what the parser refuses. It cannot get here, and if it does, it must
    /// not be taken for something else.
    fn unsupported(&mut self, line: usize, what: impl std::fmt::Display) {
        self.report(line, format!("`{what}` is not supported in a model"));
    }

    fn query(&mut self, query: &Query) -> Relation<'a> {
        let in_scope = self.ctes.len();
        for cte in query.with.iter().flat_map(|with| &with.cte_tables) {
            let mut relation = self.query(&cte.query);
            rename(&mut relation.columns, &cte.alias);
            self.ctes.push((name_of(&cte.alias.name), relation));
        }
        let relation = match query.body.as_ref() {
            SetExpr::Select(select) => self.select(select),
            SetExpr::Query(query) => self.query(query),
            other => {
                self.unsupported(1, other);
                Relation::default()
            }
        };
        self.ctes.truncate(in_scope);
        relation
    }

    fn select(&mut self, select: &Select) -> Relation<'a> {
        let line = select.select_token.0.span.start.line as usize;
        let scope = self.from(&select.from, line);
        let columns = self.outputs(&select.projection, &scope);
        let filter = select
            .selection
            .as_ref()
            .and_then(|filter| self.boolean(filter, &scope));
        let Relation {
            mut conditions,
            mut mentions,
            ..
        } = scope.relation;
        if let (Some(filter), Some(written)) = (filter, &select.selection) {
            mentions.add(filter.mentions);
            let split = eval::conditions(filter.expr);
            // What an `OR` shares, taken out in front, can be one level more.
            if split.iter().any(|condition| condition.depth() > MAX_DEPTH) {
                self.report(line_of(written, line), too_deep());
            }
            conditions.extend(split.into_iter().map(Rc::new));
        }
        Relation {
            columns,
            conditions,
            mentions,
            line,
        }
    }

    fn from(&mut self, from: &[TableWithJoins], line: usize) -> Scope<'a> {
        let (mut scope, alias) = match from {
            [table] if table.joins.is_empty() => match &table.relation {
                TableFactor::Table { name, alias, .. } => (self.table(name), alias.as_ref()),
                TableFactor::Derived {
                    subquery, alias, ..
                } => {
                    let scope = Scope {
                        label: "the nested select".into(),
                        relation: self.query(subquery),
                        ..Scope::default()
                    };
                    (scope, alias.as_ref())
                }
                other => {
                    self.unsupported(line, other);
                    (Scope::default(), None)
                }
            },
            _ => {
                self.unsupported(line, "a join");
                (Scope::default(), None)
            }
        };
        scope.line = line;
        // An alias hides the name.
        if let Some(alias) = alias {
            let name = name_of(&alias.name);
            scope.label = format!("`{name}`");
            scope.path = vec![name];
            rename(&mut scope.relation.columns, alias);
        }
        for column in &mut scope.relation.columns {
            column.value = column.value.take().map(Value::settled);
        }
        scope
    }

    /// What a name in `FROM` stands for: a CTE in scope, or the table the model
    /// reads.
    fn table(&self, name: &ObjectName) -> Scope<'a> {
        if let [ObjectNamePart::Identifier(ident)] = name.0.as_slice() {
            let name = name_of(ident);
            if let Some((_, cte)) = self.ctes.iter().rfind(|(cte, _)| *cte == name) {
                return Scope {
                    label: format!("`{name}`"),
                    path: vec![name],
                    relation: cte.clone(),
                    line: 0,
                };
            }
        }
        let table = self.table;
        let columns = table.columns.iter().map(|column| Column {
            name: column.spec.name.clone(),
            line: 0,
            value: Some(Value::column(column)),
        });
        Scope {
            path: vec![
                self.database.to_string(),
                table.name.schema.clone(),
                table.name.name.clone(),
            ],
            label: table.name.to_string(),
            relation: Relation {
                columns: columns.collect(),
                ..Relation::default()
            },
            line: 0,
        }
    }

    fn outputs(&mut self, projection: &[SelectItem], scope: &Scope<'a>) -> Vec<Column<'a>> {
        let mut columns: Vec<Column<'a>> = Vec::new();
        for item in projection {
            match item {
                SelectItem::UnnamedExpr(expr) => match written_name(expr) {
                    Some(name) => {
                        let line = line_of(expr, scope.line);
                        columns.push(self.output(name, line, expr, scope));
                    }
                    None => self.unsupported(line_of(expr, scope.line), expr),
                },
                SelectItem::ExprWithAlias { expr, alias } => {
                    let line = alias.span.start.line as usize;
                    columns.push(self.output(name_of(alias), line, expr, scope));
                }
                SelectItem::Wildcard(options) => columns.extend(self.star(options, scope)),
                SelectItem::QualifiedWildcard(
                    SelectItemQualifiedWildcardKind::ObjectName(name),
                    options,
                ) => {
                    let parts: Vec<&Ident> =
                        name.0.iter().filter_map(ObjectNamePart::as_ident).collect();
                    if self.is_in_from(&parts, scope) {
                        columns.extend(self.star(options, scope));
                    }
                }
                other => self.unsupported(scope.line, other),
            }
        }
        for (index, column) in columns.iter().enumerate() {
            if columns[..index].iter().any(|c| c.name == column.name) {
                let message = format!("two output columns are named `{}`", column.name);
                self.report(column.line, message);
            }
        }
        columns
    }

    /// The columns `*` stands for.
    fn star(&mut self, options: &WildcardAdditionalOptions, scope: &Scope<'a>) -> Vec<Column<'a>> {
        let line = options.wildcard_token.0.span.start.line as usize;
        let columns = scope.relation.columns.iter().map(|column| Column {
            name: column.name.clone(),
            line,
            value: column
                .value
                .as_ref()
                .and_then(|value| self.copy(line, value))
                .map(|value| value.named(&column.name, line)),
        });
        columns.collect()
    }

    fn output(
        &mut self,
        name: String,
        line: usize,
        expr: &ast::Expr,
        scope: &Scope<'a>,
    ) -> Column<'a> {
        Column {
            name,
            line,
            value: self.value(expr, scope),
        }
    }

    /// The outputs that are the table's key, in key order.
    fn key(&mut self, relation: &Relation<'a>) -> Vec<usize> {
        let mut key = Vec::new();
        let mut lacking = Vec::new();
        for name in &self.table.key {
            let index = relation.columns.iter().position(|output| {
                let column = output.value.as_ref().and_then(|value| value.column);
                column.is_some_and(|column| column.spec.name == *name)
            });
            match index {
                Some(index) => key.push(index),
                None => lacking.push(format!("`{name}`")),
            }
        }
        if !lacking.is_empty() {
            let (columns, them) = match lacking.len() {
                1 => ("column", "it as a plain column"),
                _ => ("columns", "them as plain columns"),
            };
            self.report(
                relation.line,
                format!(
                    "the output lacks key {columns} {} of {}: select {them}",
                    lacking.join(", "),
                    self.table.name
                ),
            );
        }
        key
    }

    /// Reports the columns that reach the output or a condition, and that no
    /// model can read.
    fn report_unreadable(&mut self, relation: &Relation<'a>) {
        let mut mentions = relation.mentions.clone();
        for value in relation.columns.iter().filter_map(|c| c.value.as_ref()) {
            mentions.add(value.mentions.clone());
        }
        for (column, line) in mentions.unreadable {
            let why = column.unreadable.as_deref().unwrap_or_default();
            self.report(line, format!("`{}` {why}", column.spec.name));
        }
    }

    /// Whether `qualifier` names what the `SELECT` reads from.
    fn is_in_from(&mut self, qualifier: &[&Ident], scope: &Scope<'a>) -> bool {
        let names: Vec<String> = qualifier.iter().map(|ident| name_of(ident)).collect();
        let found = scope.path.ends_with(&names);
        if !found {
            let line = qualifier
                .first()
                .map_or(scope.line, |ident| ident.span.start.line as usize);
            let name = names.join(".");
            self.report(line, format!("no table or alias `{name}` in FROM"));
        }
        found
    }

    fn column(&mut self, parts: &[Ident], scope: &Scope<'a>) -> Option<Value<'a>> {
        let (ident, qualifier) = parts.split_last()?;
        let qualifier: Vec<&Ident> = qualifier.iter().collect();
        if !self.is_in_from(&qualifier, scope) {
            return None;
        }
        let name = name_of(ident);
        let line = ident.span.start.line as usize;
        // Postgres refuses a name that two columns have, so the first will do.
        let columns = &scope.relation.columns;
        if let Some(column) = columns.iter().find(|column| column.name == name) {
            let value = self.copy(line, column.value.as_ref()?)?;
            return Some(value.named(&name, line));
        }
        let names: Vec<&str> = columns.iter().map(|c| c.name.as_str()).collect();
        // Any two names as short as `id` are within two edits of each other.
        let near = suggest(&name, &names)
            .filter(|near| name.chars().count() > 2 || near.eq_ignore_ascii_case(&name));
        let hint = near
            .map(|near| format!(" (did you mean `{near}`?)"))
            .unwrap_or_default();
        self.report(
            line,
            format!("{} has no column `{name}`{hint}", scope.label),
        );
        None
    }

    /// Counts `parts` more parts of the model, before they are made. `None` when
    /// they are too many, which the first line that says so reports.
    fn grow(&mut self, line: usize, parts: usize) -> Option<()> {
        let had_room = self.parts <= MAX_PARTS;
        self.parts = self.parts.saturating_add(parts);
        if self.parts <= MAX_PARTS {
            return Some(());
        }
        if had_room {
            self.report(
                line,
                format!(
                    "the model comes to more than {MAX_PARTS} parts once its CTEs, COALESCE, \
                     NULLIF, BETWEEN, CASE, and abs are written out; nest them less deeply"
                ),
            );
        }
        None
    }

    /// Another `value`, if the model has room for it.
    fn copy(&mut self, line: usize, value: &Value<'a>) -> Option<Value<'a>> {
        self.grow(line, value.expr.parts())?;
        Some(value.clone())
    }

    /// `value` as often as `count` says, if the model has room for that.
    fn copies(&mut self, line: usize, value: Value<'a>, count: usize) -> Option<Vec<Value<'a>>> {
        let more = value.expr.parts().saturating_mul(count.saturating_sub(1));
        self.grow(line, more)?;
        Some(vec![value; count])
    }

    /// The value of `expr`, simplified, or `None` when a problem was reported. A
    /// column that comes back may be of a type a model can only select: see
    /// `operand`.
    fn value(&mut self, expr: &ast::Expr, scope: &Scope<'a>) -> Option<Value<'a>> {
        let expr = unnest(expr);
        let line = line_of(expr, scope.line);
        // A name counts as what it stands for.
        if written_name(expr).is_none() {
            self.grow(line, 1)?;
        }
        let value = self.lower(expr, scope)?;
        match eval::fold(value.expr) {
            Ok(simplified) if simplified.depth() > MAX_DEPTH => {
                self.report(line, too_deep());
                None
            }
            Ok(simplified) => Some(Value {
                expr: simplified,
                ..value
            }),
            Err((part, kind)) => {
                self.report(line, always_fails(expr, &part, kind));
                None
            }
        }
    }

    fn lower(&mut self, expr: &ast::Expr, scope: &Scope<'a>) -> Option<Value<'a>> {
        use ast::Expr as E;
        match expr {
            E::Identifier(ident) => self.column(std::slice::from_ref(ident), scope),
            E::CompoundIdentifier(parts) => self.column(parts, scope),
            E::Value(value) => match &value.value {
                ast::Value::Number(..) => self.number(expr, scope),
                ast::Value::Boolean(value) => {
                    Some(Value::literal(Expr::Bool(*value), ValueKind::Boolean))
                }
                ast::Value::SingleQuotedString(text) => Some(Value::text_literal(text.clone())),
                ast::Value::DollarQuotedString(text) => {
                    Some(Value::text_literal(text.value.clone()))
                }
                _ => self.refuse(expr, scope),
            },
            E::UnaryOp { op, expr: inner } => match op {
                UnaryOperator::Minus if integer_literal(expr).is_some() => self.number(expr, scope),
                UnaryOperator::Minus => {
                    let value = self.number_operand(expr, inner, scope)?;
                    let expr = minus(value.kind, value.expr);
                    Some(Value::computed(expr, value.kind, value.mentions))
                }
                UnaryOperator::Not => {
                    let value = self.boolean(inner, scope)?;
                    Some(Value::boolean(Expr::negated(value.expr), value.mentions))
                }
                _ => self.refuse(expr, scope),
            },
            E::BinaryOp { left, op, right } => {
                if matches!(op, BinaryOperator::And | BinaryOperator::Or) {
                    return self.chain(expr, op, scope);
                }
                let line = line_of(expr, scope.line);
                if *op == BinaryOperator::StringConcat {
                    return self.join(expr, left, right, scope);
                }
                match (arithmetic(op), comparison(op)) {
                    (Some(op), _) => self.arithmetic(expr, op, left, right, scope),
                    (_, Some(op)) => self.comparison(line, op, left, right, scope),
                    _ => self.refuse(expr, scope),
                }
            }
            E::IsDistinctFrom(left, right) => {
                let line = line_of(expr, scope.line);
                self.comparison(line, Compare::Distinct, left, right, scope)
            }
            E::IsNotDistinctFrom(left, right) => {
                let line = line_of(expr, scope.line);
                self.comparison(line, Compare::NotDistinct, left, right, scope)
            }
            E::IsNull(inner) => self.null_test(inner, scope),
            E::IsNotNull(inner) => {
                let test = self.null_test(inner, scope)?;
                Some(Value::boolean(Expr::negated(test.expr), test.mentions))
            }
            E::IsTrue(inner) => self.truth_test(inner, true, false, scope),
            E::IsNotTrue(inner) => self.truth_test(inner, true, true, scope),
            E::IsFalse(inner) => self.truth_test(inner, false, false, scope),
            E::IsNotFalse(inner) => self.truth_test(inner, false, true, scope),
            E::IsUnknown(inner) => {
                let value = self.boolean(inner, scope)?;
                Some(Value::boolean(Expr::is_null(value.expr), value.mentions))
            }
            E::IsNotUnknown(inner) => {
                let value = self.boolean(inner, scope)?;
                let test = Expr::negated(Expr::is_null(value.expr));
                Some(Value::boolean(test, value.mentions))
            }
            E::InList {
                expr,
                list,
                negated,
            } => self.in_list(expr, list, *negated, scope),
            E::Between {
                expr,
                negated,
                low,
                high,
            } => self.between(expr, low, high, *negated, scope),
            E::Case {
                case_token: _,
                end_token: _,
                operand,
                conditions,
                else_result,
            } => self.case(
                line_of(expr, scope.line),
                operand.as_deref(),
                conditions,
                else_result.as_deref(),
                scope,
            ),
            E::Cast {
                kind: _,
                expr: inner,
                data_type,
                format: _,
            } => match cast_to(data_type) {
                Some(to) => self.cast(line_of(expr, scope.line), inner, to, scope),
                None => self.refuse(expr, scope),
            },
            E::Function(function) => self.function(expr, function, scope),
            _ => self.special(expr, scope),
        }
    }

    /// `lower` for what has a syntax of its own. It is apart because `lower` calls
    /// itself for each level of an expression, and every arm costs it stack.
    fn special(&mut self, expr: &ast::Expr, scope: &Scope<'a>) -> Option<Value<'a>> {
        use ast::Expr as E;
        match expr {
            E::TypedString(typed) => {
                let text = typed.value.value.clone().into_string();
                match (cast_to(&typed.data_type), text) {
                    (Some(CastTo::Kind(kind)), Some(text)) => {
                        let value = Value::text_literal(text);
                        let line = line_of(expr, scope.line);
                        self.adopted(line, expr, value, kind)
                    }
                    _ => self.refuse(expr, scope),
                }
            }
            E::Like {
                negated,
                any: false,
                expr: value,
                pattern,
                escape_char,
            } => self.like(
                expr,
                (value, pattern),
                escape_char.as_deref(),
                *negated,
                false,
                scope,
            ),
            E::ILike {
                negated,
                any: false,
                expr: value,
                pattern,
                escape_char,
            } => self.like(
                expr,
                (value, pattern),
                escape_char.as_deref(),
                *negated,
                true,
                scope,
            ),
            E::Collate { expr: inner, .. } => self.collate(expr, inner, scope),
            E::AtTimeZone { timestamp, .. } => self.at_utc(expr, timestamp, scope),
            E::Extract {
                field, expr: inner, ..
            } => self.field_of(expr, &field.to_string(), inner, true, scope),
            E::Ceil { expr: inner, .. } => self.rounded(expr, Function::Ceil, &[&**inner], scope),
            E::Floor { expr: inner, .. } => self.rounded(expr, Function::Floor, &[&**inner], scope),
            E::Position { expr: part, r#in } => {
                let arguments = [&**r#in, &**part];
                self.on_texts(expr, Function::Position, &arguments, &[], scope)
            }
            E::Substring {
                expr: value,
                substring_from,
                substring_for,
                ..
            } => {
                // Without a start it is the first character.
                let first = ast::Expr::value(ast::Value::Number("1".into(), false));
                let start = substring_from.as_deref().unwrap_or(&first);
                let numbers: Vec<_> = std::iter::once(start)
                    .chain(substring_for.as_deref())
                    .collect();
                self.on_texts(expr, Function::Substring, &[&**value], &numbers, scope)
            }
            E::Trim {
                trim_where,
                trim_what,
                expr: value,
                trim_characters,
            } => {
                let ends = match trim_where {
                    None | Some(TrimWhereField::Both) => Ends::Both,
                    Some(TrimWhereField::Leading) => Ends::Left,
                    Some(TrimWhereField::Trailing) => Ends::Right,
                };
                let characters = trim_characters.iter().flatten();
                let characters = trim_what.as_deref().into_iter().chain(characters);
                let arguments: Vec<_> = std::iter::once(&**value).chain(characters).collect();
                self.trim(expr, ends, &arguments, scope)
            }
            _ => self.refuse(expr, scope),
        }
    }

    fn refuse(&mut self, expr: &ast::Expr, scope: &Scope<'a>) -> Option<Value<'a>> {
        self.unsupported(line_of(expr, scope.line), expr);
        None
    }

    /// The value of `expr` for anything but selecting it or testing it for NULL,
    /// which not every column allows.
    fn operand(&mut self, expr: &ast::Expr, scope: &Scope<'a>) -> Option<Value<'a>> {
        let value = self.value(expr, scope)?;
        match value.column.and_then(limit) {
            None => Some(value),
            Some(limit) => {
                let line = line_of(expr, scope.line);
                self.report(line, format!("`{}` {limit}", subject(expr)));
                None
            }
        }
    }

    fn boolean(&mut self, expr: &ast::Expr, scope: &Scope<'a>) -> Option<Value<'a>> {
        let line = line_of(expr, scope.line);
        let value = self.operand(expr, scope)?;
        let value = self.adopted(line, expr, value, ValueKind::Boolean)?;
        if value.kind == ValueKind::Boolean {
            return Some(value);
        }
        self.report(
            line,
            format!(
                "`{expr}` is {}, where a boolean is needed",
                kind_name(value.kind)
            ),
        );
        None
    }

    /// `value`, written as `expr`, where Postgres looks for the kind `kind`: a text
    /// literal is read as one, and anything else stays what it is.
    fn adopted(
        &mut self,
        line: usize,
        expr: &ast::Expr,
        value: Value<'a>,
        kind: ValueKind,
    ) -> Option<Value<'a>> {
        let Expr::Text(text) = &value.expr else {
            return Some(value);
        };
        if !value.unknown || kind == ValueKind::Text {
            return Some(value);
        }
        match literal(text, kind) {
            Ok(expr) => Some(Value {
                collation: value.collation,
                ..Value::literal(expr, kind)
            }),
            Err(ValueError::OutOfRange) => {
                let kind = kind_name(kind);
                self.report(line, format!("`{expr}` is out of range for {kind}"));
                None
            }
            Err(_) => {
                let form = match kind {
                    ValueKind::Date => ": write it as '2026-01-31'",
                    ValueKind::Timestamp => ": write it as '2026-01-31 12:30:00'",
                    ValueKind::TimestampTz => {
                        ": write it as '2026-01-31 12:30:00+00', with its offset from UTC, because \
                         without one it depends on the session's time zone"
                    }
                    _ => "",
                };
                let kind = kind_name(kind);
                self.report(line, format!("`{expr}` is not read as {kind}{form}"));
                None
            }
        }
    }

    /// Two operands that meet: a text literal takes the kind of the other.
    fn met(
        &mut self,
        line: usize,
        (left, left_value): (&ast::Expr, Value<'a>),
        (right, right_value): (&ast::Expr, Value<'a>),
    ) -> Option<(Value<'a>, Value<'a>)> {
        match (left_value.unknown, right_value.unknown) {
            (true, false) => {
                let left_value = self.adopted(line, left, left_value, right_value.kind)?;
                Some((left_value, right_value))
            }
            (false, true) => {
                let right_value = self.adopted(line, right, right_value, left_value.kind)?;
                Some((left_value, right_value))
            }
            _ => Some((left_value, right_value)),
        }
    }

    /// The value of `expr`, an operand of `whole`, which computes with numbers.
    fn number_operand(
        &mut self,
        whole: &ast::Expr,
        expr: &ast::Expr,
        scope: &Scope<'a>,
    ) -> Option<Value<'a>> {
        let value = self.operand(expr, scope)?;
        if is_number(value.kind) {
            return Some(value);
        }
        self.report(
            line_of(whole, scope.line),
            format!("`{whole}` needs numbers, not {}", kind_name(value.kind)),
        );
        None
    }

    /// A number with its minus signs: an `integer` if it fits, else a `bigint`, and
    /// a `numeric` if it fits neither or has a point or an exponent.
    fn number(&mut self, expr: &ast::Expr, scope: &Scope<'a>) -> Option<Value<'a>> {
        let written = integer_literal(expr);
        if let Some(number) = written.and_then(|number| i64::try_from(number).ok()) {
            let kind = match i32::try_from(number) {
                Ok(_) => ValueKind::Int32,
                Err(_) => ValueKind::Int64,
            };
            return Some(Value::literal(Expr::Int(number, kind), kind));
        }
        let digits = match (written, unnest(expr)) {
            (Some(number), _) => number.to_string(),
            (None, ast::Expr::Value(value)) => value.value.to_string(),
            _ => return self.refuse(expr, scope),
        };
        let line = line_of(expr, scope.line);
        match literal(&digits, ValueKind::Numeric) {
            Ok(value) => Some(Value::literal(value, ValueKind::Numeric)),
            Err(_) => {
                self.report(line, format!("`{expr}` is not a number that a model reads"));
                None
            }
        }
    }

    /// The `AND` or `OR` of every operand of a chain, however long: sqlparser
    /// nests it to the left, one level for each.
    fn chain(
        &mut self,
        root: &ast::Expr,
        op: &BinaryOperator,
        scope: &Scope<'a>,
    ) -> Option<Value<'a>> {
        let mut parts = Vec::new();
        let mut mentions = Mentions::default();
        let mut complete = true;
        let mut rest = vec![root];
        while let Some(expr) = rest.pop() {
            match unnest(expr) {
                ast::Expr::BinaryOp {
                    left,
                    op: inner,
                    right,
                } if inner == op => rest.extend([&**right, &**left]),
                _ => match self.boolean(expr, scope) {
                    Some(value) => {
                        parts.push(value.expr);
                        mentions.add(value.mentions);
                    }
                    None => complete = false,
                },
            }
        }
        let expr = match op {
            BinaryOperator::And => Expr::all(parts),
            _ => Expr::any(parts),
        };
        complete.then(|| Value::boolean(expr, mentions))
    }

    fn arithmetic(
        &mut self,
        whole: &ast::Expr,
        op: Arith,
        left: &ast::Expr,
        right: &ast::Expr,
        scope: &Scope<'a>,
    ) -> Option<Value<'a>> {
        let line = line_of(whole, scope.line);
        match (interval_text(left), interval_text(right), op) {
            (None, Some(text), Arith::Add | Arith::Subtract) => {
                let negate = op == Arith::Subtract;
                return self.plus_interval(whole, left, &text, negate, scope);
            }
            (Some(text), None, Arith::Add) => {
                return self.plus_interval(whole, right, &text, false, scope);
            }
            _ => {}
        }
        let left_value = self.operand(left, scope);
        let right_value = self.operand(right, scope);
        self.calculated(line, whole, op, (left, left_value?), (right, right_value?))
    }

    /// `whole`, given its operands as written and as read.
    fn calculated(
        &mut self,
        line: usize,
        whole: &ast::Expr,
        op: Arith,
        left: (&ast::Expr, Value<'a>),
        right: (&ast::Expr, Value<'a>),
    ) -> Option<Value<'a>> {
        use ValueKind::{Date, Int16, Int32, Timestamp, TimestampTz};
        let (a, b) = self.met(line, left, right)?;
        let mut mentions = a.mentions.clone();
        mentions.add(b.mentions.clone());
        let days = |function, date: Value<'a>, days: Value<'a>, mentions| {
            let arguments = vec![date.expr, days.into_kind(Int32)];
            Some(Value::computed(
                Expr::Call(function, arguments),
                Date,
                mentions,
            ))
        };
        match (op, a.kind, b.kind) {
            (Arith::Add, Date, Int16 | Int32) => return days(Function::AddDays, a, b, mentions),
            (Arith::Add, Int16 | Int32, Date) => return days(Function::AddDays, b, a, mentions),
            (Arith::Subtract, Date, Int16 | Int32) => {
                return days(Function::SubtractDays, a, b, mentions);
            }
            (Arith::Subtract, Date, Date) => {
                let expr = Expr::Call(Function::DaysBetween, vec![a.expr, b.expr]);
                return Some(Value::computed(expr, Int32, mentions));
            }
            (Arith::Subtract, Date | Timestamp | TimestampTz, Date | Timestamp | TimestampTz) => {
                self.report(
                    line,
                    format!(
                        "`{whole}` is an interval, which a model cannot compute with; subtract \
                         `extract(epoch from ...)` of the two to get seconds"
                    ),
                );
                return None;
            }
            _ => {}
        }
        for value in [&a, &b] {
            if !is_number(value.kind) {
                let kind = kind_name(value.kind);
                self.report(line, format!("`{whole}` needs numbers, not {kind}"));
                return None;
            }
        }
        let kind = wider(a.kind, b.kind);
        if op == Arith::Remainder && matches!(kind, ValueKind::Float32 | ValueKind::Float64) {
            let kind = kind_name(kind);
            self.report(line, format!("`{whole}`: `%` does not take {kind}"));
            return None;
        }
        let expr = Expr::arith(op, a.into_kind(kind), b.into_kind(kind));
        Some(Value::computed(expr, kind, mentions))
    }

    /// `whole`, which moves the date or timestamp `value` by the interval `text`.
    fn plus_interval(
        &mut self,
        whole: &ast::Expr,
        value: &ast::Expr,
        text: &str,
        negate: bool,
        scope: &Scope<'a>,
    ) -> Option<Value<'a>> {
        let line = line_of(whole, scope.line);
        let interval = time::read_interval(text).and_then(|interval| match negate {
            true => interval.negated(),
            false => Ok(interval),
        });
        let value = self.operand(value, scope);
        let interval: Interval = match interval {
            Ok(interval) => interval,
            Err(_) => {
                self.report(
                    line,
                    format!("`{text}` is not read as an interval: write it as '1 year 2 days'"),
                );
                return None;
            }
        };
        let value = value?;
        match value.kind {
            ValueKind::Date | ValueKind::Timestamp => {
                let mentions = value.mentions.clone();
                let timestamp = value.into_kind(ValueKind::Timestamp);
                let expr = Expr::Call(Function::AddInterval(interval), vec![timestamp]);
                Some(Value::computed(expr, ValueKind::Timestamp, mentions))
            }
            ValueKind::TimestampTz => self.zoned(line, whole),
            kind => {
                let kind = kind_name(kind);
                self.report(
                    line,
                    format!("`{whole}` needs a date or a timestamp, not {kind}"),
                );
                None
            }
        }
    }

    /// Refuses `whole`, which depends on the session's time zone.
    fn zoned(&mut self, line: usize, whole: &ast::Expr) -> Option<Value<'a>> {
        self.report(
            line,
            format!(
                "`{whole}` depends on the session's time zone; turn the timestamp with time zone \
                 into one without, with `at time zone 'UTC'`"
            ),
        );
        None
    }

    fn comparison(
        &mut self,
        line: usize,
        op: Compare,
        left: &ast::Expr,
        right: &ast::Expr,
        scope: &Scope<'a>,
    ) -> Option<Value<'a>> {
        let left_value = self.operand(left, scope);
        let right_value = self.operand(right, scope);
        self.compare(line, op, (left, left_value?), (right, right_value?))
    }

    /// Compares two operands, each given as written and as read.
    fn compare(
        &mut self,
        line: usize,
        op: Compare,
        (left, left_value): (&ast::Expr, Value<'a>),
        (right, right_value): (&ast::Expr, Value<'a>),
    ) -> Option<Value<'a>> {
        let (left_value, right_value) = self.met(line, (left, left_value), (right, right_value))?;
        let kinds = (left_value.kind, right_value.kind);
        let mut mentions = left_value.mentions.clone();
        mentions.add(right_value.mentions.clone());
        let orders = matches!(op, Compare::Lt | Compare::Le | Compare::Gt | Compare::Ge);
        let whole = || format!("`{left} {} {right}`", symbol(op));
        let kind = match kinds {
            (a, b) if a == b => a,
            (a, b) if is_number(a) && is_number(b) => wider(a, b),
            (ValueKind::Date, ValueKind::Timestamp) | (ValueKind::Timestamp, ValueKind::Date) => {
                let among = |value: Value<'a>| match value.kind {
                    ValueKind::Date => Expr::Call(Function::AmongTimestamps, vec![value.expr]),
                    _ => value.expr,
                };
                let expr = Expr::compare(op, among(left_value), among(right_value));
                return Some(Value::boolean(expr, mentions));
            }
            (ValueKind::TimestampTz, ValueKind::Date | ValueKind::Timestamp)
            | (ValueKind::Date | ValueKind::Timestamp, ValueKind::TimestampTz) => {
                self.report(
                    line,
                    format!(
                        "{} depends on the session's time zone; turn the timestamp with time zone \
                         into one without, with `at time zone 'UTC'`",
                        whole()
                    ),
                );
                return None;
            }
            (a, b) => {
                let hint = match (a, b) {
                    (ValueKind::Char, ValueKind::Text) | (ValueKind::Text, ValueKind::Char) => {
                        ", which treat blanks at the end differently; cast both to text"
                    }
                    _ => "",
                };
                self.report(
                    line,
                    format!(
                        "{} compares {} with {}{hint}",
                        whole(),
                        kind_name(a),
                        kind_name(b)
                    ),
                );
                return None;
            }
        };
        if kind == ValueKind::Enum && orders {
            self.report(
                line,
                format!(
                    "{} orders the labels of an enum, which a model cannot",
                    whole()
                ),
            );
            return None;
        }
        if matches!(kind, ValueKind::Text | ValueKind::Char) {
            // Two texts that lost their collations in an inner select have
            // none here either.
            let collation = left_value.collation.and(right_value.collation);
            let rules = self.rules(line, collation, &whole())?;
            if orders {
                self.characters(line, &whole())?;
            }
            if orders && !rules.byte_order {
                let text = match (left_value.column, right_value.column) {
                    (None, Some(_)) => right,
                    _ => left,
                };
                self.report(
                    line_of(text, line),
                    format!(
                        "`{}` is ordered by the collation {}, whose rules slip-stream does not \
                         have; write `{} collate \"C\"` to order it by character code",
                        subject(text),
                        rules.name,
                        subject(text)
                    ),
                );
                return None;
            }
        }
        Some(Value::boolean(
            Expr::compare(op, left_value.into_kind(kind), right_value.into_kind(kind)),
            mentions,
        ))
    }

    /// Refuses `whole`, which counts, orders, or changes the characters of a text,
    /// unless the source has them as slip-stream does. Another encoding orders its
    /// bytes in another way, and `SQL_ASCII` takes each byte for a character.
    fn characters(&mut self, line: usize, whole: &str) -> Option<()> {
        if self.encoding == "UTF8" {
            return Some(());
        }
        let encoding = self.encoding;
        self.report(
            line,
            format!(
                "{whole} works with the characters of a text, which a model can only do in a \
                 database with the encoding UTF8, and this one has {encoding}"
            ),
        );
        None
    }

    /// What decides about the texts that `whole` puts together. `None`, and a
    /// problem, when Postgres does not know either.
    fn rules(
        &mut self,
        line: usize,
        collation: TextCollation,
        whole: &str,
    ) -> Option<CollationRules> {
        let id = match collation {
            TextCollation::Explicit => return Some(CollationRules::c()),
            TextCollation::Default => None,
            TextCollation::Named(id) => Some(id),
            TextCollation::Mixed | TextCollation::Unset => {
                self.report(
                    line,
                    format!("{whole} compares two collations, which Postgres refuses"),
                );
                return None;
            }
        };
        let id = id.unwrap_or(DEFAULT_COLLATION);
        if id == CollationRules::c().id {
            return Some(CollationRules::c());
        }
        let known = self.collations.iter().find(|rules| rules.id == id);
        // One the source says nothing of is one that cannot be followed.
        Some(known.cloned().unwrap_or_else(|| CollationRules {
            id,
            name: "of its column".into(),
            byte_order: false,
            case: None,
        }))
    }

    fn null_test(&mut self, expr: &ast::Expr, scope: &Scope<'a>) -> Option<Value<'a>> {
        let value = match self.value(expr, scope)? {
            // Refused, with why.
            value if value.column.is_some_and(|c| c.uses == Uses::Nothing) => {
                self.operand(expr, scope)?
            }
            value => value,
        };
        Some(Value::boolean(Expr::is_null(value.expr), value.mentions))
    }

    /// `x IS TRUE` is `x IS NOT DISTINCT FROM true`, and so for `FALSE`.
    fn truth_test(
        &mut self,
        expr: &ast::Expr,
        truth: bool,
        negated: bool,
        scope: &Scope<'a>,
    ) -> Option<Value<'a>> {
        let value = self.boolean(expr, scope)?;
        let test = Expr::compare(Compare::NotDistinct, value.expr, Expr::Bool(truth));
        // The cast does nothing but tell the two apart, as Postgres does.
        let test = Expr::cast(test, ValueKind::Boolean);
        let test = if negated { Expr::negated(test) } else { test };
        Some(Value::boolean(test, value.mentions))
    }

    /// `x IN (a, b)` is `x = a OR x = b`, and `NOT IN` is `<>` under `AND`.
    fn in_list(
        &mut self,
        expr: &ast::Expr,
        list: &[ast::Expr],
        negated: bool,
        scope: &Scope<'a>,
    ) -> Option<Value<'a>> {
        let value = self.operand(expr, scope);
        let mut items: Vec<_> = list
            .iter()
            .map(|item| (item, self.operand(item, scope)))
            .collect();
        // The array that Postgres makes of the items below has one type, which the
        // value on the left has a say in: `r IN (1.1, 2.2)` compares a `real` with
        // two others, and `r = 1.1` with a `double precision`.
        if let Some(value) = &value {
            let is_in_array = |item: &Value<'a>| !item.mentions.any;
            let in_array: Vec<&Value<'a>> = items
                .iter()
                .filter_map(|(_, item)| item.as_ref())
                .filter(|item| is_in_array(item))
                .collect();
            let kind = union(std::iter::once(value).chain(in_array.iter().copied()));
            if let (true, Some(kind)) = (in_array.len() > 1, kind) {
                for (written, item) in &mut items {
                    let line = line_of(written, scope.line);
                    *item = match item.take() {
                        Some(value) if is_in_array(&value) => self
                            .adopted(line, written, value, kind)
                            .map(|value| self.cast_constant(value, kind)),
                        item => item,
                    };
                }
            }
        }
        let values = self.copies(line_of(expr, scope.line), value?, items.len())?;
        let op = if negated { Compare::Ne } else { Compare::Eq };
        let mut tests = Vec::with_capacity(items.len());
        for (value, (item, item_value)) in values.into_iter().zip(items) {
            let test = item_value.and_then(|item_value| {
                let line = line_of(item, scope.line);
                let any = item_value.mentions.any;
                let test = self.compare(line, op, (expr, value), (item, item_value))?;
                Some((any, test))
            });
            tests.push(test);
        }
        let tests = tests.into_iter().collect::<Option<Vec<_>>>()?;
        // Postgres makes one array of the items that name no column, when
        // there are at least two, and tries it first. That decides whether
        // `n IN (10 / n, 0, 5)` fails for an `n` of 0.
        let has_array = tests.iter().filter(|(any, _)| !any).count() > 1;
        let mut mentions = Mentions::default();
        let (mut array, mut parts) = (Vec::new(), Vec::new());
        for (any, test) in tests {
            mentions.add(test.mentions);
            match test.expr {
                Expr::Compare(_, value, item) if has_array && !any => {
                    array.push(Expr::Compare(Compare::Eq, value, item));
                }
                test => parts.push(test),
            }
        }
        if has_array {
            // The cast does nothing but keep an `AND` or `OR` around it from
            // taking the array apart, as Postgres never does.
            let found = Expr::cast(Expr::any(array), ValueKind::Boolean);
            let found = if negated { Expr::negated(found) } else { found };
            parts.insert(0, found);
        }
        let expr = if negated {
            Expr::all(parts)
        } else {
            Expr::any(parts)
        };
        Some(Value::boolean(expr, mentions))
    }

    /// A constant of an `IN` list, in the kind of all of them.
    fn cast_constant(&mut self, value: Value<'a>, kind: ValueKind) -> Value<'a> {
        if value.kind == kind {
            return value;
        }
        let (collation, mentions) = (value.collation, value.mentions.clone());
        let expr = value.into_kind(kind);
        // One that fails is left to the comparison, which is simplified and reports it.
        let expr = eval::fold(expr.clone()).unwrap_or(expr);
        Value {
            collation,
            ..Value::computed(expr, kind, mentions)
        }
    }

    /// `x BETWEEN a AND b` is `x >= a AND x <= b`, and `NOT BETWEEN` is
    /// `x < a OR x > b`.
    fn between(
        &mut self,
        expr: &ast::Expr,
        low: &ast::Expr,
        high: &ast::Expr,
        negated: bool,
        scope: &Scope<'a>,
    ) -> Option<Value<'a>> {
        let value = self.operand(expr, scope);
        let low_value = self.operand(low, scope);
        let high_value = self.operand(high, scope);
        let (value, low_value, high_value) = (value?, low_value?, high_value?);
        let (from, to) = if negated {
            (Compare::Lt, Compare::Gt)
        } else {
            (Compare::Ge, Compare::Le)
        };
        let line = line_of(expr, scope.line);
        let again = self.copy(line, &value)?;
        let from = self.compare(line, from, (expr, value), (low, low_value));
        let to = self.compare(line, to, (expr, again), (high, high_value));
        let (from, to) = (from?, to?);
        let mut mentions = from.mentions;
        mentions.add(to.mentions);
        let parts = vec![from.expr, to.expr];
        let expr = if negated {
            Expr::any(parts)
        } else {
            Expr::all(parts)
        };
        Some(Value::boolean(expr, mentions))
    }

    fn case(
        &mut self,
        line: usize,
        operand: Option<&ast::Expr>,
        arms: &[CaseWhen],
        otherwise: Option<&ast::Expr>,
        scope: &Scope<'a>,
    ) -> Option<Value<'a>> {
        // One for each arm.
        let mut operand = operand.map(|expr| {
            let value = self.operand(expr, scope).map(Value::settled);
            let copies = value.and_then(|value| self.copies(line, value, arms.len()));
            (expr, copies.unwrap_or_default().into_iter())
        });
        let mut complete = true;
        let mut mentions = Mentions::default();
        let (mut conditions, mut results) = (Vec::new(), Vec::new());
        for CaseWhen { condition, result } in arms {
            let test = match &mut operand {
                None => self.boolean(condition, scope),
                Some((expr, values)) => {
                    let when = self.operand(condition, scope);
                    match (values.next(), when) {
                        (Some(value), Some(when)) => self.compare(
                            line_of(condition, line),
                            Compare::Eq,
                            (expr, value),
                            (condition, when),
                        ),
                        _ => None,
                    }
                }
            };
            match test {
                Some(test) => {
                    mentions.add(test.mentions);
                    conditions.push(test.expr);
                }
                None => complete = false,
            }
            match self.operand(result, scope) {
                Some(value) => results.push((result, value)),
                None => complete = false,
            }
        }
        if let Some(otherwise) = otherwise {
            match self.operand(otherwise, scope) {
                Some(value) => results.push((otherwise, value)),
                None => complete = false,
            }
        }
        let mut results = self.results(line, "CASE", results)?;
        if !complete {
            return None;
        }
        let last = otherwise.and_then(|_| results.exprs.pop());
        let results_of_arms = std::mem::take(&mut results.exprs);
        let arms = conditions.into_iter().zip(results_of_arms).collect();
        results.mentions.add(mentions);
        Some(results.of_case(arms, last))
    }

    /// The results of a `CASE` or `COALESCE`, each with how it is written, brought to
    /// their common kind.
    fn results(
        &mut self,
        line: usize,
        what: &str,
        values: Vec<(&ast::Expr, Value<'a>)>,
    ) -> Option<Results<'a>> {
        let mut collation = TextCollation::Unset;
        let mut mentions = Mentions::default();
        for (_, value) in &values {
            collation = collation.and(value.collation);
            mentions.add(value.mentions.clone());
        }
        let Some(kind) = union(values.iter().map(|(_, value)| value)) else {
            let mut kinds: Vec<ValueKind> = Vec::new();
            for (_, value) in values.iter().filter(|(_, value)| !value.unknown) {
                if !kinds.contains(&value.kind) {
                    kinds.push(value.kind);
                }
            }
            let other = kinds
                .iter()
                .find(|kind| kinds[0] != **kind && (!is_number(kinds[0]) || !is_number(**kind)));
            let (first, other) = (kinds[0], other.copied().unwrap_or(kinds[0]));
            self.report(
                line,
                format!(
                    "`{what}` gives both {} and {}",
                    kind_name(first),
                    kind_name(other)
                ),
            );
            return None;
        };
        let mut exprs = Vec::with_capacity(values.len());
        for (written, value) in values {
            exprs.push(self.adopted(line, written, value, kind)?.into_kind(kind));
        }
        Some(Results {
            exprs,
            kind,
            collation,
            mentions,
        })
    }

    fn cast(
        &mut self,
        line: usize,
        expr: &ast::Expr,
        to: CastTo,
        scope: &Scope<'a>,
    ) -> Option<Value<'a>> {
        use ValueKind::{Boolean, Date, Int32, Numeric, Text, Timestamp, TimestampTz};
        let kind = match to {
            CastTo::Kind(kind) => kind,
            CastTo::Numeric { .. } => Numeric,
        };
        let value = self.value(expr, scope)?;
        // The text of a column without a kind is what it travels as.
        let is_its_text = kind == Text
            && value
                .column
                .is_some_and(|column| column.casts_to_text && column.uses == Uses::NullTest);
        if is_its_text {
            return Some(Value::computed(
                Expr::cast(value.expr, Text),
                Text,
                value.mentions,
            ));
        }
        if value.column.and_then(limit).is_some() {
            return self.operand(expr, scope);
        }
        let value = self.adopted(line, expr, value, kind)?;
        if value.kind != kind
            && value.kind == TimestampTz
            && matches!(kind, Date | Timestamp | Text)
        {
            let whole = format!("a cast of `{expr}` to {}", kind_name(kind));
            self.report(
                line,
                format!(
                    "{whole} depends on the session's time zone; turn it into a timestamp without \
                     time zone first, with `at time zone 'UTC'`"
                ),
            );
            return None;
        }
        let allowed = match (value.kind, kind) {
            (from, to) if from == to || (is_number(from) && is_number(to)) => true,
            (Int32, Boolean) | (Boolean, Int32) => true,
            (Date, Timestamp) | (Timestamp, Date) => true,
            (_, Text) => true,
            _ => false,
        };
        if !allowed {
            self.report(
                line,
                format!(
                    "a cast from {} to {} is not supported in a model",
                    kind_name(value.kind),
                    kind_name(kind)
                ),
            );
            return None;
        }
        if let CastTo::Numeric { precision, scale } = to {
            let mentions = value.mentions.clone();
            let function = Function::Fit { precision, scale };
            let expr = Expr::Call(function, vec![value.into_kind(Numeric)]);
            return Some(Value {
                size: DecimalSize::of(precision, scale),
                ..Value::computed(expr, Numeric, mentions)
            });
        }
        // To Postgres this is no operation. It stays on a column and on a text,
        // where it can change the type that the output is declared with.
        if value.kind == kind && kind != Text && value.column.is_none() {
            return Some(value);
        }
        let was = (value.kind, value.collation);
        let mut cast = Value::computed(Expr::cast(value.expr, kind), kind, value.mentions);
        // A text keeps its collation through a cast to `text`.
        if let (Text | ValueKind::Char, collation) = was
            && kind == Text
        {
            cast.collation = collation;
        }
        Some(cast)
    }

    /// `x collate "C"`, the only collation that `parse` lets through.
    fn collate(
        &mut self,
        whole: &ast::Expr,
        expr: &ast::Expr,
        scope: &Scope<'a>,
    ) -> Option<Value<'a>> {
        // Also one whose own collation a model cannot compare by.
        let value = self.value(expr, scope)?;
        if !matches!(value.kind, ValueKind::Text | ValueKind::Char)
            || value
                .column
                .is_some_and(|c| matches!(c.uses, Uses::NullTest | Uses::Nothing))
        {
            let kind = value
                .column
                .map_or(kind_name(value.kind), SourceColumn::declared);
            let message = format!("`{whole}` needs a text, not {kind}");
            self.report(line_of(whole, scope.line), message);
            return None;
        }
        let kind = value.kind;
        Some(Value {
            collation: TextCollation::Explicit,
            // The cast does nothing but tell it from the column itself, whose limits
            // it does not have.
            ..Value::computed(Expr::cast(value.expr, kind), kind, value.mentions)
        })
    }

    /// `x at time zone 'UTC'`, the only zone that `parse` lets through.
    fn at_utc(
        &mut self,
        whole: &ast::Expr,
        expr: &ast::Expr,
        scope: &Scope<'a>,
    ) -> Option<Value<'a>> {
        let value = self.operand(expr, scope)?;
        let to = match value.kind {
            ValueKind::Timestamp => ValueKind::TimestampTz,
            ValueKind::TimestampTz => ValueKind::Timestamp,
            kind => {
                let kind = kind_name(kind);
                let message = format!("`{whole}` needs a timestamp, not {kind}");
                self.report(line_of(whole, scope.line), message);
                return None;
            }
        };
        let expr = Expr::Call(Function::AtUtc { to }, vec![value.expr]);
        Some(Value::computed(expr, to, value.mentions))
    }

    /// `extract` or, without `extracts`, `date_part` of the field `name`.
    fn field_of(
        &mut self,
        whole: &ast::Expr,
        name: &str,
        expr: &ast::Expr,
        extracts: bool,
        scope: &Scope<'a>,
    ) -> Option<Value<'a>> {
        let line = line_of(whole, scope.line);
        let value = self.operand(expr, scope)?;
        let Some(field) = Field::named(name) else {
            self.report(line, format!("`{whole}`: a model cannot take `{name}` out"));
            return None;
        };
        match value.kind {
            ValueKind::Timestamp => {}
            ValueKind::Date if !field.is_of_a_day() || !extracts => {}
            ValueKind::Date => {
                self.report(line, format!("`{whole}`: a date has no {name}"));
                return None;
            }
            // Seconds since 1970 are the same everywhere.
            ValueKind::TimestampTz if field == Field::Epoch => {}
            ValueKind::TimestampTz => return self.zoned(line, whole),
            kind => {
                let kind = kind_name(kind);
                let message = format!("`{whole}` needs a date or a timestamp, not {kind}");
                self.report(line, message);
                return None;
            }
        }
        let mentions = value.mentions.clone();
        let (function, argument, kind) = match (extracts, value.kind) {
            (true, _) => (Function::Extract(field), value.expr, ValueKind::Numeric),
            (false, ValueKind::Date) => (
                Function::DatePart(field),
                value.into_kind(ValueKind::Timestamp),
                ValueKind::Float64,
            ),
            (false, _) => (Function::DatePart(field), value.expr, ValueKind::Float64),
        };
        Some(Value::computed(
            Expr::Call(function, vec![argument]),
            kind,
            mentions,
        ))
    }

    fn date_trunc(
        &mut self,
        whole: &ast::Expr,
        name: &str,
        expr: &ast::Expr,
        scope: &Scope<'a>,
    ) -> Option<Value<'a>> {
        let line = line_of(whole, scope.line);
        let value = self.operand(expr, scope)?;
        let Some(field) = Field::named(name).filter(|field| field.truncates()) else {
            self.report(line, format!("`{whole}`: a model cannot cut to `{name}`"));
            return None;
        };
        match value.kind {
            ValueKind::Timestamp => {
                let expr = Expr::Call(Function::DateTrunc(field), vec![value.expr]);
                Some(Value::computed(expr, ValueKind::Timestamp, value.mentions))
            }
            ValueKind::TimestampTz => self.zoned(line, whole),
            // Postgres makes a `timestamptz` of it.
            ValueKind::Date => {
                self.report(
                    line,
                    format!(
                        "`{whole}` depends on the session's time zone; cast the date to timestamp"
                    ),
                );
                None
            }
            kind => {
                let kind = kind_name(kind);
                self.report(line, format!("`{whole}` needs a timestamp, not {kind}"));
                None
            }
        }
    }

    /// A function that gives a whole number, or `round` and `trunc` to some digits.
    fn rounded(
        &mut self,
        whole: &ast::Expr,
        function: Function,
        arguments: &[&ast::Expr],
        scope: &Scope<'a>,
    ) -> Option<Value<'a>> {
        let line = line_of(whole, scope.line);
        let value = self.number_operand(whole, arguments.first()?, scope)?;
        let is_float = matches!(value.kind, ValueKind::Float32 | ValueKind::Float64);
        let mut mentions = value.mentions.clone();
        let kind = match (value.kind, arguments.get(1)) {
            (ValueKind::Numeric, _) => ValueKind::Numeric,
            (_, Some(_)) if !is_float => ValueKind::Numeric,
            (_, Some(_)) => {
                let kind = kind_name(value.kind);
                self.report(
                    line,
                    format!("`{whole}` needs a numeric, not {kind}; cast it to numeric"),
                );
                return None;
            }
            (_, None) => ValueKind::Float64,
        };
        let mut values = vec![value.into_kind(kind)];
        if let Some(digits) = arguments.get(1) {
            let digits = self.count(whole, digits, scope)?;
            mentions.add(digits.mentions.clone());
            values.push(digits.expr);
        }
        Some(Value::computed(
            Expr::Call(function, values),
            kind,
            mentions,
        ))
    }

    /// The value of `expr`, which `whole` takes as an `integer`.
    fn count(
        &mut self,
        whole: &ast::Expr,
        expr: &ast::Expr,
        scope: &Scope<'a>,
    ) -> Option<Value<'a>> {
        let line = line_of(whole, scope.line);
        let value = self.operand(expr, scope)?;
        let value = self.adopted(line, expr, value, ValueKind::Int32)?;
        if !matches!(value.kind, ValueKind::Int16 | ValueKind::Int32) {
            let kind = kind_name(value.kind);
            self.report(
                line,
                format!("`{whole}` takes an integer where it has {kind}"),
            );
            return None;
        }
        let mentions = value.mentions.clone();
        let expr = value.into_kind(ValueKind::Int32);
        Some(Value::computed(expr, ValueKind::Int32, mentions))
    }

    /// The value of `expr`, which `whole` takes as a `text`.
    fn text(
        &mut self,
        whole: &ast::Expr,
        expr: &ast::Expr,
        scope: &Scope<'a>,
    ) -> Option<Value<'a>> {
        let value = self.operand(expr, scope)?;
        if matches!(value.kind, ValueKind::Text | ValueKind::Char) {
            return Some(value);
        }
        let kind = kind_name(value.kind);
        self.report(
            line_of(whole, scope.line),
            format!("`{whole}` needs a text, not {kind}"),
        );
        None
    }

    /// `function` of `texts` and then `counts`.
    fn on_texts(
        &mut self,
        whole: &ast::Expr,
        function: Function,
        texts: &[&ast::Expr],
        counts: &[&ast::Expr],
        scope: &Scope<'a>,
    ) -> Option<Value<'a>> {
        // `substring(x, '2')` is a regular expression to Postgres, and `substr` is not.
        let is_short = matches!(
            whole,
            ast::Expr::Substring {
                shorthand: true,
                ..
            }
        );
        if function == Function::Substring
            && !is_short
            && let Some(pattern) = counts.iter().find(|count| is_text_literal(count))
        {
            self.report(
                line_of(whole, scope.line),
                format!(
                    "`{whole}` takes {pattern} for a pattern, which a model cannot; write a \
                     position as a number"
                ),
            );
            return None;
        }
        let texts: Vec<_> = texts
            .iter()
            .map(|expr| self.text(whole, expr, scope))
            .collect();
        let counts: Vec<_> = counts
            .iter()
            .map(|expr| self.count(whole, expr, scope))
            .collect();
        let texts = texts.into_iter().collect::<Option<Vec<_>>>()?;
        let counts = counts.into_iter().collect::<Option<Vec<_>>>()?;
        let mut collation = TextCollation::Unset;
        let mut mentions = Mentions::default();
        for value in texts.iter().chain(&counts) {
            collation = collation.and(value.collation);
            mentions.add(value.mentions.clone());
        }
        // Whether two texts are the same is the collation's matter too.
        let compares = matches!(
            function,
            Function::Position
                | Function::Replace
                | Function::SplitPart
                | Function::StartsWith
                | Function::Like
        );
        if compares {
            self.rules(line_of(whole, scope.line), collation, &format!("`{whole}`"))?;
        }
        if !matches!(function, Function::Join | Function::Concat) {
            self.characters(line_of(whole, scope.line), &format!("`{whole}`"))?;
        }
        let kind = function.kind(ValueKind::Text);
        let values = texts.into_iter().map(Value::into_text);
        let values = values
            .chain(counts.into_iter().map(|value| value.expr))
            .collect();
        let result = Value::computed(Expr::Call(function, values), kind, mentions);
        Some(match kind {
            ValueKind::Text => Value {
                collation,
                ..result
            },
            _ => result,
        })
    }

    /// `lower` and `upper`.
    fn in_case(
        &mut self,
        whole: &ast::Expr,
        expr: &ast::Expr,
        lower: bool,
        scope: &Scope<'a>,
    ) -> Option<Value<'a>> {
        let line = line_of(whole, scope.line);
        let value = self.text(whole, expr, scope)?;
        self.changed_case(line, (whole, expr), value, lower)
    }

    /// `value`, written as `expr` in `whole`, in lower or upper case.
    fn changed_case(
        &mut self,
        line: usize,
        (whole, expr): (&ast::Expr, &ast::Expr),
        value: Value<'a>,
        lower: bool,
    ) -> Option<Value<'a>> {
        let collation = value.collation;
        self.characters(line, &format!("`{whole}`"))?;
        let rules = self.rules(line, collation, &format!("`{whole}`"))?;
        let Some(map) = rules.case else {
            self.report(
                line,
                format!(
                    "`{whole}` follows the collation {}, whose letters slip-stream does not know; \
                     write `{} collate \"C\"` to change only A to Z",
                    rules.name,
                    subject(expr)
                ),
            );
            return None;
        };
        let function = if lower {
            Function::Lower(map)
        } else {
            Function::Upper(map)
        };
        let mentions = value.mentions.clone();
        let expr = Expr::Call(function, vec![value.into_text()]);
        Some(Value {
            collation,
            ..Value::computed(expr, ValueKind::Text, mentions)
        })
    }

    fn trim(
        &mut self,
        whole: &ast::Expr,
        ends: Ends,
        arguments: &[&ast::Expr],
        scope: &Scope<'a>,
    ) -> Option<Value<'a>> {
        match arguments {
            [_, _] => self.on_texts(whole, Function::Trim(ends), arguments, &[], scope),
            [_] => {
                // Without characters it trims blanks.
                let mut value = self.on_texts(whole, Function::Join, arguments, &[], scope)?;
                if let Expr::Call(function, values) = &mut value.expr {
                    *function = Function::Trim(ends);
                    values.push(Expr::Text(" ".into()));
                }
                Some(value)
            }
            _ => self.refuse(whole, scope),
        }
    }

    /// `||`, where one side may be anything that has a text.
    fn join(
        &mut self,
        whole: &ast::Expr,
        left: &ast::Expr,
        right: &ast::Expr,
        scope: &Scope<'a>,
    ) -> Option<Value<'a>> {
        let line = line_of(whole, scope.line);
        let values = [left, right].map(|expr| (expr, self.operand(expr, scope)));
        let is_text = |value: &Value<'a>| matches!(value.kind, ValueKind::Text | ValueKind::Char);
        let [(_, a), (_, b)] = &values;
        let (a, b) = (a.as_ref()?, b.as_ref()?);
        if !is_text(a) && !is_text(b) {
            let kind = kind_name(a.kind);
            self.report(line, format!("`{whole}` needs a text, not {kind}"));
            return None;
        }
        let mut collation = TextCollation::Unset;
        let mut mentions = Mentions::default();
        let mut parts = Vec::with_capacity(2);
        for (expr, value) in values {
            let value = value?;
            if value.kind == ValueKind::TimestampTz {
                return self.zoned(line, expr);
            }
            collation = collation.and(match is_text(&value) {
                true => value.collation,
                false => TextCollation::Default,
            });
            mentions.add(value.mentions.clone());
            parts.push(value.into_text());
        }
        Some(Value {
            collation,
            ..Value::computed(Expr::Call(Function::Join, parts), ValueKind::Text, mentions)
        })
    }

    fn like(
        &mut self,
        whole: &ast::Expr,
        (expr, pattern): (&ast::Expr, &ast::Expr),
        escape: Option<&ast::Expr>,
        negated: bool,
        ignores_case: bool,
        scope: &Scope<'a>,
    ) -> Option<Value<'a>> {
        let line = line_of(whole, scope.line);
        // A backslash escapes unless something else is said to.
        let escape = match escape {
            None => None,
            Some(escape) => {
                let text = text_of(escape);
                let mut characters = text.iter().flat_map(|text| text.chars());
                let first = characters.next();
                if text.is_none() || characters.next().is_some() {
                    self.report(
                        line,
                        format!("`{whole}` needs one character to escape with"),
                    );
                    return None;
                }
                Some(first).filter(|first| *first != Some('\\'))
            }
        };
        let value = self.text(whole, expr, scope);
        let pattern_value = self.text(whole, pattern, scope);
        let (value, mut pattern_value) = (value?, pattern_value?);
        if let Some(escape) = escape {
            // Postgres rewrites the pattern first, and lowers it for `ILIKE` after that.
            let arguments = vec![pattern_value.expr];
            pattern_value.expr = Expr::Call(Function::EscapedBy(escape), arguments);
        }
        if [&value, &pattern_value]
            .iter()
            .any(|v| v.kind == ValueKind::Char)
        {
            self.report(
                line,
                format!(
                    "`{whole}` matches the blanks at the end of a char(n) too; cast it to text"
                ),
            );
            return None;
        }
        let collation = value.collation.and(pattern_value.collation);
        self.characters(line, &format!("`{whole}`"))?;
        self.rules(line, collation, &format!("`{whole}`"))?;
        let mut sides = [(expr, value), (pattern, pattern_value)].map(|(expr, value)| {
            let value = Value { collation, ..value };
            match ignores_case {
                true => self.changed_case(line, (whole, expr), value, true),
                false => Some(value),
            }
        });
        let (value, pattern_value) = (sides[0].take()?, sides[1].take()?);
        let mut mentions = value.mentions;
        mentions.add(pattern_value.mentions);
        let arguments = vec![value.expr, pattern_value.expr];
        let matches = Expr::Call(Function::Like, arguments);
        let matches = if negated {
            Expr::negated(matches)
        } else {
            matches
        };
        Some(Value::boolean(matches, mentions))
    }

    fn function(
        &mut self,
        whole: &ast::Expr,
        function: &ast::Function,
        scope: &Scope<'a>,
    ) -> Option<Value<'a>> {
        let name = match function.name.0.as_slice() {
            [ObjectNamePart::Identifier(ident)] => name_of(ident),
            _ => String::new(),
        };
        let mut arguments = Vec::new();
        if let FunctionArguments::List(list) = &function.args {
            for argument in &list.args {
                let FunctionArg::Unnamed(FunctionArgExpr::Expr(argument)) = argument else {
                    return self.refuse(whole, scope);
                };
                arguments.push(argument);
            }
        }
        let line = line_of(whole, scope.line);
        match (name.as_str(), arguments.as_slice()) {
            // `CASE WHEN x < 0 THEN 0 - x ELSE x END`
            ("abs", [argument]) => {
                let value = self.number_operand(whole, argument, scope)?;
                let kind = value.kind;
                if !is_integer(kind) {
                    let expr = Expr::Call(Function::Abs, vec![value.expr]);
                    return Some(Value::computed(expr, kind, value.mentions));
                }
                let tested = self.copy(line, &value)?.expr;
                let negated = self.copy(line, &value)?.expr;
                let below = Expr::compare(Compare::Lt, tested, Expr::Int(0, kind));
                let arms = vec![(below, minus(kind, negated))];
                let expr = Expr::Case(arms, Some(Box::new(value.expr)));
                Some(Value::computed(expr, kind, value.mentions))
            }
            // `CASE WHEN a IS NOT NULL THEN a ELSE b END`
            ("coalesce", [_, ..]) => {
                let values: Vec<_> = arguments
                    .iter()
                    .map(|argument| Some((*argument, self.operand(argument, scope)?)))
                    .collect();
                let values = values.into_iter().collect::<Option<Vec<_>>>()?;
                let mut results = self.results(line, "COALESCE", values)?;
                let last = match results.exprs.len() {
                    1 => None,
                    _ => results.exprs.pop(),
                };
                let values = std::mem::take(&mut results.exprs);
                self.grow(line, values.iter().map(Expr::parts).sum())?;
                let arms = values.into_iter().map(|value| {
                    let test = Expr::negated(Expr::is_null(value.clone()));
                    // The cast does nothing but tell it from a `CASE`, of which
                    // Postgres 19 knows less.
                    (Expr::cast(test, ValueKind::Boolean), value)
                });
                Some(results.of_case(arms.collect(), last))
            }
            // `CASE WHEN a = b THEN NULL ELSE a END`
            ("nullif", [left, right]) => {
                let left_value = self.operand(left, scope);
                let right_value = self.operand(right, scope);
                let (left_value, right_value) =
                    self.met(line, (left, left_value?), (right, right_value?))?;
                // What comes back is the left side as it was compared.
                let kind = match (left_value.kind, right_value.kind) {
                    (a, b) if is_number(a) && is_number(b) && !keeps_left(a, b) => wider(a, b),
                    (a, _) => a,
                };
                let collation = left_value.collation.and(right_value.collation);
                let tested = self.copy(line, &left_value)?;
                let same = self.compare(line, Compare::Eq, (left, tested), (right, right_value))?;
                let arms = vec![(same.expr, Expr::Null(kind))];
                let expr = Expr::Case(arms, Some(Box::new(left_value.into_kind(kind))));
                Some(Value {
                    collation,
                    ..Value::computed(expr, kind, same.mentions)
                })
            }
            _ => self.scalar_function(whole, &name, &arguments, scope),
        }
    }

    /// The functions that come down to one `Function`.
    fn scalar_function(
        &mut self,
        whole: &ast::Expr,
        name: &str,
        arguments: &[&ast::Expr],
        scope: &Scope<'a>,
    ) -> Option<Value<'a>> {
        let line = line_of(whole, scope.line);
        match (name, arguments) {
            ("round", [_] | [_, _]) => self.rounded(whole, Function::Round, arguments, scope),
            ("trunc", [_] | [_, _]) => self.rounded(whole, Function::Trunc, arguments, scope),
            ("ceil" | "ceiling", [_]) => self.rounded(whole, Function::Ceil, arguments, scope),
            ("floor", [_]) => self.rounded(whole, Function::Floor, arguments, scope),
            ("sign", [_]) => self.rounded(whole, Function::Sign, arguments, scope),
            ("date_trunc" | "date_part", [field, value]) => {
                let Some(field) = text_of(field) else {
                    self.report(line, format!("`{whole}` needs its field as a text literal"));
                    return None;
                };
                match name {
                    "date_trunc" => self.date_trunc(whole, &field, value, scope),
                    _ => self.field_of(whole, &field, value, false, scope),
                }
            }
            ("length" | "char_length" | "character_length", [_]) => {
                self.on_texts(whole, Function::Length, arguments, &[], scope)
            }
            ("lower", [value]) => self.in_case(whole, value, true, scope),
            ("upper", [value]) => self.in_case(whole, value, false, scope),
            ("btrim", _) => self.trim(whole, Ends::Both, arguments, scope),
            ("ltrim", _) => self.trim(whole, Ends::Left, arguments, scope),
            ("rtrim", _) => self.trim(whole, Ends::Right, arguments, scope),
            ("substring" | "substr", [value, numbers @ ..]) if (1..=2).contains(&numbers.len()) => {
                self.on_texts(whole, Function::Substring, &[value], numbers, scope)
            }
            ("left", [value, count]) => {
                self.on_texts(whole, Function::Left, &[value], &[count], scope)
            }
            ("right", [value, count]) => {
                self.on_texts(whole, Function::Right, &[value], &[count], scope)
            }
            ("replace", [_, _, _]) => {
                self.on_texts(whole, Function::Replace, arguments, &[], scope)
            }
            ("strpos", [_, _]) => self.on_texts(whole, Function::Position, arguments, &[], scope),
            ("split_part", [value, separator, number]) => {
                let texts = [*value, *separator];
                self.on_texts(whole, Function::SplitPart, &texts, &[number], scope)
            }
            ("starts_with", [_, _]) => {
                self.on_texts(whole, Function::StartsWith, arguments, &[], scope)
            }
            ("concat", [_, ..]) => {
                let is_padded = |value: &Value<'a>| value.kind == ValueKind::Char;
                let mut padded = false;
                for argument in arguments {
                    padded |= self.operand(argument, scope).is_some_and(|v| is_padded(&v));
                }
                if padded {
                    self.report(
                        line,
                        format!(
                            "`{whole}` keeps the blanks at the end of a char(n); cast it to text"
                        ),
                    );
                    return None;
                }
                self.on_texts(whole, Function::Concat, arguments, &[], scope)
            }
            _ => self.refuse(whole, scope),
        }
    }
}

/// The results of a `CASE`, all of one kind.
struct Results<'a> {
    exprs: Vec<Expr>,
    kind: ValueKind,
    collation: TextCollation,
    mentions: Mentions<'a>,
}

impl<'a> Results<'a> {
    /// The value of the `CASE` that gives them. Without an `ELSE` that is a NULL
    /// of their kind.
    fn of_case(self, arms: Vec<(Expr, Expr)>, otherwise: Option<Expr>) -> Value<'a> {
        let otherwise = otherwise.unwrap_or(Expr::Null(self.kind));
        Value {
            expr: Expr::Case(arms, Some(Box::new(otherwise))),
            kind: self.kind,
            column: None,
            size: None,
            collation: self.collation,
            unknown: false,
            mentions: self.mentions,
        }
    }
}

/// Renames columns from the left, as an alias's list of names does.
fn rename(columns: &mut [Column<'_>], alias: &TableAlias) {
    // Postgres refuses a list with more names than there are columns.
    for (column, new) in columns.iter_mut().zip(&alias.columns) {
        column.name = name_of(&new.name);
    }
}

/// The column name that is all of `expr`, but for a qualifier and parentheses.
fn written_name(expr: &ast::Expr) -> Option<String> {
    match unnest(expr) {
        ast::Expr::Identifier(ident) => Some(name_of(ident)),
        ast::Expr::CompoundIdentifier(parts) => parts.last().map(name_of),
        _ => None,
    }
}

/// How a message names `expr`: a column by its name alone.
fn subject(expr: &ast::Expr) -> String {
    written_name(expr).unwrap_or_else(|| expr.to_string())
}

/// The message for `expr`, of which the constant `part` fails.
fn always_fails(expr: &ast::Expr, part: &Expr, why: FailureKind) -> String {
    let kind = match part {
        Expr::Cast(_, kind) => kind_name(*kind),
        Expr::Arith(..) | Expr::Call(..) => kind_name(part.kind(&[])),
        _ => "value",
    };
    let why = match why {
        FailureKind::DivisionByZero => "division by zero".into(),
        FailureKind::OutOfRange => format!("{kind} out of range"),
        FailureKind::Other => "a value it cannot compute".into(),
    };
    format!("`{expr}` always fails: {why}")
}

/// Why a model cannot compute with `column`, if it cannot: the rest of a
/// sentence that starts with its name.
fn limit(column: &SourceColumn) -> Option<String> {
    let declared = column.declared();
    match &column.uses {
        Uses::All => None,
        Uses::Text(collation) if collation.deterministic => None,
        Uses::Text(_) => Some(
            "has a nondeterministic collation, where Postgres may call different texts equal; a \
             model can only select it, rename it, or test it for NULL"
                .into(),
        ),
        Uses::NullTest => Some(format!(
            "is {declared}; a model can only select it, rename it, {}",
            match column.casts_to_text {
                true => "test it for NULL, or cast it to text",
                false => "or test it for NULL",
            }
        )),
        Uses::Nothing => Some(format!(
            "is {declared}, a composite type; a model can only select it or rename it, because \
             its text does not show whether every field is NULL"
        )),
    }
}

/// The text that `expr` is a literal of.
fn text_of(expr: &ast::Expr) -> Option<String> {
    match unnest(expr) {
        ast::Expr::Value(value) => match &value.value {
            ast::Value::SingleQuotedString(text) => Some(text.clone()),
            _ => None,
        },
        _ => None,
    }
}

fn is_text_literal(expr: &ast::Expr) -> bool {
    matches!(
        unnest(expr),
        ast::Expr::Value(value) if matches!(
            value.value,
            ast::Value::SingleQuotedString(_) | ast::Value::DollarQuotedString(_)
        )
    )
}

/// The constant that the text literal `text` is of the kind `kind`. Only forms that
/// every version and every setting read alike.
fn literal(text: &str, kind: ValueKind) -> Result<Expr, ValueError> {
    let whole = || {
        let digits = text.strip_prefix(['-', '+']).unwrap_or(text);
        match !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
            true => text.parse::<i64>().map_err(|_| ValueError::OutOfRange),
            false => Err(ValueError::Other),
        }
    };
    let written = |text: String| Ok(Expr::Literal(text, kind));
    match kind {
        ValueKind::Int16 | ValueKind::Int32 | ValueKind::Int64 => {
            let value = whole()?;
            let fits = match kind {
                ValueKind::Int16 => i16::try_from(value).is_ok(),
                ValueKind::Int32 => i32::try_from(value).is_ok(),
                _ => true,
            };
            match fits {
                true => Ok(Expr::Int(value, kind)),
                false => Err(ValueError::OutOfRange),
            }
        }
        ValueKind::Boolean => match text {
            "true" | "t" => Ok(Expr::Bool(true)),
            "false" | "f" => Ok(Expr::Bool(false)),
            _ => Err(ValueError::Other),
        },
        ValueKind::Text => Ok(Expr::Text(text.to_string())),
        ValueKind::Char | ValueKind::Enum => written(text.to_string()),
        ValueKind::Uuid => {
            let is_uuid = text.len() == 36
                && text.bytes().enumerate().all(|(at, b)| match at {
                    8 | 13 | 18 | 23 => b == b'-',
                    _ => b.is_ascii_hexdigit(),
                });
            match is_uuid {
                true => written(text.to_ascii_lowercase()),
                false => Err(ValueError::Other),
            }
        }
        ValueKind::Numeric => written(text.parse::<Numeric>()?.to_string()),
        ValueKind::Float32 => written(f32::read(text)?.write()),
        ValueKind::Float64 => written(f64::read(text)?.write()),
        ValueKind::Date => written(time::write_date(time::read_date(text)?)),
        ValueKind::Timestamp => written(time::write_timestamp(
            time::read_timestamp(text, false)?,
            false,
        )),
        ValueKind::TimestampTz => written(time::write_timestamp(
            time::read_timestamp(text, true)?,
            true,
        )),
        // Nothing compares with these.
        ValueKind::Time | ValueKind::Bytes | ValueKind::Json | ValueKind::Other => {
            Err(ValueError::Other)
        }
    }
}

/// The value of a number under parentheses and minus signs.
fn integer_literal(mut expr: &ast::Expr) -> Option<i128> {
    let mut sign = 1;
    loop {
        expr = match expr {
            ast::Expr::Nested(inner) => inner,
            ast::Expr::UnaryOp {
                op: UnaryOperator::Minus,
                expr: inner,
            } => {
                sign = -sign;
                inner
            }
            ast::Expr::Value(value) => {
                let ast::Value::Number(digits, _) = &value.value else {
                    return None;
                };
                return digits.parse::<i128>().ok().map(|number| sign * number);
            }
            _ => return None,
        };
    }
}

/// `-x`, which overflows as `0 - x` does for an integer. For a float that would make
/// a zero lose its sign.
fn minus(kind: ValueKind, value: Expr) -> Expr {
    match is_integer(kind) {
        true => Expr::arith(Arith::Subtract, Expr::Int(0, kind), value),
        false => Expr::Call(Function::Negate, vec![value]),
    }
}

fn is_integer(kind: ValueKind) -> bool {
    matches!(kind, ValueKind::Int16 | ValueKind::Int32 | ValueKind::Int64)
}

/// The numeric kinds, in the order in which Postgres turns one into another by
/// itself; `None` for the others.
fn rank(kind: ValueKind) -> Option<u8> {
    Some(match kind {
        ValueKind::Int16 => 0,
        ValueKind::Int32 => 1,
        ValueKind::Int64 => 2,
        ValueKind::Numeric => 3,
        ValueKind::Float32 => 4,
        ValueKind::Float64 => 5,
        _ => return None,
    })
}

fn is_number(kind: ValueKind) -> bool {
    rank(kind).is_some()
}

/// Whether the operator that Postgres compares two numbers with takes the left one
/// as it is.
fn keeps_left(left: ValueKind, right: ValueKind) -> bool {
    left == right
        || (is_integer(left) && is_integer(right))
        || matches!(left, ValueKind::Float32 | ValueKind::Float64)
}

/// The kind that an operator takes two numbers in. A `real` that meets anything else
/// becomes a `double precision`, as the other does.
fn wider(a: ValueKind, b: ValueKind) -> ValueKind {
    let widest = if rank(a) >= rank(b) { a } else { b };
    match widest {
        ValueKind::Float32 if a != b => ValueKind::Float64,
        widest => widest,
    }
}

/// The kind of a `CASE`, a `COALESCE`, or an array of these values, which unlike an
/// operator keeps a `real`. A text literal has no say, unless there is nothing else.
fn union<'v, 'a: 'v>(values: impl Iterator<Item = &'v Value<'a>>) -> Option<ValueKind> {
    let mut union: Option<ValueKind> = None;
    for value in values.filter(|value| !value.unknown) {
        let kind = value.kind;
        union = Some(match union {
            None => kind,
            Some(so_far) if so_far == kind => kind,
            Some(so_far) if is_number(so_far) && is_number(kind) => {
                if rank(so_far) >= rank(kind) {
                    so_far
                } else {
                    kind
                }
            }
            Some(ValueKind::Date | ValueKind::Timestamp)
                if matches!(kind, ValueKind::Date | ValueKind::Timestamp) =>
            {
                ValueKind::Timestamp
            }
            Some(_) => return None,
        });
    }
    Some(union.unwrap_or(ValueKind::Text))
}

fn arithmetic(op: &BinaryOperator) -> Option<Arith> {
    Some(match op {
        BinaryOperator::Plus => Arith::Add,
        BinaryOperator::Minus => Arith::Subtract,
        BinaryOperator::Multiply => Arith::Multiply,
        BinaryOperator::Divide => Arith::Divide,
        BinaryOperator::Modulo => Arith::Remainder,
        _ => return None,
    })
}

fn comparison(op: &BinaryOperator) -> Option<Compare> {
    Some(match op {
        BinaryOperator::Eq => Compare::Eq,
        BinaryOperator::NotEq => Compare::Ne,
        BinaryOperator::Lt => Compare::Lt,
        BinaryOperator::LtEq => Compare::Le,
        BinaryOperator::Gt => Compare::Gt,
        BinaryOperator::GtEq => Compare::Ge,
        _ => return None,
    })
}

fn symbol(op: Compare) -> &'static str {
    match op {
        Compare::Eq => "=",
        Compare::Ne => "<>",
        Compare::Lt => "<",
        Compare::Le => "<=",
        Compare::Gt => ">",
        Compare::Ge => ">=",
        Compare::Distinct => "IS DISTINCT FROM",
        Compare::NotDistinct => "IS NOT DISTINCT FROM",
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::path::Path;
    use std::sync::Arc;

    use super::super::plan::{Collation, MissingTable};
    use super::*;
    use crate::change::SourceType;
    use crate::config::TableName;
    use crate::value::text::CaseMap;

    pub(in crate::model) fn column(
        name: &str,
        kind: ValueKind,
        declared: &str,
        uses: Uses,
    ) -> SourceColumn {
        SourceColumn {
            id: 0,
            spec: ColumnSpec {
                name: name.into(),
                kind,
                size: match declared {
                    "numeric(10,2)" => DecimalSize::of(10, 2),
                    _ => None,
                },
                source_type: Some(SourceType {
                    system: "postgres".into(),
                    name: declared.into(),
                    builtin: true,
                }),
            },
            uses,
            casts_to_text: declared == "jsonb",
            own_type: None,
            unreadable: None,
        }
    }

    /// A table whose key is `id`, with its columns numbered from 1.
    pub(in crate::model) fn source_table(
        id: i64,
        name: &str,
        mut columns: Vec<SourceColumn>,
    ) -> SourceTable {
        for (number, column) in (1..).zip(&mut columns) {
            column.id = number;
        }
        SourceTable {
            id,
            name: table_name(name),
            columns,
            key: vec!["id".into()],
        }
    }

    pub(in crate::model) fn table_name(name: &str) -> TableName {
        TableName {
            schema: "public".into(),
            name: name.into(),
        }
    }

    /// The source every test here checks against.
    pub(in crate::model) fn catalog() -> Catalog {
        use ValueKind::{
            Boolean, Char, Date, Enum, Float32, Float64, Int16, Int32, Int64, Json, Numeric, Other,
            Text, Timestamp, TimestampTz, Uuid,
        };
        let collation = |id, deterministic| {
            Uses::Text(Collation {
                id,
                is_default: id == 100,
                deterministic,
            })
        };
        let text = collation(100, true);
        Catalog {
            database: "app".into(),
            tables: vec![
                source_table(
                    501,
                    "orders",
                    vec![
                        column("id", Int64, "bigint", Uses::All),
                        column("status", Text, "text", text),
                        column("total", Numeric, "numeric(10,2)", Uses::All),
                        column("quantity", Int32, "integer", Uses::All),
                        column("small", Int16, "smallint", Uses::All),
                        column("big", Int64, "bigint", Uses::All),
                        column("flag", Boolean, "boolean", Uses::All),
                        column("code", Text, "character varying(10)", text),
                        column("pos", Other, "point_pair", Uses::Nothing),
                        column("ci", Text, "text", collation(7, false)),
                        column("c1", Text, "text", collation(1, true)),
                        column("c2", Text, "text", collation(2, true)),
                        column("Mixed Case", Int32, "integer", Uses::All),
                        column("doc", Json, "jsonb", Uses::NullTest),
                        column("span", Other, "interval", Uses::NullTest),
                        column("share", Float32, "real", Uses::All),
                        column("ratio", Float64, "double precision", Uses::All),
                        column("day", Date, "date", Uses::All),
                        column("made", Timestamp, "timestamp without time zone", Uses::All),
                        column("seen", TimestampTz, "timestamp with time zone", Uses::All),
                        column("phase", Enum, "order_state", Uses::All),
                        column("ref", Uuid, "uuid", Uses::All),
                        column("pad", Char, "character(5)", text),
                    ],
                ),
                source_table(
                    502,
                    "customers",
                    vec![
                        column("id", Int64, "bigint", Uses::All),
                        column("email", Text, "text", text),
                    ],
                ),
            ],
            missing: Vec::new(),
            encoding: "UTF8".into(),
            collations: vec![
                rules(100, "en_US.utf8 (the database's default)", false, true),
                rules(1, "plain", true, true),
                rules(2, "de-x-icu", false, false),
            ],
        }
    }

    fn rules(id: u32, name: &str, byte_order: bool, has_letters: bool) -> CollationRules {
        CollationRules {
            id,
            name: name.into(),
            byte_order,
            case: has_letters.then(|| Arc::new(CaseMap::ascii())),
        }
    }

    fn parse(name: &str, sql: &str) -> Model {
        Model::parse(name, Path::new("m.sql"), sql)
            .unwrap_or_else(|problems| panic!("{sql:?}: {problems:?}"))
    }

    /// Checks one model, and gives each problem as its line and message.
    fn check_in(catalog: &Catalog, sql: &str) -> Result<CheckedModel, Vec<(usize, String)>> {
        let (mut models, problems) = check_models(&[parse("m", sql)], catalog);
        assert_eq!(models.is_empty(), !problems.is_empty(), "{sql}");
        models
            .pop()
            .ok_or_else(|| problems.into_iter().map(|p| (p.line, p.message)).collect())
    }

    pub(in crate::model) fn checked(sql: &str) -> CheckedModel {
        check_in(&catalog(), sql).unwrap_or_else(|problems| panic!("{sql:?}: {problems:?}"))
    }

    fn problems(sql: &str) -> Vec<(usize, String)> {
        check_in(&catalog(), sql).err().unwrap_or_default()
    }

    /// The expression `written` comes down to, as an output of orders.
    fn output(written: &str) -> Output {
        let mut model = checked(&format!("select id, {written} as x from orders"));
        model.outputs.remove(1)
    }

    fn expr(written: &str) -> Expr {
        output(written).expr
    }

    fn col(name: &str) -> Expr {
        Expr::Column(name.into())
    }

    fn int(value: i64) -> Expr {
        Expr::Int(value, ValueKind::Int32)
    }

    const LACKS_ID: &str =
        "the output lacks key column `id` of public.orders: select it as a plain column";

    #[test]
    fn outputs_have_postgres_types() {
        use ValueKind::{Boolean, Int16, Int32, Int64, Text};
        for (written, kind) in [
            ("small + small", Int16),
            ("small + 1", Int32),
            ("quantity + big", Int64),
            ("small / big", Int64),
            ("small % quantity", Int32),
            ("-small", Int16),
            ("- -small", Int16),
            ("abs(small)", Int16),
            ("ABS(-5)", Int32),
            ("nullif(small, quantity)", Int16),
            ("nullif(small, 3000000000)", Int16),
            ("coalesce(small)", Int16),
            ("coalesce(small, quantity)", Int32),
            ("coalesce(small, 1)", Int32),
            ("case when flag then small end", Int16),
            ("case when flag then small else big end", Int64),
            ("case small when 3000000000 then true end", Boolean),
            ("2147483647", Int32),
            ("2147483648", Int64),
            ("-2147483648", Int32),
            ("-(2147483648)", Int32),
            ("-(-(2147483648))", Int64),
            ("-9223372036854775808", Int64),
            ("-((9223372036854775808))", Int64),
            ("-(-(-(9223372036854775808)))", Int64),
            ("-32767::smallint", Int16),
            ("case when flag then code else 'x' end", Text),
            ("coalesce(status, code)", Text),
            ("code::text", Text),
            ("'paid'::text", Text),
            ("flag::text", Text),
            ("big::text", Text),
            ("quantity::boolean", Boolean),
            ("flag::integer", Int32),
            ("big::smallint", Int16),
            ("flag < true", Boolean),
            ("flag between false and true", Boolean),
            ("small = big", Boolean),
            ("total is null", Boolean),
        ] {
            let output = output(written);
            assert_eq!(output.spec.kind, kind, "{written}");
            assert_eq!(output.spec.source_type, None, "{written}");
        }
    }

    #[test]
    fn a_literal_takes_its_type_with_its_signs() {
        assert_eq!(expr("-(2147483648)"), int(-2147483648));
        assert_eq!(expr("- -5"), int(5));
        assert_eq!(
            expr("-(9223372036854775808)"),
            Expr::Int(i64::MIN, ValueKind::Int64)
        );
        // `::` binds first, and what it gives is no literal: `32768::smallint`
        // fails here.
        assert_eq!(expr("-5::smallint"), Expr::Int(-5, ValueKind::Int16));
        assert_eq!(
            problems("select id, -32768::smallint as x from orders").len(),
            1
        );
        // Postgres reads the least bigint without its sign as numeric.
        assert_eq!(
            problems("select id,\n-(-9223372036854775808) as x from orders"),
            []
        );
        assert_eq!(
            expr("-(-9223372036854775808)"),
            Expr::Literal("9223372036854775808".into(), ValueKind::Numeric)
        );
        assert_eq!(
            expr("-1.50"),
            Expr::Literal("-1.50".into(), ValueKind::Numeric)
        );
    }

    #[test]
    fn constructs_come_down_to_a_few_expressions() {
        use Compare::{Distinct, Eq, Ge, Gt, Le, Lt, Ne, NotDistinct};
        let compare = |op, left: Expr, right: Expr| Expr::compare(op, left, right);
        let n = || col("quantity");
        let zero_minus = |value| Expr::arith(Arith::Subtract, int(0), value);
        // One part, whatever is around it.
        let one_or_two = || {
            let either = Expr::Or(vec![compare(Eq, n(), int(1)), compare(Eq, n(), int(2))]);
            Expr::cast(either, ValueKind::Boolean)
        };
        let is = |truth| {
            let test = compare(NotDistinct, col("flag"), Expr::Bool(truth));
            Expr::cast(test, ValueKind::Boolean)
        };
        let has_value = |value| Expr::cast(Expr::negated(Expr::is_null(value)), ValueKind::Boolean);
        for (written, lowered) in [
            ("-quantity", zero_minus(n())),
            (
                "abs(quantity)",
                Expr::Case(
                    vec![(compare(Lt, n(), int(0)), zero_minus(n()))],
                    Some(Box::new(n())),
                ),
            ),
            (
                "quantity between 1 and 5",
                Expr::And(vec![compare(Ge, n(), int(1)), compare(Le, n(), int(5))]),
            ),
            (
                "quantity not between 1 and 5",
                Expr::Or(vec![compare(Lt, n(), int(1)), compare(Gt, n(), int(5))]),
            ),
            (
                "case quantity when 1 then 'a' when 2 then 'b' end",
                Expr::Case(
                    vec![
                        (compare(Eq, n(), int(1)), Expr::Text("a".into())),
                        (compare(Eq, n(), int(2)), Expr::Text("b".into())),
                    ],
                    Some(Box::new(Expr::Null(ValueKind::Text))),
                ),
            ),
            (
                "coalesce(quantity, small, 1)",
                Expr::Case(
                    vec![
                        (has_value(n()), n()),
                        (
                            has_value(Expr::cast(col("small"), ValueKind::Int32)),
                            Expr::cast(col("small"), ValueKind::Int32),
                        ),
                    ],
                    Some(Box::new(int(1))),
                ),
            ),
            ("coalesce(quantity)", n()),
            (
                "nullif(quantity, 0)",
                Expr::Case(
                    vec![(compare(Eq, n(), int(0)), Expr::Null(ValueKind::Int32))],
                    Some(Box::new(n())),
                ),
            ),
            ("flag is true", is(true)),
            ("flag is not true", Expr::negated(is(true))),
            ("flag is false", is(false)),
            ("flag is not false", Expr::negated(is(false))),
            (
                "flag is not distinct from true",
                compare(NotDistinct, col("flag"), Expr::Bool(true)),
            ),
            (
                "true is distinct from flag",
                compare(Distinct, Expr::Bool(true), col("flag")),
            ),
            (
                "case when quantity is not null then quantity end",
                Expr::Case(
                    vec![(Expr::negated(Expr::is_null(n())), n())],
                    Some(Box::new(Expr::Null(ValueKind::Int32))),
                ),
            ),
            ("flag is unknown", Expr::is_null(col("flag"))),
            (
                "flag is not unknown",
                Expr::negated(Expr::is_null(col("flag"))),
            ),
            ("quantity is not null", Expr::negated(Expr::is_null(n()))),
            ("quantity in (5)", compare(Eq, n(), int(5))),
            ("quantity in (1, 2)", one_or_two()),
            ("quantity not in (1, 2)", Expr::negated(one_or_two())),
            (
                "quantity not in (1, small::integer, 2)",
                Expr::And(vec![
                    Expr::negated(one_or_two()),
                    compare(Ne, n(), Expr::cast(col("small"), ValueKind::Int32)),
                ]),
            ),
            (
                "flag and (flag and (not flag or flag))",
                Expr::And(vec![
                    col("flag"),
                    col("flag"),
                    Expr::Or(vec![Expr::negated(col("flag")), col("flag")]),
                ]),
            ),
            (
                "small = quantity",
                compare(Eq, Expr::cast(col("small"), ValueKind::Int32), n()),
            ),
        ] {
            assert_eq!(expr(written), lowered, "{written}");
        }
    }

    #[test]
    fn operators_bind_as_in_postgres() {
        for (written, parenthesized) in [
            ("not quantity = 1 is null", "not ((quantity = 1) is null)"),
            ("quantity = 1 is null", "(quantity = 1) is null"),
            ("-quantity % 2", "(-quantity) % 2"),
            ("-quantity::smallint", "-(quantity::smallint)"),
            ("quantity + 1 * 2", "quantity + (1 * 2)"),
            ("quantity - 1 - 2", "(quantity - 1) - 2"),
            (
                "flag is distinct from flag and not flag",
                "(flag is distinct from flag) and (not flag)",
            ),
            ("flag or flag and not flag", "flag or (flag and (not flag))"),
            ("flag = quantity in (1, 2)", "flag = (quantity in (1, 2))"),
            (
                "flag and quantity between 1 and 2 and flag",
                "flag and (quantity between 1 and 2) and flag",
            ),
        ] {
            assert_eq!(expr(written), expr(parenthesized), "{written}");
        }
    }

    #[test]
    fn an_in_list_is_tried_in_postgres_order() {
        let order = |sql: &str| -> Vec<Expr> {
            fn items(test: &Expr) -> Vec<Expr> {
                match test {
                    Expr::Compare(Compare::Eq, _, item) => vec![item.as_ref().clone()],
                    Expr::Or(parts) => parts.iter().flat_map(items).collect(),
                    Expr::Cast(array, ValueKind::Boolean) => items(array),
                    other => panic!("{other:?}"),
                }
            }
            items(&checked(sql).conditions[0])
        };
        let tenth = || Expr::arith(Arith::Divide, int(10), col("quantity"));
        assert_eq!(
            order("select id from orders where quantity in (10 / quantity, 0, 5)"),
            [int(0), int(5), tenth()]
        );
        assert_eq!(
            order("select id from orders where quantity in (10 / quantity, 0)"),
            [tenth(), int(0)]
        );
        // A column of an inner select is a column, also when it is constant.
        assert_eq!(
            order(
                "select id from (select id, quantity, 0 as a, 5 as b from orders) s
                 where quantity in (10 / quantity, a, b)"
            ),
            [tenth(), int(0), int(5)]
        );
    }

    #[test]
    fn every_type_problem_has_its_message_and_line() {
        let only = "a model can only select it, rename it,";
        let jsonb = format!("`doc` is jsonb; {only} test it for NULL, or cast it to text");
        let interval = format!("`span` is interval; {only} or test it for NULL");
        let composite = "`pos` is point_pair, a composite type; a model can only select it or \
                         rename it, because its text does not show whether every field is NULL";
        let ordered = |text: &str| {
            format!(
                "`{text}` is ordered by the collation en_US.utf8 (the database's default), whose \
                 rules slip-stream does not have; write `{text} collate \"C\"` to order it by \
                 character code"
            )
        };
        let zone = "depends on the session's time zone";
        let utc = "turn the timestamp with time zone into one without, with `at time zone 'UTC'`";
        let nondeterministic = "`ci` has a nondeterministic collation, where Postgres may call \
                                different texts equal; a model can only select it, rename it, or \
                                test it for NULL";
        for (written, message) in [
            ("missing", "public.orders has no column `missing`"),
            (
                "quantty",
                "public.orders has no column `quantty` (did you mean `quantity`?)",
            ),
            ("o.id", "no table or alias `o` in FROM"),
            (
                "billing.orders.id",
                "no table or alias `billing.orders` in FROM",
            ),
            ("doc = '5'", jsonb.as_str()),
            ("coalesce(doc, 'x')", jsonb.as_str()),
            ("case when flag then doc end", jsonb.as_str()),
            (
                "doc collate \"C\"",
                "`doc COLLATE \"C\"` needs a text, not jsonb",
            ),
            ("span::text", interval.as_str()),
            ("span + span", interval.as_str()),
            ("pos is null", composite),
            ("pos is not null", composite),
            ("pos = pos", composite),
            ("status < 'b'", &ordered("status")),
            ("'b' >= status", &ordered("status")),
            ("status between 'a' and 'b'", &ordered("status")),
            (
                "coalesce(status, 'x') > 'b'",
                &ordered("coalesce(status, 'x')"),
            ),
            ("ci = 'a'", nondeterministic),
            ("nullif(ci, 'a')", nondeterministic),
            ("ci in ('a')", nondeterministic),
            (
                "c1 = c2",
                "`c1 = c2` compares two collations, which Postgres refuses",
            ),
            (
                "coalesce(status, c1) is distinct from c2",
                "`coalesce(status, c1) IS DISTINCT FROM c2` compares two collations, which \
                 Postgres refuses",
            ),
            ("status = 5", "`status = 5` compares text with integer"),
            ("quantity = '5x'", "`'5x'` is not read as integer"),
            ("small = '40000'", "`'40000'` is out of range for smallint"),
            (
                "made < '294276-12-31'",
                "`'294276-12-31'` is out of range for timestamp without time zone",
            ),
            (
                "quantity = status",
                "`quantity = status` compares integer with text",
            ),
            ("ref = 'x'", "`'x'` is not read as uuid"),
            (
                "day = 'today'",
                "`'today'` is not read as date: write it as '2026-01-31'",
            ),
            (
                "seen > '2026-01-01'",
                "`'2026-01-01'` is not read as timestamp with time zone: write it as '2026-01-31 \
                 12:30:00+00', with its offset from UTC, because without one it depends on the \
                 session's time zone",
            ),
            ("seen > made", &format!("`seen > made` {zone}; {utc}")),
            ("day = seen", &format!("`day = seen` {zone}; {utc}")),
            (
                "seen + interval '1 day'",
                &format!("`seen + INTERVAL '1 day'` {zone}; {utc}"),
            ),
            (
                "date_trunc('day', seen)",
                &format!("`date_trunc('day', seen)` {zone}; {utc}"),
            ),
            (
                "extract(year from seen)",
                &format!("`EXTRACT(YEAR FROM seen)` {zone}; {utc}"),
            ),
            (
                "seen::date",
                "a cast of `seen` to date depends on the session's time zone; turn it into a \
                 timestamp without time zone first, with `at time zone 'UTC'`",
            ),
            (
                "date_trunc('month', day)",
                "`date_trunc('month', day)` depends on the session's time zone; cast the date to \
                 timestamp",
            ),
            (
                "date_trunc('dow', made)",
                "`date_trunc('dow', made)`: a model cannot cut to `dow`",
            ),
            (
                "extract(hour from day)",
                "`EXTRACT(HOUR FROM day)`: a date has no HOUR",
            ),
            (
                "date_part('julian', made)",
                "`date_part('julian', made)`: a model cannot take `julian` out",
            ),
            (
                "made - made",
                "`made - made` is an interval, which a model cannot compute with; subtract \
                 `extract(epoch from ...)` of the two to get seconds",
            ),
            (
                "made + interval '1 fortnight'",
                "`1 fortnight` is not read as an interval: write it as '1 year 2 days'",
            ),
            ("day + big", "`day + big` needs numbers, not date"),
            (
                "day at time zone 'UTC'",
                "`day AT TIME ZONE 'UTC'` needs a timestamp, not date",
            ),
            (
                "ratio % 2",
                "`ratio % 2`: `%` does not take double precision",
            ),
            (
                "round(ratio, 2)",
                "`round(ratio, 2)` needs a numeric, not double precision; cast it to numeric",
            ),
            (
                "round(total, big)",
                "`round(total, big)` takes an integer where it has bigint",
            ),
            (
                "phase < 'paid'",
                "`phase < 'paid'` orders the labels of an enum, which a model cannot",
            ),
            (
                "phase = status",
                "`phase = status` compares an enum with text",
            ),
            (
                "pad = status",
                "`pad = status` compares character with text, which treat blanks at the end \
                 differently; cast both to text",
            ),
            (
                "pad like 'a%'",
                "`pad LIKE 'a%'` matches the blanks at the end of a char(n) too; cast it to text",
            ),
            (
                "concat(pad, 'a')",
                "`concat(pad, 'a')` keeps the blanks at the end of a char(n); cast it to text",
            ),
            (
                "lower(quantity)",
                "`lower(quantity)` needs a text, not integer",
            ),
            (
                "lower(c2)",
                "`lower(c2)` follows the collation de-x-icu, whose letters slip-stream does not \
                 know; write `c2 collate \"C\"` to change only A to Z",
            ),
            (
                "c1 || c2 like 'a'",
                "`c1 || c2 LIKE 'a'` compares two collations, which Postgres refuses",
            ),
            (
                "status like 'a' escape 'xy'",
                "`status LIKE 'a' ESCAPE 'xy'` needs one character to escape with",
            ),
            (
                "quantity || flag",
                "`quantity || flag` needs a text, not integer",
            ),
            (
                "status in ('a', 5)",
                "`status = 5` compares text with integer",
            ),
            (
                "flag not in (big)",
                "`flag <> big` compares boolean with bigint",
            ),
            (
                "case status when 5 then 1 end",
                "`status = 5` compares text with integer",
            ),
            (
                "nullif(small, flag)",
                "`small = flag` compares smallint with boolean",
            ),
            ("flag + 1", "`flag + 1` needs numbers, not boolean"),
            ("1 % status", "`1 % status` needs numbers, not text"),
            ("-flag", "`-flag` needs numbers, not boolean"),
            ("abs(status)", "`abs(status)` needs numbers, not text"),
            (
                "quantity and flag",
                "`quantity` is integer, where a boolean is needed",
            ),
            ("not status", "`status` is text, where a boolean is needed"),
            (
                "case when big + 1 then 1 end",
                "`big + 1` is bigint, where a boolean is needed",
            ),
            (
                "quantity is true",
                "`quantity` is integer, where a boolean is needed",
            ),
            (
                "quantity is unknown",
                "`quantity` is integer, where a boolean is needed",
            ),
            (
                "case when flag then 1 else 'x' end",
                "`'x'` is not read as integer",
            ),
            (
                "coalesce(flag, small)",
                "`COALESCE` gives both boolean and smallint",
            ),
            (
                "status::integer",
                "a cast from text to integer is not supported in a model",
            ),
            (
                "day::integer",
                "a cast from date to integer is not supported in a model",
            ),
            (
                "status::date",
                "a cast from text to date is not supported in a model",
            ),
            (
                "small::boolean",
                "a cast from smallint to boolean is not supported in a model",
            ),
            (
                "flag::bigint",
                "a cast from boolean to bigint is not supported in a model",
            ),
        ] {
            let sql = format!("select id,\n{written} as x\nfrom orders");
            assert_eq!(problems(&sql), [(2, message.to_string())], "{written}");
        }
        for (sql, line, message) in [
            (
                "select id from orders\nwhere quantity",
                2,
                "`quantity` is integer, where a boolean is needed",
            ),
            (
                "select id, emial\nfrom customers",
                1,
                "public.customers has no column `emial` (did you mean `email`?)",
            ),
            (
                "with source as (select * from orders)\nselect id,\nx\nfrom source",
                3,
                "`source` has no column `x`",
            ),
            (
                "select id\nfrom orders o\nwhere orders.id = 1",
                3,
                "no table or alias `orders` in FROM",
            ),
            (
                "select o.*, id as x\nfrom orders",
                1,
                "no table or alias `o` in FROM",
            ),
            ("select id,\nx\nfrom orders o", 2, "`o` has no column `x`"),
            (
                "select id,\nx\nfrom (select id from orders)",
                2,
                "the nested select has no column `x`",
            ),
            (
                "select status\nfrom orders",
                1,
                "the output lacks key column `id` of public.orders: select it as a plain column",
            ),
            (
                "select *,\nid\nfrom orders",
                2,
                "two output columns are named `id`",
            ),
            (
                "select id\nfrom orders\nwhere quantity in (1,\n2,\n'3x')",
                5,
                "`'3x'` is not read as integer",
            ),
        ] {
            assert_eq!(problems(sql), [(line, message.to_string())], "{sql}");
        }
        assert_eq!(
            problems("select id,\nquantity +\nflag as x, doc\n= pos as y from orders"),
            [
                (2, "`quantity + flag` needs numbers, not boolean".into()),
                (3, jsonb.clone()),
                (4, composite.into()),
            ]
        );
    }

    #[test]
    fn characters_are_only_worked_with_in_utf8() {
        let mut catalog = catalog();
        catalog.encoding = "SQL_ASCII".into();
        for (written, refused) in [
            ("status = 'a'", false),
            ("status || 'a'", false),
            ("concat(status, 'a')", false),
            ("pad = 'a'", false),
            ("length(status)", true),
            ("status collate \"C\" < 'a'", true),
            ("lower(status collate \"C\")", true),
            ("status like 'a%'", true),
            ("left(status, 2)", true),
        ] {
            let sql = format!("select id, {written} as x from orders");
            let found = check_in(&catalog, &sql).err().unwrap_or_default();
            assert_eq!(found.len(), usize::from(refused), "{written}: {found:?}");
            assert!(
                found
                    .iter()
                    .all(|(_, m)| m.ends_with("and this one has SQL_ASCII")),
                "{found:?}"
            );
        }
    }

    #[test]
    fn a_problem_with_the_table_has_its_message_and_line() {
        let mut catalog = catalog();
        catalog.missing = vec![
            MissingTable {
                name: table_name("ordrs"),
                near: Some("public.orders".into()),
            },
            MissingTable {
                name: table_name("nope"),
                near: None,
            },
            MissingTable {
                name: table_name("paid_orders"),
                near: None,
            },
        ];
        let models = [
            parse("a", "select id\nfrom ordrs"),
            parse("b", "with s as (\nselect * from\nnope)\nselect id from s"),
            parse("c", "select id\nfrom paid_orders"),
            parse("d", "select id from app.public.orders"),
            parse("nope", "select id from nope"),
            parse("paid_orders", "select id from\n\nother.public.orders"),
        ];
        let (models, problems) = check_models(&models, &catalog);
        assert_eq!(
            models.iter().map(|m| m.name.as_str()).collect::<Vec<_>>(),
            ["d"]
        );
        let problems: Vec<_> = problems.into_iter().map(|p| (p.line, p.message)).collect();
        assert_eq!(
            problems,
            [
                (
                    2,
                    "table public.ordrs does not exist in database app (did you mean \
                     public.orders?)"
                        .to_string()
                ),
                (
                    3,
                    "`nope` is a model; one model cannot read another yet".into()
                ),
                (
                    2,
                    "`paid_orders` is a model; one model cannot read another yet".into()
                ),
                // Its own name is no other model.
                (1, "table public.nope does not exist in database app".into()),
                (
                    3,
                    "public.orders is in database other, but the source reads database app".into()
                ),
            ]
        );
    }

    #[test]
    fn a_table_the_catalog_does_not_know_is_left_to_the_source() {
        let (models, problems) = check_models(&[parse("m", "select nope from a_view")], &catalog());
        assert_eq!((models, problems), (Vec::new(), Vec::new()));
    }

    #[test]
    fn the_type_table_is_followed() {
        // Each column with the literal it is compared with, and which parts of
        // the spec's table it allows: the test for NULL, equality, and the rest
        // of the list, which has no order for a `result`.
        let columns = [
            ("small", "1", true, true, "all"),
            ("quantity", "1", true, true, "all"),
            ("big", "1", true, true, "all"),
            ("flag", "true", true, true, "all"),
            ("status", "'a'", true, true, "result"),
            ("code", "'a'", true, true, "result"),
            ("total", "1.5", true, true, "all"),
            ("total", "'1.5'", true, true, "all"),
            ("share", "1.5", true, true, "all"),
            ("ratio", "1e3", true, true, "all"),
            ("day", "'2026-01-31'", true, true, "all"),
            ("day", "date '2026-01-31'", true, true, "all"),
            ("made", "'2026-01-31 12:30:00'", true, true, "all"),
            (
                "ref",
                "'0b6bd1b6-3d0c-4b7c-8a4a-0c4a1f0f3f10'",
                true,
                true,
                "all",
            ),
            ("phase", "'paid'", true, true, "result"),
            ("pad", "'a'", true, true, "result"),
            ("doc", "'a'", true, false, "none"),
            ("pos", "'a'", false, false, "none"),
            ("ci", "'a'", true, false, "none"),
        ];
        for (c, literal, null_test, equality, rest) in columns {
            let integers = ["small", "quantity", "big"].contains(&c);
            let numbers = integers || ["total", "share", "ratio"].contains(&c);
            let cells = [
                (true, vec![c.to_string(), format!("({c})")]),
                (
                    null_test,
                    vec![format!("{c} is null"), format!("{c} is not null")],
                ),
                (
                    equality,
                    vec![
                        format!("{c} = {literal}"),
                        format!("{c} <> {c}"),
                        format!("{c} in ({literal})"),
                        format!("{c} not in ({literal}, {literal})"),
                        format!("{c} is distinct from {literal}"),
                        format!("{c} is not distinct from {c}"),
                    ],
                ),
                (
                    rest != "none",
                    vec![
                        format!("case when flag then {c} end"),
                        format!("case when flag then {literal} else {c} end"),
                        format!("coalesce({c}, {literal})"),
                        format!("nullif({c}, {literal})"),
                    ],
                ),
                (rest != "none" || c == "doc", vec![format!("{c}::text")]),
                (
                    rest == "all",
                    vec![
                        format!("{c} < {literal}"),
                        format!("{c} <= {literal}"),
                        format!("{c} > {literal}"),
                        format!("{c} >= {literal}"),
                        format!("{c} between {literal} and {literal}"),
                    ],
                ),
                (integers || c == "total", vec![format!("{c} % 1")]),
                (
                    numbers || c == "day",
                    vec![format!("{c} + 1"), format!("{c} - {c}")],
                ),
                (
                    numbers,
                    vec![
                        format!("1 - {c}"),
                        format!("{c} * {c}"),
                        format!("{c} / 1"),
                        format!("-{c}"),
                        format!("abs({c})"),
                        format!("{c}::smallint"),
                        format!("{c}::bigint"),
                    ],
                ),
                (
                    c == "flag",
                    vec![
                        format!("not {c}"),
                        format!("{c} and {c}"),
                        format!("{c} or {c}"),
                        format!("{c} is true"),
                        format!("{c} is not false"),
                        format!("{c} is unknown"),
                    ],
                ),
                (
                    c == "quantity" || c == "flag",
                    vec![format!("{c}::boolean")],
                ),
                (
                    c == "flag" || integers || ["total", "share", "ratio"].contains(&c),
                    vec![format!("{c}::integer")],
                ),
            ];
            for (allowed, written) in cells {
                for written in written {
                    let sql = format!("select id, {written} as x from orders");
                    let found = problems(&sql);
                    assert_eq!(found.is_empty(), allowed, "{written}: {found:?}");
                }
            }
        }
    }

    #[test]
    fn a_collation_reaches_as_far_as_in_postgres() {
        let conflict = "compares two collations, which Postgres refuses";
        for (condition, refused) in [
            ("status = c1", false),
            ("code = c1", false),
            ("c1 = 'a'", false),
            ("c1 = c1", false),
            ("c1 = quantity::text", false),
            ("c1 = c2", true),
            ("c1::text = c2", true),
            ("c1 in ('a', c2)", true),
            ("coalesce(status, c1) = status", false),
            ("coalesce(status, c1) = c2", true),
            ("nullif(c1, 'b') = c2", true),
            ("nullif(c1, c2) is null", true),
            ("case c1 when c2 then true end", true),
            // Giving either is fine. Comparing what comes out is not.
            ("coalesce(c1, c2) is null", false),
            ("case when flag then c1 else c2 end = 'a'", true),
            ("case coalesce(c1, c2) when 'a' then true end", false),
            // An inner select's column has lost what met in it.
            ("mixed = 'a'", false),
            ("mixed = c1", false),
            ("mixed = mixed", true),
        ] {
            let sql = format!(
                "select id from (select *, case when flag then c1 else c2 end as mixed from orders) s
                 where {condition}"
            );
            let found = problems(&sql);
            assert_eq!(found.len(), usize::from(refused), "{condition}: {found:?}");
            assert!(
                found.iter().all(|(_, message)| message.ends_with(conflict)),
                "{condition}: {found:?}"
            );
        }
    }

    #[test]
    fn a_plain_column_keeps_its_declared_type() {
        let model = checked("select id, code as c, code::text as t from orders");
        let declared = |output: &Output| output.spec.source_type.clone().map(|t| t.name);
        assert_eq!(
            model.outputs.iter().map(declared).collect::<Vec<_>>(),
            [
                Some("bigint".to_string()),
                Some("character varying(10)".into()),
                None
            ]
        );
        assert_eq!(model.outputs[1].spec.name, "c");
        assert_eq!(model.outputs[1].expr, col("code"));
    }

    #[test]
    fn quoted_names_keep_their_case() {
        let model = checked("select id, \"Mixed Case\" as \"Out Put\" from orders");
        assert_eq!(model.outputs[1].spec.name, "Out Put");
        assert_eq!(model.outputs[1].expr, col("Mixed Case"));
        for sql in [
            "select id, Mixed Case from orders",
            "select id, mixed from orders",
        ] {
            assert_eq!(
                problems(sql),
                [(1, "public.orders has no column `mixed`".into())],
                "{sql}"
            );
        }
        checked("select ID, O.Status, o.\"id\" as x from Orders O");
        assert_eq!(
            problems("select id, \"ID\" from orders"),
            [(
                1,
                "public.orders has no column `ID` (did you mean `id`?)".into()
            )]
        );
    }

    #[test]
    fn a_table_goes_by_the_names_postgres_gives_it() {
        for sql in [
            "select orders.id from orders where public.orders.flag",
            "select id from public.orders where app.public.orders.flag",
            "select public.orders.* from orders",
            "select o.id from public.orders as o where o.flag",
            "with orders as (select * from orders) select orders.id from orders",
            "with s as (select * from orders) select t.id from s t where t.flag",
            "select x.id from (select * from orders) x where x.flag",
        ] {
            assert_eq!(problems(sql), [], "{sql}");
        }
        for (sql, name) in [
            ("select id from orders o where orders.flag", "orders"),
            (
                "select id from orders where other.public.orders.flag",
                "other.public.orders",
            ),
            ("select id from orders o where public.o.flag", "public.o"),
            (
                "with s as (select * from orders) select id from s where orders.flag",
                "orders",
            ),
            (
                "with s as (select * from orders) select id from s t where s.flag",
                "s",
            ),
            (
                "with orders as (select * from orders) select id from orders where public.orders.flag",
                "public.orders",
            ),
        ] {
            assert_eq!(
                problems(sql),
                [(1, format!("no table or alias `{name}` in FROM"))],
                "{sql}"
            );
        }
    }

    #[test]
    fn a_list_of_names_renames_from_the_left() {
        let model = checked("select a, total, b from orders o(a, b) where b = 'x'");
        let columns = |model: &CheckedModel| -> Vec<(String, Expr)> {
            let outputs = model.outputs.iter();
            outputs
                .map(|o| (o.spec.name.clone(), o.expr.clone()))
                .collect()
        };
        assert_eq!(
            columns(&model),
            [
                ("a".into(), col("id")),
                ("total".into(), col("total")),
                ("b".into(), col("status"))
            ]
        );
        assert_eq!(model.key, [0]);
        let model =
            checked("with s(a, b) as (select id, flag from orders) select y, b from s as z(y)");
        assert_eq!(
            columns(&model),
            [("y".into(), col("id")), ("b".into(), col("flag"))]
        );
        assert_eq!(
            problems("select a, status from orders o(a, b)"),
            [(1, "`o` has no column `status`".into())]
        );
    }

    #[test]
    fn ctes_and_nested_selects_flatten() {
        let flat = checked(
            "select id as order_id, quantity * 2 + 1 as x from orders
             where status = 'paid' and quantity > 0 and quantity * 2 < 10",
        );
        assert_eq!(flat.conditions.len(), 3);
        for sql in [
            "with source as (select * from orders where status = 'paid' and quantity > 0),
                  doubled as (select id as order_id, quantity * 2 as d from source)
             select order_id, d + 1 as x from doubled where d < 10",
            "select o as order_id, d + 1 as x
             from (select id, quantity * 2 as x from orders
                   where status = 'paid' and quantity > 0) s(o, d)
             where d < 10",
            "(with a as (select * from orders where status = 'paid')
              select id as order_id, quantity * 2 + 1 as x
              from (select * from a where quantity > 0) b where b.quantity * 2 < 10)",
        ] {
            let model = checked(sql);
            assert!(model.same_meaning(&flat), "{sql}: {model:?}");
        }
        // The inner one's rows are not all there.
        let unfiltered = checked("select id as order_id, quantity * 2 + 1 as x from orders");
        assert!(!unfiltered.same_meaning(&flat));
    }

    #[test]
    fn a_later_cte_hides_an_earlier_one_of_its_name() {
        let model = checked(
            "with a as (select id, quantity as n from orders),
                  b as (with a as (select id, small as n from orders) select * from a)
             select a.id, n from a",
        );
        assert_eq!(model.outputs[1].expr, col("quantity"));
        let model = checked(
            "with a as (select id, quantity as n from orders),
                  b as (with a as (select id, small as n from orders) select * from a)
             select b.id, n from b",
        );
        assert_eq!(model.outputs[1].expr, col("small"));
    }

    #[test]
    fn a_constant_part_that_fails_is_refused() {
        let by_zero = |part: &str| format!("`{part}` always fails: division by zero");
        let out_of_range =
            |part: &str, kind: &str| format!("`{part}` always fails: {kind} out of range");
        for (written, message) in [
            ("1 / 0", by_zero("1 / 0")),
            ("quantity + 5 % (2 - 2)", by_zero("5 % (2 - 2)")),
            ("2147483647 + 1", out_of_range("2147483647 + 1", "integer")),
            (
                "-(-2147483648)::integer",
                out_of_range("-(-2147483648)::INTEGER", "integer"),
            ),
            (
                "3000000000::integer",
                out_of_range("3000000000::INTEGER", "integer"),
            ),
            (
                "-32768::smallint",
                out_of_range("32768::SMALLINT", "smallint"),
            ),
            (
                "abs(-9223372036854775808)",
                out_of_range("abs(-9223372036854775808)", "bigint"),
            ),
            // Also in a branch that is never taken.
            ("case when quantity = 5 then 1 / 0 end", by_zero("1 / 0")),
            ("case when false then 1 / 0 end", by_zero("1 / 0")),
            ("case when true then 1 else 1 / 0 end", by_zero("1 / 0")),
            ("coalesce(1, 1 / 0)", by_zero("1 / 0")),
            ("flag and false and 1 / 0 = 1", by_zero("1 / 0")),
            ("nullif(1, 1) + 1 / 0", by_zero("1 / 0")),
        ] {
            for (sql, line) in [
                (format!("select id,\n{written} as x from orders"), 2),
                (
                    format!("select id from orders\n\nwhere ({written}) is null"),
                    3,
                ),
                (
                    format!(
                        "with unused as (select\n{written} as x from orders) select id from orders"
                    ),
                    2,
                ),
            ] {
                assert_eq!(problems(&sql), [(line, message.clone())], "{sql}");
            }
        }
        // A constant that comes from an inner select.
        assert_eq!(
            problems("select id,\n1 / z as x from (select id, 0 as z from orders) s"),
            [(2, by_zero("1 / z"))]
        );
        checked("select id, 1 / nullif(0, 0) as x, 2147483647::bigint + 1 as y from orders");
    }

    #[test]
    fn an_unused_cte_is_checked_too() {
        assert_eq!(
            problems("with x as (select\nspan + 1 as y from orders) select id from orders"),
            [(
                2,
                "`span` is interval; a model can only select it, rename it, or test it for NULL"
                    .into()
            )]
        );
        let model = checked("with x as (select id from orders where flag) select id from orders");
        assert_eq!(model.conditions, []);
    }

    #[test]
    fn a_problem_in_a_cte_is_told_once() {
        assert_eq!(
            problems(
                "with x as (select missing as id,\nflag + 1 as y from orders) select id, y, y * 2 as z from x"
            ),
            [
                (1, "public.orders has no column `missing`".into()),
                (2, "`flag + 1` needs numbers, not boolean".into()),
                (2, LACKS_ID.into()),
            ]
        );
    }

    #[test]
    fn a_missing_key_is_told_with_every_other_problem() {
        let interval =
            "`span` is interval; a model can only select it, rename it, or test it for NULL";
        for (sql, others) in [
            (
                "with s as (select span + 1 as x, status from orders) select x, status from s",
                vec![interval],
            ),
            (
                "with s as (select * from orders), s2 as (select id, missing, absent from s)
                 select status from s2",
                vec![
                    "`s` has no column `missing`",
                    "`s` has no column `absent`",
                    "`s2` has no column `status`",
                ],
            ),
            // The key misspelled.
            (
                "select idd as id from orders",
                vec!["public.orders has no column `idd` (did you mean `id`?)"],
            ),
        ] {
            let mut found: Vec<String> = problems(sql).into_iter().map(|(_, m)| m).collect();
            assert_eq!(found.pop().as_deref(), Some(LACKS_ID), "{sql}");
            assert_eq!(found, others, "{sql}");
        }
    }

    #[test]
    fn the_key_must_be_a_plain_column() {
        for sql in [
            "with s as (select * from orders)\nselect status from s",
            "select quantity\n, 1 as id from orders",
            "select id + 0 as id from orders",
            "select id::bigint as id from orders",
            "select coalesce(id) as id from orders",
            "select big as id from orders",
        ] {
            let line = 1 + usize::from(sql.starts_with("with"));
            assert_eq!(problems(sql), [(line, LACKS_ID.into())], "{sql}");
        }
        for (sql, key) in [
            ("select status, id as order_id from orders", 1),
            ("select status, (o.id) as a, id as b from orders o", 1),
            (
                "with s as (select id as k from orders) select flag, k from (select k, true as flag from s) t",
                1,
            ),
            ("select * from orders", 0),
        ] {
            assert_eq!(checked(sql).key, [key], "{sql}");
        }

        let mut catalog = catalog();
        catalog.tables[0].key = vec!["quantity".into(), "id".into()];
        let model = check_in(&catalog, "select id, status, quantity as q from orders").unwrap();
        assert_eq!(model.key, [2, 0]);
        assert_eq!(
            check_in(&catalog, "select status from orders").unwrap_err(),
            [(
                1,
                "the output lacks key columns `quantity`, `id` of public.orders: select them as \
                 plain columns"
                    .into()
            )]
        );
    }

    #[test]
    fn a_column_no_model_can_read_is_refused_only_where_it_is_read() {
        let mut catalog = catalog();
        let total = &mut catalog.tables[0].columns[2];
        total.unreadable = Some("is a generated column; leave it out".into());
        for (sql, lines) in [
            ("select id,\ntotal\nfrom orders", vec![2]),
            ("select id,\ntotal as t\nfrom orders", vec![2]),
            ("select\n*\nfrom orders\nwhere total is null", vec![2, 4]),
            (
                "with s as (select * from orders)\nselect id,\ntotal from s",
                vec![3],
            ),
            (
                "with s as (select id,\ntotal as t from orders)\nselect id, t from s",
                vec![2],
            ),
            (
                "with s as (select id,\ntotal is null as t from orders)\nselect id from s\nwhere t",
                vec![2],
            ),
            (
                "with s as (select *\nfrom orders where total is null)\nselect id from s",
                vec![2],
            ),
            // A list of names is all that ever names it.
            ("select a,\nc from orders o(a, b, c)", vec![2]),
            (
                "with s(a, b, c) as (select * from orders)\nselect a,\nc from s",
                vec![1],
            ),
            ("with s as (select * from orders) select id from s", vec![]),
            (
                "with s as (select id from orders where total is null) select id from orders",
                vec![],
            ),
        ] {
            let message = "`total` is a generated column; leave it out";
            let expected: Vec<_> = lines.iter().map(|&n| (n, message.to_string())).collect();
            let found = check_in(&catalog, sql).err().unwrap_or_default();
            assert_eq!(found, expected, "{sql}");
        }
    }

    #[test]
    fn every_models_problems_are_reported() {
        let sources = [
            ("a", "select id, missing\nfrom orders\nwhere quantity"),
            ("b", "select id from orders"),
            ("c", "select emial,\ntotal\nfrom customers"),
        ];
        let models: Vec<Model> = sources
            .iter()
            .map(|(name, sql)| {
                Model::parse(name, Path::new(&format!("/srv/{name}.sql")), sql).unwrap()
            })
            .collect();
        let (models, problems) = check_models(&models, &catalog());
        assert_eq!(models.len(), 1);
        assert_eq!(models[0].name, "b");
        let problems: Vec<String> = problems.iter().map(ToString::to_string).collect();
        assert_eq!(
            problems,
            [
                "/srv/a.sql line 1: public.orders has no column `missing`",
                "/srv/a.sql line 3: `quantity` is integer, where a boolean is needed",
                "/srv/c.sql line 1: public.customers has no column `emial` (did you mean \
                 `email`?)",
                "/srv/c.sql line 1: the output lacks key column `id` of public.customers: \
                 select it as a plain column",
                "/srv/c.sql line 2: public.customers has no column `total`",
            ]
        );
    }

    #[test]
    fn a_long_chain_is_checked_and_stays_flat() {
        let chain = |op: &str| {
            let conditions: Vec<String> = (0..2000).map(|n| format!("quantity <> {n}\n")).collect();
            conditions.join(op)
        };
        let model = checked(&format!("select id from orders where {}", chain(" and ")));
        assert_eq!(model.conditions.len(), 2000);
        let model = checked(&format!("select id from orders where {}", chain(" or ")));
        let [Expr::Or(parts)] = model.conditions.as_slice() else {
            panic!("{} conditions", model.conditions.len());
        };
        assert_eq!(parts.len(), 2000);
        // Also as a part of something else, and where it is not the first word.
        let model = checked(&format!(
            "with s as (select id, ({}) is null as x from orders where not ({}))
             select id, x from s where x",
            chain(" and "),
            chain(" or "),
        ));
        // `NOT` of an `OR` is an `AND`.
        assert_eq!(model.conditions.len(), 2001);
        let found = problems(&format!(
            "select id, 1 + ({}) as x from orders",
            chain(" and ")
        ));
        assert_eq!(found.len(), 1);
    }

    #[test]
    fn deep_nesting_is_checked() {
        // As deep as the parser goes.
        for (open, depth) in [("(", 45), ("(1 + ", 22), ("- (", 22)] {
            let nested = format!("{}quantity{}", open.repeat(depth), ")".repeat(depth));
            checked(&format!("select id, {nested} as x from orders"));
        }
        let sum = vec!["quantity"; MAX_DEPTH + 1].join(" + ");
        checked(&format!("select id, {sum} as x from orders"));
    }

    #[test]
    fn a_model_that_nests_too_deep_is_refused() {
        // Each CTE is one more operation on the last one's column.
        let nested = |count: usize| {
            let mut sql = "with c0 as (select id, quantity as x from orders)".to_string();
            for n in 1..=count {
                sql += &format!(",\nc{n} as (select id, -x as x from c{})", n - 1);
            }
            sql + &format!("\nselect id, x from c{count}")
        };
        checked(&nested(MAX_DEPTH));
        let message = "the expression nests more than 100 operations deep; split it up";
        assert_eq!(
            problems(&nested(MAX_DEPTH + 1)),
            [(MAX_DEPTH + 2, message.into())]
        );
    }

    #[test]
    fn a_model_that_grows_too_large_is_refused() {
        let message = "the model comes to more than 1000000 parts once its CTEs, COALESCE, \
                       NULLIF, BETWEEN, CASE, and abs are written out; nest them less deeply";
        // Each `COALESCE` doubles what is in it.
        let nested = |count: usize| {
            format!(
                "select id,\n{}quantity{} as x from orders",
                "coalesce(\n".repeat(count),
                ", small)".repeat(count)
            )
        };
        checked(&nested(17));
        assert_eq!(problems(&nested(18)), [(2, message.into())]);
        assert_eq!(problems(&nested(40)), [(24, message.into())]);

        for (open, close) in [
            ("nullif(", ", small)"),
            ("abs(", ")"),
            ("case ", " when 1 then 2 when 3 then 4 end"),
            ("(", " in (1, 2, 3))::integer"),
            ("(", " between 1 and 2)::integer"),
        ] {
            let sql = format!(
                "select id, {}quantity{} as x from orders",
                open.repeat(40),
                close.repeat(40)
            );
            assert_eq!(problems(&sql), [(1, message.into())], "{open}{close}");
        }
        // Also when CTEs multiply it.
        let mut sql = "with c0 as (select id, quantity as x from orders)".to_string();
        for n in 1..=40 {
            sql += &format!(",\nc{n} as (select id, x + x as x from c{})", n - 1);
        }
        assert_eq!(
            problems(&format!("{sql} select id from c40")),
            [(19, message.into())]
        );
        // A filter that many CTEs pass on is still only one.
        let ids: Vec<String> = (0..2000).map(|id| format!("{id}\n")).collect();
        let mut sql = format!(
            "with c0 as (select * from orders where id in ({}))",
            ids.join(",")
        );
        for n in 1..=200 {
            sql += &format!(", c{n} as (select * from c{})", n - 1);
        }
        checked(&format!("{sql} select id from c200"));
    }
}
