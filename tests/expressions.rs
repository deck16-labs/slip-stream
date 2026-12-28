//! Slip-stream and a real Postgres compute the same: every construct a model
//! may use, alone and in random nestings, over rows of edge values.

mod support;

use std::cell::Cell;
use std::collections::BTreeMap;
use std::path::Path;

use postgres::Client;
use postgres::types::Type;

use slip_stream::change::{
    ChangeBatch, ChangeBatchBuilder, ColumnSpec, Op, SourceType, ValueKind, ValueRef,
};
use slip_stream::model::{
    Catalog, CheckedModel, Collation, Evaluator, FailureKind, Model, SourceColumn, SourceTable,
    Uses, check_models,
};
use slip_stream::source::TableShape;
use support::TableName;
use support::pg::PgServer;
use support::stream::Rng;

const ROWS: i64 = 300;
const EXPRESSIONS: usize = 400;
const FILTERS: usize = 400;

/// The columns of `edge` after its key `id`.
const COLUMNS: &[(&str, ValueKind, &str)] = &[
    ("s1", ValueKind::Int16, "smallint"),
    ("s2", ValueKind::Int16, "smallint"),
    ("n1", ValueKind::Int32, "integer"),
    ("n2", ValueKind::Int32, "integer"),
    ("b1", ValueKind::Int64, "bigint"),
    ("b2", ValueKind::Int64, "bigint"),
    ("f1", ValueKind::Boolean, "boolean"),
    ("f2", ValueKind::Boolean, "boolean"),
    ("t1", ValueKind::Text, "text"),
    ("t2", ValueKind::Text, "text"),
    ("v1", ValueKind::Text, "varchar(10)"),
    ("v2", ValueKind::Text, "varchar(10)"),
];

const TEXTS: &[&str] = &["", "a", "A", "it's \\ é", "a\nb"];

/// Integers to write in an expression: the edges of each type, and more often
/// those that a small one reaches.
#[rustfmt::skip]
const INTEGERS: &[i64] = &[
    0, 0, 1, 1, 2, 5, -1, -5,
    i16::MAX as i64, i32::MIN as i64, i32::MAX as i64, i32::MAX as i64 + 1, i64::MIN, i64::MAX,
];

#[derive(Debug, Clone, PartialEq)]
enum Value {
    Null,
    Int(i64),
    Bool(bool),
    Text(&'static str),
}

/// What an expression gives for a row: its text, or how it fails.
type Outcome = Result<Option<String>, FailureKind>;

/// The outcome for each id, but for those that a filter drops.
type Outcomes = BTreeMap<i64, Outcome>;

/// The same rows in Postgres and in a batch.
struct Edge {
    client: Client,
    /// Postgres's, as `server_version_num` gives it.
    version: u32,
    catalog: Catalog,
    shape: TableShape,
    batch: ChangeBatch,
}

impl Edge {
    /// `table` is the test's own: the tests here share a server.
    fn new(rng: &mut Rng, table: &str) -> Edge {
        let server = PgServer::shared();
        let mut client = server.admin();
        let columns: Vec<String> = COLUMNS
            .iter()
            .map(|(name, _, declared)| format!("{name} {declared}"))
            .collect();
        client
            .batch_execute(&format!(
                "create table {table} (id bigint primary key, {})",
                columns.join(", ")
            ))
            .unwrap();

        let text = Uses::Text(Collation {
            id: 100,
            is_default: true,
            deterministic: true,
        });
        let id = ("id", ValueKind::Int64, "bigint");
        let columns: Vec<SourceColumn> = (1..)
            .zip([id].iter().chain(COLUMNS))
            .map(|(number, &(name, kind, declared))| SourceColumn {
                id: number,
                spec: ColumnSpec {
                    name: name.into(),
                    kind,
                    source_type: Some(SourceType {
                        system: "postgres".into(),
                        name: declared.into(),
                        builtin: true,
                    }),
                },
                uses: if kind == ValueKind::Text {
                    text
                } else {
                    Uses::All
                },
                unreadable: None,
            })
            .collect();
        let shape = TableShape {
            table: TableName {
                schema: "public".into(),
                name: table.into(),
            },
            columns: columns.iter().map(|column| column.spec.clone()).collect(),
            key: vec![0],
        };
        let mut builder = ChangeBatchBuilder::new(&shape.columns, &shape.key);
        for id in 1..=ROWS {
            let mut row = vec![Value::Int(id)];
            row.extend(COLUMNS.iter().map(|(_, kind, _)| edge_value(rng, *kind)));
            let written: Vec<String> = row.iter().map(literal).collect();
            client
                .batch_execute(&format!(
                    "insert into {table} values ({})",
                    written.join(", ")
                ))
                .unwrap();
            let values: Vec<ValueRef<'_>> = row
                .iter()
                .map(|value| match value {
                    Value::Null => ValueRef::Null,
                    Value::Int(value) => ValueRef::Int(*value),
                    Value::Bool(value) => ValueRef::Bool(*value),
                    Value::Text(value) => ValueRef::Text(value),
                })
                .collect();
            builder.push(Op::Insert, &values);
        }
        client.batch_execute(&format!("analyze {table}")).unwrap();
        let batch = builder.finish(&shape.table);
        let catalog = Catalog {
            database: "slip".into(),
            tables: vec![SourceTable {
                id: 1,
                name: shape.table.clone(),
                columns,
                key: vec!["id".into()],
            }],
            missing: Vec::new(),
        };
        Edge {
            client,
            version: server.version_num,
            catalog,
            shape,
            batch,
        }
    }

    fn table(&self) -> &str {
        &self.shape.table.name
    }

    /// Whether Postgres takes `sql`, and the type of its last column.
    fn prepare(&mut self, sql: &str) -> Option<Type> {
        let statement = self.client.prepare(sql).ok()?;
        statement.columns().last().map(|c| c.type_().clone())
    }

    /// `sql` as slip-stream reads it. `None` when it says that a constant part
    /// always fails, and Postgres agrees about that part.
    fn check(&mut self, sql: &str) -> Result<Option<CheckedModel>, String> {
        let model = Model::parse("m", Path::new("m.sql"), sql)
            .map_err(|problems| format!("slip-stream refuses it: {problems:?}"))?;
        let (mut models, problems) = check_models(&[model], &self.catalog);
        if let Some(model) = models.pop() {
            return Ok(Some(model));
        }
        let failing = problems.iter().find_map(|problem| {
            let (part, _) = problem.message.split_once("` always fails: ")?;
            part.strip_prefix('`')
        });
        if let Some(part) = failing {
            let sql = format!("select ({part})::text from {} limit 1", self.table());
            if self
                .client
                .query(&sql, &[])
                .is_err_and(|error| failure_kind(&error).is_some())
            {
                return Ok(None);
            }
        }
        Err(format!("slip-stream refuses it: {problems:?}"))
    }

    /// What slip-stream computes for each row that passes: the text of the last
    /// column.
    fn compute(&self, model: &CheckedModel) -> Outcomes {
        let applied = Evaluator::new(model, &self.shape).apply(&self.batch);
        let writes = &applied.writes;
        let last = writes.columns().len() - 1;
        let mut outcomes: Outcomes = (0..writes.num_rows())
            .map(|row| {
                assert_eq!(writes.op(row), Op::Upsert);
                let ValueRef::Int(id) = writes.value(0, row) else {
                    panic!("a row without its key");
                };
                let text = match writes.value(last, row) {
                    ValueRef::Null => None,
                    ValueRef::Int(value) => Some(value.to_string()),
                    ValueRef::Bool(value) => Some(value.to_string()),
                    ValueRef::Text(value) => Some(value.to_string()),
                };
                (id, Ok(text))
            })
            .collect();
        for (row, failure) in &applied.failures {
            let ValueRef::Int(id) = self.batch.value(0, *row) else {
                panic!("a row without its key");
            };
            let written = outcomes.insert(id, Err(failure.kind));
            assert_eq!(written, None, "a row that fails is not written");
        }
        outcomes
    }

    /// What Postgres computes for each row, one by one: `sql` gives a text for
    /// the row whose id is `the_id`, or no row.
    fn one_by_one(&mut self, sql: &str) -> Outcomes {
        let table = self.table().to_string();
        self.client
            .batch_execute(&format!(
                "create or replace function pg_temp.one_by_one()
                 returns table (the_id bigint, gives boolean, the_text text, fails text)
                 language plpgsql as $one_by_one$
                 begin
                   for the_id in select {table}.id from {table} order by 1 loop
                     fails := null;
                     gives := false;
                     begin
                       {sql};
                       gives := found;
                     exception when division_by_zero or numeric_value_out_of_range then
                       fails := sqlstate;
                     end;
                     return next;
                   end loop;
                 end $one_by_one$"
            ))
            .unwrap();
        let rows = self
            .client
            .query("select * from pg_temp.one_by_one()", &[])
            .unwrap();
        let outcomes = rows.iter().filter_map(|row| {
            let outcome = match (row.get("fails"), row.get("gives")) {
                (Some(code), _) => Err(kind_of(code).expect("only these are caught")),
                (None, true) => Ok(row.get("the_text")),
                (None, false) => return None,
            };
            Some((row.get("the_id"), outcome))
        });
        outcomes.collect()
    }

    /// Compares an expression as an output column. `false` when there is
    /// nothing to compare.
    fn compare_expression(&mut self, expression: &Written) -> Result<bool, String> {
        let excused = self.excused(expression);
        let expression = &expression.text;
        let table = self.table().to_string();
        let sql = format!("select id, {expression} as x from {table}");
        let Some(its_type) = self.prepare(&sql) else {
            return Ok(false);
        };
        let Some(model) = self.check(&sql)? else {
            return Ok(false);
        };
        let kind = match its_type {
            Type::INT2 => ValueKind::Int16,
            Type::INT4 => ValueKind::Int32,
            Type::INT8 => ValueKind::Int64,
            Type::BOOL => ValueKind::Boolean,
            Type::TEXT | Type::VARCHAR => ValueKind::Text,
            other => return Err(format!("Postgres gives it the type {other}")),
        };
        if model.outputs[1].spec.kind != kind {
            return Err(format!(
                "slip-stream gives it the kind {:?}, Postgres {kind:?}",
                model.outputs[1].spec.kind
            ));
        }
        let query = format!("select id, ({expression})::text from {table}");
        let theirs: Outcomes = match self.client.query(&query, &[]) {
            Ok(rows) => rows
                .iter()
                .map(|row| (row.get(0), Ok(row.get(1))))
                .collect(),
            Err(error) if failure_kind(&error).is_some() => self.one_by_one(&format!(
                "select ({expression})::text into the_text from {table} where id = the_id"
            )),
            Err(error) => return Err(format!("Postgres fails otherwise: {error:?}")),
        };
        self.same(&self.compute(&model), &theirs, |our, their| {
            our == their || (excused && matches!(their, Some(Err(_))))
        })?;
        Ok(true)
    }

    /// Compares an expression as a `WHERE`. `false` when there is nothing to
    /// compare.
    fn compare_filter(&mut self, filter: &Written) -> Result<bool, String> {
        let excused = self.excused(filter);
        let filter = &filter.text;
        let table = self.table().to_string();
        let sql = format!("select id from {table} where {filter}");
        if self.prepare(&sql).is_none() {
            return Ok(false);
        }
        let Some(model) = self.check(&sql)? else {
            return Ok(false);
        };
        let theirs: Outcomes = match self.client.query(&sql, &[]) {
            Ok(rows) => rows.iter().map(|row| (row.get(0), Ok(None))).collect(),
            Err(error) if failure_kind(&error).is_some() => self.one_by_one(&format!(
                "select null::text into the_text from {table} where id = the_id and ({filter})"
            )),
            Err(error) => return Err(format!("Postgres fails otherwise: {error:?}")),
        };
        let mut ours = self.compute(&model);
        ours.values_mut()
            .for_each(|our| *our = our.clone().map(|_| None));
        // Where several conditions fail, slip-stream names the first as written,
        // and Postgres the first it tries, which is the cheapest.
        for condition in &model.conditions {
            let alone = CheckedModel {
                conditions: vec![condition.clone()],
                ..model.clone()
            };
            for (id, outcome) in self.compute(&alone) {
                if let (Some(our @ Err(_)), Some(their)) = (ours.get_mut(&id), theirs.get(&id))
                    && outcome.is_err()
                    && outcome == *their
                {
                    *our = outcome;
                }
            }
        }
        self.same(&ours, &theirs, |our, their| {
            // Postgres may fail for a row that another condition drops.
            let fails = matches!(their, Some(Err(_)));
            our == their || (fails && (our.is_none() || excused))
        })?;
        Ok(true)
    }

    /// Whether Postgres is older than what slip-stream follows for `written`, and
    /// may fail in a part that slip-stream does not compute.
    fn excused(&self, written: &Written) -> bool {
        written.tested_never_null && self.version < 190_000
    }

    /// The first row whose outcomes, ours and Postgres's, are not the `same`.
    fn same(
        &self,
        ours: &Outcomes,
        theirs: &Outcomes,
        same: impl Fn(Option<&Outcome>, Option<&Outcome>) -> bool,
    ) -> Result<(), String> {
        for id in 1..=ROWS {
            let (our, their) = (ours.get(&id), theirs.get(&id));
            if !same(our, their) {
                let row = usize::try_from(id - 1).unwrap();
                let values: Vec<String> = (0..self.shape.columns.len())
                    .map(|column| {
                        let name = &self.shape.columns[column].name;
                        format!("{name} {:?}", self.batch.value(column, row))
                    })
                    .collect();
                return Err(format!(
                    "slip-stream {}, Postgres {}, for {}",
                    show(our),
                    show(their),
                    values.join(", ")
                ));
            }
        }
        Ok(())
    }
}

fn show(outcome: Option<&Outcome>) -> String {
    match outcome {
        None => "drops the row".into(),
        Some(Ok(value)) => format!("gives {value:?}"),
        Some(Err(kind)) => format!("fails ({kind:?})"),
    }
}

/// How Postgres failed, if it did as slip-stream may too.
fn failure_kind(error: &postgres::Error) -> Option<FailureKind> {
    kind_of(error.code()?.code())
}

fn kind_of(sqlstate: &str) -> Option<FailureKind> {
    match sqlstate {
        "22012" => Some(FailureKind::DivisionByZero),
        "22003" => Some(FailureKind::OutOfRange),
        _ => None,
    }
}

fn edge_value(rng: &mut Rng, kind: ValueKind) -> Value {
    if rng.one_in(6) {
        return Value::Null;
    }
    let (least, greatest) = match kind {
        ValueKind::Boolean => return Value::Bool(rng.one_in(2)),
        ValueKind::Text => return Value::Text(pick(rng, TEXTS)),
        ValueKind::Int16 => (i16::MIN.into(), i16::MAX.into()),
        ValueKind::Int32 => (i32::MIN.into(), i32::MAX.into()),
        ValueKind::Int64 => (i64::MIN, i64::MAX),
    };
    Value::Int(pick(rng, &[0, 1, -1, 5, least, greatest]))
}

fn literal(value: &Value) -> String {
    match value {
        Value::Null => "null".into(),
        Value::Int(value) => format!("'{value}'"),
        Value::Bool(value) => value.to_string(),
        Value::Text(value) => quoted(value),
    }
}

fn quoted(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

fn pick<T: Copy>(rng: &mut Rng, from: &[T]) -> T {
    from[usize::try_from(rng.below(from.len() as u64)).unwrap()]
}

/// How tightly an operator binds in Postgres, from its grammar. An operand that
/// binds less than its place asks for needs parentheses.
mod binds {
    pub const OR: u8 = 1;
    pub const AND: u8 = 2;
    pub const NOT: u8 = 3;
    pub const IS: u8 = 4;
    pub const COMPARISON: u8 = 5;
    /// `IN` and `BETWEEN`.
    pub const RANGE: u8 = 6;
    pub const SUM: u8 = 7;
    pub const PRODUCT: u8 = 8;
    pub const MINUS: u8 = 9;
    pub const CAST: u8 = 10;
    pub const WHOLE: u8 = 11;
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Family {
    Integer,
    Boolean,
    Text,
}

#[derive(Clone)]
struct Sql {
    text: String,
    kind: ValueKind,
    binds: u8,
    /// Whether it names a column.
    varies: bool,
    /// Whether Postgres 19 may know that it is never NULL. Too often rather than
    /// too seldom: what it simplifies away is not followed here.
    never_null: bool,
}

/// Writes random expressions.
struct Writer<'a> {
    rng: &'a mut Rng,
    /// Whether operands get the parentheses they could do without.
    parentheses: bool,
    /// The parts of the expression so far, each with its family and the levels
    /// it may have. Some are used again, because Postgres's planner looks for
    /// what a filter says twice.
    written: Vec<(Family, u32, Sql)>,
    /// Whether something that is never NULL was tested for NULL: see `Written`.
    tested_never_null: bool,
}

/// An expression, and whether it tests for NULL a part that is never NULL, as in
/// `coalesce(10 / n1, 0) is null`, or compares such a part with itself. Postgres
/// 19 answers the first without computing the part, and the second where it is a
/// condition, and slip-stream does the same. Earlier versions compute it, and may
/// fail.
struct Written {
    text: String,
    tested_never_null: bool,
}

impl Writer<'_> {
    fn family(&mut self) -> Family {
        pick(
            self.rng,
            &[
                Family::Integer,
                Family::Integer,
                Family::Boolean,
                Family::Text,
            ],
        )
    }

    fn column(&mut self, family: Family) -> Sql {
        let columns: Vec<(&str, ValueKind)> = COLUMNS
            .iter()
            .map(|&(name, kind, _)| (name, kind))
            .filter(|&(_, kind)| match family {
                Family::Integer => !matches!(kind, ValueKind::Boolean | ValueKind::Text),
                Family::Boolean => kind == ValueKind::Boolean,
                Family::Text => kind == ValueKind::Text,
            })
            .collect();
        let (name, kind) = pick(self.rng, &columns);
        Sql {
            text: name.into(),
            kind,
            binds: binds::WHOLE,
            varies: true,
            never_null: false,
        }
    }

    fn literal(&mut self, family: Family) -> Sql {
        let (text, kind) = match family {
            Family::Integer => {
                let value = pick(self.rng, INTEGERS);
                let kind = match i32::try_from(value) {
                    Ok(_) => ValueKind::Int32,
                    Err(_) => ValueKind::Int64,
                };
                (value.to_string(), kind)
            }
            Family::Boolean => (self.rng.one_in(2).to_string(), ValueKind::Boolean),
            Family::Text => {
                let text = pick(self.rng, TEXTS);
                let text = match self.rng.below(4) {
                    0 => format!("$${text}$$"),
                    _ => quoted(text),
                };
                (text, ValueKind::Text)
            }
        };
        let binds = match text.starts_with('-') {
            true => binds::MINUS,
            false => binds::WHOLE,
        };
        Sql {
            text,
            kind,
            binds,
            varies: false,
            never_null: true,
        }
    }

    /// Up to `depth` levels of operators over columns and literals.
    fn expression(&mut self, family: Family, depth: u32) -> Sql {
        if depth == 0 || self.rng.one_in(8) {
            return match self.rng.below(3) {
                0 => self.literal(family),
                _ => self.column(family),
            };
        }
        if self.rng.one_in(5) {
            let again: Vec<&Sql> = self
                .written
                .iter()
                .filter(|(of, levels, _)| *of == family && *levels <= depth)
                .map(|(_, _, sql)| sql)
                .collect();
            if !again.is_empty() {
                return pick(self.rng, &again).clone();
            }
        }
        let below = depth - 1;
        let sql = if self.rng.one_in(4) {
            self.choice(family, below)
        } else {
            match family {
                Family::Integer => self.integer(below),
                Family::Boolean => self.boolean(below),
                Family::Text => {
                    let from = self.family();
                    let value = self.varying(from, below);
                    self.cast(value, "text", ValueKind::Text)
                }
            }
        };
        self.written.push((family, depth, sql.clone()));
        sql
    }

    /// An expression that names a column.
    fn varying(&mut self, family: Family, depth: u32) -> Sql {
        let sql = self.expression(family, depth);
        if sql.varies { sql } else { self.column(family) }
    }

    /// `operand` where something that binds as tightly as `place` is needed.
    fn at(&self, place: u8, operand: &Sql) -> String {
        if operand.binds < place || (self.parentheses && operand.binds < binds::WHOLE) {
            format!("({})", operand.text)
        } else {
            operand.text.clone()
        }
    }

    fn cast(&mut self, value: Sql, to: &str, kind: ValueKind) -> Sql {
        let (text, binds) = if self.rng.one_in(3) {
            (format!("cast({} as {to})", value.text), binds::WHOLE)
        } else {
            (
                format!("{}::{to}", self.at(binds::CAST, &value)),
                binds::CAST,
            )
        };
        Sql {
            text,
            kind,
            binds,
            varies: value.varies,
            never_null: value.never_null,
        }
    }

    fn integer(&mut self, depth: u32) -> Sql {
        match self.rng.below(10) {
            0..=5 => {
                let left = self.expression(Family::Integer, depth);
                let right = match left.varies {
                    true => self.expression(Family::Integer, depth),
                    false => self.varying(Family::Integer, depth),
                };
                let (operator, place) = pick(
                    self.rng,
                    &[
                        ("+", binds::SUM),
                        ("-", binds::SUM),
                        ("*", binds::PRODUCT),
                        ("/", binds::PRODUCT),
                        ("%", binds::PRODUCT),
                    ],
                );
                let text = format!(
                    "{} {operator} {}",
                    self.at(place, &left),
                    self.at(place + 1, &right)
                );
                Sql {
                    text,
                    kind: wider(left.kind, right.kind),
                    binds: place,
                    varies: true,
                    never_null: false,
                }
            }
            6 => {
                let value = self.varying(Family::Integer, depth);
                Sql {
                    text: format!("- {}", self.at(binds::MINUS, &value)),
                    binds: binds::MINUS,
                    never_null: false,
                    ..value
                }
            }
            7 => {
                let value = self.varying(Family::Integer, depth);
                Sql {
                    text: format!("abs({})", value.text),
                    binds: binds::WHOLE,
                    ..value
                }
            }
            8 => {
                let value = self.varying(Family::Integer, depth);
                let (to, kind) = pick(
                    self.rng,
                    &[
                        ("smallint", ValueKind::Int16),
                        ("integer", ValueKind::Int32),
                        ("bigint", ValueKind::Int64),
                    ],
                );
                self.cast(value, to, kind)
            }
            _ => {
                let value = self.varying(Family::Boolean, depth);
                self.cast(value, "integer", ValueKind::Int32)
            }
        }
    }

    fn boolean(&mut self, depth: u32) -> Sql {
        let varies = Cell::new(false);
        let never_null = Cell::new(false);
        let place = |writer: &Self, place: u8, operand: &Sql| {
            varies.set(varies.get() | operand.varies);
            never_null.set(never_null.get() | operand.never_null);
            writer.at(place, operand)
        };
        let (text, binds) = match self.rng.below(12) {
            0..=2 => {
                let family = self.family();
                let left = self.expression(family, depth);
                let right = self.expression(family, depth);
                let operator = match family {
                    Family::Text => pick(self.rng, &["=", "<>"]),
                    _ => pick(self.rng, &["=", "<>", "<", "<=", ">", ">="]),
                };
                self.tested_never_null |= is_same_never_null(&left, &right);
                let known = is_never_null_and_constant(&left, &right);
                let left = place(self, binds::RANGE, &left);
                let right = place(self, binds::RANGE, &right);
                never_null.set(known);
                (format!("{left} {operator} {right}"), binds::COMPARISON)
            }
            3..=5 => {
                let (operator, binds) = pick(self.rng, &[("and", binds::AND), ("or", binds::OR)]);
                let count = 2 + self.rng.below(2);
                let parts: Vec<String> = (0..count)
                    .map(|_| {
                        let part = self.expression(Family::Boolean, depth);
                        place(self, binds, &part)
                    })
                    .collect();
                (parts.join(&format!(" {operator} ")), binds)
            }
            6 => {
                let value = self.expression(Family::Boolean, depth);
                (
                    format!("not {}", place(self, binds::NOT, &value)),
                    binds::NOT,
                )
            }
            7 => {
                let family = self.family();
                let value = self.expression(family, depth);
                let test = pick(self.rng, &["is null", "is not null"]);
                self.tested_never_null |= value.never_null && value.varies;
                let value = place(self, binds::COMPARISON, &value);
                never_null.set(true);
                (format!("{value} {test}"), binds::IS)
            }
            8 => {
                let value = self.expression(Family::Boolean, depth);
                let test = pick(
                    self.rng,
                    &[
                        "is true",
                        "is not true",
                        "is false",
                        "is not false",
                        "is unknown",
                        "is not unknown",
                    ],
                );
                self.tested_never_null |= value.never_null && value.varies;
                let value = place(self, binds::COMPARISON, &value);
                never_null.set(true);
                (format!("{value} {test}"), binds::IS)
            }
            9 => {
                let family = pick(
                    self.rng,
                    &[Family::Integer, Family::Integer, Family::Boolean],
                );
                let not = pick(self.rng, &["", "not "]);
                let [value, low, high] = std::array::from_fn(|_| {
                    let operand = self.expression(family, depth);
                    place(self, binds::SUM, &operand)
                });
                (
                    format!("{value} {not}between {low} and {high}"),
                    binds::RANGE,
                )
            }
            10 => {
                let family = self.family();
                let value = self.expression(family, depth);
                let not = pick(self.rng, &["", "not "]);
                let count = 1 + self.rng.below(4);
                let mut known = false;
                let items: Vec<String> = (0..count)
                    .map(|_| {
                        let depth = pick(self.rng, &[0, depth]);
                        let item = self.expression(family, depth);
                        // One item is a plain comparison.
                        if count == 1 {
                            self.tested_never_null |= is_same_never_null(&value, &item);
                            known = is_never_null_and_constant(&value, &item);
                        }
                        place(self, binds::OR, &item)
                    })
                    .collect();
                let value = place(self, binds::SUM, &value);
                never_null.set(known);
                (
                    format!("{value} {not}in ({})", items.join(", ")),
                    binds::RANGE,
                )
            }
            _ => match self.rng.below(4) {
                0 => {
                    let value = self.varying(Family::Integer, depth);
                    let value = match value.kind {
                        ValueKind::Int32 => value,
                        _ => self.cast(value, "integer", ValueKind::Int32),
                    };
                    let cast = self.cast(value, "boolean", ValueKind::Boolean);
                    (place(self, binds::OR, &cast), cast.binds)
                }
                _ => {
                    let family = self.family();
                    let left = self.expression(family, depth);
                    let right = self.expression(family, depth);
                    let not = pick(self.rng, &["", "not "]);
                    self.tested_never_null |= is_same_never_null(&left, &right)
                        || is_never_null_and_constant(&left, &right);
                    // It is a NULL test if one of them is NULL, and may be a constant
                    // if both are.
                    let may_test = left.never_null || right.never_null;
                    let left = place(self, binds::COMPARISON, &left);
                    let right = place(self, binds::COMPARISON, &right);
                    never_null.set(may_test);
                    (format!("{left} is {not}distinct from {right}"), binds::IS)
                }
            },
        };
        Sql {
            text,
            kind: ValueKind::Boolean,
            binds,
            varies: varies.get(),
            never_null: never_null.get() || !varies.get(),
        }
    }

    /// `CASE`, `COALESCE`, or `NULLIF`, which give any family.
    fn choice(&mut self, family: Family, depth: u32) -> Sql {
        let varies = Cell::new(false);
        let part = |writer: &mut Self, family| {
            let sql = writer.expression(family, depth);
            varies.set(varies.get() | sql.varies);
            sql
        };
        let mut kind: Option<ValueKind> = None;
        let mut never_null = false;
        let mut result = |writer: &mut Self| {
            let sql = part(writer, family);
            never_null |= sql.never_null;
            kind = Some(kind.map_or(sql.kind, |kind| wider(kind, sql.kind)));
            sql.text
        };
        let text = match self.rng.below(5) {
            0 | 1 => {
                let operand = match self.rng.one_in(2) {
                    true => Some(self.family()),
                    false => None,
                };
                let tested = operand.unwrap_or(Family::Boolean);
                let mut case = "case".to_string();
                if operand.is_some() {
                    let operand = part(self, tested);
                    case += &format!(" {}", self.at(binds::OR, &operand));
                }
                for _ in 0..1 + self.rng.below(2) {
                    let when = part(self, tested);
                    let then = result(self);
                    case += &format!(" when {} then {then}", self.at(binds::OR, &when));
                }
                if !self.rng.one_in(3) {
                    case += &format!(" else {}", result(self));
                }
                case + " end"
            }
            2 | 3 => {
                let count = 1 + self.rng.below(3);
                let values: Vec<String> = (0..count).map(|_| result(self)).collect();
                format!("coalesce({})", values.join(", "))
            }
            _ => {
                let value = result(self);
                // Its type is the first one's alone.
                let other = part(self, family);
                format!("nullif({value}, {})", other.text)
            }
        };
        Sql {
            text,
            kind: kind.expect("each form has a result"),
            binds: binds::WHOLE,
            varies: varies.get(),
            never_null: never_null || !varies.get(),
        }
    }
}

/// Whether they are one thing that names a column and may never be NULL. Postgres
/// 19 does not compute it for the condition that it equals itself.
fn is_same_never_null(a: &Sql, b: &Sql) -> bool {
    a.never_null && a.varies && a.text == b.text
}

/// Whether one names a column and may never be NULL, and the other is constant or
/// may be simplified to a constant.
fn is_never_null_and_constant(a: &Sql, b: &Sql) -> bool {
    let known = |a: &Sql, b: &Sql| a.never_null && a.varies && (b.never_null || !b.varies);
    known(a, b) || known(b, a)
}

fn wider(a: ValueKind, b: ValueKind) -> ValueKind {
    match (a, b) {
        (ValueKind::Int64, _) | (_, ValueKind::Int64) => ValueKind::Int64,
        (ValueKind::Int32, _) | (_, ValueKind::Int32) => ValueKind::Int32,
        _ => a,
    }
}

/// Every operator, function, and cast a model may use, with each type it takes.
const LISTED: &[&str] = &[
    "s1 + s2",
    "n1 + n2",
    "b1 + b2",
    "s1 + n1",
    "n1 + b1",
    "s1 + 1",
    "s1 - s2",
    "n1 - n2",
    "b1 - b2",
    "s1 * s2",
    "n1 * n2",
    "b1 * b2",
    "s1 / s2",
    "n1 / n2",
    "b1 / b2",
    "s1 % s2",
    "n1 % n2",
    "b1 % b2",
    "- s1",
    "- n1",
    "- b1",
    "-n1 % 5",
    "abs(s1)",
    "abs(n1)",
    "abs(b1)",
    "s1 = s2",
    "s1 = b1",
    "n1 = n2",
    "b1 = b2",
    "f1 = f2",
    "t1 = t2",
    "v1 = v2",
    "t1 = v1",
    "n1 <> n2",
    "n1 != n2",
    "f1 <> f2",
    "t1 <> v1",
    "n1 < n2",
    "f1 < f2",
    "n1 <= n2",
    "f1 <= f2",
    "n1 > n2",
    "f1 > f2",
    "n1 >= n2",
    "f1 >= f2",
    "n1 between n2 and 5",
    "n1 not between n2 and 5",
    "f1 between false and f2",
    "n1 in (5)",
    "n1 in (0, 5, n2)",
    "n1 not in (0, 5, n2)",
    "f1 in (true, f2)",
    "t1 in ('', 'a', v1)",
    "t1 not in ('', 'a', v1)",
    "10 / n1 in (0, 10)",
    "n1 in (10 / n1, 0, 5)",
    "n1 in (10 / n1, 0)",
    "n1 is distinct from n2",
    "n1 is not distinct from n2",
    "f1 is distinct from f2",
    "t1 is distinct from t2",
    "t1 is not distinct from v2",
    "f1 and f2",
    "f1 or f2",
    "not f1",
    "f1 and 10 / n1 > 1",
    "10 / n1 > 1 and f1",
    "f1 or 10 / n1 > 1",
    "10 / n1 > 1 or f1",
    "f1 is true",
    "f1 is not true",
    "f1 is false",
    "f1 is not false",
    "f1 is unknown",
    "f1 is not unknown",
    "s1 is null",
    "n1 is not null",
    "b1 is null",
    "f1 is null",
    "t1 is null",
    "v1 is not null",
    "n1 notnull",
    "case when f1 then n1 end",
    "case when f1 then s1 when f2 then n1 else b1 end",
    "case when n1 <> 0 then 10 / n1 end",
    "case when f1 then t1 else v1 end",
    "case n1 when 0 then 'zero' when n2 then 'same' else t1 end",
    "case t1 when 'a' then 1 when '' then 2 end",
    "case 10 / n1 when 5 then 1 else 2 end",
    "coalesce(s1)",
    "coalesce(s1, n1, 5)",
    "coalesce(n1, 10 / n2)",
    "coalesce(t1, v1, 'none')",
    "coalesce(f1, false)",
    "nullif(n1, 0)",
    "10 / nullif(n1, 0)",
    "nullif(s1, b1)",
    "nullif(t1, '')",
    "nullif(f1, f2)",
    "n1::smallint",
    "b1::smallint",
    "s1::integer",
    "b1::integer",
    "s1::bigint",
    "n1::bigint",
    "n1::integer",
    "cast(b1 as integer)",
    "n1::boolean",
    "f1::integer",
    "f1::boolean",
    "s1::text",
    "n1::text",
    "b1::text",
    "f1::text",
    "v1::text",
    "t1::text",
    "0",
    "-2147483648",
    "2147483648",
    "-9223372036854775808",
    "true",
    "false",
    "''",
    "'it''s \\ é'",
    "$$it's$$",
    // What Postgres settles before it reads a row.
    "10 / n1 + nullif(1, 1)",
    "10 / n1 = nullif(1, 1)",
    "10 / n1 > 1 and false",
    "10 / n1 > 1 or true",
    "case when false then 10 / n1 else n2 end",
    "case when true then n2 else 10 / n1 end",
    "coalesce(5, 10 / n1)",
    "nullif(5, 10 / n1)",
    // Every Postgres computes these, though 19 knows that some like them are
    // never NULL.
    "((10 / n1 > 1) is distinct from true) is not null",
    "case when 10 / n1 is not null then 10 / n1 else 5 end is not null",
    "case 10 / n1 is null when false then 10 / n1 else 5 end is not null",
    "case 10 / n1 is not null when true then 10 / n1 else 5 end is not null",
    // The order in which operators bind.
    "not n1 = n2 is null",
    "n1 + 2 * n2",
    "n1 - n2 - 5",
    "n1 / 5 * 2",
    "f1 or f2 and not f1",
    "- n1::smallint",
    "n1 = n2 is not distinct from f1",
];

/// What only a `WHERE` can show: Postgres simplifies it, and tries its
/// conditions in the order it likes.
const FILTERED: &[&str] = &[
    "n1 <> 0 and 10 / n1 > 1",
    "10 / n1 > 1 and n1 <> 0",
    "n1 <> 0 and 10 / n2 > 1",
    "f1 and 10 / n1 > 1",
    "(f1 and 10 / n1 > 1) or (f1 and n1 = 3)",
    "f1 or (f1 and 10 / n1 > 1)",
    "not (not f1 or 10 / n1 > 1)",
    "not ((f1 or 10 / n1 > 1) and (f1 or n1 = 3))",
    "(10 / n1 > 1 and false) or f1",
    "(10 / n1 > 1 and nullif(1, 1) = 1) or f1",
    "(not n1 = 0 and 10 / n1 > 1) or (n1 <> 0 and f1)",
    "n1 in (0, 5) or (n1 in (0, 5) and 10 / n2 > 1)",
    "(not n1 in (0, 5) and 10 / n2 > 1) or n1 not in (0, 5)",
    "(n1 in (0, 5) and 10 / n2 > 1) or n1 in (0, 5) or f1",
    "((n1 = 0 or n1 = 5) and 10 / n2 > 1) or n1 = 0 or n1 = 5",
    "(f1 is distinct from true and 10 / n1 > 1) or true is distinct from f1",
    "(true is distinct from f1 and 10 / n1 > 1) or f1 is distinct from true",
    "(f1 is not distinct from false and 10 / n1 > 1) or false is not distinct from f1",
    "coalesce(10 / n1 > 1 and f1)",
    "(10 / n1 > 1 and f1)::boolean",
    "(10 / n1 > 1 and f1) = true",
    "10 / n1 = 10 / n1",
    "10 / n1 is not distinct from 10 / n1",
    "(n1 + 1) is not distinct from (n1 + 1)",
    "not (10 / n1 is distinct from 10 / n1)",
    "f1 or 10 / n1 is not distinct from 10 / n1",
    "f1 or (10 / n1 is null) = (10 / n1 is null)",
    "case 10 / n1 is null when false then 10 / n1 else 5 end \
     = case 10 / n1 is null when false then 10 / n1 else 5 end",
    "true",
    "false",
    "nullif(true, true)",
];

/// What Postgres 19 answers without computing `10 / n1`: see `Written`.
const NEVER_NULL: &[&str] = &[
    "coalesce(10 / n1, 5) is not null",
    "(10 / n1 is null) is not unknown",
    "(10 / n1 is null) = (10 / n1 is null)",
    "(10 / n1 is null) is not distinct from (10 / n1 is null)",
    "((10 / n1 > 1) is not true) is not null",
];

#[test]
fn every_listed_construct_matches_postgres() {
    let (mut rng, seed) = Rng::from_env();
    let mut edge = Edge::new(&mut rng, "listed");
    let mut differences = Vec::new();
    let written = |tested_never_null: bool| {
        move |text: &&str| Written {
            text: text.to_string(),
            tested_never_null,
        }
    };
    let never_null: Vec<Written> = NEVER_NULL.iter().map(written(true)).collect();
    let listed: Vec<Written> = LISTED.iter().map(written(false)).collect();
    for expression in listed.iter().chain(&never_null) {
        match edge.compare_expression(expression) {
            Ok(true) => {}
            Ok(false) => differences.push(format!("{}: Postgres refuses it", expression.text)),
            Err(difference) => differences.push(format!("{}: {difference}", expression.text)),
        }
    }
    let table = edge.table().to_string();
    let filtered: Vec<Written> = FILTERED.iter().map(written(false)).collect();
    let conditions = listed.iter().filter(|expression| {
        let its_type = edge.prepare(&format!("select {} from {table}", expression.text));
        its_type == Some(Type::BOOL)
    });
    let conditions: Vec<&Written> = conditions.chain(&filtered).chain(&never_null).collect();
    for filter in conditions {
        match edge.compare_filter(filter) {
            Ok(true) => {}
            Ok(false) => differences.push(format!("where {}: Postgres refuses it", filter.text)),
            Err(difference) => differences.push(format!("where {}: {difference}", filter.text)),
        }
    }
    assert!(
        differences.is_empty(),
        "seed {seed}:\n{}",
        differences.join("\n")
    );
}

#[test]
fn random_expressions_match_postgres() {
    let (mut rng, seed) = Rng::from_env();
    let mut edge = Edge::new(&mut rng, "edge");
    let mut write = |index: usize, family: Option<Family>| {
        let mut writer = Writer {
            rng: &mut rng,
            parentheses: index.is_multiple_of(2),
            written: Vec::new(),
            tested_never_null: false,
        };
        let family = family.unwrap_or_else(|| writer.family());
        let depth = 1 + writer.rng.below(4) as u32;
        Written {
            text: writer.varying(family, depth).text,
            tested_never_null: writer.tested_never_null,
        }
    };
    let mut skipped = 0;
    for index in 0..EXPRESSIONS {
        let expression = write(index, None);
        match edge.compare_expression(&expression) {
            Ok(compared) => skipped += usize::from(!compared),
            Err(difference) => panic!("seed {seed}: {difference}\n  {}", expression.text),
        }
    }
    for index in 0..FILTERS {
        let filter = write(index, Some(Family::Boolean));
        match edge.compare_filter(&filter) {
            Ok(compared) => skipped += usize::from(!compared),
            Err(difference) => panic!("seed {seed}: {difference}\n  where {}", filter.text),
        }
    }
    assert!(
        skipped <= (EXPRESSIONS + FILTERS) / 3,
        "seed {seed}: {skipped} were skipped"
    );
}
