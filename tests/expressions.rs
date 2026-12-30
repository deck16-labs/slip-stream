//! Slip-stream and a real Postgres compute the same: every construct a model
//! may use, alone and in random nestings, over rows of edge values.

mod support;

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use postgres::Client;
use postgres::types::{Kind, Type};

use slip_stream::change::{
    ChangeBatch, ChangeBatchBuilder, ColumnSpec, DecimalSize, Op, SourceType, ValueKind, ValueRef,
};
use slip_stream::model::{
    Catalog, CheckedModel, Collation, CollationRules, Evaluator, FailureKind, Model, SourceColumn,
    SourceTable, Uses, check_models,
};
use slip_stream::source::TableShape;
use slip_stream::written;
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
    ("d1", ValueKind::Numeric, "numeric"),
    ("d2", ValueKind::Numeric, "numeric"),
    ("p1", ValueKind::Numeric, "numeric(10,2)"),
    ("r1", ValueKind::Float32, "real"),
    ("r2", ValueKind::Float32, "real"),
    ("g1", ValueKind::Float64, "double precision"),
    ("g2", ValueKind::Float64, "double precision"),
    ("y1", ValueKind::Date, "date"),
    ("y2", ValueKind::Date, "date"),
    ("w1", ValueKind::Timestamp, "timestamp"),
    ("w2", ValueKind::Timestamp, "timestamp"),
    ("z1", ValueKind::TimestampTz, "timestamptz"),
    ("z2", ValueKind::TimestampTz, "timestamptz"),
    ("u1", ValueKind::Uuid, "uuid"),
    ("u2", ValueKind::Uuid, "uuid"),
    ("e1", ValueKind::Enum, "phase"),
    ("e2", ValueKind::Enum, "phase"),
    ("c1", ValueKind::Char, "char(4)"),
    ("c2", ValueKind::Char, "char(4)"),
];

/// Values of the kinds that have no literal of their own, as Postgres writes them. The
/// last timestamps are far enough from the last that Arrow has for intervals to be
/// added, because Postgres goes on for 30 more years.
fn texts(kind: ValueKind) -> &'static [&'static str] {
    match kind {
        ValueKind::Numeric => &[
            "0",
            "0.00",
            "1",
            "1.10",
            "-1.5",
            "2.5",
            "-2.5",
            "0.5",
            "7",
            "10000",
            "99999.995",
            "123456789012345678901234567890.123",
            "-0.000000000000000001",
            "1000000000000000000000000000000000000000000",
            "9223372036854775807.5",
            "NaN",
            "Infinity",
            "-Infinity",
        ],
        ValueKind::Float32 => &[
            "0",
            "-0",
            "0.1",
            "1.5",
            "-2.5",
            "3.5",
            "1e+38",
            "1e-40",
            "1.6777216e+07",
            "100000",
            "NaN",
            "Infinity",
            "-Infinity",
        ],
        ValueKind::Float64 => &[
            "0",
            "-0",
            "0.1",
            "1.5",
            "-2.5",
            "3.5",
            "1e+300",
            "1e-300",
            "9.007199254740992e+15",
            "123456789.123",
            "-32768.5",
            "NaN",
            "Infinity",
            "-Infinity",
        ],
        ValueKind::Date => &[
            "2000-01-01",
            "2024-02-29",
            "1999-12-31",
            "2026-12-28",
            "0001-01-01",
            "0044-03-15 BC",
            "4714-11-24 BC",
            "5874897-12-31",
            "290000-01-10",
            "infinity",
            "-infinity",
        ],
        ValueKind::Timestamp => &[
            "2000-01-01 00:00:00",
            "2024-02-29 23:59:59.999999",
            "1999-12-31 23:59:59.5",
            "2026-12-28 13:14:15.678901",
            "1969-12-31 00:00:00.000001",
            "0001-01-01 00:00:00",
            "0044-03-15 12:00:00 BC",
            "4714-11-24 00:00:00 BC",
            "290000-12-31 23:59:59.999999",
            "infinity",
            "-infinity",
        ],
        ValueKind::TimestampTz => &[
            "2000-01-01 00:00:00+00",
            "2024-02-29 23:59:59.999999+00",
            "0044-03-15 12:00:00+00 BC",
            "290000-12-31 23:59:59.999999+00",
            "infinity",
            "-infinity",
        ],
        ValueKind::Uuid => &[
            "00000000-0000-0000-0000-000000000000",
            "0b6bd1b6-3d0c-4b7c-8a4a-0c4a1f0f3f10",
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
            "ffffffff-ffff-ffff-ffff-ffffffffffff",
        ],
        ValueKind::Enum => &["new", "paid", "late"],
        ValueKind::Char => &["ab  ", "a   ", "    ", "abcd", "é   "],
        _ => TEXTS,
    }
}

const TEXTS: &[&str] = &[
    "",
    "a",
    "A",
    "it's \\ é",
    "a\nb",
    "  ab ",
    "a%b_",
    "ab,c,ab",
];

/// What a `numeric(10,2)` holds, but for `NaN`, which stops slip-stream.
const SIZED: &[&str] = &["0.00", "1.10", "-0.05", "99999999.99", "-99999999.99"];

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
        // What a model may not depend on is what slip-stream's own sessions have.
        client
            .batch_execute(
                "set timezone = 'UTC';
                 do $$ begin create type phase as enum ('new', 'paid', 'late');
                 exception when duplicate_object or unique_violation then null; end $$",
            )
            .unwrap();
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
                uses: match kind {
                    ValueKind::Text | ValueKind::Char => text,
                    _ => Uses::All,
                },
                casts_to_text: false,
                own_type: None,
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
            row.extend(COLUMNS.iter().map(|(_, kind, declared)| {
                match (edge_value(rng, *kind), *declared) {
                    (Value::Text(_), "numeric(10,2)") => Value::Text(pick(rng, SIZED)),
                    (value, _) => value,
                }
            }));
            let written: Vec<String> = row.iter().map(literal).collect();
            client
                .batch_execute(&format!(
                    "insert into {table} values ({})",
                    written.join(", ")
                ))
                .unwrap();
            let values: Vec<ValueRef<'_>> = row
                .iter()
                .zip(&shape.columns)
                .map(|(value, column)| match value {
                    Value::Null => ValueRef::Null,
                    Value::Int(value) => ValueRef::Int(*value),
                    Value::Bool(value) => ValueRef::Bool(*value),
                    Value::Text(value) => written::read(value, column.kind, column.size)
                        .unwrap_or_else(|why| panic!("{value} is unreadable: {why:?}")),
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
            encoding: "UTF8".into(),
            // The server's locale is C.
            collations: vec![CollationRules {
                id: 100,
                ..CollationRules::c()
            }],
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
        let evaluator = Evaluator::new(model, &self.shape);
        let filtered = evaluator.filter(&self.batch);
        let applied = evaluator.write(&self.batch, filtered, &BTreeSet::new());
        let writes = &applied.writes;
        let last = writes.columns().len() - 1;
        let mut outcomes: Outcomes = (0..writes.num_rows())
            .map(|row| {
                assert_eq!(writes.op(row), Op::Upsert);
                let ValueRef::Int(id) = writes.value(0, row) else {
                    panic!("a row without its key");
                };
                let text = written::write(&writes.value(last, row));
                let text = text.map(|text| text.into_owned());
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
                     exception when others then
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
                (Some(code), _) => match kind_of(code) {
                    Some(kind) => Err(kind),
                    None => panic!("Postgres fails otherwise, with {code}"),
                },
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
            Type::BPCHAR => ValueKind::Char,
            Type::UUID => ValueKind::Uuid,
            Type::NUMERIC => ValueKind::Numeric,
            Type::FLOAT4 => ValueKind::Float32,
            Type::FLOAT8 => ValueKind::Float64,
            Type::DATE => ValueKind::Date,
            Type::TIMESTAMP => ValueKind::Timestamp,
            Type::TIMESTAMPTZ => ValueKind::TimestampTz,
            ref other if matches!(other.kind(), Kind::Enum(_)) => ValueKind::Enum,
            other => return Err(format!("Postgres gives it the type {other}")),
        };
        if model.outputs[1].spec.kind != kind {
            return Err(format!(
                "slip-stream gives it the kind {:?}, Postgres {kind:?}",
                model.outputs[1].spec.kind
            ));
        }
        // The text of a `char(n)` has lost its blanks, and `concat` keeps them.
        let as_text = match kind {
            ValueKind::Char => {
                format!("case when ({expression}) is not null then concat({expression}) end")
            }
            _ => format!("({expression})::text"),
        };
        let query = format!("select id, {as_text} from {table}");
        let theirs: Outcomes = match self.client.query(&query, &[]) {
            Ok(rows) => rows
                .iter()
                .map(|row| (row.get(0), Ok(row.get(1))))
                .collect(),
            Err(error) if failure_kind(&error).is_some() => self.one_by_one(&format!(
                "select {as_text} into the_text from {table} where id = the_id"
            )),
            Err(error) => return Err(format!("Postgres fails otherwise: {error:?}")),
        };
        let is_sized = model.outputs[1].spec.size.is_some();
        self.same(&self.compute(&model), &theirs, |our, their| {
            let fails = matches!(their, Some(Err(_)));
            // An Arrow decimal has no `NaN`.
            let is_nan = matches!(their, Some(Ok(Some(text))) if text == "NaN");
            let has_no_place = is_sized && is_nan && our == Some(&Err(FailureKind::OutOfRange));
            our == their || (fails && excused) || has_no_place || ends_early(expression, their)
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
            our == their || (fails && (our.is_none() || excused)) || ends_early(filter, their)
        })?;
        Ok(true)
    }

    /// Whether Postgres is older than what slip-stream follows for `written`, and
    /// may fail in a part that slip-stream does not compute.
    fn excused(&self, written: &Written) -> bool {
        written.only_19_simplifies && self.version < 190_000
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

/// Whether Postgres fails at a pattern that ends in its escape character. DataFusion
/// takes the character for itself there.
fn ends_early(expression: &str, their: Option<&Outcome>) -> bool {
    expression.contains("like") && their == Some(&Err(FailureKind::Other))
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
        "22003" | "22008" => Some(FailureKind::OutOfRange),
        // A length below zero, a bad pattern, a field 0, and a NaN as an integer.
        "22011" | "22025" | "22023" | "0A000" => Some(FailureKind::Other),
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
        kind => return Value::Text(pick(rng, texts(kind))),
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
    Numeric,
    Float,
    Date,
    Timestamp,
    /// The kinds that only compare: a `timestamptz`, a `uuid`, an enum, a `char(n)`.
    Zoned,
    Uuid,
    Label,
    Padded,
}

impl Family {
    fn of(kind: ValueKind) -> Family {
        match kind {
            ValueKind::Int16 | ValueKind::Int32 | ValueKind::Int64 => Family::Integer,
            ValueKind::Boolean => Family::Boolean,
            ValueKind::Text => Family::Text,
            ValueKind::Numeric => Family::Numeric,
            ValueKind::Float32 | ValueKind::Float64 => Family::Float,
            ValueKind::Date => Family::Date,
            ValueKind::Timestamp => Family::Timestamp,
            ValueKind::TimestampTz => Family::Zoned,
            ValueKind::Uuid => Family::Uuid,
            ValueKind::Enum => Family::Label,
            ValueKind::Char => Family::Padded,
            ValueKind::Time | ValueKind::Bytes | ValueKind::Json | ValueKind::Other => {
                unreachable!("no column here has a type that is only carried")
            }
        }
    }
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
    /// See `Written`.
    only_19_simplifies: bool,
}

/// An expression, and whether Postgres 19 may simplify it where earlier versions do
/// not. It answers `coalesce(10 / n1, 0) is null` without computing the part that is
/// never NULL, and drops the condition that such a part equals itself. It takes
/// `coalesce(n1)` for `n1`, and so may find a condition in it that it has already.
/// slip-stream does the same. Earlier versions compute more, and may fail.
struct Written {
    text: String,
    only_19_simplifies: bool,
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
                Family::Numeric,
                Family::Numeric,
                Family::Float,
                Family::Date,
                Family::Timestamp,
                Family::Zoned,
                Family::Uuid,
                Family::Label,
                Family::Padded,
            ],
        )
    }

    /// A family that Postgres takes beside `family`: often itself.
    fn beside(&mut self, family: Family) -> Family {
        use Family::{Date, Float, Integer, Numeric, Timestamp};
        match family {
            Integer => pick(self.rng, &[Integer, Integer, Integer, Numeric, Float]),
            Numeric => pick(self.rng, &[Numeric, Numeric, Integer, Float]),
            Float => pick(self.rng, &[Float, Float, Integer, Numeric]),
            Date => pick(self.rng, &[Date, Date, Timestamp]),
            Timestamp => pick(self.rng, &[Timestamp, Timestamp, Date]),
            other => other,
        }
    }

    fn column(&mut self, family: Family) -> Sql {
        let columns: Vec<(&str, ValueKind)> = COLUMNS
            .iter()
            .map(|&(name, kind, _)| (name, kind))
            .filter(|&(_, kind)| Family::of(kind) == family)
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
            Family::Numeric => {
                let text = pick(
                    self.rng,
                    &[
                        "0.0",
                        "1.5",
                        "2.50",
                        "-0.5",
                        "1e3",
                        "1.5e-3",
                        "9223372036854775808",
                    ],
                );
                (text.to_string(), ValueKind::Numeric)
            }
            other => {
                // Typed, so that two literals that meet are not both texts.
                let (kind, its_type) = match other {
                    Family::Float => (ValueKind::Float64, "double precision"),
                    Family::Date => (ValueKind::Date, "date"),
                    Family::Timestamp => (ValueKind::Timestamp, "timestamp"),
                    Family::Zoned => (ValueKind::TimestampTz, "timestamptz"),
                    Family::Uuid => (ValueKind::Uuid, "uuid"),
                    Family::Label => (ValueKind::Enum, ""),
                    _ => (ValueKind::Char, ""),
                };
                let value = pick(self.rng, texts(kind));
                let text = match its_type {
                    // These have no cast in a model.
                    "" => return self.column(other),
                    _ => format!("'{value}'::{its_type}"),
                };
                return Sql {
                    text,
                    kind,
                    binds: binds::CAST,
                    varies: false,
                    never_null: true,
                };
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
                Family::Text => self.text(below),
                Family::Numeric => self.numeric(below),
                Family::Float => self.float(below),
                Family::Date => self.date(below),
                Family::Timestamp => self.timestamp(below),
                Family::Zoned => {
                    let value = self.varying(Family::Timestamp, below);
                    self.at_utc(value, ValueKind::TimestampTz)
                }
                Family::Uuid | Family::Label | Family::Padded => self.choice(family, below),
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

    /// A function call, or anything else that `text` writes with parentheses of its
    /// own, over operands of which one varies.
    fn call(&self, text: String, kind: ValueKind) -> Sql {
        Sql {
            text,
            kind,
            binds: binds::WHOLE,
            varies: true,
            never_null: false,
        }
    }

    fn at_utc(&mut self, value: Sql, kind: ValueKind) -> Sql {
        self.call(format!("(({}) at time zone 'UTC')", value.text), kind)
    }

    /// `left operator right` for an operator of `operators`.
    fn operation(
        &mut self,
        operators: &[(&'static str, u8)],
        left: &Sql,
        right: &Sql,
        kind: ValueKind,
    ) -> Sql {
        let (operator, place) = pick(self.rng, operators);
        Sql {
            text: format!(
                "{} {operator} {}",
                self.at(place, left),
                self.at(place + 1, right)
            ),
            kind,
            binds: place,
            varies: left.varies || right.varies,
            never_null: false,
        }
    }

    fn text(&mut self, depth: u32) -> Sql {
        let value = self.varying(Family::Text, depth);
        let other = self.expression(Family::Text, depth);
        let (a, b) = (&value.text, &other.text);
        let count = pick(self.rng, &["0", "1", "2", "-1", "3", "n1"]);
        let text = match self.rng.below(12) {
            0 | 1 => {
                let from = self.family();
                let from = if from == Family::Zoned {
                    Family::Date
                } else {
                    from
                };
                let value = self.varying(from, depth);
                return self.cast(value, "text", ValueKind::Text);
            }
            2 => {
                let text = format!(
                    "{} || {}",
                    self.at(binds::SUM, &value),
                    self.at(binds::SUM, &other)
                );
                format!("({text})")
            }
            3 => format!("lower({a})"),
            4 => format!("upper({a})"),
            5 => {
                let which = pick(self.rng, &["btrim", "ltrim", "rtrim"]);
                format!("{which}({a}, {b})")
            }
            6 => format!(
                "substring({a}, {count}, {})",
                pick(self.rng, &["2", "0", "s1"])
            ),
            7 => format!("{}({a}, {count})", pick(self.rng, &["left", "right"])),
            8 => format!("replace({a}, {b}, 'x')"),
            9 => format!(
                "split_part({a}, ',', {})",
                pick(self.rng, &["1", "2", "-1", "n1"])
            ),
            10 => format!("concat({a}, {b})"),
            _ => format!("trim({a})"),
        };
        self.call(text, ValueKind::Text)
    }

    fn numeric(&mut self, depth: u32) -> Sql {
        const OPERATORS: &[(&str, u8)] = &[
            ("+", binds::SUM),
            ("-", binds::SUM),
            ("*", binds::PRODUCT),
            ("/", binds::PRODUCT),
            ("%", binds::PRODUCT),
        ];
        let value = self.varying(Family::Numeric, depth);
        let text = match self.rng.below(10) {
            0..=4 => {
                let family = pick(
                    self.rng,
                    &[Family::Numeric, Family::Numeric, Family::Integer],
                );
                let other = self.expression(family, depth);
                let (left, right) = match self.rng.one_in(2) {
                    true => (value, other),
                    false => (other, value),
                };
                return self.operation(OPERATORS, &left, &right, ValueKind::Numeric);
            }
            5 => {
                let which = pick(
                    self.rng,
                    &["abs", "sign", "ceil", "floor", "round", "trunc"],
                );
                format!("{which}({})", value.text)
            }
            6 => {
                let which = pick(self.rng, &["round", "trunc"]);
                let digits = pick(self.rng, &["0", "1", "2", "-1", "-3", "25"]);
                format!("{which}({}, {digits})", value.text)
            }
            7 => {
                let from = pick(self.rng, &[Family::Integer, Family::Float]);
                let value = self.varying(from, depth);
                return self.cast(value, "numeric", ValueKind::Numeric);
            }
            8 => {
                let to = pick(self.rng, &["numeric(10,2)", "numeric(5)", "numeric(40,20)"]);
                return self.cast(value, to, ValueKind::Numeric);
            }
            _ => {
                let from = pick(self.rng, &[Family::Date, Family::Timestamp]);
                let value = self.varying(from, depth);
                let field = pick(
                    self.rng,
                    &["year", "month", "week", "epoch", "doy", "century"],
                );
                format!("extract({field} from {})", value.text)
            }
        };
        self.call(text, ValueKind::Numeric)
    }

    fn float(&mut self, depth: u32) -> Sql {
        const OPERATORS: &[(&str, u8)] = &[
            ("+", binds::SUM),
            ("-", binds::SUM),
            ("*", binds::PRODUCT),
            ("/", binds::PRODUCT),
        ];
        let value = self.varying(Family::Float, depth);
        match self.rng.below(8) {
            0..=3 => {
                let family = self.beside(Family::Float);
                let other = self.expression(family, depth);
                self.operation(OPERATORS, &value, &other, ValueKind::Float64)
            }
            4 => {
                let which = pick(
                    self.rng,
                    &["abs", "sign", "ceil", "floor", "round", "trunc"],
                );
                self.call(format!("{which}({})", value.text), ValueKind::Float64)
            }
            5 | 6 => {
                let from = pick(self.rng, &[Family::Integer, Family::Numeric, Family::Float]);
                let value = self.varying(from, depth);
                let (to, kind) = pick(
                    self.rng,
                    &[
                        ("real", ValueKind::Float32),
                        ("double precision", ValueKind::Float64),
                    ],
                );
                self.cast(value, to, kind)
            }
            _ => {
                let from = pick(self.rng, &[Family::Date, Family::Timestamp]);
                let value = self.varying(from, depth);
                let field = pick(self.rng, &["year", "second", "epoch", "milliseconds"]);
                self.call(
                    format!("date_part('{field}', {})", value.text),
                    ValueKind::Float64,
                )
            }
        }
    }

    fn date(&mut self, depth: u32) -> Sql {
        const OPERATORS: &[(&str, u8)] = &[("+", binds::SUM), ("-", binds::SUM)];
        if self.rng.one_in(2) {
            let value = self.varying(Family::Timestamp, depth);
            return self.cast(value, "date", ValueKind::Date);
        }
        let value = self.varying(Family::Date, depth);
        let days = pick(self.rng, &["1", "-40", "s1", "n1", "2147483647"]);
        let days = Sql {
            text: days.into(),
            binds: if days.starts_with('-') {
                binds::MINUS
            } else {
                binds::WHOLE
            },
            varies: false,
            ..value.clone()
        };
        self.operation(OPERATORS, &value, &days, ValueKind::Date)
    }

    fn timestamp(&mut self, depth: u32) -> Sql {
        const OPERATORS: &[(&str, u8)] = &[("+", binds::SUM), ("-", binds::SUM)];
        match self.rng.below(5) {
            0 => {
                let value = self.varying(Family::Date, depth);
                self.cast(value, "timestamp", ValueKind::Timestamp)
            }
            1 => {
                let value = self.varying(Family::Zoned, depth);
                self.at_utc(value, ValueKind::Timestamp)
            }
            2 => {
                let value = self.varying(Family::Timestamp, depth);
                let field = pick(
                    self.rng,
                    &[
                        "second",
                        "hour",
                        "day",
                        "week",
                        "month",
                        "quarter",
                        "year",
                        "decade",
                        "century",
                        "millennium",
                    ],
                );
                self.call(
                    format!("date_trunc('{field}', {})", value.text),
                    ValueKind::Timestamp,
                )
            }
            _ => {
                let family = pick(self.rng, &[Family::Date, Family::Timestamp]);
                let value = self.varying(family, depth);
                let interval = pick(
                    self.rng,
                    &[
                        "1 month",
                        "-13 months 1 day",
                        "2 weeks 01:02:03.5",
                        "1000 years",
                        "1 microsecond",
                    ],
                );
                let interval = Sql {
                    text: format!("interval '{interval}'"),
                    binds: binds::WHOLE,
                    varies: false,
                    ..value.clone()
                };
                self.operation(OPERATORS, &value, &interval, ValueKind::Timestamp)
            }
        }
    }

    fn integer(&mut self, depth: u32) -> Sql {
        match self.rng.below(14) {
            10 => {
                let value = self.varying(Family::Text, depth);
                self.call(format!("length({})", value.text), ValueKind::Int32)
            }
            11 => {
                let value = self.varying(Family::Text, depth);
                let part = self.expression(Family::Text, depth);
                self.call(
                    format!("strpos({}, {})", value.text, part.text),
                    ValueKind::Int32,
                )
            }
            12 => {
                let date = self.varying(Family::Date, depth);
                let other = self.expression(Family::Date, depth);
                self.operation(&[("-", binds::SUM)], &date, &other, ValueKind::Int32)
            }
            13 => {
                let from = pick(self.rng, &[Family::Numeric, Family::Float]);
                let value = self.varying(from, depth);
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
        let (text, binds) = match self.rng.below(13) {
            12 => {
                let value = self.expression(Family::Text, depth);
                let pattern = self.expression(Family::Text, depth);
                let operator = pick(self.rng, &["like", "not like", "ilike"]);
                let value = place(self, binds::SUM, &value);
                let pattern = place(self, binds::SUM, &pattern);
                (format!("{value} {operator} {pattern}"), binds::RANGE)
            }
            0..=2 => {
                let family = self.family();
                let beside = self.beside(family);
                let left = self.expression(family, depth);
                let right = self.expression(beside, depth);
                let operator = match family {
                    Family::Label => pick(self.rng, &["=", "<>"]),
                    _ => pick(self.rng, &["=", "<>", "<", "<=", ">", ">="]),
                };
                self.only_19_simplifies |= is_same_never_null(&left, &right);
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
                self.only_19_simplifies |= value.never_null && value.varies;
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
                self.only_19_simplifies |= value.never_null && value.varies;
                let value = place(self, binds::COMPARISON, &value);
                never_null.set(true);
                (format!("{value} {test}"), binds::IS)
            }
            9 => {
                let family = pick(
                    self.rng,
                    &[
                        Family::Integer,
                        Family::Boolean,
                        Family::Numeric,
                        Family::Float,
                        Family::Date,
                        Family::Text,
                    ],
                );
                let not = pick(self.rng, &["", "not "]);
                let [value, low, high] = std::array::from_fn(|_| {
                    let family = self.beside(family);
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
                        let family = self.beside(family);
                        let item = self.expression(family, depth);
                        // One item is a plain comparison.
                        if count == 1 {
                            self.only_19_simplifies |= is_same_never_null(&value, &item);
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
                    let beside = self.beside(family);
                    let left = self.expression(family, depth);
                    let right = self.expression(beside, depth);
                    let not = pick(self.rng, &["", "not "]);
                    self.only_19_simplifies |= is_same_never_null(&left, &right)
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
        let mut is_of_one = false;
        let mut result = |writer: &mut Self| {
            // A date where a timestamp is meant would make some functions refuse it.
            let family = match family {
                Family::Date | Family::Timestamp => family,
                _ => writer.beside(family),
            };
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
                // To Postgres 19 a `coalesce` of one thing is that thing, so it may
                // find it in a condition twice, and compute less.
                is_of_one = count == 1 || values.iter().any(|value| value.starts_with("nullif("));
                format!("coalesce({})", values.join(", "))
            }
            _ => {
                let value = result(self);
                // Its type is the first one's alone.
                let other = part(self, family);
                format!("nullif({value}, {})", other.text)
            }
        };
        self.only_19_simplifies |= is_of_one;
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
    let is_integer = |kind| Family::of(kind) == Family::Integer;
    match (a, b) {
        _ if !is_integer(a) => a,
        _ if !is_integer(b) => b,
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
    // Numbers of every kind, and what they give together.
    "d1 + d2",
    "d1 - d2",
    "d1 * d2",
    "d1 / d2",
    "d1 % d2",
    "p1 / d1",
    "d1 + n1",
    "b1 * d1",
    "n1 / d1",
    "d1 / 3",
    "10 / d1",
    "1 / p1",
    "n1 / 2.0",
    "s1 % 2.5",
    "- d1",
    "abs(d1)",
    "sign(d1)",
    "round(d1)",
    "round(d1, 2)",
    "round(d1, -2)",
    "round(n1, -1)",
    "round(d1, s1)",
    "trunc(d1)",
    "trunc(d1, 1)",
    "trunc(n1, -1)",
    "ceil(d1)",
    "ceiling(d1)",
    "floor(d1)",
    "round(n1)",
    "ceil(n1)",
    "floor(s1)",
    "trunc(b1)",
    "sign(n1)",
    "d1::integer",
    "d1::smallint",
    "d1::bigint",
    "d1::numeric(10,2)",
    "d1::numeric(5)",
    "d1::numeric(3,2)",
    "n1::numeric",
    "n1::numeric(12,2)",
    "g1::numeric",
    "r1::numeric",
    "g1::numeric(20,3)",
    "d1::real",
    "d1::double precision",
    "d1::text",
    "p1::text",
    "1.50",
    "-1.50",
    "1e3",
    "1.5e-3",
    "9223372036854775808",
    "-9223372036854775809",
    "1.10::text",
    "r1 + r2",
    "r1 - r2",
    "r1 * r2",
    "r1 / r2",
    "g1 + g2",
    "g1 - g2",
    "g1 * g2",
    "g1 / g2",
    "r1 + g1",
    "r1 + n1",
    "n1 * r1",
    "r1 * d1",
    "g1 / d1",
    "g1 + 1",
    "r1 * 1.5",
    "- r1",
    "- g1",
    "abs(r1)",
    "abs(g1)",
    "sign(g1)",
    "sign(r1)",
    "round(g1)",
    "round(r1)",
    "trunc(g1)",
    "ceil(g1)",
    "floor(g1)",
    "g1::real",
    "r1::double precision",
    "g1::integer",
    "g1::smallint",
    "r1::bigint",
    "g1::bigint",
    "n1::real",
    "b1::real",
    "b1::double precision",
    "r1::text",
    "g1::text",
    "cast(n1 as float8)",
    "cast(n1 as float)",
    "d1 = d2",
    "d1 <> p1",
    "d1 < d2",
    "d1 <= n1",
    "n1 > d1",
    "d1 >= 1.5",
    "r1 = r2",
    "r1 < g1",
    "r1 = 0.1",
    "g1 = 0.1",
    "g1 > d1",
    "g1 >= n1",
    "r1 <= 5",
    "g1 is distinct from g2",
    "d1 is not distinct from d2",
    "d1 between p1 and 2.5",
    "d1 in (1, 1.5, n1)",
    "n1 in (1.5, 5)",
    "r1 in (0.1)",
    "r1 in (0.1, 1.5)",
    "r1 not in (0.1, 5, 1.5)",
    "g1 in (0.1, 5)",
    "r1 in (5, 1)",
    "case when f1 then n1 else d1 end",
    "case when f1 then n1 else r1 end",
    "case when f1 then r1 else g1 end",
    "case when f1 then d1 else r1 end",
    "case when f1 then s1 else 1.5 end",
    "coalesce(d1, 0)",
    "coalesce(n1, 1.5)",
    "coalesce(r1, d1)",
    "nullif(n1, 1.5)",
    "nullif(d1, 0)",
    "nullif(r1, g1)",
    "nullif(r1, n1)",
    "nullif(s1, r1)",
    "case d1 when 1 then 'one' when 0 then 'none' end",
    // A text literal takes the kind of what it meets.
    "n1 = '5'",
    "d1 = '1.10'",
    "g1 = '1.5'",
    "f1 = 'true'",
    "y1 >= '2026-12-28'",
    "w1 < '2000-01-01 00:00:00'",
    "w1 < '2000-01-01'",
    "z1 = '2000-01-01 01:00:00+01'",
    "u1 = 'A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11'",
    "e1 = 'paid'",
    "e1 in ('new', 'late')",
    "c1 = 'ab'",
    "coalesce(n1, '5')",
    "coalesce(y1, '2000-01-01')",
    "nullif(d1, '1')",
    "case when f1 then '1' else n1 end",
    "'5' = n1",
    "'a' = 'a'",
    "n1 + '5'",
    "y1 - '2000-01-01'",
    "nullif('a', t1)",
    "'5'::integer",
    "'1.50'::numeric",
    "'1e400'::numeric",
    // Dates and times.
    "y1 + 1",
    "1 + y1",
    "y1 - 1",
    "y1 + s1",
    "y1 - n1",
    "y1 - y2",
    "y1 + interval '1 month'",
    "interval '1 day' + y1",
    "y1 - interval '1 year'",
    "w1 + interval '1 month -1 day'",
    "w1 - interval '1 year 01:02:03.000004'",
    "w1 + '36 hours'::interval",
    "y1::timestamp",
    "w1::date",
    "y1::text",
    "w1::text",
    "date '2026-01-31'",
    "timestamp '2026-01-31 12:30:00'",
    "timestamptz '2026-01-31 12:30:00+02'",
    "timestamp with time zone '2026-01-31 12:30:00+02'",
    "'2026-01-31'::date",
    "'0044-03-15 BC'::date",
    "'infinity'::timestamp",
    "z1 at time zone 'UTC'",
    "w1 at time zone 'utc'",
    "(z1 at time zone 'UTC')::date",
    "date_trunc('month', z1 at time zone 'UTC')",
    "extract(epoch from z1)",
    "date_part('epoch', z1)",
    "y1 = y2",
    "y1 < w1",
    "w1 >= y1",
    "w1 = w2",
    "z1 < z2",
    "z1 = z2",
    "y1 <> y2",
    "w1 between '5874897-12-31'::date and w1",
    "w1 < '5874897-12-31'::date",
    "y1 between '2000-01-01' and '2026-12-31'",
    "y1 in ('2000-01-01', '2024-02-29')",
    "y1 in (w1, w2)",
    "w1 in ('2000-01-01', '2000-01-02')",
    "y1 is distinct from w1",
    "case when f1 then y1 else w1 end",
    "coalesce(y1, w1)",
    "nullif(y1, w1)",
    "coalesce(z1, z2)",
    "date_trunc('microseconds', w1)",
    "date_trunc('milliseconds', w1)",
    "date_trunc('second', w1)",
    "date_trunc('minute', w1)",
    "date_trunc('hour', w1)",
    "date_trunc('day', w1)",
    "date_trunc('week', w1)",
    "date_trunc('month', w1)",
    "date_trunc('quarter', w1)",
    "date_trunc('year', w1)",
    "date_trunc('decade', w1)",
    "date_trunc('century', w1)",
    "date_trunc('MILLENNIUM', w1)",
    "extract(microseconds from w1)",
    "extract(milliseconds from w1)",
    "extract(second from w1)",
    "extract(minute from w1)",
    "extract(hour from w1)",
    "extract(day from w1)",
    "extract(week from w1)",
    "extract(month from w1)",
    "extract(quarter from w1)",
    "extract(year from w1)",
    "extract(decade from w1)",
    "extract(century from w1)",
    "extract(millennium from w1)",
    "extract(isoyear from w1)",
    "extract(dow from w1)",
    "extract(isodow from w1)",
    "extract(doy from w1)",
    "extract(epoch from w1)",
    "extract(day from y1)",
    "extract(week from y1)",
    "extract(month from y1)",
    "extract(quarter from y1)",
    "extract(year from y1)",
    "extract(decade from y1)",
    "extract(century from y1)",
    "extract(millennium from y1)",
    "extract(isoyear from y1)",
    "extract(dow from y1)",
    "extract(isodow from y1)",
    "extract(doy from y1)",
    "extract(epoch from y1)",
    "date_part('second', w1)",
    "date_part('milliseconds', w1)",
    "date_part('microseconds', w1)",
    "date_part('epoch', w1)",
    "date_part('year', w1)",
    "date_part('century', w1)",
    "date_part('hour', y1)",
    "date_part('epoch', y1)",
    "date_part('dow', y1)",
    // Texts.
    "t1 || t2",
    "t1 || n1",
    "n1 || t1",
    "t1 || d1",
    "t1 || f1",
    "t1 || y1",
    "t1 || g1",
    "t1 || e1",
    "t1 || u1",
    "t1 || 'x'",
    "'x' || t1",
    "'x' || 'y'",
    "v1 || v2",
    "t1 || c1",
    "c1 || t1",
    "c1 || c2",
    "c1 || 'x'",
    "t1 || n1 + 1",
    "length(t1)",
    "char_length(v1)",
    "character_length(t1)",
    "length(c1)",
    "lower(t1)",
    "upper(t1)",
    "lower(v1)",
    "upper(c1)",
    "trim(t1)",
    "trim(leading ' ' from t1)",
    "trim(trailing 'b ' from t1)",
    "trim(both 'ab' from t1)",
    "btrim(t1)",
    "btrim(t1, 'a ')",
    "ltrim(t1)",
    "ltrim(t1, 'ab')",
    "rtrim(t1)",
    "rtrim(t1, t2)",
    "rtrim(c1)",
    "substring(t1 from 2)",
    "substring(t1 from 2 for 3)",
    "substring(t1, 2)",
    "substring(t1, -1, 4)",
    "substring(t1 for 2)",
    "substr(t1, 2)",
    "substr(t1, 2, 2)",
    "substring(t1, n1, 2)",
    "substring(t1, 1, s1)",
    "substring(c1, 1, 3)",
    "left(t1, 2)",
    "left(t1, -2)",
    "left(t1, n1)",
    "right(t1, 2)",
    "right(t1, -2)",
    "right(c1, 2)",
    "replace(t1, 'a', 'bb')",
    "replace(t1, t2, '')",
    "strpos(t1, 'b')",
    "strpos(t1, t2)",
    "position('b' in t1)",
    "position(t2 in t1)",
    "split_part(t1, ',', 1)",
    "split_part(t1, ',', -1)",
    "split_part(t1, ',', n1)",
    "split_part(t1, '', 1)",
    "starts_with(t1, 'a')",
    "starts_with(t1, t2)",
    "concat(t1)",
    "concat(t1, t2, 'x')",
    "concat(t1, v1)",
    "t1 like 'a%'",
    "t1 not like 'a%'",
    "t1 like '%b%'",
    "t1 like t2",
    "t1 like 'a_'",
    "t1 ilike 'A%'",
    "t1 not ilike 'A%'",
    "t1 like '%\\%%'",
    "t1 like 'a\\'",
    "t1 like 'a!%b!_' escape '!'",
    "t1 like 'a%%' escape '%'",
    "t1 like '%__' escape '_'",
    "t1 like 'aa%' escape 'a'",
    "t1 ilike 'XA%' escape 'X'",
    "t1 ilike 'aXbA' escape 'a'",
    "t1 like t2 escape 'a'",
    "n1 || 'x'",
    "r1 in ('0.1', '1.5')",
    "substr(t1, '2')",
    "left(t1, '2')",
    "t1 like 'a\\' escape ''",
    "v1 like v2",
    "t1 like 'a' || '%'",
    "t1 < t2",
    "t1 <= v1",
    "t1 > 'a'",
    "t1 >= 'A'",
    "t1 between 'A' and 'b'",
    "t1 collate \"C\" < t2",
    "t1 collate \"C\" = t2",
    "lower(t1 collate \"C\")",
    "v1 collate \"C\"",
    // Ids, labels, and texts of a fixed length.
    "u1 = u2",
    "u1 < u2",
    "u1 >= u2",
    "u1::text",
    "coalesce(u1, u2)",
    "nullif(u1, u2)",
    "e1 = e2",
    "e1 <> e2",
    "e1 is distinct from 'new'",
    "e1::text",
    "coalesce(e1, 'new')",
    "case when f1 then e1 end",
    "case e1 when 'new' then 1 when 'paid' then 2 end",
    "nullif(e1, 'new')",
    "nullif(e1, e2)",
    "c1 = c2",
    "c1 < c2",
    "c1 <> 'ab'",
    "c1 in ('a', 'ab')",
    "c1::text",
    "coalesce(c1, 'x')",
    "case when f1 then c1 else c2 end",
    "nullif(c1, 'ab')",
    // Only the column is left of these, or a constant.
    "coalesce(p1)",
    "coalesce(p1, nullif(1, 1))",
    "case when true then p1 else 0 end",
    "1.5::numeric(10,2)",
    "p1::numeric(5,1)",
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
    let written = |only_19_simplifies: bool| {
        move |text: &&str| Written {
            text: text.to_string(),
            only_19_simplifies,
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
            only_19_simplifies: false,
        };
        let family = family.unwrap_or_else(|| writer.family());
        let depth = 1 + writer.rng.below(4) as u32;
        Written {
            text: writer.varying(family, depth).text,
            only_19_simplifies: writer.only_19_simplifies,
        }
    };
    let mut skipped = 0;
    let mut differences = Vec::new();
    for index in 0..EXPRESSIONS {
        let expression = write(index, None);
        match edge.compare_expression(&expression) {
            Ok(compared) => skipped += usize::from(!compared),
            Err(difference) => differences.push(format!("{difference}\n  {}", expression.text)),
        }
    }
    for index in 0..FILTERS {
        let filter = write(index, Some(Family::Boolean));
        match edge.compare_filter(&filter) {
            Ok(compared) => skipped += usize::from(!compared),
            Err(difference) => differences.push(format!("{difference}\n  where {}", filter.text)),
        }
    }
    let shown: Vec<&str> = differences.iter().take(10).map(String::as_str).collect();
    assert!(
        differences.is_empty(),
        "seed {seed}: {} differ, such as\n{}",
        differences.len(),
        shown.join("\n")
    );
    assert!(
        skipped <= (EXPRESSIONS + FILTERS) / 3,
        "seed {seed}: {skipped} were skipped"
    );
}
