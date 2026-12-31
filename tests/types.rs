//! Every type arrives as it is: runs of the real binary over a table with a column
//! of each type, and what happens when a type of the source's own changes.
//! Prints its seeds; `SLIP_STREAM_TEST_SEED` repeats a run.

mod support;

use std::sync::OnceLock;
use std::time::Duration;

use serde_json::Value;
use support::compare::{Table, compare, read};
use support::harness::{
    Harness, Side, Sides, TIMEOUT, compare_mirrors, mirrored_tables, model_files,
};
use support::pg::PgServer;
use support::stream::{
    Rng, Slot, StreamFixture, replay, run_sql, wait_for, wait_schema_unlocked, wait_slot_inactive,
};
use support::workload::Marker;
use support::{assert_no_secrets, clean_exit};

/// The types with literals of their values, of which the first are the extreme ones.
const TYPES: &[(&str, &[&str])] = &[
    ("smallint", &["-32768", "32767", "0"]),
    ("integer", &["-2147483648", "2147483647"]),
    ("bigint", &["-9223372036854775808", "9223372036854775807"]),
    ("boolean", &["true", "false"]),
    ("text", &["", "it's \\ \"é\"\n\t€", "NULL", "{}"]),
    ("character varying(5)", &["", "abcde", "é  "]),
    ("character(5)", &["", "abcde", "é"]),
    ("name", &["orders"]),
    (
        "numeric",
        &[
            "NaN",
            "Infinity",
            "-Infinity",
            "0.000",
            "-1e130000",
            "1e-16383",
            "1.10",
        ],
    ),
    ("numeric(10,2)", &["-99999999.99", "0"]),
    (
        "real",
        &["NaN", "-Infinity", "3.4028235e38", "1e-45", "-0", "0.1"],
    ),
    (
        "double precision",
        &[
            "NaN",
            "Infinity",
            "1.7976931348623157e308",
            "5e-324",
            "-0",
            "0.1",
        ],
    ),
    ("money", &["-92233720368547758.08", "12.34"]),
    (
        "date",
        &[
            "4714-11-24 BC",
            "5874897-12-31",
            "infinity",
            "-infinity",
            "2024-02-29",
        ],
    ),
    (
        "time without time zone",
        &["00:00:00", "24:00:00", "23:59:59.999999"],
    ),
    ("time with time zone", &["00:00:00+1559", "24:00:00-1559"]),
    (
        "timestamp without time zone",
        &[
            "4714-11-24 00:00:00 BC",
            "294247-01-10 04:00:54.775805",
            "infinity",
            "-infinity",
        ],
    ),
    (
        "timestamp(3) without time zone",
        &["2026-12-28 13:14:15.678"],
    ),
    (
        "timestamp with time zone",
        &[
            "4714-11-24 00:00:00+00 BC",
            "294247-01-10 04:00:54.775805+00",
            "infinity",
        ],
    ),
    (
        "interval",
        &["-178000000 years", "1 mon -1 day 00:00:00.000001", "0"],
    ),
    (
        "uuid",
        &[
            "00000000-0000-0000-0000-000000000000",
            "ffffffff-ffff-ffff-ffff-ffffffffffff",
        ],
    ),
    ("bytea", &["", "\\x00ff5c27"]),
    (
        "json",
        &["{\"b\": 1,  \"a\": [null, \"\\u00e9\"], \"b\": 2}", "null"],
    ),
    (
        "jsonb",
        &["{\"b\": 1, \"a\": [null, 1.10]}", "null", "\"x\""],
    ),
    ("jsonpath", &["$.a[*] ? (@ > 1)"]),
    (
        "xml",
        &["<?xml version=\"1.0\" standalone=\"yes\"?><a b=\"c\">d</a>"],
    ),
    ("inet", &["10.0.0.1/8", "::1"]),
    ("cidr", &["10.0.0.0/8"]),
    ("macaddr", &["08:00:2b:01:02:03"]),
    ("macaddr8", &["08:00:2b:01:02:03:04:05"]),
    ("bit(3)", &["101"]),
    ("bit varying", &["", "1010101"]),
    ("point", &["(1.5,-0.1)"]),
    ("box", &["(1,1),(0,0)"]),
    ("path", &["[(0,0),(1,1)]"]),
    ("polygon", &["((0,0),(1,1),(1,0))"]),
    ("circle", &["<(0,0),1>"]),
    ("tsvector", &["'a':1A 'b c':2"]),
    ("tsquery", &["'a' & !'b'"]),
    ("pg_lsn", &["16/B374D848"]),
    ("int4range", &["empty", "[1,5)", "(,)"]),
    ("tstzrange", &["[2026-01-01 00:00:00+00,infinity)"]),
    ("int4multirange", &["{}", "{[1,3),[5,7)}"]),
    (
        "integer[]",
        &["{}", "{1,NULL,3}", "{{1,2},{3,4}}", "[5:6]={1,2}"],
    ),
    ("text[]", &["{\"\",NULL,\"NULL\",\"a,b\",\"\\\"\\\\\"}"]),
    ("numeric(5,1)[]", &["{1.0,NaN}"]),
    ("typ.phase", &["new", "it's paid", "late"]),
    ("typ.phase[]", &["{}", "{new,NULL,\"it's paid\"}"]),
    ("typ.code", &["abc", ""]),
    ("typ.positive", &["1", "2147483647"]),
    ("typ.deep", &["late"]),
    (
        "typ.\"Pair\"",
        &[
            "(,)",
            "(\"it's paid\",\"(1.10,\"\"a,\\\\\"\"b\"\")\")",
            "(new,)",
        ],
    ),
    ("typ.\"Pair\"[]", &["{\"(new,)\",NULL}"]),
    ("ext.citext", &["Abc", ""]),
    ("ext.hstore", &["\"a\"=>\"1\", \"b\"=>NULL"]),
    ("typ.email", &["Me@Example.com"]),
    // Past 38 digits, and past the 76 of any Arrow decimal.
    (
        "numeric(60,20)",
        &[
            "-9999999999999999999999999999999999999999.99999999999999999999",
            "0",
        ],
    ),
    ("numeric(80,2)", &["NaN", "-1.50"]),
    ("typ.price", &["-0.05", "99999999.99"]),
];

/// Runs `sql` on the source, and then makes a slot named `slot`.
fn set_up(sql: &str, slot: &str) -> Slot {
    let server = server();
    run_sql(&mut server.admin(), sql).unwrap();
    Slot::logical(server, slot)
}

/// The types of the source's own, in the shared server's source database, and the
/// extensions on both sides, in schemas that no `search_path` has.
fn server() -> &'static PgServer {
    static READY: OnceLock<()> = OnceLock::new();
    let server = PgServer::shared();
    READY.get_or_init(|| {
        for (database, schema) in [("slip", "ext"), ("slip_dest", "other ext")] {
            let mut client = server.admin_db(database);
            for extension in ["citext", "hstore", "ltree"] {
                if database == "slip_dest" && extension == "ltree" {
                    continue;
                }
                client
                    .batch_execute(&format!(
                        "create schema if not exists \"{schema}\";
                         create extension {extension} schema \"{schema}\""
                    ))
                    .unwrap();
            }
        }
        server
            .admin()
            .batch_execute(
                "create schema typ;
                 create type typ.phase as enum ('new', 'it''s paid', 'late');
                 create domain typ.code as varchar(3) not null check (value <> 'bad');
                 create domain typ.positive as int check (value > 0);
                 create domain typ.deep as typ.phase;
                 create domain typ.price as numeric(10,2);
                 create type typ.inner as (n numeric(5,2), s text);
                 create type typ.\"Pair\" as (phase typ.phase, \"In\" typ.inner);
                 create domain typ.email as ext.citext;",
            )
            .unwrap();
    });
    server
}

fn quoted(text: &str) -> String {
    match text.contains('\\') {
        true => format!("E'{}'", text.replace('\\', "\\\\").replace('\'', "''")),
        false => format!("'{}'", text.replace('\'', "''")),
    }
}

/// A row's values as SQL: of each type the value `which` gives, or NULL.
fn values(which: impl Fn(usize) -> Option<usize>) -> Vec<String> {
    TYPES
        .iter()
        .enumerate()
        .map(|(column, (declared, values))| match which(column) {
            // Its domain has no NULL.
            None if *declared == "typ.code" => "'x'".to_string(),
            None => "null".to_string(),
            Some(value) => format!("{}::{declared}", quoted(values[value % values.len()])),
        })
        .collect()
}

fn marker(table: &str) -> Marker {
    Marker {
        ensure: format!(
            "insert into {table} (id, c48) values (-1, 'x') on conflict (id) do nothing"
        ),
        touch: format!("update {table} set id = id where id = -1"),
    }
}

/// `c0`, `c1`, and so on, one for each of `TYPES`.
fn create_sql(table: &str) -> String {
    let columns: Vec<String> = TYPES
        .iter()
        .enumerate()
        .map(|(column, (declared, _))| format!("c{column} {declared}"))
        .collect();
    format!(
        "create table {table} (id int primary key, {});
         create publication {table} for table {table};",
        columns.join(", ")
    )
}

fn side(model: &str, sql: String) -> Side {
    Side {
        model: model.to_string(),
        sql,
        key: vec!["id".to_string()],
    }
}

/// The columns of `schema.table`, each with its type.
fn columns(database: &str, table: &str) -> Vec<(String, String)> {
    let mut client = server().admin_db(database);
    client
        .batch_execute("set search_path = pg_catalog")
        .unwrap();
    client
        .query(
            "select a.attname::text, format_type(a.atttypid, a.atttypmod) from pg_attribute a
             where a.attrelid = $1::text::regclass and a.attnum > 0 order by a.attnum",
            &[&table],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}

#[test]
fn the_marker_fills_the_one_column_that_has_no_null() {
    let code = TYPES
        .iter()
        .position(|(declared, _)| *declared == "typ.code");
    assert_eq!(code, Some(48));
}

#[test]
fn every_type_arrives_with_its_values() {
    let server = server();
    let t = "typ_all";
    let mut source = server.admin();
    run_sql(&mut source, &create_sql(t)).unwrap();
    let most = TYPES.iter().map(|(_, values)| values.len()).max().unwrap();
    let insert = |id: usize, values: Vec<String>| {
        format!("insert into {t} values ({id}, {})", values.join(", "))
    };
    // Rows that are copied, and the same ones again as changes.
    for row in 0..most {
        source
            .batch_execute(&insert(row, values(|_| Some(row))))
            .unwrap();
    }
    source.batch_execute(&insert(50, values(|_| None))).unwrap();
    let _slot = Slot::logical(server, t);
    let mut fixture = StreamFixture::postgres(server, t, t, t, t);
    let models = || {
        vec![
            side("all_of_it", format!("select * from {t}")),
            // A computed enum has its type too, and `::text` the text of any type.
            side(
                "computed",
                format!(
                    "select id, coalesce(c46, 'late') as phase, coalesce(c50, 'new') as deep,
                       case when id > 2 then c3 end as flag, c23::text as doc, c54::text as tags,
                       c47::text as phases, c8 * 2 as twice, c49 + 0 as positive,
                       coalesce(c6, 'x') as pad, c10 / 3 as third
                     from {t} where c8 is null or c8 < 1e100"
                ),
            ),
        ]
    };
    fixture.with_models(&model_files(&models()));
    let sides = Sides::new(server, t, models());
    let mut harness = Harness::new(fixture, sides, marker(t), (server, t), 0, 2);
    harness
        .checkpoint(&[])
        .unwrap_or_else(|why| panic!("{why}"));

    let mut changes: Vec<String> = (0..most)
        .map(|row| insert(100 + row, values(|column| Some(row + column))))
        .collect();
    for row in 0..most {
        let set: Vec<String> = values(|_| Some(row + 1))
            .iter()
            .enumerate()
            .map(|(column, value)| format!("c{column} = {value}"))
            .collect();
        changes.push(format!(
            "update {t} set {} where id = {row}",
            set.join(", ")
        ));
    }
    changes.push(insert(150, values(|_| None)));
    changes.push(format!("delete from {t} where id = 1"));
    harness
        .checkpoint(&changes)
        .unwrap_or_else(|why| panic!("{why}"));
    harness.stop();

    // The types are the source's, by the names they have in the copies' schema.
    let expected: Vec<(String, String)> = columns("slip", &format!("public.{t}"))
        .into_iter()
        .map(|(name, declared)| {
            let declared = declared
                .replace("typ.", &format!("{t}."))
                .replace("ext.", "\"other ext\".");
            (name, declared)
        })
        .collect();
    assert_eq!(columns("slip_dest", &format!("{t}.all_of_it")), expected);
    let computed = columns("slip_dest", &format!("{t}.computed"));
    let declared: Vec<&str> = computed
        .iter()
        .map(|(_, declared)| declared.as_str())
        .collect();
    let phase = format!("{t}.phase");
    assert_eq!(
        declared,
        [
            "integer",
            &phase,
            &phase,
            "boolean",
            "text",
            "text",
            "text",
            "numeric",
            "integer",
            "bpchar",
            "double precision"
        ]
    );
}

/// The harness over such a table: filters and expressions of every kind, while rows
/// come, change, and go.
#[test]
fn random_changes_of_every_type_stay_in_step() {
    let server = server();
    let (mut rng, seed) = Rng::from_env();
    let t = "typ_random";
    let _slot = set_up(&create_sql(t), t);
    let mut fixture = StreamFixture::postgres(server, t, t, t, t);
    let models = || {
        vec![
            side("whole", format!("select * from {t}")),
            side(
                "sums",
                format!(
                    "select id, c8 + c9 as total, round(c9 / 3, 2) as third, c10 * 0.5 as half,
                       c0 / nullif(c11, 0) as ratio, c46::text || ':' || c4 as label,
                       upper(left(c4, 3)) as start
                     from {t}
                     where (c8 between -1000 and 1000 or c8 is null) and c10 > -1
                       and c10 < 1e30 and (c11 is null or abs(c11) between 1e-3 and 1e6)"
                ),
            ),
            side(
                "days",
                format!(
                    "select id, case when c16 > '1000-01-01' then date_trunc('month', c16) end as month, extract(year from c13) as year,
                       case when c13 > '1000-01-01' then c13 - 1 end as before, (c18 at time zone 'UTC')::date as day, c46 as phase
                     from {t}
                     where c46 in ('new', 'late') or c13 > '2000-01-01' and c13 < '3000-01-01'"
                ),
            ),
            side(
                "texts",
                format!(
                    "select id, c4, c6, c20 from {t}
                     where c4 like '%a%' or c4 > 'M' or c6 = 'é' or c20 < '1000abcd-0000-0000-0000-000000000000'"
                ),
            ),
        ]
    };
    fixture.with_models(&model_files(&models()));
    let sides = Sides::new(server, t, models());
    const CHECKPOINTS: usize = 6;
    let mut harness = Harness::new(fixture, sides, marker(t), (server, t), seed, CHECKPOINTS);
    for _ in 0..CHECKPOINTS {
        let mut batch = Vec::new();
        for _ in 0..60 {
            let id = rng.below(120);
            let picks: Vec<Option<usize>> = TYPES
                .iter()
                .map(|(_, values)| {
                    let which = rng.below(values.len() as u64) as usize;
                    (!rng.one_in(5)).then_some(which)
                })
                .collect();
            let row = values(|column| picks[column]);
            batch.push(match rng.below(4) {
                0 => format!("delete from {t} where id = {id}"),
                _ => format!(
                    "insert into {t} values ({id}, {row}) on conflict (id) do update set ({cs}) = ({row})",
                    row = row.join(", "),
                    cs = (0..TYPES.len()).map(|c| format!("c{c}")).collect::<Vec<_>>().join(", "),
                ),
            });
        }
        harness
            .checkpoint(&batch)
            .unwrap_or_else(|why| panic!("{why}"));
    }
    harness.stop();
}

/// Postgres leaves a value that is stored apart out of an update that does not set it. Rows
/// with one of each type that can be stored so are changed in another column, and then get a
/// new key.
#[test]
fn a_large_value_of_every_type_stays_when_it_is_left_out() {
    const ROWS: usize = 20;
    let server = server();
    let t = "typ_large";
    // Each with a value for the row `g`, as SQL.
    let columns = [
        ("text", r#"rpad('t' || g, 3000, 'é"\')"#),
        (
            "bytea",
            "decode(repeat(lpad(to_hex(g), 2, '0'), 3000), 'hex')",
        ),
        (
            "jsonb",
            "jsonb_build_object('k', rpad('j' || g, 3000, 'x'), 'n', 1.50)",
        ),
        (
            "json",
            r#"('{"k":  "' || rpad('j' || g, 3000, 'x') || '"}')::json"#,
        ),
        ("text[]", "array_fill('a' || g, array[400])"),
        ("int[]", "array_fill(g, array[1000])"),
        (
            "numeric",
            "(repeat('123456789', 700) || g || '.500')::numeric",
        ),
        ("varchar(5000)", "rpad('v' || g, 3000, 'x')"),
        ("char(3000)", "'c' || g"),
        ("typ.note", "rpad('d' || g, 3000, 'x')"),
        (
            "typ.\"Noted\"",
            "row(rpad('p' || g, 3000, 'x'), null)::typ.\"Noted\"",
        ),
    ];
    let names: Vec<String> = (0..columns.len()).map(|c| format!("c{c}")).collect();
    let each = |of: &dyn Fn(usize) -> String| {
        let columns: Vec<String> = (0..columns.len()).map(of).collect();
        columns.join(", ")
    };
    let _slot = set_up(
        &format!(
            "create domain typ.note as text;
             create type typ.\"Noted\" as (note text, n int);
             create table {t} (id int primary key, n int, {});
             alter table {t} {};
             insert into {t} select g, 0, {} from generate_series(1, {ROWS}) g;
             create publication {t} for table {t};",
            each(&|c| format!("{} {}", names[c], columns[c].0)),
            each(&|c| format!("alter {} set storage external", names[c])),
            each(&|c| columns[c].1.to_string()),
        ),
        t,
    );
    let mut source = server.pinned("slip");
    let toast = "select reltoastrelid::regclass::text from pg_class where oid = $1::text::regclass";
    let toast: String = source.query_one(toast, &[&t]).unwrap().get(0);
    let apart = format!("select count(distinct chunk_id) from {toast}");
    let apart: i64 = source.query_one(&apart, &[]).unwrap().get(0);
    assert_eq!(
        apart,
        (ROWS * columns.len()) as i64,
        "not every value is stored apart"
    );

    let to_file = format!("{t}_file");
    let _slot_of_file = Slot::logical(server, &to_file);
    let file = StreamFixture::new(server, t, t, &to_file);
    let running = file.spawn();
    let mut fixture = StreamFixture::postgres(server, t, t, t, t);
    let models = || vec![side("whole", format!("select * from {t}"))];
    fixture.with_models(&model_files(&models()));
    let marker = Marker {
        ensure: format!("insert into {t} (id, n) values (-1, 0) on conflict (id) do nothing"),
        touch: format!("update {t} set n = n where id = -1"),
    };
    let sides = Sides::new(server, t, models());
    let mut harness = Harness::new(fixture, sides, marker, (server, t), 0, 2);
    let mut checkpoint = |sql: &[String]| {
        let compared = harness.checkpoint(sql);
        compared.unwrap_or_else(|why| panic!("{why}"));
    };
    checkpoint(&[]);
    running.wait_stderr(|text| text.contains("info: wrote "), TIMEOUT);
    checkpoint(&[
        format!("update {t} set n = n + 1"),
        format!("update {t} set id = id + 100 where id > 0"),
        format!("update {t} set n = n + 1"),
    ]);
    harness.stop();

    run_sql(
        &mut source,
        &format!("insert into {t} (id, n) values (0, 0)"),
    )
    .unwrap();
    let is_last = |line: &Value| line["key"]["id"] == 0;
    wait_for(&file, |lines| lines.iter().any(is_last), TIMEOUT);
    clean_exit(&running.stop());
    wait_slot_inactive(server, &to_file);
    let (rows, _) = replay(&file.changes_path(), t);
    // As the source sends them: `::text` cuts the spaces that end a `char(3000)`.
    let sent = |c: usize| {
        let name = &names[c];
        format!("case when {name} is distinct from null then format('%s', {name}) end as {name}")
    };
    let table = read(
        &mut source,
        &format!("select id, n, {} from {t}", each(&sent)),
    );
    let found = Table {
        columns: table.columns.clone(),
        rows: rows.into_values().collect(),
    };
    let differences = compare(&found, &table, &["id"]);
    assert!(differences.is_empty(), "the change file: {differences}");
    assert_eq!(table.rows.len(), ROWS + 2);
    compare_mirrors(&file, &mirrored_tables(&file), &mut source, 0)
        .unwrap_or_else(|failure| panic!("{failure}"));
}

/// The kinds that are decoded reach a change file as the text that Postgres writes for
/// them: many random values of each, of every size.
#[test]
fn random_values_are_written_as_postgres_writes_them() {
    const ROWS: usize = 20_000;
    let server = server();
    let t = "typ_text";
    let _slot = set_up(
        &format!(
            "create table {t} (id int primary key, r real, g double precision,
               n numeric(38,10), m numeric(70,30), p typ.price, d date, h time, w timestamp,
               z timestamptz, u uuid, b bytea);
             insert into {t}
             select i, ((random() - 0.5) * 10::float8 ^ (random() * 74 - 37))::real,
               (random() - 0.5) * 10::float8 ^ (random() * 600 - 300),
               round((random() - 0.5)::numeric * 10::numeric ^ (random() * 27)::int, 10),
               round((random() - 0.5)::numeric * random()::numeric * 10::numeric ^ (random() * 39)::int, 30),
               round((random() - 0.5)::numeric * 1e8, 2),
               date '2000-01-01' + (random() * 7e6 - 2.4e6)::int,
               time '00:00' + random() * interval '23:59:59.999999',
               timestamp '2000-01-01' + (random() - 0.02) * interval '290000 years',
               timestamptz '1970-01-01 00:00:00+00' + (random() - 0.5) * interval '100 years',
               md5(random()::text)::uuid, decode(left(md5(random()::text), 2 * (random() * 16)::int), 'hex')
             from generate_series(1, {ROWS}) i;
             create publication {t} for table {t};"
        ),
        t,
    );
    let fixture = StreamFixture::new(server, t, t, t);
    let running = fixture.spawn();
    running.wait_stderr(|text| text.contains("info: wrote "), TIMEOUT);
    running.stop();
    let (rows, _) = replay(&fixture.changes_path(), t);
    assert_eq!(rows.len(), ROWS);
    let mut source = server.admin();
    source.batch_execute("set timezone = 'UTC'").unwrap();
    let columns = "id r g n m p d h w z u b".split(' ');
    let texts: Vec<String> = columns.map(|column| format!("{column}::text")).collect();
    let sql = format!("select {} from {t}", texts.join(", "));
    for row in source.query(&sql, &[]).unwrap() {
        let theirs: Vec<Option<String>> = (0..row.len()).map(|column| row.get(column)).collect();
        let id = theirs[0].clone().unwrap();
        assert_eq!(rows.get(&id), Some(&theirs), "row {id}");
    }
}

/// Values that Postgres has and Arrow's types do not stop slip-stream, in the first copy
/// and in the stream, and a model that does not read their column goes on.
#[test]
fn a_value_that_arrow_cannot_hold_is_refused() {
    let server = server();
    for (t, declared, value, what) in [
        (
            "typ_nan",
            "numeric(10,2)",
            "NaN",
            "NaN in a numeric with a size",
        ),
        (
            "typ_late",
            "timestamptz",
            "294276-12-31 00:00:00+00",
            "a timestamp past 294247-01-10 04:00:54",
        ),
    ] {
        let _slot = set_up(
            &format!(
                "create table {t} (id int primary key, secret {declared}, n int);
                 insert into {t} values (1, '{value}', 1);
                 create publication {t} for table {t};"
            ),
            t,
        );
        let message = |place: &str| {
            format!(
                "public.{t}: column secret of a row holds {what}, {place}, and slip-stream cannot carry that. A restart meets the same row again."
            )
        };
        let mut fixture = StreamFixture::new(server, t, t, t);
        let out = fixture.run_binary(TIMEOUT);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success(), "{stderr}");
        assert!(
            stderr.contains(&message("while the table was being copied")),
            "{stderr}"
        );

        std::fs::remove_file(fixture.changes_path()).unwrap();
        std::fs::remove_file(fixture.state_path()).unwrap();
        fixture.with_models(&[(t, &format!("select id, n from {t}"))]);
        let running = fixture.spawn();
        running.wait_stderr(|text| text.contains("info: wrote "), TIMEOUT);
        running.stop();

        server
            .admin()
            .batch_execute(&format!("update {t} set secret = null"))
            .unwrap();
        let slot = format!("{t}_2");
        let _slot = Slot::logical(server, &slot);
        let fixture = StreamFixture::new(server, t, t, &slot);
        let running = fixture.spawn();
        running.wait_stderr(|text| text.contains("info: wrote "), TIMEOUT);
        server
            .admin()
            .batch_execute(&format!("insert into {t} values (2, '{value}', 2)"))
            .unwrap();
        let out = running.wait(TIMEOUT);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success(), "{stderr}");
        assert!(
            stderr.contains(&message("in the change at ")[..90]),
            "{stderr}"
        );
        assert!(stderr.contains("in the change at 0/"), "{stderr}");
        assert!(!stderr.contains("294276"), "{stderr}");
    }
}

/// A table `t` with an enum of its own, `{t}_mood`, and a run that copies it.
struct Moods {
    t: &'static str,
    fixture: StreamFixture,
    sides: Sides,
    _slot: Slot,
}

impl Moods {
    fn new(t: &'static str) -> Moods {
        let server = server();
        let slot = set_up(
            &format!(
                "create type {t}_mood as enum ('happy', 'sad');
                 create table {t} (id int primary key, mood {t}_mood, moods {t}_mood[]);
                 insert into {t} values (1, 'sad', '{{happy}}'), (2, null, null);
                 create publication {t} for table {t};"
            ),
            t,
        );
        Moods {
            t,
            fixture: StreamFixture::postgres(server, t, t, t, t),
            sides: Sides::new(server, t, vec![side(t, format!("select * from {t}"))]),
            _slot: slot,
        }
    }

    fn marker(&self) -> Marker {
        let t = self.t;
        Marker {
            ensure: format!("insert into {t} values (-1) on conflict (id) do nothing"),
            touch: format!("update {t} set id = id where id = -1"),
        }
    }

    fn source(&self, sql: &str) {
        run_sql(&mut server().admin(), sql).unwrap();
    }

    fn labels(&self) -> Vec<String> {
        let sql = format!(
            "select unnest(enum_range(null::{t}.{t}_mood))::text",
            t = self.t
        );
        let rows = server().admin_db("slip_dest").query(&sql, &[]).unwrap();
        rows.iter().map(|row| row.get(0)).collect()
    }
}

#[test]
fn a_label_added_while_running_arrives() {
    let mut moods = Moods::new("typ_live");
    let t = moods.t;
    let marker = moods.marker();
    let mut running = moods.fixture.spawn();
    let mut in_step = |moods: &mut Moods| {
        moods
            .sides
            .catch_up(&marker, &mut running, TIMEOUT)
            .and_then(|()| moods.sides.compare())
            .unwrap_or_else(|why| panic!("{why}"));
    };
    in_step(&mut moods);
    // One transaction that uses the new label only at its end stays whole.
    moods.source(&format!(
        "alter type {t}_mood add value 'fine' before 'sad'"
    ));
    moods.source(&format!(
        "begin; insert into {t} values (3, 'happy'); update {t} set mood = 'fine' where id = 1; commit"
    ));
    in_step(&mut moods);
    moods.source(&format!("alter type {t}_mood add value 'last'"));
    moods.source(&format!(
        "insert into {t} values (4, null, '{{last,fine}}')"
    ));
    in_step(&mut moods);
    assert_eq!(moods.labels(), ["happy", "fine", "sad", "last"]);
    let out = running.stop();
    assert_no_secrets(&out);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success() && !stderr.contains("error:"),
        "{stderr}"
    );
    assert_eq!(stderr.matches("connecting again").count(), 2, "{stderr}");
}

#[test]
fn a_label_added_while_stopped_is_added_and_a_renamed_one_refused() {
    let mut moods = Moods::new("typ_stopped");
    let t = moods.t;
    let marker = moods.marker();
    let run = |moods: &mut Moods| {
        let mut running = moods.fixture.spawn();
        moods
            .sides
            .catch_up(&marker, &mut running, TIMEOUT)
            .and_then(|()| moods.sides.compare())
            .unwrap_or_else(|why| panic!("{why}"));
        let out = running.stop();
        wait_schema_unlocked(server(), t);
        String::from_utf8_lossy(&out.stderr).into_owned()
    };
    run(&mut moods);
    moods.source(&format!(
        "alter type {t}_mood add value 'first' before 'happy';
         alter type {t}_mood add value 'second' after 'first';"
    ));
    moods.source(&format!("update {t} set mood = 'second' where id = 2"));
    let stderr = run(&mut moods);
    assert!(stderr.contains("added 2 new labels"), "{stderr}");
    assert!(!stderr.contains("connecting again"), "{stderr}");
    assert_eq!(moods.labels(), ["first", "second", "happy", "sad"]);

    moods.source(&format!("alter type {t}_mood rename value 'sad' to 'blue'"));
    let out = moods.fixture.run_binary(Duration::from_secs(20));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{stderr}");
    assert!(
        stderr.contains(&format!(
            "the type public.{t}_mood changed on the source since the copies in schema {t} were made: its label 'sad' is gone or renamed"
        )),
        "{stderr}"
    );
    // The steps it prints leave nothing in the way.
    let steps: Vec<&str> = stderr
        .lines()
        .map(str::trim)
        .filter(|line| line.starts_with("DROP "))
        .collect();
    assert_eq!(steps.len(), 2, "{stderr}");
    let mut dest = server().admin_db("slip_dest");
    for step in steps {
        dest.batch_execute(step).unwrap();
    }
    std::fs::remove_file(moods.fixture.state_path()).unwrap();
    moods.source(&format!(
        "select pg_drop_replication_slot('{t}'); select pg_create_logical_replication_slot('{t}', 'pgoutput')"
    ));
    run(&mut moods);
    assert_eq!(moods.labels(), ["first", "second", "happy", "blue"]);
}

/// Other fields are found by connecting again, and the message quotes no value: the
/// destination would read the text as a date, and say so.
#[test]
fn a_composite_type_that_changes_while_running_is_refused() {
    let server = server();
    let t = "typ_field";
    let _slot = set_up(
        &format!(
            "create type {t}_pair as (a date, b text);
             create table {t} (id int primary key, pair {t}_pair);
             insert into {t} values (1, ('2026-01-01', 'x'));
             create publication {t} for table {t};"
        ),
        t,
    );
    let fixture = StreamFixture::postgres(server, t, t, t, t);
    let mut running = fixture.spawn();
    let mut sides = Sides::new(server, t, vec![side(t, format!("select * from {t}"))]);
    let marker = Marker {
        ensure: format!("insert into {t} values (-1) on conflict (id) do nothing"),
        touch: format!("update {t} set id = id where id = -1"),
    };
    sides.catch_up(&marker, &mut running, TIMEOUT).unwrap();
    let mut source = server.admin();
    let alter = format!("alter type {t}_pair drop attribute a, add attribute c int");
    run_sql(&mut source, &alter).unwrap();
    source
        .batch_execute(&format!("insert into {t} values (2, ('s3cret', 3))"))
        .unwrap();
    let out = running.wait(TIMEOUT);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains(&format!(
            "the type public.{t}_pair changed on the source since the copies in schema {t} were made: its fields are not the ones it had"
        )) && !stderr.contains("s3cret"),
        "{stderr}"
    );
}

#[test]
fn a_missing_extension_is_refused_and_text_is_the_way_around() {
    let server = server();
    let t = "typ_missing";
    let _slot = set_up(
        &format!(
            "create table {t} (id int primary key, path ext.ltree);
             insert into {t} values (1, 'a.b');
             create publication {t} for table {t};"
        ),
        t,
    );
    let mut fixture = StreamFixture::postgres(server, t, t, t, t);
    let out = fixture.run_binary(Duration::from_secs(20));
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(!out.status.success());
    assert!(
        stderr.contains(&format!(
            "column path, which model {t} selects, needs the type ltree from the extension ltree, which the destination"
        )) && stderr.contains("CREATE EXTENSION ltree;")
            && stderr.contains("have the model select path::text"),
        "{stderr}"
    );
    let models = || vec![side(t, format!("select id, path::text as path from {t}"))];
    fixture.with_models(&model_files(&models()));
    let marker = Marker {
        ensure: format!("insert into {t} values (-1) on conflict (id) do nothing"),
        touch: format!("update {t} set id = id where id = -1"),
    };
    let mut harness = Harness::new(
        fixture,
        Sides::new(server, t, models()),
        marker,
        (server, t),
        0,
        1,
    );
    harness
        .checkpoint(&[format!("insert into {t} values (2, 'c')")])
        .unwrap_or_else(|why| panic!("{why}"));
    harness.stop();
}

/// Two types of one name, one of them a model's too, and a domain whose old rows
/// break its constraint.
#[test]
fn names_that_meet_and_rows_that_break_a_constraint_are_fine() {
    let server = server();
    let t = "typ_names";
    let _slot = set_up(
        &format!(
            "create schema typ_a; create schema typ_b;
             create type typ_a.mood as enum ('a'); create type typ_b.mood as enum ('b');
             create domain typ_a.{t} as int;
             create table {t} (id int primary key, x typ_a.mood, y typ_b.mood, z typ_a.{t});
             insert into {t} values (1, 'a', 'b', -5);
             alter domain typ_a.{t} add constraint above check (value > 0) not valid;
             create publication {t} for table {t};"
        ),
        t,
    );
    let fixture = StreamFixture::postgres(server, t, t, t, t);
    let marker = Marker {
        ensure: format!("insert into {t} values (-1) on conflict (id) do nothing"),
        touch: format!("update {t} set id = id where id = -1"),
    };
    let sides = Sides::new(server, t, vec![side(t, format!("select * from {t}"))]);
    let mut harness = Harness::new(fixture, sides, marker, (server, t), 0, 1);
    harness
        .checkpoint(&[format!("insert into {t} values (2, null, 'b', 7)")])
        .unwrap_or_else(|why| panic!("{why}"));
    harness.stop();
    let declared: Vec<String> = columns("slip_dest", &format!("{t}.{t}"))
        .into_iter()
        .map(|(_, declared)| declared)
        .collect();
    assert_eq!(
        declared,
        [
            "integer",
            "typ_names.typ_a_mood",
            "typ_names.typ_b_mood",
            "typ_names.typ_a_typ_names"
        ]
    );
}

/// `lower` and `upper` as the source's own collations do it, and what no model can
/// follow.
#[test]
fn letters_change_as_the_source_changes_them() {
    let server = server();
    let t = "typ_letters";
    let _slot = set_up(
        &format!(
            "create collation if not exists typ_c_utf8 (provider = libc, locale = 'C.UTF-8');
             create table {t} (id int primary key, s text collate typ_c_utf8, i text collate \"en-x-icu\");
             insert into {t} values (1, 'ÉÀ ß ǅ Σ ΑΣ İ ı', 'É'), (2, 'straße ŉ ﬁ ა ᲀ Ⅷ', 'x');
             create publication {t} for table {t};"
        ),
        t,
    );
    let mut fixture = StreamFixture::postgres(server, t, t, t, t);
    fixture.with_models(&[(
        t,
        &format!("select id, lower(i) as l from {t} where s < 'x'"),
    )]);
    let out = fixture.run_binary(Duration::from_secs(20));
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(
        stderr.contains("`lower(i)` follows the collation en-x-icu, whose letters")
            && stderr.contains("`s` is ordered by the collation typ_c_utf8, whose rules"),
        "{stderr}"
    );
    let models = || {
        vec![side(
            t,
            format!(
                "select id, lower(s) as l, upper(s) as u, lower(i collate \"C\") as c,
                   s ilike '%é%' as has, s collate \"C\" < 'b' as below from {t}"
            ),
        )]
    };
    fixture.with_models(&model_files(&models()));
    let marker = Marker {
        ensure: format!("insert into {t} values (-1) on conflict (id) do nothing"),
        touch: format!("update {t} set id = id where id = -1"),
    };
    let mut harness = Harness::new(
        fixture,
        Sides::new(server, t, models()),
        marker,
        (server, t),
        0,
        1,
    );
    harness
        .checkpoint(&[format!("insert into {t} values (3, 'ÆØÅ ĳ Ǆ', 'ÆA')")])
        .unwrap_or_else(|why| panic!("{why}"));
    harness.stop();
}

/// In another encoding a text has other characters than slip-stream sees.
#[test]
fn characters_are_refused_in_another_encoding() {
    let server = PgServer::start(&["--encoding=LATIN1", "--locale=C"], &[]);
    let t = "typ_latin";
    server
        .admin()
        .batch_execute(&format!(
            "create table {t} (id int primary key, s text);
             create publication {t} for table {t};"
        ))
        .unwrap();
    let _slot = Slot::logical(&server, t);
    let mut fixture = StreamFixture::postgres(&server, t, t, t, t);
    fixture.with_models(&[(
        t,
        &format!("select id, length(s) as l from {t} where s = 'a'"),
    )]);
    let out = fixture.run_binary(Duration::from_secs(20));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("`length(s)` works with the characters of a text")
            && stderr.contains("this one has LATIN1"),
        "{stderr}"
    );
}
