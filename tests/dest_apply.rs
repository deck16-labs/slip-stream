//! The Postgres destination's copies and its writes, driving `PostgresDest`
//! directly against the throwaway server: database `slip_dest`, one schema
//! per test.

mod support;

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use slip_stream::change::{
    ChangeBatch, ChangeBatchBuilder, ColumnSpec, Op, SourceType, ValueKind, ValueRef,
};
use slip_stream::dest::postgres::PostgresDest;
use slip_stream::dest::postgres::checks::DestError;
use slip_stream::dest::postgres::sql::{hidden_name, pkey_name};
use slip_stream::dest::{Destination, Found, Opening};
use slip_stream::fill::{FillRows, KeyValue, Opened, RowKey};
use slip_stream::model::{
    Catalog, Evaluator, Model, Plan, SourceColumn, SourceTable, Uses, check_models,
};
use slip_stream::pairing::PairingId;
use slip_stream::position::Position;
use slip_stream::source::{StreamNames, TableShape};
use slip_stream::start_over::StartsOver;
use support::copy::{Progress, Rows, copy_rows, hidden, model_status, progress};
use support::pg::PgServer;
use support::stream::{StreamFixture, dest_url};
use support::*;

const COLUMNS: &str = "id, note, amount";

/// The destination's part of the steps for a schema that holds the copies of
/// `models`, as `refused` shows it.
fn steps(schema: &str, models: &[&str]) -> String {
    let copies = models
        .iter()
        .flat_map(|model| [format!("{schema}.{model}"), hidden(schema, model)]);
    let copies: Vec<String> = copies.collect();
    format!(
        "\n  then in the destination:\n    DROP TABLE IF EXISTS {}, {schema}._slip_stream_progress, {schema}._slip_stream_tables, {schema}._slip_stream_models, {schema}._slip_stream_types;",
        copies.join(", ")
    )
}

/// The same for a schema where an earlier slip-stream recorded the positions it had
/// confirmed.
fn earlier_steps(schema: &str, models: &[&str]) -> String {
    let steps = steps(schema, models);
    let tables = steps.strip_suffix(';').unwrap();
    format!("{tables}, {schema}._slip_stream_confirmed;")
}

/// The table of those positions, as slices 1.3 to 1.7 made it.
fn confirmed_table(schema: &str) -> String {
    format!(
        "create table {schema}._slip_stream_confirmed (position pg_lsn primary key, recorded_at timestamptz not null)"
    )
}

/// Runs `sql` as the superuser in `slip_dest`.
fn run_sql(server: &PgServer, sql: &str) {
    blocking(|| server.admin_db("slip_dest").batch_execute(sql).unwrap());
}

/// Runs `f`, which blocks, from a test's async code.
fn blocking<T>(f: impl FnOnce() -> T) -> T {
    tokio::task::block_in_place(f)
}

/// The shared server, started on first use.
fn shared() -> &'static PgServer {
    blocking(PgServer::shared)
}

fn pos(text: &str) -> Position {
    text.parse().unwrap()
}

fn table() -> TableName {
    TableName::parse("public.t").unwrap()
}

fn hinted(name: &str, kind: ValueKind, type_name: &str) -> ColumnSpec {
    ColumnSpec {
        name: name.into(),
        kind,
        size: None,
        source_type: Some(SourceType {
            system: "postgres".into(),
            name: type_name.into(),
            builtin: true,
        }),
    }
}

fn columns() -> Vec<ColumnSpec> {
    vec![
        hinted("id", ValueKind::Int64, "bigint"),
        hinted("note", ValueKind::Text, "text"),
        hinted("amount", ValueKind::Text, "numeric(10,2)"),
    ]
}

fn shape_of(columns: Vec<ColumnSpec>, key: Vec<usize>) -> TableShape {
    TableShape {
        table: table(),
        columns,
        key,
    }
}

fn shape() -> TableShape {
    shape_of(columns(), vec![0])
}

/// A source table of this shape, with its columns numbered from 1.
fn source_table(id: i64, shape: &TableShape) -> SourceTable {
    let columns = (1..).zip(&shape.columns).map(|(id, spec)| SourceColumn {
        id,
        spec: spec.clone(),
        uses: match spec.kind {
            ValueKind::Text => Uses::NullTest,
            _ => Uses::All,
        },
        casts_to_text: false,
        own_type: None,
        unreadable: None,
    });
    SourceTable {
        id,
        name: shape.table.clone(),
        columns: columns.collect(),
        key: shape.key_names(),
    }
}

/// The plan of `models`, each a name and its SQL, over `tables`.
fn plan_over(tables: Vec<SourceTable>, models: &[(&str, &str)]) -> Arc<Plan> {
    let catalog = Catalog {
        database: "slip".into(),
        tables,
        missing: Vec::new(),
        collations: Vec::new(),
        encoding: "UTF8".into(),
    };
    let models: Vec<Model> = models
        .iter()
        .map(|(name, sql)| Model::parse(name, Path::new("m.sql"), sql).unwrap())
        .collect();
    let (models, problems) = check_models(&models, &catalog);
    assert_eq!(problems, []);
    Arc::new(Plan::new(models, catalog))
}

/// The plan of one model that copies all of a table of this shape.
fn plan_of(shape: &TableShape) -> Arc<Plan> {
    let sql = format!("select * from {}", shape.table.sql());
    plan_over(vec![source_table(1, shape)], &[("t", &sql)])
}

fn plan() -> Arc<Plan> {
    plan_of(&shape())
}

fn names() -> StreamNames {
    let names = [("system_id", "1"), ("database", "slip"), ("slot", "s")];
    StreamNames(
        names
            .map(|(name, value)| (name.into(), value.into()))
            .into(),
    )
}

fn pairing() -> PairingId {
    PairingId::from_hex("000102030405060708090a0b0c0d0e0f").unwrap()
}

/// One row: its operation, id, note, and amount.
type Row = (Op, i64, Option<&'static str>, Option<&'static str>);

fn up(id: i64, note: &'static str) -> Row {
    (Op::Upsert, id, Some(note), Some("1.50"))
}

fn del(id: i64) -> Row {
    (Op::Delete, id, None, None)
}

fn batch(rows: &[Row]) -> ChangeBatch {
    let mut b = ChangeBatchBuilder::new(&columns(), &[0]);
    for &(op, id, note, amount) in rows {
        let text = |v: Option<&'static str>| v.map_or(ValueRef::Null, ValueRef::Text);
        b.push(op, &[ValueRef::Int(id), text(note), text(amount)]);
    }
    b.finish(&table())
}

/// A pipeline folder whose destination is `schema`.
fn fixture(server: &PgServer, schema: &str) -> StreamFixture {
    StreamFixture::postgres(server, "public.t", "t_pub", "s", schema)
}

async fn connect(server: &PgServer, schema: &str) -> PostgresDest {
    connect_with(fixture(server, schema), &plan()).await
}

/// `PostgresDest::connect` with the destination `fixture` names, for the
/// models of `plan`.
async fn connect_with(fixture: StreamFixture, plan: &Plan) -> PostgresDest {
    let models: Vec<String> = plan.models.iter().map(|m| m.name.clone()).collect();
    let pipeline = fixture.load().unwrap();
    let DestinationKind::Postgres(config) = pipeline.destination.kind else {
        panic!("not a postgres destination");
    };
    // a dropped session's advisory lock is released a moment after the drop
    let mut tries = 0;
    loop {
        match PostgresDest::connect(&config, &models).await {
            Ok(dest) => return dest,
            Err(DestError::Locked { .. }) if tries < 200 => {
                tries += 1;
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            Err(error) => panic!("{error}"),
        }
    }
}

/// Opens the copies for `plan` as a start does, and gives what `check` found.
async fn open_for(dest: &mut PostgresDest, plan: &Arc<Plan>) -> Result<Opened, DestError> {
    let found = dest.look().await?;
    let opening = Opening {
        pairing: pairing(),
        names: &names(),
        plan,
        new: found.is_none(),
        saved: pos("0/1000"),
    };
    if let Some(found) = found {
        assert_eq!(found.pairing?, pairing());
        // jsonb has its own order
        assert_eq!(names().difference(&found.names), None);
        assert_eq!(found.names.0.len(), names().0.len());
    }
    let opened = dest.check(&opening).await?;
    dest.open(&opening).await?;
    Ok(opened)
}

async fn open_with(server: &PgServer, schema: &str, shape: &TableShape) -> (PostgresDest, Opened) {
    let mut dest = connect(server, schema).await;
    let opened = open_for(&mut dest, &plan_of(shape)).await.unwrap();
    (dest, opened)
}

async fn open(server: &PgServer, schema: &str) -> (PostgresDest, Opened) {
    open_with(server, schema, &shape()).await
}

/// What `check` finds of a copy that is still filling.
fn filling(after: Option<i64>, rows: u64) -> Opened {
    Opened::Filling {
        done: 0,
        after: after.map(key),
        rows_read: rows,
        table_rows: rows,
    }
}

fn current_at(position: &str) -> Opened {
    Opened::Current {
        position: Some(pos(position)),
    }
}

/// The key of the row with this id.
fn key(id: i64) -> RowKey {
    RowKey(vec![KeyValue::Int(id)])
}

/// A read of the fill that gave `rows`, up to the key `after`; `count` rows are
/// read by then.
async fn fill_rows(dest: &mut PostgresDest, rows: &[Row], after: i64, count: u64) {
    let read = FillRows {
        table: 0,
        after: &key(after),
        rows_read: count,
        table_rows: count,
        writes: &[(0, batch(rows))],
    };
    dest.fill_rows(&read).await.unwrap();
}

/// Ends the fill of a new copy of one table at `at` and makes it current there.
async fn make_current(dest: &mut PostgresDest, at: &str) {
    dest.table_filled(0).await.unwrap();
    dest.fill_end(pos(at)).await.unwrap();
    dest.progress(pos(at)).await.unwrap();
    assert_eq!(dest.flush().await.unwrap(), Some(pos(at)));
}

/// A new, empty copy that is current at 0/1000.
async fn current(server: &PgServer, schema: &str) -> PostgresDest {
    let (mut dest, opened) = open(server, schema).await;
    assert_eq!(opened, filling(None, 0));
    make_current(&mut dest, "0/1000").await;
    dest
}

fn exists(server: &PgServer, table: &str) -> bool {
    blocking(|| {
        server
            .admin_db("slip_dest")
            .query_one("select to_regclass($1) is not null", &[&table])
            .unwrap()
            .get(0)
    })
}

fn rows(server: &PgServer, schema: &str) -> Rows {
    blocking(|| copy_rows(server, "slip_dest", &format!("{schema}.t"), COLUMNS))
}

/// The ids in the copy while it has its hidden name.
fn hidden_ids(server: &PgServer, schema: &str) -> Vec<String> {
    blocking(|| copy_rows(server, "slip_dest", &hidden(schema, "t"), "id"))
        .into_keys()
        .collect()
}

fn ids(server: &PgServer, schema: &str) -> Vec<String> {
    rows(server, schema).into_keys().collect()
}

fn progress_of(server: &PgServer, schema: &str) -> Progress {
    blocking(|| progress(server, schema)).unwrap()
}

/// How far each table's fill has come, as `_slip_stream_tables` has it.
fn fills(server: &PgServer, schema: &str) -> Vec<String> {
    let rows = blocking(|| {
        server
            .admin_db("slip_dest")
            .query(
                &format!(
                    "select source_table || ': ' || rows_read || ' rows' \
                     || coalesce(', after ' || fill_after::text, '') \
                     || case when filled then ', filled' else '' end \
                     from {schema}._slip_stream_tables order by source_table"
                ),
                &[],
            )
            .unwrap()
    });
    rows.iter().map(|row| row.get(0)).collect()
}

fn status_of(server: &PgServer, schema: &str) -> Vec<(String, String, i64)> {
    blocking(|| model_status(server, schema))
}

/// What `status_of` gives for models with these phases and rows read.
fn status(models: &[(&str, &str, i64)]) -> Vec<(String, String, i64)> {
    let models = models.iter();
    models
        .map(|&(model, phase, rows)| (model.to_string(), phase.to_string(), rows))
        .collect()
}

/// A transaction of `rows` ending at `end`.
async fn transaction(dest: &mut PostgresDest, rows: &[Row], end: &str) {
    dest.changes(0, &batch(rows)).await.unwrap();
    dest.commit(pos(end), SystemTime::now()).await.unwrap();
}

/// The columns of a table in `slip_dest`, each as its name and type.
fn columns_of(server: &PgServer, table: &str) -> String {
    let rows = blocking(|| {
        server
            .admin_db("slip_dest")
            .query(
                "select a.attname::text, format_type(a.atttypid, a.atttypmod) \
                 from pg_attribute a where a.attrelid = $1::text::regclass \
                 and a.attnum > 0 and not a.attisdropped order by a.attnum",
                &[&table],
            )
            .unwrap()
    });
    let columns: Vec<String> = rows
        .iter()
        .map(|row| format!("{} {}", row.get::<_, &str>(0), row.get::<_, &str>(1)))
        .collect();
    columns.join(", ")
}

/// The name and definition of the primary key of a table in `slip_dest`.
fn key_of(server: &PgServer, table: &str) -> String {
    blocking(|| {
        server
            .admin_db("slip_dest")
            .query_one(
                "select conname || ' ' || pg_get_constraintdef(oid) from pg_constraint \
                 where conrelid = $1::text::regclass and contype = 'p'",
                &[&table],
            )
            .unwrap()
            .get(0)
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_copy_and_its_bookkeeping_are_created_together() {
    let server = shared();
    let (_dest, opened) = open(server, "apply_new").await;
    assert_eq!(opened, filling(None, 0));
    assert!(!exists(server, "apply_new.t"));

    let table = hidden("apply_new", "t");
    assert_eq!(
        columns_of(server, &table),
        "id bigint, note text, amount numeric(10,2)"
    );
    assert_eq!(key_of(server, &table), "t_pkey PRIMARY KEY (id)");
    blocking(|| {
        let mut client = server.admin_db("slip_dest");
        let row = client
            .query_one(
                "select version, source::text, pairing_id, position, last_commit_at::text, \
                 phase, fill_end from apply_new._slip_stream_progress",
                &[],
            )
            .unwrap();
        assert_eq!(row.get::<_, i32>(0), 5);
        assert_eq!(
            row.get::<_, String>(1),
            r#"{"slot": "s", "database": "slip", "system_id": "1"}"#
        );
        assert_eq!(row.get::<_, String>(2), pairing().to_hex());
        assert_eq!(row.get::<_, Option<String>>(3), None);
        assert_eq!(row.get::<_, Option<String>>(4), None);
        assert_eq!(row.get::<_, String>(5), "filling");
        assert_eq!(row.get::<_, Option<String>>(6), None);
        let own: Vec<String> = client
            .query(
                "select relname::text from pg_class where relnamespace = 'apply_new'::regnamespace \
                 and relkind = 'r' and relname not like '%_fill_%' order by relname",
                &[],
            )
            .unwrap()
            .iter()
            .map(|row| row.get(0))
            .collect();
        assert_eq!(
            own,
            [
                "_slip_stream_models",
                "_slip_stream_progress",
                "_slip_stream_tables",
                "_slip_stream_types"
            ]
        );
    });
}

#[tokio::test(flavor = "multi_thread")]
async fn an_off_synchronous_commit_is_turned_back_on_and_any_other_is_kept() {
    let server = shared();
    blocking(|| {
        let mut admin = server.admin();
        for (database, value) in [("sync_off", "off"), ("sync_local", "local")] {
            admin
                .batch_execute(&format!("create database {database}"))
                .unwrap();
            admin
                .batch_execute(&format!(
                    "alter database {database} set synchronous_commit = {value}"
                ))
                .unwrap();
        }
    });
    for (database, want) in [("sync_off", "on"), ("sync_local", "local")] {
        let f = fixture(server, "sync").with_dest_url(&dest_url(server, "postgres", database));
        let dest = connect_with(f, &plan()).await;
        let got: String = dest
            .client()
            .query_one("show synchronous_commit", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(got, want, "in database {database}");
    }
}

/// 2027-01-15T08:00:00.123456Z
fn commit_time() -> SystemTime {
    UNIX_EPOCH + Duration::from_micros(1_800_000_000_123_456)
}

#[tokio::test(flavor = "multi_thread")]
async fn changes_become_visible_only_at_the_flush() {
    let server = shared();
    let mut dest = current(server, "apply_visible").await;
    dest.changes(0, &batch(&[up(1, "a"), up(2, "b"), del(2), up(3, "c")]))
        .await
        .unwrap();
    dest.commit(pos("0/2000"), commit_time()).await.unwrap();
    assert!(ids(server, "apply_visible").is_empty());
    let before = progress_of(server, "apply_visible").position;
    assert_eq!(before, Some(pos("0/1000")));

    assert_eq!(dest.flush().await.unwrap(), Some(pos("0/2000")));
    assert_eq!(ids(server, "apply_visible"), ["1", "3"]);
    assert_eq!(
        progress_of(server, "apply_visible"),
        Progress {
            position: Some(pos("0/2000")),
            last_commit_at: Some("2027-01-15T08:00:00.123456".into()),
            phase: "current".into(),
            fill_end: Some(pos("0/1000")),
        }
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn applying_the_same_changes_twice_leaves_the_same_copy() {
    let server = shared();
    let mut dest = current(server, "apply_twice").await;
    let all = [up(1, "a"), up(2, "b"), del(2), up(3, "c")];
    transaction(&mut dest, &all, "0/2000").await;
    dest.flush().await.unwrap();
    let first = rows(server, "apply_twice");
    assert_eq!(first.len(), 2);

    transaction(&mut dest, &all, "0/3000").await;
    dest.flush().await.unwrap();
    assert_eq!(rows(server, "apply_twice"), first);
    assert_eq!(
        progress_of(server, "apply_twice").position,
        Some(pos("0/3000"))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn reopening_says_where_the_copies_are() {
    let server = shared();
    let schema = "apply_reopen";
    let mut dest = current(server, schema).await;
    transaction(&mut dest, &[up(1, "a")], "0/2000").await;
    assert_eq!(dest.flush().await.unwrap(), Some(pos("0/2000")));
    // with nothing new
    assert_eq!(dest.flush().await.unwrap(), Some(pos("0/2000")));
    let before = progress_of(server, schema);
    drop(dest);

    let (mut dest, opened) = open(server, schema).await;
    assert_eq!(opened, current_at("0/2000"));
    assert_eq!(dest.flush().await.unwrap(), Some(pos("0/2000")));
    assert_eq!(progress_of(server, schema), before);
}

#[tokio::test(flavor = "multi_thread")]
async fn discard_rolls_back_everything_since_the_last_flush() {
    let server = shared();
    let schema = "apply_discard";
    let mut dest = current(server, schema).await;
    transaction(&mut dest, &[up(1, "a")], "0/2000").await;
    dest.flush().await.unwrap();

    transaction(&mut dest, &[up(2, "b")], "0/3000").await;
    dest.changes(0, &batch(&[up(3, "c")])).await.unwrap();
    dest.discard().await.unwrap();

    assert_eq!(ids(server, schema), ["1"]);
    assert_eq!(progress_of(server, schema).position, Some(pos("0/2000")));
    // the in-memory position went back too, and the session still works
    assert_eq!(dest.flush().await.unwrap(), Some(pos("0/2000")));
    transaction(&mut dest, &[up(4, "d")], "0/4000").await;
    dest.flush().await.unwrap();
    assert_eq!(ids(server, schema), ["1", "4"]);
    assert_eq!(progress_of(server, schema).position, Some(pos("0/4000")));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_truncate_empties_the_copy_in_the_same_transaction() {
    let server = shared();
    let schema = "apply_truncate";
    let mut dest = current(server, schema).await;
    transaction(&mut dest, &[up(1, "a"), up(2, "b")], "0/2000").await;
    dest.flush().await.unwrap();

    dest.truncate(0).await.unwrap();
    transaction(&mut dest, &[up(5, "e")], "0/3000").await;
    // TRUNCATE holds an exclusive lock until the flush, so a reader would
    // wait here instead of seeing the old rows
    dest.flush().await.unwrap();
    assert_eq!(ids(server, schema), ["5"]);
    assert_eq!(progress_of(server, schema).position, Some(pos("0/3000")));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_discarded_truncate_leaves_the_rows_in_place() {
    let server = shared();
    let schema = "apply_truncate_discard";
    let mut dest = current(server, schema).await;
    transaction(&mut dest, &[up(1, "a"), up(2, "b")], "0/2000").await;
    dest.flush().await.unwrap();

    dest.truncate(0).await.unwrap();
    dest.discard().await.unwrap();
    assert_eq!(ids(server, schema), ["1", "2"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_of_only_key_columns_takes_upserts_and_deletes() {
    let server = shared();
    let schema = "apply_keys_only";
    let cols = vec![
        hinted("a", ValueKind::Int32, "integer"),
        hinted("b", ValueKind::Text, "text"),
    ];
    let shape = shape_of(cols.clone(), vec![0, 1]);
    let (mut dest, _) = open_with(server, schema, &shape).await;
    make_current(&mut dest, "0/1000").await;

    let keys = |rows: &[(Op, i64, &str)]| {
        let mut b = ChangeBatchBuilder::new(&cols, &[0, 1]);
        for &(op, a, text) in rows {
            b.push(op, &[ValueRef::Int(a), ValueRef::Text(text)]);
        }
        b.finish(&table())
    };
    dest.changes(0, &keys(&[(Op::Upsert, 1, "x"), (Op::Upsert, 2, "y")]))
        .await
        .unwrap();
    dest.commit(pos("0/2000"), SystemTime::now()).await.unwrap();
    dest.flush().await.unwrap();
    // the same key again does nothing; a delete removes only its row
    dest.changes(0, &keys(&[(Op::Upsert, 1, "x"), (Op::Delete, 2, "y")]))
        .await
        .unwrap();
    dest.commit(pos("0/3000"), SystemTime::now()).await.unwrap();
    dest.flush().await.unwrap();

    let got = blocking(|| copy_rows(server, "slip_dest", &format!("{schema}.t"), "a, b"));
    let want: Rows = [("1".to_string(), vec![Some("1".into()), Some("x".into())])].into();
    assert_eq!(got, want);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_copy_fills_hidden_and_resumes_after_its_last_key() {
    let server = shared();
    let schema = "apply_fill";
    let (mut dest, opened) = open(server, schema).await;
    assert_eq!(opened, filling(None, 0));
    assert!(!exists(server, "apply_fill.t"));
    assert!(exists(server, &hidden(schema, "t")));

    fill_rows(&mut dest, &[up(1, "a"), up(2, "b")], 2, 2).await;
    assert_eq!(dest.flush().await.unwrap(), None);
    assert_eq!(hidden_ids(server, schema), ["1", "2"]);
    assert_eq!(
        progress_of(server, schema),
        Progress {
            position: None,
            last_commit_at: None,
            phase: "filling".into(),
            fill_end: None,
        }
    );
    assert_eq!(status_of(server, schema), status(&[("t", "filling", 2)]));
    assert_eq!(
        fills(server, schema),
        [r#"public.t: 2 rows, after {"id": 2}"#]
    );
    drop(dest);

    let (mut dest, opened) = open(server, schema).await;
    assert_eq!(opened, filling(Some(2), 2));
    fill_rows(&mut dest, &[up(3, "c")], 3, 3).await;
    dest.table_filled(0).await.unwrap();
    dest.fill_end(pos("0/2000")).await.unwrap();
    assert_eq!(hidden_ids(server, schema), ["1", "2", "3"]);
    let progress = progress_of(server, schema);
    assert_eq!(progress.phase, "catching up");
    assert_eq!(progress.fill_end, Some(pos("0/2000")));
    assert_eq!(
        status_of(server, schema),
        status(&[("t", "catching up", 3)])
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn fill_rows_become_durable_only_at_the_flush() {
    let server = shared();
    let schema = "apply_fill_flush";
    let (mut dest, _) = open(server, schema).await;
    fill_rows(&mut dest, &[up(1, "a")], 1, 1).await;
    dest.flush().await.unwrap();
    // two batches, one flush: they are recorded together
    fill_rows(&mut dest, &[up(2, "b")], 2, 2).await;
    fill_rows(&mut dest, &[up(3, "c")], 3, 3).await;
    assert_eq!(hidden_ids(server, schema), ["1"]);
    assert_eq!(status_of(server, schema), status(&[("t", "filling", 1)]));
    drop(dest);

    let (mut dest, opened) = open(server, schema).await;
    assert_eq!(opened, filling(Some(1), 1));
    assert_eq!(hidden_ids(server, schema), ["1"]);
    fill_rows(&mut dest, &[up(2, "b"), up(3, "c")], 3, 3).await;
    dest.flush().await.unwrap();
    assert_eq!(hidden_ids(server, schema), ["1", "2", "3"]);
    assert_eq!(status_of(server, schema), status(&[("t", "filling", 3)]));
}

/// Every row the model dropped, which is progress too.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_without_rows_to_write_moves_the_fill() {
    let server = shared();
    let schema = "apply_fill_nothing";
    let (mut dest, _) = open(server, schema).await;
    let read = FillRows {
        table: 0,
        after: &key(7),
        rows_read: 5,
        table_rows: 5,
        writes: &[],
    };
    dest.fill_rows(&read).await.unwrap();
    dest.flush().await.unwrap();
    assert_eq!(status_of(server, schema), status(&[("t", "filling", 5)]));
    drop(dest);

    let (_dest, opened) = open(server, schema).await;
    assert_eq!(opened, filling(Some(7), 5));
    assert_eq!(hidden_ids(server, schema), Vec::<String>::new());
}

#[tokio::test(flavor = "multi_thread")]
async fn starting_over_names_every_table_and_the_slot() {
    let server = shared();
    let (dest, _) = open(server, "apply_steps").await;
    let steps = steps("apply_steps", &["t"]);
    assert_eq!(format!("\n  then {}", dest.start_over()), steps);
}

/// The steps name what the schema holds as soon as slip-stream has connected,
/// whatever today's models are.
#[tokio::test(flavor = "multi_thread")]
async fn connecting_reads_what_the_steps_drop() {
    let server = shared();
    let schema = "apply_held";
    drop(open(server, schema).await);
    run_sql(
        server,
        &format!(
            "insert into {schema}._slip_stream_types values ('status', 'public.status', '{{}}')"
        ),
    );
    let other = plan_over(
        vec![source_table(1, &shape())],
        &[("renamed", "select * from public.t")],
    );
    let dest = connect_with(fixture(server, schema), &other).await;
    assert_eq!(
        format!("\n  then {}", dest.start_over()),
        format!(
            "{}\n    DROP TYPE IF EXISTS {schema}.status;",
            steps(schema, &["t"])
        )
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_copy_goes_live_at_the_first_flush_at_or_past_the_fill_end() {
    let server = shared();
    let schema = "apply_live";
    let catching_up = |position: Option<&str>| Opened::CatchingUp {
        fill_end: pos("0/2000"),
        position: position.map(pos),
    };
    let (mut dest, _) = open(server, schema).await;
    fill_rows(&mut dest, &[up(1, "a"), up(2, "b"), up(3, "c")], 3, 3).await;
    dest.table_filled(0).await.unwrap();
    dest.fill_end(pos("0/2000")).await.unwrap();
    drop(dest);

    let (mut dest, opened) = open(server, schema).await;
    assert_eq!(opened, catching_up(None));
    transaction(&mut dest, &[up(4, "d")], "0/1500").await;
    dest.flush().await.unwrap();
    assert!(!exists(server, "apply_live.t"));
    assert_eq!(hidden_ids(server, schema), ["1", "2", "3", "4"]);
    assert_eq!(progress_of(server, schema).phase, "catching up");
    drop(dest);

    let (mut dest, opened) = open(server, schema).await;
    assert_eq!(opened, catching_up(Some("0/1500")));
    transaction(&mut dest, &[del(3)], "0/2500").await;
    assert!(!exists(server, "apply_live.t"));
    dest.flush().await.unwrap();
    assert!(!exists(server, &hidden(schema, "t")));
    assert_eq!(ids(server, schema), ["1", "2", "4"]);
    assert_eq!(progress_of(server, schema).phase, "current");

    // the same session writes to the renamed table: an upsert and a delete,
    // then a truncate
    transaction(&mut dest, &[up(5, "e"), del(1)], "0/3000").await;
    dest.flush().await.unwrap();
    assert_eq!(ids(server, schema), ["2", "4", "5"]);
    dest.truncate(0).await.unwrap();
    transaction(&mut dest, &[up(6, "f")], "0/4000").await;
    dest.flush().await.unwrap();
    assert_eq!(ids(server, schema), ["6"]);
    drop(dest);

    let (_dest, opened) = open(server, schema).await;
    assert_eq!(opened, current_at("0/4000"));
}

/// Models side by side whose tables and keys would meet in one namespace, or
/// after Postgres cuts their names to 63 bytes.
#[tokio::test(flavor = "multi_thread")]
async fn models_whose_names_collide_go_live_together() {
    let server = shared();
    let schema = "apply_names";
    let long = "a".repeat(62);
    let names = [
        "orders",
        "orders_pkey",
        "Order Lines",
        &"é".repeat(29),
        &(long.clone() + "1"),
        &(long + "2"),
        &("b".repeat(58) + "_pkey"),
    ];
    let all: Vec<String> = names.map(String::from).to_vec();
    let plan = plan_over(
        vec![source_table(1, &shape())],
        &names.map(|name| (name, "select id, note from t")),
    );
    let mut dest = connect_with(fixture(server, schema), &plan).await;
    open_for(&mut dest, &plan).await.unwrap();
    for name in names {
        assert!(
            exists(server, &format!("{schema}.\"{}\"", hidden_name(name))),
            "{name}"
        );
    }
    make_current(&mut dest, "0/1000").await;
    let key_name = |table: &str| {
        let key = key_of(server, table);
        key.strip_suffix(" PRIMARY KEY (id)").unwrap().to_string()
    };
    for name in names {
        assert_eq!(
            key_name(&format!("{schema}.\"{name}\"")),
            pkey_name(name, &all)
        );
    }
    // the others have the name Postgres gives them
    blocking(|| {
        server
            .admin_db("slip_dest")
            .batch_execute(&format!(
                "create schema plain_names;
                 create table plain_names.orders_pkey (id bigint primary key);
                 create table plain_names.\"Order Lines\" (id bigint primary key);
                 create table plain_names.\"{}\" (id bigint primary key);",
                names[3]
            ))
            .unwrap();
    });
    for name in &names[1..4] {
        assert_eq!(
            pkey_name(name, &all),
            key_name(&format!("plain_names.\"{name}\""))
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_version_1_progress_table_is_d19() {
    let server = shared();
    // as slice 1.3 made them
    blocking(|| {
        server
            .admin_db("slip_dest")
            .batch_execute(
                "create schema apply_d19;
                 create table apply_d19.t (id bigint, note text, amount numeric(10,2), primary key (id));
                 create table apply_d19._slip_stream_progress (version integer not null, source jsonb not null,
                   source_timeline bigint not null, slot_start pg_lsn not null, position pg_lsn,
                   last_commit_at timestamptz);
                 create table apply_d19._slip_stream_confirmed (position pg_lsn primary key, recorded_at timestamptz not null);
                 insert into apply_d19._slip_stream_progress values (1,
                   '{\"system_id\": \"1\", \"database\": \"slip\", \"table\": \"public.t\", \"slot\": \"s\"}',
                   1, '0/1000', '0/2000', now())",
            )
            .unwrap();
    });
    let text = refused(server, "apply_d19", &plan()).await;
    assert_eq!(
        text,
        format!(
            "apply_d19._slip_stream_progress was written by an earlier slip-stream (format version 1), which did not copy the rows the table already held, so the copy is missing every row that has not changed since its slot was made.{}",
            earlier_steps("apply_d19", &["t"])
        )
    );
}

/// The names decide what may be told of the rest, so they are read from any format. What
/// is wrong with the rest is told apart from that they cannot be read.
#[tokio::test(flavor = "multi_thread")]
async fn whose_copies_these_are_is_told_from_any_format() {
    let server = shared();
    let schema = "apply_whose";
    drop(open(server, schema).await);
    let look = async |sql: &str| {
        run_sql(
            server,
            &sql.replace("{}", &format!("{schema}._slip_stream_progress")),
        );
        let mut dest = connect(server, schema).await;
        dest.look().await
    };
    let wrong = |detail: &str| {
        format!(
            "{schema}._slip_stream_progress does not hold the one row slip-stream wrote: {detail}."
        )
    };
    let named = |found: Result<Option<Found<DestError>>, DestError>| {
        let found = found.unwrap().unwrap();
        assert_eq!(names().difference(&found.names), None);
        found.pairing.unwrap_err().to_string()
    };
    let found = look("update {} set pairing_id = '0/10'").await;
    assert_eq!(named(found), wrong("its pairing_id is not one"));
    let found = look("update {} set version = 6").await;
    assert_eq!(named(found), wrong("its version is 6, not 5"));
    // a later one may have no such column
    let found = look("alter table {} drop column version").await;
    assert_eq!(named(found), wrong("its version is null, not 5"));

    let unnamed = |found: Result<Option<Found<DestError>>, DestError>| match found {
        Err(error) => error.to_string(),
        Ok(found) => panic!("{found:?}"),
    };
    let found = look("insert into {} select * from {}").await;
    assert_eq!(unnamed(found), wrong("it holds 2 rows"));
    let found = look("delete from {}").await;
    assert_eq!(unnamed(found), wrong("the table is empty"));
    let row = "alter table {} drop column source;
               insert into {} (pairing_id, phase) values ('', 'current')";
    let found = look(row).await;
    assert_eq!(unnamed(found), wrong("its source is not a JSON object"));
}

// ---- several models ----

fn shape_named(name: &str, columns: Vec<ColumnSpec>, key: Vec<usize>) -> TableShape {
    TableShape {
        table: TableName::parse(name).unwrap(),
        columns,
        key,
    }
}

/// `a (id bigint primary key, n integer, note text)`
fn table_a() -> SourceTable {
    let columns = vec![
        hinted("id", ValueKind::Int64, "bigint"),
        hinted("n", ValueKind::Int32, "integer"),
        hinted("note", ValueKind::Text, "text"),
    ];
    source_table(501, &shape_named("a", columns, vec![0]))
}

/// `b (region text, total numeric(10,2), id integer, primary key (id, region))`
fn table_b() -> SourceTable {
    let columns = vec![
        hinted("region", ValueKind::Text, "text"),
        hinted("total", ValueKind::Text, "numeric(10,2)"),
        hinted("id", ValueKind::Int32, "integer"),
    ];
    source_table(502, &shape_named("b", columns, vec![2, 0]))
}

const NAMES: [&str; 3] = ["a_all", "a_doubled", "b_all"];

const MODELS: [(&str, &str); 3] = [
    ("a_all", "select * from a"),
    (
        "a_doubled",
        "select n * 2 as doubled, id as a_id from a where n > 0",
    ),
    ("b_all", "select total, id, region from b"),
];

/// Two models over `a` and one over `b`.
fn three() -> Arc<Plan> {
    plan_over(vec![table_a(), table_b()], &MODELS)
}

async fn open_three(server: &PgServer, schema: &str) -> (PostgresDest, Opened) {
    let plan = three();
    let mut dest = connect_with(fixture(server, schema), &plan).await;
    let opened = open_for(&mut dest, &plan).await.unwrap();
    (dest, opened)
}

/// What opening the schema for this plan is refused for.
async fn refused(server: &PgServer, schema: &str, plan: &Arc<Plan>) -> String {
    let mut dest = connect_with(fixture(server, schema), plan).await;
    let error = open_for(&mut dest, plan).await.unwrap_err();
    with_drops(&dest, &error)
}

/// The error's message and, if it starts over, the destination's part of the
/// steps.
fn with_drops(dest: &PostgresDest, error: &DestError) -> String {
    match error.starts_over() {
        true => format!("{error}\n  then {}", dest.start_over()),
        false => error.to_string(),
    }
}

/// What each model writes for these changes to its table, as the engine has it.
fn writes(plan: &Plan, table: usize, rows: &[(Op, &[ValueRef<'_>])]) -> Vec<(usize, ChangeBatch)> {
    let shape = &plan.tables[table];
    let mut changes = ChangeBatchBuilder::new(&shape.columns, &shape.key);
    for (op, values) in rows {
        changes.push(*op, values);
    }
    let changes = changes.finish(&shape.table);
    let models = plan.models_of(table).into_iter();
    models
        .map(|model| {
            let evaluator = Evaluator::new(&plan.models[model], shape);
            (model, evaluator.apply(&changes).writes)
        })
        .collect()
}

/// Rows of `a`, each an id and an `n`.
fn a_rows(rows: &[(i64, i64)]) -> Vec<(usize, ChangeBatch)> {
    let rows: Vec<[ValueRef<'_>; 3]> = rows
        .iter()
        .map(|&(id, n)| [ValueRef::Int(id), ValueRef::Int(n), ValueRef::Text("x")])
        .collect();
    let rows: Vec<(Op, &[ValueRef<'_>])> = rows.iter().map(|row| (Op::Upsert, &row[..])).collect();
    writes(&three(), 0, &rows)
}

/// Rows of `b` in region `eu`.
fn b_rows(ids: &[i64]) -> Vec<(usize, ChangeBatch)> {
    let rows: Vec<[ValueRef<'_>; 3]> = ids
        .iter()
        .map(|&id| {
            [
                ValueRef::Text("eu"),
                ValueRef::Text("1.50"),
                ValueRef::Int(id),
            ]
        })
        .collect();
    let rows: Vec<(Op, &[ValueRef<'_>])> = rows.iter().map(|row| (Op::Upsert, &row[..])).collect();
    writes(&three(), 1, &rows)
}

/// The key of `b_rows`' row with this id.
fn b_key(id: i64) -> RowKey {
    RowKey(vec![KeyValue::Int(id), KeyValue::Text("eu".into())])
}

/// A read of the fill: a table's index, the last key, the rows read by then, of
/// every table and of this one, and what the models write.
async fn read_of(
    dest: &mut PostgresDest,
    table: usize,
    after: RowKey,
    (rows_read, table_rows): (u64, u64),
    writes: Vec<(usize, ChangeBatch)>,
) {
    let rows = FillRows {
        table,
        after: &after,
        rows_read,
        table_rows,
        writes: &writes,
    };
    dest.fill_rows(&rows).await.unwrap();
}

/// Copies `a_rows` of (1, 5), (2, -1), and (3, 7), and `b_rows` of 1 and 2.
async fn fill_three(dest: &mut PostgresDest) {
    let a = a_rows(&[(1, 5), (2, -1), (3, 7)]);
    read_of(dest, 0, key(3), (3, 3), a).await;
    dest.table_filled(0).await.unwrap();
    read_of(dest, 1, b_key(2), (5, 2), b_rows(&[1, 2])).await;
    dest.table_filled(1).await.unwrap();
}

/// New copies of the three models, filled as by `fill_three`, and live at
/// 0/2000.
async fn three_live(server: &PgServer, schema: &str) -> PostgresDest {
    let (mut dest, _) = open_three(server, schema).await;
    fill_three(&mut dest).await;
    dest.fill_end(pos("0/2000")).await.unwrap();
    dest.progress(pos("0/2000")).await.unwrap();
    dest.flush().await.unwrap();
    dest
}

/// The rows of a table in `slip_dest`, each as Postgres writes a row.
fn contents(server: &PgServer, table: &str) -> Vec<String> {
    let rows = blocking(|| {
        server
            .admin_db("slip_dest")
            .query(&format!("select t::text from {table} t order by 1"), &[])
            .unwrap()
    });
    rows.iter().map(|row| row.get(0)).collect()
}

/// `contents` of each of the three copies, which are live or hidden.
fn three_contents(server: &PgServer, schema: &str, live: bool) -> [Vec<String>; 3] {
    NAMES.map(|model| match live {
        true => contents(server, &format!("{schema}.{model}")),
        false => contents(server, &hidden(schema, model)),
    })
}

/// What `fill_three` leaves.
const FILLED: [&[&str]; 3] = [
    &["(1,5,x)", "(2,-1,x)", "(3,7,x)"],
    &["(10,1)", "(14,3)"],
    &["(1.50,1,eu)", "(1.50,2,eu)"],
];

#[tokio::test(flavor = "multi_thread")]
async fn each_model_has_its_copy_and_status_row() {
    let server = shared();
    let schema = "apply_three";
    let (_dest, opened) = open_three(server, schema).await;
    assert_eq!(opened, filling(None, 0));
    let copies = NAMES.map(|model| {
        assert!(!exists(server, &format!("{schema}.{model}")), "{model}");
        let table = hidden(schema, model);
        (columns_of(server, &table), key_of(server, &table))
    });
    let copies = copies.each_ref().map(|(columns, key)| (&**columns, &**key));
    assert_eq!(
        copies,
        [
            (
                "id bigint, n integer, note text",
                "a_all_pkey PRIMARY KEY (id)"
            ),
            (
                "doubled integer, a_id bigint",
                "a_doubled_pkey PRIMARY KEY (a_id)"
            ),
            (
                "total numeric(10,2), id integer, region text",
                "b_all_pkey PRIMARY KEY (id, region)"
            ),
        ]
    );
    assert_eq!(
        status_of(server, schema),
        status(&[
            ("a_all", "filling", 0),
            ("a_doubled", "filling", 0),
            ("b_all", "waiting", 0)
        ])
    );

    let rows = |sql: &str| contents(server, &format!("({sql})"));
    let tables = "select source_table, table_id, key::text, columns::text, filled \
                  from apply_three._slip_stream_tables";
    let quoted = |text: &str| text.replace('"', "\"\"");
    assert_eq!(
        rows(tables),
        [
            format!(
                "(public.a,501,\"{}\",\"{}\",f)",
                quoted(r#"["id"]"#),
                quoted(
                    r#"[{"id": 1, "name": "id", "type": "bigint"}, {"id": 2, "name": "n", "type": "integer"}, {"id": 3, "name": "note", "type": "text"}]"#
                )
            ),
            format!(
                "(public.b,502,\"{}\",\"{}\",f)",
                quoted(r#"["id", "region"]"#),
                quoted(
                    r#"[{"id": 1, "name": "region", "type": "text"}, {"id": 2, "name": "total", "type": "numeric(10,2)"}, {"id": 3, "name": "id", "type": "integer"}]"#
                )
            ),
        ]
    );
    assert_eq!(
        fills(server, schema),
        ["public.a: 0 rows", "public.b: 0 rows"]
    );
    let models = "select model || ' of ' || source_table || ': ' || sql \
                  from apply_three._slip_stream_models";
    let quoted_rows = [
        "public.a: select * from a",
        "public.a: select n * 2 as doubled, id as a_id from a where n > 0",
        "public.b: select total, id, region from b",
    ];
    let want: Vec<String> = NAMES
        .iter()
        .zip(quoted_rows)
        .map(|(model, row)| format!("{model} of {row}"))
        .collect();
    let got: Vec<String> = blocking(|| server.admin_db("slip_dest").query(models, &[]).unwrap())
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(got, want);
}

/// Stopped inside a table, between two, and after the last one before the
/// fill's end: each time the next start goes on from there.
#[tokio::test(flavor = "multi_thread")]
async fn the_fill_moves_table_by_table_and_resumes() {
    let server = shared();
    let schema = "apply_tables";
    let opened_at = |done, after, rows_read, table_rows| Opened::Filling {
        done,
        after,
        rows_read,
        table_rows,
    };
    let (mut dest, _) = open_three(server, schema).await;
    read_of(&mut dest, 0, key(2), (2, 2), a_rows(&[(1, 5), (2, -1)])).await;
    dest.flush().await.unwrap();
    assert_eq!(
        status_of(server, schema),
        status(&[
            ("a_all", "filling", 2),
            ("a_doubled", "filling", 2),
            ("b_all", "waiting", 0)
        ])
    );
    drop(dest);

    let (mut dest, opened) = open_three(server, schema).await;
    assert_eq!(opened, opened_at(0, Some(key(2)), 2, 2));
    read_of(&mut dest, 0, key(3), (3, 3), a_rows(&[(3, 7)])).await;
    // nothing flushed the last read: the end of the table does
    dest.table_filled(0).await.unwrap();
    assert_eq!(
        status_of(server, schema),
        status(&[
            ("a_all", "catching up", 3),
            ("a_doubled", "catching up", 3),
            ("b_all", "filling", 0)
        ])
    );
    assert_eq!(
        fills(server, schema),
        [
            r#"public.a: 3 rows, after {"id": 3}, filled"#,
            "public.b: 0 rows"
        ]
    );
    drop(dest);

    // between the tables
    let (mut dest, opened) = open_three(server, schema).await;
    assert_eq!(opened, opened_at(1, None, 3, 0));
    read_of(&mut dest, 1, b_key(1), (4, 1), b_rows(&[1])).await;
    dest.flush().await.unwrap();
    drop(dest);

    let (mut dest, opened) = open_three(server, schema).await;
    assert_eq!(opened, opened_at(1, Some(b_key(1)), 4, 1));
    read_of(&mut dest, 1, b_key(2), (5, 2), b_rows(&[2])).await;
    dest.table_filled(1).await.unwrap();
    let all_catching_up = status(&[
        ("a_all", "catching up", 3),
        ("a_doubled", "catching up", 3),
        ("b_all", "catching up", 2),
    ]);
    assert_eq!(status_of(server, schema), all_catching_up);
    assert_eq!(progress_of(server, schema).phase, "filling");
    drop(dest);

    // after the last one: nothing is left to read, and the end is to be recorded
    let (mut dest, opened) = open_three(server, schema).await;
    assert_eq!(opened, opened_at(2, None, 5, 0));
    dest.fill_end(pos("0/2000")).await.unwrap();
    assert_eq!(status_of(server, schema), all_catching_up);
    assert_eq!(progress_of(server, schema).phase, "catching up");
    drop(dest);

    let (_dest, opened) = open_three(server, schema).await;
    let fill_end = pos("0/2000");
    let position = None;
    assert_eq!(opened, Opened::CatchingUp { fill_end, position });
    assert_eq!(three_contents(server, schema, false), FILLED);
}

/// How many of the three copies have their names, and the phases that the
/// progress row and the models' rows have, all at one moment.
fn live_and_phases(client: &mut ::postgres::Client, schema: &str) -> (i64, String, String) {
    let row = client
        .query_one(
            &format!(
                "select (select count(*) from pg_class c \
                           join pg_namespace n on n.oid = c.relnamespace \
                          where n.nspname = $1 and c.relname::text = any($2)), \
                        (select phase from {schema}._slip_stream_progress), \
                        (select string_agg(distinct phase, ', ') from {schema}._slip_stream_models)"
            ),
            &[&schema, &NAMES.map(String::from).to_vec()],
        )
        .unwrap();
    (row.get(0), row.get(1), row.get(2))
}

/// A query on the last hidden copy holds up its rename, after the others are
/// renamed and before the commit: nobody sees them until all three are there.
#[tokio::test(flavor = "multi_thread")]
async fn all_copies_go_live_in_one_commit() {
    let server = shared();
    let schema = "apply_one_commit";
    let (mut dest, _) = open_three(server, schema).await;
    fill_three(&mut dest).await;
    dest.fill_end(pos("0/2000")).await.unwrap();
    // short of the fill's end, nothing takes its name
    dest.progress(pos("0/1fff")).await.unwrap();
    dest.flush().await.unwrap();

    let mut reader = blocking(|| server.admin_db("slip_dest"));
    let last = hidden(schema, "b_all");
    blocking(|| {
        reader
            .batch_execute(&format!("begin; select * from {last}"))
            .unwrap();
    });
    let watcher = thread::spawn(move || {
        let mut client = server.admin_db("slip_dest");
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut seen = BTreeSet::new();
        let mut held = false;
        loop {
            assert!(Instant::now() < deadline, "{seen:?}");
            let state = live_and_phases(&mut client, schema);
            let live = state.0;
            seen.insert(state);
            if live > 0 {
                break (held, seen);
            }
            let waits: bool = client
                .query_one(
                    "select exists (select 1 from pg_locks where not granted \
                     and relation = to_regclass($1) and mode = 'AccessExclusiveLock')",
                    &[&last],
                )
                .unwrap()
                .get(0);
            if waits && !held {
                held = true;
                for _ in 0..20 {
                    seen.insert(live_and_phases(&mut client, schema));
                    thread::sleep(Duration::from_millis(5));
                }
                reader.batch_execute("commit").unwrap();
            }
        }
    });
    dest.progress(pos("0/2000")).await.unwrap();
    dest.flush().await.unwrap();
    let (held, seen) = blocking(|| watcher.join().unwrap());
    assert!(held, "the rename never waited for the reader");
    let state = |live, phase: &str| (live, phase.to_string(), phase.to_string());
    assert_eq!(
        seen,
        BTreeSet::from([state(0, "catching up"), state(3, "current")])
    );
    for model in NAMES {
        assert!(!exists(server, &hidden(schema, model)), "{model}");
    }
    assert_eq!(three_contents(server, schema, true), FILLED);
    drop(dest);
    let (_dest, opened) = open_three(server, schema).await;
    assert_eq!(opened, current_at("0/2000"));
}

#[tokio::test(flavor = "multi_thread")]
async fn one_transaction_reaches_every_copy_at_once() {
    let server = shared();
    let schema = "apply_together";
    let mut dest = three_live(server, schema).await;
    let done = Arc::new(AtomicBool::new(false));
    let (looked, first_look) = mpsc::channel();
    let watcher = {
        let done = done.clone();
        thread::spawn(move || {
            let mut client = server.admin_db("slip_dest");
            let counts = format!(
                "select (select count(*) from {schema}.a_all), \
                 (select count(*) from {schema}.a_doubled), (select count(*) from {schema}.b_all)"
            );
            let mut seen = BTreeSet::new();
            loop {
                // read first, so that the last look comes after the flush
                let last = done.load(Ordering::SeqCst);
                let row = client.query_one(&counts, &[]).unwrap();
                seen.insert([0, 1, 2].map(|i| row.get::<_, i64>(i)));
                // only the first is waited for
                let _ = looked.send(());
                if last {
                    return seen;
                }
            }
        })
    };
    let plan = three();
    let gone: &[ValueRef<'_>] = &[ValueRef::Text("eu"), ValueRef::Null, ValueRef::Int(1)];
    let changes = [
        a_rows(&[(4, 1), (5, 0), (6, 2)]),
        writes(&plan, 1, &[(Op::Delete, gone)]),
        // 1 leaves the filter, and 2 enters it
        a_rows(&[(1, -5), (2, 9)]),
        b_rows(&[7, 8]),
    ];
    for (model, batch) in changes.iter().flatten() {
        dest.changes(*model, batch).await.unwrap();
        thread::sleep(Duration::from_millis(5));
    }
    dest.commit(pos("0/3000"), SystemTime::now()).await.unwrap();
    assert_eq!(three_contents(server, schema, true), FILLED);
    // so that the watcher has seen the copies as they were
    blocking(|| first_look.recv().unwrap());
    dest.flush().await.unwrap();
    done.store(true, Ordering::SeqCst);
    let seen = blocking(|| watcher.join().unwrap());
    assert_eq!(seen, BTreeSet::from([[3, 2, 2], [6, 4, 3]]));
    assert_eq!(
        three_contents(server, schema, true),
        [
            &[
                "(1,-5,x)", "(2,9,x)", "(3,7,x)", "(4,1,x)", "(5,0,x)", "(6,2,x)"
            ][..],
            &["(14,3)", "(18,2)", "(2,4)", "(4,6)"][..],
            &["(1.50,2,eu)", "(1.50,7,eu)", "(1.50,8,eu)"][..],
        ]
    );
    assert_eq!(progress_of(server, schema).position, Some(pos("0/3000")));
    // the rows read stay what the fill read
    assert_eq!(
        status_of(server, schema),
        status(&[
            ("a_all", "current", 3),
            ("a_doubled", "current", 3),
            ("b_all", "current", 2)
        ])
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_truncate_empties_only_the_models_it_is_sent_for() {
    let server = shared();
    let schema = "apply_truncate_some";
    let (mut dest, _) = open_three(server, schema).await;
    fill_three(&mut dest).await;
    dest.fill_end(pos("0/2000")).await.unwrap();
    // while the copies are hidden
    dest.truncate(2).await.unwrap();
    dest.commit(pos("0/1800"), SystemTime::now()).await.unwrap();
    dest.flush().await.unwrap();
    let [all, doubled, _] = FILLED;
    let empty: &[&str] = &[];
    assert_eq!(three_contents(server, schema, false), [all, doubled, empty]);

    dest.truncate(0).await.unwrap();
    dest.truncate(1).await.unwrap();
    for (model, batch) in a_rows(&[(9, 1)]).iter().chain(&b_rows(&[3])) {
        dest.changes(*model, batch).await.unwrap();
    }
    dest.commit(pos("0/2500"), SystemTime::now()).await.unwrap();
    dest.flush().await.unwrap();
    assert_eq!(
        three_contents(server, schema, true),
        [&["(9,1,x)"], &["(2,9)"], &["(1.50,3,eu)"]]
    );
    // and once they are live
    dest.truncate(1).await.unwrap();
    dest.commit(pos("0/3000"), SystemTime::now()).await.unwrap();
    dest.flush().await.unwrap();
    assert_eq!(
        three_contents(server, schema, true),
        [&["(9,1,x)"][..], empty, &["(1.50,3,eu)"][..]]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn edited_added_and_removed_models_are_d20() {
    let server = shared();
    let schema = "apply_d20";
    drop(three_live(server, schema).await);
    let tables = || vec![table_a(), table_b()];
    let changed = plan_over(
        tables(),
        &[
            ("a_all", "select id, note from a"),
            ("a_new", "select id from a"),
            MODELS[2],
        ],
    );
    // the steps drop the copies that are there, not the ones asked for now
    let text = refused(server, schema, &changed).await;
    assert_eq!(
        text,
        format!(
            "the models are not the ones the copies in schema apply_d20 were made from:\n  edited: a_all\n  added: a_new\n  removed: a_doubled\n  Put the model files back as they were, or start over.{}",
            steps(schema, &NAMES)
        )
    );
    assert_eq!(three_contents(server, schema, true), FILLED);

    // comments, spacing, and the case of keywords are not an edit
    let reworded = plan_over(
        tables(),
        &[
            ("a_all", "SELECT *\nFROM public.a; -- all of it"),
            MODELS[1],
            ("b_all", "select total,id,region from b"),
        ],
    );
    let mut dest = connect_with(fixture(server, schema), &reworded).await;
    let opened = open_for(&mut dest, &reworded).await.unwrap();
    assert_eq!(opened, current_at("0/2000"));
}

/// A column that a model only filters by leaves no trace in its copy.
#[tokio::test(flavor = "multi_thread")]
async fn a_changed_table_is_d21() {
    let server = shared();
    let schema = "apply_d21";
    let models = [("a_ids", "select id from a where n > 0")];
    type Change = fn(&mut SourceTable);
    let plan = |change: Change| {
        let mut table = table_a();
        change(&mut table);
        plan_over(vec![table], &models)
    };
    let before = plan(|_| {});
    let mut dest = connect_with(fixture(server, schema), &before).await;
    open_for(&mut dest, &before).await.unwrap();
    drop(dest);

    let changes: [(Change, &str); 3] = [
        (
            |table| table.columns[1].spec = hinted("n", ValueKind::Int64, "bigint"),
            "column `n` was integer and is now bigint",
        ),
        (
            // `n` was dropped, and a new column took its name
            |table| table.columns[1].id = 4,
            "column `n` was replaced by another column of that name",
        ),
        (|table| table.id = 777, "it was dropped and created again"),
    ];
    for (change, difference) in changes {
        assert_eq!(
            refused(server, schema, &plan(change)).await,
            format!(
                "public.a changed on the source since the copies were made: {difference}. The copies may hold rows that no longer match.{}",
                steps(schema, &["a_ids"])
            )
        );
    }

    // a column no model reads may change
    let unread = plan(|table| table.columns[2].id = 9);
    let mut dest = connect_with(fixture(server, schema), &unread).await;
    let opened = open_for(&mut dest, &unread).await.unwrap();
    assert_eq!(opened, filling(None, 0));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_format_2_schema_is_d19() {
    let server = shared();
    // as slice 1.4 made them, for table public.old
    run_sql(
        server,
        r#"create schema apply_d19_2;
           create table apply_d19_2.old (id bigint, constraint old_pkey primary key (id));
           create table apply_d19_2._slip_stream_progress (version integer not null, source jsonb not null,
             source_timeline bigint not null, slot_start pg_lsn not null, position pg_lsn,
             last_commit_at timestamptz, phase text not null, rows_copied bigint not null,
             fill_after jsonb, fill_end pg_lsn);
           create table apply_d19_2._slip_stream_confirmed (position pg_lsn primary key, recorded_at timestamptz not null);
           insert into apply_d19_2._slip_stream_progress values
             (2, '{"system_id": "1", "database": "slip", "table": "public.old", "slot": "s"}', 1,
              '0/1000', '0/2000', now(), 'current', 3, '{"id": 3}', '0/1800')"#,
    );
    // the steps drop the copy that is there
    let text = refused(server, "apply_d19_2", &three()).await;
    assert_eq!(
        text,
        format!(
            "apply_d19_2._slip_stream_progress was written by an earlier slip-stream (format version 2), which copied one table and recorded no models, so slip-stream cannot tell what its copy should hold.{}",
            earlier_steps("apply_d19_2", &["old"])
        )
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_format_3_schema_is_d19() {
    let server = shared();
    let schema = "apply_d19_3";
    drop(three_live(server, schema).await);
    // as slice 1.6 left them, as far as slip-stream looks
    run_sql(
        server,
        &format!(
            "drop table {schema}._slip_stream_types; update {schema}._slip_stream_progress set version = 3; {}",
            confirmed_table(schema)
        ),
    );
    let text = refused(server, schema, &three()).await;
    assert_eq!(
        text,
        format!(
            "{schema}._slip_stream_progress was written by an earlier slip-stream (format version 3), which kept enums, domains, and other types of the source's own as text, so its columns do not have the types they should.{}",
            earlier_steps(schema, &NAMES)
        )
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_format_4_schema_is_d19() {
    let server = shared();
    let schema = "apply_d19_4";
    drop(three_live(server, schema).await);
    // as slice 1.7 left them
    let progress = format!("{schema}._slip_stream_progress");
    run_sql(
        server,
        &format!(
            "alter table {progress} drop column pairing_id,
               add column source_timeline bigint not null default 1,
               add column slot_start pg_lsn not null default '0/1000',
               alter column position type pg_lsn using '0/2000',
               alter column fill_end type pg_lsn using '0/2000';
             update {progress} set version = 4; {}",
            confirmed_table(schema)
        ),
    );
    let text = refused(server, schema, &three()).await;
    assert_eq!(
        text,
        format!(
            "{progress} was written by an earlier slip-stream (format version 4), which kept no state file, so slip-stream does not know how to go on from its copies.{}",
            earlier_steps(schema, &NAMES)
        )
    );
}

/// Each change to the schema or the plan makes one more check fail, the last
/// one first: what is reported is always the earliest.
#[tokio::test(flavor = "multi_thread")]
async fn the_checks_on_a_restart_come_in_order() {
    let server = shared();
    let schema = "apply_order";
    drop(three_live(server, schema).await);
    let same = three();
    let steps = steps(schema, &NAMES);

    run_sql(
        server,
        &format!("alter table {schema}.b_all alter column id type bigint"),
    );
    assert_eq!(
        refused(server, schema, &same).await,
        format!(
            "the copy {schema}.b_all does not match model b_all: column id is bigint in the copy but integer in the model.{steps}"
        )
    );

    run_sql(server, &format!("drop table {schema}.a_doubled"));
    assert_eq!(
        refused(server, schema, &same).await,
        format!(
            "schema {schema} has _slip_stream_progress, but the copy {schema}.a_doubled is gone: someone dropped it.{steps}"
        )
    );

    let mut table = table_b();
    table.id = 777;
    let recreated = plan_over(vec![table_a(), table.clone()], &MODELS);
    let text = refused(server, schema, &recreated).await;
    assert!(
        text.starts_with("public.b changed on the source since the copies were made: it was"),
        "{text}"
    );

    let edited = [MODELS[0], MODELS[1], ("b_all", "select id, region from b")];
    let edited = plan_over(vec![table_a(), table], &edited);
    let text = refused(server, schema, &edited).await;
    assert!(
        text.contains(" were made from:\n  edited: b_all\n"),
        "{text}"
    );

    run_sql(
        server,
        &format!("update {schema}._slip_stream_progress set version = 2"),
    );
    let text = refused(server, schema, &edited).await;
    assert!(text.contains(" (format version 2), "), "{text}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bookkeeping_table_that_is_gone_or_changed_is_told() {
    let server = shared();
    let gone = |schema: &str, table: &str| {
        format!(
            "schema {schema} has _slip_stream_progress, but {schema}.{table} is gone: someone dropped it.{}",
            steps(schema, &NAMES)
        )
    };
    for (schema, table) in [
        ("apply_no_tables", "_slip_stream_tables"),
        ("apply_no_models", "_slip_stream_models"),
        ("apply_no_types", "_slip_stream_types"),
    ] {
        drop(open_three(server, schema).await);
        run_sql(server, &format!("drop table {schema}.{table}"));
        let text = refused(server, schema, &three()).await;
        assert_eq!(text, gone(schema, table));
    }

    // without its row, a table's changes would go unnoticed
    let schema = "apply_no_row";
    drop(open_three(server, schema).await);
    for (sql, detail) in [
        (
            "update {} set key = '7' where source_table = 'public.a'",
            "the key of public.a cannot be read",
        ),
        (
            "delete from {} where source_table = 'public.a'",
            "it has no row for public.a",
        ),
    ] {
        let table = format!("{schema}._slip_stream_tables");
        run_sql(server, &sql.replace("{}", &table));
        assert_eq!(
            refused(server, schema, &three()).await,
            format!(
                "{table} does not hold the rows slip-stream wrote: {detail}.{}",
                steps(schema, &NAMES)
            )
        );
    }
}

/// Without their quotes, `"a.b".c` and `a."b.c"` would share a name, and so a
/// row of `_slip_stream_tables`.
#[tokio::test(flavor = "multi_thread")]
async fn tables_whose_names_need_their_quotes_keep_their_own_rows() {
    let server = shared();
    let schema = "apply_quoted_tables";
    let named = |schema: &str, name: &str| TableShape {
        table: TableName {
            schema: schema.into(),
            name: name.into(),
        },
        ..shape()
    };
    let plan = plan_over(
        vec![
            source_table(1, &named("a", "b.c")),
            source_table(2, &named("a.b", "c")),
        ],
        &[
            ("one", r#"select id from a."b.c""#),
            ("two", r#"select id from "a.b".c"#),
        ],
    );
    let mut dest = connect_with(fixture(server, schema), &plan).await;
    open_for(&mut dest, &plan).await.unwrap();
    let after = RowKey(vec![KeyValue::Int(5)]);
    for (table, rows_read, table_rows) in [(0, 2, 2), (1, 3, 1)] {
        let read = FillRows {
            table,
            after: &after,
            rows_read,
            table_rows,
            writes: &[],
        };
        dest.fill_rows(&read).await.unwrap();
        if table == 0 {
            dest.table_filled(table).await.unwrap();
        }
    }
    dest.flush().await.unwrap();
    drop(dest);

    let recorded = |query: &str| -> Vec<String> {
        let query = query.replace("{s}", schema);
        let rows = blocking(|| server.admin_db("slip_dest").query(&query, &[]).unwrap());
        rows.iter().map(|row| row.get(0)).collect()
    };
    assert_eq!(
        recorded(
            "select format('%s %s %s', source_table, rows_read, filled) \
             from {s}._slip_stream_tables order by table_id"
        ),
        [r#"a."b.c" 2 t"#, r#""a.b".c 1 f"#]
    );
    assert_eq!(
        recorded(
            "select format('%s %s %s', model, source_table, phase) \
             from {s}._slip_stream_models order by model"
        ),
        [r#"one a."b.c" catching up"#, r#"two "a.b".c filling"#]
    );
    let mut dest = connect_with(fixture(server, schema), &plan).await;
    let opened = open_for(&mut dest, &plan).await.unwrap();
    assert_eq!(
        opened,
        Opened::Filling {
            done: 1,
            after: Some(after),
            rows_read: 3,
            table_rows: 1,
        }
    );
}
