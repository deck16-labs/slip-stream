//! The Postgres destination's copies and its writes, driving `PostgresDest`
//! directly against the throwaway server: database `slip_dest`, one schema
//! per test.

mod support;

use std::collections::BTreeSet;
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
use slip_stream::dest::{
    ColumnRefused, CopyField, CopyShape, Destination, Found, OpenError, Opening, Reached, Standing,
};
use slip_stream::pairing::PairingId;
use slip_stream::position::Position;
use slip_stream::source::StreamNames;
use slip_stream::source::postgres::lsn;
use slip_stream::start_over::StartsOver;
use slip_stream::types::{TypeName, TypeTree};
use support::copy::{Progress, Rows, copy_rows, hidden, progress};
use support::pg::PgServer;
use support::stream::{StreamFixture, dest_url};
use support::*;

const COLUMNS: &str = "id, note, amount";

/// The tables slip-stream keeps beside the copies.
const OWN: [&str; 3] = [
    "_slip_stream_progress",
    "_slip_stream_copies",
    "_slip_stream_types",
];

/// The destination's part of the steps for a schema that holds these copies, as
/// `refused` shows it.
fn steps(schema: &str, copies: &[&str]) -> String {
    steps_with(schema, copies, &OWN)
}

/// The same for a schema that holds these tables beside them.
fn steps_with(schema: &str, copies: &[&str], tables: &[&str]) -> String {
    let copies = copies
        .iter()
        .flat_map(|copy| [format!("{schema}.{copy}"), hidden(schema, copy)]);
    let tables = tables.iter().map(|table| format!("{schema}.{table}"));
    let drops: Vec<String> = copies.chain(tables).collect();
    format!(
        "\n  then in the destination:\n    DROP TABLE IF EXISTS {};",
        drops.join(", ")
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
    lsn::parse(text).unwrap()
}

/// The table that a batch says it is of. The destination does not look.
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

/// A copy with these columns, whose types are Postgres's own.
fn copy_of(name: &str, columns: &[ColumnSpec], key: &[usize]) -> CopyShape {
    let field = |spec: &ColumnSpec| CopyField {
        spec: spec.clone(),
        own_type: None,
        type_name: spec.source_type.as_ref().unwrap().name.clone(),
    };
    CopyShape {
        name: name.into(),
        columns: columns.iter().map(field).collect(),
        key: key.to_vec(),
    }
}

/// One copy, `t`.
fn copies() -> Vec<CopyShape> {
    vec![copy_of("t", &columns(), &[0])]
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
    connect_with(fixture(server, schema), &copies()).await
}

/// `PostgresDest::connect` with the destination `fixture` names, for `copies`.
async fn connect_with(fixture: StreamFixture, copies: &[CopyShape]) -> PostgresDest {
    let names: Vec<String> = copies.iter().map(|copy| copy.name.clone()).collect();
    let pipeline = fixture.load().unwrap();
    let DestinationKind::Postgres(config) = pipeline.destination.kind else {
        panic!("not a postgres destination");
    };
    // a dropped session's advisory lock is released a moment after the drop
    let mut tries = 0;
    loop {
        match PostgresDest::connect(&config, &names).await {
            Ok(dest) => return dest,
            Err(DestError::Locked { .. }) if tries < 200 => {
                tries += 1;
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            Err(error) => panic!("{error}"),
        }
    }
}

/// Opens `dest` for `copies` as a start does, with the state at `standing`, and gives what
/// `check` found.
async fn open_for(
    dest: &mut PostgresDest,
    copies: &[CopyShape],
    standing: Standing,
) -> Result<Reached, DestError> {
    let found = dest.look().await?;
    assert_eq!(found.is_none(), standing == Standing::New);
    if let Some(found) = found {
        assert_eq!(found.pairing?, pairing());
        // jsonb has its own order
        assert_eq!(names().difference(&found.names), None);
        assert_eq!(found.names.0.len(), names().0.len());
    }
    let opening = Opening {
        pairing: pairing(),
        names: &names(),
        copies,
        standing,
    };
    let reached = match dest.check(&opening).await {
        Ok(reached) => reached,
        Err(OpenError::Other(error)) => return Err(error),
        Err(OpenError::Column(refused)) => panic!("{refused:?}"),
    };
    dest.open(&opening).await?;
    Ok(reached)
}

async fn open(server: &PgServer, schema: &str, standing: Standing) -> (PostgresDest, Reached) {
    let mut dest = connect(server, schema).await;
    let reached = open_for(&mut dest, &copies(), standing).await.unwrap();
    (dest, reached)
}

/// The fill has ended with this flush, at `end`, and nothing after it is saved.
fn filled(flush: u64, end: &str) -> Standing {
    Standing::Filled {
        flush,
        fill_end: pos(end),
        saved: pos("0/10"),
    }
}

fn reached(position: Option<&str>, flush: u64) -> Reached {
    Reached {
        position: position.map(pos),
        flush: Some(flush),
    }
}

/// Ends the fill of new copies at `at`, with flush 1, and makes them live there.
async fn make_live(dest: &mut PostgresDest, at: &str) {
    dest.fill_end(1, pos(at)).await.unwrap();
    dest.progress(pos(at)).await.unwrap();
    assert_eq!(dest.flush().await.unwrap(), Some(pos(at)));
}

/// A new, empty copy that is live at 0/1000.
async fn live(server: &PgServer, schema: &str) -> PostgresDest {
    let (mut dest, found) = open(server, schema, Standing::New).await;
    assert_eq!(found, Reached::default());
    make_live(&mut dest, "0/1000").await;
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
    let (_dest, found) = open(server, "apply_new", Standing::New).await;
    assert_eq!(found, Reached::default());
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
                 live, fill_flush from apply_new._slip_stream_progress",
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
        assert!(!row.get::<_, bool>(5));
        assert_eq!(row.get::<_, i64>(6), 0);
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
                "_slip_stream_copies",
                "_slip_stream_progress",
                "_slip_stream_types"
            ]
        );
    });
}

/// The first copy asks it for hours before the first row is written.
#[tokio::test(flavor = "multi_thread")]
async fn an_open_destination_can_still_be_asked() {
    let server = shared();
    let schema = "apply_asked";
    let mut dest = connect(server, schema).await;
    assert!(dest.look().await.unwrap().is_none());
    open_for(&mut dest, &copies(), Standing::New).await.unwrap();
    let found = dest.look().await.unwrap().expect("it has made its copies");
    assert_eq!(found.pairing.unwrap(), pairing());
    assert_eq!(names().difference(&found.names), None);

    let pid: i32 = dest
        .client()
        .query_one("select pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    let end = "select pg_terminate_backend($1, 10000)";
    let ended: bool = blocking(|| server.admin().query_one(end, &[&pid]).unwrap().get(0));
    assert!(ended);
    let error = dest.look().await.unwrap_err().to_string();
    // why it failed depends on whether the server's last message has arrived
    let place = format!(
        "the destination {} failed while reading the copy's progress: ",
        dest.endpoint()
    );
    assert!(error.starts_with(&place), "{error}");
}

/// It hangs, here for a lock. The engine does nothing else while it asks, so that must end.
#[tokio::test(flavor = "multi_thread")]
async fn a_destination_that_gives_no_answer_is_given_up() {
    let server = shared();
    let schema = "apply_silent";
    let limit = Duration::from_secs(1);
    let mut dest = connect(server, schema).await.answer_within(limit);
    open_for(&mut dest, &copies(), Standing::New).await.unwrap();
    let table = format!("{schema}._slip_stream_progress");
    let mut holder = blocking(|| server.admin_db("slip_dest"));
    let lock = format!("begin; lock table {table} in access exclusive mode");
    blocking(|| holder.batch_execute(&lock).unwrap());

    let started = Instant::now();
    let looked = tokio::time::timeout(Duration::from_secs(20), dest.look()).await;
    let took = started.elapsed();
    let error = looked.map(|found| found.err());
    let text = match &error {
        Ok(Some(error)) => error.to_string(),
        _ => String::new(),
    };
    // Lets go of the session before anything can fail: it must not end in async code.
    let (holding, found) = blocking(move || {
        let row = holder.query_one("select pg_backend_pid()", &[]).unwrap();
        let query = text.lines().nth(1).unwrap_or_default();
        let found = server.admin_db("slip_dest").query(query, &[]).unwrap();
        let granted = found.iter().filter(|row| row.get("granted"));
        let granted: Vec<i32> = granted.map(|row| row.get("pid")).collect();
        holder.batch_execute("commit").unwrap();
        (row.get::<_, i32>(0), granted)
    });

    let error = error.expect("`look` gave up").expect("it had no answer");
    assert!(took >= limit, "took {took:?}");
    assert!(!error.starts_over());
    assert_eq!(
        error.to_string(),
        format!(
            "the destination {} gave no answer within 1 s. Its server hangs or cannot be reached, or another session holds a lock on {table}, as VACUUM FULL and LOCK TABLE do. See that the server takes a connection from this machine. To see which session has a lock and what it runs, in the destination:\n  SELECT a.pid, a.application_name, a.state, a.wait_event, l.mode, l.granted, a.query FROM pg_catalog.pg_locks l JOIN pg_catalog.pg_stat_activity a USING (pid) WHERE l.relation = '{table}'::regclass;\nStart slip-stream again once that is over: it goes on where it was.",
            dest.endpoint()
        )
    );
    // the query names the session that has the lock
    assert_eq!(found, [holding]);
    assert!(dest.look().await.unwrap().is_some());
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
        let dest = connect_with(f, &copies()).await;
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
    let mut dest = live(server, "apply_visible").await;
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
            live: true,
            fill_flush: 1,
        }
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn applying_the_same_changes_twice_leaves_the_same_copy() {
    let server = shared();
    let mut dest = live(server, "apply_twice").await;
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
    let mut dest = live(server, schema).await;
    transaction(&mut dest, &[up(1, "a")], "0/2000").await;
    assert_eq!(dest.flush().await.unwrap(), Some(pos("0/2000")));
    // with nothing new
    assert_eq!(dest.flush().await.unwrap(), Some(pos("0/2000")));
    let before = progress_of(server, schema);
    drop(dest);

    let (mut dest, found) = open(server, schema, filled(1, "0/1000")).await;
    assert_eq!(found, reached(Some("0/2000"), 1));
    assert_eq!(dest.flush().await.unwrap(), Some(pos("0/2000")));
    assert_eq!(progress_of(server, schema), before);
}

#[tokio::test(flavor = "multi_thread")]
async fn discard_rolls_back_everything_since_the_last_flush() {
    let server = shared();
    let schema = "apply_discard";
    let mut dest = live(server, schema).await;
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
    let mut dest = live(server, schema).await;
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
    let mut dest = live(server, schema).await;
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
    let copies = [copy_of("t", &cols, &[0, 1])];
    let mut dest = connect_with(fixture(server, schema), &copies).await;
    open_for(&mut dest, &copies, Standing::New).await.unwrap();
    make_live(&mut dest, "0/1000").await;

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

/// What the state may say it has is what survives here: the rows of a flush and its number,
/// or neither.
#[tokio::test(flavor = "multi_thread")]
async fn rows_and_their_number_are_durable_together() {
    let server = shared();
    let schema = "apply_fill";
    let (mut dest, _) = open(server, schema, Standing::New).await;
    assert!(!exists(server, "apply_fill.t"));
    let row = |fill_flush| Progress {
        position: None,
        last_commit_at: None,
        live: false,
        fill_flush,
    };
    // two reads, one flush
    dest.fill_rows(&[(0, batch(&[up(1, "a")]))]).await.unwrap();
    dest.fill_rows(&[(0, batch(&[up(2, "b")]))]).await.unwrap();
    assert_eq!(hidden_ids(server, schema), Vec::<String>::new());
    assert_eq!(progress_of(server, schema), row(0));
    dest.fill_flush(1).await.unwrap();
    assert_eq!(hidden_ids(server, schema), ["1", "2"]);
    assert_eq!(progress_of(server, schema), row(1));
    // a crash can come between two commits, so one transaction wrote them all
    let transactions: i64 = blocking(|| {
        let query = format!(
            "select count(distinct xmin::text) from (select xmin from {} \
             union all select xmin from {schema}._slip_stream_progress) written",
            hidden(schema, "t")
        );
        let mut client = server.admin_db("slip_dest");
        client.query_one(&query, &[]).unwrap().get(0)
    });
    assert_eq!(transactions, 1);

    // what is not flushed is lost with the run, and no number tells of it
    dest.fill_rows(&[(0, batch(&[up(3, "c")]))]).await.unwrap();
    drop(dest);
    let (mut dest, found) = open(server, schema, Standing::Filling { flush: 1 }).await;
    assert_eq!(found, reached(None, 1));
    assert_eq!(hidden_ids(server, schema), ["1", "2"]);

    // also a table without rows is a flush, and the fill's end is one
    dest.fill_flush(2).await.unwrap();
    assert_eq!(progress_of(server, schema), row(2));
    dest.fill_rows(&[(0, batch(&[up(3, "c")]))]).await.unwrap();
    dest.fill_end(3, pos("0/2000")).await.unwrap();
    assert_eq!(hidden_ids(server, schema), ["1", "2", "3"]);
    assert_eq!(progress_of(server, schema), row(3));
}

/// A run died after flushes that the state did not get. The next one reads on from the
/// state's, and so gives those rows again, as they are by then.
#[tokio::test(flavor = "multi_thread")]
async fn rows_past_the_states_number_are_written_again() {
    let server = shared();
    let schema = "apply_again";
    let (mut dest, _) = open(server, schema, Standing::New).await;
    dest.fill_rows(&[(0, batch(&[up(1, "a"), up(2, "b")]))])
        .await
        .unwrap();
    dest.fill_flush(1).await.unwrap();
    dest.fill_rows(&[(0, batch(&[up(3, "c"), up(4, "d")]))])
        .await
        .unwrap();
    dest.fill_flush(2).await.unwrap();
    drop(dest);

    let (mut dest, found) = open(server, schema, Standing::Filling { flush: 1 }).await;
    assert_eq!(found, reached(None, 2));
    // row 3 is another one now, and row 4 is gone
    dest.fill_rows(&[(0, batch(&[up(3, "changed"), up(5, "e")]))])
        .await
        .unwrap();
    dest.fill_flush(3).await.unwrap();
    dest.fill_end(4, pos("0/2000")).await.unwrap();
    drop(dest);

    // the same for the fill's end
    let (mut dest, found) = open(server, schema, Standing::Filling { flush: 3 }).await;
    assert_eq!(found, reached(None, 4));
    dest.fill_end(5, pos("0/2100")).await.unwrap();
    // the delete of row 4 comes with the stream, which starts before the fill did
    transaction(&mut dest, &[del(4)], "0/2050").await;
    dest.flush().await.unwrap();
    assert!(!exists(server, "apply_again.t"));
    dest.progress(pos("0/2100")).await.unwrap();
    dest.flush().await.unwrap();
    let rows = rows(server, schema);
    let notes: Vec<(&str, &str)> = rows
        .iter()
        .map(|(id, row)| (id.as_str(), row[1].as_deref().unwrap()))
        .collect();
    assert_eq!(
        notes,
        [("1", "a"), ("2", "b"), ("3", "changed"), ("5", "e")]
    );
    assert_eq!(progress_of(server, schema).fill_flush, 5);
}

/// For copies that this run made, which were not there when it connected.
#[tokio::test(flavor = "multi_thread")]
async fn starting_over_names_every_table() {
    let server = shared();
    let (dest, _) = open(server, "apply_steps", Standing::New).await;
    let steps = steps("apply_steps", &["t"]);
    assert_eq!(format!("\n  then {}", dest.start_over()), steps);
}

/// The steps name what the schema holds as soon as slip-stream has connected,
/// whatever copies it is for.
#[tokio::test(flavor = "multi_thread")]
async fn connecting_reads_what_the_steps_drop() {
    let server = shared();
    let schema = "apply_held";
    drop(open(server, schema, Standing::New).await);
    run_sql(
        server,
        &format!(
            "insert into {schema}._slip_stream_types values ('status', 'public.status', '{{}}')"
        ),
    );
    let other = [copy_of("renamed", &columns(), &[0])];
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
    let (mut dest, _) = open(server, schema, Standing::New).await;
    let rows = batch(&[up(1, "a"), up(2, "b"), up(3, "c")]);
    dest.fill_rows(&[(0, rows)]).await.unwrap();
    dest.fill_end(1, pos("0/2000")).await.unwrap();
    drop(dest);

    // only the state knows where the fill ended
    let standing = filled(1, "0/2000");
    let (mut dest, found) = open(server, schema, standing).await;
    assert_eq!(found, reached(None, 1));
    transaction(&mut dest, &[up(4, "d")], "0/1500").await;
    dest.flush().await.unwrap();
    assert!(!exists(server, "apply_live.t"));
    assert_eq!(hidden_ids(server, schema), ["1", "2", "3", "4"]);
    assert!(!progress_of(server, schema).live);
    drop(dest);

    let (mut dest, found) = open(server, schema, standing).await;
    assert_eq!(found, reached(Some("0/1500"), 1));
    transaction(&mut dest, &[del(3)], "0/2500").await;
    assert!(!exists(server, "apply_live.t"));
    dest.flush().await.unwrap();
    assert!(!exists(server, &hidden(schema, "t")));
    assert_eq!(ids(server, schema), ["1", "2", "4"]);
    assert!(progress_of(server, schema).live);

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

    let (_dest, found) = open(server, schema, standing).await;
    assert_eq!(found, reached(Some("0/4000"), 1));
}

/// Copies side by side whose tables and keys would meet in one namespace, or
/// after Postgres cuts their names to 63 bytes.
#[tokio::test(flavor = "multi_thread")]
async fn copies_whose_names_collide_go_live_together() {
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
    let copies = names.map(|name| copy_of(name, &columns(), &[0]));
    let mut dest = connect_with(fixture(server, schema), &copies).await;
    open_for(&mut dest, &copies, Standing::New).await.unwrap();
    for name in names {
        assert!(
            exists(server, &format!("{schema}.\"{}\"", hidden_name(name))),
            "{name}"
        );
    }
    make_live(&mut dest, "0/1000").await;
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
    let text = refused(server, "apply_d19", &copies()).await;
    assert_eq!(
        text,
        format!(
            "apply_d19._slip_stream_progress was written by an earlier slip-stream (format version 1), which did not copy the rows the table already held, so the copy is missing every row that has not changed since its slot was made.{}",
            // what is there, and no more
            steps_with(
                "apply_d19",
                &["t"],
                &["_slip_stream_progress", "_slip_stream_confirmed"]
            )
        )
    );
}

/// The names decide what may be told of the rest, so they are read from any format. What
/// is wrong with the rest is told apart from that they cannot be read.
#[tokio::test(flavor = "multi_thread")]
async fn whose_copies_these_are_is_told_from_any_format() {
    let server = shared();
    let schema = "apply_whose";
    drop(open(server, schema, Standing::New).await);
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
               insert into {} (pairing_id, live, fill_flush) values ('', true, 1)";
    let found = look(row).await;
    assert_eq!(unnamed(found), wrong("its source is not a JSON object"));
}

// ---- several copies ----

const NAMES: [&str; 3] = ["a_all", "a_doubled", "b_all"];

/// `a_all (id bigint primary key, n integer, note text)`, `a_doubled (doubled integer,
/// a_id bigint primary key)`, and `b_all (total numeric(10,2), id integer, region text,
/// primary key (id, region))`.
fn three() -> [CopyShape; 3] {
    let bigint = |name: &str| hinted(name, ValueKind::Int64, "bigint");
    let integer = |name: &str| hinted(name, ValueKind::Int32, "integer");
    let text = |name: &str| hinted(name, ValueKind::Text, "text");
    [
        copy_of("a_all", &[bigint("id"), integer("n"), text("note")], &[0]),
        copy_of("a_doubled", &[integer("doubled"), bigint("a_id")], &[1]),
        copy_of(
            "b_all",
            &[
                hinted("total", ValueKind::Text, "numeric(10,2)"),
                integer("id"),
                text("region"),
            ],
            &[1, 2],
        ),
    ]
}

async fn open_three(
    server: &PgServer,
    schema: &str,
    standing: Standing,
) -> (PostgresDest, Reached) {
    let mut dest = connect_with(fixture(server, schema), &three()).await;
    let reached = open_for(&mut dest, &three(), standing).await.unwrap();
    (dest, reached)
}

/// What opening the schema for these copies is refused for, when it is live.
async fn refused(server: &PgServer, schema: &str, copies: &[CopyShape]) -> String {
    let mut dest = connect_with(fixture(server, schema), copies).await;
    let standing = filled(1, "0/2000");
    let error = open_for(&mut dest, copies, standing).await.unwrap_err();
    // the error's message and, if it starts over, the destination's part of the steps
    match error.starts_over() {
        true => format!("{error}\n  then {}", dest.start_over()),
        false => error.to_string(),
    }
}

/// Changes to a copy of `three`, each its operation and its values.
fn changes(copy: usize, rows: &[(Op, &[ValueRef<'_>])]) -> (usize, ChangeBatch) {
    let shape = &three()[copy];
    let columns: Vec<ColumnSpec> = shape.columns.iter().map(|c| c.spec.clone()).collect();
    let mut changes = ChangeBatchBuilder::new(&columns, &shape.key);
    for (op, values) in rows {
        changes.push(*op, values);
    }
    (copy, changes.finish(&table()))
}

/// What the rows of a table with these ids and `n` are in `a_all`, and, where `n` is
/// above 0, in `a_doubled`. A row that is not above 0 is deleted there.
fn a_rows(rows: &[(i64, i64)]) -> Vec<(usize, ChangeBatch)> {
    let mut writes = Vec::new();
    for &(id, n) in rows {
        let all = [ValueRef::Int(id), ValueRef::Int(n), ValueRef::Text("x")];
        writes.push(changes(0, &[(Op::Upsert, &all)]));
        let op = if n > 0 { Op::Upsert } else { Op::Delete };
        let doubled = [ValueRef::Int(n * 2), ValueRef::Int(id)];
        writes.push(changes(1, &[(op, &doubled)]));
    }
    writes
}

/// Rows of `b_all` in region `eu`.
fn b_rows(ids: &[i64]) -> Vec<(usize, ChangeBatch)> {
    let row = |&id: &i64| {
        let row = [
            ValueRef::Text("1.50"),
            ValueRef::Int(id),
            ValueRef::Text("eu"),
        ];
        changes(2, &[(Op::Upsert, &row)])
    };
    ids.iter().map(row).collect()
}

/// Fills the three copies with `a_rows` of (1, 5), (2, -1), and (3, 7), and `b_rows` of 1
/// and 2, and ends the fill at 0/2000 with flush 1.
async fn fill_three(dest: &mut PostgresDest) {
    let rows = [a_rows(&[(1, 5), (2, -1), (3, 7)]), b_rows(&[1, 2])];
    dest.fill_rows(&rows.concat()).await.unwrap();
    dest.fill_end(1, pos("0/2000")).await.unwrap();
}

/// New copies of the three, filled as by `fill_three`, and live at 0/2000.
async fn three_live(server: &PgServer, schema: &str) -> PostgresDest {
    let (mut dest, _) = open_three(server, schema, Standing::New).await;
    fill_three(&mut dest).await;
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
    NAMES.map(|copy| match live {
        true => contents(server, &format!("{schema}.{copy}")),
        false => contents(server, &hidden(schema, copy)),
    })
}

/// What `fill_three` leaves.
const FILLED: [&[&str]; 3] = [
    &["(1,5,x)", "(2,-1,x)", "(3,7,x)"],
    &["(10,1)", "(14,3)"],
    &["(1.50,1,eu)", "(1.50,2,eu)"],
];

#[tokio::test(flavor = "multi_thread")]
async fn each_copy_has_its_table() {
    let server = shared();
    let schema = "apply_three";
    let (_dest, found) = open_three(server, schema, Standing::New).await;
    assert_eq!(found, Reached::default());
    let copies = NAMES.map(|copy| {
        assert!(!exists(server, &format!("{schema}.{copy}")), "{copy}");
        let table = hidden(schema, copy);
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
    let recorded = contents(server, &format!("{schema}._slip_stream_copies"));
    assert_eq!(recorded, NAMES.map(|copy| format!("({copy})")));
}

/// How many of the three copies have their names, and whether the progress row says that
/// they are live, both at one moment.
fn live_copies(client: &mut ::postgres::Client, schema: &str) -> (i64, bool) {
    let row = client
        .query_one(
            &format!(
                "select (select count(*) from pg_class c \
                           join pg_namespace n on n.oid = c.relnamespace \
                          where n.nspname = $1 and c.relname::text = any($2)), \
                        (select live from {schema}._slip_stream_progress)"
            ),
            &[&schema, &NAMES.map(String::from).to_vec()],
        )
        .unwrap();
    (row.get(0), row.get(1))
}

/// A query on the last hidden copy holds up its rename, after the others are
/// renamed and before the commit: nobody sees them until all three are there.
#[tokio::test(flavor = "multi_thread")]
async fn all_copies_go_live_in_one_commit() {
    let server = shared();
    let schema = "apply_one_commit";
    let (mut dest, _) = open_three(server, schema, Standing::New).await;
    fill_three(&mut dest).await;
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
            let state = live_copies(&mut client, schema);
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
                    seen.insert(live_copies(&mut client, schema));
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
    assert_eq!(seen, BTreeSet::from([(0, false), (3, true)]));
    for copy in NAMES {
        assert!(!exists(server, &hidden(schema, copy)), "{copy}");
    }
    assert_eq!(three_contents(server, schema, true), FILLED);
    drop(dest);
    let (_dest, found) = open_three(server, schema, filled(1, "0/2000")).await;
    assert_eq!(found, reached(Some("0/2000"), 1));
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
    let gone = [ValueRef::Null, ValueRef::Int(1), ValueRef::Text("eu")];
    let changes = [
        a_rows(&[(4, 1), (5, 0), (6, 2)]),
        vec![changes(2, &[(Op::Delete, &gone)])],
        // 1 leaves the filter, and 2 enters it
        a_rows(&[(1, -5), (2, 9)]),
        b_rows(&[7, 8]),
    ];
    for (copy, batch) in changes.iter().flatten() {
        dest.changes(*copy, batch).await.unwrap();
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
}

#[tokio::test(flavor = "multi_thread")]
async fn a_truncate_empties_only_the_copies_it_is_sent_for() {
    let server = shared();
    let schema = "apply_truncate_some";
    let (mut dest, _) = open_three(server, schema, Standing::New).await;
    fill_three(&mut dest).await;
    // while the copies are hidden
    dest.truncate(2).await.unwrap();
    dest.commit(pos("0/1800"), SystemTime::now()).await.unwrap();
    dest.flush().await.unwrap();
    let [all, doubled, _] = FILLED;
    let empty: &[&str] = &[];
    assert_eq!(three_contents(server, schema, false), [all, doubled, empty]);

    dest.truncate(0).await.unwrap();
    dest.truncate(1).await.unwrap();
    for (copy, batch) in a_rows(&[(9, 1)]).iter().chain(&b_rows(&[3])) {
        dest.changes(*copy, batch).await.unwrap();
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

/// The destination says which column it cannot hold, and what it lacks. What the model can
/// do about it is not its matter.
#[tokio::test(flavor = "multi_thread")]
async fn a_missing_extension_is_told_by_its_column() {
    let server = shared();
    let ltree = TypeTree::Extension {
        extension: "ltree".into(),
        name: "ltree".into(),
        modifier: String::new(),
    };
    let copies = |tree: TypeTree| {
        let mut copies = three();
        copies[1].columns[0].own_type = Some(Arc::new(tree));
        copies
    };
    let refused = async |schema: &str, copies: &[CopyShape], standing| {
        let mut dest = connect_with(fixture(server, schema), copies).await;
        let opening = Opening {
            pairing: pairing(),
            names: &names(),
            copies,
            standing,
        };
        dest.look().await.unwrap();
        match dest.check(&opening).await {
            Err(OpenError::Column(refused)) => refused,
            other => panic!("{other:?}"),
        }
    };
    let expected = ColumnRefused {
        copy: 1,
        column: 0,
        reason: format!(
            "needs the type ltree from the extension ltree, which the destination postgres@127.0.0.1:{}/slip_dest does not have",
            server.port
        ),
        step: "Install it there:\n  CREATE EXTENSION ltree;".into(),
    };
    // of new copies, also inside another type, and of ones that are there
    let schema = "apply_d22";
    let array = TypeTree::Array(Box::new(ltree.clone()));
    for tree in [ltree.clone(), array] {
        let found = refused(schema, &copies(tree), Standing::New).await;
        assert_eq!(found, expected);
    }
    drop(three_live(server, schema).await);
    let found = refused(schema, &copies(ltree), filled(1, "0/2000")).await;
    assert_eq!(found, expected);
}

/// Makes the tables that slices 1.6 and 1.7 had beside these copies, as far as slip-stream
/// looks, in place of `_slip_stream_copies`.
fn earlier_tables(schema: &str) -> String {
    let models = NAMES.map(|copy| format!("('{copy}')")).join(", ");
    format!(
        "drop table {schema}._slip_stream_copies;
         create table {schema}._slip_stream_tables (source_table text primary key);
         create table {schema}._slip_stream_models (model text primary key);
         insert into {schema}._slip_stream_models values {models};
         create table {schema}._slip_stream_confirmed (position pg_lsn primary key, recorded_at timestamptz not null);"
    )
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
            steps_with(
                "apply_d19_2",
                &["old"],
                &["_slip_stream_progress", "_slip_stream_confirmed"]
            )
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
            earlier_tables(schema)
        ),
    );
    let text = refused(server, schema, &three()).await;
    assert_eq!(
        text,
        format!(
            "{schema}._slip_stream_progress was written by an earlier slip-stream (format version 3), which kept enums, domains, and other types of the source's own as text, so its columns do not have the types they should.{}",
            steps_with(
                schema,
                &NAMES,
                &[
                    "_slip_stream_progress",
                    "_slip_stream_tables",
                    "_slip_stream_models",
                    "_slip_stream_confirmed"
                ]
            )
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
               drop column live, drop column fill_flush,
               add column phase text not null default 'current',
               add column fill_end pg_lsn default '0/2000';
             update {progress} set version = 4; {}",
            earlier_tables(schema)
        ),
    );
    let text = refused(server, schema, &three()).await;
    assert_eq!(
        text,
        format!(
            "{progress} was written by an earlier slip-stream (format version 4), which kept no state file, so slip-stream does not know how to go on from its copies.{}",
            steps_with(
                schema,
                &NAMES,
                &[
                    "_slip_stream_progress",
                    "_slip_stream_types",
                    "_slip_stream_tables",
                    "_slip_stream_models",
                    "_slip_stream_confirmed"
                ]
            )
        )
    );
}

/// Each change to the schema or the copies makes one more check fail, the last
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

    // a column is of an enum now, which these copies do not have
    let mut retyped = three();
    let mood = TypeName {
        schema: "public".into(),
        name: "mood".into(),
    };
    let mood = TypeTree::Enum(mood, vec!["sad".into()]);
    retyped[0].columns[2].own_type = Some(Arc::new(mood));
    assert_eq!(
        refused(server, schema, &retyped).await,
        format!(
            "the type public.mood changed on the source since the copies in schema {schema} were made: the copies do not have it yet. The copies may hold values that no longer match.{steps}"
        )
    );

    run_sql(
        server,
        &format!("update {schema}._slip_stream_progress set version = 2"),
    );
    let text = refused(server, schema, &retyped).await;
    assert!(text.contains(" (format version 2), "), "{text}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bookkeeping_table_that_is_gone_or_changed_is_told() {
    let server = shared();
    for (schema, table) in [
        ("apply_no_copies", "_slip_stream_copies"),
        ("apply_no_types", "_slip_stream_types"),
    ] {
        drop(three_live(server, schema).await);
        run_sql(server, &format!("drop table {schema}.{table}"));
        let rest: Vec<&str> = OWN.into_iter().filter(|own| *own != table).collect();
        assert_eq!(
            refused(server, schema, &three()).await,
            format!(
                "schema {schema} has _slip_stream_progress, but {schema}.{table} is gone: someone dropped it.{}",
                steps_with(schema, &NAMES, &rest)
            )
        );
    }

    let schema = "apply_no_number";
    drop(three_live(server, schema).await);
    for (change, detail) in [
        ("fill_flush = -1", "its fill_flush is -1"),
        (
            "position = '0/10'",
            "its position \"0/10\" is not a position",
        ),
    ] {
        let table = format!("{schema}._slip_stream_progress");
        run_sql(server, &format!("update {table} set {change}"));
        assert_eq!(
            refused(server, schema, &three()).await,
            format!(
                "{table} does not hold the one row slip-stream wrote: {detail}.{}",
                steps(schema, &NAMES)
            )
        );
    }
}

/// Copies with keys of different kinds: `by_id (id bigint)`, `by_two (id integer, region
/// text)` in another order than its columns, `by_level (level enum, id integer)`, and
/// `by_email (email)`, a domain over `citext`. Each has a `note`.
fn keyed() -> [CopyShape; 4] {
    let column = |name: &str, type_name: &str| hinted(name, ValueKind::Text, type_name);
    let name = |name: &str| TypeName {
        schema: "public".into(),
        name: name.into(),
    };
    let note = || column("note", "text");
    let mut by_level = copy_of(
        "by_level",
        &[column("level", "level"), note(), column("id", "integer")],
        &[0, 2],
    );
    let levels = vec!["low".to_string(), "high".to_string()];
    by_level.columns[0].own_type = Some(Arc::new(TypeTree::Enum(name("level"), levels)));
    let mut by_email = copy_of("by_email", &[column("email", "email"), note()], &[0]);
    let citext = TypeTree::Extension {
        extension: "citext".into(),
        name: "citext".into(),
        modifier: String::new(),
    };
    let email = TypeTree::Domain(name("email"), Box::new(citext));
    by_email.columns[0].own_type = Some(Arc::new(email));
    [
        copy_of("by_id", &[column("id", "bigint"), note()], &[0]),
        copy_of(
            "by_two",
            &[column("region", "text"), note(), column("id", "integer")],
            &[2, 0],
        ),
        by_level,
        by_email,
    ]
}

/// Changes to the rows `numbers` of a copy of `keyed`. The note begins with the row's number,
/// and is so long that a page holds few rows.
fn keyed_rows(copy: usize, op: Op, numbers: impl Iterator<Item = i64>) -> ChangeBatch {
    let shape = &keyed()[copy];
    let columns: Vec<ColumnSpec> = shape.columns.iter().map(|c| c.spec.clone()).collect();
    let mut changes = ChangeBatchBuilder::new(&columns, &shape.key);
    for number in numbers {
        let id = number.to_string();
        let note = format!("{number} {}", "x".repeat(900));
        let level = ["low", "high"][number as usize % 2];
        let (region, email) = (format!("r{}", number % 3), format!("K{number}@Example.org"));
        let row: &[&str] = match copy {
            0 => &[&id, &note],
            1 => &[&region, &note, &id],
            2 => &[level, &note, &id],
            _ => &[&email, &note],
        };
        let row: Vec<ValueRef> = row.iter().map(|text| ValueRef::Text(text)).collect();
        changes.push(op, &row);
    }
    changes.finish(&table())
}

/// The numbers of the rows in a copy of `keyed`.
fn numbers(server: &PgServer, table: &str) -> Vec<i64> {
    let query = format!("select split_part(note, ' ', 1)::bigint from {table} order by 1");
    let rows = blocking(|| server.admin_db("slip_dest").query(&query, &[]).unwrap());
    rows.iter().map(|row| row.get(0)).collect()
}

/// How many rows the catalog says a table in `slip_dest` has, and how many pages.
fn said(server: &PgServer, table: &str) -> (f32, i32) {
    let query = "select reltuples, relpages from pg_class where oid = $1::text::regclass";
    let row = blocking(|| {
        let mut client = server.admin_db("slip_dest");
        client.query_one(query, &[&table]).unwrap()
    });
    (row.get(0), row.get(1))
}

/// Deletes `rows` from a copy. Gives how many rows that read from the copy's table without an
/// index, and how many entries of the key's index.
async fn delete_reads(
    dest: &mut PostgresDest,
    copy: usize,
    table: &str,
    rows: &ChangeBatch,
) -> (i64, i64) {
    let query = format!(
        "select pg_stat_get_xact_tuples_returned(indrelid), \
         pg_stat_get_xact_tuples_returned(indexrelid) \
         from pg_index where indrelid = '{table}'::regclass and indisprimary"
    );
    // it opens the transaction, within which the numbers only grow
    let nothing = keyed_rows(copy, Op::Delete, 0..0);
    dest.changes(copy, &nothing).await.unwrap();
    let before = dest.client().query_one(&query, &[]).await.unwrap();
    dest.changes(copy, rows).await.unwrap();
    let after = dest.client().query_one(&query, &[]).await.unwrap();
    dest.flush().await.unwrap();
    let read = |of| after.get::<_, i64>(of) - before.get::<_, i64>(of);
    (read(0), read(1))
}

/// A vacuum that looks at a copy whose first rows are not committed yet leaves in the catalog
/// that it has pages and no rows. Postgres then takes it for empty, however large it gets.
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_looks_its_rows_up_whatever_the_catalog_says_of_the_copy() {
    const ROWS: i64 = 2000;
    let server = shared();
    run_sql(
        server,
        "create schema ext; create extension citext schema ext",
    );
    for (schema, reltuples) in [
        ("apply_said_none", 0.0),
        ("apply_never_said", -1.0),
        ("apply_said_right", ROWS as f32),
    ] {
        let copies = keyed();
        let mut dest = connect_with(fixture(server, schema), &copies).await;
        open_for(&mut dest, &copies, Standing::New).await.unwrap();
        for (copy, shape) in copies.iter().enumerate() {
            let table = hidden(schema, &shape.name);
            // only this test's own vacuum looks at it
            let alone = format!("alter table {table} set (autovacuum_enabled = off)");
            run_sql(server, &alone);
            let first = keyed_rows(copy, Op::Insert, 1..101);
            dest.fill_rows(&[(copy, first)]).await.unwrap();
            if reltuples == 0.0 {
                run_sql(server, &format!("vacuum {table}"));
            }
            let rest = keyed_rows(copy, Op::Insert, 101..ROWS + 1);
            dest.fill_rows(&[(copy, rest)]).await.unwrap();
        }
        make_live(&mut dest, "0/1000").await;

        for (copy, shape) in copies.iter().enumerate() {
            let table = format!("{schema}.{}", shape.name);
            if reltuples > 0.0 {
                run_sql(server, &format!("vacuum analyze {table}"));
            }
            let (rows, pages) = said(server, &table);
            assert_eq!((rows, pages > 0), (reltuples, reltuples >= 0.0), "{table}");

            let mut next = 1;
            for count in [1, 100] {
                // Postgres may keep a prepared statement's plan after the fifth time
                for _ in 0..7 {
                    // one of them is not there
                    let there = next..next + count;
                    let gone = keyed_rows(copy, Op::Delete, there.chain([ROWS + next]));
                    let read = delete_reads(&mut dest, copy, &table, &gone).await;
                    assert_eq!(read, (0, count), "{count} rows of {table}");
                    next += count;
                }
            }
            let left: Vec<i64> = (next..ROWS + 1).collect();
            assert_eq!(numbers(server, &table), left, "{table}");
        }
    }
}

/// Postgres reads a table of one page instead of its index. A plan that it made then and kept
/// would read all of the copy for every delete, until something vacuums the copy again.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_that_grows_does_not_keep_the_plan_of_a_small_one() {
    let server = shared();
    let schema = "apply_grows";
    let copies = [keyed()[0].clone()];
    let mut dest = connect_with(fixture(server, schema), &copies).await;
    open_for(&mut dest, &copies, Standing::New).await.unwrap();
    make_live(&mut dest, "0/1000").await;
    let table = format!("{schema}.by_id");
    run_sql(
        server,
        &format!("alter table {table} set (autovacuum_enabled = off)"),
    );
    let few = keyed_rows(0, Op::Insert, 1..6);
    dest.changes(0, &few).await.unwrap();
    dest.flush().await.unwrap();
    run_sql(server, &format!("vacuum analyze {table}"));
    assert_eq!(said(server, &table), (5.0, 1));
    for _ in 0..7 {
        let absent = keyed_rows(0, Op::Delete, 5001..5101);
        delete_reads(&mut dest, 0, &table, &absent).await;
    }

    let many = keyed_rows(0, Op::Insert, 6..2001);
    dest.changes(0, &many).await.unwrap();
    dest.flush().await.unwrap();
    let gone = keyed_rows(0, Op::Delete, 1..101);
    let read = delete_reads(&mut dest, 0, &table, &gone).await;
    assert_eq!(read, (0, 100));
    let left: Vec<i64> = (101..2001).collect();
    assert_eq!(numbers(server, &table), left);
}

/// `1.0` and `1.00` are one key to Postgres, and two texts to slip-stream.
#[tokio::test(flavor = "multi_thread")]
async fn a_row_that_two_deletes_name_is_deleted() {
    let server = shared();
    let schema = "apply_named_twice";
    let columns = [
        hinted("k", ValueKind::Text, "numeric"),
        hinted("note", ValueKind::Text, "text"),
    ];
    let copies = [copy_of("t", &columns, &[0])];
    let mut dest = connect_with(fixture(server, schema), &copies).await;
    open_for(&mut dest, &copies, Standing::New).await.unwrap();
    make_live(&mut dest, "0/1000").await;
    let rows = |op, keys: &[&str]| {
        let mut rows = ChangeBatchBuilder::new(&columns, &[0]);
        for key in keys {
            rows.push(op, &[ValueRef::Text(key), ValueRef::Text("x")]);
        }
        rows.finish(&table())
    };
    let before = rows(Op::Insert, &["1", "2", "3", "4"]);
    dest.changes(0, &before).await.unwrap();
    let gone = rows(Op::Delete, &["1.0", "3", "1.00", "9"]);
    dest.changes(0, &gone).await.unwrap();
    dest.flush().await.unwrap();
    let left = blocking(|| copy_rows(server, "slip_dest", &format!("{schema}.t"), "k"));
    assert_eq!(left.into_keys().collect::<Vec<_>>(), ["2", "4"]);
}
