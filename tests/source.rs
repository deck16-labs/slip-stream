//! A Postgres source, streamed and read in this process from a throwaway server.

mod support;

use std::collections::HashSet;
use std::pin::pin;
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};

use slip_stream::change::{ChangeBatch, Op, SourceChanges, ValueRef};
use slip_stream::fill::{FillStage, KeyValue, RowKey};
use slip_stream::pg::open_session;
use slip_stream::position::Position;
use slip_stream::source::postgres::PostgresSource;
use slip_stream::source::postgres::describe::describe;
use slip_stream::source::postgres::error::StreamError;
use slip_stream::source::postgres::lsn;
use slip_stream::source::postgres::resume::ResumeFault;
use slip_stream::source::postgres::slot::SlotLoss;
use slip_stream::source::{
    READ_AGAIN, RecordChange, Resume, ResumeError, Source, SourceEvent, TransactionId,
};
use slip_stream::state::State;
use slip_stream::written;
use support::pg::{PG_PASSWORD, PgServer};
use support::stream::{StreamFixture, new_state, one_at_a_time};
use support::*;

/// How long a test waits for the next event.
const TIMEOUT: Duration = Duration::from_secs(30);

/// Runs `f`, which blocks, from a test's async code. The `postgres` client
/// runs its own runtime, so it is made, used, and dropped inside `f`.
fn blocking<T>(f: impl FnOnce() -> T) -> T {
    tokio::task::block_in_place(f)
}

/// Runs `text`, one call at a time: some make a table, and some a slot. A test must not call
/// it while it holds a transaction open itself: a slot that another test makes waits for
/// that one, and this waits for the slot.
fn sql(server: &PgServer, text: &str) {
    blocking(|| {
        let _alone = one_at_a_time();
        server.admin().batch_execute(text).unwrap();
    });
}

/// A pgoutput replication slot in database `slip`, dropped when this goes
/// out of scope, even when the test fails.
struct Slot {
    server: &'static PgServer,
    name: String,
}

impl Slot {
    fn logical(server: &'static PgServer, name: &str) -> Slot {
        sql(
            server,
            &format!("select pg_create_logical_replication_slot('{name}', 'pgoutput')"),
        );
        Slot {
            server,
            name: name.to_string(),
        }
    }

    fn confirmed_flush_lsn(&self) -> Position {
        let text: String = blocking(|| {
            self.server
                .admin()
                .query_one(
                    "select confirmed_flush_lsn::text from pg_replication_slots where slot_name = $1",
                    &[&self.name],
                )
                .unwrap()
                .get(0)
        });
        lsn::parse(&text).unwrap()
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        blocking(|| {
            let mut admin = self.server.admin();
            // a session that just let go of the slot may hold it a moment longer
            for _ in 0..50 {
                let dropped = admin.execute("select pg_drop_replication_slot($1)", &[&self.name]);
                if dropped.is_ok() {
                    return;
                }
                thread::sleep(Duration::from_millis(100));
            }
        });
    }
}

/// A source for table, publication, and slot `name`, connected and checked, with
/// one model that copies the whole table.
async fn connect(server: &PgServer, name: &str) -> PostgresSource {
    connect_to(&StreamFixture::new(server, name, name, name)).await
}

/// The source of `f`'s pipeline, connected and checked.
async fn connect_to(f: &StreamFixture) -> PostgresSource {
    let pipeline = f.load().unwrap();
    let SourceKind::Postgres(config) = &pipeline.source.kind;
    PostgresSource::connect(config, &pipeline.models)
        .await
        .unwrap()
}

/// The next event; fails the test if none comes within `TIMEOUT`.
async fn next(source: &mut PostgresSource) -> SourceEvent {
    match tokio::time::timeout(TIMEOUT, source.next()).await {
        Ok(Ok(Some(event))) => event,
        Ok(Ok(None)) => panic!("the stream ended"),
        Ok(Err(error)) => panic!("the stream failed: {error}"),
        Err(_) => panic!("no event within {TIMEOUT:?}"),
    }
}

/// Each row as `upsert 1 "one" 10 true`.
fn show_rows(batch: &ChangeBatch) -> Vec<String> {
    (0..batch.num_rows())
        .map(|row| {
            let op = match batch.op(row) {
                Op::Upsert => "upsert",
                Op::Insert => "insert",
                Op::Delete => "delete",
            };
            let values: Vec<String> = (0..batch.columns().len())
                .map(|column| match batch.value(column, row) {
                    ValueRef::Text(v) => format!("{v:?}"),
                    v => written::write(&v).map_or("null".into(), |text| text.into_owned()),
                })
                .collect();
            format!("{op} {}", values.join(" "))
        })
        .collect()
}

/// A transaction as the source gave it: `Begin.commit`, its rows, and
/// `Commit.end`.
struct Transaction {
    commit: Position,
    rows: Vec<String>,
    end: Position,
}

/// Reads the next transaction of `public.src_rows`, skipping progress
/// between transactions.
async fn transaction(source: &mut PostgresSource) -> Transaction {
    let (commit, batches, end) = transaction_batches(source).await;
    let mut rows = Vec::new();
    for batch in &batches {
        assert_eq!(batch.table.to_string(), "public.src_rows");
        assert_eq!(batch.columns(), ["id", "note", "n", "flag"]);
        assert_eq!(batch.key(), [0]);
        rows.extend(show_rows(batch));
    }
    Transaction { commit, rows, end }
}

/// `transaction_changes` for a transaction that leaves no value out: its batches.
async fn transaction_batches(
    source: &mut PostgresSource,
) -> (Position, Vec<ChangeBatch>, Position) {
    let (commit, changes, end) = transaction_changes(source).await;
    let whole = changes.into_iter().map(|changes| {
        assert_eq!(changes.omitted, []);
        changes.batch
    });
    (commit, whole.collect(), end)
}

/// The next transaction's `Begin.commit`, its changes, and `Commit.end`,
/// skipping progress between transactions.
async fn transaction_changes(
    source: &mut PostgresSource,
) -> (Position, Vec<SourceChanges>, Position) {
    let commit = loop {
        match next(source).await {
            SourceEvent::Progress { .. } => continue,
            SourceEvent::Begin { commit, .. } => break commit,
            other => panic!("expected a transaction to begin, got {other:?}"),
        }
    };
    let mut sent = Vec::new();
    loop {
        match next(source).await {
            SourceEvent::Changes(changes) => sent.push(changes),
            SourceEvent::Commit { end, .. } => return (commit, sent, end),
            other => panic!("expected changes or a commit, got {other:?}"),
        }
    }
}

/// Sends `signal` to process `pid`.
fn signal(pid: i32, signal: &str) {
    let sent = Command::new("kill")
        .args([signal, &pid.to_string()])
        .status()
        .unwrap();
    assert!(sent.success());
}

/// Sends `signal` to the server process that streams slot `slot`.
fn signal_sender(server: &PgServer, slot: &str, signal: &str) {
    let pid: i32 = blocking(|| {
        server
            .admin()
            .query_one(
                "select active_pid from pg_replication_slots where slot_name = $1",
                &[&slot],
            )
            .unwrap()
            .get(0)
    });
    self::signal(pid, signal);
}

/// A server whose disk stalls can hold up its sender for longer than
/// `wal_sender_timeout`. It then ends the stream unless a reply is waiting,
/// without asking for one first.
#[tokio::test(flavor = "multi_thread")]
async fn an_idle_stream_outlives_a_sender_that_was_held_up() {
    let server = blocking(|| PgServer::start(&[], &[("wal_sender_timeout", "2s")]));
    sql(
        &server,
        "create table src_stalled (id bigint primary key);
         create publication src_stalled for table src_stalled;",
    );
    sql(
        &server,
        "select pg_create_logical_replication_slot('src_stalled', 'pgoutput')",
    );
    let mut source = connect(&server, "src_stalled").await;
    start(&mut source).await.unwrap();
    // past the replies of the start
    tokio::time::sleep(Duration::from_millis(1500)).await;
    signal_sender(&server, "src_stalled", "-STOP");
    tokio::time::sleep(Duration::from_secs(3)).await;
    signal_sender(&server, "src_stalled", "-CONT");

    sql(&server, "insert into src_stalled values (1)");
    let (_, batches, _) = transaction_batches(&mut source).await;
    assert_eq!(show_rows(&batches[0]), ["insert 1"]);
    source.shutdown().await;
    blocking(|| drop(server));
}

/// Reads the whole table in batches of at most `limit` rows, each after the
/// last key the one before it read, until a read gives no rows.
async fn read_all(source: &mut PostgresSource, limit: usize) -> Vec<ChangeBatch> {
    let mut batches = Vec::new();
    let mut after = None;
    for _ in 0..20 {
        let read = source.read_rows_up_to(0, after.as_ref(), limit).await;
        let Some(batch) = read.unwrap() else {
            return batches;
        };
        assert!(batch.num_rows() <= limit, "{} rows", batch.num_rows());
        after = RowKey::last_of(&batch);
        batches.push(batch);
    }
    panic!("the reads never ran out of rows");
}

/// Starts the stream after the slot's position.
#[expect(clippy::result_large_err)] // the source's own error
async fn start(source: &mut PostgresSource) -> Result<(), StreamError> {
    let after = source.startup().confirmed;
    source.start(after).await
}

/// The WAL's `insert` or `flush` position.
fn wal_lsn(server: &PgServer, which: &str) -> Position {
    let text: String = blocking(|| {
        server
            .admin()
            .query_one(&format!("select pg_current_wal_{which}_lsn()::text"), &[])
            .unwrap()
            .get(0)
    });
    lsn::parse(&text).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn inserts_updates_and_deletes_arrive_as_whole_transactions() {
    let server = blocking(PgServer::shared);
    sql(
        server,
        "create table src_rows (id bigint primary key, note text, n int, flag boolean);
         alter table src_rows replica identity full;
         create publication src_rows for table src_rows;",
    );
    let slot = Slot::logical(server, "src_rows");
    let mut source = connect(server, "src_rows").await;
    let confirmed = source.startup().confirmed;
    start(&mut source).await.unwrap();

    // Nothing to read yet: `next` is dropped while it waits, and loses nothing.
    for _ in 0..5 {
        if let Ok(event) = tokio::time::timeout(Duration::from_millis(50), source.next()).await {
            let event = event.unwrap().unwrap();
            assert!(matches!(event, SourceEvent::Progress { .. }), "{event:?}");
        }
    }

    sql(server, "insert into src_rows values (1, 'one', 10, true)");
    sql(
        server,
        "update src_rows set note = 'uno', n = 11 where id = 1",
    );
    sql(server, "delete from src_rows where id = 1");

    let mut transactions = Vec::new();
    for _ in 0..3 {
        transactions.push(transaction(&mut source).await);
    }
    let rows: Vec<&[String]> = transactions.iter().map(|t| t.rows.as_slice()).collect();
    assert_eq!(
        rows,
        [
            &[r#"insert 1 "one" 10 true"#.to_string()][..],
            &[r#"upsert 1 "uno" 11 true"#.to_string()][..],
            &["delete 1 null null null".to_string()][..],
        ]
    );
    let mut last = confirmed;
    for t in &transactions {
        assert!(
            last <= t.commit && t.commit < t.end,
            "positions out of order: {}, then {} to {}",
            lsn::show(last),
            lsn::show(t.commit),
            lsn::show(t.end)
        );
        last = t.end;
    }

    // the last confirmation goes out before the source closes; the server
    // may take a moment to apply it, but nothing sends it after the close
    source.confirm(last);
    tokio::time::timeout(TIMEOUT, source.shutdown())
        .await
        .expect("shutdown returned");
    let deadline = Instant::now() + Duration::from_secs(5);
    while slot.confirmed_flush_lsn() != last && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(50));
    }
    assert_eq!(slot.confirmed_flush_lsn(), last);
}

/// The size of a table's large values, which Postgres keeps apart from its rows.
fn kept_apart(server: &PgServer, table: &str) -> i64 {
    let size =
        "select pg_relation_size(reltoastrelid) from pg_class where oid = $1::text::regclass";
    blocking(|| {
        let mut admin = server.admin();
        admin.query_one(size, &[&table]).unwrap().get(0)
    })
}

/// An update leaves out a large value that did not change, also one of the key. Then the
/// old key comes with it, since Postgres's releases of February 2022.
#[tokio::test(flavor = "multi_thread")]
async fn an_unchanged_large_key_is_not_a_new_key() {
    let server = blocking(PgServer::shared);
    let t = "src_large_key";
    sql(
        server,
        &format!(
            "create table {t} (code text primary key, n int);
             alter table {t} alter column code set storage external;
             alter table {t} replica identity full;
             create publication {t} for table {t};
             insert into {t} values (repeat('k', 2500), 1);"
        ),
    );
    assert!(kept_apart(server, t) > 0);
    let _slot = Slot::logical(server, t);
    let mut source = connect(server, t).await;
    // The startup checks refuse a large key without FULL.
    sql(server, &format!("alter table {t} replica identity default"));
    start(&mut source).await.unwrap();

    sql(server, &format!("update {t} set n = 2"));
    let (_, batches, _) = transaction_batches(&mut source).await;
    let rows: Vec<String> = batches.iter().flat_map(show_rows).collect();
    assert_eq!(rows, [format!("upsert \"{}\" 2", "k".repeat(2500))]);
    source.shutdown().await;
}

/// Without an old row, the source names a large value that an update leaves out. With
/// `FULL` it takes the value from that row.
#[tokio::test(flavor = "multi_thread")]
async fn a_large_value_that_did_not_change_is_named() {
    let server = blocking(PgServer::shared);
    let t = "src_left_out";
    sql(
        server,
        &format!(
            "create table {t} (id int primary key, big text, n int);
             alter table {t} alter column big set storage external;
             alter table {t} replica identity full;
             create publication {t} for table {t};
             insert into {t} values (1, repeat('x', 5000), 1);"
        ),
    );
    assert!(kept_apart(server, t) > 0);
    let _slot = Slot::logical(server, t);
    let mut source = connect(server, t).await;
    // The startup checks refuse a large value without FULL.
    sql(server, &format!("alter table {t} replica identity default"));
    start(&mut source).await.unwrap();

    let big = "x".repeat(5000);
    let update = |change: &str| format!("update {t} set {change}");
    for (change, rows, omitted) in [
        (
            update("n = 2"),
            vec!["upsert 1 null 2".to_string()],
            vec![(0, 1)],
        ),
        // with another key
        (
            update("id = 7"),
            vec!["delete 1 null null".into(), "insert 7 null 2".into()],
            vec![(1, 1)],
        ),
        // a real NULL beside it
        (
            update("n = null"),
            vec!["upsert 7 null null".into()],
            vec![(0, 1)],
        ),
        // set to the text that it has
        (
            update(&format!("big = '{big}'")),
            vec![format!("upsert 7 \"{big}\" null")],
            vec![],
        ),
        (
            format!("alter table {t} replica identity full; {}", update("n = 3")),
            vec![format!("upsert 7 \"{big}\" 3")],
            vec![],
        ),
    ] {
        sql(server, &change);
        let (_, sent, _) = transaction_changes(&mut source).await;
        assert_eq!(sent.len(), 1, "{change}");
        assert_eq!(show_rows(&sent[0].batch), rows, "{change}");
        assert_eq!(sent[0].omitted, omitted, "{change}");
    }
    source.shutdown().await;
}

/// A row filter that is put on the publication during a run. Of a row that an update brings
/// into it, Postgres sends an insert, which leaves out what the update did.
#[tokio::test(flavor = "multi_thread")]
async fn a_row_that_moves_into_a_new_filter_is_an_upsert() {
    let server = blocking(PgServer::shared);
    if server.version_num < 150000 {
        return; // there are no row filters
    }
    let t = "src_filtered";
    sql(
        server,
        &format!(
            "create table {t} (id int primary key, big text, n int);
             alter table {t} alter column big set storage external;
             alter table {t} replica identity full;
             create publication {t} for table {t};
             insert into {t} values (1, repeat('x', 5000), 1);"
        ),
    );
    assert!(kept_apart(server, t) > 0);
    let _slot = Slot::logical(server, t);
    let mut source = connect(server, t).await;
    // The startup checks refuse a large value without FULL.
    sql(server, &format!("alter table {t} replica identity default"));
    start(&mut source).await.unwrap();

    let filter = format!("alter publication {t} set table {t} where (id > 100)");
    sql(server, &filter);
    sql(server, &format!("update {t} set id = 101"));
    let (_, sent, _) = transaction_changes(&mut source).await;
    assert_eq!(sent.len(), 1);
    assert_eq!(show_rows(&sent[0].batch), ["upsert 101 null 1"]);
    assert_eq!(sent[0].omitted, [(0, 1)]);
    source.shutdown().await;
}

/// A source that never started closes without waiting for a stream.
#[tokio::test(flavor = "multi_thread")]
async fn a_source_that_never_started_shuts_down() {
    let server = blocking(PgServer::shared);
    sql(
        server,
        "create table src_idle (id bigint primary key, n int);
         create publication src_idle for table src_idle;",
    );
    let _slot = Slot::logical(server, "src_idle");
    let source = connect(server, "src_idle").await;
    tokio::time::timeout(TIMEOUT, source.shutdown())
        .await
        .expect("shutdown returned");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_rows_are_read_in_key_order_in_short_batches() {
    let server = blocking(PgServer::shared);
    sql(
        server,
        "create table src_keyset (id bigint primary key, note text, n int, flag boolean);
         alter table src_keyset replica identity full;
         insert into src_keyset values (3, 'c', 30, true);
         insert into src_keyset values (1, 'a', 10, true);
         insert into src_keyset values (5, 'e', 50, false);
         insert into src_keyset values (2, 'b', 20, false);
         insert into src_keyset values (4, null, null, null);
         analyze src_keyset;
         create publication src_keyset for table src_keyset;",
    );
    let _slot = Slot::logical(server, "src_keyset");
    let mut source = connect(server, "src_keyset").await;
    assert_eq!(source.estimated_rows(0), Some(5));

    let batches = read_all(&mut source, 2).await;
    for batch in &batches {
        assert_eq!(batch.table.to_string(), "public.src_keyset");
        assert_eq!(batch.columns(), ["id", "note", "n", "flag"]);
        assert_eq!(batch.key(), [0]);
    }
    let rows: Vec<Vec<String>> = batches.iter().map(show_rows).collect();
    assert_eq!(
        rows,
        [
            vec![r#"insert 1 "a" 10 true"#, r#"insert 2 "b" 20 false"#],
            vec![r#"insert 3 "c" 30 true"#, "insert 4 null null null"],
            vec![r#"insert 5 "e" 50 false"#],
        ]
    );
}

/// The key's literal compares as a number, not as text, where "10" sorts
/// before "9.5".
#[tokio::test(flavor = "multi_thread")]
async fn a_numeric_key_is_read_in_numeric_order() {
    let server = blocking(PgServer::shared);
    sql(
        server,
        "create table src_numeric (id numeric primary key);
         alter table src_numeric replica identity full;
         insert into src_numeric values (2), (100), (9.5), (10);
         create publication src_numeric for table src_numeric;",
    );
    let _slot = Slot::logical(server, "src_numeric");
    let mut source = connect(server, "src_numeric").await;

    let rows: Vec<Vec<String>> = read_all(&mut source, 2)
        .await
        .iter()
        .map(show_rows)
        .collect();
    assert_eq!(
        rows,
        [
            [r#"insert "2""#, r#"insert "9.5""#],
            [r#"insert "10""#, r#"insert "100""#],
        ]
    );
}

/// Each read resumes exactly after the last row, whatever its text holds.
#[tokio::test(flavor = "multi_thread")]
async fn text_keys_that_need_escaping_are_read_after_exactly() {
    let server = blocking(PgServer::shared);
    sql(
        server,
        r"create table src_text_keys (region text, name text, primary key (region, name));
          alter table src_text_keys replica identity full;
          insert into src_text_keys values
            ('eu', 'plain'), ('us', 'a'), ('eu', 'c\d'), ('eu', 'é'), ('eu', 'a''b');
          create publication src_text_keys for table src_text_keys;",
    );
    let _slot = Slot::logical(server, "src_text_keys");
    let mut source = connect(server, "src_text_keys").await;

    let batches = read_all(&mut source, 1).await;
    let rows: Vec<Vec<String>> = batches.iter().map(show_rows).collect();
    assert_eq!(
        rows,
        [
            [r#"insert "eu" "a'b""#],
            [r#"insert "eu" "c\\d""#],
            [r#"insert "eu" "plain""#],
            [r#"insert "eu" "é""#],
            [r#"insert "us" "a""#],
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn reading_after_a_key_that_no_longer_exists_continues_after_it() {
    let server = blocking(PgServer::shared);
    sql(
        server,
        "create table src_gone (id bigint primary key, n int);
         insert into src_gone select g, g * 10 from generate_series(1, 5) g;
         create publication src_gone for table src_gone;",
    );
    let _slot = Slot::logical(server, "src_gone");
    let mut source = connect(server, "src_gone").await;

    let first = source.read_rows_up_to(0, None, 2).await.unwrap().unwrap();
    assert_eq!(show_rows(&first), ["insert 1 10", "insert 2 20"]);
    let after = RowKey::last_of(&first).unwrap();
    assert_eq!(after, RowKey(vec![KeyValue::Int(2)]));

    sql(server, "delete from src_gone where id in (2, 3)");
    let next = source
        .read_rows_up_to(0, Some(&after), 2)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(show_rows(&next), ["insert 4 40", "insert 5 50"]);
}

/// A key value the table no longer accepts, here an enum label renamed
/// between two reads, is refused with its SQLSTATE and never quoted: values
/// are customer data.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_the_table_no_longer_accepts_is_refused_without_its_value() {
    let server = blocking(PgServer::shared);
    sql(
        server,
        "create type src_key_mood as enum ('happy', 'sad');
         create table src_key_rename (m src_key_mood primary key);
         insert into src_key_rename values ('happy'), ('sad');
         create publication src_key_rename for table src_key_rename;",
    );
    let _slot = Slot::logical(server, "src_key_rename");
    let mut source = connect(server, "src_key_rename").await;

    let first = source.read_rows_up_to(0, None, 1).await.unwrap().unwrap();
    assert_eq!(show_rows(&first), [r#"insert "happy""#]);
    let after = RowKey::last_of(&first).unwrap();

    sql(
        server,
        "alter type src_key_mood rename value 'happy' to 'glad'",
    );
    let error = source
        .read_rows_up_to(0, Some(&after), 1)
        .await
        .unwrap_err();
    assert!(
        matches!(&error, StreamError::KeyRejected { code, .. } if code == "22P02"),
        "{error:?}"
    );
    let text = error.to_string();
    assert!(!text.contains("happy"), "{text}");
    assert!(
        text.contains(" of public.src_key_rename (SQLSTATE 22P02)"),
        "{text}"
    );
}

/// The slot still holds a change from before the column was added, and that
/// change's Relation message does not have it.
#[tokio::test(flavor = "multi_thread")]
async fn a_column_added_since_the_slots_changes_is_r6() {
    let server = blocking(PgServer::shared);
    sql(
        server,
        "create table src_added (id bigint primary key);
         create publication src_added for table src_added;",
    );
    let _slot = Slot::logical(server, "src_added");
    sql(server, "insert into src_added values (1)");
    sql(server, "alter table src_added add column extra int");
    sql(server, "insert into src_added values (2, 5)");
    let mut source = connect(server, "src_added").await;
    start(&mut source).await.unwrap();

    assert_eq!(
        stream_error(&mut source).await.to_string(),
        "public.src_added: column extra, which a model reads, was added, dropped, renamed, or given another type, and slot src_added holds changes from before and after that. slip-stream follows column changes from slice 4.7."
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_generated_column_no_model_names_is_not_read() {
    let server = blocking(PgServer::shared);
    sql(
        server,
        "create table src_generated (id bigint primary key, n int,
           total int generated always as (n * 2) stored);
         insert into src_generated (id, n) values (1, 5);
         create publication src_generated for table src_generated;",
    );
    let _slot = Slot::logical(server, "src_generated");
    let mut f = StreamFixture::new(server, "src_generated", "src_generated", "src_generated");
    f.with_models(&[("m", "select id, n from src_generated")]);
    let mut source = connect_to(&f).await;

    let batch = source.read_rows(0, None).await.unwrap().unwrap();
    assert_eq!(batch.column_specs(), source.plan().tables[0].columns);
    assert_eq!(batch.columns(), ["id", "n"]);
    assert_eq!(show_rows(&batch), ["insert 1 5"]);
}

/// A row read from the table and the same row from the stream give the same
/// batch: the same kinds, text forms, and type hints.
#[tokio::test(flavor = "multi_thread")]
async fn rows_read_carry_the_same_text_as_the_stream() {
    let server = blocking(PgServer::shared);
    sql(
        server,
        "create type src_same_mood as enum ('happy', 'sad');
         create table src_same (id bigint primary key, s smallint, i int, b boolean,
           n numeric, n2 numeric(10,2), ts timestamptz, t3 timestamp(3), d date, iv interval,
           j jsonb, by bytea, t text, v varchar(5), ia int[], ta text[], u uuid, m src_same_mood);
         alter table src_same replica identity full;
         create publication src_same for table src_same;",
    );
    let _slot = Slot::logical(server, "src_same");
    sql(
        server,
        r#"insert into src_same values
        (1, -32768, -2147483648, true, -123456789012345678901234567890.123456789, -99999999.99,
         '1970-01-01 00:00:00.123456+00', '2000-02-29 23:59:59.999', '2000-02-29',
         '-1 year 2 mons 3 days 04:05:06.789', '{"a": [1, 2, {"b": null}], "c": "d"}',
         '\x00ff10', E'it''s "quoted" \\ back\nslash \U0001F600 emoji', 'abcde',
         '{1,NULL,3}', '{"a b","c\"d",NULL,"NULL"}', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 'sad')"#,
    );
    let mut source = connect(server, "src_same").await;

    let read = source.read_rows(0, None).await.unwrap().unwrap();
    start(&mut source).await.unwrap();
    let (_, streamed, _) = transaction_batches(&mut source).await;
    let [streamed] = &streamed[..] else {
        panic!("the insert came as {} batches", streamed.len());
    };
    assert_eq!(show_rows(&read), show_rows(streamed));
    assert_eq!(read.column_specs(), streamed.column_specs());
    tokio::time::timeout(TIMEOUT, source.shutdown())
        .await
        .expect("shutdown returned");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_fill_end_is_at_or_past_every_commit_a_read_saw() {
    let server = blocking(PgServer::shared);
    sql(
        server,
        "create table src_fill_end (id bigint primary key);
         create publication src_fill_end for table src_fill_end;",
    );
    let _slot = Slot::logical(server, "src_fill_end");
    let mut source = connect(server, "src_fill_end").await;

    sql(server, "insert into src_fill_end values (1)");
    // the insert's commit is flushed by now, and ends at or before this
    let before = wal_lsn(server, "flush");
    let read = source.read_rows(0, None).await.unwrap().unwrap();
    assert_eq!(show_rows(&read), ["insert 1"]);
    let end = source.fill_end().await.unwrap();
    let after = wal_lsn(server, "insert");
    assert!(
        before <= end && end <= after,
        "the fill end {} is not between {} and {}",
        lsn::show(end),
        lsn::show(before),
        lsn::show(after)
    );
}

/// The insert position skips the next page's header when the last record ends
/// at a page boundary. The stream of a source nobody writes to stops at the
/// record's end, so a fill end past it would never be reached.
#[tokio::test(flavor = "multi_thread")]
async fn the_fill_end_is_never_past_the_last_record() {
    let server = blocking(|| PgServer::start(&[], &[]));
    sql(
        &server,
        "create table src_boundary (id bigint primary key);
         create publication src_boundary for table src_boundary;",
    );
    sql(
        &server,
        "select pg_create_logical_replication_slot('src_boundary', 'pgoutput')",
    );
    let mut source = connect(&server, "src_boundary").await;
    blocking(|| server.end_wal_at_a_page_boundary());
    let flushed = wal_lsn(&server, "flush");
    assert_eq!(source.fill_end().await.unwrap(), flushed);
    drop(source);
    blocking(|| drop(server));
}

/// Both sessions sit idle for long stretches during a fill: the replication
/// session until the stream starts, and the reader between reads.
#[tokio::test(flavor = "multi_thread")]
async fn a_role_with_a_short_idle_session_timeout_keeps_both_sessions() {
    let server = blocking(PgServer::shared);
    sql(
        server,
        &format!(
            "create table src_idle_timeout (id bigint primary key);
             insert into src_idle_timeout values (1);
             create publication src_idle_timeout for table src_idle_timeout;
             create role fill_idle login replication password '{PG_PASSWORD}';
             grant select on src_idle_timeout to fill_idle;
             alter role fill_idle set idle_session_timeout = '300ms';"
        ),
    );
    let _slot = Slot::logical(server, "src_idle_timeout");
    let mut f = StreamFixture::new(
        server,
        "src_idle_timeout",
        "src_idle_timeout",
        "src_idle_timeout",
    );
    f.replace("user = \"postgres\"", "user = \"fill_idle\"");
    let mut source = connect_to(&f).await;

    tokio::time::sleep(Duration::from_secs(1)).await;
    let read = source.read_rows(0, None).await.unwrap().unwrap();
    assert_eq!(show_rows(&read), ["insert 1"]);
    start(&mut source).await.unwrap();
    tokio::time::timeout(TIMEOUT, source.shutdown())
        .await
        .expect("shutdown returned");
}

/// The slot's `safe_wal_size` and `wal_status` now, as the admin sees them.
fn slot_room(server: &PgServer, slot: &str) -> (Option<i64>, Option<String>) {
    blocking(|| {
        let row = server
            .admin()
            .query_one(
                "select safe_wal_size, wal_status from pg_replication_slots where slot_name = $1",
                &[&slot],
            )
            .unwrap();
        (row.get(0), row.get(1))
    })
}

/// Writes a row to `fill_room_wal`, then moves the WAL on to its next
/// segment, which the slot must keep too: with 1 MB segments, the slot's room
/// shrinks by about 1 MB.
fn next_segment(server: &PgServer) {
    sql(server, "insert into fill_room_wal values (1)");
    sql(server, "select pg_switch_wal()");
}

/// Moves the WAL on a segment at a time until the slot's room passes `below`.
fn shrink_until(server: &PgServer, slot: &str, below: impl Fn(i64) -> bool) {
    for _ in 0..100 {
        let (room, status) = slot_room(server, slot);
        let room = room.unwrap_or_else(|| panic!("slot {slot} has no room: {status:?}"));
        if below(room) {
            return;
        }
        next_segment(server);
    }
    panic!("the room of slot {slot} never shrank enough");
}

/// W1 and S21 need a small `max_slot_wal_keep_size`, and W2 needs
/// `idle_replication_slot_timeout`: both are server-wide, so this test has
/// its own server. A limit of 16 MB of 1 MB segments starts with 15 to 17 MB
/// of room, so after whole segments the room passes a quarter at 3 or 4 MB
/// and a tenth at 1 MB, each while the slot still keeps its WAL.
#[tokio::test(flavor = "multi_thread")]
async fn the_fill_reports_the_slots_room_and_warns_as_it_shrinks() {
    let server =
        blocking(|| PgServer::start(&["--wal-segsize=1"], &[("max_slot_wal_keep_size", "16MB")]));
    let idle_timeout = server.version_num >= 180000;
    if idle_timeout {
        sql(
            &server,
            "ALTER SYSTEM SET idle_replication_slot_timeout = '1d'",
        );
        sql(&server, "SELECT pg_reload_conf()");
    }
    sql(
        &server,
        "create table fill_room (id bigint primary key);
         create publication fill_room for table fill_room;
         create table fill_room_wal (n int);",
    );
    // its own statement: a transaction that wrote cannot create a logical slot
    sql(
        &server,
        "select pg_create_logical_replication_slot('fill_room', 'pgoutput')",
    );
    let mut source = connect(&server, "fill_room").await;

    let begun = source
        .begin_fill(FillStage::Reading { rows_read: 0 })
        .await
        .unwrap();
    assert!(begun.status.contains("can hold"), "{}", begun.status);
    if idle_timeout {
        assert_eq!(
            begun.warnings,
            [
                "idle_replication_slot_timeout is 1d on the source, and nothing reads replication slot fill_room while slip-stream reads the tables (their row count is unknown), nor while it writes the copies. If the slot goes unread for longer than that, counted from when it was made or last read, a checkpoint invalidates it and the copy must start over. Turn the timeout off, or raise it to cover the longer of the two:\n  ALTER SYSTEM SET idle_replication_slot_timeout = 0;\n  SELECT pg_reload_conf();\n  Managed Postgres services set it in their parameter settings. slip-stream keeps going and needs no restart."
            ]
        );
    } else {
        assert_eq!(begun.warnings, Vec::<String>::new());
    }
    // read after the source's own reading, so it is no larger than that
    let (start, _) = slot_room(&server, "fill_room");
    let start = start.unwrap();

    let reading = FillStage::Reading { rows_read: 1 };
    shrink_until(&server, "fill_room", |room| room * 4 < start);
    let report = source.check_fill(reading).await.unwrap();
    assert!(report.status.contains("can hold"), "{}", report.status);
    let [warning] = &report.warnings[..] else {
        panic!("{:?}", report.warnings);
    };
    assert!(
        warning.starts_with("replication slot fill_room can hold only"),
        "{warning}"
    );
    let again = source.check_fill(reading).await.unwrap();
    assert_eq!(again.warnings, Vec::<String>::new());

    shrink_until(&server, "fill_room", |room| room * 10 < start);
    let report = source.check_fill(reading).await.unwrap();
    let [warning] = &report.warnings[..] else {
        panic!("{:?}", report.warnings);
    };
    assert!(
        warning.starts_with("replication slot fill_room can hold only"),
        "{warning}"
    );

    // past the limit, the next checkpoint invalidates the slot
    let mut status = None;
    for _ in 0..20 {
        status = slot_room(&server, "fill_room").1;
        if status.as_deref() == Some("lost") {
            break;
        }
        next_segment(&server);
        sql(&server, "checkpoint");
    }
    assert_eq!(status.as_deref(), Some("lost"));
    let error = source.check_fill(reading).await.unwrap_err();
    assert!(
        matches!(
            &error,
            StreamError::SlotLost {
                loss: SlotLoss::WalRemoved { .. },
                ..
            }
        ),
        "{error:?}"
    );
    let text = error.to_string();
    assert!(
        text.contains("ALTER SYSTEM SET max_slot_wal_keep_size"),
        "{text}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn without_a_limit_the_fill_says_the_disk_is_the_limit() {
    let server = blocking(PgServer::shared);
    sql(
        server,
        "create table src_no_limit (id bigint primary key);
         create publication src_no_limit for table src_no_limit;",
    );
    let _slot = Slot::logical(server, "src_no_limit");
    let mut source = connect(server, "src_no_limit").await;

    let begun = source
        .begin_fill(FillStage::Reading { rows_read: 0 })
        .await
        .unwrap();
    assert!(
        begun.status.contains("max_slot_wal_keep_size is -1"),
        "{}",
        begun.status
    );
    assert_eq!(begun.warnings, Vec::<String>::new());
    let report = source.check_fill(FillStage::CopiesCatchUp).await.unwrap();
    assert!(
        report.status.starts_with("the slot holds ") && !report.status.contains("can hold"),
        "{}",
        report.status
    );
    assert_eq!(report.warnings, Vec::<String>::new());
}

/// Another consumer, played here by an admin advancing the slot, moves its
/// confirmed position between startup and `start`.
#[tokio::test(flavor = "multi_thread")]
async fn a_slot_another_consumer_moved_is_s20() {
    let server = blocking(PgServer::shared);
    sql(
        server,
        "create table src_moved (id bigint primary key);
         create publication src_moved for table src_moved;",
    );
    let _slot = Slot::logical(server, "src_moved");
    let mut source = connect(server, "src_moved").await;

    sql(server, "insert into src_moved values (1)");
    sql(
        server,
        "select pg_replication_slot_advance('src_moved', pg_current_wal_lsn())",
    );
    let error = start(&mut source).await.unwrap_err();
    let StreamError::SlotMoved { startup, now, .. } = &error else {
        panic!("{error:?}");
    };
    assert_eq!(*startup, source.startup().confirmed);
    assert!(now > startup, "{now:?} is not past {startup:?}");
    let text = error.to_string();
    assert!(text.contains("moved from"), "{text}");
}

/// What the source says of going on from `saved`, with the records `state` has.
async fn check_resume(
    source: &mut PostgresSource,
    state: &State,
    saved: Position,
    destination: Option<Position>,
) -> Result<(), ResumeFault> {
    let records = state.records();
    let resume = Resume {
        saved,
        destination,
        records: &records,
    };
    match source.check_resume(&resume).await {
        Ok(()) => Ok(()),
        Err(ResumeError::Source(StreamError::Resume(fault))) => Err(fault),
        Err(error) => panic!("the slot was not judged: {error:?}"),
    }
}

/// Another program, played here by an admin, moves the slot while slip-stream is
/// stopped.
#[tokio::test(flavor = "multi_thread")]
async fn a_resume_is_judged_against_the_slot() {
    let server = blocking(PgServer::shared);
    sql(
        server,
        "create table src_resume (id bigint primary key);
         create publication src_resume for table src_resume;",
    );
    let slot = Slot::logical(server, "src_resume");
    let mut source = connect(server, "src_resume").await;
    let dir = tempfile::tempdir().unwrap();
    let mut state = new_state(&mut source, dir.path()).await;
    let first = state.saved().position;
    assert_eq!(first, slot.confirmed_flush_lsn());
    assert_eq!(check_resume(&mut source, &state, first, None).await, Ok(()));
    source.shutdown().await;

    sql(server, "insert into src_resume values (1)");
    sql(
        server,
        "select pg_replication_slot_advance('src_resume', pg_current_wal_lsn())",
    );
    sql(server, "insert into src_resume values (2)");
    let confirmed = slot.confirmed_flush_lsn();
    let mut source = connect(server, "src_resume").await;
    let head = source.startup().head;
    assert!(first < confirmed && confirmed < head);

    // S29
    let past = ResumeFault::SlotPast {
        confirmed,
        saved: first,
    };
    let judged = check_resume(&mut source, &state, first, Some(head)).await;
    assert_eq!(judged, Err(past));

    // S30, until the state has that the slot was seen there
    let replaced = ResumeFault::SlotReplaced {
        confirmed,
        saved: head,
    };
    let judged = check_resume(&mut source, &state, head, Some(head)).await;
    assert_eq!(judged, Err(replaced));
    state.save(head, source.remember(head)).await.unwrap();
    let judged = check_resume(&mut source, &state, head, Some(head)).await;
    assert_eq!(judged, Ok(()));

    // S28
    let position = lsn::position(lsn::lsn(head) + (1 << 20));
    let behind = ResumeFault::SourceBehind {
        head,
        position,
        waited: None,
    };
    let started = Instant::now();
    let judged = check_resume(&mut source, &state, head, Some(position)).await;
    let took = started.elapsed();
    assert_eq!(judged, Err(behind));
    assert!(took < Duration::from_secs(1), "took {took:?}");

    // S27, as after a failover
    let source_timeline = source.startup().timeline;
    let other = RecordChange::Put {
        key: b"t".to_vec(),
        value: (source_timeline + 1).to_be_bytes().to_vec(),
    };
    state.save(head, vec![other]).await.unwrap();
    let timeline = ResumeFault::Timeline {
        recorded: source_timeline + 1,
        source: source_timeline,
    };
    let judged = check_resume(&mut source, &state, head, Some(position)).await;
    assert_eq!(judged, Err(timeline));

    // Where it was told to be last goes with the next position.
    source.confirm(head);
    let told = |change: &RecordChange| match change {
        RecordChange::Put { key, .. } => key.ends_with(&head.to_bytes()),
        RecordChange::DeleteRange { .. } => false,
    };
    assert!(source.remember(position).iter().any(told));
    source.shutdown().await;
}

/// The run before may have died between its last save and the confirmation. The start
/// then tells the slot what was saved, and a crash of the source can still put it back
/// to where it was found: the next save has to remember both.
#[tokio::test(flavor = "multi_thread")]
async fn a_start_tells_the_slot_the_saved_position() {
    let server = blocking(PgServer::shared);
    sql(
        server,
        "create table src_told (id bigint primary key);
         create publication src_told for table src_told;",
    );
    let slot = Slot::logical(server, "src_told");
    sql(server, "insert into src_told values (1)");
    let mut source = connect(server, "src_told").await;
    let (found, saved) = (source.startup().confirmed, source.startup().head);
    assert!(found < saved, "{found:?} is not before {saved:?}");
    let remembers = |source: &mut PostgresSource, position: Position| {
        let changes = source.remember(lsn::position(lsn::lsn(saved) + 1));
        changes.iter().any(|change| match change {
            RecordChange::Put { key, .. } => key.ends_with(&position.to_bytes()),
            RecordChange::DeleteRange { .. } => false,
        })
    };
    assert!(remembers(&mut source, found) && !remembers(&mut source, saved));

    source.start(saved).await.unwrap();
    assert!(remembers(&mut source, found) && remembers(&mut source, saved));
    let deadline = Instant::now() + TIMEOUT;
    while slot.confirmed_flush_lsn() != saved {
        assert!(
            Instant::now() < deadline,
            "the slot was not told {}",
            lsn::show(saved)
        );
        // the client goes on only as long as somebody reads
        let _ = tokio::time::timeout(Duration::from_millis(50), source.next()).await;
    }

    // Once a later one was saved with them, only that one is news.
    let later = lsn::position(lsn::lsn(saved) + 1);
    source.confirm(later);
    assert!(!remembers(&mut source, found) && !remembers(&mut source, saved));
    source.shutdown().await;
}

/// The error that ends the stream, with nothing but progress before it.
async fn stream_error(source: &mut PostgresSource) -> StreamError {
    loop {
        match tokio::time::timeout(TIMEOUT, source.next()).await {
            Ok(Ok(Some(SourceEvent::Progress { .. }))) => {}
            Ok(Err(error)) => return error,
            other => panic!("expected the stream to stop, got {other:?}"),
        }
    }
}

/// Runs a query of one value as the superuser.
fn query<T: for<'a> ::postgres::types::FromSql<'a>>(server: &PgServer, text: &str) -> T {
    blocking(|| server.admin().query_one(text, &[]).unwrap().get(0))
}

/// Postgres can stream a transaction before anyone else sees what it did, here
/// because its commit waits for a synchronous standby. The catalog then still
/// has the names from before it, so the columns look unchanged.
#[tokio::test(flavor = "multi_thread")]
async fn the_catalog_is_read_once_the_streamed_transaction_shows_in_it() {
    let server = blocking(|| PgServer::start(&[], &[]));
    sql(
        &server,
        "create table src_unseen (id bigint primary key, a int, b int);
         create publication src_unseen for table src_unseen;",
    );
    sql(
        &server,
        "select pg_create_logical_replication_slot('src_unseen', 'pgoutput')",
    );
    let mut f = StreamFixture::new(&server, "src_unseen", "src_unseen", "src_unseen");
    f.with_models(&[("m", "select id, a from src_unseen")]);
    let mut source = connect_to(&f).await;
    start(&mut source).await.unwrap();
    sql(&server, "insert into src_unseen values (1, 5, 50)");
    let (_, batches, _) = transaction_batches(&mut source).await;
    assert_eq!(show_rows(&batches[0]), ["insert 1 5"]);

    blocking(|| server.commits_wait_for("nobody"));
    let deadline = Instant::now() + TIMEOUT;
    let mut session = blocking(|| server.admin());
    let writer = thread::spawn(move || {
        let swapped = session.batch_execute(
            "alter table src_unseen rename a to spare; alter table src_unseen rename b to a;
             alter table src_unseen rename spare to b; insert into src_unseen values (2, 60, 6)",
        );
        swapped.unwrap();
    });
    let waiting = "select exists (select 1 from pg_stat_activity where wait_event = 'SyncRep')";
    while !query::<bool>(&server, waiting) {
        assert!(Instant::now() < deadline, "the commit did not wait");
        thread::sleep(Duration::from_millis(10));
    }
    // What `next` gives meanwhile, dropped each time as the engine drops it, and
    // what it gives after. Looked at only once the server is gone: it waits for
    // the source to let go of it.
    let mut early = Vec::new();
    for _ in 0..20 {
        match tokio::time::timeout(Duration::from_millis(50), source.next()).await {
            Err(_) | Ok(Ok(Some(SourceEvent::Progress { .. }))) => {}
            Ok(event) => early.push(format!("{event:?}")),
        }
    }
    // the swap does not show: the second column still has its old name
    let second: String = query(
        &server,
        "select attname::text from pg_attribute where attrelid = 'src_unseen'::regclass and attnum = 2",
    );
    blocking(|| server.commits_wait_no_more());
    let mut late = String::new();
    while late.is_empty() && Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_secs(5), source.next()).await {
            Ok(Ok(Some(SourceEvent::Progress { .. }))) => {}
            event => late = format!("{event:?}"),
        }
    }
    writer.join().unwrap();
    source.shutdown().await;
    blocking(|| drop(server));
    assert_eq!(second, "a", "the commit showed at once");
    assert_eq!(early, Vec::<String>::new());
    assert!(
        late.contains(r#"ColumnChanged { table: TableName { schema: "public", name: "src_unseen" }, column: "a""#),
        "{late}"
    );
}

/// The reader has nothing to do once the stream runs, so its session may be long
/// gone when a table is next altered.
#[tokio::test(flavor = "multi_thread")]
async fn a_reader_whose_session_ended_is_opened_again() {
    let server = blocking(PgServer::shared);
    let role = |name: &str| {
        format!(
            "create table {name} (id bigint primary key, n int);
             create publication {name} for table {name};
             create role {name} login replication password '{PG_PASSWORD}';
             grant select on {name} to {name};"
        )
    };
    let end_reader = |name: &str| {
        let gone = format!(
            "select count(*) from pg_stat_activity where usename = '{name}' and backend_type = 'client backend'"
        );
        let end = format!(
            "select pg_terminate_backend(pid) from pg_stat_activity where usename = '{name}' and backend_type = 'client backend'"
        );
        assert_eq!(query::<i64>(server, &gone), 1);
        assert!(query::<bool>(server, &end));
        let deadline = Instant::now() + TIMEOUT;
        while query::<i64>(server, &gone) > 0 {
            assert!(Instant::now() < deadline, "the reader of {name} goes on");
            thread::sleep(Duration::from_millis(10));
        }
    };
    for (name, still_let_in) in [("src_reopened", true), ("src_kept_out", false)] {
        sql(server, &role(name));
        let _slot = Slot::logical(server, name);
        let mut f = StreamFixture::new(server, name, name, name);
        f.replace("user = \"postgres\"", &format!("user = \"{name}\""));
        let mut source = connect_to(&f).await;
        start(&mut source).await.unwrap();
        end_reader(name);
        if !still_let_in {
            sql(server, &format!("alter role {name} nologin"));
        }
        sql(server, &format!("insert into {name} values (1, 10)"));
        if still_let_in {
            let (_, batches, _) = transaction_batches(&mut source).await;
            assert_eq!(show_rows(&batches[0]), ["insert 1 10"]);
            // and again, at another change of the table
            end_reader(name);
            sql(server, &format!("alter table {name} add more int"));
            sql(server, &format!("insert into {name} values (2, 20, 5)"));
            let (_, batches, _) = transaction_batches(&mut source).await;
            assert_eq!(show_rows(&batches[0]), ["insert 2 20"]);
        } else {
            let at = format!("{name}@127.0.0.1:{}/slip", server.port);
            assert_eq!(
                stream_error(&mut source).await.to_string(),
                format!(
                    "public.{name} may have changed, and slip-stream cannot read its columns and key from {at}: it rejected the login: role \"{name}\" is not permitted to log in. It does not go on unchecked, because its key or a column it copies could be another one by now. The next start resumes the copy."
                )
            );
        }
    }
}

/// Calls `next` and drops it every 500 ms, as the engine does whenever a timer
/// of its own comes due, until it ends the stream or `limit` has passed.
async fn error_between_timers(source: &mut PostgresSource, limit: Duration) -> Option<StreamError> {
    let deadline = Instant::now() + limit;
    while Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(500), source.next()).await {
            Err(_) | Ok(Ok(Some(SourceEvent::Progress { .. }))) => {}
            Ok(Err(error)) => return Some(error),
            Ok(other) => panic!("expected the stream to stop, got {other:?}"),
        }
    }
    None
}

/// The reader's process and the one that takes new sessions both hang, while the
/// one that streams goes on.
#[tokio::test(flavor = "multi_thread")]
async fn a_server_that_stops_answering_ends_the_run_at_the_limit() {
    let server = blocking(|| PgServer::start(&[], &[]));
    sql(
        &server,
        "create table src_hung (id bigint primary key);
         create publication src_hung for table src_hung;",
    );
    sql(
        &server,
        "select pg_create_logical_replication_slot('src_hung', 'pgoutput')",
    );
    let mut source = connect(&server, "src_hung")
        .await
        .answer_within(Duration::from_secs(2));
    start(&mut source).await.unwrap();
    let reader: i32 = query(
        &server,
        "select pid from pg_stat_activity where application_name = 'slip-stream' and backend_type = 'client backend'",
    );
    let parent = std::fs::read_to_string(server.dir.join("data/postmaster.pid")).unwrap();
    let parent: i32 = parent.lines().next().unwrap().trim().parse().unwrap();
    sql(&server, "insert into src_hung values (1)");
    for pid in [reader, parent] {
        signal(pid, "-STOP");
    }
    let started = Instant::now();
    let next = error_between_timers(&mut source, Duration::from_secs(10)).await;
    let took = started.elapsed();
    // what the engine asks at a progress line of the catch-up
    let check = source.check_fill(FillStage::CopiesCatchUp);
    let check = tokio::time::timeout(Duration::from_secs(10), check).await;
    for pid in [parent, reader] {
        signal(pid, "-CONT");
    }
    source.shutdown().await;
    let at = format!("postgres@127.0.0.1:{}/slip", server.port);
    blocking(|| drop(server));

    let next = next.expect("`next` gave up").to_string();
    assert_eq!(
        next,
        format!(
            "public.src_hung may have changed, and slip-stream cannot read its columns and key from {at}: no answer within 2 s. It does not go on unchecked, because its key or a column it copies could be another one by now. The next start resumes the copy."
        )
    );
    assert!(took < Duration::from_secs(5), "took {took:?}");
    let check = check
        .expect("`check_fill` gave up")
        .unwrap_err()
        .to_string();
    assert_eq!(
        check,
        "cannot check the replication slot: no answer within 2 s"
    );
}

/// Only the streamed transaction can hide what the check looks for. A later one
/// that locks the table is no reason to hold the stream, however long it takes.
#[tokio::test(flavor = "multi_thread")]
async fn another_transactions_lock_does_not_hold_the_stream() {
    let server = blocking(PgServer::shared);
    sql(
        server,
        "create table src_locked (id bigint primary key);
         create publication src_locked for table src_locked;",
    );
    let _slot = Slot::logical(server, "src_locked");
    let mut source = connect(server, "src_locked").await;
    start(&mut source).await.unwrap();
    sql(server, "insert into src_locked values (1)");
    let mut other = blocking(|| server.admin());
    blocking(|| {
        let altered = other.batch_execute("begin; alter table src_locked add later int");
        altered.unwrap();
    });
    let read = tokio::time::timeout(Duration::from_secs(5), transaction_batches(&mut source)).await;
    blocking(move || drop(other));
    let (_, batches, _) = read.expect("the row arrived while the table was locked");
    assert_eq!(show_rows(&batches[0]), ["insert 1"]);
}

/// R4 for table `public.{name}`, whose key was `keys`, such as `(a) and is now (b)`.
fn r4(name: &str, keys: &str) -> String {
    format!(
        "public.{name}: its key was {keys}, and slot {name} holds changes from before and after that. slip-stream cannot follow a change of a table's key."
    )
}

/// What the startup checks call the table's key has to stay that, whatever the
/// index is called and however often it is made again. No row changes here, so
/// the stream would say nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_changed_before_the_stream_starts_is_r4() {
    let server = blocking(PgServer::shared);
    // what the table has at first, what is run then, and what R4 says of its key
    let by_ref = "alter table {t} replica identity using index {t}_ref";
    let full = "alter table {t} replica identity full";
    let cases = [
        // more columns, fewer, others, and another order
        (
            full,
            "drop constraint {t}_pkey, add primary key (a, b, c)",
            Some("(a, b) and is now (a, b, c)"),
        ),
        (
            full,
            "drop constraint {t}_pkey, add primary key (a)",
            Some("(a, b) and is now (a)"),
        ),
        (
            full,
            "drop constraint {t}_pkey, add primary key (a, c)",
            Some("(a, b) and is now (a, c)"),
        ),
        (
            full,
            "drop constraint {t}_pkey, add primary key (b, a)",
            Some("(a, b) and is now (b, a)"),
        ),
        (
            "",
            "drop constraint {t}_pkey, add primary key (b, a)",
            Some("(a, b) and is now (b, a)"),
        ),
        // none any more, or one that lets two rows share a key for a while
        (
            full,
            "drop constraint {t}_pkey",
            Some("(a, b) and is now gone"),
        ),
        (
            full,
            "drop constraint {t}_pkey, add primary key (a, b) deferrable",
            Some("(a, b) and is now a deferrable primary key"),
        ),
        (
            "",
            "replica identity nothing",
            Some("(a, b) and is now gone"),
        ),
        // the replica identity's index is the key, not the primary key
        (
            "",
            "replica identity using index {t}_ref",
            Some("(a, b) and is now (c)"),
        ),
        (
            by_ref,
            "replica identity full",
            Some("(c) and is now (a, b)"),
        ),
        (by_ref, "drop constraint {t}_pkey", None),
        // the same key
        ("", "replica identity full", None),
        (full, "replica identity default", None),
        ("", "replica identity using index {t}_same", None),
        (
            full,
            "drop constraint {t}_pkey, add constraint other primary key (a, b)",
            None,
        ),
    ];
    let change = |name: &str, text: &str| match text {
        "" => {}
        _ => sql(server, &text.replace("{t}", name)),
    };
    for (i, (setup, alter, keys)) in cases.into_iter().enumerate() {
        let name = format!("src_key_{i}");
        change(
            &name,
            "create table {t} (a int, b int, c int not null, primary key (a, b));
             create unique index {t}_ref on {t} (c);
             create unique index {t}_same on {t} (a, b);
             create publication {t} for table {t}",
        );
        change(&name, setup);
        let _slot = Slot::logical(server, &name);
        let mut source = connect(server, &name).await;
        change(&name, &format!("alter table {{t}} {alter}"));
        let started = start(&mut source).await;
        source.shutdown().await;
        let error = started.err().map(|error| error.to_string());
        let expected = keys.map(|keys| r4(&name, keys));
        assert_eq!(error, expected, "{setup:?}, then {alter:?}");
    }

    // the index that gave the key is gone, and the identity still names it
    let name = "src_key_gone";
    change(
        name,
        "create table {t} (a int primary key, c int not null); create unique index {t}_ref on {t} (c);
         create publication {t} for table {t}",
    );
    change(name, by_ref);
    let _slot = Slot::logical(server, name);
    let mut source = connect(server, name).await;
    change(name, "drop index {t}_ref");
    let error = start(&mut source).await.unwrap_err();
    source.shutdown().await;
    assert_eq!(error.to_string(), r4(name, "(c) and is now gone"));
}

/// The fill asks for the rows after the last key, in the key column's own order.
/// In another order, rows that were not read yet can come before that key.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_whose_collation_changed_during_the_fill_stops_before_the_stream() {
    let server = blocking(PgServer::shared);
    let table = |t: &str| {
        sql(
            server,
            &format!(
                "create table {t} (code text collate \"en-x-icu\" primary key, note text);
                 alter table {t} replica identity full;
                 insert into {t} (code) values ('a'), ('A'), ('b'), ('B');
                 create publication {t} for table {t};"
            ),
        );
        Slot::logical(server, t)
    };
    let recollate = |t: &str, column: &str| {
        let change = format!("alter table {t} alter {column} type text collate \"C\"");
        sql(server, &change);
    };

    let t = "src_collation";
    let _slot = table(t);
    let mut source = connect(server, t).await;
    let page = source.read_rows_up_to(0, None, 3).await.unwrap().unwrap();
    assert_eq!(
        show_rows(&page),
        [
            r#"insert "a" null"#,
            r#"insert "A" null"#,
            r#"insert "b" null"#
        ]
    );
    recollate(t, "code");
    // the row with key B is not after b any more
    let after = RowKey(vec![KeyValue::Text("b".into())]);
    let rest = source.read_rows_up_to(0, Some(&after), 3).await.unwrap();
    assert!(rest.is_none(), "{:?}", rest.as_ref().map(show_rows));
    let error = start(&mut source).await.unwrap_err();
    source.shutdown().await;
    assert_eq!(
        error.to_string(),
        format!(
            "public.{t}: the collation of key column code changed while its rows were copied, so rows may be missing."
        )
    );

    // The order of another column does not matter, nor does the key's once the
    // stream has started: it tells rows apart by equality.
    let t = "src_collation_other";
    let _slot = table(t);
    let mut source = connect(server, t).await;
    source.read_rows(0, None).await.unwrap();
    recollate(t, "note");
    start(&mut source).await.unwrap();
    recollate(t, "code");
    sql(server, &format!("insert into {t} (code) values ('c')"));
    let (_, batches, _) = transaction_batches(&mut source).await;
    assert_eq!(show_rows(&batches[0]), [r#"insert "c" null"#]);
    source.shutdown().await;

    // Nor in a run that goes on after an earlier one has read every row.
    let t = "src_collation_read";
    let _slot = table(t);
    let mut source = connect(server, t).await;
    recollate(t, "code");
    start(&mut source).await.unwrap();
    source.shutdown().await;
}

/// The key comes from the replica identity's index, or with `FULL` from the
/// primary key. Here both are the same one, so changing over is no change,
/// whenever slip-stream looks.
#[tokio::test(flavor = "multi_thread")]
async fn a_replica_identity_that_changes_while_it_is_read_is_no_other_key() {
    const TIMES: usize = 1500;
    let server = blocking(PgServer::shared);
    let t = "src_flips";
    sql(
        server,
        &format!(
            "create table {t} (id int primary key); create unique index {t}_i on {t} (id);
             create publication {t} for table {t};"
        ),
    );
    let _slot = Slot::logical(server, t);
    let mut source = connect(server, t).await;
    start(&mut source).await.unwrap();
    let mut session = blocking(|| server.admin());
    let writer = thread::spawn(move || {
        for i in 0..TIMES {
            let identity = match i % 2 {
                0 => format!("using index {t}_i"),
                _ => "full".to_string(),
            };
            let change = format!("alter table {t} replica identity {identity}");
            let alone = one_at_a_time();
            session.batch_execute(&change).unwrap();
            drop(alone);
            let row = format!("insert into {t} values ({i})");
            session.batch_execute(&row).unwrap();
        }
    });
    let mut rows = 0;
    let stopped = loop {
        match tokio::time::timeout(TIMEOUT, source.next()).await {
            Ok(Ok(Some(SourceEvent::Changes(changes)))) => rows += changes.batch.num_rows(),
            Ok(Ok(Some(_))) => {}
            Ok(ended) => break Some(format!("after {rows} rows: {ended:?}")),
            Err(_) => break Some(format!("no event after {rows} rows")),
        }
        if rows == TIMES {
            break None;
        }
    };
    blocking(|| writer.join().unwrap());
    source.shutdown().await;
    assert_eq!(stopped, None);
}

/// The session that streams sits idle while the tables are copied, for hours at
/// times. A firewall can forget it, and then lets no answer through.
#[tokio::test(flavor = "multi_thread")]
async fn a_server_that_does_not_answer_before_the_stream_ends_the_run_at_the_limit() {
    let server = blocking(|| PgServer::start(&[], &[]));
    let t = "src_silent";
    sql(
        &server,
        &format!("create table {t} (id bigint primary key); create publication {t} for table {t};"),
    );
    let slot = format!("select pg_create_logical_replication_slot('{t}', 'pgoutput')");
    sql(&server, &slot);
    let source = connect(&server, t).await;
    let mut source = source.answer_within(Duration::from_secs(2));
    let session: i32 = query(
        &server,
        "select pid from pg_stat_activity where backend_type = 'walsender'",
    );
    let dir = tempfile::tempdir().unwrap();
    let state = new_state(&mut source, dir.path()).await;
    let records = state.records();
    let behind = Resume {
        saved: state.saved().position,
        destination: Some(lsn::position(u64::MAX)),
        records: &records,
    };
    signal(session, "-STOP");
    let resume = tokio::time::timeout(Duration::from_secs(10), source.check_resume(&behind)).await;
    let started = Instant::now();
    let start = tokio::time::timeout(Duration::from_secs(10), start(&mut source)).await;
    let took = started.elapsed();
    signal(session, "-CONT");
    source.shutdown().await;
    let at = format!("postgres@127.0.0.1:{}/slip", server.port);
    blocking(|| drop(server));

    let Err(ResumeError::Source(error)) = resume.expect("`check_resume` gave up") else {
        panic!("the slot was judged");
    };
    assert_eq!(
        error.to_string(),
        "cannot check where the source's WAL ends: no answer within 2 s"
    );
    let error = start.expect("`start` gave up").unwrap_err();
    assert_eq!(
        error.to_string(),
        format!(
            "cannot check slot {t} and the tables on {at} before the stream starts: no answer within 2 s. A firewall may have dropped the session, which sits idle while the tables are copied. The next start resumes the copy."
        )
    );
    assert!(took < Duration::from_secs(5), "took {took:?}");
}

/// The fill reads on the session that asks what the models mean, and writes some
/// values as the role's own settings say, as the stream does.
#[tokio::test(flavor = "multi_thread")]
async fn asking_what_the_models_mean_leaves_the_sessions_settings_as_they_were() {
    let server = blocking(PgServer::shared);
    let t = "src_settings";
    sql(
        server,
        &format!("create table {t} (id int primary key); create publication {t} for table {t};"),
    );
    let _slot = Slot::logical(server, t);
    let f = StreamFixture::new(server, t, t, t);
    let source = connect_to(&f).await;
    let mut models = source.plan().models.clone();

    let pipeline = f.load().unwrap();
    let SourceKind::Postgres(config) = &pipeline.source.kind;
    let mut options = "-c search_path=pg_temp,public -c lock_timeout=1234".to_string();
    // Postgres 19 knows no other value
    if server.version_num < 190000 {
        options += " -c standard_conforming_strings=off";
    }
    let Ok(client) = open_session(&config.conn, &options).await else {
        panic!("no session");
    };
    let settings = async || {
        let shown = "select current_setting('search_path'), current_setting('lock_timeout'), \
                     current_setting('standard_conforming_strings')";
        let row = client.query_one(shown, &[]).await.unwrap();
        [0, 1, 2].map(|i| row.get::<_, String>(i))
    };
    let before = settings().await;
    assert_eq!(before[..2], ["pg_temp,public", "1234ms"]);
    let described = describe(&client, &mut models, source.tables(), "slip-stream").await;
    described.unwrap();
    assert_eq!(settings().await, before);

    models[0].sql = format!("select nothing from {t}");
    let refused = describe(&client, &mut models, source.tables(), "slip-stream").await;
    let refused = refused.unwrap_err().to_string();
    assert!(refused.contains("\"nothing\" does not exist"), "{refused}");
    assert_eq!(settings().await, before);
}

/// Where a table is in the source's plan.
fn table_at(source: &PostgresSource, name: &str) -> usize {
    let mut tables = source.plan().tables.iter();
    tables.position(|shape| shape.table.name == name).unwrap()
}

/// The transaction id 3, which no server gives to a transaction of its own.
fn long_over() -> TransactionId {
    TransactionId(3u32.to_be_bytes().to_vec())
}

/// Reads the rows with these keys again, last changed by a transaction long over, each as
/// `show_rows` has it, in the order of their texts.
async fn read_again(source: &mut PostgresSource, table: usize, keys: &[RowKey]) -> Vec<String> {
    let asked: Vec<_> = keys.iter().map(|key| (key.clone(), long_over())).collect();
    let read = source.read_again(table, &asked).await.unwrap();
    if let Some(batch) = &read {
        assert_eq!(batch.key(), source.plan().tables[table].key);
    }
    let mut rows = read.as_ref().map(show_rows).unwrap_or_default();
    rows.sort();
    rows
}

/// Of three rows one is gone, and the other two come as the first read gave them, whatever
/// type the key has. (Not a domain over an enum: for that, Postgres finds no operator, here
/// or in the reads in key order.)
#[tokio::test(flavor = "multi_thread")]
async fn rows_are_read_again_by_their_keys() {
    let server = blocking(PgServer::shared);
    sql(
        server,
        "create schema src_ext; create extension hstore schema src_ext;
         create type src_ext.phase as enum ('new', 'it''s \\ paid', 'late');
         create domain src_ext.code as varchar(9) check (value <> 'bad');
         create domain src_ext.pair as int[];",
    );
    // the key's columns, and three keys
    let cases = [
        ("k bigint", ["-9223372036854775808", "7", "1024"]),
        ("k smallint", ["-1", "0", "1"]),
        (
            "k uuid",
            [
                "'00000000-0000-0000-0000-000000000000'",
                "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'",
                "'ffffffff-ffff-ffff-ffff-ffffffffffff'",
            ],
        ),
        (
            "k timestamptz",
            [
                "'-infinity'",
                "'0044-03-15 12:00:00+00 BC'",
                "'2024-02-29 23:59:59.123456+05:30'",
            ],
        ),
        (
            "k timestamp",
            ["'0001-01-01'", "'2024-02-29 01:02:03.4'", "'infinity'"],
        ),
        ("k date", ["'0044-03-15 BC'", "'2024-02-29'", "'infinity'"]),
        ("k time", ["'00:00'", "'12:34:56.789'", "'24:00'"]),
        (
            "k timetz",
            ["'00:00+14'", "'12:34:56.789-03:30'", "'24:00+00'"],
        ),
        (
            "k interval",
            ["'-1 year'", "'1 day 00:00:01'", "'2 mons -3 days'"],
        ),
        (
            "k numeric",
            ["-1.50", "'NaN'", "123456789012345678901234567890.123"],
        ),
        ("k numeric(10,2)", ["-1.50", "0", "99999999.99"]),
        ("k real", ["-0.1", "'NaN'", "'Infinity'"]),
        ("k double precision", ["1e-300", "0.1", "'-Infinity'"]),
        ("k boolean, l int", ["true, 1", "true, 2", "false, 1"]),
        ("k text", ["''", r"'O''Brien \ é'", "' a'"]),
        ("k varchar(9)", ["'a'", "'A'", "'a '"]),
        ("k char(5)", ["'a'", "'ab'", "''"]),
        ("k bytea", [r"'\x'", r"'\x00ff'", r"'\x5c'"]),
        ("k inet", ["'10.0.0.1'", "'10.0.0.1/8'", "'::1'"]),
        ("k int[]", ["'{}'", "'{1,NULL}'", "'[5:6]={1,2}'"]),
        ("k int4range", ["'empty'", "'[1,5)'", "'(,)'"]),
        ("k src_ext.phase", ["'new'", r"'it''s \ paid'", "'late'"]),
        ("k src_ext.code", ["'a'", "'b'", "''"]),
        ("k src_ext.pair", ["'{}'", "'{1,2}'", "'{2,1}'"]),
        ("k src_ext.hstore", ["'a=>1'", "'a=>NULL'", "''"]),
        ("k int, l text", ["1, 'a'", "1, 'b'", "2, 'a'"]),
        (
            "k text, l uuid, m date",
            [
                "'a', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', '2024-02-29'",
                "'a', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', '2024-03-01'",
                "'b', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', '2024-02-29'",
            ],
        ),
    ];
    let mut models = Vec::new();
    for (i, (columns, keys)) in cases.iter().enumerate() {
        let t = format!("src_again_{i}");
        let names: Vec<&str> = columns
            .split(", ")
            .map(|column| column.split(' ').next().unwrap())
            .collect();
        let [a, b, c] = keys;
        sql(
            server,
            &format!(
                "create table {t} ({columns}, note text, n int, primary key ({}));
                 alter table {t} replica identity full;
                 insert into {t} values ({a}, null, 1), ({b}, 'two', 2), ({c}, 'three', 3);",
                names.join(", ")
            ),
        );
        models.push((t.clone(), format!("select * from {t}")));
    }
    sql(
        server,
        "create table src_again_many (n int, region text, primary key (region, n));
         alter table src_again_many replica identity full;
         insert into src_again_many select g, 'r' || g % 3 from generate_series(1, 150) g;",
    );
    models.push(("many".into(), "select * from src_again_many".into()));
    sql(
        server,
        "do $$ begin execute (
           select 'create publication src_again for table ' || string_agg(relname, ', ')
           from pg_class where relname ~ '^src_again_([0-9]+|many)$' and relkind = 'r'
         ); end $$",
    );
    let _slot = Slot::logical(server, "src_again");
    let mut f = StreamFixture::new(server, "src_again_0", "src_again", "src_again");
    let models: Vec<(&str, &str)> = models.iter().map(|(n, m)| (&n[..], &m[..])).collect();
    f.with_models(&models);
    let mut source = connect_to(&f).await;

    for (i, (columns, _)) in cases.iter().enumerate() {
        let t = format!("src_again_{i}");
        let table = table_at(&source, &t);
        let all = source.read_rows_up_to(table, None, 3).await.unwrap();
        let all = all.unwrap();
        let shape = &source.plan().tables[table];
        let keys: Vec<RowKey> = (0..3)
            .map(|row| RowKey::of(&all, &shape.key, row))
            .collect();
        assert_eq!(keys.iter().collect::<HashSet<_>>().len(), 3, "{columns}");
        let mut rows = show_rows(&all);
        rows.sort();
        assert_eq!(
            read_again(&mut source, table, &keys).await,
            rows,
            "{columns}"
        );

        sql(server, &format!("delete from {t} where n = 2"));
        rows.retain(|row| !row.ends_with(" 2"));
        assert_eq!(rows.len(), 2);
        assert_eq!(
            read_again(&mut source, table, &keys).await,
            rows,
            "{columns}"
        );
        sql(server, &format!("delete from {t}"));
        assert_eq!(
            read_again(&mut source, table, &keys).await,
            [""; 0],
            "{columns}"
        );
    }

    // as many as one call may ask for, and nothing besides them
    let table = table_at(&source, "src_again_many");
    let all = source.read_rows_up_to(table, None, READ_AGAIN).await;
    let all = all.unwrap().unwrap();
    assert_eq!(all.num_rows(), READ_AGAIN);
    let key = &source.plan().tables[table].key;
    let keys: Vec<RowKey> = (0..READ_AGAIN)
        .map(|row| RowKey::of(&all, key, row))
        .collect();
    let mut rows = show_rows(&all);
    rows.sort();
    assert_eq!(read_again(&mut source, table, &keys).await, rows);
    assert_eq!(read_again(&mut source, table, &[]).await, [""; 0]);
}

/// The key's type can take two texts for equal that slip-stream tells apart, as the state
/// and the copies do.
#[tokio::test(flavor = "multi_thread")]
async fn a_row_under_another_spelling_is_not_the_one_asked_for() {
    let server = blocking(PgServer::shared);
    sql(
        server,
        "create schema src_spelled; create extension citext schema src_spelled;
         create table src_spelled_n (k numeric primary key, n int);
         create table src_spelled_c (k src_spelled.citext primary key, n int);
         alter table src_spelled_n replica identity full;
         alter table src_spelled_c replica identity full;
         insert into src_spelled_n values (1.0, 1);
         insert into src_spelled_c values ('A', 1);
         create publication src_spelled for table src_spelled_n, src_spelled_c;",
    );
    let _slot = Slot::logical(server, "src_spelled");
    let mut f = StreamFixture::new(server, "src_spelled_n", "src_spelled", "src_spelled");
    f.with_models(&[
        ("n", "select * from src_spelled_n"),
        ("c", "select * from src_spelled_c"),
    ]);
    let mut source = connect_to(&f).await;
    for (name, has, other) in [
        ("src_spelled_n", "1.0", "1.00"),
        ("src_spelled_c", "A", "a"),
    ] {
        let table = table_at(&source, name);
        let key = |text: &str| RowKey(vec![KeyValue::Text(text.into())]);
        let (has, other) = (key(has), key(other));
        let row = read_again(&mut source, table, std::slice::from_ref(&has)).await;
        assert_eq!(row.len(), 1, "{name}");
        let asked = [(other.clone(), long_over())];
        let read = source.read_again(table, &asked).await.unwrap();
        assert!(read.is_none(), "{name}");
        // Both find the row, which has one of the two keys.
        let both = read_again(&mut source, table, &[other, has]).await;
        assert_eq!(both, row, "{name}");
    }
}

/// Postgres streams a transaction whose commit waits for a synchronous standby, and nobody
/// sees yet what it did.
#[tokio::test(flavor = "multi_thread")]
async fn a_row_is_read_only_once_its_transaction_is_over() {
    let server = blocking(|| PgServer::start(&[], &[]));
    let t = "src_again_unseen";
    sql(
        &server,
        &format!(
            "create table {t} (id bigint primary key, note text);
             alter table {t} replica identity full;
             create publication {t} for table {t};
             insert into {t} values (1, 'first'), (2, 'other');"
        ),
    );
    sql(
        &server,
        &format!("select pg_create_logical_replication_slot('{t}', 'pgoutput')"),
    );
    let mut source = connect(&server, t).await;
    start(&mut source).await.unwrap();
    let update = |note: &str| {
        let mut session = blocking(|| server.admin());
        let update = format!("update {t} set note = '{note}' where id = 1");
        thread::spawn(move || session.batch_execute(&update).unwrap())
    };
    let key = |id| RowKey(vec![KeyValue::Int(id)]);
    let seen = || query::<String>(&server, &format!("select note from {t} where id = 1"));

    blocking(|| server.commits_wait_for("nobody"));
    let writer = update("second");
    let id = transaction_id(&mut source).await;
    let before = seen();
    let asked = [(key(1), id.clone()), (key(2), long_over())];
    let (early, late) = {
        let mut reading = pin!(source.read_again(0, &asked));
        let early = tokio::time::timeout(Duration::from_millis(300), &mut reading).await;
        blocking(|| server.commits_wait_no_more());
        let late = match early {
            Ok(_) => None,
            Err(_) => Some(tokio::time::timeout(TIMEOUT, reading).await),
        };
        (early.is_ok(), late)
    };
    blocking(|| writer.join().unwrap());

    // It does not wait forever, and not for a transaction that nobody asked about.
    blocking(|| server.commits_wait_for("nobody"));
    let writer = update("third");
    let unfinished = transaction_id(&mut source).await;
    let limit = Duration::from_secs(1);
    let mut source = source.answer_within(limit);
    let started = Instant::now();
    let asked = [(key(2), id), (key(1), unfinished.clone())];
    let given_up = tokio::time::timeout(TIMEOUT, source.read_again(0, &asked)).await;
    let took = started.elapsed();
    let other = tokio::time::timeout(limit, source.read_again(0, &asked[..1])).await;
    let still = seen();
    blocking(|| server.commits_wait_no_more());
    blocking(|| writer.join().unwrap());
    source.shutdown().await;
    let at = format!("postgres@127.0.0.1:{}/slip", server.port);
    blocking(|| drop(server));

    assert_eq!(before, "first", "the commit showed at once");
    assert!(!early, "it did not wait");
    let late = late.unwrap().expect("it read the rows").unwrap().unwrap();
    let mut late = show_rows(&late);
    late.sort();
    assert_eq!(late, [r#"insert 1 "second""#, r#"insert 2 "other""#]);
    assert_eq!(still, "second", "the commit showed at once");
    let error = given_up.expect("it gave up").unwrap_err();
    let StreamError::RowsUnfinished {
        table,
        at: place,
        application_name,
        xid,
        limit: waited,
    } = &error
    else {
        panic!("{error:?}");
    };
    assert_eq!(table.to_string(), format!("public.{t}"));
    assert_eq!(
        (&place[..], &application_name[..]),
        (&at[..], "slip-stream")
    );
    assert_eq!(xid.to_be_bytes().to_vec(), unfinished.0);
    assert_eq!(*waited, limit);
    assert!((limit..limit * 3).contains(&took), "took {took:?}");
    let other = other.expect("it did not wait").unwrap().unwrap();
    assert_eq!(show_rows(&other), [r#"insert 2 "other""#]);
}

/// The id of the next transaction, which is read to its end.
async fn transaction_id(source: &mut PostgresSource) -> TransactionId {
    let mut found = None;
    loop {
        match next(source).await {
            SourceEvent::Begin { id, .. } => found = Some(id),
            SourceEvent::Commit { .. } => return found.expect("a transaction begins first"),
            _ => {}
        }
    }
}

/// The next event that is no progress.
async fn next_change(source: &mut PostgresSource) -> SourceEvent {
    loop {
        match next(source).await {
            SourceEvent::Progress { .. } => {}
            event => return event,
        }
    }
}

/// The next transaction that the engine does not skip, with `saved` as its saved position.
async fn transaction_from(
    source: &mut PostgresSource,
    saved: Position,
) -> (Vec<SourceChanges>, Position) {
    loop {
        let (commit, changes, end) = transaction_changes(source).await;
        if commit >= saved {
            return (changes, end);
        }
    }
}

/// Wherever the first stream ends, also inside a transaction, the second gives everything
/// after the saved position again.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_can_be_stopped_and_started_again() {
    const TIMES: usize = 20;
    let server = blocking(PgServer::shared);
    let t = "src_twice";
    sql(
        server,
        &format!(
            "create table {t} (id int primary key, big text, n int);
             alter table {t} alter column big set storage external;
             alter table {t} replica identity full;
             create publication {t} for table {t};"
        ),
    );
    let slot = Slot::logical(server, t);
    let mut source = connect(server, t).await;
    // The startup checks refuse a large value without FULL.
    sql(server, &format!("alter table {t} replica identity default"));
    // There is nothing to stop yet, and the session can still start.
    source.stop().await.unwrap();
    start(&mut source).await.unwrap();

    let big = "x".repeat(5000);
    let mut told = 0;
    for i in 1..=TIMES {
        let (a, b) = (1000 + i, 2000 + i);
        let changes = [
            format!("insert into {t} values ({i}, '{big}', 1)"),
            // with values left out, and a row that moves
            format!(
                "insert into {t} values ({a}, '{big}', 1); update {t} set n = 2 where id = {a};
                 update {t} set id = {b} where id = {a}; update {t} set n = 3 where id = {i};"
            ),
            format!("delete from {t} where id = {i}"),
        ];
        sql(server, &changes[0]);
        sql(server, &changes[1]);
        let (_, first, saved) = transaction_changes(&mut source).await;
        assert_eq!(
            show_rows(&first[0].batch),
            [format!("insert {i} {big:?} 1")]
        );
        source.confirm(saved);
        // of the second: nothing, its begin, its rows too, or all of it
        for _ in 0..i % 4 {
            next_change(&mut source).await;
        }
        source.stop().await.unwrap();
        told += usize::from(slot.confirmed_flush_lsn() == saved);
        source.start(saved).await.unwrap();

        let (second, end) = transaction_from(&mut source, saved).await;
        assert_eq!(second.len(), 1, "round {i}");
        assert_eq!(
            show_rows(&second[0].batch),
            [
                format!("insert {a} {big:?} 1"),
                format!("upsert {a} null 2"),
                format!("delete {a} null null"),
                format!("insert {b} null 2"),
                format!("upsert {i} null 3"),
            ],
            "round {i}"
        );
        assert_eq!(second[0].omitted, [(1, 1), (3, 1), (4, 1)], "round {i}");
        sql(server, &changes[2]);
        let (_, third, last) = transaction_changes(&mut source).await;
        assert_eq!(
            show_rows(&third[0].batch),
            [format!("delete {i} null null")]
        );
        assert!(saved < end && end < last);
        source.confirm(last);
    }
    // A server that is just writing when the session closes may not read it.
    assert!(told > TIMES / 2, "{told} of {TIMES} confirmations went out");

    source.stop().await.unwrap();
    let closing = tokio::time::timeout(Duration::from_secs(1), source.shutdown());
    closing.await.expect("nothing is left to wait for");
}

/// Another consumer, played by an admin, moves the slot between two streams.
#[tokio::test(flavor = "multi_thread")]
async fn a_slot_that_moved_between_two_streams_is_s20() {
    let server = blocking(PgServer::shared);
    let t = "src_moved_later";
    sql(
        server,
        &format!("create table {t} (id bigint primary key); create publication {t} for table {t};"),
    );
    let slot = Slot::logical(server, t);
    let mut source = connect(server, t).await;
    let found = source.startup().confirmed;
    start(&mut source).await.unwrap();
    let advance = |to: Position| {
        let to = lsn::show(to);
        sql(
            server,
            &format!("select pg_replication_slot_advance('{t}', '{to}')"),
        );
    };

    // past where the startup found it, and where it was told
    sql(server, &format!("insert into {t} values (1)"));
    let (_, _, told) = transaction_changes(&mut source).await;
    source.confirm(told);
    source.stop().await.unwrap();
    assert!(found < told);
    if slot.confirmed_flush_lsn() < told {
        advance(told);
    }
    assert_eq!(slot.confirmed_flush_lsn(), told);
    source.start(told).await.unwrap();
    source.stop().await.unwrap();

    // behind what was told: the confirmation did not get there
    sql(server, &format!("insert into {t} values (2)"));
    let ahead = wal_lsn(server, "flush");
    source.confirm(ahead);
    assert!(slot.confirmed_flush_lsn() < ahead);
    source.start(ahead).await.unwrap();
    source.stop().await.unwrap();

    sql(server, &format!("insert into {t} values (3)"));
    let past = wal_lsn(server, "flush");
    advance(past);
    let now = slot.confirmed_flush_lsn();
    let error = source.start(ahead).await.unwrap_err();
    source.shutdown().await;
    assert!(ahead < now);
    assert_eq!(
        error.to_string(),
        format!(
            "replication slot {t} moved from {} to {} while slip-stream was copying the tables: another program is reading from it. A slot cannot be shared, and the changes in between are lost to slip-stream.",
            lsn::show(ahead),
            lsn::show(now)
        )
    );
}

/// The second start compares the tables with what the startup found, as the first does. Only
/// the order of a key does not matter any more: the reads that need it came before.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_altered_between_two_streams_is_noticed() {
    let server = blocking(PgServer::shared);
    for (t, alter, noticed) in [
        ("src_between_more", "add more int", None),
        (
            "src_between_order",
            "alter code type text collate \"C\"",
            None,
        ),
        (
            "src_between_renamed",
            "rename note to remark",
            Some("column note, which a model reads, was added, dropped, renamed"),
        ),
        (
            "src_between_key",
            "drop constraint src_between_key_pkey, add primary key (code, note)",
            Some("its key was (code) and is now (code, note)"),
        ),
    ] {
        sql(
            server,
            &format!(
                "create table {t} (code text collate \"en-x-icu\" primary key, note text);
                 alter table {t} replica identity full;
                 create publication {t} for table {t};"
            ),
        );
        let _slot = Slot::logical(server, t);
        let mut source = connect(server, t).await;
        source.read_rows(0, None).await.unwrap();
        start(&mut source).await.unwrap();
        sql(server, &format!("insert into {t} values ('a', 'one')"));
        let (_, _, saved) = transaction_changes(&mut source).await;
        source.confirm(saved);
        source.stop().await.unwrap();
        sql(server, &format!("alter table {t} {alter}"));
        let started = source.start(saved).await;
        let Some(noticed) = noticed else {
            started.unwrap();
            sql(server, &format!("insert into {t} values ('b', 'two')"));
            let (changes, _) = transaction_from(&mut source, saved).await;
            assert_eq!(show_rows(&changes[0].batch), [r#"insert "b" "two""#]);
            source.shutdown().await;
            continue;
        };
        let error = started.unwrap_err().to_string();
        assert!(error.contains(noticed), "{error}");
        source.shutdown().await;
    }
}

/// How long the source waits for an answer about a table counts for one stream only.
#[tokio::test(flavor = "multi_thread")]
async fn a_second_stream_asks_afresh_about_a_table() {
    let server = blocking(|| PgServer::start(&[], &[]));
    let t = "src_asked_afresh";
    sql(
        &server,
        &format!("create table {t} (id bigint primary key); create publication {t} for table {t};"),
    );
    sql(
        &server,
        &format!("select pg_create_logical_replication_slot('{t}', 'pgoutput')"),
    );
    let limit = Duration::from_secs(3);
    let mut source = connect(&server, t).await.answer_within(limit);
    let first = source.startup().confirmed;
    start(&mut source).await.unwrap();
    blocking(|| server.commits_wait_for("nobody"));
    let mut session = blocking(|| server.admin());
    let writer = thread::spawn(move || {
        let altered = format!("alter table {t} add more int; insert into {t} values (1, 1)");
        session.batch_execute(&altered).unwrap();
    });
    // Longer than the limit together, and each shorter.
    let part = limit * 2 / 3;
    let before = error_between_timers(&mut source, part).await;
    let stopped = source.stop().await;
    let started = source.start(first).await;
    let after = error_between_timers(&mut source, part).await;
    blocking(|| server.commits_wait_no_more());
    let row = tokio::time::timeout(TIMEOUT, transaction_changes(&mut source)).await;
    blocking(|| writer.join().unwrap());
    source.shutdown().await;
    blocking(|| drop(server));

    assert!(before.is_none(), "{before:?}");
    stopped.unwrap();
    started.unwrap();
    assert!(after.is_none(), "{after:?}");
    let (_, changes, _) = row.expect("the row came");
    assert_eq!(show_rows(&changes[0].batch), ["insert 1"]);
}

/// The process that streams hangs, first for a moment and then for longer, and later the
/// one that takes new sessions does.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_that_cannot_stop_or_start_again_ends_the_run_at_the_limit() {
    let server = blocking(|| PgServer::start(&[], &[]));
    let t = "src_stuck";
    sql(
        &server,
        &format!("create table {t} (id bigint primary key); create publication {t} for table {t};"),
    );
    sql(
        &server,
        &format!("select pg_create_logical_replication_slot('{t}', 'pgoutput')"),
    );
    let limit = Duration::from_secs(1);
    let mut source = connect(&server, t).await.answer_within(limit);
    let first = source.startup().confirmed;
    start(&mut source).await.unwrap();
    let sender = "select active_pid from pg_replication_slots";
    let slow: i32 = query(&server, sender);
    // so that what the start told the slot has gone out, and only the slot is waited for
    tokio::time::sleep(Duration::from_millis(1500)).await;
    signal(slow, "-STOP");
    let goes_on = thread::spawn(move || {
        thread::sleep(Duration::from_millis(500));
        signal(slow, "-CONT");
    });
    let waited = tokio::time::timeout(TIMEOUT, source.stop()).await;
    let in_time = source.start(first).await;
    blocking(|| goes_on.join().unwrap());
    waited.expect("`stop` gave up").unwrap();
    in_time.expect("the slot was free");

    let sender: i32 = query(&server, sender);
    signal(sender, "-STOP");
    let began = Instant::now();
    let stopped = tokio::time::timeout(TIMEOUT, source.stop()).await;
    let stop_took = began.elapsed();
    signal(sender, "-CONT");
    // It may be asked again, now that the slot gets free.
    let stopped_again = tokio::time::timeout(TIMEOUT, source.stop()).await;

    let parent = std::fs::read_to_string(server.dir.join("data/postmaster.pid")).unwrap();
    let parent: i32 = parent.lines().next().unwrap().trim().parse().unwrap();
    signal(parent, "-STOP");
    let began = Instant::now();
    let started = tokio::time::timeout(TIMEOUT, source.start(first)).await;
    let start_took = began.elapsed();
    signal(parent, "-CONT");
    source.shutdown().await;
    let at = format!("postgres@127.0.0.1:{}/slip", server.port);
    blocking(|| drop(server));

    let stopped = stopped.expect("`stop` gave up").unwrap_err();
    assert_eq!(
        stopped.to_string(),
        format!("replication slot {t} is in use by process {sender}")
    );
    // the last confirmation has its own time
    assert!(
        (limit..limit * 5).contains(&stop_took),
        "took {stop_took:?}"
    );
    stopped_again.expect("`stop` gave up").unwrap();
    let started = started.expect("`start` gave up").unwrap_err();
    assert_eq!(
        started.to_string(),
        format!(
            "cannot check slot {t} and the tables on {at} before the stream starts: no answer within 1 s. A firewall may have dropped the session, which sits idle while the tables are copied. The next start resumes the copy."
        )
    );
    assert!(start_took < limit * 3, "took {start_took:?}");
}
