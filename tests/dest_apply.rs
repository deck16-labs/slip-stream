//! The Postgres destination's copy and its writes, driving `PostgresDest`
//! directly against the throwaway server: database `slip_dest`, one schema
//! per test.

mod support;

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use slip_stream::change::{
    ChangeBatch, ChangeBatchBuilder, ColumnSpec, Op, SourceType, ValueKind, ValueRef,
};
use slip_stream::dest::Destination;
use slip_stream::dest::postgres::PostgresDest;
use slip_stream::dest::postgres::checks::DestError;
use slip_stream::dest::postgres::sql::{hidden_name, pkey_name};
use slip_stream::fill::{KeyValue, Opened, RowKey};
use slip_stream::position::Position;
use slip_stream::source::{StreamIdentity, TableShape};
use support::copy::{Progress, Rows, copy_rows, hidden, progress};
use support::pg::PgServer;
use support::stream::{StreamFixture, dest_url};
use support::*;

const COLUMNS: &str = "id, note, amount";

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

fn identity(confirmed: &str) -> StreamIdentity {
    StreamIdentity {
        names: vec![
            ("system_id", "1".to_string()),
            ("database", "slip".to_string()),
            ("table", "public.t".to_string()),
            ("slot", "s".to_string()),
        ],
        timeline: 1,
        confirmed: pos(confirmed),
        head: pos("FFFF/0"),
    }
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
    connect_with(fixture(server, schema), "t").await
}

/// `PostgresDest::connect` with the destination `fixture` names, for a copy
/// named `copy`.
async fn connect_with(fixture: StreamFixture, copy: &str) -> PostgresDest {
    let pipeline = fixture.load().unwrap();
    let DestinationKind::Postgres(config) = pipeline.destination.kind else {
        panic!("not a postgres destination");
    };
    // a dropped session's advisory lock is released a moment after the drop
    let mut tries = 0;
    loop {
        match PostgresDest::connect(&config, copy).await {
            Ok(dest) => return dest,
            Err(DestError::Locked { .. }) if tries < 200 => {
                tries += 1;
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            Err(error) => panic!("{error}"),
        }
    }
}

async fn open_with(
    server: &PgServer,
    schema: &str,
    confirmed: &str,
    shape: &TableShape,
) -> (PostgresDest, Opened) {
    let mut dest = connect(server, schema).await;
    let opened = dest.open(&identity(confirmed), shape).await.unwrap();
    (dest, opened)
}

async fn open(server: &PgServer, schema: &str) -> (PostgresDest, Opened) {
    open_with(server, schema, "0/1000", &shape()).await
}

/// What `open` finds of a copy that is still filling.
fn filling(after: Option<i64>, rows_copied: u64) -> Opened {
    Opened::Filling {
        after: after.map(key),
        rows_copied,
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

/// Ends a new copy's fill at `at` and makes it current there.
async fn make_current(dest: &mut PostgresDest, at: &str) {
    dest.fill_end(pos(at)).await.unwrap();
    dest.progress(pos(at)).await.unwrap();
    assert_eq!(dest.flush(false).await.unwrap(), Some(pos(at)));
}

/// A new, empty copy that is current at 0/1000, where its slot starts.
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

/// The positions in `_slip_stream_confirmed`, in order. Postgres 19 prints
/// an LSN's low half zero-padded, so positions are compared as positions.
fn recorded(server: &PgServer, schema: &str) -> Vec<Position> {
    blocking(|| {
        server
            .admin_db("slip_dest")
            .query(
                &format!(
                    "select position::text from {schema}._slip_stream_confirmed order by position"
                ),
                &[],
            )
            .unwrap()
            .iter()
            .map(|r| pos(r.get(0)))
            .collect()
    })
}

fn progress_of(server: &PgServer, schema: &str) -> Progress {
    blocking(|| progress(server, schema)).unwrap()
}

/// A transaction of `rows` ending at `end`.
async fn transaction(dest: &mut PostgresDest, rows: &[Row], end: &str) {
    dest.changes(&batch(rows)).await.unwrap();
    dest.commit(pos(end), SystemTime::now()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_copy_and_its_bookkeeping_are_created_together() {
    let server = shared();
    let (_dest, opened) = open(server, "apply_new").await;
    assert_eq!(opened, filling(None, 0));
    assert!(!exists(server, "apply_new.t"));

    let table = hidden("apply_new", "t");
    blocking(|| {
        let mut client = server.admin_db("slip_dest");
        let columns: Vec<(String, String)> = client
            .query(
                "select a.attname::text, format_type(a.atttypid, a.atttypmod) \
                 from pg_attribute a where a.attrelid = $1::text::regclass \
                 and a.attnum > 0 and not a.attisdropped order by a.attnum",
                &[&table],
            )
            .unwrap()
            .iter()
            .map(|r| (r.get(0), r.get(1)))
            .collect();
        let want = [
            ("id", "bigint"),
            ("note", "text"),
            ("amount", "numeric(10,2)"),
        ];
        assert_eq!(
            columns,
            want.map(|(n, t)| (n.to_string(), t.to_string())).to_vec()
        );
        let key = client
            .query_one(
                "select conname::text, pg_get_constraintdef(oid) from pg_constraint \
                 where conrelid = $1::text::regclass and contype = 'p'",
                &[&table],
            )
            .unwrap();
        assert_eq!(key.get::<_, String>(0), "t_pkey");
        assert_eq!(key.get::<_, String>(1), "PRIMARY KEY (id)");

        let row = client
            .query_one(
                "select version, source->>'table', source_timeline, slot_start::text, \
                 position::text, last_commit_at::text, phase, rows_copied, fill_after::text, \
                 fill_end::text from apply_new._slip_stream_progress",
                &[],
            )
            .unwrap();
        assert_eq!(row.get::<_, i32>(0), 2);
        assert_eq!(row.get::<_, String>(1), "public.t");
        assert_eq!(row.get::<_, i64>(2), 1);
        assert_eq!(pos(row.get(3)), pos("0/1000"));
        assert_eq!(row.get::<_, Option<String>>(4), None);
        assert_eq!(row.get::<_, Option<String>>(5), None);
        assert_eq!(row.get::<_, String>(6), "filling");
        assert_eq!(row.get::<_, i64>(7), 0);
        assert_eq!(row.get::<_, Option<String>>(8), None);
        assert_eq!(row.get::<_, Option<String>>(9), None);
        let count: i64 = client
            .query_one("select count(*) from apply_new._slip_stream_confirmed", &[])
            .unwrap()
            .get(0);
        assert_eq!(count, 0);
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
        let dest = connect_with(f, "t").await;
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
    dest.changes(&batch(&[up(1, "a"), up(2, "b"), del(2), up(3, "c")]))
        .await
        .unwrap();
    dest.commit(pos("0/2000"), commit_time()).await.unwrap();
    assert!(ids(server, "apply_visible").is_empty());
    let before = progress_of(server, "apply_visible").position;
    assert_eq!(before, Some(pos("0/1000")));

    assert_eq!(dest.flush(false).await.unwrap(), Some(pos("0/2000")));
    assert_eq!(ids(server, "apply_visible"), ["1", "3"]);
    assert_eq!(
        progress_of(server, "apply_visible"),
        Progress {
            position: Some(pos("0/2000")),
            last_commit_at: Some("2027-01-15T08:00:00.123456".into()),
            phase: "current".into(),
            rows_copied: 0,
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
    dest.flush(false).await.unwrap();
    let first = rows(server, "apply_twice");
    assert_eq!(first.len(), 2);

    transaction(&mut dest, &all, "0/3000").await;
    dest.flush(false).await.unwrap();
    assert_eq!(rows(server, "apply_twice"), first);
    assert_eq!(
        progress_of(server, "apply_twice").position,
        Some(pos("0/3000"))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn only_confirming_flushes_record_their_position() {
    let server = shared();
    let schema = "apply_confirm";
    let mut dest = current(server, schema).await;
    transaction(&mut dest, &[up(1, "a")], "0/2000").await;
    assert_eq!(dest.flush(false).await.unwrap(), Some(pos("0/2000")));
    assert!(recorded(server, schema).is_empty());

    transaction(&mut dest, &[up(2, "b")], "0/2100").await;
    assert_eq!(dest.flush(true).await.unwrap(), Some(pos("0/2100")));
    assert_eq!(recorded(server, schema), [pos("0/2100")]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_confirming_flush_with_nothing_new_records_the_last_position() {
    let server = shared();
    let schema = "apply_confirm_later";
    let mut dest = current(server, schema).await;
    transaction(&mut dest, &[up(1, "a")], "0/2000").await;
    assert_eq!(dest.flush(false).await.unwrap(), Some(pos("0/2000")));
    assert!(recorded(server, schema).is_empty());

    assert_eq!(dest.flush(true).await.unwrap(), Some(pos("0/2000")));
    assert_eq!(recorded(server, schema), [pos("0/2000")]);
}

#[tokio::test(flavor = "multi_thread")]
async fn reopening_resumes_at_the_copys_position_and_records_it() {
    let server = shared();
    let schema = "apply_reopen";
    let mut dest = current(server, schema).await;
    transaction(&mut dest, &[up(1, "a")], "0/2000").await;
    dest.flush(false).await.unwrap();
    drop(dest);

    let (_dest, opened) = open(server, schema).await;
    assert_eq!(opened, current_at("0/2000"));
    assert_eq!(recorded(server, schema), [pos("0/2000")]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_copy_with_no_position_yet_needs_its_slot_at_or_behind_slot_start() {
    let server = shared();
    let schema = "apply_slot_start";
    let (dest, opened) = open(server, schema).await;
    assert_eq!(opened, filling(None, 0));
    drop(dest);

    let (dest, opened) = open(server, schema).await;
    assert_eq!(opened, filling(None, 0));
    drop(dest);

    // a slot confirmed behind slot_start is not a fault: it replays more
    let (mut dest, opened) = open_with(server, schema, "0/800", &shape()).await;
    assert_eq!(opened, filling(None, 0));
    dest.fill_end(pos("0/1800")).await.unwrap();
    drop(dest);

    // one past it is: changes are missing, during the fill and after it
    let mut dest = connect(server, schema).await;
    let error = dest.open(&identity("0/1400"), &shape()).await.unwrap_err();
    assert!(
        matches!(&error, DestError::SlotPastCopy { position, .. } if *position == pos("0/1000")),
        "{error}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failure_to_record_the_position_at_open_says_so() {
    let server = shared();
    let schema = "apply_record_fails";
    let (dest, _) = open(server, schema).await;
    drop(dest);
    blocking(|| {
        server
            .admin_db("slip_dest")
            .batch_execute(&format!(
                "alter table {schema}._slip_stream_confirmed \
                 add constraint refuse check (false) not valid"
            ))
            .unwrap();
    });

    let mut dest = connect(server, schema).await;
    let error = dest.open(&identity("0/1000"), &shape()).await.unwrap_err();
    let text = error.to_string();
    assert!(
        text.contains(" failed while recording the copy's position: server error: "),
        "{text}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn old_confirmed_positions_are_pruned_at_open() {
    let server = shared();
    let schema = "apply_prune";
    let (dest, _) = open(server, schema).await;
    drop(dest);
    blocking(|| {
        server
            .admin_db("slip_dest")
            .batch_execute(&format!(
                "insert into {schema}._slip_stream_confirmed values \
                 ('0/10', now() - interval '8 days'), ('0/20', now() - interval '6 days')"
            ))
            .unwrap();
    });

    let (_dest, _) = open(server, schema).await;
    let kept = recorded(server, schema);
    assert!(!kept.contains(&pos("0/10")), "{kept:?}");
    assert!(kept.contains(&pos("0/20")), "{kept:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn discard_rolls_back_everything_since_the_last_flush() {
    let server = shared();
    let schema = "apply_discard";
    let mut dest = current(server, schema).await;
    transaction(&mut dest, &[up(1, "a")], "0/2000").await;
    dest.flush(false).await.unwrap();

    transaction(&mut dest, &[up(2, "b")], "0/3000").await;
    dest.changes(&batch(&[up(3, "c")])).await.unwrap();
    dest.discard().await.unwrap();

    assert_eq!(ids(server, schema), ["1"]);
    assert_eq!(progress_of(server, schema).position, Some(pos("0/2000")));
    // the in-memory position went back too, and the session still works
    assert_eq!(dest.flush(false).await.unwrap(), Some(pos("0/2000")));
    transaction(&mut dest, &[up(4, "d")], "0/4000").await;
    dest.flush(false).await.unwrap();
    assert_eq!(ids(server, schema), ["1", "4"]);
    assert_eq!(progress_of(server, schema).position, Some(pos("0/4000")));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_truncate_empties_the_copy_in_the_same_transaction() {
    let server = shared();
    let schema = "apply_truncate";
    let mut dest = current(server, schema).await;
    transaction(&mut dest, &[up(1, "a"), up(2, "b")], "0/2000").await;
    dest.flush(false).await.unwrap();

    dest.truncate(&table()).await.unwrap();
    transaction(&mut dest, &[up(5, "e")], "0/3000").await;
    // TRUNCATE holds an exclusive lock until the flush, so a reader would
    // wait here instead of seeing the old rows
    dest.flush(false).await.unwrap();
    assert_eq!(ids(server, schema), ["5"]);
    assert_eq!(progress_of(server, schema).position, Some(pos("0/3000")));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_discarded_truncate_leaves_the_rows_in_place() {
    let server = shared();
    let schema = "apply_truncate_discard";
    let mut dest = current(server, schema).await;
    transaction(&mut dest, &[up(1, "a"), up(2, "b")], "0/2000").await;
    dest.flush(false).await.unwrap();

    dest.truncate(&table()).await.unwrap();
    dest.discard().await.unwrap();
    assert_eq!(ids(server, schema), ["1", "2"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_whose_columns_differ_is_d18_and_is_not_applied() {
    let server = shared();
    let schema = "apply_d18";
    let mut dest = current(server, schema).await;
    transaction(&mut dest, &[up(1, "a")], "0/2000").await;
    dest.flush(false).await.unwrap();

    let mut wider = columns();
    wider.push(hinted("extra", ValueKind::Int32, "integer"));
    let mut b = ChangeBatchBuilder::new(&wider, &[0]);
    b.push(
        Op::Upsert,
        &[
            ValueRef::Int(2),
            ValueRef::Text("b"),
            ValueRef::Text("1.00"),
            ValueRef::Int(7),
        ],
    );
    let error = dest.changes(&b.finish(&table())).await.unwrap_err();
    let text = error.to_string();
    assert!(
        text.contains("the source has column extra, which the copy does not"),
        "{text}"
    );
    assert!(
        text.ends_with("SELECT pg_create_logical_replication_slot('s', 'pgoutput');"),
        "{text}"
    );

    // the same columns, but note lost the type it had at startup
    let mut retyped = columns();
    retyped[1].source_type = None;
    let mut b = ChangeBatchBuilder::new(&retyped, &[0]);
    b.push(
        Op::Upsert,
        &[
            ValueRef::Int(3),
            ValueRef::Text("c"),
            ValueRef::Text("1.00"),
        ],
    );
    let error = dest.changes(&b.finish(&table())).await.unwrap_err();
    let text = error.to_string();
    assert!(
        text.contains("column note is text in the copy but no longer text in the source"),
        "{text}"
    );
    // a flush would commit either batch had any of it been applied
    assert_eq!(dest.flush(false).await.unwrap(), Some(pos("0/2000")));
    assert_eq!(ids(server, schema), ["1"]);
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
    let (mut dest, _) = open_with(server, schema, "0/1000", &shape).await;
    make_current(&mut dest, "0/1000").await;

    let keys = |rows: &[(Op, i64, &str)]| {
        let mut b = ChangeBatchBuilder::new(&cols, &[0, 1]);
        for &(op, a, text) in rows {
            b.push(op, &[ValueRef::Int(a), ValueRef::Text(text)]);
        }
        b.finish(&table())
    };
    dest.changes(&keys(&[(Op::Upsert, 1, "x"), (Op::Upsert, 2, "y")]))
        .await
        .unwrap();
    dest.commit(pos("0/2000"), SystemTime::now()).await.unwrap();
    dest.flush(false).await.unwrap();
    // the same key again does nothing; a delete removes only its row
    dest.changes(&keys(&[(Op::Upsert, 1, "x"), (Op::Delete, 2, "y")]))
        .await
        .unwrap();
    dest.commit(pos("0/3000"), SystemTime::now()).await.unwrap();
    dest.flush(false).await.unwrap();

    let got = blocking(|| copy_rows(server, "slip_dest", &format!("{schema}.t"), "a, b"));
    let want: Rows = [("1".to_string(), vec![Some("1".into()), Some("x".into())])].into();
    assert_eq!(got, want);
}

/// Seeds `_slip_stream_confirmed` with `position` recorded eight days ago.
fn record_old(server: &PgServer, schema: &str, position: &str) {
    blocking(|| {
        server
            .admin_db("slip_dest")
            .batch_execute(&format!(
                "insert into {schema}._slip_stream_confirmed values \
                 ('{position}', now() - interval '8 days')"
            ))
            .unwrap();
    });
}

fn fresh(server: &PgServer, schema: &str, position: &str) -> bool {
    blocking(|| {
        server
            .admin_db("slip_dest")
            .query_one(
                &format!(
                    "select recorded_at > now() - interval '1 day' \
                     from {schema}._slip_stream_confirmed where position = $1::text::pg_lsn"
                ),
                &[&position],
            )
            .unwrap()
            .get(0)
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn reopening_after_a_week_keeps_the_copys_position_recorded() {
    let server = shared();
    let schema = "apply_week";
    let mut dest = current(server, schema).await;
    transaction(&mut dest, &[up(1, "a")], "0/2000").await;
    dest.flush(false).await.unwrap();
    drop(dest);
    record_old(server, schema, "0/2000");

    let (_dest, opened) = open(server, schema).await;
    assert_eq!(opened, current_at("0/2000"));
    assert_eq!(recorded(server, schema), [pos("0/2000")]);
    assert!(fresh(server, schema, "0/2000"));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_old_recorded_slot_position_behind_the_copy_survives_open() {
    let server = shared();
    let schema = "apply_week_slot";
    let mut dest = current(server, schema).await;
    transaction(&mut dest, &[up(1, "a")], "0/3000").await;
    dest.flush(false).await.unwrap();
    drop(dest);
    record_old(server, schema, "0/2000");

    let (_dest, opened) = open_with(server, schema, "0/2000", &shape()).await;
    assert_eq!(opened, current_at("0/3000"));
    assert_eq!(recorded(server, schema), [pos("0/2000"), pos("0/3000")]);
    assert!(fresh(server, schema, "0/2000"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_copy_fills_hidden_and_resumes_after_its_last_key() {
    let server = shared();
    let schema = "apply_fill";
    let (mut dest, opened) = open(server, schema).await;
    assert_eq!(opened, filling(None, 0));
    assert!(!exists(server, "apply_fill.t"));
    assert!(exists(server, &hidden(schema, "t")));

    dest.fill_rows(&batch(&[up(1, "a"), up(2, "b")]), &key(2))
        .await
        .unwrap();
    assert_eq!(dest.flush(false).await.unwrap(), None);
    assert_eq!(hidden_ids(server, schema), ["1", "2"]);
    assert_eq!(
        progress_of(server, schema),
        Progress {
            position: None,
            last_commit_at: None,
            phase: "filling".into(),
            rows_copied: 2,
            fill_end: None,
        }
    );
    let after: String = blocking(|| {
        server
            .admin_db("slip_dest")
            .query_one(
                "select fill_after::text from apply_fill._slip_stream_progress",
                &[],
            )
            .unwrap()
            .get(0)
    });
    assert_eq!(after, r#"{"id": 2}"#);
    drop(dest);

    let (mut dest, opened) = open(server, schema).await;
    assert_eq!(opened, filling(Some(2), 2));
    // the rows of every run are counted, and a row copied again is one row
    dest.fill_rows(&batch(&[up(3, "c")]), &key(3))
        .await
        .unwrap();
    dest.fill_end(pos("0/2000")).await.unwrap();
    assert_eq!(hidden_ids(server, schema), ["1", "2", "3"]);
    let progress = progress_of(server, schema);
    assert_eq!(progress.phase, "catching up");
    assert_eq!(progress.rows_copied, 3);
    assert_eq!(progress.fill_end, Some(pos("0/2000")));
}

#[tokio::test(flavor = "multi_thread")]
async fn fill_rows_become_durable_only_at_the_flush() {
    let server = shared();
    let schema = "apply_fill_flush";
    let (mut dest, _) = open(server, schema).await;
    dest.fill_rows(&batch(&[up(1, "a")]), &key(1))
        .await
        .unwrap();
    dest.flush(false).await.unwrap();
    // two batches, one flush: they are recorded together
    dest.fill_rows(&batch(&[up(2, "b")]), &key(2))
        .await
        .unwrap();
    dest.fill_rows(&batch(&[up(3, "c")]), &key(3))
        .await
        .unwrap();
    assert_eq!(hidden_ids(server, schema), ["1"]);
    assert_eq!(progress_of(server, schema).rows_copied, 1);
    drop(dest);

    let (mut dest, opened) = open(server, schema).await;
    assert_eq!(opened, filling(Some(1), 1));
    assert_eq!(hidden_ids(server, schema), ["1"]);
    dest.fill_rows(&batch(&[up(2, "b"), up(3, "c")]), &key(3))
        .await
        .unwrap();
    dest.flush(false).await.unwrap();
    assert_eq!(hidden_ids(server, schema), ["1", "2", "3"]);
    assert_eq!(progress_of(server, schema).rows_copied, 3);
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
    dest.fill_rows(&batch(&[up(1, "a"), up(2, "b"), up(3, "c")]), &key(3))
        .await
        .unwrap();
    dest.fill_end(pos("0/2000")).await.unwrap();
    drop(dest);

    let (mut dest, opened) = open(server, schema).await;
    assert_eq!(opened, catching_up(None));
    transaction(&mut dest, &[up(4, "d")], "0/1500").await;
    dest.flush(false).await.unwrap();
    assert!(!exists(server, "apply_live.t"));
    assert_eq!(hidden_ids(server, schema), ["1", "2", "3", "4"]);
    assert_eq!(progress_of(server, schema).phase, "catching up");
    drop(dest);

    let (mut dest, opened) = open(server, schema).await;
    assert_eq!(opened, catching_up(Some("0/1500")));
    transaction(&mut dest, &[del(3)], "0/2500").await;
    assert!(!exists(server, "apply_live.t"));
    dest.flush(false).await.unwrap();
    assert!(!exists(server, &hidden(schema, "t")));
    assert_eq!(ids(server, schema), ["1", "2", "4"]);
    assert_eq!(progress_of(server, schema).phase, "current");

    // the same session writes to the renamed table: an upsert and a delete,
    // then a truncate
    transaction(&mut dest, &[up(5, "e"), del(1)], "0/3000").await;
    dest.flush(false).await.unwrap();
    assert_eq!(ids(server, schema), ["2", "4", "5"]);
    dest.truncate(&table()).await.unwrap();
    transaction(&mut dest, &[up(6, "f")], "0/4000").await;
    dest.flush(false).await.unwrap();
    assert_eq!(ids(server, schema), ["6"]);
    drop(dest);

    let (_dest, opened) = open(server, schema).await;
    assert_eq!(opened, current_at("0/4000"));
}

/// The name of the primary key of `table`, in quotes if it needs them.
fn key_name(server: &PgServer, table: &str) -> String {
    blocking(|| {
        server
            .admin_db("slip_dest")
            .query_one(
                "select conname::text from pg_constraint \
                 where conrelid = $1::text::regclass and contype = 'p'",
                &[&table],
            )
            .unwrap()
            .get(0)
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn a_live_copy_and_its_key_have_the_names_postgres_would_give_them() {
    let server = shared();
    blocking(|| {
        server
            .admin_db("slip_dest")
            .batch_execute("create schema plain_names")
            .unwrap();
    });
    let names = [
        "orders".to_string(),
        "Order Lines".to_string(),
        "a".repeat(63),
        "é".repeat(30),
        // its key cannot be named `{copy}_pkey` cut to 63 bytes: that is the
        // copy's own name
        "b".repeat(58) + "_pkey",
    ];
    for (i, name) in names.iter().enumerate() {
        blocking(|| {
            server
                .admin_db("slip_dest")
                .batch_execute(&format!(
                    "create table plain_names.\"{name}\" (id bigint primary key)"
                ))
                .unwrap();
        });
        let schema = format!("apply_names_{i}");
        let mut dest = connect_with(fixture(server, &schema), name).await;
        dest.open(&identity("0/1000"), &shape()).await.unwrap();
        assert!(exists(
            server,
            &format!("{schema}.\"{}\"", hidden_name(name))
        ));
        make_current(&mut dest, "0/1000").await;
        let key = key_name(server, &format!("{schema}.\"{name}\""));
        assert_eq!(key, pkey_name(name));
        assert_eq!(key, key_name(server, &format!("plain_names.\"{name}\"")));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fill_batch_whose_columns_differ_is_d18_and_is_not_applied() {
    let server = shared();
    let schema = "apply_fill_d18";
    let (mut dest, _) = open(server, schema).await;
    let mut retyped = columns();
    retyped[1].source_type = None;
    let mut b = ChangeBatchBuilder::new(&retyped, &[0]);
    b.push(
        Op::Upsert,
        &[
            ValueRef::Int(1),
            ValueRef::Text("a"),
            ValueRef::Text("1.00"),
        ],
    );
    let error = dest
        .fill_rows(&b.finish(&table()), &key(1))
        .await
        .unwrap_err();
    assert!(matches!(error, DestError::ColumnsChanged { .. }), "{error}");
    dest.flush(false).await.unwrap();
    assert!(hidden_ids(server, schema).is_empty());
    assert_eq!(progress_of(server, schema).rows_copied, 0);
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
                 insert into apply_d19._slip_stream_progress values (1, '{}', 1, '0/1000', '0/2000', now())",
            )
            .unwrap();
    });
    let mut dest = connect(server, "apply_d19").await;
    let error = dest.open(&identity("0/2000"), &shape()).await.unwrap_err();
    assert!(
        matches!(error, DestError::FromEarlierSlice { .. }),
        "{error}"
    );
    let text = error.to_string();
    assert!(
        text.contains(&format!(
            "DROP TABLE IF EXISTS apply_d19.t, {}, apply_d19._slip_stream_progress, apply_d19._slip_stream_confirmed;",
            hidden("apply_d19", "t")
        )),
        "{text}"
    );
}
