//! End-to-end runs of the binary, streaming from a throwaway Postgres into a
//! Postgres destination (database `slip_dest` unless a test needs another).
//! Each test has its own table, publication, slot, and schema, all named for
//! the test; the copy is `<schema>.<table>`.

mod support;

use std::collections::BTreeSet;
use std::process::{Command, Output};
use std::thread;
use std::time::{Duration, Instant};

use support::copy::{Rows, copy_rows, progress, source_rows, wait_rows};
use support::pg::PgServer;
use support::stream::{Running, Slot, StreamFixture, dest_url, wait_slot_inactive};
use support::*;

/// The most any wait takes; a passing test is done long before.
const TIMEOUT: Duration = Duration::from_secs(30);

fn sql(server: &PgServer, text: &str) {
    server.admin().batch_execute(text).unwrap();
}

/// Runs `setup` (which creates table `table`), then makes publication `name`
/// for it and slot `name`; returns the slot and a fixture whose destination is
/// schema `name` in `slip_dest`.
fn stream_of(server: &PgServer, name: &str, table: &str, setup: &str) -> (Slot, StreamFixture) {
    sql(server, setup);
    sql(
        server,
        &format!("create publication {name} for table public.{table}"),
    );
    let slot = Slot::logical(server, name);
    let f = StreamFixture::postgres(server, &format!("public.{table}"), name, name, name);
    (slot, f)
}

/// The usual table: `(id bigint primary key, note text)`, named `name`.
fn simple(server: &PgServer, name: &str) -> (Slot, StreamFixture) {
    stream_of(
        server,
        name,
        name,
        &format!(
            "create table public.{name} (id bigint primary key, note text);
             alter table public.{name} replica identity full"
        ),
    )
}

/// Asserts exit code 0, no error, and no secrets; returns stderr.
fn clean_exit(out: &Output) -> String {
    assert_no_secrets(out);
    let stderr = String::from_utf8(out.stderr.clone()).unwrap();
    assert_eq!(out.status.code(), Some(0), "stderr: {stderr}");
    assert!(!stderr.contains("error:"), "{stderr}");
    stderr
}

/// Waits until the copy's progress row exists in `slip_dest`.
fn wait_for_copy(server: &PgServer, schema: &str) {
    let deadline = Instant::now() + TIMEOUT;
    while progress(server, schema).is_none() {
        assert!(
            Instant::now() < deadline,
            "the copy {schema} did not appear"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

/// Waits until the copy in `slip_dest` holds what `table` holds at `columns`.
fn wait_equal(server: &PgServer, name: &str, columns: &str) -> Rows {
    wait_for_copy(server, name);
    let expected = source_rows(server, &format!("public.{name}"), columns);
    wait_rows(
        || copy_rows(server, "slip_dest", &format!("{name}.{name}"), columns),
        &expected,
        TIMEOUT,
    )
}

/// Sends SIGTERM without waiting for the exit.
fn sigterm(running: &Running) {
    let status = Command::new("kill")
        .args(["-TERM", &running.id().to_string()])
        .status()
        .unwrap();
    assert!(status.success());
}

/// Waits until slip-stream's session in `database` waits for a lock.
fn wait_for_lock_wait(server: &PgServer, database: &str) {
    let mut admin = server.admin();
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let waiting: i64 = admin
            .query_one(
                "select count(*) from pg_stat_activity where application_name = 'slip-stream' \
                 and datname = $1 and wait_event_type = 'Lock'",
                &[&database],
            )
            .unwrap()
            .get(0);
        if waiting > 0 {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "slip-stream never waited for a lock"
        );
        thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn each_kind_of_change_reaches_the_copy() {
    let server = PgServer::shared();
    let (_slot, f) = simple(server, "each_kind");
    sql(
        server,
        "insert into each_kind values (1, 'a'), (2, 'b'), (3, 'c')",
    );
    let run = f.spawn();
    wait_equal(server, "each_kind", "id, note");
    for change in [
        "update each_kind set note = 'a2' where id = 1",
        "update each_kind set id = 20 where id = 2",
        "delete from each_kind where id = 3",
    ] {
        sql(server, change);
        wait_equal(server, "each_kind", "id, note");
    }
    let rows = source_rows(server, "public.each_kind", "id, note");
    assert_eq!(rows.len(), 2, "{rows:?}");
    sql(
        server,
        "begin; truncate each_kind; insert into each_kind values (7, 'g'); commit",
    );
    let rows = wait_equal(server, "each_kind", "id, note");
    assert_eq!(rows.len(), 1);
    assert!(rows.contains_key("7"));
    let stderr = clean_exit(&run.stop());
    assert!(
        stderr.contains("info: created the copy each_kind.each_kind"),
        "{stderr}"
    );
}

#[test]
fn built_in_types_keep_their_type_and_values() {
    let server = PgServer::shared();
    let (_slot, f) = stream_of(
        server,
        "built_in",
        "built_in",
        "create type built_in_mood as enum ('happy', 'sad');
         create table public.built_in (id bigint primary key, s smallint, i int, b boolean,
           n numeric, n2 numeric(10,2), ts timestamptz, t3 timestamp(3), d date, iv interval,
           j jsonb, by bytea, t text, v varchar(5), ia int[], ta text[], u uuid, m built_in_mood);
         alter table public.built_in replica identity full",
    );
    sql(
        server,
        r#"insert into built_in values
        (1, -32768, -2147483648, true, -123456789012345678901234567890.123456789, -99999999.99,
         '1970-01-01 00:00:00.123456+00', '2000-02-29 23:59:59.999', '2000-02-29',
         '-1 year 2 mons 3 days 04:05:06.789', '{"a": [1, 2, {"b": null}], "c": "d"}',
         '\x00ff10', E'it''s "quoted" \\ back\nslash \U0001F600 emoji', 'abcde',
         '{1,NULL,3}', '{"a b","c\"d",NULL,"NULL"}', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 'sad'),
        (2, 32767, 2147483647, false, 0.000000000000000001, 99999999.99,
         'infinity', '1999-12-31 00:00:00.001', 'infinity',
         '00:00:00', '[]', '\x', '', '', '{}', '{}', '00000000-0000-0000-0000-000000000000', 'happy'),
        (3, null, null, null, null, null, null, null, null, null, null, null, null, null, null,
         null, null, null),
        (4, 0, 0, null, 'NaN', 0, '-infinity', null, '-infinity', null, 'null', null, 'NULL',
         null, '{NULL}', null, null, null)"#,
    );
    let run = f.spawn();
    let columns = "id, s, i, b, n, n2, ts, t3, d, iv, j, by, t, v, ia, ta, u, m";
    wait_equal(server, "built_in", columns);
    clean_exit(&run.stop());
    let types = |db: &str, table: &str| -> Vec<(String, String)> {
        server
            .admin_db(db)
            .query(
                "select attname::text, format_type(atttypid, atttypmod) from pg_attribute \
                 where attrelid = $1::text::regclass and attnum > 0 and not attisdropped order by attnum",
                &[&table],
            )
            .unwrap()
            .iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect()
    };
    let mut expected = types("slip", "public.built_in");
    let last = expected.last_mut().unwrap();
    assert_eq!(last.0, "m");
    last.1 = "text".to_string();
    assert_eq!(types("slip_dest", "built_in.built_in"), expected);
}

#[test]
fn a_multi_batch_transaction_is_never_partly_visible() {
    let server = PgServer::shared();
    let (_slot, f) = simple(server, "whole_tx");
    let run = f.spawn();
    wait_for_copy(server, "whole_tx");
    let mut watcher_db = server.admin_db("slip_dest");
    let watcher = thread::spawn(move || {
        let deadline = Instant::now() + TIMEOUT;
        let mut seen = BTreeSet::new();
        while Instant::now() < deadline {
            let count: i64 = watcher_db
                .query_one("select count(*) from whole_tx.whole_tx", &[])
                .unwrap()
                .get(0);
            seen.insert(count);
            if count == 5000 {
                break;
            }
            thread::sleep(Duration::from_millis(1));
        }
        seen
    });
    sql(
        server,
        "insert into whole_tx select g, 'row ' || g from generate_series(1, 5000) g",
    );
    let seen = watcher.join().unwrap();
    assert!(
        seen.contains(&5000),
        "the copy never got 5000 rows: {seen:?}"
    );
    assert!(
        seen.is_subset(&BTreeSet::from([0, 5000])),
        "a partly applied transaction was visible: {seen:?}"
    );
    clean_exit(&run.stop());
}

#[test]
fn a_generated_column_is_left_out_of_the_copy() {
    let server = PgServer::shared();
    let (_slot, f) = stream_of(
        server,
        "generated",
        "generated",
        "create table public.generated (id bigint primary key, n int,
           twice int generated always as (n * 2) stored);
         alter table public.generated replica identity full",
    );
    sql(
        server,
        "insert into generated (id, n) values (1, 5), (2, 6)",
    );
    let run = f.spawn();
    wait_equal(server, "generated", "id, n");
    let columns: Vec<String> = server
        .admin_db("slip_dest")
        .query(
            "select attname::text from pg_attribute where attrelid = 'generated.generated'::regclass \
             and attnum > 0 and not attisdropped order by attnum",
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(columns, ["id", "n"]);
    clean_exit(&run.stop());
}

#[test]
fn a_stop_and_restart_resume_without_duplicates() {
    let server = PgServer::shared();
    let (_slot, f) = simple(server, "resume");
    sql(
        server,
        "insert into resume values (1, 'a'), (2, 'b'), (3, 'c')",
    );
    let run = f.spawn();
    wait_equal(server, "resume", "id, note");
    let stderr = clean_exit(&run.stop());
    let p = progress(server, "resume").unwrap().position.unwrap();
    assert!(
        stderr.ends_with(&format!("info: stopped cleanly at {p}\n")),
        "{stderr}"
    );
    sql(server, "insert into resume values (4, 'd'), (5, 'e')");
    wait_slot_inactive(server, "resume");
    let run = f.spawn();
    wait_equal(server, "resume", "id, note");
    let stderr = clean_exit(&run.stop());
    assert!(stderr.contains("info: found the copy"), "{stderr}");
    assert!(
        stderr.contains(&format!("info: resuming after {p}")),
        "{stderr}"
    );
}

#[test]
fn a_stop_inside_a_source_transaction_rolls_it_back() {
    let server = PgServer::shared();
    let (_slot, f) = simple(server, "stop_mid");
    let run = f.spawn();
    wait_for_copy(server, "stop_mid");
    // hold the copy so the apply of the first batch waits
    let mut locker = server.admin_db("slip_dest");
    locker
        .batch_execute("begin; lock table stop_mid.stop_mid in share mode")
        .unwrap();
    sql(
        server,
        "insert into stop_mid select g, 'row ' || g from generate_series(1, 5000) g",
    );
    wait_for_lock_wait(server, "slip_dest");
    sigterm(&run);
    thread::sleep(Duration::from_millis(200));
    locker.batch_execute("rollback").unwrap();
    clean_exit(&run.wait(TIMEOUT));
    let rows = copy_rows(server, "slip_dest", "stop_mid.stop_mid", "id");
    assert!(
        rows.is_empty(),
        "{} rows of the cut transaction",
        rows.len()
    );
    wait_slot_inactive(server, "stop_mid");
    let run = f.spawn();
    let rows = wait_equal(server, "stop_mid", "id, note");
    assert_eq!(rows.len(), 5000);
    clean_exit(&run.stop());
}

#[test]
fn last_commit_at_is_the_source_commit_time() {
    let server = PgServer::shared();
    let (_slot, f) = simple(server, "commit_at");
    let run = f.spawn();
    wait_for_copy(server, "commit_at");
    const NOW: &str =
        "select to_char(clock_timestamp() at time zone 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US')";
    let mut client = server.admin();
    let mut tx = client.transaction().unwrap();
    tx.batch_execute("insert into commit_at values (1, 'a')")
        .unwrap();
    let before: String = tx.query_one(NOW, &[]).unwrap().get(0);
    tx.commit().unwrap();
    let after: String = client.query_one(NOW, &[]).unwrap().get(0);
    wait_equal(server, "commit_at", "id, note");
    let at = progress(server, "commit_at")
        .unwrap()
        .last_commit_at
        .unwrap();
    assert!(
        before <= at && at <= after,
        "{before} <= {at} <= {after} does not hold"
    );
    clean_exit(&run.stop());
}

#[test]
fn a_table_whose_names_need_quoting_reaches_its_copy() {
    let server = PgServer::shared();
    sql(
        server,
        r#"create table public."Order Lines" ("Note" text, position int, "select" int, id bigint primary key);
           alter table public."Order Lines" replica identity full"#,
    );
    sql(
        server,
        r#"create publication quoting for table public."Order Lines""#,
    );
    let _slot = Slot::logical(server, "quoting");
    let f = StreamFixture::postgres(
        server,
        "public.Order Lines",
        "quoting",
        "quoting",
        "quoting",
    );
    sql(
        server,
        r#"insert into public."Order Lines" values ('it''s', 1, 2, 10), (null, 3, 4, 20)"#,
    );
    let run = f.spawn();
    let columns = r#""Note", position, "select", id"#;
    let from = r#"public."Order Lines""#;
    wait_for_copy(server, "quoting");
    let expected = source_rows(server, from, columns);
    wait_rows(
        || copy_rows(server, "slip_dest", r#"quoting."Order Lines""#, columns),
        &expected,
        TIMEOUT,
    );
    sql(
        server,
        r#"update public."Order Lines" set "select" = 9 where id = 10; delete from public."Order Lines" where id = 20"#,
    );
    let expected = source_rows(server, from, columns);
    wait_rows(
        || copy_rows(server, "slip_dest", r#"quoting."Order Lines""#, columns),
        &expected,
        TIMEOUT,
    );
    clean_exit(&run.stop());
}

/// A session in database `dt` with the database's limits lifted for itself.
fn dt_session(server: &PgServer) -> ::postgres::Client {
    let mut client = server.admin_db("dt");
    client
        .batch_execute(
            "set statement_timeout = 0; set lock_timeout = 0; set idle_in_transaction_session_timeout = 0; \
             set idle_session_timeout = 0",
        )
        .unwrap();
    client
}

#[test]
fn database_timeouts_never_cut_an_apply_short() {
    let server = PgServer::shared();
    sql(server, "create database dt");
    sql(
        server,
        "alter database dt set statement_timeout = '50ms';
         alter database dt set lock_timeout = '50ms';
         alter database dt set idle_in_transaction_session_timeout = '50ms';
         alter database dt set idle_session_timeout = '100ms';
         alter database dt set synchronous_commit = off",
    );
    let (_slot, f) = simple(server, "timeouts");
    let f = f.with_dest_url(&dest_url(server, "postgres", "dt"));
    let run = f.spawn();
    let mut locker = dt_session(server);
    let deadline = Instant::now() + TIMEOUT;
    while !locker
        .query_one("select to_regclass('timeouts.timeouts') is not null", &[])
        .unwrap()
        .get::<_, bool>(0)
    {
        assert!(Instant::now() < deadline, "the copy did not appear");
        thread::sleep(Duration::from_millis(20));
    }
    // slip-stream's session sits idle, past idle_session_timeout
    thread::sleep(Duration::from_millis(400));
    locker
        .batch_execute("begin; lock table timeouts.timeouts in share mode")
        .unwrap();
    sql(
        server,
        "insert into timeouts select g, 'row ' || g from generate_series(1, 20000) g",
    );
    wait_for_lock_wait(server, "dt");
    thread::sleep(Duration::from_millis(300));
    locker.batch_execute("rollback").unwrap();
    let expected = source_rows(server, "public.timeouts", "id, note");
    assert_eq!(expected.len(), 20000);
    wait_rows(
        || {
            let mut client = dt_session(server);
            client
                .query("select id::text, note::text from timeouts.timeouts", &[])
                .unwrap()
                .iter()
                .map(|row| {
                    let id: Option<String> = row.get(0);
                    let note: Option<String> = row.get(1);
                    (id.clone().unwrap(), vec![id, note])
                })
                .collect()
        },
        &expected,
        TIMEOUT,
    );
    clean_exit(&run.stop());
}

#[test]
fn two_schemas_in_one_database_stream_side_by_side() {
    let server = PgServer::shared();
    let (_slot_a, a) = simple(server, "two_a");
    let (_slot_b, b) = simple(server, "two_b");
    sql(server, "insert into two_a values (1, 'a1'), (2, 'a2')");
    sql(server, "insert into two_b values (1, 'b1')");
    let run_a = a.spawn();
    let run_b = b.spawn();
    wait_equal(server, "two_a", "id, note");
    wait_equal(server, "two_b", "id, note");
    sql(server, "update two_b set note = 'b2' where id = 1");
    sql(server, "insert into two_a values (3, 'a3')");
    let rows_a = wait_equal(server, "two_a", "id, note");
    let rows_b = wait_equal(server, "two_b", "id, note");
    assert_eq!((rows_a.len(), rows_b.len()), (3, 1));
    clean_exit(&run_a.stop());
    clean_exit(&run_b.stop());
}
