//! A fill from a standby: the source is a physical standby, which holds the
//! logical slot, while a writer changes the table on its primary.

mod support;

use std::thread;
use std::time::{Duration, Instant};

use slip_stream::position::Position;
use support::assert_no_secrets;
use support::copy::{copy_rows, source_rows, wait_phase, wait_rows};
use support::pg::PgServer;
use support::stream::{Slot, StreamFixture, Writer, dest_url};

/// The most any wait takes; a passing test is done long before.
const TIMEOUT: Duration = Duration::from_secs(30);
const ROWS: i64 = 2000;

/// Makes slot `name` on `standby`. That waits until the standby has replayed
/// a snapshot of the running transactions, which a quiet primary seldom
/// writes by itself.
fn slot_on(standby: &PgServer, primary: &PgServer, name: &str) -> Slot {
    let mut admin = primary.admin();
    thread::scope(|scope| {
        let making = scope.spawn(|| Slot::logical(standby, name));
        while !making.is_finished() {
            admin
                .batch_execute("select pg_log_standby_snapshot()")
                .unwrap();
            thread::sleep(Duration::from_millis(50));
        }
        making.join().unwrap()
    })
}

fn lsn(server: &PgServer, function: &str) -> Position {
    let text: String = server
        .admin()
        .query_one(&format!("select {function}()::text"), &[])
        .unwrap()
        .get(0);
    text.parse().unwrap()
}

/// Waits until `standby` has replayed everything `primary` has written.
fn wait_replayed(standby: &PgServer, primary: &PgServer) {
    let written = lsn(primary, "pg_current_wal_lsn");
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let replayed = lsn(standby, "pg_last_wal_replay_lsn");
        if replayed >= written {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the standby replayed up to {replayed}, not {written}, within {TIMEOUT:?}"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn a_fill_from_a_standby_ends_equal_to_the_primarys_table() {
    let primary = PgServer::start(&[], &[]);
    if primary.version_num < 160_000 {
        eprintln!("skipped: logical slots on a standby need Postgres 16");
        return;
    }
    primary
        .admin()
        .batch_execute(&format!(
            "create table far (id bigint primary key, note text);
             alter table far replica identity full;
             insert into far select g, 'row ' || g from generate_series(1, {ROWS}) g;
             create publication far for table far;"
        ))
        .unwrap();
    let standby = primary.standby_of("standby_phys");
    let _slot = slot_on(&standby, &primary, "far");
    let f = StreamFixture::postgres(&standby, "far", "far", "far", "far").with_dest_url(&dest_url(
        &primary,
        "postgres",
        "slip_dest",
    ));

    let writer = Writer::start(&primary, "far", ROWS, false);
    let run = f.spawn();
    // so that the writer goes on through the fill and the catch-up
    wait_phase(&primary, "far", "current", TIMEOUT);
    writer.finish();
    wait_replayed(&standby, &primary);

    let expected = source_rows(&primary, "far", "id, note");
    assert!(expected.contains_key("-1"), "the writer's last row");
    wait_rows(
        || copy_rows(&primary, "slip_dest", "far.far", "id, note"),
        &expected,
        TIMEOUT,
    );
    let out = run.stop();
    assert_no_secrets(&out);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(0), "stderr: {stderr}");
    assert!(!stderr.contains("error:"), "{stderr}");
}
