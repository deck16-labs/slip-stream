//! A source that is a physical standby, which holds the logical slot: a fill from it
//! while a writer changes the table on its primary, and a resume while it is behind.

mod support;

use std::thread;
use std::time::{Duration, Instant};

use slip_stream::position::Position;
use slip_stream::source::postgres::PostgresSource;
use slip_stream::source::postgres::error::StreamError;
use slip_stream::source::postgres::lsn;
use slip_stream::source::postgres::resume::ResumeFault;
use slip_stream::source::{Resume, ResumeError, Source};
use support::copy::{copy_rows, source_rows, wait_live, wait_rows};
use support::pg::PgServer;
use support::stream::{Slot, StreamFixture, Writer, dest_url, new_state};
use support::{SourceKind, assert_no_secrets};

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

fn wal_lsn(server: &PgServer, function: &str) -> Position {
    let text: String = server
        .admin()
        .query_one(&format!("select {function}()::text"), &[])
        .unwrap()
        .get(0);
    lsn::parse(&text).unwrap()
}

/// Waits until `standby` has replayed everything `primary` has written.
fn wait_replayed(standby: &PgServer, primary: &PgServer) {
    let written = wal_lsn(primary, "pg_current_wal_lsn");
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let replayed = wal_lsn(standby, "pg_last_wal_replay_lsn");
        if replayed >= written {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the standby replayed up to {replayed}, not {written}, within {TIMEOUT:?}",
            replayed = lsn::show(replayed),
            written = lsn::show(written)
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
    wait_live(&primary, "far", TIMEOUT);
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

/// A standby that has just restarted takes connections before it has replayed all that
/// it sent slip-stream earlier. Here the destination is ahead of the primary instead.
#[test]
fn a_standby_that_is_behind_is_waited_for() {
    let primary = PgServer::start(&[], &[]);
    if primary.version_num < 160_000 {
        eprintln!("skipped: logical slots on a standby need Postgres 16");
        return;
    }
    primary
        .admin()
        .batch_execute(
            "create table late (id bigint primary key);
             create publication late for table late;",
        )
        .unwrap();
    let standby = primary.standby_of("standby_phys");
    let _slot = slot_on(&standby, &primary, "late");
    let pipeline = StreamFixture::new(&standby, "late", "late", "late")
        .load()
        .unwrap();
    let SourceKind::Postgres(config) = &pipeline.source.kind;
    let dir = tempfile::tempdir().unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (source, state) = runtime.block_on(async {
        let source = PostgresSource::connect(config, &pipeline.models).await;
        let mut source = source.unwrap();
        let state = new_state(&mut source, dir.path()).await;
        (source, state)
    });
    let ahead = lsn::position(lsn::lsn(wal_lsn(&primary, "pg_current_wal_lsn")) + (1 << 20));
    let records = state.records();
    let resume = Resume {
        saved: state.saved().position,
        destination: Some(ahead),
        records: &records,
    };

    let limit = Duration::from_secs(2);
    let mut source = source.answer_within(limit);
    let started = Instant::now();
    let judged = runtime.block_on(source.check_resume(&resume));
    let took = started.elapsed();
    let Err(ResumeError::Source(error)) = judged else {
        panic!("{judged:?}");
    };
    let StreamError::Resume(ResumeFault::SourceBehind {
        head,
        position,
        waited,
    }) = &error
    else {
        panic!("{error:?}");
    };
    assert_eq!((*position, *waited), (ahead, Some(limit)));
    assert!(head < position, "{head:?} is not before {position:?}");
    assert_eq!(
        error.to_string(),
        format!(
            "the source's WAL ends at {head}, before the copies' position {ahead}: the source has lost changes the copies hold, for example in a restore. This source is a standby, and may only be behind: it did not get there in 2 s. If so, start slip-stream again once it has caught up. Otherwise start over.",
            head = lsn::show(*head),
            ahead = lsn::show(ahead)
        )
    );
    // as long again for the last answer at most
    assert!((limit..limit * 2).contains(&took), "took {took:?}");

    // A stop drops it while it waits, and that costs the session nothing.
    let mut source = source.answer_within(Duration::from_secs(10));
    let dropped = runtime.block_on(async {
        tokio::time::timeout(Duration::from_millis(700), source.check_resume(&resume)).await
    });
    assert!(dropped.is_err(), "{dropped:?}");

    let started = Instant::now();
    let judged = thread::scope(|scope| {
        scope.spawn(|| {
            thread::sleep(Duration::from_secs(1));
            let two_mb = "select pg_logical_emit_message(true, '', repeat('x', 2 << 20))";
            primary.admin().batch_execute(two_mb).unwrap();
        });
        let judged = runtime.block_on(source.check_resume(&resume));
        judged.map_err(|error| format!("{error:?}"))
    });
    let took = started.elapsed();
    assert_eq!(judged, Ok(()));
    let expected = Duration::from_secs(1)..Duration::from_secs(8);
    assert!(expected.contains(&took), "took {took:?}");
    runtime.block_on(source.shutdown());
}

/// A standby that is promoted while it is waited for comes to another timeline, and the
/// answer is then about that and not about how far it is.
#[test]
fn a_standby_that_is_promoted_while_waited_for_is_told_of_its_timeline() {
    let primary = PgServer::start(&[], &[]);
    if primary.version_num < 160_000 {
        eprintln!("skipped: logical slots on a standby need Postgres 16");
        return;
    }
    primary
        .admin()
        .batch_execute(
            "create table promoted (id bigint primary key);
             create publication promoted for table promoted;",
        )
        .unwrap();
    let standby = primary.standby_of("standby_phys");
    let _slot = slot_on(&standby, &primary, "promoted");
    let pipeline = StreamFixture::new(&standby, "promoted", "promoted", "promoted")
        .load()
        .unwrap();
    let SourceKind::Postgres(config) = &pipeline.source.kind;
    let dir = tempfile::tempdir().unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (source, state) = runtime.block_on(async {
        let source = PostgresSource::connect(config, &pipeline.models).await;
        let mut source = source.unwrap();
        let state = new_state(&mut source, dir.path()).await;
        (source, state)
    });
    // far past what the promotion writes, so that only the timeline can end the wait
    let written = lsn::lsn(wal_lsn(&primary, "pg_current_wal_lsn"));
    let records = state.records();
    let resume = Resume {
        saved: state.saved().position,
        destination: Some(lsn::position(written + (1 << 30))),
        records: &records,
    };

    let mut source = source.answer_within(TIMEOUT);
    let timeline = source.startup().timeline;
    let started = Instant::now();
    let judged = thread::scope(|scope| {
        scope.spawn(|| {
            thread::sleep(Duration::from_secs(1));
            let promoted: bool = standby
                .admin()
                .query_one("select pg_promote()", &[])
                .unwrap()
                .get(0);
            assert!(promoted, "the standby was not promoted in time");
        });
        let judged = runtime.block_on(source.check_resume(&resume));
        judged.map_err(Box::new)
    });
    let took = started.elapsed();
    let Err(error) = judged else {
        panic!("the slot was judged fit to go on");
    };
    let ResumeError::Source(StreamError::Resume(fault)) = *error else {
        panic!("{error:?}");
    };
    assert_eq!(
        fault,
        ResumeFault::Timeline {
            recorded: timeline,
            source: timeline + 1,
        }
    );
    // it was still waiting when the standby was promoted
    let expected = Duration::from_secs(1)..TIMEOUT;
    assert!(expected.contains(&took), "took {took:?}");
    runtime.block_on(source.shutdown());
}
