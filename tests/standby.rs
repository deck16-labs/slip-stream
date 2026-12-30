//! A source that is a physical standby, which holds the logical slot: a fill from it
//! while a writer changes the table on its primary, a resume while it is behind, rows that are
//! read again, and where the fill ends.

mod support;

use std::thread;
use std::time::{Duration, Instant};

use slip_stream::fill::{KeyValue, RowKey};
use slip_stream::source::postgres::PostgresSource;
use slip_stream::source::postgres::error::StreamError;
use slip_stream::source::postgres::lsn;
use slip_stream::source::postgres::resume::ResumeFault;
use slip_stream::source::{Resume, ResumeError, Source, SourceEvent};
use support::copy::{copy_rows, source_rows, wait_live, wait_rows};
use support::pg::{PG_PASSWORD, PgServer, wait_until};
use support::stream::{
    Slot, StreamFixture, Writer, dest_url, make_many_tables, new_state, wait_replayed,
    wait_slot_inactive, wal_position,
};
use support::{SourceKind, assert_no_secrets};

/// The most any wait takes; a passing test is done long before.
const TIMEOUT: Duration = Duration::from_secs(30);
const ROWS: i64 = 2000;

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
             insert into far select g, 'row ' || g from generate_series(1, {ROWS}) g;
             create publication far for table far;"
        ))
        .unwrap();
    let standby = primary.standby_of("standby_phys");
    let _slot = Slot::on_standby(&standby, &primary, "far");
    let f = StreamFixture::postgres(&standby, "far", "far", "far", "far").with_dest_url(&dest_url(
        &primary,
        "postgres",
        "slip_dest",
    ));

    let writer = Writer::start(&primary, "far", ROWS, false);
    let run = f.spawn();
    // so that the writer goes on through the whole first copy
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
    let _slot = Slot::on_standby(&standby, &primary, "late");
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
    let ahead = lsn::position(lsn::lsn(wal_position(&mut primary.admin())) + (1 << 20));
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
    let _slot = Slot::on_standby(&standby, &primary, "promoted");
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
    let written = lsn::lsn(wal_position(&mut primary.admin()));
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

/// The pipeline of table, publication, and slot `name` on `standby`, connected and checked.
async fn connect(standby: &PgServer, name: &str) -> PostgresSource {
    connect_to(&StreamFixture::new(standby, name, name, name)).await
}

async fn connect_to(f: &StreamFixture) -> PostgresSource {
    let pipeline = f.load().unwrap();
    let SourceKind::Postgres(config) = &pipeline.source.kind;
    let source = PostgresSource::connect(config, &pipeline.models).await;
    source.unwrap()
}

/// A standby streams a transaction only once it has replayed the commit, and then everyone
/// there sees what it did, also while the commit still waits on the primary.
#[test]
fn rows_are_read_again_from_a_standby() {
    let primary = PgServer::start(&[], &[]);
    if primary.version_num < 160_000 {
        eprintln!("skipped: logical slots on a standby need Postgres 16");
        return;
    }
    primary
        .admin()
        .batch_execute(
            "create table again (id bigint primary key, note text);
             create publication again for table again;
             insert into again values (1, 'first'), (2, 'gone'), (3, 'third');",
        )
        .unwrap();
    let standby = primary.standby_of("standby_phys");
    let _slot = Slot::on_standby(&standby, &primary, "again");
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut source = runtime.block_on(connect(&standby, "again"));
    let after = source.startup().confirmed;
    runtime.block_on(source.start(after)).unwrap();

    let read = thread::scope(|scope| {
        // The scope waits for the writer, also after a panic, and the writer for this.
        let waits = primary.while_commits_wait_for("nobody");
        let writer = scope.spawn(|| {
            let change =
                "delete from again where id = 2; update again set note = 'second' where id = 1";
            primary.admin().batch_execute(change).unwrap();
        });
        let read = runtime.block_on(async {
            let begun = async {
                loop {
                    match source.next().await.unwrap().unwrap() {
                        SourceEvent::Begin { id, .. } => break id,
                        SourceEvent::Progress { .. } => {}
                        other => panic!("expected a transaction to begin, got {other:?}"),
                    }
                }
            };
            let id = tokio::time::timeout(TIMEOUT, begun).await;
            let id = id.expect("the change came");
            let rows = [1, 2, 3].map(|id| RowKey(vec![KeyValue::Int(id)]));
            let rows = rows.map(|key| (key, id.clone()));
            tokio::time::timeout(TIMEOUT, source.read_again(0, &rows)).await
        });
        let waited = !writer.is_finished();
        drop(waits);
        read.map(|read| (read, waited))
    });
    let (read, waited) = read.expect("it did not wait for the primary");
    let batch = read.unwrap().unwrap();
    runtime.block_on(source.shutdown());
    assert!(waited, "the commit did not wait on the primary");
    let mut rows: Vec<String> = (0..batch.num_rows())
        .map(|row| format!("{:?} {:?}", batch.value(0, row), batch.value(1, row)))
        .collect();
    rows.sort();
    assert_eq!(
        rows,
        [r#"Int(1) Text("second")"#, r#"Int(3) Text("third")"#]
    );
}

/// The next run judges the new timeline against the state. A second stream cannot.
#[test]
fn a_standby_promoted_between_two_streams_ends_the_run() {
    let primary = PgServer::start(&[], &[]);
    if primary.version_num < 160_000 {
        eprintln!("skipped: logical slots on a standby need Postgres 16");
        return;
    }
    primary
        .admin()
        .batch_execute(
            "create table raised (id bigint primary key);
             create publication raised for table raised;",
        )
        .unwrap();
    let standby = primary.standby_of("standby_phys");
    let _slot = Slot::on_standby(&standby, &primary, "raised");
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut source = runtime.block_on(connect(&standby, "raised"));
    let after = source.startup().confirmed;
    let mut again = || {
        let streamed = runtime.block_on(async {
            source.start(after).await?;
            source.stop().await
        });
        streamed.map_err(Box::new)
    };
    again().unwrap();
    again().unwrap();
    let promote = "select pg_promote()";
    let promoted: bool = standby.admin().query_one(promote, &[]).unwrap().get(0);
    assert!(promoted, "the standby was not promoted in time");
    let error = again().unwrap_err();
    runtime.block_on(source.shutdown());
    assert_eq!(
        error.to_string(),
        format!(
            "lost the replication stream from postgres@127.0.0.1:{}/slip: it is not the server, or not on the timeline, that it was when slip-stream started",
            standby.port
        )
    );
}

/// Its role sees of the WAL receiver only that there is one, and that is enough: while there is,
/// nothing is waited for, also when the primary is silent. The stream has to get to that end by
/// itself, also when the last record ends with its page. After a restart the receiver says that
/// it is at the start of a segment, before what is replayed, until something new comes.
#[test]
fn the_fill_ends_where_a_standby_has_received() {
    let primary = PgServer::start(&[], &[]);
    if primary.version_num < 160_000 {
        eprintln!("skipped: logical slots on a standby need Postgres 16");
        return;
    }
    primary
        .admin()
        .batch_execute(&format!(
            "create table received (id bigint primary key);
             create publication received for table received;
             create role received login replication password '{PG_PASSWORD}';
             grant select on received to received;"
        ))
        .unwrap();
    let standby = primary.standby_of("standby_phys");
    let _slot = Slot::on_standby(&standby, &primary, "received");
    let mut f = StreamFixture::new(&standby, "received", "received", "received");
    f.replace("user = \"postgres\"", "user = \"received\"");
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for last in ["a record", "a page", "a restart"] {
        match last {
            "a record" => {
                let message = "select pg_logical_emit_message(true, '', 'x')";
                primary.admin().batch_execute(message).unwrap();
            }
            "a page" => primary.end_wal_at_a_page_boundary(),
            _ => {
                standby.restart_immediately();
                let receives = "select exists (select 1 from pg_stat_wal_receiver)";
                wait_until(&standby, receives, "the standby has no stream");
            }
        }
        wait_replayed(&standby, &primary);
        let written = wal_position(&mut primary.admin());
        runtime.block_on(async {
            let mut source = connect_to(&f).await;
            let started = Instant::now();
            let shown = source.shown().await.unwrap().expect("it can fall back");
            let end = source.fill_end().await.unwrap();
            let took = started.elapsed();
            // a silent primary still writes something of its own now and then
            let after = tokio::task::block_in_place(|| wal_position(&mut primary.admin()));
            let positions = [written, shown, end, after];
            assert!(positions.is_sorted(), "{:?}", positions.map(lsn::show));
            assert!(took < Duration::from_secs(4), "took {took:?} after {last}");

            let after = source.startup().confirmed;
            source.start(after).await.unwrap();
            let there = async {
                loop {
                    match source.next().await.unwrap().unwrap() {
                        SourceEvent::Progress { position } if position >= end => return,
                        SourceEvent::Progress { .. } => {}
                        other => panic!("nothing changed the table: {other:?}"),
                    }
                }
            };
            let there = tokio::time::timeout(TIMEOUT, there).await;
            there.expect("the stream gets to the end");
            source.shutdown().await;
        });
        wait_slot_inactive(&standby, "received");
    }
}

/// Without a stream from its primary, a standby takes the WAL from an archive, and nothing says
/// how far that goes. A commit that it shows is over once the replay has moved. Here all that
/// came over the stream is replayed, so the received position is where the commit begins.
#[test]
fn the_fill_ends_past_every_commit_that_a_standby_without_a_stream_shows() {
    let primary = PgServer::start(&[], &[]);
    if primary.version_num < 160_000 {
        eprintln!("skipped: logical slots on a standby need Postgres 16");
        return;
    }
    let mut writer = primary.admin();
    writer
        .batch_execute(
            "create table archived (id bigint primary key);
             create publication archived for table archived;",
        )
        .unwrap();
    let dropped = make_many_tables(&mut writer);
    let standby = primary.standby_of("standby_phys");
    let _slot = Slot::on_standby(&standby, &primary, "archived");
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut source = runtime.block_on(connect(&standby, "archived"));
    writer
        .batch_execute(&format!(
            "begin; insert into archived values (1); {dropped}"
        ))
        .unwrap();
    // another commit, which writes that out
    let message = "select pg_logical_emit_message(true, '', '')";
    primary.admin().batch_execute(message).unwrap();
    wait_replayed(&standby, &primary);

    // the primary's own files are the archive
    let archive = primary.dir.join("data/pg_wal/%f");
    let mut admin = standby.admin();
    for setting in [
        "primary_conninfo = ''".to_string(),
        "wal_retrieve_retry_interval = '20ms'".to_string(),
        format!("restore_command = 'cp \"{}\" \"%p\"'", archive.display()),
    ] {
        let set = format!("alter system set {setting}");
        admin.batch_execute(&set).unwrap();
    }
    admin.batch_execute("select pg_reload_conf()").unwrap();
    let alone = "select not exists (select 1 from pg_stat_wal_receiver)";
    wait_until(&standby, alone, "the standby still has a stream");
    let query = "select pg_current_wal_insert_lsn()::text";
    let before: String = writer.query_one(query, &[]).unwrap().get(0);
    let before = lsn::parse(&before).unwrap();
    writer.batch_execute("commit").unwrap();
    runtime.block_on(async {
        let shown = async {
            while source.read_rows(0, None).await.unwrap().is_none() {}
            source.fill_end().await.unwrap()
        };
        let end = tokio::time::timeout(TIMEOUT, shown).await;
        let end = end.expect("the standby shows the row");
        assert!(
            end > before,
            "the end {} is before the commit, whose record begins at or after {}",
            lsn::show(end),
            lsn::show(before)
        );

        // Nothing comes any more, and that takes a while to tell. The primary may write
        // something of its own meanwhile, and then the standby has moved.
        let started = Instant::now();
        let later = source.fill_end().await.unwrap();
        let took = started.elapsed();
        assert!(
            took >= Duration::from_secs(5) || later > end,
            "took {took:?}"
        );
        assert!(
            later >= end && took < Duration::from_secs(10),
            "took {took:?}"
        );
        // This does not wait for it.
        let started = Instant::now();
        let shown = source.shown().await.unwrap();
        let took = started.elapsed();
        assert!(
            shown >= Some(later) && took < Duration::from_secs(4),
            "took {took:?}"
        );
        source.shutdown().await;
    });
}
