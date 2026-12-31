//! Rows whose key changes while the first copy reads their table, with real servers. Postgres
//! leaves a large value that did not change out of what it streams, and the row's old key may
//! have no row in the mirror, or another one. Each test holds the reads, changes rows between
//! two of them, and asks at the end that the copy, which is a change file, and the mirror equal
//! the table, and that slip-stream read as many rows again as it had to.

mod support;

use std::sync::mpsc::{Receiver, TryRecvError};
use std::thread;
use std::time::Duration;

use serde_json::Value;
use slip_stream::engine::Timings;
use slip_stream::run::Failed;
use slip_stream::source::postgres::error::StreamError;
use slip_stream::source::postgres::lsn;
use slip_stream::state::FirstCopy;
use support::clean_exit;
use support::compare::{Differences, Table, compare, read};
use support::harness::mirrored_tables;
use support::mirror::read_mirror;
use support::pg::{COMMIT_WAITS, PgServer, committing, wait_until};
use support::stream::{
    HeldReads, Running, Slot, StreamFixture, error_within, is_read_after, is_read_again,
    make_many_tables, replay, run_sql, state_left, wait_for, wait_replayed, wait_slot_inactive,
    wal_position,
};

/// The most any wait takes; a passing test is done long before.
const TIMEOUT: Duration = Duration::from_secs(30);
/// The rows of a table, with the ids 1 to this. That takes three reads.
const ROWS: i64 = 3000;
/// The id of the last row that the first read finds.
const FIRST_READ: i64 = 1024;

/// A pipeline of one table with the columns `id`, its key, `n`, and `big`, which is stored
/// apart. The table, its model, the publication, and the slot are all called `name`.
struct Pipe<'a> {
    /// Where the table is changed.
    primary: &'a PgServer,
    /// Where slip-stream reads it, if that is a standby.
    standby: Option<&'a PgServer>,
    name: String,
    f: StreamFixture,
    _slot: Slot,
}

/// A value for `big`, as SQL. It starts with `text`.
fn big(text: &str) -> String {
    format!("rpad('{text} ', 3000, 'x')")
}

fn sql(server: &PgServer, text: &str) {
    run_sql(&mut server.admin(), text).unwrap();
}

impl<'a> Pipe<'a> {
    fn new(primary: &'a PgServer, standby: Option<&'a PgServer>, name: &str) -> Pipe<'a> {
        sql(
            primary,
            &format!(
                "create table {name} (id bigint primary key, n int, big text);
                 alter table {name} alter big set storage external;
                 insert into {name} select g, 0, rpad(g || ' ', 3000, 'x')
                   from generate_series(1, {ROWS}) g;
                 create publication {name} for table {name};"
            ),
        );
        let slot = match standby {
            None => Slot::logical(primary, name),
            Some(standby) => {
                wait_replayed(standby, primary);
                Slot::on_standby(standby, primary, name)
            }
        };
        Pipe {
            primary,
            standby,
            name: name.to_string(),
            f: StreamFixture::new(standby.unwrap_or(primary), name, name, name),
            _slot: slot,
        }
    }

    fn held(&self) -> HeldReads<'a> {
        match self.standby {
            None => HeldReads::of(self.primary, &self.name),
            Some(standby) => HeldReads::on_standby(self.primary, standby, &self.name),
        }
    }

    /// Waits until `running` has written the copies, and has streamed every commit up to now.
    fn streams_past_now(&self, running: &Running) {
        running.wait_stderr(|stderr| stderr.contains("\ninfo: wrote "), TIMEOUT);
        let last = format!("insert into {} values (9999, 0, 'last')", self.name);
        sql(self.primary, &last);
        let is_last = |line: &Value| line["key"]["id"] == 9999;
        wait_for(&self.f, |lines| lines.iter().any(is_last), TIMEOUT);
    }

    /// Waits until `running` has written the copies, and stops it. Then the copy and the mirror
    /// have to equal the table. Gives what it wrote to stderr.
    fn ends_right(&self, running: Running) -> String {
        running.wait_stderr(|stderr| stderr.contains("\ninfo: wrote "), TIMEOUT);
        let stderr = clean_exit(&running.stop());
        wait_slot_inactive(self.standby.unwrap_or(self.primary), &self.name);

        let query = format!("select * from {}", self.name);
        let table = read(&mut self.primary.admin(), &query);
        let (rows, _) = replay(&self.f.changes_path(), &self.name);
        let copy = Table {
            columns: table.columns.clone(),
            rows: rows.into_values().collect(),
        };
        let shape = &mirrored_tables(&self.f)[0];
        let recorded = shape.table.recorded();
        let mirror = read_mirror(&self.f.state_path(), &recorded, &shape.columns, &shape.key);
        for (what, found) in [("copy", copy), ("mirror", mirror)] {
            let differences = Differences {
                what,
                ..compare(&found, &table, &["id"])
            };
            assert!(
                differences.is_empty(),
                "{}: {differences}\n{stderr}",
                self.name
            );
        }
        stderr
    }
}

/// Runs `test` on a primary and, beside it, on a standby of another one.
fn on_both(name: &str, test: impl Fn(&Pipe<'_>) + Sync) {
    let shared = PgServer::shared();
    thread::scope(|scope| {
        scope.spawn(|| test(&Pipe::new(shared, None, name)));
        if shared.version_num < 160_000 {
            eprintln!("only on a primary: logical slots on a standby need Postgres 16");
            return;
        }
        scope.spawn(|| {
            let primary = PgServer::start(&[], &[]);
            let standby = primary.standby_of("standby_phys");
            test(&Pipe::new(&primary, Some(&standby), name));
        });
    });
}

/// How many rows a run read again, for each round that did, as its log says it.
fn read_again(stderr: &str) -> Vec<&str> {
    let lines = stderr.lines();
    let lines = lines.filter_map(|line| line.strip_prefix("info: reading "));
    let counts = lines.filter_map(|line| line.strip_suffix(" again whose key changed meanwhile"));
    counts.collect()
}

/// How many rows the reads of the whole table found, as the log says it.
fn rows_read(stderr: &str) -> &str {
    let (_, rest) = stderr.split_once("\ninfo: read ").expect("the reads ended");
    rest.split_once(" rows in ").unwrap().0
}

/// The reads are past the row's new key when it moves, and find nothing under its old one.
#[test]
fn a_row_that_moves_behind_the_reads_is_whole() {
    on_both("miss_behind", |pipe| {
        let name = &pipe.name;
        let mut held = pipe.held();
        let running = pipe.f.spawn();
        held.wait_for(is_read_after(FIRST_READ), TIMEOUT);
        // Beside it, one that a read found and that keeps its key, and one that moves with its
        // value: neither has to be read again.
        held.change(&format!(
            "update {name} set id = 0 where id = {ROWS};
             update {name} set n = 1 where id = 1;
             update {name} set id = -1, big = {} where id = 2;",
            big("new")
        ));
        held.release();
        let stderr = pipe.ends_right(running);
        assert_eq!(rows_read(&stderr), "2999", "{stderr}");
        assert_eq!(read_again(&stderr), ["1 row"], "{stderr}");
    });
}

/// The reads find another row under the old key, whose value is not the moved one's.
#[test]
fn a_reused_key_keeps_the_rows_apart() {
    on_both("miss_reused", |pipe| {
        let name = &pipe.name;
        let mut held = pipe.held();
        let running = pipe.f.spawn();
        held.wait_for(is_read_after(FIRST_READ), TIMEOUT);
        held.change(&format!(
            "update {name} set id = 0 where id = {ROWS};
             insert into {name} values ({ROWS}, 0, {});",
            big("new")
        ));
        held.release();
        let stderr = pipe.ends_right(running);
        assert_eq!(rows_read(&stderr), "3000", "{stderr}");
        assert_eq!(read_again(&stderr), ["1 row"], "{stderr}");
    });
}

/// Two rows move once more before the source reads them again. It finds nothing under the
/// first one's key, and another row under the second one's.
#[test]
fn a_row_that_moves_while_it_is_read_again_is_whole() {
    on_both("miss_again", |pipe| {
        let name = &pipe.name;
        let mut held = pipe.held();
        let running = pipe.f.spawn();
        held.wait_for(is_read_after(FIRST_READ), TIMEOUT);
        held.change(&format!(
            "update {name} set id = 0 where id = {ROWS};
             update {name} set id = -1 where id = {ROWS} - 1;"
        ));
        held.wait_for(is_read_again, TIMEOUT);
        held.change(&format!(
            "update {name} set id = -2 where id = 0;
             update {name} set id = -3 where id = -1;
             insert into {name} values (-1, 0, {});",
            big("new")
        ));
        held.release();
        let stderr = pipe.ends_right(running);
        assert_eq!(rows_read(&stderr), "2998", "{stderr}");
        assert_eq!(read_again(&stderr), ["2 rows", "2 rows"], "{stderr}");
    });
}

/// A standby shows what a commit did while it still replays it: the files of dropped tables are
/// removed after that, for one. The row is read again just then, and finds another one under
/// its key. A round that ended before that commit would take the other row's value for right.
///
/// Nothing here shows that the read did come before the replay had ended. Mostly it does, but the
/// run says the same when it did not. Without that chance
/// `the_fill_ends_on_a_standby_past_what_it_replays` in `source::postgres::fill` guards the rule.
#[test]
fn a_commit_that_is_seen_before_its_replay_ends_is_before_the_rounds_end() {
    let primary = PgServer::start(&[], &[]);
    if primary.version_num < 160_000 {
        eprintln!("skipped: logical slots on a standby need Postgres 16");
        return;
    }
    let dropped = make_many_tables(&mut primary.admin());
    let standby = primary.standby_of("standby_phys");
    let pipe = Pipe::new(&primary, Some(&standby), "miss_seen");
    let name = &pipe.name;
    let mut held = pipe.held();
    let running = pipe.f.spawn();
    held.wait_for(is_read_after(FIRST_READ), TIMEOUT);
    held.change(&format!("update {name} set id = 0 where id = {ROWS}"));
    held.wait_for(is_read_again, TIMEOUT);
    held.change(&format!(
        "update {name} set id = -2 where id = 0;
         insert into {name} values (0, 0, {});
         {dropped}",
        big("new")
    ));
    held.release();
    pipe.streams_past_now(&running);
    let stderr = pipe.ends_right(running);
    assert_eq!(read_again(&stderr), ["1 row", "1 row"], "{stderr}");
}

/// A pipeline on `primary`, or on its standby, which no other test uses, with a second table
/// that is read last: while that is held, the first step cannot end. Only a session that asks
/// for it waits for a synchronous standby.
fn with_a_gate<'a>(
    primary: &'a PgServer,
    standby: Option<&'a PgServer>,
    name: &str,
) -> (Pipe<'a>, String) {
    let mut pipe = Pipe::new(primary, standby, name);
    let gate = format!("{name}_z");
    sql(
        primary,
        &format!(
            "create table {gate} (id bigint primary key);
             alter publication {name} add table {gate};
             alter role postgres set synchronous_commit = local;"
        ),
    );
    let (whole, last) = (
        format!("select * from {name}"),
        format!("select * from {gate}"),
    );
    pipe.f.with_models(&[(name, &whole), (&gate, &last)]);
    (pipe, gate)
}

/// Gives the last row the key 0, once the reads wait at the gate, in a transaction whose commit
/// waits for a synchronous standby. Lets the reads end once it does, so the stream has the
/// change before others on the source see it. What this returns gets a message when the commit
/// is through.
fn move_and_wait(pipe: &Pipe<'_>, mut gate: HeldReads<'_>) -> Receiver<()> {
    gate.wait_for_the_fill(TIMEOUT);
    let through = committing(
        pipe.primary,
        &format!(
            "set synchronous_commit = on; update {} set id = 0 where id = {ROWS}",
            pipe.name
        ),
    );
    wait_until(pipe.primary, COMMIT_WAITS, "the commit did not wait");
    gate.release();
    through
}

/// The row can be read again only once its transaction is over, and that waits for
/// slip-stream. So slip-stream has to confirm it first.
#[test]
fn slip_stream_as_the_only_synchronous_standby_gets_past_step_2() {
    let server = PgServer::start(&[], &[]);
    let (pipe, gate) = with_a_gate(&server, None, "miss_sync");
    let _waits = server.while_commits_wait_for("*");
    let held = HeldReads::of(&server, &gate);
    let running = pipe.f.spawn();
    let through = move_and_wait(&pipe, held);
    // nothing else could let it through
    let through = through.recv_timeout(TIMEOUT);
    through.expect("the commit goes through once slip-stream has confirmed it");
    let stderr = pipe.ends_right(running);
    assert_eq!(read_again(&stderr), ["1 row"], "{stderr}");
}

#[test]
fn another_standby_that_does_not_answer_ends_the_run_and_the_next_goes_on() {
    let server = PgServer::start(&[], &[]);
    let (pipe, gate) = with_a_gate(&server, None, "miss_nobody");
    let waits = server.while_commits_wait_for("nobody");
    let held = HeldReads::of(&server, &gate);
    let answer_limit = Duration::from_secs(2);
    let timings = Timings {
        answer_limit,
        ..Timings::default()
    };
    let mut through = None;
    let error = error_within(&pipe.f, timings, TIMEOUT, || {
        through = Some(move_and_wait(&pipe, held));
    });
    let through = through.unwrap();
    assert_eq!(through.try_recv(), Err(TryRecvError::Empty));
    let error = error.expect("the run ended");
    let Failed::Source(source) = &error.what else {
        panic!("{error}");
    };
    let Some(StreamError::RowsUnfinished { table, limit, .. }) = source.downcast_ref() else {
        panic!("{error}");
    };
    assert_eq!(table.to_string(), format!("public.{}", pipe.name));
    assert_eq!(*limit, answer_limit);
    drop(waits);
    let through = through.recv_timeout(TIMEOUT);
    through.expect("the commit goes through");
    wait_slot_inactive(&server, &pipe.name);

    let stderr = pipe.ends_right(pipe.f.spawn());
    let resuming = "\ninfo: resuming the first copy at ";
    assert!(stderr.contains(resuming), "{stderr}");
    assert_eq!(read_again(&stderr), ["1 row"], "{stderr}");
}

/// A standby that has crashed starts again from before what it showed, here from before a commit
/// that the first run has read. The next run reads the rest while the standby stays there, so
/// where that one is then says nothing of the rows that are saved. A step 2 that ended there
/// would take the new value under the row's old key for its own. It has to go on until the
/// standby is past that commit, and a stop ends it meanwhile.
#[test]
fn a_standby_that_crashed_is_waited_for_until_it_is_where_an_earlier_run_saw_it() {
    // Otherwise a page that is written out can tell the standby to start from later.
    let primary = PgServer::start(&[], &[("bgwriter_lru_maxpages", "0")]);
    if primary.version_num < 160_000 {
        eprintln!("skipped: logical slots on a standby need Postgres 16");
        return;
    }
    let standby = primary.standby_of("standby_phys");
    let (pipe, gate) = with_a_gate(&primary, Some(&standby), "miss_crash");
    let name = &pipe.name;
    for server in [&primary, &standby] {
        sql(server, "checkpoint");
        wait_replayed(&standby, &primary);
    }
    // The WAL of this transaction begins here.
    let before = wal_position(&mut primary.admin());
    sql(
        &primary,
        &format!(
            "begin;
             update {name} set id = 0 where id = {ROWS};
             insert into {name} values ({ROWS}, 0, {});
             commit",
            big("new")
        ),
    );
    wait_replayed(&standby, &primary);
    let mut held = HeldReads::on_standby(&primary, &standby, &gate);
    let running = pipe.f.spawn();
    held.wait_for_the_fill(TIMEOUT);
    clean_exit(&running.stop());
    held.release();
    wait_slot_inactive(&standby, name);
    let saved = state_left(&pipe.f);
    assert_eq!(saved.first_copy, FirstCopy::Read);
    assert!(saved.seen > Some(before), "{:?}", saved.seen);

    // From now on it waits before it replays a commit, once it takes connections.
    sql(&standby, "alter system set recovery_min_apply_delay = '1h'");
    standby.restart_immediately();
    let shows = format!("select exists (select 1 from {name} where id = 0)");
    let shows: bool = standby.admin().query_one(&shows, &[]).unwrap().get(0);
    assert!(!shows, "the standby is past the commit");
    let running = pipe.f.spawn();
    let streams = format!("select active from pg_replication_slots where slot_name = '{name}'");
    wait_until(&standby, &streams, "step 2 did not begin");
    let waited = clean_exit(&running.stop());
    wait_slot_inactive(&standby, name);

    sql(&standby, "alter system reset recovery_min_apply_delay");
    sql(&standby, "select pg_reload_conf()");
    let running = pipe.f.spawn();
    pipe.streams_past_now(&running);
    let stderr = pipe.ends_right(running);
    assert_eq!(read_again(&stderr), ["1 row"], "{stderr}");
    let there = lsn::show(saved.seen.unwrap());
    let waits = format!("; catching up to {there}\ninfo: stopped during the first copy;");
    assert!(waited.contains(&waits), "{waited}");
}

/// The same before the first start: the slot is past a commit that the standby does not show
/// any more. What the first read finds then is older than where the stream begins, and nothing
/// would ever bring the changes in between.
#[test]
fn a_standby_that_crashed_is_waited_for_before_the_first_read() {
    let primary = PgServer::start(&[], &[("bgwriter_lru_maxpages", "0")]);
    if primary.version_num < 160_000 {
        eprintln!("skipped: logical slots on a standby need Postgres 16");
        return;
    }
    let standby = primary.standby_of("standby_phys");
    let name = "miss_first";
    sql(
        &primary,
        &format!(
            "create table {name} (id bigint primary key, n int, big text);
             insert into {name} select g, 0, 'x' from generate_series(1, 100) g;
             create publication {name} for table {name};"
        ),
    );
    wait_replayed(&standby, &primary);
    for server in [&primary, &standby] {
        sql(server, "checkpoint");
        wait_replayed(&standby, &primary);
    }
    sql(
        &primary,
        &format!(
            "begin;
             update {name} set n = 1 where id = 5;
             delete from {name} where id = 7;
             commit"
        ),
    );
    wait_replayed(&standby, &primary);
    let pipe = Pipe {
        primary: &primary,
        standby: Some(&standby),
        name: name.to_string(),
        f: StreamFixture::new(&standby, name, name, name),
        _slot: Slot::on_standby(&standby, &primary, name),
    };

    // From now on it waits before it replays a commit, once it takes connections.
    sql(&standby, "alter system set recovery_min_apply_delay = '1h'");
    standby.restart_immediately();
    let shows = format!("select n = 1 from {name} where id = 5");
    let shows: bool = standby.admin().query_one(&shows, &[]).unwrap().get(0);
    assert!(!shows, "the standby is past the commit");
    let running = pipe.f.spawn();
    // Until it asks where the standby is before it says where it starts, or has read the rows
    // and written them.
    let asks = "select exists (select 1 from pg_stat_activity
                  where backend_type = 'walsender' and query = 'IDENTIFY_SYSTEM')";
    let waits = |stderr: &str| {
        stderr.contains("\ninfo: source checks passed")
            && !stderr.contains("\ninfo: starting at ")
            && standby.admin().query_one(asks, &[]).unwrap().get(0)
    };
    let read = |stderr: &str| stderr.contains("\ninfo: wrote ");
    running.wait_stderr(|stderr| read(stderr) || waits(stderr), TIMEOUT);

    sql(&standby, "alter system reset recovery_min_apply_delay");
    sql(&standby, "select pg_reload_conf()");
    pipe.streams_past_now(&running);
    pipe.ends_right(running);
}
