//! The kill tests: a writer changes two tables that already hold rows, at
//! random, while slip-stream, with four models over them, is killed with
//! SIGKILL and restarted: while each table is read, while the changes since then
//! are applied to the mirrors, while the copies are written, as that ends, just
//! after a run has confirmed a position to the slot, and at random points.
//! The change file must still replay to exactly what each model's SQL gives,
//! with every transaction since the copies were written in it once, whole, in
//! commit order, and each Postgres copy must equal its model's SQL. With both, each
//! mirror must equal its table. Each runs with truncates, and without: a truncate takes the
//! copied rows with it, and whatever was wrong with them. Prints its seed;
//! `SLIP_STREAM_TEST_SEED` repeats a run.

mod support;

use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::Value;
use slip_stream::position::Position;
use slip_stream::source::postgres::lsn;
use slip_stream::state::{FirstCopy, Progress};
use support::assert_no_secrets;
use support::compare::{Table, compare, read};
use support::copy::Rows;
use support::harness::{Side, Sides, compare_mirrors, mirrored_tables, model_files, models};
use support::pg::PgServer;
use support::stream::{
    Rng, Running, Slot, StreamFixture, copied_before, filled_ids, replay, run_sql, state_left,
    transactions, wait_for, wait_schema_unlocked, wait_slot_inactive, wal_position, written_at,
};
use support::workload::{Batch, Change, Identity, MARKER_ID, Workload};

/// What each of `models` is, in their order: the place of its table among the
/// workload's, and whether it has a filter.
const SHAPES: [(usize, bool); 4] = [(0, false), (0, true), (1, false), (1, true)];
/// Transactions the writer runs before its last one.
const TRANSACTIONS: usize = 600;
/// The first of them that may truncate a table. The writer sends it only
/// once the runs that end while the copies are made are over: a truncate leaves
/// nothing to read or write, so these steps would finish at once.
const FIRST_TRUNCATE: usize = 300;
/// The rows each table holds before its slot is made, with the ids 1 to this.
/// Enough that reading and writing them still goes on a moment after it starts.
const SEED_ROWS: i64 = 40_000;
/// Inserts, updates, and deletes pick one of this many ids, spread evenly
/// over the seeded ones, so that every part of the first copy has changes in it.
/// Enough that many rows change only once: another change to a row would hide
/// from a copy's final state that one was lost.
const IDS: i64 = 3000;
/// The most any wait takes; a passing test is done long before.
const TIMEOUT: Duration = Duration::from_secs(30);

/// For pacing the writer: about how long a restart takes before it streams,
/// how long reading the tables and writing the copies takes, each, and how long a
/// run then takes to confirm a position to the slot, which it does once per
/// status interval of 1 s.
const RESTART: Duration = Duration::from_millis(100);
const COPY: Duration = Duration::from_millis(500);
const CONFIRMS: Duration = Duration::from_millis(1100);

/// When a run ends, and how: by SIGKILL, except for the two stops.
#[derive(Debug, Clone, Copy)]
enum Kill {
    /// This long after the run has started to read the first table.
    Reading(Duration),
    /// The same, but by SIGTERM: the run saves the rows it read, so the
    /// next one resumes after them.
    StopReading(Duration),
    /// This long after the run has started on the second table. No later run
    /// may read the first.
    ReadingSecond(Duration),
    /// This long after every table is read, while the mirrors catch up.
    CatchingUp(Duration),
    /// This long after the run has started to write the copies.
    Writing(Duration),
    /// The same, but by SIGTERM.
    StopWriting(Duration),
    /// As soon as it is saved that the copies are written.
    Written,
    /// As soon as the slot's confirmed position is past where it was. A
    /// restart then finds the slot inside the file, or past it if the run
    /// confirmed a position before its marker left the process's buffer.
    AfterMove,
    /// This long after the run has started to stream.
    After(Duration),
    /// As soon as the slot is where the copies went live, or past it. Only once they are
    /// written, and only if no other run got there.
    Live,
}

impl Kill {
    /// Whether it comes before the copies are written.
    fn is_early(self) -> bool {
        !matches!(self, Kill::AfterMove | Kill::After(_) | Kill::Live)
    }
}

/// About how long `kills` take.
fn expected(kills: &[Kill]) -> Duration {
    kills
        .iter()
        .map(|kill| {
            RESTART
                + match *kill {
                    Kill::Reading(delay)
                    | Kill::StopReading(delay)
                    | Kill::Writing(delay)
                    | Kill::StopWriting(delay)
                    | Kill::After(delay) => delay,
                    // the rest of a step comes before
                    Kill::ReadingSecond(delay) | Kill::CatchingUp(delay) => COPY + delay,
                    Kill::Written => COPY,
                    Kill::AfterMove | Kill::Live => CONFIRMS,
                }
        })
        .sum()
}

/// How far the state was when a run ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// How many tables are read, and how many rows of them all.
    Reading {
        tables: usize,
        rows: u64,
    },
    /// The mirrors are not current yet.
    Mirrors,
    /// How many rows are written.
    Writing {
        rows: u64,
    },
    CatchingUp,
    /// The stream has passed the end of the first copy.
    Current,
}

/// Where the last run of `f` left the state.
fn phase(f: &StreamFixture) -> Phase {
    let saved = state_left(f);
    assert_eq!(saved.read.len(), 2, "the tables in the state");
    let rows = |of: &[Progress]| of.iter().map(|table| table.rows).sum();
    match saved.first_copy {
        FirstCopy::Read => Phase::Reading {
            tables: saved.read.iter().filter(|table| table.done).count(),
            rows: rows(&saved.read),
        },
        FirstCopy::CatchUp { .. } => Phase::Mirrors,
        FirstCopy::Write => Phase::Writing {
            rows: rows(&saved.written),
        },
        FirstCopy::Written { end, .. } if saved.position < end => Phase::CatchingUp,
        FirstCopy::Written { .. } => Phase::Current,
    }
}

/// The slot's confirmed position.
fn slot_position(admin: &mut postgres::Client, slot: &str) -> Position {
    let text: String = admin
        .query_one(
            "select confirmed_flush_lsn::text from pg_replication_slots where slot_name = $1",
            &[&slot],
        )
        .unwrap()
        .get(0);
    lsn::parse(&text).unwrap()
}

/// Polls until the slot's confirmed position is past `before`; panics,
/// naming the seed, after `TIMEOUT`. Polls often: a confirmed marker leaves
/// the process's buffer within milliseconds under load.
fn wait_slot_past(admin: &mut postgres::Client, slot: &str, before: Position, seed: u64) {
    let deadline = Instant::now() + TIMEOUT;
    while slot_position(admin, slot) <= before {
        assert!(
            Instant::now() < deadline,
            "seed {seed}: slip-stream did not move the slot past {} within {TIMEOUT:?} of starting",
            lsn::show(before)
        );
        thread::sleep(Duration::from_millis(1));
    }
}

/// Three runs that end while the first table is read, the second of them by a
/// stop: the third resumes after the rows it recorded, and is killed with more
/// rows read that it has not. Then a kill while the second table is read, one while
/// the mirrors catch up, a stop and a kill while the copies are written, one as that
/// ends, and five more, two of them when the slot moves.
fn random_kills(rng: &mut Rng) -> Vec<Kill> {
    let mut within = |low, high| Duration::from_millis(rng.range(low, high) as u64);
    vec![
        Kill::Reading(Duration::ZERO),
        Kill::StopReading(within(20, 100)),
        Kill::Reading(within(20, 100)),
        Kill::ReadingSecond(within(20, 100)),
        Kill::CatchingUp(within(0, 50)),
        Kill::StopWriting(within(20, 100)),
        Kill::Writing(within(20, 100)),
        Kill::Written,
        Kill::AfterMove,
        Kill::After(within(50, 500)),
        Kill::After(within(50, 500)),
        Kill::AfterMove,
        Kill::After(within(50, 500)),
    ]
}

/// How many runs ended in each phase, how many of the kills that came when the slot moved
/// came with the writer still writing, and how many rows with a large value the runs read
/// again because their key had changed.
#[derive(Default)]
struct Ended {
    /// By SIGKILL or a stop, with that table not yet read.
    first_table: usize,
    second_table: usize,
    mirrors: usize,
    writing: usize,
    catching_up: usize,
    current: usize,
    moved: usize,
    moved_while_writing: usize,
    read_again: usize,
}

impl fmt::Display for Ended {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} runs ended while the first table was read, {} while the second was, {} while the mirrors caught up, {} while the copies were written, {} while these caught up, and {} after that; {} of {} after the slot moved with the writer still writing; {} rows were read again",
            self.first_table,
            self.second_table,
            self.mirrors,
            self.writing,
            self.catching_up,
            self.current,
            self.moved_while_writing,
            self.moved,
            self.read_again
        )
    }
}

/// A transaction's place in the source's WAL: the `wal_position` before it and after it.
type Note = (Position, Position);

/// How many rows a run read again, over all its rounds, as its log says it.
fn read_again(stderr: &str) -> usize {
    let lines = stderr.lines();
    let rows = lines.filter_map(|line| line.strip_prefix("info: reading "));
    let rows = rows.filter_map(|line| line.split_once(" again whose key changed"));
    let counts = rows.map(|(rows, _)| rows.split(' ').next().unwrap().parse::<usize>());
    counts.map(|count| count.unwrap()).sum()
}

/// Runs the writer's `sql` against the source while `f`, with slot `slot` and, for a
/// Postgres destination, `schema`, is started and ended as `kills` say, and once more if no
/// kill came after the copies were live; then starts the last run, waits for the writer to
/// finish, and returns that run, still going, with how the others ended and the writer's note
/// of each transaction.
fn kill_and_restart(
    f: &StreamFixture,
    server: &PgServer,
    slot: &str,
    schema: Option<&str>,
    sql: Vec<String>,
    kills: &[Kill],
    seed: u64,
) -> (Running, Ended, Vec<Note>) {
    // When the writer is to be done, in milliseconds after `start`: the end
    // of the kills, as far as the killer can tell. The writer spreads its
    // transactions up to it, so that every kill comes while changes stream
    // in; it is always past the next kill.
    let start = Instant::now();
    let finish_by = Arc::new(AtomicU64::new(0));
    let finish_after = |rest: Duration| {
        let at = start.elapsed() + rest;
        finish_by.store(at.as_millis() as u64, Ordering::Relaxed);
    };
    finish_after(expected(kills));
    let transactions = sql.len();
    let mut client = server.admin();
    let (done, finished) = mpsc::channel();
    // held while the runs that end before the copies are written go on
    let (copying, copies_written) = mpsc::channel::<()>();
    let mut copying = Some(copying);
    let writer = {
        let finish_by = finish_by.clone();
        thread::spawn(move || {
            let mut notes = Vec::new();
            for (i, sql) in sql.iter().enumerate() {
                if i == FIRST_TRUNCATE {
                    // returns once `copying` is dropped
                    let _ = copies_written.recv();
                }
                let end = Duration::from_millis(finish_by.load(Ordering::Relaxed));
                let due = start + end * i as u32 / transactions as u32;
                if let Some(wait) = due.checked_duration_since(Instant::now()) {
                    thread::sleep(wait);
                }
                let before = wal_position(&mut client);
                if let Err(error) = run_sql(&mut client, sql) {
                    panic!("the writer's transaction {i} failed: {error}");
                }
                notes.push((before, wal_position(&mut client)));
            }
            let _ = done.send(());
            notes
        })
    };

    let mut admin = server.admin();
    let mut ended = Ended::default();
    // the rows that the last stop recorded
    let (mut read, mut written) = (0, 0);
    // whether a run has been killed while it read the second table
    let mut first_done = false;
    let mut kills = kills.to_vec();
    let mut i = 0;
    while let Some(&kill) = kills.get(i) {
        finish_after(expected(&kills[i..]));
        if !kills[i..].iter().any(|kill| kill.is_early()) {
            drop(copying.take());
        }
        let before = match kill {
            Kill::Live => match state_left(f).first_copy {
                // where the slot is not there yet
                FirstCopy::Written { end, .. } => lsn::position(lsn::lsn(end) - 1),
                step => panic!("seed {seed}: the copies are not written: {step:?}"),
            },
            _ => slot_position(&mut admin, slot),
        };
        let running = f.spawn();
        let logs = |text: &str| running.wait_stderr(|e| e.contains(text), TIMEOUT);
        match kill {
            Kill::Reading(delay) | Kill::StopReading(delay) => {
                logs("info: reading the rows of");
                thread::sleep(delay);
            }
            Kill::ReadingSecond(delay) => {
                logs(", table 2 of 2");
                thread::sleep(delay);
            }
            Kill::CatchingUp(delay) => {
                logs("; catching up to ");
                thread::sleep(delay);
            }
            Kill::Writing(delay) | Kill::StopWriting(delay) => {
                // the second where the run before ended in this step
                let texts = ["; writing the copies\n", " rows written\n"];
                running.wait_stderr(|e| texts.iter().any(|text| e.contains(text)), TIMEOUT);
                thread::sleep(delay);
            }
            Kill::Written => logs("info: wrote "),
            Kill::Live => wait_slot_past(&mut admin, slot, before, seed),
            Kill::AfterMove => {
                wait_slot_past(&mut admin, slot, before, seed);
                ended.moved += 1;
                if !writer.is_finished() {
                    ended.moved_while_writing += 1;
                }
            }
            Kill::After(delay) => {
                // starting takes longer than some of the delays
                logs("info: resuming after ");
                thread::sleep(delay);
            }
        }
        let out = if let Kill::StopReading(_) | Kill::StopWriting(_) = kill {
            let out = running.stop();
            let stderr = String::from_utf8_lossy(&out.stderr);
            assert!(
                out.status.code() == Some(0)
                    && stderr.ends_with(
                        "\ninfo: stopped during the first copy; the next start resumes it\n"
                    ),
                "seed {seed}: run {i}, for {kill:?}, did not stop as it should; stderr:\n{stderr}"
            );
            out
        } else {
            running.kill()
        };
        let stderr = String::from_utf8_lossy(&out.stderr);
        ended.read_again += read_again(&stderr);
        if first_done {
            assert!(
                !stderr.contains(", table 1 of 2"),
                "seed {seed}: run {i} read the first table again; stderr:\n{stderr}"
            );
        }
        first_done |= matches!(kill, Kill::ReadingSecond(_));
        wait_slot_inactive(server, slot);
        if let Some(schema) = schema {
            wait_schema_unlocked(server, schema);
        }

        let phase = phase(f);
        match phase {
            Phase::Reading { tables: 0, .. } => ended.first_table += 1,
            Phase::Reading { tables: 1, .. } => ended.second_table += 1,
            // both tables are read, and the end of that is not saved
            Phase::Reading { .. } => {}
            Phase::Mirrors => ended.mirrors += 1,
            Phase::Writing { .. } => ended.writing += 1,
            Phase::CatchingUp => ended.catching_up += 1,
            Phase::Current => ended.current += 1,
        }
        // No run may lose what the last stop recorded, and a stop records something.
        let is_right = match (kill, phase) {
            (Kill::Reading(_), Phase::Reading { tables: 0, rows })
            | (Kill::ReadingSecond(_), Phase::Reading { tables: 1, rows }) => rows >= read,
            (Kill::StopReading(_), Phase::Reading { tables: 0, rows }) => {
                read = rows;
                rows > 0
            }
            (Kill::Writing(_), Phase::Writing { rows }) => rows >= written,
            (Kill::StopWriting(_), Phase::Writing { rows }) => {
                written = rows;
                rows > 0
            }
            (Kill::CatchingUp(_), Phase::Mirrors) => true,
            // Each logs its end once that is saved.
            (Kill::CatchingUp(_), Phase::Reading { .. }) => false,
            (Kill::Written, phase) => matches!(phase, Phase::CatchingUp | Phase::Current),
            (Kill::AfterMove | Kill::After(_), _) => true,
            (Kill::Live, phase) => phase == Phase::Current,
            _ => panic!(
                "seed {seed}: the step was over before run {i}, for {kill:?}, was ended, at {phase:?}: raise SEED_ROWS, or shorten the delay"
            ),
        };
        assert!(
            is_right,
            "seed {seed}: run {i}, for {kill:?}, left the state at {phase:?}, after stops with {read} rows read and {written} written"
        );
        i += 1;
        if i == kills.len() && ended.current == 0 {
            kills.push(Kill::Live);
        }
    }
    // a run whose kills all came too late would have proved nothing
    assert!(
        ended.first_table > 0
            && ended.second_table > 0
            && ended.mirrors > 0
            && ended.writing > 0
            && ended.current > 0
            && ended.moved_while_writing > 0,
        "seed {seed}: {ended}"
    );

    let running = f.spawn();
    // The runs before it may have written everything, and then the caller
    // stops this one at once: a stop is clean only once the run listens for it.
    running.wait_stderr(|e| e.contains("info: resuming after "), TIMEOUT);
    if let Err(RecvTimeoutError::Timeout) = finished.recv_timeout(TIMEOUT) {
        panic!("seed {seed}: the writer did not finish within {TIMEOUT:?}");
    }
    // on a panic, the channel closes and the writer's message is above
    let notes = writer.join();
    let notes = notes.unwrap_or_else(|_| panic!("seed {seed}: the writer failed"));
    (running, ended, notes)
}

/// New tables `name` and `{name}_b`, each with its `SEED_ROWS` rows, and a
/// publication of both, then a slot, so that the slot knows nothing of the
/// rows.
fn seeded(server: &PgServer, name: &str) -> (Workload, Slot) {
    let tables = [name, &format!("{name}_b")];
    let workload = Workload::full(&tables, Identity::Default, SEED_ROWS, IDS);
    run_sql(&mut server.admin(), &workload.setup_sql()).unwrap();
    (workload, Slot::logical(server, name))
}

/// Compares the mirrors that the last run of `f` left, which stopped cleanly with everything
/// the writer made, with their tables. Gives their rows.
fn mirrors_are_right(f: &StreamFixture, server: &PgServer, slot: &str, seed: u64) -> usize {
    wait_slot_inactive(server, slot);
    let mut source = server.pinned("slip");
    compare_mirrors(f, &mirrored_tables(f), &mut source, seed)
        .unwrap_or_else(|failure| panic!("{failure}"))
}

/// The writer's `TRANSACTIONS` transactions. With `truncates`, those from
/// `FIRST_TRUNCATE` on may truncate a table.
fn writes(workload: &mut Workload, rng: &mut Rng, truncates: bool) -> Batch {
    let mut batch = workload.batch(rng, FIRST_TRUNCATE, false);
    batch.append(workload.batch(rng, TRANSACTIONS - FIRST_TRUNCATE, truncates));
    batch
}

/// The ids of the table at `table` after `changes`, which began with its `SEED_ROWS` rows.
fn ids_after(changes: &[Vec<(usize, Change)>], table: usize) -> BTreeSet<i64> {
    let mut ids: BTreeSet<i64> = (1..=SEED_ROWS).collect();
    for (_, change) in changes.iter().flatten().filter(|(of, _)| *of == table) {
        match *change {
            Change::Insert(id) | Change::Update(id) => {
                ids.insert(id);
            }
            Change::Delete(id) => {
                ids.remove(&id);
            }
            Change::Rekey { from, to } => {
                ids.remove(&from);
                ids.insert(to);
            }
            Change::Truncate => ids.clear(),
        }
    }
    ids
}

/// Whether `lines`, each `upsert 5`, `delete 5`, or `truncate`, are what a
/// model may write for a transaction that makes `changes` to its table, when it had the rows
/// `held` before. A model without a filter has one line, or two for a new key, for each
/// change. One with a filter writes nothing for a row it drops and did not hold, and must
/// delete one that it held.
///
/// This does not know which rows pass a filter. So for a model with one it takes two faults
/// for right: an upsert that is missing, since the filter could have dropped the row, and
/// with it the missing delete of a row that came and went within the transaction. The rows
/// at the end and the mirrors show both, unless a later change of the row heals them.
fn fits(lines: &[String], changes: &[Change], filtered: bool, held: &BTreeSet<i64>) -> bool {
    // Whether the model holds the row `id` once it has written the first `at` lines.
    let holds = |at: usize, id: i64| {
        let (upsert, delete) = (format!("upsert {id}"), format!("delete {id}"));
        let last = lines[..at].iter().rev().find_map(|line| match line {
            line if *line == upsert => Some(true),
            line if *line == delete || line == "truncate" => Some(false),
            _ => None,
        });
        last.unwrap_or_else(|| held.contains(&id))
    };
    // how many of the lines the changes so far may have written
    let mut ends = BTreeSet::from([0]);
    for change in changes {
        // The row before the change, if the model may have held one, and the row after it.
        let (from, to) = match *change {
            Change::Insert(id) => (None, Some(id)),
            Change::Update(id) => (Some(id), Some(id)),
            Change::Delete(id) => (Some(id), None),
            Change::Rekey { from, to } => (Some(from), Some(to)),
            Change::Truncate => {
                let truncated = ends
                    .iter()
                    .filter(|&&at| lines[at..].starts_with(&["truncate".to_string()]));
                ends = truncated.map(|at| at + 1).collect();
                continue;
            }
        };
        let after = |at: usize| {
            let held = from.filter(|&id| !filtered || holds(at, id));
            let deletes = held.map(|id| format!("delete {id}"));
            // An upsert under the same key replaces the row.
            let first = deletes.clone().filter(|_| from != to);
            let passes = to.map(|id| {
                let upsert = format!("upsert {id}");
                first.into_iter().chain([upsert]).collect::<Vec<String>>()
            });
            let drops = (filtered || to.is_none()).then(|| Vec::from_iter(deletes));
            let written = passes.into_iter().chain(drops);
            let written = written.filter(|step| lines[at..].starts_with(step));
            written.map(|step| at + step.len()).collect::<Vec<usize>>()
        };
        ends = ends.iter().flat_map(|&at| after(at)).collect();
    }
    ends.contains(&lines.len())
}

/// The rows of `held` that `changes` are about, for a message.
fn held_of(changes: &[Change], held: &BTreeSet<i64>) -> BTreeSet<i64> {
    let ids = changes.iter().flat_map(|change| match *change {
        Change::Insert(id) | Change::Update(id) | Change::Delete(id) => vec![id],
        Change::Rekey { from, to } => vec![from, to],
        Change::Truncate => vec![],
    });
    ids.filter(|id| held.contains(id)).collect()
}

/// The rows a model holds after `lines`, which `fits` let through, when it had `held` before.
fn held_after(lines: &[String], held: &mut BTreeSet<i64>) {
    for line in lines {
        match line.split_once(' ') {
            Some(("upsert", id)) => _ = held.insert(id.parse().unwrap()),
            Some(("delete", id)) => _ = held.remove(&id.parse().unwrap()),
            _ => held.clear(),
        }
    }
}

#[test]
fn a_line_that_is_missing_or_too_many_does_not_fit() {
    use Change::*;
    let held = BTreeSet::from([1, 2]);
    let check = |lines: &[&str], changes: &[Change], filtered: bool| {
        let lines: Vec<String> = lines.iter().map(|line| line.to_string()).collect();
        fits(&lines, changes, filtered, &held)
    };
    let moved = [Rekey { from: 1, to: 7 }];
    // what a model with a filter writes for a row that it held, and for one that it did not
    let filtered: [(&[&str], &[Change]); 14] = [
        (&["delete 1"], &[Delete(1)]),
        (&[], &[Delete(3)]),
        (&["delete 1"], &[Update(1)]),
        (&["upsert 1"], &[Update(1)]),
        (&["upsert 3"], &[Update(3)]),
        (&[], &[Update(3)]),
        (&["upsert 3"], &[Insert(3)]),
        (&[], &[Insert(3)]),
        (&["delete 1"], &moved),
        (&["delete 1", "upsert 7"], &moved),
        (&["upsert 7"], &[Rekey { from: 3, to: 7 }]),
        (&[], &[Rekey { from: 3, to: 7 }]),
        (&["truncate"], &[Truncate, Delete(1)]),
        // the first update left it out and the second let it in, so the delete has a line
        (
            &["upsert 3", "delete 3"],
            &[Update(3), Update(3), Delete(3)],
        ),
    ];
    for (lines, changes) in filtered {
        assert!(check(lines, changes, true), "{lines:?} for {changes:?}");
    }
    let wrong: [(&[&str], &[Change]); 11] = [
        // lost deletes, some of which a later change heals
        (&[], &[Delete(1)]),
        (&["upsert 1"], &[Delete(1), Insert(1)]),
        (&[], &[Update(1)]),
        (&["upsert 2"], &[Update(1), Update(2)]),
        (&["upsert 7"], &moved),
        (&[], &moved),
        (&["upsert 3"], &[Insert(3), Delete(3)]),
        (&[], &[Truncate]),
        // deletes of rows that it does not hold
        (&["delete 3"], &[Delete(3)]),
        (&["delete 3"], &[Update(3)]),
        (&["truncate", "delete 1"], &[Truncate, Delete(1)]),
    ];
    for (lines, changes) in wrong {
        assert!(!check(lines, changes, true), "{lines:?} for {changes:?}");
    }
    // without a filter each change has its line
    for (lines, changes, fit) in [
        (&["upsert 1"][..], &[Update(1)][..], true),
        (&[], &[Update(1)], false),
        (&["delete 1"], &[Update(1)], false),
        (&["delete 1"], &[Delete(1)], true),
        (&[], &[Delete(1)], false),
        (&["upsert 3"], &[Insert(3)], true),
        (&[], &[Insert(3)], false),
        (&["delete 1", "upsert 7"], &moved, true),
        (&["upsert 7"], &moved, false),
        (&["delete 1"], &moved, false),
    ] {
        assert!(
            check(lines, changes, false) == fit,
            "{lines:?} for {changes:?}"
        );
    }

    let mut held = held.clone();
    let lines = ["upsert 3", "delete 1"].map(str::to_string);
    held_after(&lines, &mut held);
    assert_eq!(held, BTreeSet::from([2, 3]));
    held_after(&["truncate", "upsert 4"].map(str::to_string), &mut held);
    assert_eq!(held, BTreeSet::from([4]));
}

#[test]
fn kills_at_random_points_lose_and_repeat_nothing() {
    kills_leave_a_complete_file("kill_t", true);
}

#[test]
fn kills_lose_no_row_the_table_started_with() {
    kills_leave_a_complete_file("kill_t_kept", false);
}

fn kills_leave_a_complete_file(name: &str, truncates: bool) {
    let started = Instant::now();
    let (mut rng, seed) = Rng::from_env();
    let _show_seed = ShowSeed(seed);
    let server = PgServer::shared();
    let (mut workload, _slot) = seeded(server, name);
    let mut f = StreamFixture::new(server, name, name, name);
    let models = models(name);
    f.with_models(&model_files(&models));

    let Batch {
        mut sql,
        mut changes,
        mut places,
        left_out,
    } = writes(&mut workload, &mut rng, truncates);
    // the last transaction inserts id -1, which the last run waits for
    places.push(sql.len());
    sql.push(workload.marker().ensure);
    changes.push(vec![(0, Change::Insert(MARKER_ID))]);
    let kills = random_kills(&mut rng);
    let (running, ended, notes) = kill_and_restart(&f, server, name, None, sql, &kills, seed);
    let notes: Vec<Note> = places.iter().map(|&place| notes[place]).collect();
    wait_for(&f, has_last_transaction, TIMEOUT);
    let out = running.stop();
    assert_no_secrets(&out);
    assert_eq!(
        out.status.code(),
        Some(0),
        "seed {seed}: the last run did not stop cleanly; stderr:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );

    let path = f.changes_path();
    let mut source = server.pinned("slip");
    for (table, table_name) in [name.to_string(), format!("{name}_b")].iter().enumerate() {
        let found = read(&mut source, &format!("select id from {table_name}"));
        let ids = found.rows.iter().map(|row| row[0].as_ref().unwrap());
        let mut ids: BTreeSet<i64> = ids.map(|id| id.parse().unwrap()).collect();
        // the marker is on the first table alone
        assert_eq!(
            ids.remove(&MARKER_ID),
            table == 0,
            "seed {seed}: the marker row in {table_name}"
        );
        assert_eq!(
            &ids,
            workload.ids(table),
            "seed {seed}: the workload's own account of the ids of {table_name} is wrong"
        );
    }
    let found = transactions(&path);
    let at = written_at(&f.path("state"));
    let earlier = copied_before(&notes, at, found.len());
    assert!(earlier > 0, "seed {seed}: the copies had no transaction");
    let (before, changes) = changes.split_at(earlier);
    assert_eq!(models.len(), SHAPES.len());
    let (mut rows_held, mut rows_copied, mut commits) = (0, 0, 0);
    for (Side { model, sql, key }, (table, filtered)) in models.iter().zip(SHAPES) {
        let expected = read(&mut source, sql);
        let (rows, positions) = replay(&path, model);
        let replayed = Table {
            columns: expected.columns.clone(),
            rows: rows.into_values().collect(),
        };
        let differences = compare(&replayed, &expected, &[&key[0]]);
        assert!(
            differences.is_empty(),
            "seed {seed}: replaying the file does not give model {model}: {differences}"
        );
        for pair in positions.windows(2) {
            assert!(
                pair[0] < pair[1],
                "seed {seed}: commit marker {} follows commit marker {}",
                lsn::show(pair[1]),
                lsn::show(pair[0])
            );
        }
        // The notes leave this open for a transaction that others wrote WAL after.
        assert!(
            positions[0] > at,
            "seed {seed}: the first transaction ends at {}, and the copies had everything up to {}",
            lsn::show(positions[0]),
            lsn::show(at)
        );
        // the writing resumed exactly after the last row it recorded, each time
        let copied = filled_ids(&path, model, &key[0]);
        assert!(
            !copied.is_empty() && copied.is_sorted_by(|a, b| a < b),
            "seed {seed}: the copied rows of model {model} are not each there once, in key order"
        );
        // A row that is missing or too many would not show in the replay if a later
        // transaction writes or deletes it.
        let copied: BTreeSet<i64> = copied.into_iter().collect();
        let held = ids_after(before, table);
        let lacking: Vec<&i64> = held.difference(&copied).filter(|_| !filtered).collect();
        let extra: Vec<&i64> = copied.difference(&held).collect();
        assert!(
            lacking.is_empty() && extra.is_empty(),
            "seed {seed}: the copied rows of model {model} are not those after {earlier} transactions: {lacking:?} are missing, and {extra:?} are too many"
        );

        // every transaction has its marker, and the model's lines in it are
        // whole, also for one that changes only the other table
        let mut held = copied.clone();
        for (i, (lines, changes)) in found.iter().zip(changes).enumerate() {
            let lines: Vec<String> = lines
                .iter()
                .filter(|(of, _)| of == model)
                .map(|(_, line)| line.clone())
                .collect();
            let changes: Vec<Change> = changes
                .iter()
                .filter(|(of, _)| *of == table)
                .map(|(_, change)| *change)
                .collect();
            assert!(
                fits(&lines, &changes, filtered, &held),
                "seed {seed}: transaction {i} after the {earlier} that were copied, of model {model}: the file has {lines:?}, the writer made {changes:?}, and the model had {:?} of these rows",
                held_of(&changes, &held)
            );
            held_after(&lines, &mut held);
        }
        rows_held += replayed.rows.len();
        rows_copied += copied.len();
        commits = positions.len();
    }
    let mirrored = mirrors_are_right(&f, server, name, seed);
    eprintln!(
        "seed {seed}: {ended}; {} and {} updates left out a large value, with the same key and a new one; {rows_copied} rows copied with {earlier} transactions, {commits} after that, {rows_held} rows, {mirrored} in the mirrors, in {:.2?}",
        left_out.same_key,
        left_out.new_key,
        started.elapsed()
    );
}

#[test]
fn kills_at_random_points_keep_a_postgres_copy_equal_to_the_table() {
    kills_leave_an_equal_copy("kill_p", true);
}

#[test]
fn kills_lose_no_row_a_postgres_copy_started_with() {
    kills_leave_an_equal_copy("kill_p_kept", false);
}

fn kills_leave_an_equal_copy(name: &str, truncates: bool) {
    let started = Instant::now();
    let (mut rng, seed) = Rng::from_env();
    let _show_seed = ShowSeed(seed);
    let server = PgServer::shared();
    let (mut workload, _slot) = seeded(server, name);
    let mut f = StreamFixture::postgres(server, name, name, name, name);
    let models = models(name);
    f.with_models(&model_files(&models));

    let Batch { sql, left_out, .. } = writes(&mut workload, &mut rng, truncates);
    let kills = random_kills(&mut rng);
    let (mut running, ended, _) = kill_and_restart(&f, server, name, Some(name), sql, &kills, seed);

    let mut sides = Sides::new(server, name, models);
    // before the stop, so that a failure still shows what slip-stream wrote
    let rows = sides
        .catch_up(&workload.marker(), &mut running, TIMEOUT)
        .and_then(|()| sides.compare())
        .unwrap_or_else(|failure| panic!("seed {seed}: {failure}"));
    let out = running.stop();
    assert_no_secrets(&out);
    assert_eq!(
        out.status.code(),
        Some(0),
        "seed {seed}: the last run did not stop cleanly; stderr:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let mirrored = mirrors_are_right(&f, server, name, seed);
    eprintln!(
        "seed {seed}: {ended}; {} and {} updates left out a large value, with the same key and a new one; {rows} rows, {mirrored} in the mirrors, in {:.2?}",
        left_out.same_key,
        left_out.new_key,
        started.elapsed()
    );
}

#[test]
fn replay_keeps_only_complete_transactions() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("changes.jsonl");
    let lines = [
        r#"{"slip_stream":"changes","version":4}"#,
        // the first copy: a row that changes later, and one that does not
        r#"{"model":"t","op":"upsert","key":{"id":1},"row":{"id":1,"n":0,"s":null,"amount":null,"flag":null}}"#,
        r#"{"model":"t","op":"upsert","key":{"id":9},"row":{"id":9,"n":9,"s":null,"amount":null,"flag":null}}"#,
        r#"{"fill":"rows","flush":1}"#,
        r#"{"fill":"done","flush":2,"end":"00000000000000000000000000000018"}"#,
        // another model's change is not this one's
        r#"{"model":"u","op":"truncate"}"#,
        r#"{"model":"t","op":"upsert","key":{"id":1},"row":{"id":1,"n":-5,"s":"a\"b","amount":"1.50","flag":true}}"#,
        r#"{"model":"t","op":"upsert","key":{"id":2},"row":{"id":2,"n":null,"s":null,"amount":null,"flag":false}}"#,
        r#"{"commit":"00000000000000000000000000000010","committed_at":"2026-12-10T00:00:00.000000Z"}"#,
        r#"{"model":"t","op":"delete","key":{"id":2}}"#,
        r#"{"commit":"00000000000000000000000000000020","committed_at":"2026-12-10T00:00:01.000000Z"}"#,
        r#"{"progress":"00000000000000000000000000000030"}"#,
        // a transaction cut short: no marker, then a line without its `\n`
        r#"{"model":"t","op":"truncate"}"#,
        r#"{"model":"t","op":"upsert","key":{"id":3},"row":{"id""#,
    ];
    std::fs::write(&path, lines.join("\n")).unwrap();

    let (rows, commits) = replay(&path, "t");
    let row: Vec<Option<String>> = [
        Some("1"),
        Some("-5"),
        Some("a\"b"),
        Some("1.50"),
        Some("true"),
    ]
    .map(|value| value.map(str::to_string))
    .to_vec();
    let filled = [Some("9"), Some("9"), None, None, None].map(|value| value.map(str::to_string));
    // values in table order, not sorted by column name
    assert_eq!(
        rows,
        Rows::from([("1".to_string(), row), ("9".to_string(), filled.to_vec())])
    );
    let commits: Vec<String> = commits.into_iter().map(lsn::show).collect();
    assert_eq!(commits, ["0/10", "0/20"]);
}

/// Whether the last transaction, the insert of id -1, is in the file with
/// its commit marker.
fn has_last_transaction(lines: &[Value]) -> bool {
    lines
        .iter()
        .position(|line| line["op"] == "upsert" && line["key"]["id"] == -1)
        .is_some_and(|i| {
            lines[i + 1..]
                .iter()
                .any(|line| line.get("commit").is_some())
        })
}

/// Names the seed again after a failure's own message.
struct ShowSeed(u64);

impl Drop for ShowSeed {
    fn drop(&mut self) {
        if thread::panicking() {
            eprintln!(
                "the kill test failed with seed {0}; repeat it with SLIP_STREAM_TEST_SEED={0}",
                self.0
            );
        }
    }
}
