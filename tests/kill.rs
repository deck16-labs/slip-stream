//! The kill tests: a writer changes a table that already holds rows, at
//! random, while slip-stream is killed with SIGKILL and restarted: during the
//! fill, as the fill ends, just after a run has confirmed a position to the
//! slot, and at random points. The change file must still replay to exactly
//! the table, with every transaction in it once, in commit order, and a
//! Postgres copy must equal the table. Each runs with truncates, and without:
//! a truncate takes the fill's rows with it, and whatever was wrong with
//! them. Prints its seed; `SLIP_STREAM_TEST_SEED` repeats a run.

mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::Value;
use slip_stream::position::Position;
use support::assert_no_secrets;
use support::copy::{copy_rows, progress, source_rows, wait_phase, wait_rows};
use support::pg::PgServer;
use support::stream::{
    Rng, Running, Slot, StreamFixture, complete_lines, replay, wait_for, wait_schema_unlocked,
    wait_slot_inactive,
};
use support::workload::{Batch, COLUMNS, Change, MARKER_ID, Workload};

/// Transactions the writer runs before its last one.
const TRANSACTIONS: usize = 600;
/// The first of them that may truncate the table. The writer sends it only
/// once the runs that end during the fill are over: a truncate leaves the
/// fill nothing to copy, so it would finish at once.
const FIRST_TRUNCATE: usize = 100;
/// The rows the table holds before its slot is made, with the ids 1 to this.
/// Enough that a fill is still going a moment after it starts.
const SEED_ROWS: i64 = 40_000;
/// Inserts, updates, and deletes pick one of this many ids, spread evenly
/// over the seeded ones, so that every part of the fill has changes in it.
/// Enough that many rows change only once: another change to a row would hide
/// from a copy's final state that one was lost.
const IDS: i64 = 3000;
/// The most any wait takes; a passing test is done long before.
const TIMEOUT: Duration = Duration::from_secs(30);

/// For pacing the writer: about how long a restart takes before it streams,
/// how long a fill takes, and how long a run then takes to confirm a position
/// to the slot, which it does once per status interval of 1 s.
const RESTART: Duration = Duration::from_millis(100);
const FILL: Duration = Duration::from_millis(500);
const CONFIRMS: Duration = Duration::from_millis(1100);

/// When a run ends, and how: by SIGKILL, except for `StopDuringFill`.
enum Kill {
    /// This long after the fill has started to read.
    DuringFill(Duration),
    /// The same, but by SIGTERM: the run records the rows it copied, so the
    /// next one resumes after them.
    StopDuringFill(Duration),
    /// As soon as the fill's end is recorded.
    AtFillEnd,
    /// As soon as the slot's confirmed position is past where it was. A
    /// restart then finds the slot inside the file, or past it if the run
    /// confirmed a position before its marker left the process's buffer.
    AfterMove,
    /// This long after the start.
    After(Duration),
}

/// About how long `kills` take.
fn expected(kills: &[Kill]) -> Duration {
    kills
        .iter()
        .map(|kill| {
            RESTART
                + match kill {
                    Kill::DuringFill(delay) | Kill::StopDuringFill(delay) | Kill::After(delay) => {
                        *delay
                    }
                    Kill::AtFillEnd => FILL,
                    Kill::AfterMove => CONFIRMS,
                }
        })
        .sum()
}

/// What the destination had recorded when a run ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// The fill, with this many rows of it recorded.
    Filling(u64),
    CatchingUp,
    /// The stream has passed the fill's end.
    Current,
}

/// Where the changes go.
enum Dest<'a> {
    File(PathBuf),
    /// A Postgres schema.
    Copy {
        server: &'a PgServer,
        schema: String,
    },
}

impl Dest<'_> {
    fn phase(&self) -> Phase {
        match self {
            Dest::File(path) => file_phase(path),
            Dest::Copy { server, schema } => match progress(server, schema) {
                None => Phase::Filling(0),
                Some(progress) => match progress.phase.as_str() {
                    "filling" => Phase::Filling(progress.rows_copied as u64),
                    "catching up" => Phase::CatchingUp,
                    _ => Phase::Current,
                },
            },
        }
    }
}

fn file_phase(path: &Path) -> Phase {
    let position = |line: &Value, field: &str| -> Option<Position> {
        Some(line.get(field)?.as_str().unwrap().parse().unwrap())
    };
    let mut rows_copied = 0;
    let mut fill_end = None;
    for line in complete_lines(path) {
        // a row, which is most lines, says nothing here
        if line.starts_with(r#"{"table":"#) {
            continue;
        }
        let line: Value = serde_json::from_str(&line).unwrap();
        if let Some(rows) = line["rows_copied"].as_u64() {
            rows_copied = rows;
        } else if line["fill"] == "done" {
            fill_end = position(&line, "end");
        } else if position(&line, "commit").or(position(&line, "progress")) >= fill_end {
            return Phase::Current;
        }
    }
    match fill_end {
        None => Phase::Filling(rows_copied),
        Some(_) => Phase::CatchingUp,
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
    text.parse().unwrap()
}

/// Polls until the slot's confirmed position is past `before`; panics,
/// naming the seed, after `TIMEOUT`. Polls often: a confirmed marker leaves
/// the process's buffer within milliseconds under load.
fn wait_slot_past(admin: &mut postgres::Client, slot: &str, before: Position, seed: u64) {
    let deadline = Instant::now() + TIMEOUT;
    while slot_position(admin, slot) <= before {
        assert!(
            Instant::now() < deadline,
            "seed {seed}: slip-stream did not move the slot past {before} within {TIMEOUT:?} of starting"
        );
        thread::sleep(Duration::from_millis(1));
    }
}

/// Three runs that end during the fill, the second of them by a stop: the
/// third resumes after the rows it recorded, and is killed with more rows
/// written that it has not. Then a kill as the fill ends, and five more, two
/// of them when the slot moves.
fn random_kills(rng: &mut Rng) -> Vec<Kill> {
    let mut within = |low, high| Duration::from_millis(rng.range(low, high) as u64);
    vec![
        Kill::DuringFill(Duration::ZERO),
        Kill::StopDuringFill(within(20, 100)),
        Kill::DuringFill(within(20, 100)),
        Kill::AtFillEnd,
        Kill::AfterMove,
        Kill::After(within(50, 500)),
        Kill::After(within(50, 500)),
        Kill::AfterMove,
        Kill::After(within(50, 500)),
    ]
}

/// How many runs ended in each phase, and how many of the kills that came
/// when the slot moved came with the writer still writing.
#[derive(Default)]
struct Ended {
    filling: usize,
    catching_up: usize,
    current: usize,
    moved: usize,
    moved_while_writing: usize,
}

impl fmt::Display for Ended {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} runs ended during the fill, {} during the catch-up, and {} after it; {} of {} after the slot moved with the writer still writing",
            self.filling, self.catching_up, self.current, self.moved_while_writing, self.moved
        )
    }
}

/// Runs the writer's `sql` against the source while `f`, with slot `slot`, is
/// started and ended as `kills` say; then starts the last run, waits for the
/// writer to finish, and returns that run, still going, with how the others
/// ended.
fn kill_and_restart(
    f: &StreamFixture,
    server: &PgServer,
    slot: &str,
    dest: &Dest,
    sql: Vec<String>,
    kills: &[Kill],
    seed: u64,
) -> (Running, Ended) {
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
    // held while the runs that end during the fill go on
    let (filling, fills_over) = mpsc::channel::<()>();
    let mut filling = Some(filling);
    let during_fill = |kill: &Kill| matches!(kill, Kill::DuringFill(_) | Kill::StopDuringFill(_));
    let writer = {
        let finish_by = finish_by.clone();
        thread::spawn(move || {
            for (i, sql) in sql.iter().enumerate() {
                if i == FIRST_TRUNCATE {
                    // returns once `filling` is dropped
                    let _ = fills_over.recv();
                }
                let end = Duration::from_millis(finish_by.load(Ordering::Relaxed));
                let due = start + end * i as u32 / transactions as u32;
                if let Some(wait) = due.checked_duration_since(Instant::now()) {
                    thread::sleep(wait);
                }
                if let Err(error) = client.batch_execute(sql) {
                    panic!("the writer's transaction {i} failed: {error}");
                }
            }
            let _ = done.send(());
        })
    };

    let mut admin = server.admin();
    let mut ended = Ended::default();
    let mut recorded = 0;
    for (i, kill) in kills.iter().enumerate() {
        finish_after(expected(&kills[i..]));
        if !kills[i..].iter().any(during_fill) {
            drop(filling.take());
        }
        let before = slot_position(&mut admin, slot);
        let running = f.spawn();
        let fill_starts =
            || running.wait_stderr(|e| e.contains("info: copying the rows of"), TIMEOUT);
        match kill {
            Kill::DuringFill(delay) | Kill::StopDuringFill(delay) => {
                fill_starts();
                thread::sleep(*delay);
            }
            Kill::AtFillEnd => {
                running.wait_stderr(|e| e.contains("; the fill ended at "), TIMEOUT);
            }
            Kill::AfterMove => {
                wait_slot_past(&mut admin, slot, before, seed);
                ended.moved += 1;
                if !writer.is_finished() {
                    ended.moved_while_writing += 1;
                }
            }
            Kill::After(delay) => thread::sleep(*delay),
        }
        if let Kill::StopDuringFill(_) = kill {
            let out = running.stop();
            assert_eq!(
                out.status.code(),
                Some(0),
                "seed {seed}: the run stopped during the fill did not exit cleanly; stderr:\n{}",
                String::from_utf8_lossy(&out.stderr)
            );
        } else {
            running.kill();
        }
        wait_slot_inactive(server, slot);
        if let Dest::Copy { schema, .. } = dest {
            wait_schema_unlocked(server, schema);
        }

        let phase = dest.phase();
        match phase {
            Phase::Filling(_) => ended.filling += 1,
            Phase::CatchingUp => ended.catching_up += 1,
            Phase::Current => ended.current += 1,
        }
        match (kill, phase) {
            (Kill::DuringFill(_), Phase::Filling(rows)) => assert!(
                rows >= recorded,
                "seed {seed}: the fill had recorded {recorded} rows, and then only {rows}"
            ),
            (Kill::StopDuringFill(_), Phase::Filling(rows)) => {
                assert!(rows > 0, "seed {seed}: a stop recorded no rows of the fill");
                recorded = rows;
            }
            (Kill::DuringFill(_) | Kill::StopDuringFill(_), _) => {
                panic!("seed {seed}: the fill finished before run {i} was ended: raise SEED_ROWS")
            }
            (Kill::AtFillEnd, Phase::Filling(_)) => {
                panic!("seed {seed}: the fill logged its end before recording it")
            }
            _ => {}
        }
    }

    let running = f.spawn();
    // The runs before it may have written everything, and then the caller
    // stops this one at once: a stop is clean only once the run listens for it.
    running.wait_stderr(|e| e.contains("info: resuming after "), TIMEOUT);
    if let Err(RecvTimeoutError::Timeout) = finished.recv_timeout(TIMEOUT) {
        panic!("seed {seed}: the writer did not finish within {TIMEOUT:?}");
    }
    // on a panic, the channel closes and the writer's message is above
    assert!(writer.join().is_ok(), "seed {seed}: the writer failed");
    (running, ended)
}

/// Rows by key text, each value as `::text` gives it.
type Rows = BTreeMap<String, Vec<Option<String>>>;

/// A new table `name` with its `SEED_ROWS` rows and a publication, then a slot
/// of the same name, so that the slot knows nothing of the rows.
fn seeded(server: &PgServer, name: &str) -> (Workload, Slot) {
    let workload = Workload::full(name, SEED_ROWS, IDS);
    server.admin().batch_execute(&workload.setup_sql()).unwrap();
    (workload, Slot::logical(server, name))
}

/// The writer's `TRANSACTIONS` transactions. With `truncates`, those from
/// `FIRST_TRUNCATE` on may truncate the table.
fn writes(workload: &mut Workload, rng: &mut Rng, truncates: bool) -> Batch {
    let mut batch = workload.batch(rng, FIRST_TRUNCATE, false);
    let rest = workload.batch(rng, TRANSACTIONS - FIRST_TRUNCATE, truncates);
    batch.sql.extend(rest.sql);
    batch.changes.extend(rest.changes);
    batch
}

/// The change lines the file should get from a transaction that makes
/// `changes`: `upsert 5`, `delete 5`, or `truncate`.
fn change_lines(changes: &[Change]) -> Vec<String> {
    let lines = changes.iter().flat_map(|change| match change {
        Change::Insert(id) | Change::Update(id) => vec![format!("upsert {id}")],
        Change::Delete(id) => vec![format!("delete {id}")],
        Change::Rekey { from, to } => vec![format!("delete {from}"), format!("upsert {to}")],
        Change::Truncate => vec!["truncate".to_string()],
    });
    lines.collect()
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
    let f = StreamFixture::new(server, name, name, name);

    let Batch { mut sql, changes } = writes(&mut workload, &mut rng, truncates);
    // the last transaction inserts id -1, which the last run waits for
    sql.push(workload.marker().ensure);
    let mut expected: Vec<Vec<String>> = changes.iter().map(|c| change_lines(c)).collect();
    expected.push(vec![format!("upsert {MARKER_ID}")]);
    let kills = random_kills(&mut rng);
    let dest = Dest::File(f.changes_path());
    let (running, ended) = kill_and_restart(&f, server, name, &dest, sql, &kills, seed);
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
    let table = source_rows(server, name, COLUMNS);
    let mut ids: BTreeSet<i64> = table.keys().map(|id| id.parse().unwrap()).collect();
    assert!(ids.remove(&MARKER_ID), "seed {seed}: the last row is gone");
    assert_eq!(
        &ids,
        workload.ids(),
        "seed {seed}: the workload's own account of the table's ids is wrong"
    );
    let (rows, commits) = replay(&path);
    assert!(
        rows == table,
        "seed {seed}: replaying the file does not give the table: {}",
        differences(&rows, &table)
    );
    for pair in commits.windows(2) {
        assert!(
            pair[0] < pair[1],
            "seed {seed}: commit marker {} follows commit marker {}",
            pair[1],
            pair[0]
        );
    }
    // the fill resumed exactly after the last row it recorded, each time
    let copied = filled_ids(&path);
    assert!(
        copied.is_sorted_by(|a, b| a < b),
        "seed {seed}: the fill's rows are not each there once, in key order"
    );
    let found = transactions(&path);
    if found != expected {
        let first = found
            .iter()
            .zip(&expected)
            .position(|(found, expected)| found != expected)
            .unwrap_or(found.len().min(expected.len()));
        panic!(
            "seed {seed}: the file has {} transactions that change the table, the writer committed {}; they first differ at transaction {first}: the file has {:?}, the writer committed {:?}",
            found.len(),
            expected.len(),
            found.get(first),
            expected.get(first)
        );
    }
    eprintln!(
        "seed {seed}: {ended}; {} rows copied, {} transactions, {} rows, in {:.2?}",
        copied.len(),
        commits.len(),
        rows.len(),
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
    let f = StreamFixture::postgres(server, name, name, name, name);

    let sql = writes(&mut workload, &mut rng, truncates).sql;
    let kills = random_kills(&mut rng);
    let dest = Dest::Copy {
        server,
        schema: name.to_string(),
    };
    let (running, ended) = kill_and_restart(&f, server, name, &dest, sql, &kills, seed);

    wait_phase(server, name, "current", TIMEOUT);
    let expected = source_rows(server, name, COLUMNS);
    let read = || copy_rows(server, "slip_dest", &format!("{name}.{name}"), COLUMNS);
    // the writer is done, so the table is final; the copy catches up to it
    let copy = wait_rows(read, &expected, TIMEOUT);
    let out = running.stop();
    assert_no_secrets(&out);
    assert_eq!(
        out.status.code(),
        Some(0),
        "seed {seed}: the last run did not stop cleanly; stderr:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        copy == expected,
        "seed {seed}: the copy does not equal the table: {}",
        differences(&copy, &expected)
    );
    eprintln!(
        "seed {seed}: {ended}; {} rows, in {:.2?}",
        copy.len(),
        started.elapsed()
    );
}

#[test]
fn replay_keeps_only_complete_transactions() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("changes.jsonl");
    let lines = [
        r#"{"slip_stream":"changes","version":2}"#,
        // the fill: a row that changes later, and one that does not
        r#"{"table":"public.t","op":"upsert","key":{"id":1},"row":{"id":1,"n":0,"s":null,"amount":null,"flag":null}}"#,
        r#"{"table":"public.t","op":"upsert","key":{"id":9},"row":{"id":9,"n":9,"s":null,"amount":null,"flag":null}}"#,
        r#"{"fill":"rows","after":{"id":9},"rows_copied":2}"#,
        r#"{"fill":"done","end":"0/18"}"#,
        r#"{"table":"public.t","op":"upsert","key":{"id":1},"row":{"id":1,"n":-5,"s":"a\"b","amount":"1.50","flag":true}}"#,
        r#"{"table":"public.t","op":"upsert","key":{"id":2},"row":{"id":2,"n":null,"s":null,"amount":null,"flag":false}}"#,
        r#"{"commit":"0/10","committed_at":"2026-12-10T00:00:00.000000Z"}"#,
        r#"{"table":"public.t","op":"delete","key":{"id":2}}"#,
        r#"{"commit":"0/20","committed_at":"2026-12-10T00:00:01.000000Z"}"#,
        r#"{"progress":"0/30"}"#,
        // a transaction cut short: no marker, then a line without its `\n`
        r#"{"table":"public.t","op":"truncate"}"#,
        r#"{"table":"public.t","op":"upsert","key":{"id":3},"row":{"id""#,
    ];
    std::fs::write(&path, lines.join("\n")).unwrap();

    let (rows, commits) = replay(&path);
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
    let commits: Vec<String> = commits.iter().map(ToString::to_string).collect();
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

/// The ids of the rows the fill copied, in the file's order.
fn filled_ids(path: &Path) -> Vec<i64> {
    let lines = complete_lines(path);
    let end = lines
        .iter()
        .rposition(|line| line.starts_with(r#"{"fill":"#))
        .expect("the file has a fill marker");
    lines[..end]
        .iter()
        .filter_map(|line| {
            let line: Value = serde_json::from_str(line).unwrap();
            line["key"]["id"].as_i64()
        })
        .collect()
}

/// The file's complete transactions, each as its change lines: `upsert 5`,
/// `delete 5`, or `truncate`. The rows the fill copied are left out. Panics
/// if a progress marker comes inside a transaction.
fn transactions(path: &Path) -> Vec<Vec<String>> {
    let mut out = Vec::new();
    let mut current = Vec::new();
    for line in complete_lines(path) {
        let line: Value = serde_json::from_str(&line).unwrap();
        if line.get("commit").is_some() {
            out.push(std::mem::take(&mut current));
        } else if line.get("fill").is_some() {
            // the rows before it are the fill's
            current.clear();
        } else if line.get("progress").is_some() {
            assert!(
                current.is_empty(),
                "a progress marker inside a transaction: {line}"
            );
        } else {
            current.push(match line["op"].as_str().unwrap() {
                "truncate" => "truncate".to_string(),
                op => format!("{op} {}", line["key"]["id"]),
            });
        }
    }
    out
}

/// The keys whose rows differ, the first ten in full but with values cut to
/// 40 characters.
fn differences(file: &Rows, table: &Rows) -> String {
    let brief = |row: Option<&Vec<Option<String>>>| match row {
        None => "no row".to_string(),
        Some(values) => {
            let values: Vec<String> = values
                .iter()
                .map(|value| match value {
                    None => "null".to_string(),
                    Some(text) => format!("{:?}", text.chars().take(40).collect::<String>()),
                })
                .collect();
            values.join(", ")
        }
    };
    let keys: BTreeSet<&String> = file.keys().chain(table.keys()).collect();
    let differ: Vec<String> = keys
        .into_iter()
        .filter(|key| file.get(*key) != table.get(*key))
        .map(|key| {
            format!(
                "\n  id {key}: the file has {}; the table has {}",
                brief(file.get(key)),
                brief(table.get(key))
            )
        })
        .collect();
    format!(
        "{} rows differ; the first ones:{}",
        differ.len(),
        differ[..differ.len().min(10)].concat()
    )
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
