# Slice 1.5: Comparison Test Harness Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A shared test harness that runs the real `slip-stream` binary under a random workload, compares the copy with the source at checkpoints, and is proven to catch a dropped insert, update, and delete.

**Architecture:** Three support modules that build on each other in one direction. `compare` reads two sides as text and matches rows by key. `workload` makes batches of SQL from a seed and keeps an account of what they change. `harness` runs a batch, waits until the copy's recorded position is past it, and compares once. `harness` gets SQL, a source query, and a marker as plain values, so it never names the workload's table. The kill tests move onto the same workload, wait, and comparison.

**Tech Stack:** Rust 1.100 (edition 2024). Dev-dependencies already present: postgres 0.19, tempfile, serde_json.

**Spec:** `docs/specs/2026-12-27-slice-1-5-comparison-harness-design.md`. Read it with this plan.

## Before you start

The spec was committed to `main` (4d2d23f) after `feat/slice-1-5` was made, so it is missing from this branch. Run `git merge --ff-only main` in the worktree. Expected: a fast-forward that touches only `docs/`.

## Global Constraints

- Nothing in `src/` changes. No test-only code or switches in the shipped binary.
- No new dependencies.
- The harness runs on the throwaway servers the tests already use, with the destination (`slip_dest`) as a second database on the source's server.
- No known password in any output (`assert_no_secrets`).
- Never call `std::env::set_var`.
- `#[test]` functions go in `tests/*.rs`, never in `tests/support/`: every test binary compiles that folder, so a test there would run eleven times.
- Everything the seed decides must repeat with the seed. Use `BTreeMap` and `BTreeSet`, never iterate a `HashMap`, and draw every random choice from the test's one `Rng`.
- This machine has no Postgres of its own. Run tests in the containers, from the worktree: `docker compose run --rm pg18 cargo test --locked --test harness`. Run `cargo fmt --check` and `cargo clippy --all-targets -- -D warnings` directly.
- Each task ends with fmt, clippy, and the whole suite on pg18 passing.
- Commit messages: a short imperative sentence, like the existing history, ending with the Co-Authored-By trailer your session supplies.

## Review Focus

1. **slip-stream exits by itself during a checkpoint** (a failed check, a lost slot). The failure must say so at once, with the exit status, not "did not catch up" after 30 s. Test: `an_exit_is_reported_as_an_exit` (Task 3).
2. **A copy that is held up.** It must read as late, not as wrong, and a later checkpoint must pass once it is free. Test: `a_held_up_copy_is_late_not_wrong` (Task 3).
3. **A batch that ends in a truncate.** It takes the marker row with it and leaves nothing else, and the checkpoint must still pass. Test: `an_emptied_table_passes_its_checkpoint` (Task 3).
4. **Repeating a run by its seed.** The table, every batch, and later random choices must come out the same. Test: `a_seed_repeats_the_workload` (Task 2).
5. **Keys of several columns, with a comma or a NULL in one**, as the joins of 2.3 will bring. Two different keys must never be taken for one. Test: `compound_keys_are_never_confused` (Task 1).

---

## File Structure

```
tests/support/compare.rs    new: Table, read, compare, Differences and how they print
tests/support/workload.rs   new: Workload, Batch, Change, Kind, Marker (moved out of tests/kill.rs, plus the stamp)
tests/support/harness.rs    new: Sides (catch_up, compare), Failure, Harness, FailedCheckpoint
tests/support/mod.rs        + the three modules
tests/support/pg.rs         + PgServer::pinned
tests/support/copy.rs       + read_progress, split from progress
tests/support/stream.rs     + Running::exited
tests/harness.rs            new: tests of the comparison and the workload, the three passing runs, the drops
tests/kill.rs               uses the shared workload, wait, and comparison
```

---

### Task 1: The comparison

**Files:**
- Create: `tests/support/compare.rs`, `tests/harness.rs`
- Modify: `tests/support/mod.rs` (add `pub mod compare;`), `tests/support/pg.rs` (beside `admin_db`)

**Interfaces:**
- Consumes: `slip_stream::pg::OPTIONS`, `slip_stream::config::names::quote_ident`.
- Produces, in `support::pg`:
  - `pub fn pinned(&self, db: &str) -> postgres::Client` on `PgServer`: like `admin_db`, with `.options(OPTIONS)`, so both sides of a comparison print values alike.
- Produces, in `support::compare`:

```rust
/// A row's values as Postgres's text form, `None` for NULL, in column order.
pub type Row = Vec<Option<String>>;

#[derive(Debug, Clone)]
pub struct Table { pub columns: Vec<String>, pub rows: Vec<Row> }

/// The rows of `query`, every value cast to text.
pub fn read(client: &mut postgres::Client, query: &str) -> Table;

/// A key whose rows are not exactly one equal row on each side.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Difference { pub key: Row, pub copy: Vec<Row>, pub source: Vec<Row> }

/// In key order.
#[derive(Debug, Clone)]
pub struct Differences { pub key: Vec<String>, pub rows: Vec<Difference> }
impl Differences { pub fn is_empty(&self) -> bool; }
impl fmt::Display for Differences { .. }

/// `key` names columns that both tables have.
pub fn compare(copy: &Table, source: &Table, key: &[&str]) -> Differences;
```

- [ ] **Step 1: Write the failing tests** in `tests/harness.rs`, with `mod support;`:

```rust
fn table(columns: &[&str], rows: &[&[Option<&str>]]) -> Table {
    Table {
        columns: columns.iter().map(|c| c.to_string()).collect(),
        rows: rows
            .iter()
            .map(|row| row.iter().map(|v| v.map(str::to_string)).collect())
            .collect(),
    }
}

#[test]
fn equal_tables_have_no_differences_in_any_row_order() {
    let copy = table(&["id", "s"], &[&[Some("1"), Some("a")], &[Some("2"), None]]);
    let source = table(&["id", "s"], &[&[Some("2"), None], &[Some("1"), Some("a")]]);
    assert!(compare(&copy, &source, &["id"]).is_empty());
}

#[test]
fn a_missing_an_extra_and_a_different_row_are_told_apart() {
    let copy = table(
        &["id", "s"],
        &[&[Some("1"), Some("a")], &[Some("2"), Some("b")], &[Some("3"), Some("c")]],
    );
    let source = table(
        &["id", "s"],
        &[&[Some("1"), Some("a")], &[Some("2"), Some("x")], &[Some("4"), Some("d")]],
    );
    assert_eq!(
        compare(&copy, &source, &["id"]).to_string(),
        "3 rows differ\
         \n  id 2: the copy has \"2\", \"b\"; the source has \"2\", \"x\"\
         \n  id 3: the copy has \"3\", \"c\"; the source has no row\
         \n  id 4: the copy has no row; the source has \"4\", \"d\""
    );
}

#[test]
fn null_is_not_an_empty_string() {
    let copy = table(&["id", "s"], &[&[Some("1"), None]]);
    let source = table(&["id", "s"], &[&[Some("1"), Some("")]]);
    assert_eq!(
        compare(&copy, &source, &["id"]).to_string(),
        "1 row differs\n  id 1: the copy has \"1\", null; the source has \"1\", \"\""
    );
}

#[test]
fn a_key_that_appears_twice_is_a_difference_even_on_both_sides() {
    let once = table(&["id"], &[&[Some("1")]]);
    let twice = table(&["id"], &[&[Some("1")], &[Some("1")]]);
    let text = |copy, source| compare(copy, source, &["id"]).to_string();
    assert_eq!(
        text(&twice, &once),
        "1 row differs\n  id 1: the copy has 2 rows: \"1\" and \"1\"; the source has \"1\""
    );
    assert_eq!(
        text(&once, &twice),
        "1 row differs\n  id 1: the copy has \"1\"; the source has 2 rows: \"1\" and \"1\""
    );
    assert_eq!(compare(&twice, &twice, &["id"]).rows.len(), 1);
}

#[test]
fn compound_keys_are_never_confused() {
    let copy = table(&["a", "b"], &[&[Some("x,y"), Some("z")], &[Some("k"), None]]);
    let source = table(&["a", "b"], &[&[Some("x"), Some("y,z")], &[Some("k"), Some("")]]);
    let found = compare(&copy, &source, &["b", "a"]);
    assert_eq!(found.rows.len(), 4);
    assert!(
        found.to_string().contains("\n  b z, a x,y: the copy has \"x,y\", \"z\"; the source has no row"),
        "{found}"
    );
}

#[test]
fn a_failure_shows_ten_rows_with_long_values_cut() {
    let long = "é".repeat(100);
    let ids: Vec<String> = (10..22).map(|id| id.to_string()).collect();
    let rows: Vec<Vec<Option<&str>>> =
        ids.iter().map(|id| vec![Some(id.as_str()), Some(long.as_str())]).collect();
    let rows: Vec<&[Option<&str>]> = rows.iter().map(Vec::as_slice).collect();
    let text = compare(&table(&["id", "s"], &rows), &table(&["id", "s"], &[]), &["id"]).to_string();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines[0], "12 rows differ; the first 10:");
    assert_eq!(lines.len(), 11);
    assert_eq!(lines[1].matches('é').count(), 40);
}

#[test]
fn a_query_is_read_as_text_by_its_own_column_names() {
    let mut client = PgServer::shared().pinned("slip");
    let read = compare::read(
        &mut client,
        r#"select 7 as "Mixed Case", null::int as n, '' as e, true as t, 1.50 as d,
                  '2026-12-27 10:00+02'::timestamptz as at"#,
    );
    assert_eq!(read.columns, ["Mixed Case", "n", "e", "t", "d", "at"]);
    let text = |v: &str| Some(v.to_string());
    assert_eq!(
        read.rows,
        [[text("7"), None, text(""), text("true"), text("1.50"), text("2026-12-27 08:00:00+00")]]
    );
}
```

- [ ] **Step 2: Run them to see them fail.** `docker compose run --rm pg18 cargo test --locked --test harness`. Expected: it does not compile, because `support::compare` is missing.
- [ ] **Step 3: Implement** `pinned` and `compare.rs`.
  - `read` prepares `select * from ({query}) q` for the column names, then selects `q.{quoted name}::text` for each.
  - `compare` groups each side into a `BTreeMap<Row, Vec<Row>>` by key values, so a NULL stays apart from an empty string.
  - In a printed line, key values are bare (`null` for NULL) and other values are `{:?}`. Both are cut to 40 characters, not bytes.
- [ ] **Step 4: Run them again.** Expected: 7 passed. Then fmt, clippy, and the suite.
- [ ] **Step 5: Commit** with "Compare two sides of a copy by key, as text".

---

### Task 2: The shared workload

**Files:**
- Create: `tests/support/workload.rs`
- Modify: `tests/support/mod.rs`, `tests/harness.rs`
- Modify: `tests/kill.rs`: `Workload` and its value helpers (lines 557–761) move out; `COLUMNS` and `seeded` (357–375), and both `kills_leave_..` functions change

**Interfaces:**
- Consumes: `support::stream::Rng`.
- Produces, in `support::workload`:

```rust
/// The table's columns, in table order.
pub const COLUMNS: &str = "id, n, s, amount, flag, stamp";
/// The marker row's id, which the workload never uses.
pub const MARKER_ID: i64 = -1;

/// The two statements a checkpoint runs to move slip-stream's position.
pub struct Marker {
    /// Inserts the marker row unless it is there.
    pub ensure: String,
    /// Updates it to the values it has.
    pub touch: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Change { Insert(i64), Update(i64), Delete(i64), Rekey { from: i64, to: i64 }, Truncate }

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind { Insert, Update, Delete }

pub struct Batch {
    /// Each transaction's SQL, sent in one round trip.
    pub sql: Vec<String>,
    /// What each committed transaction that changes the table does, in commit order.
    pub changes: Vec<Vec<Change>>,
}
impl Batch {
    /// The ids changed exactly once in the batch, and by `kind`, in order. A key
    /// change counts as a change of both its ids, and is none of the kinds.
    /// Panics if the batch truncates.
    pub fn changed_once(&self, kind: Kind) -> Vec<i64>;
}

impl Workload {
    /// Changes the ids 1 to `ids`, each of which starts with a row one time in two.
    pub fn half_full(rng: &mut Rng, table: &str, ids: i64) -> Workload;
    /// Starts with the rows 1 to `rows`, and changes `ids` of them, spread evenly.
    pub fn full(table: &str, rows: i64, ids: i64) -> Workload;
    /// Makes the table with its first rows, and a publication of the same name.
    /// Panics once a batch has been made.
    pub fn setup_sql(&self) -> String;
    pub fn batch(&mut self, rng: &mut Rng, transactions: usize, truncates: bool) -> Batch;
    /// The ids in the table after the batches so far, without the marker.
    pub fn ids(&self) -> &BTreeSet<i64>;
    pub fn marker(&self) -> Marker;
}
```

- [ ] **Step 1: Write the failing tests** in `tests/harness.rs`:

```rust
/// The ids the harness's own tests change.
const IDS: i64 = 3000;

#[test]
fn a_seed_repeats_the_workload() {
    let run = || {
        let mut rng = Rng::new(7);
        let mut workload = Workload::half_full(&mut rng, "t", IDS);
        let setup = workload.setup_sql();
        let batch = workload.batch(&mut rng, 200, true);
        (setup, batch.sql, batch.changes, rng.next_u64())
    };
    assert!(run() == run(), "the same seed gave two workloads");
}

#[test]
fn changed_once_leaves_out_repeated_ids_and_key_changes() {
    use Change::*;
    let batch = Batch {
        sql: Vec::new(),
        changes: vec![
            vec![Insert(1), Update(2), Delete(3), Insert(4), Rekey { from: 5, to: 6 }],
            vec![Delete(4), Update(6), Insert(7), Update(8), Update(8)],
            vec![Rekey { from: 9, to: 3 }, Delete(10)],
        ],
    };
    assert_eq!(batch.changed_once(Kind::Insert), [1, 7]);
    assert_eq!(batch.changed_once(Kind::Update), [2]);
    assert_eq!(batch.changed_once(Kind::Delete), [10]);
}

#[test]
fn the_workloads_account_matches_the_table() {
    let (mut rng, seed) = Rng::from_env();
    let server = PgServer::shared();
    let mut admin = server.admin();
    let mut workload = Workload::half_full(&mut rng, "account", IDS);
    admin.batch_execute(&workload.setup_sql()).unwrap();
    let before = source_rows(server, "account", COLUMNS);
    assert!((1300..=1700).contains(&before.len()), "seed {seed}: {} rows", before.len());

    let batch = workload.batch(&mut rng, 60, false);
    for sql in &batch.sql {
        admin.batch_execute(sql).unwrap();
    }
    let after = source_rows(server, "account", COLUMNS);
    let stamp = |row: &Vec<Option<String>>| row[5].clone().unwrap();
    for kind in [Kind::Insert, Kind::Update, Kind::Delete] {
        let ids = batch.changed_once(kind);
        assert!(!ids.is_empty(), "seed {seed}: no id changed once by {kind:?}");
        for id in ids {
            let id = id.to_string();
            let (old, new) = (before.get(&id), after.get(&id));
            let right = match kind {
                Kind::Insert => old.is_none() && new.is_some(),
                Kind::Update => old.is_some_and(|o| new.is_some_and(|n| stamp(o) != stamp(n))),
                Kind::Delete => old.is_some() && new.is_none(),
            };
            assert!(right, "seed {seed}: {kind:?} of id {id}: {old:?} became {new:?}");
        }
    }
    let written: Vec<String> = after.values().map(stamp).filter(|s| s != "0").collect();
    let distinct: BTreeSet<&String> = written.iter().collect();
    assert_eq!(distinct.len(), written.len(), "seed {seed}: two rows share a stamp");

    for sql in &workload.batch(&mut rng, 200, true).sql {
        admin.batch_execute(sql).unwrap();
    }
    let after = source_rows(server, "account", "id");
    let ids: BTreeSet<i64> = after.keys().map(|id| id.parse().unwrap()).collect();
    assert_eq!(&ids, workload.ids(), "seed {seed}");
}
```

- [ ] **Step 2: Run them to see them fail.** Expected: it does not compile, because `support::workload` is missing.
- [ ] **Step 3: Implement `workload.rs`** by moving the code out of `tests/kill.rs`, with its mix and value helpers unchanged except as follows.
  - The table is `(id bigint primary key, n int, s text, amount numeric, flag bool, stamp bigint not null)`, with `replica identity full` and `s` as `storage external`. First rows are `g, 'seed ' || g, g / 100.0, g % 2 = 0`, as now, with stamp 0.
  - Every insert, upsert, update, and key change sets `stamp` to the next number of one counter that starts at 1 and never goes back, not even for a transaction that is rolled back. This makes the "`sets` is empty" fallback unnecessary.
  - An upsert is `Insert` when the id has no row, else `Update`. A statement that finds no row records nothing. A rolled-back transaction records nothing and puts the ids back.
  - `truncates` says whether this batch may truncate. It replaces `may_truncate` and `i >= FIRST_TRUNCATE`.
  - The marker row is `(-1, 0, 'marker', 0, true, 0)`. `ensure` ends in `on conflict (id) do nothing`; `touch` is `update {table} set n = n where id = -1`.
- [ ] **Step 4: Move the kill tests onto it.** What they check stays the same.
  - Set-up becomes `Workload::full(name, SEED_ROWS, IDS)`, its `setup_sql()`, and then `Slot::logical`, so that the slot still knows nothing of the rows.
  - The changes are a batch of `FIRST_TRUNCATE` transactions without truncates, then one of `TRANSACTIONS - FIRST_TRUNCATE` with them if the test asks.
  - The file tests append `marker().ensure` as their last transaction. It replaces the old last row, and `has_last_transaction` goes on waiting for id -1. They expect `["upsert -1"]` for it, and `workload.ids()` plus `MARKER_ID` in the table.
  - The Postgres tests need no last row, because `wait_rows` waits for the whole table.
  - `expected` comes from `Batch::changes` through `fn change_lines(changes: &[Change]) -> Vec<String>`: `upsert {id}` for `Insert` and `Update`, `delete {id}`, `delete {from}` then `upsert {to}`, and `truncate`.
- [ ] **Step 5: Run both binaries.** `docker compose run --rm pg18 cargo test --locked --test harness --test kill`, three times, because each run has new seeds. Expected: PASS each time. The file tests check the account against slip-stream's own output, so they are the proof that the move kept the workload right. Then fmt, clippy, and the suite.
- [ ] **Step 6: Commit** with "Share the kill tests' workload, and stamp every write".

---

### Task 3: The core, and the whole-table copy

**Files:**
- Create: `tests/support/harness.rs`
- Modify: `tests/support/mod.rs`, `tests/support/copy.rs` (`progress`), `tests/support/stream.rs` (`Running`), `tests/harness.rs`

**Interfaces:**
- Consumes: Task 1's `compare` module and `PgServer::pinned`; Task 2's `Marker`.
- Produces:

```rust
// support::copy: `progress`, on a session that is already open
pub fn read_progress(client: &mut postgres::Client, schema: &str) -> Option<Progress>;

// support::stream, on Running: how the process ended, if it has. Joins the output
// readers first, so that the stderr a panic prints is complete.
pub fn exited(&mut self) -> Option<ExitStatus>;

// support::harness
/// The most a checkpoint waits for the copy.
pub const TIMEOUT: Duration = Duration::from_secs(30);

/// The source query and the copy it should equal, with a session on each side.
pub struct Sides { .. }
impl Sides {
    /// `query` runs in database `slip`; the copy is `schema.table` in `slip_dest`.
    pub fn new(server: &PgServer, query: &str, schema: &str, table: &str, key: &[&str]) -> Sides;
    /// Waits until the copy has everything committed to the source before this call.
    pub fn catch_up(&mut self, marker: &Marker, running: &mut Running, timeout: Duration)
        -> Result<(), Failure>;
    /// Compares once. Gives the number of source rows, the marker's included.
    pub fn compare(&mut self) -> Result<usize, Failure>;
}

#[derive(Debug)]
pub enum Failure {
    /// The copy was not current and past `past` in time.
    Late { past: Position, found: Option<Progress>, timeout: Duration },
    /// slip-stream ended by itself.
    Exited(ExitStatus),
    Differs(Differences),
}
impl fmt::Display for Failure { .. }

pub struct Harness {
    /// `None` until the first checkpoint starts it.
    pub running: Option<Running>,
    /// `TIMEOUT`, unless a test changes it.
    pub timeout: Duration,
    ..
}
impl Harness {
    /// `checkpoints` is how many the test will run, for messages.
    pub fn new(fixture: StreamFixture, sides: Sides, marker: Marker, seed: u64, checkpoints: usize)
        -> Harness;
    /// Commits `sql`, one transaction each, waits for the copy, and compares.
    pub fn checkpoint(&mut self, sql: &[String]) -> Result<usize, FailedCheckpoint>;
    /// Stops slip-stream. Panics unless it exits with 0, no `error:`, and no secret.
    pub fn stop(self);
}

#[derive(Debug)]
pub struct FailedCheckpoint { pub why: Failure, .. }
impl fmt::Display for FailedCheckpoint { .. }
```

Messages:

| Value | Text |
|---|---|
| `Late` | `did not catch up within 30 s: it is catching up at 0/16B3748, and should be current and past 0/16B3800` |
| `Late`, no position yet | `.. it is filling with no position, and ..` |
| `Late`, no progress table | `.. it has no progress row, and ..` |
| `Exited` | `slip-stream exited by itself: {status}` |
| `Differs` | `Differences` as Task 1 prints it |
| `FailedCheckpoint` | `seed 7: checkpoint 7 of 20 (transactions 181 to 210): {why}`, then on its own line `repeat with SLIP_STREAM_TEST_SEED=7` |
| the same, one transaction | `.. (transaction 5): ..` |

- [ ] **Step 1: Write the failing tests** in `tests/harness.rs`:

```rust
/// A new table `name` with its workload, slot, and harness. Bind them in this
/// order: the harness must be dropped, and slip-stream with it, before the slot.
fn harness(name: &str, rng: &mut Rng, seed: u64, checkpoints: usize) -> (Workload, Slot, Harness) {
    let server = PgServer::shared();
    let workload = Workload::half_full(rng, name, IDS);
    server.admin().batch_execute(&workload.setup_sql()).unwrap();
    let slot = Slot::logical(server, name);
    let fixture = StreamFixture::postgres(server, name, name, name, name);
    let query = format!("select {COLUMNS} from {name}");
    let sides = Sides::new(server, &query, name, name, &["id"]);
    let harness = Harness::new(fixture, sides, workload.marker(), seed, checkpoints);
    (workload, slot, harness)
}

fn a_whole_copy_passes(name: &str, checkpoints: usize, transactions: usize, truncates: bool) {
    let started = Instant::now();
    let (mut rng, seed) = Rng::from_env();
    let (mut workload, _slot, mut harness) = harness(name, &mut rng, seed, checkpoints);
    let (mut changes, mut rows) = (0, 0);
    for _ in 0..checkpoints {
        let batch = workload.batch(&mut rng, transactions, truncates);
        let changed: usize = batch.changes.iter().map(Vec::len).sum();
        // one transaction alone may be rolled back, or find no rows
        assert!(changed > 0 || transactions == 1, "seed {seed}: a batch changed nothing");
        changes += changed;
        rows += harness.checkpoint(&batch.sql).unwrap_or_else(|failed| panic!("{failed}"));
    }
    assert!(changes > 0, "seed {seed}: the whole run changed nothing");
    let table = source_rows(PgServer::shared(), name, "id");
    let mut ids: BTreeSet<i64> = table.keys().map(|id| id.parse().unwrap()).collect();
    assert!(ids.remove(&MARKER_ID), "seed {seed}: the marker row is gone");
    assert_eq!(&ids, workload.ids(), "seed {seed}: the workload's account is wrong");
    harness.stop();
    eprintln!(
        "seed {seed}: {checkpoints} checkpoints, {} transactions, {changes} changes, {rows} rows compared, in {:.2?}",
        checkpoints * transactions,
        started.elapsed()
    );
}

#[test]
fn a_whole_table_copy_passes() {
    a_whole_copy_passes("whole", 20, 30, false);
}

#[test]
fn a_whole_table_copy_passes_with_truncates() {
    a_whole_copy_passes("whole_truncates", 20, 30, true);
}

#[test]
fn a_whole_table_copy_passes_after_every_transaction() {
    a_whole_copy_passes("whole_each", 40, 1, false);
}

#[test]
fn an_emptied_table_passes_its_checkpoint() {
    let (mut rng, seed) = Rng::from_env();
    let (_workload, _slot, mut harness) = harness("emptied", &mut rng, seed, 2);
    for _ in 0..2 {
        let rows = harness.checkpoint(&["truncate emptied".to_string()]);
        // the marker's
        assert_eq!(rows.unwrap_or_else(|failed| panic!("{failed}")), 1);
    }
    harness.stop();
}

#[test]
fn a_held_up_copy_is_late_not_wrong() {
    let (mut rng, seed) = Rng::from_env();
    let (mut workload, _slot, mut harness) = harness("held", &mut rng, seed, 3);
    let mut next = |harness: &mut Harness| {
        let batch = workload.batch(&mut rng, 5, false);
        harness.checkpoint(&batch.sql)
    };
    next(&mut harness).unwrap_or_else(|failed| panic!("{failed}"));

    // readers go on, slip-stream's writes wait
    let mut holder = PgServer::shared().admin_db("slip_dest");
    holder.batch_execute("begin; lock table held.held in share mode").unwrap();
    harness.timeout = Duration::from_secs(1);
    let failed = next(&mut harness).unwrap_err();
    assert!(matches!(failed.why, Failure::Late { .. }), "{failed}");
    let text = failed.to_string();
    let start = format!("seed {seed}: checkpoint 2 of 3 (transactions 6 to 10): did not catch up within 1 s: it is current at ");
    assert!(text.starts_with(&start), "{text}");
    assert!(text.ends_with(&format!("\nrepeat with SLIP_STREAM_TEST_SEED={seed}")), "{text}");

    holder.batch_execute("rollback").unwrap();
    harness.timeout = TIMEOUT;
    next(&mut harness).unwrap_or_else(|failed| panic!("{failed}"));
    harness.stop();
}

#[test]
fn an_exit_is_reported_as_an_exit() {
    let (mut rng, seed) = Rng::from_env();
    let (_workload, _slot, mut harness) = harness("exited", &mut rng, seed, 2);
    let change = ["update exited set n = n".to_string()];
    harness.checkpoint(&change).unwrap_or_else(|failed| panic!("{failed}"));
    let pid = harness.running.as_ref().unwrap().id().to_string();
    assert!(Command::new("kill").args(["-KILL", &pid]).status().unwrap().success());
    let started = Instant::now();
    let failed = harness.checkpoint(&change).unwrap_err();
    assert!(matches!(failed.why, Failure::Exited(_)), "{failed}");
    assert!(
        failed.to_string().contains("checkpoint 2 of 2 (transaction 2): slip-stream exited by itself: signal: 9"),
        "{failed}"
    );
    assert!(started.elapsed() < Duration::from_secs(5));
}
```

- [ ] **Step 2: Run them to see them fail.** Expected: it does not compile, because `support::harness` is missing.
- [ ] **Step 3: Implement `read_progress`, `exited`, and `harness.rs`.** The order inside a checkpoint is what makes a pass mean something:
  - `checkpoint` commits the transactions one after the other on `Sides`' source session. When `running` is `None`, it starts slip-stream after the first half of them, rounded up, so the first batch always begins before slip-stream does. A transaction that fails is a mistake in the test: panic, naming the seed and the transaction.
  - `catch_up` runs, on that same session: `marker.ensure`; `select pg_current_wal_lsn()::text`; `marker.touch`. Then it polls every 5 ms on the open copy session, in this order: `Ok` once the phase is `current` and the position is greater than the one read (greater, not equal); `Exited` if `running.exited()`; `Late` once `timeout` has passed.
  - `compare` runs once and never retries. Both sessions come from `PgServer::pinned`. The copy's columns are those of the source query, quoted.
- [ ] **Step 4: Run them again,** three times. Expected: PASS each time. With `-- --nocapture`, each of the three long runs prints its line. Then fmt, clippy, and the suite.
- [ ] **Step 5: Commit** with "Add a harness that compares a copy with its source at checkpoints".

---

### Task 4: A dropped change is caught

**Files:**
- Modify: `tests/harness.rs`

**Interfaces:**
- Consumes: `harness(..)` from Task 3, `Batch::changed_once`, `Failure::Differs`, `support::copy::source_rows`.

- [ ] **Step 1: Write the tests.** The trigger below was tried on Postgres 14 and 19 while this plan was written: it skips one upsert or one delete, and lets a second write to the same id through.

```rust
/// Makes the copy `{name}.{name}` skip the first write to `id`, and record it in
/// `{name}_drop.skipped`. A schema of its own keeps slip-stream's as it was.
fn skip_first_write(copy: &mut postgres::Client, name: &str, id: i64) {
    copy.batch_execute(&format!(
        "create schema {name}_drop;
         create table {name}_drop.skipped (op text not null, id bigint not null);
         create function {name}_drop.skip_first() returns trigger language plpgsql as $$
         declare
           row_id bigint;
         begin
           if tg_op = 'DELETE' then row_id := old.id; else row_id := new.id; end if;
           if row_id = {id} and not exists (select 1 from {name}_drop.skipped) then
             insert into {name}_drop.skipped values (tg_op, row_id);
             return null;
           end if;
           -- returning new from a delete would skip it: new is null there
           if tg_op = 'DELETE' then return old; end if;
           return new;
         end $$;
         create trigger skip_first before insert or delete on {name}.{name}
           for each row execute function {name}_drop.skip_first();"
    ))
    .unwrap();
}

fn a_dropped_change_is_caught(name: &str, kind: Kind) {
    let (mut rng, seed) = Rng::from_env();
    let server = PgServer::shared();
    let (mut workload, _slot, mut harness) = harness(name, &mut rng, seed, 3);
    for _ in 0..2 {
        let batch = workload.batch(&mut rng, 30, false);
        harness.checkpoint(&batch.sql).unwrap_or_else(|failed| panic!("{failed}"));
    }

    let batch = workload.batch(&mut rng, 30, false);
    let ids = batch.changed_once(kind);
    assert!(!ids.is_empty(), "seed {seed}: no id changed once by {kind:?}");
    let id = ids[rng.below(ids.len() as u64) as usize];
    let mut copy = server.admin_db("slip_dest");
    skip_first_write(&mut copy, name, id);
    let old = source_rows(server, name, COLUMNS).remove(&id.to_string());
    let failed = harness.checkpoint(&batch.sql).unwrap_err();
    let new = source_rows(server, name, COLUMNS).remove(&id.to_string());

    let there = (old.is_some(), new.is_some());
    let expected = match kind {
        Kind::Insert => (false, true),
        Kind::Update => (true, true),
        Kind::Delete => (true, false),
    };
    assert_eq!(there, expected, "seed {seed}: {kind:?} of id {id}");
    let Failure::Differs(differences) = &failed.why else { panic!("{failed}") };
    assert_eq!(
        differences.rows,
        [Difference {
            key: vec![Some(id.to_string())],
            copy: Vec::from_iter(old),
            source: Vec::from_iter(new),
        }],
        "{failed}"
    );
    let start = format!("seed {seed}: checkpoint 3 of 3 (transactions 61 to 90): 1 row differs\n  id {id}: the copy has ");
    assert!(failed.to_string().starts_with(&start), "{failed}");

    let skipped = copy
        .query(&format!("select op, id from {name}_drop.skipped"), &[])
        .unwrap();
    let skipped: Vec<(String, i64)> = skipped.iter().map(|row| (row.get(0), row.get(1))).collect();
    // an upsert is an INSERT .. ON CONFLICT, for an update too
    let op = if kind == Kind::Delete { "DELETE" } else { "INSERT" };
    assert_eq!(skipped, [(op.to_string(), id)], "seed {seed}");
    harness.stop();
}

#[test]
fn a_dropped_insert_is_caught() {
    a_dropped_change_is_caught("drop_insert", Kind::Insert);
}

#[test]
fn a_dropped_update_is_caught() {
    a_dropped_change_is_caught("drop_update", Kind::Update);
}

#[test]
fn a_dropped_delete_is_caught() {
    a_dropped_change_is_caught("drop_delete", Kind::Delete);
}
```

- [ ] **Step 2: Check that they can fail.** Leave out the call to `skip_first_write` and run them. Expected: all three FAIL at `unwrap_err`, because the third checkpoint passes. Put the call back.
- [ ] **Step 3: Run them,** three times. Expected: PASS each time. Then fmt, clippy, and the suite.
- [ ] **Step 4: Commit** with "Test that the harness catches a dropped insert, update, and delete".

---

### Task 5: The kill tests wait and compare as the harness does

**Files:**
- Modify: `tests/kill.rs`: `kills_leave_a_complete_file`, `kills_leave_an_equal_copy`; `differences` goes away

**Interfaces:**
- Consumes: `Sides::catch_up`, `Sides::compare`, `Failure`, `compare::{Table, compare, read}`.

Their kills, their pacing, and what they prove stay as they are.

- [ ] **Step 1: The Postgres tests.** After `kill_and_restart` returns the last run, replace `wait_phase`, `wait_rows`, and the last assertion with `sides.catch_up(&workload.marker(), &mut running, TIMEOUT)` and then `sides.compare()`. Panic with `seed {seed}: {failure}` if either fails. Compare before stopping slip-stream, so that a panic still prints its stderr. The closing line prints the count `compare` returned.
- [ ] **Step 2: The file tests.** Build a `Table` from `replay`'s rows with the source's column names, and pass it to `compare` as the copy, with `read(&mut server.pinned("slip"), ..)` as the source and `["id"]` as the key. The message stays `seed {seed}: replaying the file does not give the table: {differences}`.
- [ ] **Step 3: Remove what nothing uses now:** `differences`, and any import or type that clippy names. `replay_keeps_only_complete_transactions` still needs `Rows`; take it from `support::copy`.
- [ ] **Step 4: Check that they still catch a loss.** For one run, make the Postgres test delete a row of the copy (`delete from {name}.{name} where id = 1`) between `catch_up` and `compare`, and make the file test remove id 1 from the replayed rows. Id 1 is a seeded row the workload never changes. Run the two tests without truncates. Expected: each FAILS with `1 row differs` and `id 1: the copy has no row`. Undo both.
- [ ] **Step 5: Run `--test kill`** three times. Expected: 5 passed each time. Then fmt, clippy, and the suite.
- [ ] **Step 6: Commit** with "Wait and compare in the kill tests as the harness does".

---

### Task 6: Every Postgres version, and the durations

**Files:**
- Check only: `docs/first-release.md`. The design commit already updated its rows 1.5, 1.8, and 4.7. Change it only if the build differs.

**The suite before this slice** (measured 2026-12-27 at 8a56bde, `docker compose run --rm pg18`, already built): 40 s. Its five slowest tests:

| Test | Seconds |
|---|---|
| `kill`: `kills_lose_no_row_the_table_started_with` | 9.7 |
| `kill`: `kills_at_random_points_lose_and_repeat_nothing` | 9.6 |
| `kill`: `kills_lose_no_row_a_postgres_copy_started_with` | 6.9 |
| `kill`: `kills_at_random_points_keep_a_postgres_copy_equal_to_the_table` | 6.3 |
| `dest_checks`: `a_source_restarted_in_immediate_mode_resumes_without_a_false_d15` | 5.3 |

- [ ] **Step 1: Run the whole suite on 14 to 19,** two versions at a time. Two at once took no longer than one alone when this plan was written; more would crowd the kill tests, which depend on timing.

```bash
LOGS=$(mktemp -d)
docker compose run --rm pg18 cargo test --locked --no-run
for v in 14 16 18; do
  docker compose run --rm pg$v > "$LOGS/$v.log" 2>&1 &
  docker compose run --rm pg$((v + 1)) > "$LOGS/$((v + 1)).log" 2>&1 &
  wait
done
grep -E 'test result|FAILED|panicked' "$LOGS"/*.log
```

Expected: only `test result: ok` lines, 14 to a version: the two unit-test binaries, the eleven in `tests/`, and the doc tests.

- [ ] **Step 2: Time the suite** alone on pg18, then the tests of the two slowest binaries and of `harness`. `cargo` cannot time single tests on stable, but a built test binary can:

```bash
time docker compose run --rm pg18
docker compose run --rm pg18 sh -c 'for t in harness kill dest_checks; do
  b=$(ls -t /target/debug/build/slip-stream/*/out/$t-* | grep -v "\.d$" | head -1)
  RUSTC_BOOTSTRAP=1 "$b" -Z unstable-options --report-time
done'
```
- [ ] **Step 3: Check the constraints.** `git diff --stat main -- src Cargo.toml Cargo.lock` prints nothing.
- [ ] **Step 4: Report** to the project owner:
  - the suite's duration before and after, and its five slowest tests;
  - how long `tests/harness.rs` takes. If that is more than about 10 s, say so and let the project owner decide on sizes. Do not shrink them yourself;
  - each version's result. If one did not run, say so.
- [ ] **Step 5: Commit** only if something changed.
