# Slice 1.8: Restart and Crash Recovery Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** One state file holds everything the engine needs to resume, saved so that slip-stream can be killed at any point and lose nothing.

**Architecture:**

- **`src/state/` is new.** A narrow store of byte keys and values, its redb implementation, and `State`, which knows what is in it.
- **The engine owns the resume.** It pairs the state with the destination, compares models and tables, numbers the fill's flushes, skips what the destination already has, and saves before it confirms.
- **The edges know less.** The source alone judges its slot, from records the engine stores for it. A destination is told its copies' names, columns, and keys, and says how far it is.

**Tech Stack:** Rust 1.100 (edition 2024). New: `redb` 5.0.1, nothing else.

**Spec:** `docs/specs/2026-12-28-slice-1-8-restart-recovery-design.md`. Read it with this plan. The plan cites its sections and does not repeat its tables.

## Global Constraints

- The order of saves is: destination's flush, state file, source. At every moment `slot's position ≤ saved position ≤ destination's position`.
- One new dependency: `redb = "5.0.1"`. The pairing ID's 16 random bytes come from `/dev/urandom`.
- `src/state/`, `src/engine*`, `src/start.rs`, `src/dest/`, `src/source/mod.rs`, and `src/position.rs` never use `crate::source::postgres`. Only `src/state/redb.rs` uses `redb`.
- slip-stream creates and changes nothing on the source, and nothing outside its schema at the destination.
- No key value and no other value of a row appears in a message or a log line. The state file holds them, so its mode is 0600. The secret rules from slice 1.1 hold.
- No message may print a step that deletes another pipeline's state or copies.
- Messages below are exact, and each is pinned by a test. Where a check moves and no text is given, today's wording stays.
- No test-only code or switches in the shipped binary. Never call `std::env::set_var`.
- Start every shell with `export PATH="$HOME/.cargo/bin:$PATH"`. `cargo test --lib`, clippy, and fmt run on the host. This machine has no Postgres, so everything in `tests/` runs in a container: `docker compose run --rm pg18 cargo test --locked --test restart`. After a change to `Cargo.toml`, run `cargo build` on the host first: the container mounts the source read-only.
- **"The suite" means:** build once with `docker compose run --rm pg18 cargo test --locked --no-run`. Then run each binary it names in a container of its own, at most 6 at a time, and `kill` alone after them. Do not rebuild while they run, because they share one volume.
- Each task ends with `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and the suite on pg18 passing.
- Commit messages: a short imperative sentence, like the existing history, ending with the Co-Authored-By trailer your session supplies.

## Decisions made in this plan

A trial of redb 5.0.1 settled the first three.

1. **The state file is opened with `set_check_integrity_on_open(true)`.** Without it, redb says that opening a damaged file may panic. With it, 400 random alterations gave an error or a file that still read whole. It reads the whole file, which is small until slice 2.1.
2. **The new file gets its name with `std::fs::hard_link`,** which fails when the name is taken. The lock stays with the file. A `state_dir` on a file system without hard links is refused with T1.
3. **redb's cache is limited to 64 MiB.** Its default is 1 GiB.
4. **The fill's end is a numbered flush too.** Otherwise a change file that lost only its last marker would pass T7.
5. **The state also holds the position the pipeline began at.** A destination without a position is only right while the saved position is still that one. Otherwise it lost its first transactions (T7).
6. **The source files its confirmed positions by day,** so that dropping old ones reads none of them. It keeps today and the 7 days before.
7. **T1 prints no steps when the file is damaged,** because nobody can tell whose it is. It says to delete the file and start again. That start gives T4, with all the steps.
8. **An error while connecting gets the steps only if the state and the copies carry this stream's names.** A copied config could otherwise meet a lost slot (S17) and print steps for the other pipeline. The server is one of the names: staging and production often share the others.
9. **The change file's step is `mv {path} {path}.old`,** or the first of `.old2`, `.old3`, and so on that is free.

## Review Focus

1. **A stop while the engine replays** what the destination already has. Only what was replayed may be saved, not the destination's position. Test: `a_stop_while_replaying_saves_only_what_was_replayed` (Task 4).
2. **A full disk under `state_dir`.** The run ends with T1, nothing is confirmed, and the next start resumes. Test: `a_failed_save_stops_the_run_and_confirms_nothing` (Task 4).
3. **Two first starts at once** on one `state_dir`. One makes the file, and the other gets T2. Test: `two_makers_leave_one_file` (Task 1).
4. **A `state_dir` with a space or a quote in its path.** The printed `rm` removes that file and nothing else. Test: `a_path_is_quoted_for_the_shell` (Task 2).
5. **A clock that goes back,** or jumps ahead, between two saves. The slot's own position stays in the records. Test: `a_clock_that_jumps_never_drops_the_slots_position` (Task 3).

---

## File Structure

```
src/pairing.rs                  PairingId
src/position.rs                 an opaque 16-byte value (Task 6)
src/start_over.rs               StartOver, StartsOver: the steps, put together
src/start.rs                    pairing, T4 to T10, D22's advice; new pipelines
src/state/mod.rs                State, Saved, StateError (T1 to T3)
src/state/store.rs              Store: the narrow interface
src/state/redb.rs               RedbStore
src/source/mod.rs               StreamNames, Records, RecordChange, Resume; Source
src/source/postgres/resume.rs   the records' layout, S27 to S30
src/source/postgres/lsn.rs      positions to and from LSNs (Task 6)
src/dest/mod.rs                 CopyShape, Opening, Standing, Reached; Destination
src/dest/postgres/*             loses the plan and D11 to D15, D20, D21; format 5
src/dest/jsonl/*                loses the plan and F2, F4, F6, F7, F9, F10; format 4
src/engine.rs, engine/fill.rs   save, then confirm; replay without writing; numbered flushes
src/run.rs                      opens the state first; RunError carries the steps
src/run/world.rs                a source, a destination, and a store that die (tests)
tests/restart.rs                state checks end to end, both destinations
tests/gaps.rs                   dying around a save, on real destinations
```

---

### Task 1: The state file

**Files:**
- Create: `src/pairing.rs`, `src/state/mod.rs`, `src/state/store.rs`, `src/state/redb.rs`
- Modify: `Cargo.toml`, `src/lib.rs`, `src/position.rs`, `src/source/mod.rs`

**Interfaces:**
- Consumes: `RecordedModel`, `RecordedTable`, `columns_to_json`, `columns_from_json`, `key_from_json` (`crate::model`).
- Produces:

```rust
// src/pairing.rs
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PairingId([u8; 16]);
impl PairingId {
    pub fn random() -> io::Result<PairingId>;
    pub fn to_hex(self) -> String;                  // 32 lowercase digits
    pub fn from_hex(text: &str) -> Option<PairingId>;
}

// src/position.rs: the LSN is in the last 8 bytes, big-endian; the first 8 are 0
impl Position {
    pub fn to_bytes(self) -> [u8; 16];
    pub fn from_bytes(bytes: [u8; 16]) -> Position;
    pub fn to_hex(self) -> String;                  // 32 lowercase digits
    pub fn from_hex(text: &str) -> Option<Position>;
}

// src/source/mod.rs
/// What a stream is called. For Postgres: `system_id`, `database`, and `slot`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamNames(pub Vec<(String, String)>);
impl StreamNames {
    /// The first of these names that `recorded` has another value for: the name,
    /// the recorded value or `(none)`, and this one. Names only it has do not count.
    pub fn difference(&self, recorded: &StreamNames) -> Option<(String, String, String)>;
}
/// A change to the source's own records.
pub enum RecordChange {
    Put { key: Vec<u8>, value: Vec<u8> },
    DeleteRange { from: Vec<u8>, to: Vec<u8> },     // without `to`
}
/// The source's own records, as the state file has them.
pub trait Records: Sync {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StateError>;
    /// The first record at or after `from`.
    fn next(&self, from: &[u8]) -> Result<Option<(Vec<u8>, Vec<u8>)>, StateError>;
}

// src/state/store.rs
pub type Table = &'static str;
pub enum Write {
    Put { table: Table, key: Vec<u8>, value: Vec<u8> },
    DeleteRange { table: Table, from: Vec<u8>, to: Option<Vec<u8>> },   // `None`: to the end
}
pub enum StoreError { InUse, Damaged(String), Io(io::Error) }
pub trait Store: Send {
    fn get(&self, table: Table, key: &[u8]) -> Result<Option<Vec<u8>>, StoreError>;
    fn next(&self, table: Table, from: &[u8]) -> Result<Option<(Vec<u8>, Vec<u8>)>, StoreError>;
    /// Durable together when it returns, or not at all.
    fn save(&mut self, writes: &[Write]) -> Result<(), StoreError>;
}
/// What makes and opens stores, so that a test can put its own in place.
pub trait Stores: Send + Sync {
    /// `None` when there is no file.
    fn open(&self, path: &Path) -> Result<Option<Box<dyn Store>>, StoreError>;
    /// A new file that holds `first` from the moment it has its name.
    fn make(&self, path: &Path, first: &[Write]) -> Result<Box<dyn Store>, StoreError>;
}

// src/state/redb.rs
pub struct RedbStores;                              // impl Stores; its store is `RedbStore`

// src/state/mod.rs
pub const FORMAT: u32 = 1;
pub fn file_in(dir: &Path) -> PathBuf;              // dir/state.redb
/// A `state_dir`, and what keeps the state in it.
#[derive(Clone)]
pub struct StateDir { .. }
impl StateDir {
    pub fn new(dir: &Path) -> StateDir;             // with `RedbStores`
    pub fn kept_by(dir: &Path, stores: Arc<dyn Stores>) -> StateDir;
    pub fn path(&self) -> &Path;                    // the folder
}
pub struct NewPipeline {
    pub pairing: PairingId, pub names: StreamNames,
    pub models: Vec<RecordedModel>, pub tables: Vec<RecordedTable>,
    pub position: Position, pub records: Vec<RecordChange>,
}
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TableFill { pub after: Option<serde_json::Value>, pub rows_read: u64, pub done: bool }
/// All but the source's records.
#[derive(Debug, Clone, PartialEq)]
pub struct Saved {
    pub pairing: PairingId, pub destination_made: bool, pub names: StreamNames,
    pub models: Vec<RecordedModel>, pub tables: Vec<RecordedTable>,
    pub fill: Vec<TableFill>,                       // one for each of `tables`
    pub fill_end: Option<Position>, pub flush: u64,
    pub first: Position, pub position: Position,
}
impl State {
    pub fn open(dir: &StateDir) -> Result<Option<State>, StateError>;
    pub async fn make(dir: &StateDir, new: NewPipeline) -> Result<State, StateError>;
    pub fn path(&self) -> &Path;
    pub fn saved(&self) -> &Saved;
    pub fn records(&self) -> impl Records + '_;
    /// Puts a new pipeline in place of one whose destination was never made.
    pub async fn make_again(&mut self, new: NewPipeline) -> Result<(), StateError>;
    pub async fn destination_made(&mut self) -> Result<(), StateError>;
    pub async fn filled(&mut self, flush: u64, table: usize, fill: TableFill) -> Result<(), StateError>;
    pub async fn fill_ended(&mut self, flush: u64, end: Position) -> Result<(), StateError>;
    pub async fn save(&mut self, position: Position, records: Vec<RecordChange>) -> Result<(), StateError>;
}
pub enum StateError {
    Io { path: PathBuf, action: &'static str, reason: String },     // open, read, or write
    Damaged { path: PathBuf, reason: String },
    InUse { path: PathBuf },
    Format { path: PathBuf, found: u32 },
}
```

Layout, all in one redb file, every table `&[u8]` to `&[u8]`:

| Table | Key | Value |
|---|---|---|
| `meta` | `version`, `flush` | u32 and u64, big-endian |
| `meta` | `pairing`, `first`, `position`, `fill_end` | 16 bytes; `fill_end` is absent until the fill ends |
| `meta` | `made` | one byte, 0 or 1 |
| `meta` | `names` | JSON, `[["system_id","7555"],["database","app"]]` |
| `models` | the model's name | `{"table":"public.orders","sql":"..."}` |
| `tables` | the table's recorded name | `{"id":16389,"key":[...],"columns":[...]}` |
| `fill` | the same | `{"after":{"id":3},"rows_read":5,"done":false}` |
| `source` | the source's | the source's |

Rules:
- `make` works on `{path}.new-{16 random hex digits}`, created new with mode 0600. It saves `first` there, hard-links it to `path`, removes the working name, and syncs the folder. When the link fails and `path` exists, that is `InUse`.
- `open`, once it holds the lock, removes any `{path}.new-*` beside the file.
- `DatabaseAlreadyOpen` is `InUse`. `Corrupted`, and an `Io` of kind `InvalidData` or `UnexpectedEof`, are `Damaged`: a file cut short gives any of the three. So is a value `State` cannot decode, whose reason names the entry and not its content: ``its entry `fill` cannot be read``.
- Every save runs in `tokio::task::spawn_blocking` on the shared store. `Saved` changes only after the save succeeded.
- `version` is read first, before anything else is decoded.

Messages:

| # | Message |
|---|---|
| T1 | `cannot write the state file {path}: {reason}` (or `open`, `read`) |
| T1 | `the state file {path} is damaged: {reason}. If it is this pipeline's, delete it and start slip-stream again: it then gives the steps to start over.` |
| T2 | ``the state file {path} is in use by another slip-stream process. Each pipeline needs its own `state_dir`.`` |
| T3 | `the state file {path} has format {found}, and this slip-stream knows only format 1. Run the slip-stream that wrote it.` |

- [ ] **Step 1: Record the numbers before.** With no code changed, in a new target folder in your scratch space: the size of the `cargo build --release` binary, and the suite's duration on pg18. Task 9 reports them.
- [ ] **Step 2: Write the failing tests.**
  - `position.rs`: `positions_travel_as_bytes_and_text`: `Position(0x16B3748).to_hex()` is `000000000000000000000000016b3748`, both forms read back, and 31 digits, uppercase digits, and `0/16B3748` are refused. `the_text_sorts_as_the_positions_do`.
  - `redb.rs`: `a_store_keeps_what_it_saved` (after a reopen, also `next` in key order and `DeleteRange`), `a_second_opener_is_in_use`, `two_makers_leave_one_file` (both working files are ready before either links; the loser gets `InUse`, and the file holds the winner's `first`), `only_its_user_can_read_the_file` (mode 0600), `leftovers_are_removed`, `damage_is_told_and_never_panics` (empty, `hello\n`, cut in half, and 100 altered copies: `Damaged` or a file that reads whole).
  - `redb.rs`: `a_file_cut_short_while_it_is_made_stops_nobody`. Wrap redb's `FileBackend` in a `StorageBackend` that fails from the nth write or sync on. For every n until `make` succeeds: `open(path)` is `None` or has all of `first`, and the next `make` or `open` works.
  - `state/mod.rs`: `a_state_reads_back_what_was_saved` (every method above, reopening after each), `a_save_is_all_or_nothing` (a store that fails: `saved()` is unchanged), `making_again_leaves_nothing_of_the_first`, `every_problem_reads_as_specified`, `an_entry_that_cannot_be_read_is_told_without_its_value`.
  - `source/mod.rs`: `the_first_other_name_is_told`.
- [ ] **Step 3:** Run `cargo test --lib state:: position:: source::tests`. Expected: FAIL.
- [ ] **Step 4: Implement** `store.rs`, `redb.rs`, then `state/mod.rs`.
- [ ] **Step 5:** Run the tests (expected: PASS), then fmt, clippy, and the suite.
- [ ] **Step 6: Commit** with "Add the state file and what it holds".

---

### Task 2: Put the steps to start over in one place

**Files:**
- Create: `src/start_over.rs`
- Modify: `src/run.rs`, `src/source/mod.rs`, `src/dest/mod.rs`, `src/source/postgres/{slot,error,checks,mod}.rs`, `src/dest/postgres/{checks,mod}.rs`, `src/dest/jsonl/mod.rs`, `src/engine/{fake,models}.rs`, and the tests that pin steps (`tests/{checks,dest_checks,dest_apply,models,stream,source}.rs`)

**Interfaces:**
- Consumes: `state::file_in`.
- Produces:

```rust
// src/start_over.rs
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartOver { pub state: PathBuf, pub destination: String, pub source: String }
/// An error that may only be got past by starting over.
pub trait StartsOver { fn starts_over(&self) -> bool; }

// Source and Destination: each has `type Error: StartsOver + ...`, and
/// This side's part of the steps, as `StartOver` holds it.
fn start_over(&self) -> String;

// src/source/postgres/slot.rs, in place of `start_over_steps`
pub fn recreate_steps(slot: &str) -> String;

// src/run.rs
#[derive(Debug)]
pub struct RunError { pub what: Failed, pub steps: Option<Box<StartOver>> }
#[derive(Debug)]
pub enum Failed {
    Source(Box<dyn std::error::Error + Send + Sync>),
    Destination(Box<dyn std::error::Error + Send + Sync>),
    Model(ModelError),
}
```

`StartOver` displays as below, and `RunError` as its error followed by its steps. For a change file, the destination's part is `move the change file aside:\n    mv {path} {path}.old`.

```

  To start over, delete the state file, if it is there:
    rm -f /srv/slip/state/state.redb
  then in the destination:
    DROP TABLE IF EXISTS search.orders, search._slip_stream_progress;
    DROP TYPE IF EXISTS search.order_status;
  and on the source:
    SELECT pg_drop_replication_slot('slip_stream_app');
    SELECT pg_create_logical_replication_slot('slip_stream_app', 'pgoutput');
```

Rules:
- A path is quoted for a POSIX shell when it has anything but ASCII letters, digits, and `_./-`.
- No error of a source, a destination, or a model holds steps any more. Its `starts_over` says whether they follow. That is true for every error whose message has steps, or says to start over, today.
- `PostgresDest::connect` reads the names of the copies and types the schema holds, from whichever bookkeeping tables are there, so that `start_over` is right from then on.
- An error of `PostgresSource::connect` gets its source part from the config's slot.

Sentences that change, because the steps now follow them:

| Error | Its end |
|---|---|
| R2 | `Set REPLICA IDENTITY FULL on {table}, then start over.` |
| R5 | `Create the publication if it is missing, then start over.` |
| S17 | `The usual cause is max_slot_wal_keep_size. Start over with a new slot.` |
| a model's row | `or fix the row on the source. Then start over.` |
| F4, F6, F7 to F10, D11 to D23 | today's text up to the steps |

- [ ] **Step 1: Write the failing tests.** `start_over.rs`: `the_steps_read_as_specified` (both kinds of destination) and `a_path_is_quoted_for_the_shell`: `/srv/my state/it's` gives `'/srv/my state/it'\''s/state.redb'`, and `sh -c` on the printed line removes that file and no other. `jsonl/mod.rs`: `the_first_free_name_is_offered`. Change every pinned message above.
- [ ] **Step 2:** Run `cargo test --lib`. Expected: FAIL.
- [ ] **Step 3: Implement.** `outdated_type` and `is_handover` in `run.rs` go on reading the boxed error.
- [ ] **Step 4:** Run the tests (expected: PASS), then fmt, clippy, and the suite.
- [ ] **Step 5: Commit** with "Give all three parts of the steps to start over".

---

### Task 3: Let the source judge a resume

**Files:**
- Create: `src/source/postgres/resume.rs`
- Modify: `src/source/mod.rs`, `src/source/postgres/{mod,error}.rs`, `src/engine/fake.rs`, `src/run.rs` (its test source), `tests/{source,standby}.rs`

**Interfaces:**
- Consumes: `Records`, `RecordChange`, `StateError` (Task 1); `StartsOver` (Task 2).
- Produces, on `Source`:

```rust
/// For a new pipeline: where its stream begins, and what to remember with it.
fn begin(&mut self) -> (Position, Vec<RecordChange>);
/// What to save together with `saved`, which it is told next.
fn remember(&mut self, saved: Position) -> Vec<RecordChange>;
/// Whether its stream can go on from there.
fn check_resume(&mut self, resume: &Resume<'_>)
    -> impl Future<Output = Result<(), ResumeError<Self::Error>>> + Send;

pub struct Resume<'a> {
    pub saved: Position,
    /// `None` when it has none yet.
    pub destination: Option<Position>,
    pub records: &'a dyn Records,
}
pub enum ResumeError<E> { Source(E), State(StateError) }
```

- Produces, in `resume.rs`, with `StreamError::Resume(ResumeFault)` around it:

```rust
pub struct SlotNow { pub timeline: u32, pub confirmed: Position, pub head: Position }
pub enum ResumeFault {
    Timeline { recorded: u32, source: u32 },                                        // S27
    SourceBehind { head: Position, position: Position, waited: Option<Duration> },  // S28
    SlotPast { confirmed: Position, saved: Position },                              // S29
    SlotReplaced { confirmed: Position, saved: Position },                          // S30
}
pub fn judge(now: &SlotNow, resume: &Resume<'_>) -> Result<Result<(), ResumeFault>, StateError>;
pub fn begin(now: &SlotNow, at: SystemTime) -> Vec<RecordChange>;
/// `seen` is where the slot was last seen or told to be.
pub fn remember(saved: Position, seen: Position, at: SystemTime) -> Vec<RecordChange>;
```

Rules:
- Records: `t` holds the timeline (u32, big-endian), `s` the slot's first position (16 bytes), and `c` + the UTC day (u32, big-endian, days since 1970) + a position (16 bytes) holds nothing. `begin` writes `t`, `s`, and today's `c` for the slot.
- `remember` puts `saved` and `seen` under today, and deletes from `c` + day 0 up to `c` + (today − 7).
- `judge` finds a position by asking each day that has records, with `next` to get from one day to the following. It checks S27 to S30 in that order. S28 compares with the destination's position, or the saved one when it has none. S30 is D15's rule: the slot is behind the saved position, not at its first position, in no record, and not before all of them.
- On S28, `check_resume` asks `pg_is_in_recovery()`. On a standby it sends `IDENTIFY_SYSTEM` again every 500 ms until the WAL reaches the position or `answer_limit` has passed. A primary is refused at once.
- `confirm` moves `seen`.

Messages:

| # | Message |
|---|---|
| S27 | `the source is on timeline {source}, but the state was saved on timeline {recorded}: the source failed over or was restored, and the copies may hold changes the source no longer has.` |
| S28 | `the source's WAL ends at {head}, before the copies' position {position}: the source has lost changes the copies hold, for example in a restore.` |
| S28, standby | the same, then ` This source is a standby, and may only be behind: it did not get there in {n} s. If so, start slip-stream again once it has caught up. Otherwise start over.` |
| S29 | `the source's slot has confirmed position {confirmed}, past the state's position {saved}: the changes in between are missing from the copies. Another program may have read from the slot, or the state folder is an older copy.` |
| S30 | `the source's slot has confirmed position {confirmed}, behind the state's position {saved}, at a position slip-stream never confirmed: the slot was most likely replaced, and continuing could skip changes.` |

- [ ] **Step 1: Write the failing tests.** `resume.rs`, with a `BTreeMap` as `Records`:
  - `a_slot_at_the_saved_position_goes_on`, `each_fault_is_found_and_reads_as_specified`, `faults_come_in_order`.
  - `a_slot_that_a_crash_put_back_goes_on`: at a confirmed position, at the first one, and before all of them.
  - `a_pipeline_stopped_for_8_days_keeps_its_slots_position`: records begun 8 days ago, one `remember` now with `seen` at the old position, then the slot found there again.
  - `positions_are_kept_for_7_days`: one of 7 days ago is still found, one of 8 is not.
  - `a_clock_that_jumps_never_drops_the_slots_position`: a year ahead, then back.
- [ ] **Step 2: Write the failing tests against Postgres.** `tests/source.rs`: `a_resume_is_judged_against_the_slot`: one source of a slot moved with `pg_replication_slot_advance`, checked for S27, S29, S30, and S28 on a primary, which returns within 1 s. `tests/standby.rs`: `a_standby_that_is_behind_is_waited_for`: the destination's position is 1 MB past the primary's WAL. With `answer_within(10 s)` and 2 MB of WAL written after 1 s, it goes on. With `answer_within(2 s)` and none, it is S28 with the standby's sentence.
- [ ] **Step 3:** Run `cargo test --lib source::postgres::resume`. Expected: FAIL.
- [ ] **Step 4: Implement.** Nothing calls the new methods yet.
- [ ] **Step 5:** Run the tests (expected: PASS), then fmt, clippy, and the suite.
- [ ] **Step 6: Commit** with "Let the source judge whether its stream can go on".

---

### Task 4: Save the position, then confirm it

**Files:**
- Create: `src/start.rs`, `tests/restart.rs`
- Modify: `src/run.rs`, `src/engine.rs`, `src/engine/{fill,fake}.rs`, `src/source/{mod,postgres/mod}.rs`, `src/dest/mod.rs`, `src/dest/postgres/*`, `src/dest/jsonl/*`, `tests/{dest_apply,dest_checks,dest_stream,stream,source,checks,models,kill}.rs`, `tests/support/{copy,harness,stream}.rs`

**Interfaces:**
- Consumes: Tasks 1 to 3.
- Produces, with every trait method written as today, `-> impl Future + Send`. `StreamIdentity` goes. `Source` has `fn names(&self) -> &StreamNames` in its place, and `start(&mut self, after: Position)`. On `Destination`, `open` and `flush` change:

```rust
/// Whose copies are here; `None` when there are none. Changes nothing.
async fn look(&mut self) -> Result<Option<Found<Self::Error>>, Self::Error>;
/// Checks its copies for `opening`, and says where they stand. Changes nothing.
async fn check(&mut self, opening: &Opening<'_>) -> Result<Opened, Self::Error>;
/// Makes the copies, or makes the ones it has ready for more. Only after `check`.
async fn open(&mut self, opening: &Opening<'_>) -> Result<(), Self::Error>;
/// Makes everything received durable, and returns the last position now durable.
async fn flush(&mut self) -> Result<Option<Position>, Self::Error>;
/// What a message calls the place of its copies: `schema search`, or a file's path.
fn place(&self) -> String;

pub struct Found<E> {
    pub names: StreamNames,
    /// The error is that an earlier slip-stream made them (D19, F8).
    pub pairing: Result<PairingId, E>,
}
pub struct Opening<'a> {
    pub pairing: PairingId, pub names: &'a StreamNames, pub plan: &'a Arc<Plan>,
    pub new: bool, pub saved: Position,
}

// src/start.rs
pub struct Started { pub state: State, pub opened: Opened }
pub async fn start<S: Source, D: Destination>(
    source: &mut S, dest: &mut D, dir: &StateDir, state: Option<State>,
) -> Result<Started, RunError>;
/// `None` when the state or the copies carry other names than `names`, or are no pair.
pub fn steps_if_ours<E>(names: &StreamNames, state: Option<&Saved>,
    copies: Option<&Found<E>>, steps: StartOver) -> Option<StartOver>;
pub enum StartError { /* T4 to T8 here; T9, T10, and D22 in Task 5 */ }

// src/run.rs; `Failed` gains `State(StateError)` and `Start(StartError)`
pub async fn run_with<S, D>(source: S, dest: D, dir: &StateDir, state: Option<State>,
    timings: Timings, stop: impl Future<Output = ()>) -> Result<(), RunError>;

// src/engine.rs; `EngineError` gains `State(StateError)`
/// `held` is the destination's position, or the saved one while it has none.
pub async fn stream<S, D>(source: &mut S, dest: &mut D, state: &mut State, held: Position,
    fill_end: Option<Position>, timings: Timings, stop: impl Future<Output = ()>)
    -> Result<Position, EngineError<S::Error, D::Error>>;
```

**Starting** (the spec's "Starting"). `run_pipeline` opens the state before it connects to anything, once for each turn of its loop. `start` then goes in this order:
1. Compare `source.names()` with the state's names, then with `Found.names` (T8).
2. When `Found.pairing` is an error: T5 if there is a state, because these copies are not the ones it belongs to, and the state may be another pipeline's. Otherwise that error, with its steps.
3. Pair them by the spec's table. A state whose destination was not made, with none there, is a new pipeline: step 6 then does `make_again` in place of `State::make`. `check` runs for a new pipeline too.
4. `check`. T7 when `opened.position()`, or `first` when it has none, is below the saved position.
5. `source.check_resume`, unless the pipeline is new.
6. New: `source.begin`, `State::make`, `dest.open`, `state.destination_made`. Otherwise `dest.open`, and `destination_made` if the state does not say so yet.

An error that starts over gets the steps, except from `look` itself: whose copies those are is not known. When `PostgresSource::connect` gives one, `run_pipeline` looks at the destination and asks `steps_if_ours` with all of the stream's names, the server's too, which the source knows by then. There are none when it cannot look, when the names are not known, or when the state and the copies have different pairing IDs (T5).

**Streaming:**
- A transaction whose `Begin.commit` is below the saved position is skipped whole. One below `held` goes through the models, and none of its writes, its commit, or its progress reach the destination. The rest is written.
- The engine knows three positions: `processed` (the last `Commit.end` or `Progress` it went through), `durable` (what `flush` returned, `held` at first), and the saved one. It may save `min(processed, durable)`, when that is past the saved one: `source.remember`, `state.save`, `source.confirm`, in that order.
- It saves when a flush finds `confirm_every` passed since the last save, when that time comes with something to save, and on a clean stop between transactions. A stop inside a transaction saves nothing. A failed save ends the run.
- A replay without writes makes no flush, so the timer alone moves the saved position.
- A save is never dropped half-way, so it is awaited in the body of a `select!` branch and not as one of its branches. The blocking thread would go on, and keep the file locked.

**Destinations:**
- Postgres, format 5: `_slip_stream_progress (version integer, pairing_id text, source jsonb, position text, last_commit_at timestamptz, phase text, fill_end text)`, positions as `to_hex`. `_slip_stream_confirmed` goes, and its name is only dropped by the steps when the schema has it.
- Change file, version 4: the header is `{"slip_stream":"changes","version":4,"pairing":"...","system_id":"...","database":"...","slot":"...","tables":[...],"models":[...]}`. Markers have `to_hex`. `parse_header` still reads versions 1 to 3, for their names.
- `recover(file, len, header_end, saved)` has no `Fault` and no limit on markers. Its anchor is the last commit or progress marker at or below `saved`, or the last fill marker with something after it.
- These go: `Timeline`, `SourceBehind`, `SlotPastCopy`, `SlotReplaced`, `OtherStream` of `DestError`; `OtherStream`, `SlotPastFile`, `SlotReplaced`, `Timeline` of `FileError`; both `other_name`s.

Messages, with `{place}` from the destination:

| # | Message |
|---|---|
| T4 | ``{place} has copies slip-stream made, but {dir} has no state for them. If the state folder was moved, point `state_dir` at it. Otherwise start over.`` |
| T5 | ``the state in {dir} belongs to other copies than the ones in {place}. Correct `state_dir` or the destination's settings. If both are this pipeline's, start over as "Starting over" in docs/postgres-destination-setup.md says.`` |
| T6 | `{dir} has the state of copies that are not in {place}. If the destination's settings changed, put them back. Otherwise start over.` |
| T7 | `{place} is behind the state in {dir}: it is at {position}, and the state at {saved}, for example after a restore of the destination. The changes in between are missing from it. Start over.` (`it has no position` when it has none) |
| T8 | ``the state in {dir} is of a stream with {name} {recorded}, but the source has {name} {now}. Each pipeline needs its own `state_dir` and destination.`` |
| T8 | ``the copies in {place} are of a stream with ...``, and the rest as above |

Logged at a start: `resuming after {saved}`, as today, and `; the destination already has everything up to {held}` when it is ahead.

- [ ] **Step 1: Write the failing engine tests.** `fake.rs` gets a `FakeStore`, and `Call` gets `Save(u64)`. `Flush` loses its first field. After every flush, save, and confirm, the recorder asserts `slot ≤ saved ≤ destination`. In `engine.rs`, today's expectations gain a `Save` before each `Confirm`, and lose the confirmations that repeat the last one. New:
  - `what_the_destination_has_is_replayed_for_the_state_alone`: saved 0x100, held 0x300, transactions ending at 0x200, 0x300, 0x400. Only the last is written. The state goes through 0x200 or 0x300 without a flush.
  - `a_replayed_transaction_goes_through_the_models`: a row in it that a model cannot compute stops the stream.
  - `a_stop_while_replaying_saves_only_what_was_replayed`: a stop after the first of them saves 0x200.
  - `a_failed_save_stops_the_run_and_confirms_nothing`.
  - `saves_come_at_most_once_a_second`.
- [ ] **Step 2: Write the failing tests of `start.rs`,** with the fakes: `every_row_of_the_pairing_table` (all six, with what was called), `other_names_are_told_before_anything_else` (also over an earlier format), `every_message_reads_as_specified`, `messages_about_another_pipeline_have_no_steps` (T5, T8, and `steps_if_ours`), `a_destination_without_a_position_is_behind_a_state_that_moved`, `a_refused_start_writes_nothing`.
- [ ] **Step 3: Write the failing tests in `tests/restart.rs`,** each for both kinds of destination:
  - `a_lost_state_folder_is_t4_and_its_steps_work`: runs the printed `rm`, `mv`, and SQL as they are, then a run reaches the source's rows.
  - `dropped_copies_are_t6`, `the_state_of_another_run_is_t5`.
  - `a_config_copied_from_another_pipeline_is_refused_without_steps`: with its `state_dir`, and with its destination. No `rm`, no `mv`, no `DROP`.
  - `a_second_process_with_the_same_state_dir_is_t2`.
  - `a_destination_put_back_after_the_fill_is_t7`: Postgres in a database of its own, copied with `create database ... template` while slip-stream is stopped, and swapped back. The change file is copied with `fs::copy`.
  - `an_older_state_file_is_s29`, `a_moved_slot_is_s29`, `a_replaced_slot_is_s30` (from `tests/dest_checks.rs` and `tests/stream.rs`).
  - `a_source_crash_stops_neither_destination`: today's `a_source_restarted_in_immediate_mode_...`.
  - `another_timeline_is_s27` and `a_source_behind_the_copies_is_s28` stay unit and source tests (Task 3).
- [ ] **Step 4:** Run `cargo test --lib engine:: start::`. Expected: FAIL.
- [ ] **Step 5: Implement** in this order: traits and fakes, `engine.rs`, `start.rs`, the change file, Postgres, `run.rs`.
- [ ] **Step 6: Change the tests that no longer hold.**
  - `tests/dest_apply.rs`: delete the seven about recording, confirming, and pruning positions. `reopening_...` becomes `reopening_says_where_the_copies_are`.
  - `tests/dest_checks.rs`: D11 to D15 go. `tests/stream.rs`: F2, F4, F6, F7 go.
  - `jsonl/recover.rs`: the F4 and F6 tests become `markers_after_the_saved_position_are_kept` and `a_file_that_ends_before_the_saved_position_says_where`.
  - Test support reads positions with `Position::from_hex`.
- [ ] **Step 7:** Run everything on pg18 (expected: PASS), then `restart` on pg14 and pg19 side by side, then fmt and clippy.
- [ ] **Step 8: Commit** with "Save the position in the state file before it is confirmed".

---

### Task 5: Tell a destination only its copies

**Files:**
- Modify: `src/dest/mod.rs`, `src/dest/postgres/*`, `src/dest/jsonl/*`, `src/model/plan.rs`, `src/fill.rs`, `src/engine.rs`, `src/engine/{fill,fake}.rs`, `src/start.rs`, `src/run.rs`, `tests/{dest_apply,dest_checks,dest_stream,models,types,standby,stream,kill,restart}.rs`, `tests/support/{copy,harness}.rs`

**Interfaces:**
- Consumes: Task 4; `State::filled`, `State::fill_ended`, `Saved`.
- Produces, in `src/dest/mod.rs`. `fill::Opened`, `FillRows`, `FillStart`, and `table_filled` go:

```rust
/// One of the copies a destination holds.
pub struct CopyShape { pub name: String, pub columns: Vec<CopyField>, pub key: Vec<usize> }
pub struct CopyField {
    pub spec: ColumnSpec,
    pub own_type: Option<Arc<TypeTree>>,
    /// Its type for a reader: the source's name for it, or its kind's.
    pub type_name: String,
}
pub enum Standing {
    New,
    Filling { flush: u64 },
    /// Its copies go live at the first flush at or past `fill_end`, unless they are.
    Filled { flush: u64, fill_end: Position, saved: Position },
}
pub struct Opening<'a> {
    pub pairing: PairingId, pub names: &'a StreamNames,
    pub copies: &'a [CopyShape], pub standing: Standing,
}
#[derive(Default)]
pub struct Reached {
    pub position: Option<Position>,
    /// Its last fill flush; `None` when it can only tell that it has them all.
    pub flush: Option<u64>,
}
pub enum OpenError<E> { Column(ColumnRefused), Other(E) }
/// A column it cannot hold as it is.
pub struct ColumnRefused {
    pub copy: usize, pub column: usize,
    pub reason: String,     // "needs the type hstore from the extension hstore, which ... does not have"
    pub step: String,       // "Install it there:\n  CREATE EXTENSION hstore;"
}
async fn check(&mut self, opening: &Opening<'_>) -> Result<Reached, OpenError<Self::Error>>;
/// Rows for the copies, by their index.
async fn fill_rows(&mut self, writes: &[(usize, ChangeBatch)]) -> Result<(), Self::Error>;
/// Makes the rows received durable, together with `number`.
async fn fill_flush(&mut self, number: u64) -> Result<(), Self::Error>;
/// Every row is there. Durable, with `number`.
async fn fill_end(&mut self, number: u64, end: Position) -> Result<(), Self::Error>;

// src/start.rs
pub struct Started { pub state: State, pub reached: Reached }

// src/model/plan.rs
impl Plan { pub fn copies(&self) -> Vec<CopyShape>; }

// src/engine/fill.rs: starts where `state` says; `flush` is the last number used
pub async fn fill<S, D>(source: &mut S, dest: &mut D, state: &mut State, flush: u64,
    timings: Timings, stop: Pin<&mut impl Future<Output = ()>>)
    -> Result<Option<Position>, EngineError<S::Error, D::Error>>;
```

**The fill:**
- Every flush of it is `dest.fill_flush(n)`, then `state.filled(n, table, ...)`: about once a second, at the end of each table (also of an empty one), and on a stop. The end is `dest.fill_end(n, end)`, then `state.fill_ended(n, end)`. Only then does the log say that the fill ended.
- `n` goes on from the higher of the state's number and `Reached.flush`.
- `State::filled` takes an index into `Saved.tables`, which are sorted by recorded name. That is not always the plan's order: `public."a b"` comes before `public.a`. The engine finds each of the plan's tables there by name.
- `RowKey::from_json` reads the last key with the table's key names. When it does not fit, that is T1, `Damaged`, without the value.

**`start.rs`:**
- After pairing, and before `check`: `plan.compare_models` (T9) and `compare_tables` (T10) with the state's. Not for a pipeline that is made again (`make_again`). A state that only missed the note that its destination was made is compared.
- The engine words D22, which `check` finds for a new pipeline too, from the plan: `column {column}, which model {model} selects, {reason}. {step}\n  or have the model select {column}::text`, or `\n  or leave the column out of the model`, as today.
- `Standing` is `Filling` until the state has a fill end, and `Filled` after. `run_with` gives `stream` that end while the destination has no position or one below it. An end at or before `held` is written as progress at once, as today, so that the copies go live.
- T7 also when `Reached.flush` is below the state's number.

| # | Message |
|---|---|
| T7, the fill | `{place} is behind the state in {dir}: it has flush {n} of the first copy, and the state flush {m}, for example after a restore of the destination. Rows are missing from it. Start over.` |
| T9 | `the models are not the ones the copies in {place} were made from:{changed}\n  Put the model files back as they were, or start over.` |
| T10 | `{changed}. The copies may hold rows that no longer match.` |

**Postgres.** Its own tables, still format 5:

```sql
_slip_stream_progress (version integer NOT NULL, pairing_id text NOT NULL, source jsonb NOT NULL,
  position text, last_commit_at timestamptz, live boolean NOT NULL, fill_flush bigint NOT NULL)
_slip_stream_copies (copy text PRIMARY KEY)
_slip_stream_types (type_name text PRIMARY KEY, source_type text NOT NULL, definition jsonb NOT NULL)
```

`Phase` becomes `live`. The first flush at or past `fill_end` renames the copies and sets it. `check` runs D16, D17, D19, D22, and D23 and changes nothing. `open` creates, or adds the enums' new labels. The steps name `_slip_stream_tables`, `_slip_stream_models`, and `_slip_stream_confirmed` only when the schema has them.

**Change file,** still version 4:
- Header: `"copies":[{"name":"orders","columns":[{"name":"id","type":"bigint"}],"key":["id"]}]` in place of `tables` and `models`.
- Fill markers: `{"fill":"rows","flush":12}` and `{"fill":"done","flush":13,"end":"000000000000000000000000016b3748"}`.
- `Filling { flush }`: read back to the marker with that number, or the header for 0, and cut there. A lower number found first is what it has `Reached`.
- `Filled`: the anchor is a commit or progress marker at or below `saved` (then `flush` is `None`), or the last fill marker (then its number). Then forward to the last whole marker, as today.

- [ ] **Step 1: Write the failing tests.**
  - `engine/fill.rs`: `Call` gets `FillFlush(u64)` and `SaveFill(u64)`, in that order each time. `an_empty_table_is_a_flush_too`, `numbers_go_on_from_the_higher_one`, `progress_is_saved_for_the_right_table` (two tables that the plan and the state have in different orders), `a_stop_saves_what_it_flushed`, `a_failed_save_ends_the_fill`. Those on resuming start from a `State`.
  - `start.rs`: `a_state_beside_copies_of_an_earlier_format_is_t5` (no steps; without a state it stays D19 or F8 with its steps), `other_models_are_t9`, `a_changed_table_is_t10`, `a_missing_extension_offers_the_text`, `a_destination_with_fewer_flushes_is_t7`, `a_start_that_was_cut_short_takes_other_models`.
  - `plan.rs`: `copies_have_names_columns_types_and_keys`.
  - `lines.rs`, `recover.rs`: the header and markers above; `a_fill_is_cut_back_to_the_states_marker`, `a_missing_marker_says_what_is_there`, `a_file_without_the_fills_end_says_so`.
  - `tests/dest_apply.rs`: opens with `CopyShape`s and no plan. `rows_and_their_number_are_durable_together`, `rows_past_the_states_number_are_written_again`, `all_copies_go_live_in_one_commit`.
  - `tests/restart.rs`: `a_destination_put_back_during_the_fill_is_t7`, `edited_models_are_t9`, `a_changed_source_table_is_t10`, `no_output_has_a_key_value` (a table with a text key, stopped in its fill, resumed, then refused for an altered `fill` entry), each for both destinations.
- [ ] **Step 2:** Run `cargo test --lib`. Expected: FAIL.
- [ ] **Step 3: Implement** in this order: `dest/mod.rs`, `plan.rs`, the fakes, `engine/fill.rs`, `start.rs`, the change file, Postgres.
- [ ] **Step 4: Change test support.** `support::copy::Progress` is `{ position, last_commit_at, live, fill_flush }`. `wait_phase(.., "current", ..)` becomes `wait_live`, and `model_status` goes. `tests/kill.rs` gets its `Phase` from `State::open` on the killed run's `state_dir`, for both destinations: `filled` counts the tables that are done, and `rows` adds up `rows_read`. `dest_checks`'s D20 and D21 tests move to `restart`.
- [ ] **Step 5:** Run the suite on pg18 (expected: PASS). Run `kill` three times, then `restart`, `dest_apply`, and `types` on pg14 and pg19 side by side. Then fmt and clippy.
- [ ] **Step 6:** `grep -rnE "Plan|RecordedModel|RecordedTable|crate::model" src/dest` finds nothing outside tests.
- [ ] **Step 7: Commit** with "Tell a destination its copies and nothing of how they are made".

---

### Task 6: Make positions opaque

**Files:**
- Create: `src/source/postgres/lsn.rs`
- Modify: `src/position.rs`, `src/source/mod.rs`, `src/source/postgres/*`, `src/engine.rs`, `src/engine/*`, `src/run.rs`, `src/start.rs`, every test that makes or prints a position

**Interfaces:**
- Produces:

```rust
// src/position.rs: no `pub` field, `Display`, or `FromStr`
pub struct Position([u8; 16]);

// src/source/postgres/lsn.rs
pub fn position(lsn: u64) -> Position;
pub fn lsn(position: Position) -> u64;
pub fn parse(text: &str) -> Option<Position>;       // 0/16B3748
pub fn show(position: Position) -> String;

// Source
/// The position as a person knows it.
fn show(&self, position: Position) -> String;

// src/engine/models.rs
pub enum RowAt { Commit(String), Filling }          // as the source shows it
```

Rules:
- Every log line and message shows positions with `Source::show`. T7 gets both as text. The change file and `_slip_stream_progress` keep `to_hex`.
- `lsn.rs` is `pub`, for the tests. The crate's own tests outside the Postgres source use a `#[cfg(test)] pub(crate) fn at(n: u64) -> Position` in `position.rs`.

- [ ] **Step 1: Write the failing tests.** `lsn.rs`: `lsns_read_and_write_as_postgres_writes_them` (today's test, moved) and `positions_sort_as_lsns_do`. `engine.rs`: `positions_are_shown_as_the_source_shows_them`, with a fake source that shows `at 0x200`.
- [ ] **Step 2: Implement.** The compiler finds every place once `Display` is gone.
- [ ] **Step 3:** `grep -rniE "timeline|\blsn|pg_lsn|confirmed_flush|slot_start" src --include='*.rs' --exclude-dir=postgres` finds nothing, and `grep -rniE "timeline|\blsn|pg_lsn|confirmed_flush|slot_start" src/dest` neither.
- [ ] **Step 4:** Run fmt, clippy, and the suite. Expected: PASS, with no log line or message changed.
- [ ] **Step 5: Commit** with "Leave the meaning of a position to its source".

---

### Task 7: Die between two steps

**Files:**
- Create: `src/run/world.rs` (`#[cfg(test)]`), `tests/gaps.rs`
- Modify: `src/run.rs`

**Interfaces:**
- Consumes: `run_with`, `StateDir::kept_by`, `Stores`, and both contracts as they are after Task 6.
- Produces nothing for later tasks.

**The world** is a source, a destination, and a store that outlive a run:
- The source has two tables, a list of transactions with positions, a slot, and three models over them, one with a filter. `read_rows` gives the rows as of the transactions committed so far. `next` streams from the slot's position, with two transactions committed during the fill, a truncate, and a delete of a filled row.
- The destination keeps durable and pending rows apart, and loses the pending ones when it dies. It takes writes as the Postgres one does.
- Making, saving, flushing, and confirming are steps. A `Fuse(n)` lets n of them happen, and every call after them fails without effect. `confirm` cannot fail, so it only does nothing.

- [ ] **Step 1: Write the test** `a_run_that_dies_after_any_step_is_resumed`. For each n from 0 until a run ends by itself: a run with `Fuse(n)`, then one without, stopped when the source is quiet. The copies equal the models' rows, written out in the test. After every step, `slot ≤ saved ≤ destination`. No start needed a person. It prints how many steps there were, and asserts that each kind came up: the three of making a pipeline, a flush and a save during the fill, at a table's end and at the fill's end, going live, and a flush, a save, and a confirmation while streaming.
- [ ] **Step 2: Write the test** `a_run_that_dies_twice_is_resumed`: the same with every pair of fuses.
- [ ] **Step 3:** Run `cargo test --lib run::world`. Expected: PASS. Then swap the save and the confirmation in `engine.rs`, and after that the save and the flush. Expected: FAIL both times. Put them back.
- [ ] **Step 4: Write `tests/gaps.rs`.** Two wrappers over the public contracts: a destination that fails right after its nth `open`, `fill_flush`, `fill_end`, or `flush` succeeded, and a source whose nth `confirm` is dropped and whose next `next` fails. One test for each of these points and each destination, so that they run side by side: after `open`, after the first `fill_flush`, after a table's last one, after `fill_end`, after the flush that goes live, after a later one, and before a confirmation. Each then runs the binary. A Postgres copy equals its model's SQL. A change file has every copied row and every transaction once, in order.
- [ ] **Step 5:** Run `gaps` on pg18 (expected: PASS), then fmt, clippy, and the suite.
- [ ] **Step 6: Commit** with "Die at every step on purpose and resume".

---

### Task 8: Kill the harness's runs at random

**Files:**
- Modify: `tests/support/harness.rs`, `tests/harness.rs`

**Interfaces:**
- Produces:

```rust
pub enum Kill { BeforeTheBatch, DuringTheBatch, WhileCatchingUp(Duration) }
/// Like `checkpoint`, with slip-stream killed and started again on the way.
pub fn checkpoint_with(&mut self, sql: &[String], kill: Option<Kill>) -> Result<usize, FailedCheckpoint>;
```

Rules:
- `BeforeTheBatch` kills before the batch's first transaction, and starts again after its first half. `DuringTheBatch` kills after the first half and starts again after the rest. `WhileCatchingUp` kills that long after the last transaction, 0 to 50 ms, and starts again.
- A kill is SIGKILL. Before the next start, wait for the slot and the schema's lock to be free, as `tests/kill.rs` does.
- `a_whole_table_copy_passes` and `..._with_truncates` draw their 20 checkpoints' kills from a shuffled list: five of each kind and five without. The first checkpoint has no run before its batch, so it never draws `BeforeTheBatch`. The other harness tests keep `checkpoint`.
- A failure names the kill beside the seed and the checkpoint.

- [ ] **Step 1:** Make the changes. The final line of each test says how many kills of each kind there were.
- [ ] **Step 2:** Run `harness` on pg14, pg18, and pg19 side by side, with three seeds each. Expected: PASS.
- [ ] **Step 3:** Prove that it can fail: let `start.rs` give the engine the destination's position plus one transaction as `held`, and see a checkpoint fail. Put it back.
- [ ] **Step 4:** Run fmt, clippy, and the suite. Report the harness binary's duration before and after. If it takes more than about 10 s, ask the project owner to decide on sizes.
- [ ] **Step 5: Commit** with "Kill runs between and during the harness's checkpoints".

---

### Task 9: The guides, and the final check

**Files:**
- Modify: `docs/postgres-source-setup.md`, `docs/postgres-destination-setup.md`, `docs/first-release.md`
- Check: `example/pipeline.toml`

- **Source guide.** After "Several pipelines on one source", a part on the state folder: what is in it, that it holds key values of rows and only its user can read it, that losing it means starting over, that it belongs on a disk that outlasts the process and not on a network share, and not to restore it or the destination alone. "The change file" shows the new header and markers.
- **Destination guide.** Step 7 loses the query on `_slip_stream_models`: a copy is live once the table with its real name is there, the log says how far the first copy is, and `last_commit_at` stays. It names slip-stream's three tables. "Starting over" gets the state file as a step of its own, for both destinations, and the case where the state and the copies are both this pipeline's and do not belong together (T5). "After an upgrade" says that formats 1 to 4, and change files of versions 1 to 3, cannot be carried on.
- **`first-release.md`.** Slice 1.8's row where the build differs, and the F6 known limit goes.

- [ ] **Step 1:** Edit them. Check every Postgres fact against its current documentation, not from memory.
- [ ] **Step 2:** Follow both guides in a container on a fresh Postgres, once for each destination: run, kill, resume, delete the state folder, follow the printed steps, run again. Expected: the copies equal their SQL.
- [ ] **Step 3:** Go through the spec's "Tests" and "Done when" line by line, and name the test or the command that shows each. Add what is missing.
- [ ] **Step 4:** Run fmt and clippy, then the suite on pg14 to pg19: build once, then the binaries of all versions, at most 6 at a time, then `kill` two at a time. Expected: all pass. Say so if one could not be run.
- [ ] **Step 5:** Repeat Task 1's measurements in a new target folder, and time 1000 saves of a `State` in the container with a throwaway program in your scratch space. Report a save's median and slowest time, and the binary's size and the suite's duration before and after.
- [ ] **Step 6: Commit** with "Document the state folder in both setup guides".
