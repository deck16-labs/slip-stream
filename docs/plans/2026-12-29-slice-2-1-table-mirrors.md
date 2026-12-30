# Slice 2.1: Table Mirrors Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Each source table that a model reads has a mirror in the state file, equal to the table at every saved position, so that no table needs `REPLICA IDENTITY FULL`.

**Architecture:**

- **The state holds the mirrors.** `src/state/mirrors.rs` keeps changes in memory, over a running save, over the file. Saves run on a thread of their own, and reads go on meanwhile.
- **The first copy has four steps.** Read into the mirrors, catch up, write the copies from the mirrors, go live. The first three are new modules of the engine. The fourth is today's `stream`.
- **The source says what it left out.** The engine fills that in from the mirrors, so models and destinations only ever see complete rows. The destination's contract does not change.

**Tech Stack:** Rust 1.100 (edition 2024), redb 5.0.1. Nothing new.

**Spec:** `docs/specs/2026-12-29-slice-2-1-table-mirrors-design.md`. Read it with this plan. The plan cites its sections and does not repeat its reasons.

## Global Constraints

- No new dependency. slip-stream creates and changes nothing on the source, and nothing outside its schema at the destination.
- From step 4 of the first copy on, `slot's position ≤ saved position ≤ destination's position` holds at every moment. In every step, `slot's position ≤ saved position`.
- `src/state/`, `src/engine*`, `src/start.rs`, `src/dest/`, `src/source/mod.rs`, `src/row.rs`, and `src/position.rs` never use `crate::source::postgres`. Only `src/state/redb.rs` uses `redb`.
- No key value and no other value of a row appears in a message or a log line, nor in a panic's text. The state file has mode 0600. The secret rules from slice 1.1 hold.
- No message may print a step that deletes another pipeline's state or copies.
- Nothing that waits for the disk runs on the async runtime: use `spawn_blocking`, as `state::blocking` does.
- Messages and log lines below are exact, and each is pinned by a test. Where no text is given, today's wording stays.
- No test-only code or switches in the shipped binary. Never call `std::env::set_var`.
- Start every shell with `export PATH="$HOME/.cargo/bin:$PATH"`. `cargo test --lib`, clippy, and fmt run on the host. This machine has no Postgres, so everything in `tests/` runs in a container: `docker compose run --rm pg18 cargo test --locked --test restart`.
- **"The suite" means:** build once with `docker compose run --rm pg18 cargo test --locked --no-run`. Then run each binary it names in a container of its own, at most 6 at a time, the longest first (`models`, `restart`, `gaps`, `harness`), and `kill` alone after them. Do not rebuild while they run, because they share one volume.
- Each task ends with `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and the suite on pg18 passing.
- Commit messages: a short imperative sentence, like the existing history, ending with the Co-Authored-By trailer your session supplies.

## Decisions made in this plan

A trial of redb 5.0.1 settled the first three.

1. **A truncate needs nothing special in the file.** Emptying a mirror of 2 million rows of 200 bytes took 1.2 s, in the save's own thread. Reads of another mirror took 0.45 ms at most meanwhile. In memory, a truncate only marks the mirror as emptied.
2. **Without redb's full check, much damage is not noticed.** Every file that was cut short was refused when it was opened. Of 600 copies with up to 64 random bytes changed, 368 read right, 217 gave wrong values, 13 made redb panic, and 2 gave an error. Every panic could be caught.
3. **Rows go into the file in key order,** 50,000 of them in 114 ms. So integer keys sort by value there.
4. **All mirrors are in one table of the store,** each under a number that the state records for its source table. A later slice can then add and drop mirrors without moving any.
5. **An omitted value is a NULL in the source's batch, with a list beside it.** A row that moved is an `Insert` right after the `Delete` of its old key, in the same batch. So the change format needs no field for the old key.
6. **The 128 MiB count everything that is not in the file yet,** the rows of a running save included.
7. **The state owns the save that runs.** Whoever lets go of a state waits for it first. Otherwise the file would still be locked for the next run in the same process.
8. **A second stream needs a second session.** `pgwire-replication` cannot start one again. `stop` waits until the slot is free, because step 4 would otherwise be refused with S16.
9. **A mark that a round could not clear is R2.** When a row was asked for and not found, and no change up to the new fill end touched it, the source is not sending all its changes. Going round again would never end.
10. **The engine asks `dest.look()` with every progress line of steps 1 and 2.** Those can take hours, in which the destination's session would sit idle, and a firewall could forget it. Only an error counts.
11. **T3 knows whose an older file is.** Format 1 has the names and the pairing where format 2 has them. So T3 comes after T8 and T5, and can print steps.
12. **A model with a `WHERE` writes no delete for a row that its mirror does not have.** The copy, which was made from the mirror, does not have it either.

## Review Focus

1. **The destination's session sits idle for hours** while the source is read. It must still work when the writing starts, and one that ended must be told soon. Test: `the_destination_is_asked_while_the_source_is_read` (Task 8).
2. **The disk under `state_dir` fills up during step 1,** which is now likely, since the file has whole tables. The run ends with T1, and the next one goes on after the last save. Test: `a_full_disk_while_reading_ends_the_run_and_the_next_one_goes_on` (Task 8).
3. **The slot is still held by the stream that was just closed.** Step 4 must start all the same. Test: `a_stream_can_be_stopped_and_started_again` (Task 6).
4. **The source never sends what happened to a marked row.** The run must end, not go round for ever. Test: `a_row_that_nothing_explains_ends_the_run` (Task 9).
5. **A key that its type calls equal to another spelling,** such as `1.0` and `1.00`, or a `citext`. Reading by key can find the other spelling, and that row's values must not be taken. Test: `a_row_under_another_spelling_is_not_the_one_asked_for` (Task 6).

---

## File Structure

```
src/fill.rs                     RowKey to and from bytes; the stages of a first copy
src/row.rs                      RowForm: a table's rows as bytes (new)
src/change.rs                   SourceChanges: a batch and what the source left out of it
src/state/store.rs, redb.rs     reads during a save, pages, quick repair, caught panics
src/state/mod.rs                format 2, the four steps, the running save, older files
src/state/mirrors.rs            Mirrors: in memory, in the running save, in the file (new)
src/engine.rs                   the stream: step 4 and after
src/engine/first_copy.rs        steps 1 to 3 in turn (new)
src/engine/read.rs              step 1 (from fill.rs, which goes)
src/engine/catch_up.rs          step 2, its rounds and marks (new)
src/engine/write.rs             step 3 (from fill.rs)
src/engine/rows.rs              Placed: a batch made complete, and the rows before it (new)
src/engine/models.rs            models over complete rows; which deletes are written
src/model/eval.rs               the filter apart from the writes
src/source/mod.rs               TransactionId, read_again, stop
src/source/postgres/*           the same for Postgres; S9 goes
src/start.rs                    T3, T7
src/run.rs, run/world.rs        the steps in a run; histories (run/world/histories.rs, new)
tests/lag.rs                    the lag from commit to commit, ignored by default (new)
tests/missing.rs                missing values with a real Postgres (new)
tests/support/mirror.rs         a mirror read from a state file, for comparing (new)
```

---

### Task 1: Measure before anything changes

**Files:**
- Create: `tests/lag.rs`

**Interfaces:**
- Produces: an ignored test that prints numbers, which Task 15 runs again. No product code.

`tests/lag.rs` starts a server of its own with `track_commit_timestamp = on`. It has two tables of 200,000 rows, `plain (id bigint primary key, n int, note varchar(20))` and `large (id bigint primary key, n int, body text)`, whose `body` has 3,000 characters and storage `external`. Each has one model, `select *`. Once the copies are live, single-row updates of `n` run, each a transaction of its own on a row that no other one touches. The lag of a row is `pg_xact_commit_timestamp(xmin)` of its copy minus that of the source row. Both databases are on one server, so on one clock.

- Loads: light, 20 a second for 10 s, and steady, 2,000 a second for 20 s. So a run takes little more than a minute.
- For each table and load it prints the median, the slowest tenth, the slowest hundredth, and the most, in milliseconds, and how many rows it saw.
- `SLIP_STREAM_LAG_FULL=1` makes `large` `REPLICA IDENTITY FULL`. Before this slice it has to be.

- [ ] **Step 1:** Write it. Run `docker compose run --rm -e SLIP_STREAM_LAG_FULL=1 pg18 cargo test --release --locked --test lag -- --ignored --nocapture`, with nothing else running. Expected: four lines of numbers, and every updated row seen.
- [ ] **Step 2:** Run it five times. Keep every number and their spread in the work log.
- [ ] **Step 3:** In a new target folder in your scratch space, note the size of the `cargo build --release` binary. Note the suite's duration on pg18 and that of the `harness` binary alone. Time the first copy of a table of 2 million rows with a throwaway script, from the start to `is live`.
- [ ] **Step 4: Commit** with "Measure the lag from commit to commit".

---

### Task 2: Keys and rows as bytes

**Files:**
- Create: `src/row.rs`
- Modify: `src/fill.rs`, `src/lib.rs`

**Interfaces:**
- Produces:

```rust
// src/fill.rs
impl RowKey {
    /// Two keys have the same bytes exactly when the source writes them the same.
    pub fn to_bytes(&self) -> Vec<u8>;
    /// `kinds` are those of the key's columns, in key order. `None` for anything that
    /// `to_bytes` does not give for such columns.
    pub fn from_bytes(bytes: &[u8], kinds: &[ValueKind]) -> Option<RowKey>;
}

// src/row.rs
/// How the rows of a table with these columns are written as bytes.
pub struct RowForm { .. }
impl RowForm {
    pub fn new(columns: &[ColumnSpec]) -> RowForm;
    /// One value for each column.
    pub fn write(&self, values: &[ValueRef<'_>]) -> Vec<u8>;
    /// `None` for anything that `write` does not give.
    pub fn read<'a>(&self, row: &'a [u8]) -> Option<Vec<ValueRef<'a>>>;
}
```

- **A key:** an integer is 8 bytes, big-endian, with its sign bit turned, so that bytes sort as values. A boolean is one byte, 0 or 1. A text is its bytes, each `00` written as `00 FF`, then `00 00`.
- **A row:** one bit for each column, set for NULL, the first column in the lowest bit of the first byte. Then each value that is not NULL, little-endian: integers in 2, 4, or 8 bytes, a boolean in 1, floats by their bits, a decimal in 16 or 32 bytes by its Arrow type, a date in 4, times and timestamps in 8, a uuid in 16. Texts and bytes have their length in 4 bytes before them.

- [ ] **Step 1: Write the failing tests.**
  - `fill.rs`: `a_key_of_every_kind_round_trips_through_bytes`: each `ValueKind` through `RowKey::of`, and an `i64::MIN`, `true`, and `a\0é` together. `keys_have_the_same_bytes_only_when_written_the_same`: `1.0` and `1.00` differ, and so do `("a\0", "b")` and `("a", "\0b")`. `integer_keys_sort_by_value`: `[i64::MIN, -1, 0, 1, i64::MAX]`. `what_is_no_key_is_refused`: every shorter cut of a key, and one with a byte more.
  - `row.rs`: `every_kind_of_value_comes_back`: for each `ValueKind`, a NULL, the least and the greatest value, `-0.0`, `NaN` and both infinities by their bits, decimals of 38 and 76 digits, the empty text beside a NULL, and a text of 5 MB. `more_than_eight_columns_keep_their_nulls`. `what_is_no_row_is_refused`: every shorter cut, one byte more, and a text that is not UTF-8.
- [ ] **Step 2:** Run `cargo test --lib fill:: row::`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4:** Run the tests (expected: PASS), then fmt, clippy, and the suite.
- [ ] **Step 5: Commit** with "Write keys and rows as bytes".

---

### Task 3: A store that can be read while it saves

**Files:**
- Modify: `src/state/{store,redb,mod}.rs`, `src/engine/fake.rs`, `src/run/world.rs`

**Interfaces:**
- Produces:

```rust
// src/state/store.rs; `Bytes` is `bytes::Bytes`, which is cheap to clone
pub type Entry = (Bytes, Bytes);
pub enum Write {
    Put { table: Table, key: Bytes, value: Bytes },
    Delete { table: Table, key: Bytes },
    DeleteRange { table: Table, from: Bytes, to: Option<Bytes> },
}
pub trait Store: Send + Sync {
    /// What each of `keys` has, all as of the same save.
    fn get(&self, table: Table, keys: &[Bytes]) -> Result<Vec<Option<Bytes>>, StoreError>;
    /// At most `limit` entries from `from` on, in key order.
    fn page(&self, table: Table, from: &[u8], limit: usize) -> Result<Vec<Entry>, StoreError>;
    /// Durable together when it returns, or not at all. Others may read meanwhile, and find
    /// what was there before. An error can also come after they are durable, and the store
    /// may then refuse every later save.
    fn save(&self, writes: &[Write]) -> Result<(), StoreError>;
}
```

Rules:
- `State` holds an `Arc<dyn Store>` without a lock around it. Its own reads use `get` with one key, and `page` with a limit of 1 or of a few.
- Every write transaction has `set_quick_repair(true)`. `set_check_integrity_on_open` goes. A save opens a table once for writes that follow each other in it.
- Every call into redb, opening and dropping included, runs under `catch_unwind`. A panic is `StoreError::Damaged("redb stopped with an internal error")`, and the store then refuses every later call with the same.

- [ ] **Step 1: Write the failing tests** in `redb.rs`:
  - `a_store_can_be_read_while_it_saves`: a thread saves 20,000 rows over and over, each time all with one new value. Meanwhile each `get` of two far keys finds both with the same value.
  - `pages_go_on_where_the_last_one_ended` and `a_deleted_key_is_gone_and_its_neighbours_stay`.
  - `opening_after_a_kill_reads_little_of_the_file`: a copy, taken while the store is open, of a file of 30 MB. Opened through a `StorageBackend` that counts, it reads less than 1 MB.
  - `damage_is_told_or_counted`, in place of `damage_is_told_and_never_panics`: an empty file, `hello\n`, and cuts to 10, 50, and 99 percent are `Damaged`. Of 100 altered copies, each is `Damaged`, or reads right, or reads wrong. None that reads wrong does so with a `Builder` that has `set_check_integrity_on_open(true)`: it refuses the file, or the file reads right. The test prints how many there were of each.
  - `a_panic_of_redb_is_damage`: an altered copy that makes redb panic, found by trying seeds, gives `Damaged` from the call and from every later one.
- [ ] **Step 2:** Run `cargo test --lib state::`. Expected: FAIL.
- [ ] **Step 3: Implement.** The two fake stores follow the trait.
- [ ] **Step 4:** Run the tests (expected: PASS), then fmt, clippy, and the suite.
- [ ] **Step 5: Commit** with "Read the state while it is saved, and open it without reading it all".

---

### Task 4: Save in the background

**Files:**
- Modify: `src/state/mod.rs`, `src/engine.rs`, `src/engine/fake.rs`

**Interfaces:**
- Consumes: `Store` (Task 3).
- Produces:

```rust
impl State {
    /// Begins to save `position` and `records` on a thread of its own. Only when none runs.
    pub fn begin_save(&mut self, position: Position, records: Vec<RecordChange>);
    pub fn is_saving(&self) -> bool;
    /// Waits for the save that runs, and gives its position, which is the saved one from
    /// then on. `None` when none runs. Whoever drops this may ask again.
    pub async fn save_done(&mut self) -> Result<Option<Position>, StateError>;
}
```

Rules, from "Saving" in the spec:
- `stream` begins a save after a flush, or when one is due with nothing to flush, if none runs. The saved position moves and the source is told only in the branch of `select!` where `save_done` gives it. A save is due `confirm_every` after the last one began.
- No save begins inside a transaction, nor while a commit is not flushed.
- `finish` waits for the running save and confirms it. Then it flushes, saves the rest, waits, and confirms. Inside a transaction it waits for the running save and confirms that alone.
- `stream` never returns while a save runs, whatever ends it. After an error it confirms nothing more.
- `State::save` stays for whoever waits: it is `begin_save` and `save_done`. The doc comment on `State` about dropping a save is replaced.

- [ ] **Step 1: Write the failing tests** in `engine.rs`. The store of the first four has a `save` that waits for a channel, so they run in real time, on a runtime with two threads: a paused clock stands still while a save runs.
  - `a_slow_save_does_not_hold_up_the_stream`: with a save that does not return, ten more transactions are flushed, and nothing is confirmed. Once it returns, its position alone is confirmed, and the next save has the last of the ten.
  - `a_stop_waits_for_the_running_save_and_then_saves_the_rest`.
  - `a_stop_inside_a_transaction_confirms_only_the_running_save`.
  - `an_error_waits_for_the_running_save`: the destination fails, and once `stream` has returned, `is_saving` is false and nothing was confirmed.
  - `a_failed_save_stops_the_run_and_confirms_nothing` stays as it is and passes.
- [ ] **Step 2:** Run `cargo test --lib engine::`. Expected: FAIL.
- [ ] **Step 3: Implement.** With a store that answers at once, every time pinned in today's tests of `engine.rs` stays.
- [ ] **Step 4:** Run the tests (expected: PASS), then fmt, clippy, and the suite.
- [ ] **Step 5: Commit** with "Save the state beside the stream".

---

### Task 5: Say what the source left out

**Files:**
- Modify: `src/change.rs`, `src/source/mod.rs`, `src/source/postgres/{mapper,error}.rs`, `src/engine.rs`, `src/run.rs`, `src/engine/fake.rs`, `src/run/world.rs`, `tests/{gaps,source,stream}.rs`
- Create: `src/engine/rows.rs`

**Interfaces:**
- Produces:

```rust
// src/change.rs
/// Changes to one table, as a source sends them.
#[derive(Debug, Clone)]
pub struct SourceChanges {
    /// An omitted value is a NULL here.
    pub batch: ChangeBatch,
    /// The values that the source left out because they did not change, each by its row and
    /// its column, in that order. Never one of the key. An `Insert` has some only when its
    /// row had another key before: the `Delete` right before it, in this batch, names that.
    pub omitted: Vec<(usize, usize)>,
}

// src/source/mod.rs
/// What a source calls one of its transactions. Only the source reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransactionId(pub Vec<u8>);
pub enum SourceEvent {
    Begin { commit: Position, committed_at: SystemTime, id: TransactionId },
    Changes(SourceChanges),
    ..
}

// src/engine/rows.rs
/// R2: a change leaves a value out, and the state has no such row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowUnknown { pub table: TableName, /// Where, as the source shows it.
                        pub at: String }
// and with it `EngineError::Row(RowUnknown)` and `Failed::Row(RowUnknown)`; it starts over
```

Rules:
- For Postgres, a `TransactionId` is the xid of `Begin`, big-endian.
- With `OldTuple::Full`, the mapper fills omitted values from the old row, as today. With `OldTuple::Key`, it does that for the key's columns alone. Today it would take a key value that is `Unchanged` for a changed one.
- What is still `Unchanged` then is omitted, or for a key column `StreamError::KeyLeftOut { table, column, position }`, in place of `MissingValue`.
- The mapper never splits a moved row's two changes: it sends a batch that has one place left before it adds them.
- Until Task 8 the engine has no mirrors, so any omitted value is `RowUnknown`. S9 still keeps them out.

Messages, both R2 and both followed by the steps to start over. The statement has the table as `TableName::sql` writes it:

| Error | Message |
|---|---|
| `KeyLeftOut` | `{table}: the change at {position} leaves out key column {column}, and does not say which row it is for. Postgres has sent the old key with such a change since its releases of February 2022. Update the source to the latest minor release of its version, or have it send whole old rows, which needs a primary key:\n  ALTER TABLE {table} REPLICA IDENTITY FULL;\n  Then start over.` |
| `RowUnknown` | `{table}: a change in the transaction at {position} leaves out a value that did not change, and the state has no such row. So the state does not match the source, for example because the publication left out the table's inserts for a while. See that it sends every change of the table, then start over.` |

- [ ] **Step 1: Write the failing tests.** `mapper.rs`: `an_omitted_value_is_named_by_row_and_column` (no old row, and an old key), `a_full_old_row_leaves_nothing_omitted`, `an_unchanged_key_is_taken_from_the_old_one_and_does_not_move_the_row`, `a_key_left_out_without_the_old_one_is_r2`, `a_moved_row_is_never_split_between_batches` (1,023 rows, then a moved one), `a_transaction_carries_its_xid`. `error.rs` and `rows.rs`: both messages.
- [ ] **Step 2: Write the test against Postgres** in `tests/source.rs`: `an_unchanged_large_key_is_not_a_new_key`: a table whose key is a `text` of 2,500 characters with storage `external`, and an update of another column. The events have one `Upsert`, and no `Delete`. Run it on pg14 to pg19, which the spec asks to be confirmed. If a version fails, stop and report it.
- [ ] **Step 3:** Run `cargo test --lib source:: engine::`. Expected: FAIL.
- [ ] **Step 4: Implement.** `a_large_value_left_out_once_full_is_gone_is_r2` gets the new text.
- [ ] **Step 5:** Run the tests (expected: PASS), then fmt, clippy, and the suite.
- [ ] **Step 6: Commit** with "Say which values the source left out of a change".

---

### Task 6: Read rows again, and stream twice

**Files:**
- Modify: `src/source/mod.rs`, `src/source/postgres/{mod,fill,mapper,error}.rs`, `src/engine/fake.rs`, `src/run.rs` (its test source), `src/run/world.rs`, `tests/{gaps,source,standby}.rs`

**Interfaces:**
- Consumes: `TransactionId` (Task 5).
- Produces, on `Source`:

```rust
/// The rows with these keys, each as it is once the transaction beside it is over: one
/// batch of inserts, without the keys that have no row, or `None` when none has. At most
/// `READ_AGAIN` keys. The engine drops it only to stop.
fn read_again(&mut self, table: usize, rows: &[(RowKey, TransactionId)])
    -> impl Future<Output = Result<Option<ChangeBatch>, Self::Error>> + Send;
/// Ends the stream that `start` began, once the last confirmation has gone out. What it had
/// not given yet comes again: `start` may then be called again.
fn stop(&mut self) -> impl Future<Output = Result<(), Self::Error>> + Send;

pub const READ_AGAIN: usize = 100;
```

Rules for Postgres:
- `read_again` first asks which of the transactions still hold their own id, and asks again every `FINISHED_POLL` until none does. The answer to `select transactionid::text from pg_catalog.pg_locks where locktype = 'transactionid' and granted and mode = 'ExclusiveLock' and transactionid::text = any ($1)` is empty only once others see what they did. A standby streams only what it has replayed, so there it is empty at once.
- After `answer_limit` it gives up with `StreamError::RowsUnfinished { table, at, application_name, xid, limit }`, which does not start over.
- Only then the rows are read, in one statement: one `SELECT .. FROM ONLY .. WHERE` for each key, joined by `UNION ALL`, with the key's `KeyOperators::equal`. A row whose key is written in another way than the one asked for is left out.
- `stop` waits for the last confirmation as `shutdown` does, closes the session, drops the queue, and starts the mapper afresh. Then it asks the reader every 50 ms until the slot is not active, for as long as `answer_limit`, and ends with S16 after that.
- `start` opens a new session when the last one has streamed. The source keeps its `PostgresSourceConfig` for that. If `IDENTIFY_SYSTEM` gives another system or timeline than at the startup, that is `StreamError::Lost` with the reason `it is not the server, or not on the timeline, that it was when slip-stream started`. `start` stays within `answer_limit`, as today.
- **S20** compares the slot with the last position that slip-stream told it, or else with where the startup found it.

Message of `RowsUnfinished`:

`{table}: transaction {xid} on the source {at} moved a row to another key, and Postgres left a large value of it out of the stream. So slip-stream has to read the row, but after {n} s the transaction is still not finished there, and nobody can see yet what it did. A commit waits like this for a synchronous standby that does not answer. To see what it waits for, on the source:\n  SELECT pid, application_name, state, wait_event FROM pg_catalog.pg_stat_activity WHERE backend_xid::text = '{xid}';\n  SHOW synchronous_standby_names;\nStart slip-stream again once it is finished: it goes on where it was.`

- [ ] **Step 1: Write the failing tests.** `fill.rs`: `rows_are_asked_for_by_key` pins the SQL for one key column, for two, and for operators of two schemas. `error.rs`: the message.
- [ ] **Step 2: Write the tests against Postgres** in `tests/source.rs`:
  - `rows_are_read_again_by_their_keys`: of three keys one is gone, and the batch has the other two. Also for keys of `uuid`, `timestamptz`, and two columns.
  - `a_row_under_another_spelling_is_not_the_one_asked_for`: a `numeric` key that is `1.0` in the table, asked for as `1.00`, and a `citext` one, `A` asked for as `a`. Both give `None`.
  - `a_row_is_read_only_once_its_transaction_is_over`: `commits_wait_for("nobody")` and an update that waits. `read_again` has not answered after 300 ms. After `commits_wait_no_more` it gives the new row. With `answer_within(1 s)` and no end of the wait, it is `RowsUnfinished` with that xid.
  - `a_stream_can_be_stopped_and_started_again`: the stream gives two transactions, and only the first is confirmed. After `stop` and an immediate `start` from there, the second comes again, whole, with the row values it had, and then a third. Twenty times in a row.
  - `a_slot_that_moved_between_two_streams_is_s20`: moved by `pg_replication_slot_advance` past what was told. One that only stands where it was told is not refused.
  - `tests/standby.rs`: `rows_are_read_again_from_a_standby`.
- [ ] **Step 3:** Run `cargo test --lib source::`. Expected: FAIL.
- [ ] **Step 4: Implement.** Nothing calls the new methods yet.
- [ ] **Step 5:** Run the tests (expected: PASS), then fmt, clippy, and the suite.
- [ ] **Step 6: Commit** with "Read given rows again, and start a stream a second time".

---

### Task 7: The mirrors, and the second format

**Files:**
- Create: `src/state/mirrors.rs`
- Modify: `src/state/mod.rs`, `src/start.rs`, `src/run.rs`, `src/engine/fake.rs`, `tests/restart.rs`

**Interfaces:**
- Consumes: `RowKey::to_bytes` (Task 2), `Store` (Task 3), `begin_save` (Task 4), `TransactionId` (Task 5).
- Produces:

```rust
// src/state/mirrors.rs
/// The mirrors as they are now: what the file has, over it the rows of the save that runs,
/// and over those the changes since. `place` is an index into `Saved::tables`.
pub struct Mirrors { .. }
impl Mirrors {
    /// What `key` is called in the file: the mirror's number, then the key.
    pub fn key(&self, place: usize, key: &RowKey) -> Bytes;
    /// The key in such a name, as `RowKey::to_bytes` gave it.
    pub fn row_key(key: &Bytes) -> &[u8];
    /// The newest version of each row, `None` where there is none. Reads the file, on a
    /// thread of its own, only for those that are not in memory.
    pub async fn rows(&self, keys: &[Bytes]) -> Result<Vec<Option<Bytes>>, StateError>;
    /// At most `limit` rows of the file after `after`, in the order of their keys. Only
    /// while nothing waits to be saved.
    pub async fn page(&self, place: usize, after: Option<&Bytes>, limit: usize)
        -> Result<Vec<Entry>, StateError>;
    pub fn put(&mut self, key: Bytes, row: Bytes);
    pub fn delete(&mut self, key: Bytes);
    pub fn truncate(&mut self, place: usize);
    /// How many bytes of keys and rows are not in the file yet.
    pub fn waiting(&self) -> usize;
    /// The rows with missing values. Few, so they are all in memory.
    pub fn marks(&self) -> &BTreeMap<Bytes, Mark>;
    pub fn mark(&mut self, key: Bytes, mark: Option<Mark>);
    /// Whether the row was read again in this round.
    pub fn was_read_again(&self, key: &Bytes) -> bool;
}
/// A row whose values in `columns` are missing: they are NULL in the mirror.
pub struct Mark { pub columns: BTreeSet<usize>, pub changed_by: TransactionId }

// src/state/mod.rs
pub const FORMAT: u32 = 2;
impl State {
    pub fn mirrors(&self) -> &Mirrors;
    pub fn mirrors_mut(&mut self) -> &mut Mirrors;
    /// `None` when there is no file.
    pub fn open(dir: &StateDir) -> Result<Option<Opened>, StateError>;
}
pub enum Opened { State(State), Older(Older) }
/// A file of an earlier slip-stream, which stays locked as long as this lives.
pub struct Older { pub format: u32, pub names: StreamNames, pub pairing: PairingId, .. }
```

Layout, new in format 2:

| Table | Key | Value |
|---|---|---|
| `tables` | the table's recorded name | as before, with `"mirror":3` after `id`: the number, given in the order of the names from 0 |
| `mirrors` | the number (u32, big-endian), then the row's key | the row |
| `missing` | the same | the transaction's id (its length as u16, then its bytes), then each column (u16), all big-endian |
| `again` | the same | nothing |

Rules:
- `begin_save` takes every change that waits with it, and the next lookups still find them until the save is done. A failed save ends the run, so nothing is put back.
- `put`, `delete`, and `truncate` drop the row's mark, and `mark` sets one. A mark's change is saved with the rows'. `truncate` takes only the memory's time.
- A save writes, for a mirror that was emptied, first a `DeleteRange` over it, and then the puts in key order.
- `page` and `rows` never see part of a save.
- **T3** for an older file is `StartError::OlderState { path, format }`. `start` checks it where it pairs the state with the copies: after T8, and T5 when the copies have another pairing. Then the steps follow. `steps_if_ours` takes the names and the pairing of either kind of file. A newer format is refused by `open`, as today.

Message of T3 for an older file, followed by the steps: `the state file {path} was written by an earlier slip-stream (format {format}), which kept no mirrors of the source's tables. Start over.`

- [ ] **Step 1: Write the failing tests** in `mirrors.rs`, over a real redb file:
  - `a_lookup_finds_the_newest_version`: from the changes, the running save, and the file, for a row, a deleted one, and one after a truncate. The save waits for a channel meanwhile.
  - `a_truncate_and_new_rows_are_saved_in_that_order`: a truncate during a running save, then rows with old keys, then a save, and reopening. Only the new rows are there, and the other mirror has all of its own.
  - `what_waits_is_counted_until_it_is_saved`.
  - `marks_come_back_after_reopening` and `a_change_takes_the_rows_mark_away`.
  - `lookups_in_memory_do_not_read_the_file`, with a store that counts.
  - `mirrors_match_a_map_after_random_changes`: 20,000 random puts, deletes, and truncates on three mirrors, with saves begun and ended at random, against a `BTreeMap`. Every 500 changes all keys are looked up, and now and then the state is dropped and reopened. It prints its seed.
- [ ] **Step 2: Write the failing tests** for T3: `start.rs`: `an_older_file_starts_over_unless_it_is_another_pipelines` (T8, T5, and T3 in that order). `tests/restart.rs`: `an_older_state_file_gives_the_steps_and_they_work`: a file laid out as format 1, for both kinds of destination, whose steps are followed as printed.
- [ ] **Step 3:** Run `cargo test --lib state:: start::`. Expected: FAIL.
- [ ] **Step 4: Implement.** The engine does not use the mirrors yet.
- [ ] **Step 5:** Run the tests (expected: PASS), then fmt, clippy, and the suite.
- [ ] **Step 6: Commit** with "Keep mirrors in the state file".

---

### Task 8: The first copy goes through the mirrors

**Files:**
- Create: `src/engine/{first_copy,read,catch_up,write}.rs`
- Delete: `src/engine/fill.rs`
- Modify: `src/state/mod.rs`, `src/fill.rs`, `src/engine.rs`, `src/engine/{rows,fake}.rs`, `src/run.rs`, `src/run/world.rs`, `src/start.rs`, `src/source/mod.rs`, `src/source/postgres/{mod,slot,error}.rs`, `src/dest/mod.rs` (a comment), `src/dest/postgres/mod.rs`, `tests/{kill,gaps,restart,stream,source,standby,dest_apply}.rs`, `tests/support/stream.rs`

**Interfaces:**
- Consumes: `Mirrors` (Task 7), `Source::{stop, start}` (Task 6), `RowForm`, `RowKey` (Task 2).
- Produces:

```rust
// src/state/mod.rs, in place of `TableFill`, `Saved::{fill, fill_end, first}`,
// `filled`, and `fill_ended`
/// Which step the first copy is in.
pub enum FirstCopy {
    Read,
    /// The mirrors are right once they reach `end`. `round` is 1 until rows are read again.
    CatchUp { end: Position, round: u32 },
    /// The mirrors are the tables as of `Saved::position`.
    Write,
    /// The copies were written at `at`. They go live at the first flush at or past `end`.
    Written { at: Position, end: Position },
}
/// How far a step is with one table.
#[derive(Default)]
pub struct Progress { /// The last row's key, as `RowKey::to_bytes` gives it.
                      pub after: Option<Bytes>, pub rows: u64, pub done: bool }
pub struct Saved { .., pub first_copy: FirstCopy,
                   pub read: Vec<Progress>, pub written: Vec<Progress>, .. }
impl State {      // each saves, and waits for it; `rows_read` with the rows that wait
    pub async fn rows_read(&mut self, place: usize, progress: Progress) -> Result<(), StateError>;
    pub async fn read_ended(&mut self, end: Position) -> Result<(), StateError>;
    pub async fn caught_up(&mut self) -> Result<(), StateError>;
    pub async fn rows_written(&mut self, flush: u64, place: usize, progress: Progress)
        -> Result<(), StateError>;
    pub async fn copies_written(&mut self, flush: u64, end: Position) -> Result<(), StateError>;
}

// src/fill.rs
pub enum FillStage {
    Reading { rows_read: u64 },
    MirrorsCatchUp,
    Writing { rows_written: u64, of: u64 },
    CopiesCatchUp,
}
// Source: `begin_fill(&mut self, stage: FillStage)`, once a run before step 1 and before step 3

// src/engine/rows.rs
/// One of the plan's tables in the state.
pub(super) struct Mirrored { pub place: usize, pub form: RowForm, .. }
pub(super) fn mirrored(plan: &Plan, saved: &Saved) -> Vec<Mirrored>;     // in the plan's order
/// A source's batch with every value, and what it does to the mirror.
pub(super) struct Placed { pub batch: ChangeBatch, .. }
impl Placed {
    pub async fn of(table: &Mirrored, changes: SourceChanges, mirrors: &Mirrors)
        -> Result<Placed, NotPlaced>;
    pub fn apply(self, mirrors: &mut Mirrors);
}
/// `Unknown` becomes a `RowUnknown`, by whoever knows the table and the position.
pub(super) enum NotPlaced { Unknown, State(StateError) }

// src/engine/first_copy.rs
/// Takes the first copy from wherever the state is to `Written`. `flush` is the last number
/// a flush had, in the state or at the destination. False when `stop` came first.
pub async fn first_copy<S: Source, D: Destination>(source: &mut S, dest: &mut D,
    state: &mut State, flush: u64, timings: Timings, stop: Pin<&mut impl Future<Output = ()>>)
    -> Result<bool, EngineError<S::Error, D::Error>>;

// `Timings::most_waiting: usize`, 128 MiB: how much may wait to be saved between two transactions
```

Layout: `meta` gets `step` (one byte, 1 to 4), `mirror_end` and `round` (u32, big-endian) from step 2 on, and `written_at` and `fill_end` in step 4. It loses `first`. `read` and `written` take the place of `fill`: one byte for `done`, the rows as u64, big-endian, then the last key, or nothing.

Rules:
- **Step 1** reads as today, with `RowKey::last_of` and `resume_after`. The rows and how far the table is are saved together, once per `fill_flush_every` and when `most_waiting` is reached.
- **Step 2** is skipped when the saved position is at or past `end` and nothing is marked. Otherwise the source is started at the saved position. Transactions whose `commit` is below that are skipped. Saves run beside it once per `confirm_every`, and each is confirmed. Between transactions it stops reading while `most_waiting` is reached. Once a `Commit` or a `Progress` is at or past `end`, that position is saved and confirmed, then `caught_up`, then the source is stopped.
- **Step 3** pages through each mirror, `BATCH_ROWS` at a time, and gives the rows to the models as inserts. Its flushes are today's. A row or a key that cannot be read is T1, `its entry `mirrors` cannot be read`.
- `first_copy` never returns while a save runs, as `stream` does not (Task 4). A stop saves what was read or applied, or flushes what was written. Inside a transaction of step 2 it saves nothing. `run_with` then calls `shutdown`, for the last confirmation of step 2.
- An omitted value is taken from the mirror's row. A moved row, or none there, is `RowUnknown` until Task 9.
- **Asking the destination:** `first_copy` calls `dest.look()` with each progress line of steps 1 and 2, and drops the answer. An error ends the run. The comment on `Destination` says that `look` may also come after `open`. `PostgresDest::open` has to note that the schema is its own once it has made the copies: today `look` then answers without asking the server.
- `Standing` is `Filling` in steps 1 to 3 and `Filled` from step 4 on. `first_copy` starts and stops the source itself. `run_with` starts it for step 4, at the saved position.
- **T7:** before `Written`, only the flush's number counts. From then on a destination without a position is at `at`.
- The fakes and the world assert the order of positions as "Global Constraints" has it: before `Written`, without the destination.

Log lines. `label` is `public.orders, table 1 of 2`:

| When | Line |
|---|---|
| A run starts | step 1, nothing read: as today. Else `resuming the first copy after {rows} rows read`, `resuming the first copy at {saved}; catching up to {end}`, or `resuming the first copy after {rows} rows written`. Step 4: as today |
| Step 1, each table | `reading the rows of {label}: about {n} rows`, or `reading the rows of {label}: its row count is unknown until it is analyzed` |
| Step 1, progress | `read {rows} of about {n} rows of {label}, {rate} rows a second; {status}` |
| Step 1, its end | `read {rows} rows in {s} s; catching up to {end}` |
| Steps 2 and 4, progress | as today: `catching up: at {position} of the fill end {end}; {status}` |
| Step 2, its end | `the mirrors are current at {position}; writing the copies` |
| Step 3, progress | `wrote {rows} of about {read} rows of {label}, {rate} rows a second; {status}` |
| Step 3, its end | `wrote {rows} rows in {s} s; catching up to {end}` |
| A stop in steps 1 to 3 | `stopped during the first copy; the next start resumes it` |

Texts of the slot. `progress_text` for the four stages, in the present and with `had` and `was`: `slip-stream has read {n} of about {m} rows`, `slip-stream has read every row and is catching up`, `slip-stream has written {n} of about {m} rows to the copies`, `slip-stream has written the copies and is catching up`. In W2, `nothing reads replication slot {slot} until slip-stream has copied the tables ({rows})` becomes `nothing reads replication slot {slot} while slip-stream reads the tables ({rows}), nor while it writes the copies`. `to cover the copy too` becomes `to cover the longer of the two`.

- [ ] **Step 1: Write the failing tests.**
  - `state/mod.rs`: `each_step_reads_back_what_it_saved`, and today's layout test with the new entries.
  - `read.rs`, `write.rs`: today's tests of `fill.rs`, moved to the step they are about. New: `rows_are_saved_with_how_far_the_table_is`, `the_copies_are_written_from_the_mirrors_alone` (the source's reads fail in step 3), `a_full_disk_while_reading_ends_the_run_and_the_next_one_goes_on`, `the_destination_is_asked_while_the_source_is_read` (`Call::Look` with each progress line in steps 1 and 2; an error of it ends the run).
  - `catch_up.rs`: `changes_are_replayed_over_the_rows_read` (an update of a row that no read found, a delete of one that is not there, a truncate), `nothing_reaches_a_model_or_the_destination`, `an_end_that_is_reached_already_starts_no_stream`, `each_save_is_confirmed`, `it_stops_reading_while_too_much_waits` and goes on after the save, also when one transaction alone is past the limit.
  - `start.rs`: T7 in each step. `slot.rs`, `run.rs`: every text above.
- [ ] **Step 2: Extend the world.** Its steps are now, in this order: the three of making a pipeline; `SaveRead`, `SaveTableRead`, `SaveReadEnd`; `Save` and `Confirm` in step 2; `SaveCaughtUp`; the flushes and saves of step 3 under today's names; `GoLive`, `Flush`, `Save`, `Confirm`. `KINDS` has them all. The world's `start` may be called again after `stop`, and a run may die in either.
- [ ] **Step 3:** Run `cargo test --lib`. Expected: FAIL.
- [ ] **Step 4: Implement** the state, then steps 1 and 3, then step 2, then `run_with`.
- [ ] **Step 5: Bring the integration tests along.**
  - `tests/kill.rs`: `Phase` and `Kill` follow the four steps, with a kill 0 to 50 ms after `; catching up to ` in step 2, and one 20 to 100 ms after `; writing the copies`. A change file has every copied row once, and the writer's last transactions once, in order. The writer notes `pg_current_wal_lsn()` before and after each one. A transaction whose first note is at or past the state's `at` is in the file, and one whose second note is at or before `at` is not.
  - `tests/dest_apply.rs`: `an_open_destination_can_still_be_asked`: `look` after `open` made the copies names them, and fails once the server has ended the session.
  - `tests/gaps.rs`: `assert_whole_file` the same way. `tests/restart.rs`: `a_destination_put_back_after_the_writing_is_t7`: put back to the end of step 3, while the state has moved on, for both kinds of destination.
- [ ] **Step 6:** Run the tests (expected: PASS), then fmt, clippy, and the suite.
- [ ] **Step 7: Commit** with "Write the first copy from the mirrors".

---

### Task 9: Values that Postgres never sends

**Files:**
- Modify: `src/engine/{catch_up,rows,fake}.rs`, `src/state/{mod,mirrors}.rs`

**Interfaces:**
- Consumes: `read_again`, `READ_AGAIN` (Task 6), `Mark`, `marks`, `was_read_again` (Task 7), `Placed` (Task 8).
- Produces:

```rust
impl State {
    /// Saves the rows that were read again, which wait in the mirrors, with their marks gone,
    /// `rows` as the ones of this round, and the new end of step 2. All together.
    pub async fn read_again(&mut self, rows: BTreeSet<Bytes>, end: Position) -> Result<(), StateError>;
}
/// Where `Placed::of` takes omitted values from.
pub(super) enum Filling<'a> {
    /// The mirrors are current: from the row before, and else R2.
    Current,
    /// Step 2: what cannot be known is marked.
    CatchingUp { round: u32, by: &'a TransactionId },
}
// `Placed::of(table, changes, filling, mirrors)` from now on
```

Rules, from "Missing values" in the spec. In step 2, for a change that omits values:

| The row before | The value |
|---|---|
| Same key, in the mirror, not marked for this column | is the mirror's |
| Same key, in the mirror, marked for this column | stays missing; `changed_by` is now this transaction |
| Same key, not in the mirror | is marked missing |
| Moved, first round | is marked missing |
| Moved, a later round | is the old key's row's, unless that row is not there, was read again in this round, or lacks this value. Then it is marked missing |

- `State::read_again` also adds 1 to `round`, so a restart knows whether it is the first.
- An earlier change of the same batch counts as the row before, with its marks.
- At `end`, with marks left: save and confirm the position; log `reading {n} rows again whose key changed meanwhile` (`1 row` for one); read them, `READ_AGAIN` at a time, with no change applied meanwhile; ask for the new `fill_end`; save all of it with `State::read_again`; go on to the new end. Only missing values are taken from what was read. A key without a row keeps its mark.
- A mark that was there in the last round's question, and still has the same `changed_by` at the new end, is `RowUnknown`, at that end. After a restart this takes one round more.
- `caught_up` needs that there is no mark, and empties `again`.

- [ ] **Step 1: Write the failing tests** in `catch_up.rs`, over the fake source, whose tables have `id`, `n`, `big`, and `twin`. Each asserts the mirror's rows at the end of step 2:
  - `a_moved_row_that_no_read_found_is_read_again`.
  - `a_reused_key_never_gives_its_value_to_the_row_that_left`.
  - `a_row_that_moves_again_while_it_is_read_again_takes_another_round`.
  - `a_row_read_again_never_lends_its_value`: read again in this round, and then moved.
  - `an_exact_row_lends_its_value_in_a_later_round`: it moves after the first round, and no third one follows.
  - `a_value_sent_a_delete_or_a_truncate_clears_the_mark`.
  - `a_row_that_nothing_explains_ends_the_run`: R2, within two rounds.
  - `a_kill_around_the_second_read_goes_on_there`: ended before and after each save. The new values are never there with the old end.
  - `rows_are_asked_for_with_the_transaction_that_last_changed_them`, and only after the position was confirmed.
- [ ] **Step 2:** Run `cargo test --lib engine::catch_up`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4:** Run the tests (expected: PASS), then fmt, clippy, and the suite.
- [ ] **Step 5: Commit** with "Read rows again whose values were never sent".

---

### Task 10: Live changes keep the mirrors current

**Files:**
- Modify: `src/engine.rs`, `src/engine/{rows,models,fake}.rs`, `src/model/{eval,mod}.rs`, `src/run/world.rs`, `tests/{kill,harness,models}.rs`

**Interfaces:**
- Consumes: `Placed`, `Filling::Current` (Tasks 8 and 9), `begin_save` (Task 4), `most_waiting` (Task 8).
- Produces:

```rust
// src/model/eval.rs, in place of `apply`
impl Evaluator {
    pub fn filter(&self, batch: &ChangeBatch) -> Filtered;
    /// Whether each of `rows`, which are inserts, may be in the copy: it passes the `WHERE`,
    /// or that cannot be computed for it.
    pub fn may_have(&self, rows: &ChangeBatch) -> Vec<bool>;
    /// What the model writes, without deletes for the rows of the batch in `absent`.
    pub fn write(&self, batch: &ChangeBatch, filtered: Filtered, absent: &BTreeSet<usize>) -> Applied;
}
impl Filtered {
    /// The rows of the batch whose delete depends on the row before them, in order: the
    /// deletes, and the updates that do not pass. None for a model without a `WHERE`.
    pub fn asks(&self) -> &[usize];
}

// src/engine/rows.rs
impl Placed {
    /// The rows that those at `rows` replaced or deleted, as inserts, and the row of the
    /// batch that each belongs to. One without a row before it is left out.
    pub async fn before(&self, rows: &BTreeSet<usize>, mirrors: &Mirrors)
        -> Result<(ChangeBatch, Vec<usize>), StateError>;
}

// src/engine/models.rs
pub async fn changes(&mut self, placed: &Placed, mirrors: &Mirrors)
    -> Result<Vec<(usize, ChangeBatch)>, StateError>;
```

Rules:
- For each batch, in this order: `Placed::of`, the models, the destination, `Placed::apply`. A replayed transaction does the same without the destination. A skipped one does nothing.
- One lookup serves all models of a batch. What a row is looked up for is the spec's table under "Which changes wait for a lookup", and nothing else.
- `absent` has the rows without a row before, and those for which `may_have` says no. An update that cannot be computed is held, as today, and writes nothing.
- A save takes the mirrors' changes along by itself (Task 7). It begins only when every commit so far is flushed, so it never has a change past its position.
- **The limit:** between two transactions, with `mirrors().waiting()` at `most_waiting` or more, the branch of `source.next()` is off. If no save runs, the engine flushes and begins one at once, also when none is due.
- In the kill tests' change files, every `delete` names a row that the file has at that place: `replay` in `tests/support/stream.rs` asserts it. `fits` in `tests/kill.rs` lets a model with a filter write nothing for an update or a delete. The world asserts the same at its destination.

- [ ] **Step 1: Write the failing tests.**
  - `rows.rs`: `values_come_from_the_row_just_before`: earlier in the same batch, from the batch before, from the running save, and from the file. `a_chain_of_moved_rows_keeps_each_rows_value`: ids 3 to 4, 2 to 3, and 1 to 2 in one batch, `big` omitted in all. `a_value_left_out_of_an_unknown_row_is_r2`.
  - `models.rs`: `only_these_changes_look_up_a_row`: each line of the spec's table, for two models of which one has a `WHERE`, by the keys the store was asked for. `a_delete_is_written_only_for_a_row_the_copy_has`: not passed before; passed before; not computable before, in the same transaction; no row before; a key change from a row that did not pass to one that does.
  - `engine.rs`: `rows_are_saved_with_the_position_that_has_them`: after every save, the mirror is the table at that position. `a_replayed_transaction_updates_the_mirrors`. `a_stop_inside_a_transaction_saves_nothing_of_it`. `the_stream_waits_while_too_much_is_unsaved` and goes on after the save, with a store that waits for a channel. Lookups see the rows of the save that does not return.
- [ ] **Step 2:** Run `cargo test --lib`. Expected: FAIL.
- [ ] **Step 3: Implement.** Every test of `eval.rs` that uses `apply` goes through `filter` and `write`.
- [ ] **Step 4:** Run the tests (expected: PASS), then fmt, clippy, and the suite.
- [ ] **Step 5: Commit** with "Keep the mirrors current while the stream runs".

---

### Task 11: Default replica identity is enough

**Files:**
- Create: `tests/support/mirror.rs`
- Modify: `src/source/postgres/{checks,mod,describe,mapper}.rs`, `tests/support/{workload,harness,mod}.rs`, `tests/{harness,checks,stream,types,standby,dest_stream,dest_checks,models,gaps,source,restart}.rs`

**Interfaces:**
- Consumes: `State::open`, `Mirrors::page`, `RowForm`.
- Produces, for tests:

```rust
// tests/support/mirror.rs
/// A mirror in the state file at `path`, which no run has open, as `compare::read` gives a table.
pub fn read_mirror(path: &Path, table: &str, columns: &[ColumnSpec], key: &[usize]) -> Table;
// tests/support/workload.rs
pub enum Identity { Default, Full, Index }      // for `Workload::half_full` and `full`
// tests/support/harness.rs: at a checkpoint, slip-stream may be stopped and its mirrors compared
pub fn compare_mirrors(&mut self) -> Result<usize, Failure>;    // Failure::MirrorDiffers { table, .. }
```

Rules:
- **S9 goes in every form:** `CheckError::{LargeValues, NeverFull}`, `BeforeFull`, `Unsent`, `NewPrimaryKey`, `Unfit`, `check_large_values`, `large_columns`, `never_full`, `needs_full`, `adoptable_sql`, `others_sql`, and `CatalogColumn::large` with its part of the query. Its number is not used again.
- `check_left_out` no longer asks for large columns: a `FULL` table with a virtual generated column always gets the default identity. All other steps for tables that are `FULL` stay as they are.
- The workload's tables have the default identity. Its updates leave `s` alone half the time, also when they change the key, and 1 text in 10 is stored apart, as today.
- `compare_mirrors` stops slip-stream, compares each mirror with its table by key and column, and starts it again. A difference names the table and the key, as `Differences` does today, and the seed.
- No test sets `REPLICA IDENTITY FULL`, except in `tests/checks.rs` for S10 to S13, in `tests/source.rs` for a changed identity, `mdl_key_full`, `mdl_rekey_full`, `a_full_old_row_fills_in_large_values_for_a_narrower_model`, `s24_full`, and the harness's one run with it. The tests of S9 in `tests/checks.rs` go.

- [ ] **Step 1: Write the failing tests.**
  - `tests/checks.rs`: `large_values_need_no_full`: a table with the default identity, one with an index's, and one with a virtual generated column (from Postgres 18), all with a `text` that a model reads, pass the checks.
  - `tests/stream.rs`: `an_unchanged_large_value_is_filled_from_the_mirror`: the case of `unchanged_large_values_are_filled_from_the_old_row` with the default identity, an update with a new key, and a restart in between. `a_change_to_a_row_the_state_never_had_is_r2`: the publication leaves out inserts, one is made, the publication sends them again, and the row is updated without its large value. The steps are followed as printed.
  - `tests/harness.rs`: `a_failure_names_the_mirror_that_differs`: a row altered in the state file through `State` while slip-stream is stopped.
- [ ] **Step 2:** Compare the mirrors in every run of the harness: at 4 of 20 checkpoints and at the end, with kills and truncates too. Add `a_whole_table_copy_passes_with_full` and `.._with_an_index`, of 5 checkpoints each. Compare them at the end of both kinds of kill test as well.
- [ ] **Step 3:** Run `docker compose run --rm pg18 cargo test --locked --test harness --test checks --test stream`. Expected: FAIL.
- [ ] **Step 4: Implement,** and take `replica identity full` out of the other tests.
- [ ] **Step 5:** Prove that the comparison can fail: skip one `Placed::apply` in a hundred, and see a mirror named. Put it back.
- [ ] **Step 6:** Run the tests on pg14, pg16, and pg18 side by side, the harness with three seeds each (expected: PASS), then fmt, clippy, and the suite.
- [ ] **Step 7: Commit** with "Stop asking for REPLICA IDENTITY FULL".

---

### Task 12: Random histories, killed at every save

**Files:**
- Modify: `src/run/world.rs`
- Create: `src/run/world/histories.rs`

**Interfaces:**
- Produces nothing for later tasks.

The world gets its transactions from a `History` instead of a constant: the first rows of two tables, and transactions with their positions. Today's constant is one. A random one, from a seed:
- Columns `id`, `n`, `big`, and `twin`. `twin` is always `big`, and is never omitted. An update leaves `big` alone half the time, and it is then omitted.
- 12 to 20 transactions of 1 to 6 changes: inserts, updates, deletes, key changes to free and to just freed keys, and one truncate in ten. Ids are from 1 to 12, so that keys are reused often. Half of the transactions come at random moments during step 1, some during step 2 and its second reads, and the rest later.
- One in four is streamed before the reads see it. The reads see it once its position is confirmed, or a moment later, and `read_again` waits for that.
- Three models: `select *`; one with `where n > 25`; and `select id, big, 1 / (case when big = twin then 1 else 0 end) as whole`, which fails on a row that never existed.

- [ ] **Step 1: Write the test** `mirrors_and_copies_match_any_history`. For each seed: a run for every number of steps until it ends by itself, each followed by one without a fuse. After every save from step 3 on, and at the end, each mirror equals its table at the saved position. Live copies equal their models' rows at the destination's position. No model fails, and no run needs a person. A failure prints the seed and the history.
- [ ] **Step 2: Write the test** `a_delete_names_a_row_the_copy_has`: over the same histories, by what the destination held.
- [ ] **Step 3:** Run `cargo test --lib run::world`. Expected: PASS with 200 seeds, or as many as take 5 s in a debug build. Run 20,000 seeds once in a release build, split over several processes.
- [ ] **Step 4:** Prove that it can fail. Break each of these by itself, see a seed fail, and put it back: marks in the first round are taken from the old key's row; a row read again lends its value; the new values are saved before the new end; `read_again` does not wait; a save begins inside a transaction; `at` is the position the pipeline began at.
- [ ] **Step 5:** Run fmt, clippy, and the suite.
- [ ] **Step 6: Commit** with "Check the mirrors against random histories".

---

### Task 13: Missing values with a real Postgres

**Files:**
- Create: `tests/missing.rs`
- Modify: `tests/support/stream.rs` (`HeldReads`), `tests/restart.rs`

**Interfaces:**
- Consumes: `HeldReads`, `commits_wait_for`, `standby_of`, `read_mirror` (Task 11).
- Produces nothing for later tasks.

Each test has a table of 3,000 rows whose `big` is 3,000 characters with storage `external`, holds the reads with `HeldReads`, and changes rows between two of them. It ends with the copy and the mirror equal to the table, and with the line about rows read again, or without it.

- [ ] **Step 1: Write the tests,** each on a primary, and the first three on a standby too (from Postgres 16):
  - `a_row_that_moves_behind_the_reads_is_whole`: after the first read, the last row gets the free key 0.
  - `a_reused_key_keeps_the_rows_apart`: the same, and then a new row gets the last key, with another `big`.
  - `a_row_that_moves_while_it_is_read_again_is_whole`: the second read is held too.
  - `slip_stream_as_the_only_synchronous_standby_gets_past_step_2`: `commits_wait_for("*")`, and the first case. The commit goes through once slip-stream has confirmed it.
  - `another_standby_that_does_not_answer_ends_the_run_and_the_next_goes_on`: `commits_wait_for("nobody")` and an answer limit of 2 s give `RowsUnfinished`. After `commits_wait_no_more`, the next start says `resuming the first copy at`, and ends right.
- [ ] **Step 2: Write the test** `a_start_in_every_step_goes_on_there` in `tests/restart.rs`, for both kinds of destination: runs that are stopped, and runs that are killed, in steps 1, 2, and 3, and between step 3 and going live. Each next start says where it goes on. No table is read again that was read.
- [ ] **Step 3:** Run both binaries on pg14, pg16, pg18, and pg19 side by side. Expected: PASS.
- [ ] **Step 4:** Run fmt, clippy, and the suite.
- [ ] **Step 5: Commit** with "Follow rows whose key changes during the first copy".

---

### Task 14: The guides

**Files:**
- Modify: `docs/postgres-source-setup.md`, `docs/postgres-destination-setup.md`, `docs/first-release.md`
- Check: `example/`

- **Source guide.**
  - Step 4 becomes a short part, "The replica identity": the default is enough, or an index's; `FULL` still works, spares the lookups, needs a primary key, and makes Postgres write more WAL; and how to go back to the default on a table that was set to `FULL` for slip-stream. Its number stays, so the later ones do. Every other mention of `FULL` follows, and so does the limit about a replica identity index, which leans on S9.
  - "The state folder": the file has rows of the tables, takes about twice their size in the columns that models read, and does not shrink. It says what T1 means for a damaged file, and that not every damage is noticed.
  - "The change file": the copied rows are as of one position, and every transaction after it follows. A `delete` names a row that the file has, but for one whose filter could not be computed.
  - "While the first copy runs" and "When a row cannot be computed" follow the four steps.
- **Destination guide.** The log lines in step 7, how long the first copy hides the copies, and "After an upgrade": T3 with its steps.
- **`first-release.md`.** The paragraph "Known limit until slice 2.1" and the line on a delete of a row the copy never had go. The line on a model stopped by an old version is narrowed to step 4. The spec's "Known limits after this slice" come in as a list of their own.

- [ ] **Step 1:** Edit them. Check every Postgres fact against its current documentation, not from memory.
- [ ] **Step 2:** Follow both guides in a container on a fresh Postgres, once for each destination: run, kill in each step, resume, delete the state folder, follow the printed steps, run again. Expected: the copies equal their SQL.
- [ ] **Step 3: Commit** with "Describe the mirrors in both setup guides".

---

### Task 15: The numbers after, and the final check

**Files:** none, unless a check fails.

- [ ] **Step 1:** Run `tests/lag.rs` five times as in Task 1, with `SLIP_STREAM_LAG_FULL=1` and without it. **The slowest hundredth at the steady load must be no later than in Task 1,** within the spread of its five runs. If it is later, do not tune in silence: bring the numbers to the project owner.
- [ ] **Step 2:** With throwaway programs in your scratch space, against a mirror of 5 million rows of 200 bytes in the container: a save of 1,000, 5,000, and 20,000 changed rows, a start after a kill, and a lookup with the file out of the system's cache (`dd if=state.redb iflag=nocache count=0` drops it). The start must take well under a second.
- [ ] **Step 3:** Repeat the rest of Task 1: the first copy's time, the binary's size, the suite's duration, and the `harness` binary's. If that takes more than about 10 s, ask the project owner to decide on sizes. It took 11 s before this slice.
- [ ] **Step 4:** Go through the spec's "Tests" and "Done when" line by line, and name the test or the command that shows each. Add what is missing.
- [ ] **Step 5:** Run fmt and clippy, then the suite on pg14 to pg19: build once, then the binaries of all versions, at most 6 at a time, then `kill` two at a time. Expected: all pass. Say so if one could not be run.
- [ ] **Step 6:** Report before and after: the lags, a save's time by its size, a cold lookup, the first copy's time, the state file's size, the binary's size, and the suite's duration.
