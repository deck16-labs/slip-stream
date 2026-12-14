# Slice 1.4: Initial Snapshot and Handoff Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A new copy, either a Postgres schema or a change file, is first filled with every row the source table holds, using short reads in key order. It then hands over to the live stream from the slot's position, with nothing missing or doubled. A Postgres copy stays hidden until it is current.

**Architecture:**

- **The engine.** The engine gains a fill phase between opening the destination and starting the source. It reads batches in key order and writes them as upserts. It commits about once a second together with the last key, and stops when a read returns nothing. The source then reports the fill end: the WAL insert position, or the replay position on a standby.
- **Handover.** Streaming starts at `slot_start`. While catching up, a position between transactions that reaches the fill end is flushed at once. The Postgres destination renames its hidden copy at the first flush at or past the fill end.
- **The Postgres source.** It reads rows over a second, ordinary session (`tokio-postgres` with `row_security = off`). The same session watches the slot during the fill and the catch-up (W1, W2, S21). The replication session checks the slot again before `START_REPLICATION` (S20).
- **New contract types.** These live in `src/fill.rs` and carry nothing specific to Postgres.

**Tech Stack:** Rust 1.100 (edition 2024). No new dependencies. Existing: tokio, tokio-postgres 0.7, pgwire-replication 0.5, arrow-array/arrow-schema 60, serde_json. Dev: postgres 0.19, tempfile.

**Spec:** `docs/specs/2026-12-14-slice-1-4-initial-snapshot-design.md`. Read it with this plan. The plan cites its checks (S18–S22, W1, W2, D16, D17, D19, F8) and its section names.

## Global Constraints

- Cargo is not on the agent shell's PATH. Start every shell with `export PATH="$HOME/.cargo/bin:$PATH"`.
- Rust 1.100 stable, edition 2024. No new `[dependencies]` or `[dev-dependencies]`.
- slip-stream still runs no SQL that changes the source.
  - New statements on the source are:
    - `SET idle_session_timeout = 0`, which affects only its own session;
    - the keyset `SELECT`s on the table;
    - `pg_is_in_recovery()`, `pg_current_wal_insert_lsn()`, `pg_current_wal_lsn()`, and `pg_last_wal_replay_lsn()`;
    - `SELECT`s on `pg_replication_slots`, `pg_settings`, `pg_class`, and `pg_roles`.
  - The tests use `pg_replication_slot_advance` as an admin, to stand in for another consumer. slip-stream never calls it.
- At the destination, nothing outside slip-stream's schema changes.
- The layering rule from 1.2 holds, and now covers `src/fill.rs` and `src/engine/` too. These never use `crate::pg`, `tokio_postgres`, `pgwire_replication`, or `source::postgres`:
  - `src/engine.rs`, `src/engine/`
  - `src/fill.rs`, `src/change.rs`
  - `src/source/mod.rs`, `src/dest/mod.rs`
  - `src/dest/jsonl/`

  The jsonl file's messages hold no SQL.
- No secret appears in stdout, stderr, an error message, or `Debug` output. Never format a `tokio_postgres::Config`, a `ReplicationConfig`, or a URL value.
- No message quotes a value read from the table. That covers a fill key's values too, because values are customer data.
- Never call `std::env::set_var`.
- The source's second session ("the reader") pins `OPTIONS` plus `-c row_security=off -c idle_session_timeout=0`. It takes the source's `application_name` and TLS. The source's 30 s connect limit covers opening it.
- Timings:
  - The fill commits when at least 1 s has passed since its last commit (`Timings::fill_flush_every`).
  - Progress lines come every 10 s (`Timings::report_every`).
  - A fill read fetches `BATCH_ROWS` (1024) rows.
  - A read cancelled by recovery is tried 5 times in all, waiting 1, 2, 4, then 8 s between tries.
- `_slip_stream_progress` is format version 2 and the change-file header is version 2. Version 1 is refused with D19 and F8.
- The project owner's rule: every warning and error the person can act on gives the steps to fix it, with the configured names and concrete values filled in. The messages below are exact. Each is pinned by a test.
- Log lines on stderr start with `info: ` or `warning: `. Errors stay `error: `, printed by `main`.
- Each task ends with `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test` passing. When a task adds tests that take more than a second, report the suite's duration and its five slowest tests.
- Commit messages: a short imperative sentence, like the existing history, ending with the Co-Authored-By trailer your session supplies.

## Review Focus

1. **A key whose text sorts differently from its values**, such as `numeric` with 2, 9.5, 10, and 100. Each keyset literal must be compared as the column's type, never as text, or the fill skips rows. Test: `a_numeric_key_is_read_in_numeric_order` (Task 2).
2. **Text key values that need escaping**: a two-column text key whose values hold a quote, a backslash, and non-ASCII. Each batch must resume exactly after the last row, without skipping or repeating one. Test: `text_keys_that_need_escaping_are_read_after_exactly` (Task 2).
3. **Resuming after a key whose row has since been deleted.** The next read continues after that value, and does not fail or start over. Test: `reading_after_a_key_that_no_longer_exists_continues_after_it` (Task 2).
4. **A source role with `idle_session_timeout` shorter than the fill.** The replication session sits idle through the whole fill and the reader sits idle between progress checks, and neither may be cut. Test: `a_role_with_a_short_idle_session_timeout_keeps_both_sessions` (Task 2).
5. **Row-level security on a table the role owns.** Owners bypass it unless `FORCE ROW LEVEL SECURITY` is set, so S19 must not refuse an owner without `FORCE`. Test: `the_owner_of_a_table_with_row_security_is_not_s19_unless_forced` (Task 3).

---

## File Structure

```
src/lib.rs                         + pub mod fill
src/fill.rs                        RowKey, KeyValue, Opened, FillReport, FillStage
src/engine.rs                      stream gains the catch-up; Timings gains fill_flush_every, report_every
src/engine/fill.rs                 the fill phase
src/engine/fake.rs                 (tests) fake source and destination, moved out of engine.rs
src/run.rs                         run_with: open, fill, start, stream
src/source/mod.rs                  Source gains estimated_rows, begin_fill, read_rows, fill_end, check_fill
src/dest/mod.rs                    open returns Opened; + fill_rows, fill_end
src/pg.rs                          + open_session, SessionError, reason (moved from the destination)
src/source/postgres/error.rs       StreamError, moved from mapper.rs, + new variants
src/source/postgres/fill.rs        Reader: the second session; keyset_sql; reads; fill end; conflict retries
src/source/postgres/slot.rs        SlotState, sizes, suggested limit, room levels, W1, W2, S21 causes
src/source/postgres/mapper.rs      typed() split from value(); StreamError moved out
src/source/postgres/checks.rs      estimated rows; S18, S19 (check_readable)
src/source/postgres/mod.rs         idle_session_timeout; the reader; fill methods; S20 in start
src/dest/postgres/connect.rs       open_client wraps pg::open_session
src/dest/postgres/sql.rs           clip, hidden_name, pkey_name; create_sql for version 2
src/dest/postgres/progress.rs      Phase; the version 2 progress row (moved out of mod.rs)
src/dest/postgres/checks.rs        StartOver.hidden; FromEarlierSlice (D19); fnv1a
src/dest/postgres/mod.rs           hidden copy, phases, D16/D17, fill writes, going live
src/dest/jsonl/lines.rs            header v2; fill lines
src/dest/jsonl/recover.rs          fill markers as cut points; Recovery.fill
src/dest/jsonl/mod.rs              F8; fill writes; open returns Opened
tests/support/stream.rs            fill lines in complete_lines and replay; Running::wait_stderr
tests/support/copy.rs              Progress gains phase, rows_copied, fill_end
tests/support/pg.rs                PgServer::standby_of
tests/source.rs                    reads, fill end, the slot during the fill, S20
tests/checks.rs                    S18, S19
tests/stream.rs                    the jsonl fill end to end; F8
tests/dest_apply.rs                phases, fill writes, going live, D19
tests/dest_checks.rs               D16, D17 on the hidden copy; D19
tests/dest_stream.rs               the Postgres fill end to end
tests/kill.rs                      rows and a running writer from the start
tests/standby.rs                   a fill from a standby
docs/postgres-source-setup.md, docs/postgres-destination-setup.md
```

---

### Task 1: The fill's source-neutral types

**Files:**
- Create: `src/fill.rs`
- Modify: `src/lib.rs` (`pub mod fill;`)
- Test: `src/fill.rs`

**Interfaces:**
- Produces (`src/fill.rs`):

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeyValue { Int(i64), Bool(bool), Text(String) }

/// A row's key: its values in key order. Keys are never null.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowKey(pub Vec<KeyValue>);

impl RowKey {
    /// The key of the batch's last row, from the batch's key metadata; `None`
    /// for an empty batch. Panics on a null key value.
    pub fn last_of(batch: &ChangeBatch) -> Option<RowKey>;
    /// A JSON object with one member per key column: numbers, booleans, strings.
    pub fn to_json(&self, names: &[String]) -> serde_json::Value;
    /// Reads `to_json`'s form by name, so member order does not matter
    /// (serde_json and jsonb both reorder). `None` when a name is missing, the
    /// object has other members, or a value is not an i64, a boolean, or a string.
    pub fn from_json(value: &serde_json::Value, names: &[String]) -> Option<RowKey>;
}

/// Where a destination stands, as `open` finds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Opened {
    Filling { after: Option<RowKey>, rows_copied: u64 },
    CatchingUp { fill_end: Position, position: Option<Position> },
    Current { position: Option<Position> },
}
impl Opened { pub fn position(&self) -> Option<Position>; } // None while filling

/// What a source says at the start of a fill and at each progress line,
/// already worded. `status` may be empty.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FillReport { pub status: String, pub warnings: Vec<String> }

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FillStage { Copying { rows_copied: u64 }, CatchingUp }
```

- [ ] **Step 1: Write the failing tests** in `src/fill.rs`:
  - `the_last_rows_key_is_taken_in_key_order`:
    - Columns `(region text, id int8, note text)` with key `[1, 0]`, and rows `("eu", 1, "a")` and `("us", 2, "b")`.
    - `RowKey::last_of` gives `RowKey(vec![Int(2), Text("us")])`.
    - An empty batch gives `None`.
  - `a_key_round_trips_through_json_whatever_the_member_order`:
    - Names `id, name, flag` and key `[Int(i64::MAX), Text("O'Brien \\ é"), Bool(true)]` round-trip.
    - The same object with its members written in another order reads back the same.
    - Each of these gives `None`:
      - `{"id":1}`;
      - the object with an extra member;
      - `"id":1.5`;
      - `"id":null`;
      - `[1]`.
  - `only_a_filling_copy_has_no_position`: `Filling{..}.position() == None`, `CatchingUp{fill_end: 0/200, position: Some(0/150)}.position() == Some(0/150)`, and `Current{position: Some(0/300)}.position() == Some(0/300)`.
- [ ] **Step 2:** Run `cargo test --lib fill::`. Expected: FAIL, because the module does not exist.
- [ ] **Step 3: Implement** the types in `src/fill.rs`.
- [ ] **Step 4:** Run `cargo test --lib fill::`. Expected: PASS. Then fmt, clippy, and the full suite.
- [ ] **Step 5: Commit** with "Add the fill's source-neutral types".

---

### Task 2: The Postgres source reads its table

**Files:**
- Create: `src/source/postgres/error.rs`, `src/source/postgres/fill.rs`
- Modify:
  - `src/pg.rs`
  - `src/dest/postgres/connect.rs` and `src/dest/postgres/checks.rs` (`reason` moves to `pg`)
  - `src/source/postgres/mapper.rs`, `src/source/postgres/checks.rs`, `src/source/postgres/mod.rs`
- Test: `src/source/postgres/fill.rs`, `tests/source.rs`

**Interfaces:**
- Produces (`src/pg.rs`), moved from `dest/postgres/connect.rs` with the same behavior:
  - `pub enum SessionError { CannotConnect(String), LoginRejected(String) }`
  - `pub async fn open_session(conn: &PostgresConn, options: &str) -> Result<tokio_postgres::Client, SessionError>`: TCP with the shared TLS, or a socket folder; logs in; spawns the connection's task.
  - `pub fn reason(error: &tokio_postgres::Error) -> String`, moved from `dest/postgres/checks.rs`. Callers import it from `crate::pg`.
  - The destination's `open_client(conn, at)` becomes `open_session(conn, &format!("{OPTIONS} {DEST_OPTIONS}"))`, mapped to `DestError::CannotConnect` / `LoginRejected`.
- Produces (`error.rs`): `StreamError`, moved unchanged from `mapper.rs`, plus:
  - `Read { at: String, reason: String }`: `"a read of the table from {at} failed: {reason}"`
  - `Check(CheckError)`: displays the check's own message.
- Produces (`mapper.rs`): `pub(super) fn typed(text: &str, kind: ValueKind) -> Result<ValueRef<'_>, &'static str>`. It holds `value`'s text rules (`value` now calls it). The error is what the text should have been, such as `"a 64-bit integer"`.
- Produces (`checks.rs`): `TableInfo.estimated_rows: Option<u64>`, from `c.reltuples` added to `check_table`'s first query. It is `None` when negative (never analyzed), otherwise rounded.
- Produces (`source/postgres/fill.rs`):

```rust
pub const READER_OPTIONS: &str = "-c row_security=off -c idle_session_timeout=0";
pub fn keyset_sql(table: &TableName, columns: &[ColumnSpec], key: &[usize],
                  after: Option<&RowKey>, limit: usize) -> String;
pub struct Reader { /* client, at: Endpoint, user: String, shape: TableShape */ }
impl Reader {
    pub async fn open(conn: &PostgresConn, shape: &TableShape) -> Result<Reader, CheckError>;
    pub async fn read(&self, after: Option<&RowKey>, limit: usize) -> Result<Option<ChangeBatch>, StreamError>;
    pub async fn fill_end(&self) -> Result<Position, StreamError>;
}
```

- Produces (`PostgresSource`, inherent methods):
  - `pub fn estimated_rows(&self) -> Option<u64>`
  - `pub async fn read_rows(&mut self, after: Option<&RowKey>) -> Result<Option<ChangeBatch>, StreamError>`, which is `read_rows_up_to(after, BATCH_ROWS)`
  - `pub async fn read_rows_up_to(&mut self, after: Option<&RowKey>, limit: usize) -> Result<Option<ChangeBatch>, StreamError>`
  - `pub async fn fill_end(&mut self) -> Result<Position, StreamError>`

Rules:
- **`keyset_sql`:**
  - The SQL is `SELECT <columns> FROM ONLY <table.sql()> [WHERE ...] ORDER BY <key columns> LIMIT <n>`. The columns are the shape's columns in table order, and the key columns are in key order. Every identifier goes through `quote_ident`.
  - With one key column, the condition is `k > v`; with more, it is `(k1, k2) > (v1, v2)`.
  - Every value is a quoted literal that Postgres resolves to the column's type: `'42'`, `'true'`, and text through `checks::sql_literal`.
- **`Reader::open`:** calls `open_session(conn, &format!("{OPTIONS} {READER_OPTIONS}"))`. `CannotConnect` maps to S1 and `LoginRejected` to S2, both with the source's endpoint.
- **`Reader::read`:**
  - It runs the keyset query with `simple_query`.
  - It builds one batch with `ChangeBatchBuilder::new(&shape.columns, &shape.key)`, with every row an `Op::Upsert`. NULL becomes `ValueRef::Null`, and text goes through `typed`.
  - A value that is not of its kind gives `Read { reason: "the value of column {c} of {table} is not {what}" }`.
  - A server error gives `Read { reason: pg::reason(&e) }`.
  - No rows gives `None`.
- **`Reader::fill_end`:** runs `select (case when pg_catalog.pg_is_in_recovery() then pg_catalog.pg_last_wal_replay_lsn() else pg_catalog.pg_current_wal_insert_lsn() end)::text`. If the answer is NULL, it gives `Read { reason: "the server gave no WAL position" }`.
- **`connect_and_check`:**
  - Right after `check_version`, it runs `SET idle_session_timeout = 0` on the replication session. Postgres 14 or later is assured by then. A failure is `CheckError::Query { purpose: SERVER, .. }`.
  - After every check, it opens the reader and keeps it in a `reader` field.

- [ ] **Step 1: Write the failing tests.**
  - Unit tests in `source/postgres/fill.rs`, under `keyset_reads_are_built_as_specified`:
    - One key column, no `after`:

      ```rust
      assert_eq!(keyset_sql(&orders, &cols(&["id", "note"]), &[0], None, 1024),
          "SELECT id, note FROM ONLY public.orders ORDER BY id LIMIT 1024");
      ```

    - Two key columns. The table is `TableName { schema: "app", name: "Order Lines" }` with columns `Region`, `select`, and `note`. The key is `[1, 0]` and `after` is `[Int(7), Text("O'Brien\\x")]`:

      ```rust
      "SELECT \"Region\", \"select\", note FROM ONLY app.\"Order Lines\" WHERE (\"select\", \"Region\") > ('7', E'O''Brien\\\\x') ORDER BY \"select\", \"Region\" LIMIT 2"
      ```

  - Library tests in `tests/source.rs`. Each creates its own table, publication, and slot on the shared server, then calls `connect`.
    - `the_rows_are_read_in_key_order_in_short_batches`:
      - Table `(id bigint pk, note text, n int, flag boolean)`, with ids 3, 1, 5, 2, 4 inserted in that order.
      - `read_rows_up_to(None, 2)` shows `["upsert 1 \"a\" 10 true", "upsert 2 ...", ...]` through `show_rows`, ids 1 and 2.
      - Reading after each last key gives ids [3, 4], then [5], then `None`.
      - Every batch has `columns() == ["id","note","n","flag"]` and `key() == [0]`.
    - `a_numeric_key_is_read_in_numeric_order`: keys `2, 100, 9.5, 10` in batches of 2 give `["2","9.5"]`, then `["10","100"]`, then `None`.
    - `text_keys_that_need_escaping_are_read_after_exactly`:
      - Key `(region text, name text)`, with every row in region `eu` and names `a'b`, `c\d`, `é`, `plain`, plus one row in region `us`.
      - Batches of 1 give all five rows, each once, in byte order.
    - `reading_after_a_key_that_no_longer_exists_continues_after_it`: ids 1 to 5, read in batches of 2. After deleting ids 2 and 3 at the source, reading after key 2 gives `[4, 5]`.
    - `rows_of_inheriting_tables_are_left_out`: `create table <child> () inherits (<parent>)`, with rows in both. Reading gives only the parent's own rows.
    - `a_generated_column_the_publication_leaves_out_is_not_read`: the table has `total int generated always as (n * 2) stored`. The batch's `column_specs()` equal `source.shape().columns` and leave out `total`.
    - `rows_read_carry_the_same_text_as_the_stream`:
      - The table has one column per type in `tests/dest_stream.rs`'s `built_in_types_keep_their_type_and_values`.
      - Insert one row after the slot exists, then `connect`.
      - Batch A is `read_rows(None)`. Then `start(None)`, and batch B is the insert, read with `transaction`'s pattern.
      - Assert `show_rows(A) == show_rows(B)` and that the `column_specs()` are equal.
    - `the_fill_end_is_at_or_past_every_commit_a_read_saw`:
      - Insert a row, then read `pg_current_wal_insert_lsn()` as `before`, then `read_rows(None)`.
      - Read `fill_end()`, then `pg_current_wal_insert_lsn()` as `after`.
      - Assert `before <= end && end <= after`.
    - `a_role_with_a_short_idle_session_timeout_keeps_both_sessions`:
      - Role `fill_idle`: `LOGIN REPLICATION PASSWORD '<PG_PASSWORD>'`, granted `SELECT` on the table, with `ALTER ROLE fill_idle SET idle_session_timeout = '300ms'`.
      - In the fixture, `user = "postgres"` becomes `user = "fill_idle"`.
      - After `connect`, sleep 1 s. Then `read_rows(None)` is `Ok` and `start(None)` is `Ok`.
- [ ] **Step 2:** Run `cargo test --lib source::postgres::fill` and `cargo test --test source`. Expected: FAIL, because the items are not defined.
- [ ] **Step 3: Implement** in this order:
  1. Move `open_session` and `reason` to `pg`, and `StreamError` to `error.rs`. Run the full suite: it must pass unchanged.
  2. `typed` and `estimated_rows`.
  3. `keyset_sql` and `Reader`.
  4. `SET idle_session_timeout = 0`, the reader in `connect_and_check`, and the inherent methods.
- [ ] **Step 4:** Run the tests from Step 2 (expected: PASS), then fmt, clippy, and the full suite. Report the suite's duration and its five slowest tests.
- [ ] **Step 5: Commit** with "Read the source table in key order over a second session".

---

### Task 3: The table must be readable in full, and reads cancelled on a standby are retried

**Files:**
- Modify: `src/source/postgres/checks.rs`, `src/source/postgres/mod.rs`, `src/source/postgres/fill.rs`, `src/source/postgres/error.rs`
- Test: the same files' unit tests, and `tests/checks.rs`

**Interfaces:**
- Produces (`checks.rs`):
  - `CheckError::CannotRead { table: TableName, user: String, usage: bool, select: bool }` (S18). `usage` and `select` say which privilege is missing.
  - `CheckError::RowSecurity { table: TableName, user: String }` (S19).
  - `pub async fn check_readable(client: &mut ReplicationClient, table: &TableInfo, user: &str) -> Result<(), CheckError>`. `connect_and_check` calls it after `check_slot` and before opening the reader.
    - S18 query: `select pg_catalog.has_schema_privilege(<schema literal>, 'USAGE'), pg_catalog.has_table_privilege(<oid>::oid, 'SELECT')`
    - S19 query: `select c.relrowsecurity and not r.rolsuper and not r.rolbypassrls and (c.relforcerowsecurity or not pg_catalog.pg_has_role(c.relowner, 'USAGE')) from pg_catalog.pg_class c, pg_catalog.pg_roles r where c.oid = <oid> and r.rolname = current_user`
- Produces (`error.rs`): `RecoveryConflicts { at: String, tries: usize }` (S22).
- Produces (`source/postgres/fill.rs`):

```rust
pub const CONFLICT_WAITS: [Duration; 4] = [1 s, 2 s, 4 s, 8 s];
/// SQLSTATE 40001 or 40P01 with "conflict with recovery" in the message.
pub fn is_recovery_conflict(code: &str, message: &str) -> bool;
pub enum Retried<E> { Failed(E), Conflicts(usize) }
/// Calls `read` until it succeeds, fails another way, or has been cancelled
/// `waits.len() + 1` times; waits `waits[i]` after the (i+1)th cancellation.
pub async fn retry_conflicts<T, E, Fut>(waits: &[Duration], is_conflict: impl Fn(&E) -> bool,
    read: impl FnMut() -> Fut) -> Result<T, Retried<E>> where Fut: Future<Output = Result<T, E>>;
```

- `Reader::read` runs its query through `retry_conflicts(&CONFLICT_WAITS, ..)`. `Conflicts(n)` becomes `RecoveryConflicts { at, tries: n }`. A 42501 error whose message contains `row-level security` becomes `StreamError::Check(CheckError::RowSecurity { .. })`.

Messages (exact). The table name in the text is as configured, `{sql}` is `table.sql()`, and `{u}` is `quote_ident(user)`.

- S18:

  ```
  role {user} cannot read {table}, and slip-stream copies the table's rows before it streams changes: it lacks {what}
  ```

  - `{what}` is one of:
    - `USAGE on schema {schema} and SELECT on the table`
    - `USAGE on schema {schema}`
    - `SELECT on the table`
  - The message then has one line per missing grant:
    - `\n  GRANT USAGE ON SCHEMA {quote_ident(schema)} TO {u};`
    - `\n  GRANT SELECT ON TABLE {sql} TO {u};`
- S19:

  ```
  {table} has row-level security that applies to role {user}, so copying its rows would miss the rows its policies hide. A superuser can let the role bypass it:\n  ALTER ROLE {u} BYPASSRLS;\n  Managed Postgres services grant this their own way: see docs/postgres-source-setup.md
  ```

- S22:

  ```
  the standby {at} cancelled a read of the table {tries} times in a row, because the read held up WAL replay. On the standby, let it hold replay back for queries:\n  ALTER SYSTEM SET hot_standby_feedback = on;\n  SELECT pg_reload_conf();\n  or let replay wait longer before it cancels them:\n  ALTER SYSTEM SET max_standby_streaming_delay = '5min';\n  SELECT pg_reload_conf();\n  Managed Postgres services set these in their parameter settings. The next start resumes the copy.
  ```

- [ ] **Step 1: Write the failing tests.**
  - Unit tests:
    - `every_message_reads_as_specified` in `checks.rs` gains:
      - S18 for `public.orders` and user `replicator`, in three cases: both privileges missing, only USAGE missing (schema `app`), and only SELECT missing.
      - S19.
    - `error.rs` gets `s22_reads_as_specified`.
    - In `source/postgres/fill.rs`:
      - `recovery_conflicts_are_told_from_other_errors`:
        - `("40001", "canceling statement due to conflict with recovery")` → true
        - `("40P01", "canceling statement due to conflict with recovery")` → true
        - `("40001", "could not serialize access due to concurrent update")` → false
        - `("57014", "canceling statement due to statement timeout")` → false
      - `a_read_cancelled_by_recovery_is_retried_then_stops_after_five_tries`, under `#[tokio::test(start_paused = true)]` with a closure that counts calls:
        - Two conflicts, then `Ok(7)`: `Ok(7)` after 3 calls and 3 s.
        - Conflicts every time: `Err(Conflicts(5))` after 5 calls and 15 s.
        - Another error: `Err(Failed(_))` after 1 call and 0 s.
  - Binary tests in `tests/checks.rs`. Each creates its own role with `LOGIN REPLICATION PASSWORD '<PG_PASSWORD>'` and switches the fixture's `user`.
    - `a_role_that_cannot_read_the_table_is_s18`:
      - The table is in schema `s18`, with no grants.
      - The run exits 1 with S18 for both privileges.
      - After `GRANT USAGE`, it exits 1 with S18 for SELECT only.
    - `row_security_on_the_table_is_s19`:
      - Role `s19_rep` has SELECT, and the table has `enable row level security`. The run exits 1 with S19, exactly.
      - After `alter role s19_rep bypassrls`, stderr reaches `info: source checks passed`; then stop the run.
    - `the_owner_of_a_table_with_row_security_is_not_s19_unless_forced`:
      - Role `s19_owner` owns the table, which has RLS enabled. The checks pass.
      - After `alter table ... force row level security`, the run exits 1 with S19.
    - `s18_comes_after_the_slot_checks`: a role without SELECT and a missing slot gives S14, not S18.
- [ ] **Step 2:** Run the new tests. Expected: FAIL.
- [ ] **Step 3: Implement** the checks, the retries, and the mappings.
- [ ] **Step 4:** Run the new tests (expected: PASS), then fmt, clippy, and the full suite.
- [ ] **Step 5: Commit** with "Check that the source table can be read in full, and retry reads that replay cancels".

---

### Task 4: Watching the slot during the fill

**Files:**
- Create: `src/source/postgres/slot.rs`
- Modify: `src/source/postgres/error.rs`, `src/source/postgres/fill.rs`, `src/source/postgres/mod.rs`
- Test: `slot.rs` unit tests, `error.rs` unit tests, `tests/source.rs`

**Interfaces:**
- Produces (`slot.rs`):

```rust
pub const MB: u64 = 1 << 20;
pub const GB: u64 = 1 << 30;
/// Below 1 GB: whole MB, rounded ("0 MB", "512 MB"); from 1 GB: "{:.1} GB".
pub fn size(bytes: u64) -> String;
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotState {
    pub wal_status: Option<String>,
    pub safe_wal_size: Option<i64>,
    pub held: Option<u64>,
    /// invalidation_reason (17+), or "rows_removed" when `conflicting` (16).
    pub reason: Option<String>,
    /// max_slot_wal_keep_size in MB; -1 is no limit.
    pub limit_mb: i64,
    /// idle_replication_slot_timeout as current_setting shows it, when not 0 (18+).
    pub idle_timeout: Option<String>,
}
impl SlotState { pub fn lost(&self) -> bool; } // wal_status 'lost', or a reason
pub fn share(stage: FillStage, estimate: Option<u64>) -> Option<f64>;
pub fn suggested_limit_gb(held: u64, limit_mb: i64, share: Option<f64>) -> u64;
/// 0; 1 below a quarter of `start_room`; 2 below a tenth, or wal_status unreserved.
pub fn room_level(start_room: Option<i64>, state: &SlotState) -> u8;
pub fn progress_text(stage: FillStage, estimate: Option<u64>, past: bool) -> String;
pub fn fill_start_status(state: &SlotState) -> String;
pub fn status(state: &SlotState) -> String;
pub fn low_room_warning(slot: &str, state: &SlotState, start_room: Option<i64>,
                        stage: FillStage, estimate: Option<u64>) -> String;          // W1
pub fn idle_timeout_warning(slot: &str, timeout: &str, estimate: Option<u64>) -> String; // W2
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SlotLoss {
    WalRemoved { held: u64, limit_mb: i64, suggested_gb: u64 },
    IdleTimeout { timeout: String },
    Other { reason: String },
}
pub fn loss(state: &SlotState, last_held: u64, share: Option<f64>) -> SlotLoss;
pub fn start_over_steps(slot: &str) -> String;
```

- Produces (`error.rs`):
  - `SlotMoved { slot: String, startup: Position, now: Position }` (S20)
  - `SlotLost { slot: String, loss: SlotLoss, progress: String }` (S21)
- Produces (`source/postgres/fill.rs`): `Reader::slot_state(&self, slot: &str, version_num: u32) -> Result<Option<SlotState>, StreamError>`. `None` means the slot is gone, which callers report as `StreamError::Check(CheckError::NoSlot { slot })`. The query uses `query_opt` with typed columns:

```sql
select s.wal_status, s.safe_wal_size,
       pg_catalog.pg_wal_lsn_diff(case when pg_catalog.pg_is_in_recovery()
         then pg_catalog.pg_last_wal_replay_lsn() else pg_catalog.pg_current_wal_lsn() end,
         s.restart_lsn)::bigint,
       <reason>,
       (select setting::bigint from pg_catalog.pg_settings where name = 'max_slot_wal_keep_size'),
       <idle>
from pg_catalog.pg_replication_slots s where s.slot_name = $1
```

  - `<reason>` is `s.invalidation_reason` on 17 and later, `case when s.conflicting then 'rows_removed' end` on 16, and `null::text` before that.
  - `<idle>` is `nullif(current_setting('idle_replication_slot_timeout'), '0')` on 18 and later, and `null::text` before that.
- Produces (`PostgresSource`, inherent methods). These keep `watch: Watch { start_room: Option<i64>, warned: u8, last_held: u64 }`, and the source now also keeps `version_num` and `database`.
  - `pub async fn begin_fill(&mut self) -> Result<FillReport, StreamError>`:
    - Reads the slot. A lost slot gives `SlotLost`.
    - Sets `start_room` from `safe_wal_size`, and `warned` to 0.
    - `status` is `fill_start_status`.
    - Warnings: W2 when `idle_timeout` is set, and W1 when the slot is already unreserved.
  - `pub async fn check_fill(&mut self, stage: FillStage) -> Result<FillReport, StreamError>`:
    - Reads the slot. A lost slot gives `SlotLost` with `loss(state, watch.last_held, share(..))` and `progress_text(stage, estimate, true)`.
    - Sets `start_room` if it is still unset, which happens when catching up after a restart.
    - W1 when `room_level` is above `warned`, which is then raised.
    - `status` is `status(state)`, and `last_held` is updated.
  - `Source::start`: before `client.start()`, runs `check_slot(&mut self.client, &self.slot, &self.database, self.version_num)`. Its error becomes `StreamError::Check`. When it gives a position past `identity.confirmed`, the result is `SlotMoved`.

`suggested_limit_gb`:
- `limit = max(limit_mb, 0) × MB`.
- `wanted = 2 × held ÷ s` when `share` is `Some(s)` with `s > 0`; otherwise `4 × limit`.
- The result is `ceil(max(wanted, limit + GB) ÷ GB)`.

`share`:
- `CatchingUp` gives `Some(1.0)`.
- `Copying { rows_copied: n }` with estimate `Some(m)`, where `m > 0` and `n > 0`, gives `Some(min(n ÷ m, 1.0))`.
- Otherwise `None`.

Texts (exact). `{held}`, `{room}`, `{limit}`, and `{start}` go through `size`, `{g}` is `suggested_limit_gb`, and `room = max(safe_wal_size, 0)`.

- `progress_text`, with past and present forms:
  - `slip-stream {had|has} copied {n} of about {m} rows`
  - `slip-stream {had|has} copied {n} rows` when there is no estimate
  - `slip-stream {had|has} copied every row and {was|is} catching up`
- `fill_start_status`:
  - With a limit:

    ```
    the slot holds {held} of WAL and can hold {room} more before the source invalidates it; the copy and the catch-up must finish before then. To raise the limit without a restart: ALTER SYSTEM SET max_slot_wal_keep_size = '<size>'; SELECT pg_reload_conf();
    ```

  - Without one:

    ```
    the slot holds {held} of WAL; max_slot_wal_keep_size is -1, so the source keeps the slot's WAL on its disk until the catch-up passes it, and its free disk space is the limit
    ```

- `status`: `the slot holds {held} of WAL and can hold {room} more`, or, without a limit, `the slot holds {held} of WAL`.
- W1:

  ```
  replication slot {slot} {state}; it holds {held}. {progress, present}. Raise max_slot_wal_keep_size to about {g} GB (an estimate) so the copy and the catch-up can finish:\n  ALTER SYSTEM SET max_slot_wal_keep_size = '{g}GB';\n  SELECT pg_reload_conf();\n  Managed Postgres services set it in their parameter settings. slip-stream keeps going and needs no restart.
  ```

  `{state}` is one of:
  - when unreserved: `is past max_slot_wal_keep_size ({limit}), and the source removes the WAL it needs at the next checkpoint (wal_status is unreserved)`
  - otherwise: `can hold only {room} more WAL before the source invalidates it, down from {start} when slip-stream first checked it`
- W2:

  ```
  idle_replication_slot_timeout is {timeout} on the source, and nothing reads replication slot {slot} until slip-stream has copied the table ({about m rows | its row count is unknown}). If the copy takes longer than that, a checkpoint invalidates the slot and the copy must start over. Turn the timeout off, or raise it above how long the copy will take:\n  ALTER SYSTEM SET idle_replication_slot_timeout = 0;\n  SELECT pg_reload_conf();\n  Managed Postgres services set it in their parameter settings. slip-stream keeps going and needs no restart.
  ```

- `start_over_steps`, where `{lit}` is `sql_literal(slot)`:

  ```
  \n  To start over, recreate the slot on the source:\n    SELECT pg_drop_replication_slot({lit});\n    SELECT pg_create_logical_replication_slot({lit}, 'pgoutput');\n  and start the destination over too: drop the copy and slip-stream's tables in a postgres destination's schema (docs/postgres-destination-setup.md, "Starting over"), or start a new file for a jsonl destination.
  ```

- S20:

  ```
  replication slot {slot} moved from {startup} to {now} while slip-stream was copying the table: another program is reading from it. A slot cannot be shared, and the changes in between are lost to slip-stream.{start_over_steps}
  ```

- S21, where `{progress}` is the past form:
  - `WalRemoved`:

    ```
    replication slot {slot} was invalidated: it held more WAL than max_slot_wal_keep_size ({limit}) allows, {held} when last checked. {progress}. Raise the limit before starting over; about {g} GB should cover the copy and the catch-up (an estimate):\n  ALTER SYSTEM SET max_slot_wal_keep_size = '{g}GB';\n  SELECT pg_reload_conf();\n  Managed Postgres services set it in their parameter settings.{start_over_steps}
    ```

  - `IdleTimeout`:

    ```
    replication slot {slot} was invalidated: it was idle for longer than idle_replication_slot_timeout ({timeout}), and nothing reads it while slip-stream copies the table. {progress}. Turn the timeout off before starting over:\n  ALTER SYSTEM SET idle_replication_slot_timeout = 0;\n  SELECT pg_reload_conf();\n  Managed Postgres services set it in their parameter settings.{start_over_steps}
    ```

  - `Other`:

    ```
    replication slot {slot} was invalidated; Postgres gives the reason {reason}. {progress}.{start_over_steps}
    ```

`loss` picks the cause:
- `WalRemoved` for reason `wal_removed`, or for a lost slot with no reason.
- `IdleTimeout` for `idle_timeout`, with the timeout from `idle_timeout` or `"its set value"`.
- `Other` for anything else.

- [ ] **Step 1: Write the failing tests.**
  - Unit tests in `slot.rs`:
    - `sizes_read_as_postgres_writes_them`: `0` → `"0 MB"`, `1_572_864` → `"2 MB"`, `512 × MB` → `"512 MB"`, `GB` → `"1.0 GB"`, `3 × GB / 2` → `"1.5 GB"`, `12 × GB` → `"12.0 GB"`.
    - `the_suggested_limit_errs_high`:
      - `(3 GB, 10240, Some(0.25))` → 24
      - `(1 GB, 10240, Some(1.0))` → 11
      - `(1 GB, 10240, None)` → 40
      - `(3 GB / 2, 4096, Some(0.4))` → 8
      - `(0, 64, Some(0.5))` → 2
    - `the_share_copied_comes_from_the_estimate`:
      - `Copying{500}` with estimate 2000 → 0.25
      - `Copying{3000}` with estimate 2000 → 1.0
      - `Copying{0}` → `None`
      - No estimate → `None`
      - An estimate of 0 → `None`
      - `CatchingUp` → 1.0
    - `the_room_level_rises_at_a_quarter_and_a_tenth`:
      - With start 1000: room 300 → 0, 249 → 1, 99 → 2.
      - Unreserved → 2.
      - With no start, only unreserved counts.
      - With `safe_wal_size` `None` → 0.
    - `the_cause_of_a_lost_slot_picks_its_steps`: covers `wal_removed`, `idle_timeout`, `rows_removed`, and a pre-17 lost slot with no reason.
    - `every_slot_text_reads_as_specified`:
      - W1 in both of its states.
      - W2 with and without an estimate.
      - Both `fill_start_status` forms and both `status` forms.
      - `start_over_steps("slip_stream_app")`.
  - Unit test in `error.rs`, `s20_and_s21_read_as_specified`: S20, and S21 for each of the three causes.
  - Library tests in `tests/source.rs`:
    - `the_fill_reports_the_slots_room_and_warns_as_it_shrinks`. This one runs on its own server, because the settings are server-wide.
      - `PgServer::start(&["--wal-segsize=1"], &[("max_slot_wal_keep_size", "64MB")])`, with a table, publication, and slot, then `connect`.
      - On 18 and later, first run `ALTER SYSTEM SET idle_replication_slot_timeout = '1d'; SELECT pg_reload_conf()`.
      - `begin_fill()`: `status` contains `can hold`. Its warnings are empty before 18; on 18 and later they are exactly the W2 text.
      - Then generate WAL as `invalidated_slot_is_s17` does (insert, `pg_switch_wal()`, `checkpoint`), polling `safe_wal_size`:
        - Once below a quarter of the start, `check_fill(Copying{rows_copied: 1})` gives one W1 warning starting `replication slot fill_room can hold only`.
        - A second call gives none.
        - Once below a tenth, one more.
        - Once `wal_status` is `lost`, `check_fill` is `Err(SlotLost { loss: WalRemoved { .. }, .. })`, and the message contains `ALTER SYSTEM SET max_slot_wal_keep_size`.
    - `without_a_limit_the_fill_says_the_disk_is_the_limit`: on the shared server, `begin_fill().status` contains `max_slot_wal_keep_size is -1`.
    - `a_slot_another_consumer_moved_is_s20`:
      - Shared server. After `connect`, insert a row, then run `select pg_replication_slot_advance('<slot>', pg_current_wal_lsn())` as admin.
      - `start(None)` is `Err(SlotMoved { startup, now, .. })` with `now > startup`, and its text contains `moved from`.
- [ ] **Step 2:** Run them. Expected: FAIL.
- [ ] **Step 3: Implement** `slot.rs`, `slot_state`, `begin_fill`, `check_fill`, and the check in `start`.
- [ ] **Step 4:** Run the tests (expected: PASS), then fmt, clippy, and the full suite. Report the suite's duration and its five slowest tests.
- [ ] **Step 5: Commit** with "Watch the slot's WAL during the fill, and check the slot again before streaming".

---

### Task 5: The fill in the contracts, the engine, and the run

**Files:**
- Create: `src/engine/fill.rs`, `src/engine/fake.rs` (`#[cfg(test)]`)
- Modify:
  - `src/source/mod.rs`, `src/dest/mod.rs`, `src/engine.rs`, `src/run.rs`
  - `src/source/postgres/mod.rs`
  - `src/dest/jsonl/mod.rs` and `src/dest/postgres/mod.rs` (signatures only)
- Test: `src/engine.rs`, `src/engine/fill.rs`, `src/run.rs`

**Interfaces:**
- Consumes: Task 1's types, and Tasks 2–4's inherent `PostgresSource` methods.
- Produces (`Source`, new methods):

```rust
fn estimated_rows(&self) -> Option<u64>;
fn begin_fill(&mut self) -> impl Future<Output = Result<FillReport, Self::Error>> + Send;
/// Up to BATCH_ROWS rows after `after`, or from the start, in key order: one
/// batch of upserts with `shape()`'s columns and hints; `None` when none are
/// left. Each call is its own short read. The engine drops it only to stop.
fn read_rows(&mut self, after: Option<&RowKey>)
    -> impl Future<Output = Result<Option<ChangeBatch>, Self::Error>> + Send;
/// At or past the commit of every change an earlier read could have seen.
fn fill_end(&mut self) -> impl Future<Output = Result<Position, Self::Error>> + Send;
/// At each progress line of the fill and the catch-up; an error stops the run.
fn check_fill(&mut self, stage: FillStage) -> impl Future<Output = Result<FillReport, Self::Error>> + Send;
```

  `start`'s doc gains: "Fails if the source can no longer stream from where it was asked to, as when another consumer moved its slot."
- Produces (`Destination`):

```rust
fn open(&mut self, identity: &StreamIdentity, table: &TableShape)
    -> impl Future<Output = Result<Opened, Self::Error>> + Send;
/// During the fill: upserts, and `after`, the key of the batch's last row. A
/// flush makes them durable together.
fn fill_rows(&mut self, batch: &ChangeBatch, after: &RowKey) -> impl Future<Output = Result<(), Self::Error>> + Send;
/// Records the fill end durably, after what `fill_rows` sent.
fn fill_end(&mut self, end: Position) -> impl Future<Output = Result<(), Self::Error>> + Send;
```

  `flush`'s doc becomes: "Only between transactions, or during the fill."
- Produces (`engine.rs`):
  - `Timings` gains `fill_flush_every` (1 s) and `report_every` (10 s).
  - `pub async fn stream<S, D>(source, dest, resume: Position, fill_end: Option<Position>, timings, stop)`: the new parameter is `fill_end`.
  - `mod fill; pub use fill::fill;`
- Produces (`engine/fill.rs`):

```rust
/// Copies the source's rows into `dest`, resuming after `after`, until a read
/// returns none (then records and returns the fill end) or `stop` resolves
/// (then flushes and returns None). Confirms nothing.
pub async fn fill<S: Source, D: Destination>(source: &mut S, dest: &mut D,
    after: Option<RowKey>, rows_copied: u64, timings: Timings,
    stop: Pin<&mut impl Future<Output = ()>>,
) -> Result<Option<Position>, EngineError<S::Error, D::Error>>;
```

The fill:
1. `begin_fill`, then log the start line, `info: {status}` (when the status is not empty), and `warning: {w}` for each warning.
2. Loop with a biased `select!`:
   - `stop`: `flush(false)`, log the stop line, return `Ok(None)`.
   - `read_rows(after)` gives `Some(batch)`:
     - Take `key = RowKey::last_of`, call `fill_rows(&batch, &key)`, and add the rows to the count.
     - Call `flush(false)` when at least `fill_flush_every` has passed since the last flush.
     - When at least `report_every` has passed since the last report: `check_fill(Copying{rows_copied})`, then log the progress line and its warnings.
   - `read_rows(after)` gives `None`: `flush(false)`, then `fill_end()`, then `dest.fill_end(end)`. Log the end line and return `Ok(Some(end))`.

Catch-up in `stream`, when `fill_end` is `Some(end)`:
1. At the start, if `end <= resume`: `dest.progress(resume)`, then a confirming flush.
2. While `durable < end`, a `Progress` between transactions whose position is at or past `end` and past `last_marker` is written with `dest.progress` and flushed at once (`flush_due`). It does not wait for the quiet period.
3. While `durable < end`: every `report_every`, `check_fill(FillStage::CatchingUp)`. An error is `EngineError::Source`. Log the catch-up line and the warnings.
4. Once `durable >= end`, rules 2 and 3 stop.

Log lines (exact):
- `info: copying the rows of {table} first: about {m} rows`, or `info: copying the rows of {table} first: its row count is unknown until it is analyzed`
- `info: copied {n} of about {m} rows, {rate} rows a second; {status}`, or `info: copied {n} rows, {rate} rows a second; {status}`. Leave out `; {status}` when the status is empty. The rate is the rows copied this run ÷ the seconds since the fill started, as a whole number.
- `info: copied {n} rows in {s:.1} s; the fill ended at {end}`
- `info: stopped during the fill after {n} rows; the next start resumes it`
- `info: catching up: at {last_marker} of the fill end {end}; {status}`

`run_with`:
1. `open`, then log what it found:
   - `Filling { after: None }`: `info: starting at the source's confirmed position {confirmed}` (as now)
   - `Filling { after: Some }`: `info: resuming the fill after {rows_copied} rows`
   - `CatchingUp`: `info: resuming after {position or confirmed}; catching up to the fill end {fill_end}`
   - `Current { Some(p) }`: `info: resuming after {p}`
   - `Current { None }`: the starting line
2. If filling, `engine::fill(.., stop.as_mut())`. If it gives `None`, return `Ok(())`.
3. `start(opened.position())`. A stop while starting ends the run, as now.
4. `stream(.., resume, fill_end, ..)`, with `fill_end` taken from the fill or from `CatchingUp`, and `None` for `Current`.

In this task:
- `PostgresSource`'s trait methods call the inherent ones as `PostgresSource::read_rows(self, after)`.
- `JsonlFile` and `PostgresDest`: `open` returns `Opened::Current { position }` with the position it returned before. A new file or copy gives `Current { position: None }`, so nothing fills yet, as in 1.3.
- Their `fill_rows` and `fill_end` are `unreachable!("open reports no fill until slice 1.4, Task 6 or 7")`. Tasks 6 and 7 replace them.

- [ ] **Step 1: Move the fakes.**
  - Move `Recorder`, `Call`, `Step`, `FakeSource`, `FakeDest`, `FakeError`, and the script helpers from `engine.rs`'s tests into `engine/fake.rs` as `pub(super)` items. Keep the existing tests passing.
  - Extend `FakeSource`:
    - `reads: VecDeque<ReadStep>`, where `ReadStep` is `Rows(Vec<i64>)` or `Wait(Duration)`. Once the queue is empty, the read is `None`.
    - `checks: VecDeque<Result<FillReport, FakeError>>`. When it is empty, the check is `Ok(Default)`.
    - `fill_end: Position` and `estimate: Option<u64>`.
  - New `Call` values: `BeginFill`, `Read(Option<i64>)`, `FillRows(i64)`, `FillEnd(u64)`, and `Check(Option<u64>)`. `Check` carries `Some(rows_copied)` while copying and `None` while catching up. `Read` is recorded when the read starts.
- [ ] **Step 2: Write the failing tests.** All run under `#[tokio::test(start_paused = true)]`, and each asserts the exact `(ms, Call)` list.
  - In `engine/fill.rs`:
    - `the_fill_copies_every_batch_then_records_the_fill_end`: reads `[1,2]` then `[3]`, fill end 0x500.
      - Calls at 0 ms: `BeginFill`, `Read(None)`, `FillRows(2)`, `Read(Some(2))`, `FillRows(3)`, `Read(Some(3))`, `Flush(false, None)`, `FillEnd(0x500)`.
      - The result is `Some(0x500)`, with no `Confirm`.
    - `the_fill_resumes_after_the_key_it_is_given`: with `after` id 7, the first call after `BeginFill` is `Read(Some(7))`.
    - `an_empty_table_ends_the_fill_at_once`: `BeginFill`, `Read(None)`, `Flush(false, None)`, `FillEnd`.
    - `the_fill_flushes_about_once_a_second`: reads `[1]`, wait 400, `[2]`, wait 400, `[3]`, wait 400, `[4]`.
      - `FillRows(4)` comes at 1200 and is followed at once by `Flush(false, None)`. That is the only flush before the end, and there is no flush at 400 or 800.
    - `a_stop_during_the_fill_flushes_and_ends_without_a_fill_end`: reads `[1]`, then wait 5000, with a stop at 300 ms.
      - The calls end with `(300, Flush(false, None))`. The result is `Ok(None)`, with no `FillEnd` and no `Confirm`.
    - `the_fill_checks_the_source_every_report_interval`: seven reads 4 s apart, from 0 to 24 s, give `Check(Some(n))` after the batch at 12 s and after the one at 24 s, with none in between. The interval counts from the fill's start. In a second run, a check that fails gives `Err(EngineError::Source(_))` with no `FillEnd`.
  - In `engine.rs`:
    - Every existing test passes `None` as the fill end.
    - `a_progress_at_or_past_the_fill_end_is_written_and_flushed_at_once`:
      - Resume 0x10, fill end 0x200. Script: `txn(0x100,1,0x110)`, wait 1000, `progress(0x150)`, wait 1000, `progress(0x250)`.
      - The calls start with `(0, Changes(1)), (0, Commit(0x110)), (100, Flush(true, Some(0x110))), (100, Confirm(0x110)), (2000, Progress(0x250)), (2000, Flush(true, Some(0x250))), (2000, Confirm(0x250))`. There is no `Progress(0x150)` and no `Check`, because the fill end was durable before 10 s.
    - `a_fill_end_at_or_before_the_resume_position_is_reached_at_once`: resume 0x200 and fill end 0x200 give `(0, Progress(0x200)), (0, Flush(true, Some(0x200))), (0, Confirm(0x200))` first.
    - `catching_up_checks_the_source_until_the_fill_end_is_durable`: fill end 0x300, with a transaction ending 0x310 at 15 s. There is `(10_000, Check(None))` and no check at 20 s.
    - `a_failed_check_while_catching_up_stops_the_stream`.
  - In `run.rs`: `NeverStarts` implements the new methods, each with `std::future::pending()`. The existing test still passes.
- [ ] **Step 3:** Run `cargo test --lib engine`. Expected: FAIL.
- [ ] **Step 4: Implement** the contracts, `fill`, the catch-up, `run_with`, and the trait methods for the real source and both destinations.
- [ ] **Step 5:** Run the tests (expected: PASS), then fmt, clippy, and the full suite. The full suite must pass unchanged, because no real destination fills yet.
- [ ] **Step 6: Commit** with "Add the fill phase and the catch-up to the engine".

---

### Task 6: The change file receives the fill

**Files:**
- Modify: `src/dest/jsonl/lines.rs`, `src/dest/jsonl/recover.rs`, `src/dest/jsonl/mod.rs`, `tests/support/stream.rs`, `tests/stream.rs`
- Test: the same files

**Interfaces:**
- Produces (`lines.rs`):
  - `write_header` writes `"version":2`, and `Header` gains `pub version: u32`. `parse_header` accepts versions 1 and 2. Any other version is `None`, which gives F1.
  - `pub fn write_fill_rows(after: &serde_json::Value, rows_copied: u64, out: &mut Vec<u8>)` writes `{"fill":"rows","after":<after>,"rows_copied":N}\n`.
  - `pub fn write_fill_done(end: Position, out: &mut Vec<u8>)` writes `{"fill":"done","end":"0/16C4000"}\n`.
  - `Line` (now `Clone, PartialEq`, no longer `Copy`) gains `FillRows { after: serde_json::Value, rows_copied: u64 }` and `FillDone(Position)`. Any other line with a `fill` member is `None`.
- Produces (`recover.rs`):
  - `pub enum FillMark { None, Rows { after: serde_json::Value, rows_copied: u64 }, Done(Position), Ended }`
  - `Recovery` gains `pub fill: FillMark` and is no longer `Copy`.
  - The backward scan stops at the first line, going back, that is either a position marker at or below the slot's position, or any fill marker. Position markers above the slot's position count toward the cap, as now.
  - An anchor that is a fill marker counts as no anchor for F4 and F6: the slot must be at `slot_start`.
  - The forward scan cuts after the last marker of any kind.
  - `fill` is:
    - `Done(end)` when a fill-done line is kept, either as the anchor or in the forward scan;
    - else `Ended` when a position marker is kept;
    - else `Rows` for the last fill-rows marker;
    - else `None`.
- Produces (`mod.rs`):
  - `FileError::FromEarlierSlice { path: PathBuf, slot: Option<String> }` (F8). `open` checks it first, from the header's version and its `slot` name.
  - `FileError::FillKeyChanged { path: PathBuf, slot: Option<String> }`, for a fill marker whose `after` no longer decodes with the table's key names.
  - `open` maps the recovered `fill` to `Opened`:
    - `None` → `Filling { after: None, rows_copied: 0 }`
    - `Rows` → `Filling { after: RowKey::from_json(..), rows_copied }`
    - `Done(e)` → `CatchingUp { fill_end: e, position }`
    - `Ended` → `Current { position }`

    The file reports `Current` once it holds a kept position marker: it has nothing to make visible.
  - `fill_rows` writes each row with `write_change`, adds them to `rows_copied`, and keeps `after.to_json(key names)` as the pending fill marker. The key names come from the shape at `open`.
  - `flush` writes the pending fill marker first, then flushes and syncs as now.
  - `fill_end` writes the pending fill marker, then `write_fill_done`, then flushes and syncs.

Messages (exact). They hold no SQL, because they live in the jsonl module.
- F8, with the slot named:

  ```
  {path} was written by an earlier slip-stream (format version 1), which did not copy the rows the table already held, so the file is missing every row that has not changed since its slot was made. Start over with a new slot and a new change file: recreate slot {slot} on the source, then move {path} aside.
  ```

  Without a slot, the step reads `recreate the source's replication slot` instead.
- `FillKeyChanged`:

  ```
  {path} was being filled in the order of a key the table no longer has: the table's key changed while slip-stream was stopped. Start over with a new slot and a new change file: recreate slot {slot} on the source, then move {path} aside.
  ```

- [ ] **Step 1: Write the failing tests.**
  - `lines.rs`, `fill_lines_are_written_and_read_back`:
    - `write_fill_rows(&json!({"id":3072}), 3072)` writes the line above. It parses to `FillRows`.
    - `write_fill_done(Position(0x16C4000))` writes the line above. It parses to `FillDone`.
    - `{"fill":"other"}` parses to `None`.
    - A written header has version 2. Headers of version 1 and 2 parse with their versions, and version 3 does not parse.
  - `recover.rs`, using the existing helpers:
    - `a_fill_cut_short_goes_back_to_its_last_fill_marker`: header, upserts, `fill rows` for key 2, more upserts, then a line cut short. The cut is just past the marker, with `position` `None` and `fill` `Rows{after: {"id":2}, ..}`.
    - `a_fill_with_no_marker_yet_goes_back_to_the_header`.
    - `a_finished_fill_keeps_its_end_and_what_streamed_after_it`: a fill-done line at E, then a change, then a commit at C, with the slot at `slot_start`. Gives `position` `Some(C)` and `fill` `Done(E)`.
    - `the_backward_scan_stops_at_the_last_fill_marker`: 3000 upsert lines, a fill-done line, then commit markers above the slot's position. A counting reader shows that nothing before the last chunk holding the fill-done line is read.
    - `a_position_marker_at_or_below_the_slot_means_the_fill_ended`: `fill` is `Ended`.
  - `mod.rs` unit tests:
    - `a_new_file_fills_resumes_and_streams`: a sequence of `JsonlFile::lock` and `open` calls, checking each `Opened`:
      - New → `Filling{None, 0}`.
      - `fill_rows` of ids 1 and 2 with key 2, then `flush(false)` → `None`.
      - Reopen → `Filling{Some(Int(2)), 2}`.
      - `fill_end(E)`, reopen → `CatchingUp{E, None}`.
      - `commit(C)`, flush, reopen with the slot at `slot_start` → `CatchingUp{E, Some(C)}`.
      - Reopen with the slot at C → `Current{Some(C)}`.
    - `a_version_1_file_is_f8`, exact.
    - `a_fill_marker_for_another_key_is_refused`, exact.
  - `tests/support/stream.rs`:
    - `complete_lines` treats `{"fill":` lines as markers.
    - `replay` skips `{"fill":` lines, and applies the fill's upserts as it applies any other upsert.
    - Add `Running::wait_stderr(pred, timeout)`, modelled on `wait_stdout`.
  - `tests/stream.rs`:
    - `header()` writes version 2.
    - `lines()` checks that every `{"fill":` line comes before the first commit or progress marker, and leaves those lines out.
    - Update any test whose table holds rows before the start to expect those rows as upserts first.
    - New tests:
      - `the_rows_a_table_already_holds_are_written_first`: three rows exist before the slot. The file's first five lines after the header are the three upserts in key order, `{"fill":"rows","after":{"id":3},"rows_copied":3}`, and `{"fill":"done","end":"..."}`. A later update then streams.
      - `a_table_written_to_during_the_start_is_copied_without_gaps_or_repeats`:
        - 2000 rows exist before the slot. A writer thread runs from before the start until after: inserts, updates that change keys, deletes, and one truncate, then a last insert of id -1.
        - After `wait_for(has id -1)`, `replay` equals the table.
      - `a_stop_during_the_fill_exits_0_and_the_next_start_resumes`:
        - An admin session runs `begin; lock table <t> in access exclusive mode`. Wait until slip-stream's session in database `slip` waits for a lock.
        - SIGTERM: exit 0, and stderr contains `info: stopped during the fill after 0 rows`.
        - Commit the lock, restart, and the replay equals the table.
      - `an_empty_table_is_filled_at_once_and_streams`.
      - `a_change_file_from_slice_1_2_is_f8`: a version 1 header written by hand. Exit 1, with F8 exactly.
- [ ] **Step 2:** Run the new tests. Expected: FAIL.
- [ ] **Step 3: Implement** `lines.rs`, then `recover.rs`, then `mod.rs`, replacing Task 5's `unreachable!`.
- [ ] **Step 4:** Run the tests (expected: PASS), then fmt, clippy, and the full suite. Report the suite's duration and its five slowest tests.
- [ ] **Step 5: Commit** with "Fill the change file before streaming into it".

---

### Task 7: The Postgres copy fills hidden and goes live

**Files:**
- Create: `src/dest/postgres/progress.rs`. `ProgressRow`, `read_progress`, and `other_name` move here from `mod.rs`.
- Modify: `src/dest/postgres/sql.rs`, `src/dest/postgres/checks.rs`, `src/dest/postgres/mod.rs`, `tests/support/copy.rs`
- Test: `sql.rs` and `checks.rs` unit tests, `tests/dest_apply.rs`, `tests/dest_checks.rs`, `tests/dest_stream.rs`

**Interfaces:**
- Produces (`sql.rs`):
  - `pub fn clip(name: &str, max_bytes: usize) -> &str` cuts at a character boundary.
  - `pub fn hidden_name(copy: &str) -> String` is `format!("_slip_stream_fill_{}_{:08x}", clip(copy, 36), fnv1a(copy))`, at most 63 bytes.
  - `pub fn pkey_name(copy: &str) -> String` is `format!("{}_pkey", clip(copy, 58))`. That is the name Postgres would give the real copy's key.
  - `create_sql(schema, hidden, copy, columns, key, create_schema)`:
    - The copy is created as `hidden`, with `CONSTRAINT {quote_ident(pkey_name(copy))} PRIMARY KEY (..)`.
    - The progress table:

      ```sql
      CREATE TABLE {s}._slip_stream_progress (version integer NOT NULL, source jsonb NOT NULL, source_timeline bigint NOT NULL, slot_start pg_lsn NOT NULL, position pg_lsn, last_commit_at timestamptz, phase text NOT NULL, rows_copied bigint NOT NULL, fill_after jsonb, fill_end pg_lsn)
      ```

- Produces (`checks.rs`):
  - `pub fn fnv1a(text: &str) -> u32`. `lock_key` now uses it, with unchanged values.
  - `StartOver` gains `hidden: String`, and its SQL line becomes `DROP TABLE IF EXISTS {s}.{c}, {s}.{h}, {s}.{PROGRESS}, {s}.{CONFIRMED};`.
  - `DestError::FromEarlierSlice { start_over: Box<StartOver> }` (D19).
- Produces (`progress.rs`):
  - `pub enum Phase { Filling, CatchingUp, Current }`, stored as `filling`, `catching up`, and `current`, with `as_str` and `parse`.
  - `ProgressRow` gains `phase`, `rows_copied: u64`, `fill_after: Option<serde_json::Value>`, and `fill_end: Option<Position>`.
  - `read_progress` first reads `version` alone. Version 1 is `FromEarlierSlice`. Version 2 reads the full row. Any other version is `ProgressUnreadable("its version is {n}, not 2")`.
- Produces (`mod.rs`):
  - `PostgresDest` gains `hidden: String`, and `Tables` gains `hidden`. `connect_and_check` looks up `[copy, hidden, PROGRESS, CONFIRMED]`, so D8 covers the hidden copy too.
  - `Write` gains `phase: Phase`, `fill_end: Option<Position>`, `rows_copied: u64`, and `pending_fill: Option<serde_json::Value>`. It also gains `target: String`: the table writes go to, which is `hidden` until the copy is current.
  - `open`:
    - D16 needs the real copy when the phase is current, and the hidden copy otherwise. Its `missing` text is `the copy {s}.{copy}` or `the hidden copy {s}.{hidden}`.
    - D17 reads the columns of that same table, so `read_copy` takes the name.
    - The `Opened` value comes from the phase:
      - Filling: an undecodable `fill_after` is `ProgressUnreadable("its fill_after does not match the table's key ({names})")`.
      - Catching up: a missing `fill_end` is `ProgressUnreadable("it is catching up but has no fill_end")`.
    - A new copy is inserted with `version 2, phase 'filling', rows_copied 0`, and logs `info: created the copy {s}.{copy}; it fills as {s}.{hidden} and takes its name once it is current`.
  - `fill_rows`: the D18 check as in `changes`, then `begin`, then the upsert. It keeps `pending_fill = after.to_json(&key)` and adds the batch's rows to `rows_copied`.
  - `fill_end(end)`: `begin`, the pending fill, then `UPDATE .. SET phase = 'catching up', fill_end = $1::text::pg_lsn`, then `COMMIT`.
  - `flush`:
    - With a pending fill: `UPDATE .. SET fill_after = $1::text::jsonb, rows_copied = $2`.
    - While catching up, when the pending position is at or past `fill_end`, the same transaction also runs `ALTER TABLE {s}.{hidden} RENAME TO {copy}` and `UPDATE .. SET phase = 'current'`.
    - After `COMMIT`:
      - Set the phase to current and `target = copy`.
      - Prepare `upsert` and `delete` again against the copy's name. A statement prepared against the hidden name looks that name up again once its plan is invalidated.
      - Log `info: the copy {s}.{copy} is live`.
  - `truncate` uses `target`.

D19 (exact):

```
{schema}._slip_stream_progress was written by an earlier slip-stream (format version 1), which did not copy the rows the table already held, so the copy is missing every row that has not changed since its slot was made.{start_over}
```

- [ ] **Step 1: Write the failing tests.**
  - `sql.rs`, `the_hidden_copy_and_its_key_are_named_within_63_bytes`:
    - `hidden_name("orders") == "_slip_stream_fill_orders_325e96ec"`
    - `hidden_name("Order Lines") == "_slip_stream_fill_Order Lines_7bf0ae0c"`
    - `hidden_name(&"a".repeat(70)) == format!("_slip_stream_fill_{}_5904740b", "a".repeat(36))`, 63 bytes long.
    - For 30 × `"é"`, the hidden name keeps 18 of them, is at most 63 bytes, and ends `_` plus 8 hex digits.
    - `pkey_name("orders") == "orders_pkey"`, and `pkey_name(&"a".repeat(63)) == "a".repeat(58) + "_pkey"`.
    - `the_copy_is_created_with_its_bookkeeping` is updated to the new `create_sql` text.
  - `checks.rs`: `StartOver` with the hidden copy, D19 exactly, and `lock_key`'s existing values.
  - `tests/support/copy.rs`: `Progress` gains `phase: String`, `rows_copied: i64`, and `fill_end: Option<Position>`.
  - `tests/dest_apply.rs`:
    - Add the helper `make_current(dest, at)`: `fill_end(at)`, then `progress(at)`, then `flush(false)`. Existing tests that write to a new copy call it first. Tests about a copy with no position yet read the hidden copy instead.
    - `a_new_copy_fills_hidden_and_resumes_after_its_last_key`:
      - `open` → `Filling{None, 0}`. `{schema}.t` does not exist, and the hidden copy does.
      - `fill_rows` for ids 1 and 2 with key 2, then `flush(false)`.
      - Another connection sees 2 rows in the hidden copy, phase `filling`, `rows_copied` 2, and `fill_after` `{"id": 2}`.
      - Reconnecting and opening → `Filling{Some(Int(2)), 2}`.
    - `fill_rows_become_durable_only_at_the_flush`.
    - `the_copy_goes_live_at_the_first_flush_at_or_past_the_fill_end`:
      - `fill_end(0/200)`, then reopen → `CatchingUp{0/200, None}`.
      - Commit 0/150 and flush: still hidden, phase `catching up`.
      - Commit 0/250 and flush: `{schema}.t` exists, the hidden copy does not, and the phase is `current`.
      - The key constraint is named `t_pkey`.
      - A later transaction with an upsert, a delete, and a truncate lands in `{schema}.t`, which proves the statements were prepared again.
    - `a_version_1_progress_table_is_d19`:
      - Create 1.3's copy and its version 1 progress table by hand, with 1.3's DDL.
      - `open` is `Err(FromEarlierSlice)`, and the message contains the four-table `DROP`.
  - `tests/dest_checks.rs`:
    - `start_over()` includes `slip_stream::dest::postgres::sql::hidden_name(name)`.
    - Add the helper `stopped_during_the_fill(f, server, table)`: the lock trick from Task 6, then SIGTERM.
    - `a_dropped_hidden_copy_is_d16`: drop the hidden copy, then run. Exit 1, naming `the hidden copy`.
    - `a_changed_hidden_copy_is_d17`.
    - `a_copy_from_slice_1_3_is_d19`: exit 1, with D19 exactly.
  - `tests/dest_stream.rs`:
    - `wait_for_copy` waits for phase `current`.
    - New tests:
      - `rows_the_table_already_holds_are_copied_first`.
      - `a_table_written_to_during_the_start_ends_equal_to_its_copy`: 3000 rows exist, and a writer runs as in Task 6. `wait_equal`.
      - `the_copy_takes_its_name_in_the_commit_that_makes_it_current`:
        - 3000 rows and a running writer. A watcher thread runs `select to_regclass('<s>.<t>') is not null, (select phase from <s>._slip_stream_progress)` every 2 ms.
        - It sees only `(false, filling | catching up)` or `(true, current)`, and sees `(true, current)` by the end.
      - `a_quiet_source_goes_live_within_seconds`: 10 rows and no writes. The phase is `current` less than 5 s after the spawn.
      - `an_empty_table_goes_live_at_once`.
      - `rows_of_inheriting_tables_stay_out_of_the_copy`: the copy equals `select .. from only <parent>`.
      - Extend `a_generated_column_is_left_out_of_the_copy` and `built_in_types_keep_their_type_and_values` with a row inserted before the start.
      - `a_stop_during_the_fill_exits_0_and_resumes`.
      - `a_kill_during_the_fill_then_a_restart_ends_equal`: the lock trick, then a kill, then release the lock and restart.
      - `a_kill_during_the_catch_up_then_a_restart_ends_equal`:
        - Lock the source table so the fill waits. Meanwhile, in `slip_dest`, open a transaction that reads the hidden copy and holds its `ACCESS SHARE` lock.
        - Release the source lock. The fill ends, and the rename waits for the destination lock.
        - Wait for phase `catching up`, with the writer running. Then kill, release the lock, and restart. `wait_equal`.
- [ ] **Step 2:** Run the new tests. Expected: FAIL.
- [ ] **Step 3: Implement** in this order: `sql.rs` and `checks.rs`, then `progress.rs`, then `mod.rs`, replacing Task 5's `unreachable!`.
- [ ] **Step 4:** Run the tests (expected: PASS), then fmt, clippy, and the full suite. Report the suite's duration and its five slowest tests.
- [ ] **Step 5: Commit** with "Fill the Postgres copy under a hidden name and rename it once current".

---

### Task 8: The kill tests start with rows and a running writer

**Files:**
- Modify: `tests/kill.rs`

**Rules:**
- Both kill tests seed `SEED_ROWS = 20_000` rows before the slot is made, with ids recorded in `workload.ids`. The writer starts before the first spawn, as it does now.
- The first kill is the new `Kill::DuringFill`:
  - Spawn, `wait_stderr(|e| e.contains("info: copying the rows of"))`, then kill at once.
  - Check that it was during the fill. For postgres, the progress row is missing or its phase is `filling`. For jsonl, the file has no `{"fill":"done"` line. The failure message names the seed, and says to raise `SEED_ROWS` if the fill finished first.
- At each kill, record the phase it landed in: during the fill, during the catch-up, or after. Add the counts to the closing `eprintln!`.
- `transactions()` skips `{"fill":` lines. The jsonl test's expected transactions stay the same, because the seed comes before the slot.

- [ ] **Step 1:** Make the changes above.
- [ ] **Step 2:** Run `cargo test --test kill` three times. Expected: PASS each time, with at least one kill during the fill in each run.
- [ ] **Step 3:** Run fmt, clippy, and the full suite. Report the suite's duration and its five slowest tests, including these two.
- [ ] **Step 4: Commit** with "Start the kill tests with rows in the table and the writer running".

---

### Task 9: A standby source

**Files:**
- Modify: `tests/support/pg.rs`
- Create: `tests/standby.rs`

**Interfaces:**
- Produces (`tests/support/pg.rs`):
  - Split `PgServer::start` into its `initdb` part and `fn launch(bin, dir, args) -> PgServer`.
  - `pub fn standby_of(&self, physical_slot: &str) -> PgServer`:
    - Runs `pg_basebackup -h <dir> -p <port> -U postgres -D <new>/data -R -X stream -C -S <physical_slot>`.
    - Launches the standby with this server's settings, a new port, and `-c hot_standby=on -c hot_standby_feedback=on`.
    - Waits until it accepts connections. It does not create the `slip` databases, because they come from the primary.

- [ ] **Step 1: Write the failing test** in `tests/standby.rs`, `a_fill_from_a_standby_ends_equal_to_the_primarys_table`:
  - On a server older than 16, print `skipped: logical slots on a standby need Postgres 16` and return.
  - Use a dedicated primary with a table of 2000 rows and its publication.
  - Make the standby with `standby_of("standby_phys")`.
  - Create the logical slot on the standby. Run `select pg_log_standby_snapshot()` on the primary from a thread until the slot exists.
  - The writer runs on the primary. The source is the standby, and the destination is `slip_dest` on the primary.
  - Spawn. Stop the writer. Wait until the standby's `pg_last_wal_replay_lsn()` reaches the primary's `pg_current_wal_lsn()`.
  - `wait_rows`: the copy equals the primary's table. Stop the run: exit 0, with no secrets in the output.
- [ ] **Step 2:** Run `cargo test --test standby`. Expected: FAIL until `standby_of` exists, then PASS on 16–19. Run it on 16 and on 19 through `SLIP_STREAM_PG_BIN`.
- [ ] **Step 3:** Run fmt, clippy, and the full suite. Report the suite's duration and its five slowest tests.
- [ ] **Step 4: Commit** with "Test a fill from a standby".

---

### Task 10: The guides, and the final check

**Files:**
- Modify: `docs/postgres-source-setup.md`, `docs/postgres-destination-setup.md`
- Check: `docs/first-release.md`. Its 1.4 and 1.8 rows and the known limits were already updated in the design commit, so change it only if the build differs from them.

Make the changes listed under "The guides" in the spec:

- **`docs/postgres-source-setup.md`:**
  - Step 2: `SELECT` on the table is now used and checked (S18). Replace "slip-stream does not read rows yet, but…".
  - Row-level security, and `BYPASSRLS` (S19).
  - Steps 7 and 8:
    - The slot holds WAL from before the fill until the catch-up passes it.
    - Size `max_slot_wal_keep_size` for the whole fill plus the catch-up, or watch the progress lines (W1).
    - On 18 and later, `idle_replication_slot_timeout` and the fill (W2).
  - Running from a standby on Postgres 16 and later: it keeps the fill's reads off the primary. `hot_standby_feedback` keeps replay from cancelling them (S22).
- **`docs/postgres-destination-setup.md`:**
  - The copy appears under its real name only once it is current, and `SELECT phase, rows_copied FROM search._slip_stream_progress;` shows how far it has got.
  - The hidden table is internal.
  - Check that step 3's grants reach a table that is created hidden and then renamed. Default privileges do; a `GRANT` on the copy made before it exists does not.
  - Add indexes once the copy is live, with `CREATE INDEX CONCURRENTLY` on a big table.
  - "Starting over" drops `search._slip_stream_fill_orders_325e96ec` too. Remove "Until slice 1.4, the new copy holds only the rows…".

Check every fact against the current Postgres documentation, not from memory:
- `idle_replication_slot_timeout`: which version adds it, and its units;
- `invalidation_reason`'s values;
- what each `wal_status` value means;
- `safe_wal_size`;
- `hot_standby_feedback` and `max_standby_streaming_delay`, including whether a reload is enough;
- `BYPASSRLS`;
- logical slots on a standby.

If a fact differs from a message in Tasks 3–4, fix the message and its test too.

- [ ] **Step 1:** Edit both guides.
- [ ] **Step 2:** Follow both guides on a fresh local Postgres, with a table that already has rows. Expected: a running pipeline whose copy, once `phase` is `current`, equals the table.
- [ ] **Step 3:** Run `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test`. Expected: all pass. Report the suite's duration and its five slowest tests.
- [ ] **Step 4:** The spec's "Done when" covers Postgres 14 to 19. Run `cargo test` again with `SLIP_STREAM_PG_BIN` pointing at Postgres 14, then at 19. If either is not installed, say so instead of claiming it. Expected: pass on both. `tests/standby.rs` skips on 14.
- [ ] **Step 5: Commit** with "Document the initial copy in both setup guides".
