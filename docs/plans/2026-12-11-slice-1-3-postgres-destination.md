# Slice 1.3: Postgres Destination Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `slip-stream run` with a `postgres` destination creates a copy of the source table in a schema it owns and keeps it current, one destination transaction per flush, resuming exactly from the position the destination holds.

**Architecture:** The destination contract becomes asynchronous, and the engine now flushes only between source transactions, confirms at most once a second, and discards the open destination transaction on a stop inside a source transaction. The Postgres source also reports its columns with their declared types (as Arrow field metadata), its current WAL position, and which server it is. A new `PostgresDest` (`tokio-postgres`, TLS through the same `pgwire-replication` code the source uses) checks the destination before the source is touched, creates or checks the copy and its two bookkeeping tables, and applies each batch as one set-based delete and one set-based upsert. `run_pipeline` stays the only place that names both kinds.

**Tech Stack:** Rust 1.100 (edition 2024). New: `tokio-postgres` 0.7. Existing: tokio, pgwire-replication 0.5 (its `tls::rustls::maybe_upgrade_to_tls` also serves the destination), arrow-array/arrow-schema 60, serde_json. Dev: postgres 0.19, tempfile.

**Spec:** `docs/specs/2026-12-11-slice-1-3-postgres-destination-design.md`. Read it with this plan: the plan cites its check numbers (D1–D18), config mistakes (25, 26), and section names.

## Global Constraints

- Cargo is not on the agent shell's PATH. Start every shell with `export PATH="$HOME/.cargo/bin:$PATH"`.
- Rust 1.100 stable, edition 2024, `rust-version = "1.100"`.
- New `[dependencies]`, exactly: `tokio-postgres = "0.7"` (default features). tokio's features gain `"net"`. No other new dependency: the destination's TLS goes through `pgwire_replication::tls::rustls::maybe_upgrade_to_tls`, so the tree keeps one rustls.
- slip-stream still runs no SQL that changes the source. Its only source statements are `SELECT`, `SHOW`, `IDENTIFY_SYSTEM`, and `START_REPLICATION`.
- At the destination, slip-stream creates or changes nothing outside its schema, apart from `CREATE SCHEMA`, and changes only its own session's settings. Every statement names the schema; identifiers go through `config::names::quote_ident`.
- The rule from 1.2 holds: `src/engine.rs`, `src/change.rs`, `src/source/mod.rs`, `src/dest/mod.rs`, and `src/dest/jsonl/` never use `crate::pg`, `tokio_postgres`, `pgwire_replication`, or `source::postgres`. A source type hint is read only by a destination that understands its `system`.
- No secret appears in stdout, stderr, an error message, or `Debug` output. Never format a `tokio_postgres::Config`, a `ReplicationConfig`, or a URL value.
- Never call `std::env::set_var`.
- Minimum Postgres 14 (`server_version_num >= 140000`) on both sides.
- Both sessions pin `-c DateStyle=ISO -c IntervalStyle=postgres -c TimeZone=UTC -c extra_float_digits=3 -c bytea_output=hex -c lc_monetary=C`. The destination adds `-c statement_timeout=0 -c lock_timeout=0 -c idle_in_transaction_session_timeout=0`, runs `SET transaction_timeout = 0` on Postgres 17 and later, and runs `SET synchronous_commit = on` when `SHOW synchronous_commit` gives `off`. `application_name` is `slip-stream` unless the URL names one. (`lock_timeout` and `transaction_timeout` follow the spec's rule that a long apply is never cut short.)
- Timings: flush no later than 100 ms after the first unflushed marker, but only between source transactions; a progress marker after 10 s without one; confirm at most once per second; batches hold at most 1024 rows; connecting gives up after 30 s on each side; `_slip_stream_confirmed` keeps 7 days and is pruned at open and at most once an hour after.
- Tests are Unix-only and find Postgres through `SLIP_STREAM_PG_BIN` or `pg_config --bindir`. The destination in tests is database `slip_dest` (or a test's own database) on the same throwaway server.
- Each task ends with `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test` passing. When a task adds tests that take more than a second, report the suite's duration and its five slowest tests.
- Commit messages: a short imperative sentence, like the existing history, ending with the Co-Authored-By trailer your session supplies.

## Review Focus

1. A source table whose every column is in its key (a link table). The upsert has nothing to update and must use `ON CONFLICT (...) DO NOTHING`. Test: `a_table_of_only_key_columns_takes_upserts_and_deletes` (Task 8).
2. Source names that need quoting at the destination: a table `"Order Lines"` with columns `"Note"`, `position`, and `select`. The copy is `"Order Lines"` with the same columns, and every statement works. Test: `a_table_whose_names_need_quoting_reaches_its_copy` (Task 9).
3. A managed destination with `statement_timeout`, `lock_timeout`, and `idle_in_transaction_session_timeout` set low on its database. A source transaction that takes longer than those still lands whole. Test: `database_timeouts_never_cut_an_apply_short` (Task 9).
4. A copy created but stopped before its first transaction, so `position` is NULL. A restart resumes at `slot_start` without a false D14 or D15. Test: `a_copy_with_no_position_yet_resumes_at_slot_start` (Task 8).
5. Two pipelines writing to two schemas in one destination database at once. The schema lock (D5) must not make them block each other. Test: `two_schemas_in_one_database_stream_side_by_side` (Task 9).

---

## File Structure

```
Cargo.toml                          + tokio-postgres 0.7; tokio feature "net"
src/lib.rs                          + pg
src/pg.rs                           Postgres pieces source and destination share: Endpoint (moved), OPTIONS, APPLICATION_NAME, tls_config (moved), ServerInstance
src/config/names.rs                 + is_valid_schema_name, OWN_PREFIX
src/config/mod.rs                   + PostgresDestConfig { conn, schema }; mistakes 25 and 26
src/summary.rs                      destination line gains `schema <name>`
src/change.rs                       + SourceType, ColumnSpec.source_type, hint metadata, ChangeBatch::column_specs
src/source/mod.rs                   + TableShape, Source::shape, StreamIdentity.head
src/source/postgres/pgoutput.rs     RelColumn keeps type_mod
src/source/postgres/checks.rs       catalog columns gain type_mod, declared type, builtin, generated; TableInfo::shape; server_instance
src/source/postgres/mapper.rs       batch columns carry hints while they match the catalog
src/source/postgres/connect.rs      uses crate::pg
src/source/postgres/mod.rs          shape, head, instance
src/dest/mod.rs                     async Destination: open(identity, shape), flush(confirm), discard; + pub mod postgres
src/dest/jsonl/mod.rs               the async contract; discard does nothing
src/engine.rs                       flush only between transactions; confirm_every; discard on a stop inside one
src/run.rs                          run_with generic over the destination; the postgres destination path; RunError::Destination
src/dest/postgres/mod.rs            PostgresDest: connect (D1–D8), open (D11–D17), writes, flush, discard
src/dest/postgres/connect.rs        open_client: TCP with the shared TLS, or a Unix socket; tokio-postgres login
src/dest/postgres/checks.rs         DestError and every message; StartOver; check_version; compare_servers; check_slot; first_difference; lock_key; reason
src/dest/postgres/sql.rs            copy types, the unloadable list, the SQL text
src/dest/postgres/apply.rs          a batch reduced to the last change per key, as text
tests/support/pg.rs                 + database slip_dest; restart_immediately
tests/support/stream.rs             + StreamFixture::postgres, dest_url
tests/support/copy.rs               reading the copy, the source table, and the progress row
tests/dest_checks.rs                D1–D18 through the binary
tests/dest_apply.rs                 PostgresDest against the throwaway server
tests/dest_stream.rs                end-to-end runs with a postgres destination
tests/kill.rs                       + the kill test with a postgres destination
example/pipeline.toml               postgres destination with schema
docs/postgres-destination-setup.md  the destination-setup guide
```

---

### Task 1: The destination's `schema` in the config

**Files:**
- Modify: `src/config/names.rs`, `src/config/mod.rs`, `src/summary.rs`, `src/run.rs` (pattern only)
- Test: `src/config/names.rs`, `src/summary.rs`, `tests/support/mod.rs`, `tests/support/cases.rs`, `tests/load.rs`, `tests/cli.rs`, `tests/stream.rs`

**Interfaces:**
- Produces (`src/config/names.rs`):
  - `pub const OWN_PREFIX: &str = "_slip_stream";`
  - `pub fn is_valid_schema_name(name: &str) -> bool`: `is_valid_name(name) && !name.starts_with("pg_")`.
- Produces (`src/config/mod.rs`):
  - `#[derive(Debug, Clone, PartialEq, Eq)] pub struct PostgresDestConfig { pub conn: PostgresConn, pub schema: String }`
  - `DestinationKind::Postgres(PostgresDestConfig)` (was `PostgresConn`). `load_destination` calls `parse_postgres(.., &["schema"])` and reads `schema` with `required_string`.

Messages (exact):
- 25, at the `schema` value: ``format!("`schema` in {label} is not a valid schema name: {NAME_RULE}, not starting with `pg_`")``
- 26, at the source's `table` value, only when the destination kind is `postgres`: ``format!("`table` in {label} is a table named {name}; names starting with `_slip_stream` are kept for slip-stream's own tables in a postgres destination")``, where `{label}` is the source's and `{name}` is the name without its schema. `load` reports it after both sections load, so `load_source` also returns the `table` value's span.

Summary: a postgres destination row's last column becomes `sslmode {mode}  schema {schema}`.

- [ ] **Step 1: Write the failing tests**

In `src/config/names.rs`:

```rust
#[test]
fn schema_names_follow_the_name_rule_and_avoid_pg_() {
    assert!(is_valid_schema_name("search") && is_valid_schema_name("pgx"));
    for bad in ["Search", "pg_search", "1s", "", &"s".repeat(64)] {
        assert!(!is_valid_schema_name(bad), "{bad}");
    }
}
```

In `tests/support/mod.rs`, `VALID_CONFIG` gains `schema  = "search"` as line 18, after `url_env`, and so does `DESTINATION_BLOCK`. Its doc comment becomes "Lines 15 to 18". Add cases to `cases.rs`:

```rust
Case { name: "invalid schema", setup: |f| f.replace("schema  = \"search\"", "schema  = \"Search\""),
       expect: "line 18: `schema` in [destination.search] is not a valid schema name: use a lowercase letter, then lowercase letters, digits, or underscores, at most 63 characters, not starting with `pg_`" },
Case { name: "pg_ schema", setup: |f| f.replace("schema  = \"search\"", "schema  = \"pg_search\""),
       expect: "line 18: `schema` in [destination.search] is not a valid schema name: use a lowercase letter, then lowercase letters, digits, or underscores, at most 63 characters, not starting with `pg_`" },
Case { name: "missing schema", setup: |f| f.replace("schema  = \"search\"\n", ""),
       expect: "line 15: [destination.search] is missing required key `schema`" },
Case { name: "schema on a jsonl destination",
       setup: |f| f.replace("kind    = \"postgres\"\nurl_env = \"SEARCH_DATABASE_URL\"\n", "kind    = \"jsonl\"\npath    = \"out.jsonl\"\n"),
       expect: "line 18: unknown key `schema` in [destination.search]" },
Case { name: "source table named like slip-stream's own", setup: |f| f.replace("\"public.orders\"", "\"public._slip_stream_orders\""),
       expect: "line 11: `table` in [source.app] is a table named _slip_stream_orders; names starting with `_slip_stream` are kept for slip-stream's own tables in a postgres destination" },
```

In `tests/load.rs`, `the_valid_fixture_loads` expects `DestinationKind::Postgres(PostgresDestConfig { conn: …as before…, schema: "search".into() })`. Add:

```rust
#[test]
fn a_slip_stream_table_name_is_fine_with_a_jsonl_destination() {
    let mut f = Fixture::valid();
    f.replace("\"public.orders\"", "\"public._slip_stream_orders\"");
    f.replace("kind    = \"postgres\"\nurl_env = \"SEARCH_DATABASE_URL\"\nschema  = \"search\"\n", "kind    = \"jsonl\"\npath    = \"out.jsonl\"\n");
    assert!(f.load().is_ok());
}
```

In `src/summary.rs` and `tests/cli.rs`, every expected postgres destination line ends `sslmode require  schema search`. `sample()` in `summary.rs` gets `schema: "search"`. In `tests/stream.rs`, `a_postgres_destination_is_refused_after_the_summary` adds `schema = "e2e_pgdest"\n` to the destination it writes.

- [ ] **Step 2: Run the tests to verify they fail**

Run: `cargo test`
Expected: FAIL: compile errors for `PostgresDestConfig` and `is_valid_schema_name`.

- [ ] **Step 3: Implement** the types, the two checks, and the summary column. `run_pipeline`'s `DestinationKind::Postgres(_)` arm is unchanged.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `cargo test`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "Add the destination's schema to the config"
```

---

### Task 2: Source type hints in the change format

**Files:**
- Modify: `src/change.rs`, and every `ColumnSpec { .. }` literal (`src/engine.rs`, `src/dest/jsonl/*.rs`, `src/source/postgres/mapper.rs` tests and code)
- Test: `src/change.rs`

**Interfaces:**
- Produces (`src/change.rs`):
  - `pub const SOURCE_SYSTEM_METADATA: &str = "slip_stream.source_system";`, `pub const SOURCE_TYPE_METADATA: &str = "slip_stream.source_type";`, `pub const SOURCE_BUILTIN_METADATA: &str = "slip_stream.source_builtin";`
  - `#[derive(Debug, Clone, PartialEq, Eq)] pub struct SourceType { pub system: String, pub name: String, pub builtin: bool }`. For Postgres: `system` is `"postgres"`, `name` is what `format_type` gives, and `builtin` says the type is one of Postgres's own.
  - `ColumnSpec` gains `pub source_type: Option<SourceType>`.
  - `ChangeBatchBuilder::new` writes the three keys on a column's field when it has a hint (`builtin` as `"true"` or `"false"`), next to the key metadata.
  - `ChangeBatch::column_specs(&self) -> Vec<ColumnSpec>`: the table's columns back from the schema: name, kind from the data type, and the hint when all three keys are present.

- [ ] **Step 1: Write the failing test** in `src/change.rs`:

```rust
#[test]
fn a_source_type_travels_as_field_metadata() {
    let numeric = SourceType { system: "postgres".into(), name: "numeric(10,2)".into(), builtin: true };
    let cols = [
        ColumnSpec { name: "id".into(), kind: ValueKind::Int64, source_type: None },
        ColumnSpec { name: "amount".into(), kind: ValueKind::Text, source_type: Some(numeric.clone()) },
    ];
    let batch = ChangeBatchBuilder::new(&cols, &[0]).finish(&TableName::parse("public.t").unwrap());
    let field = batch.batch.schema().field(2).clone();
    assert_eq!(field.metadata().get(SOURCE_SYSTEM_METADATA).map(String::as_str), Some("postgres"));
    assert_eq!(field.metadata().get(SOURCE_TYPE_METADATA).map(String::as_str), Some("numeric(10,2)"));
    assert_eq!(field.metadata().get(SOURCE_BUILTIN_METADATA).map(String::as_str), Some("true"));
    assert_eq!(batch.column_specs(), cols);
    assert_eq!(batch.key(), [0]);
}
```

- [ ] **Step 2: Run it to verify it fails**

Run: `cargo test --lib change`
Expected: FAIL: `SourceType` not found.

- [ ] **Step 3: Implement.** Existing literals get `source_type: None`.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `cargo test`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "Let change batch columns carry the source's type"
```

---

### Task 3: The Postgres source reports its columns, their types, and its WAL position

**Files:**
- Modify: `src/source/mod.rs`, `src/source/postgres/pgoutput.rs`, `src/source/postgres/checks.rs`, `src/source/postgres/mapper.rs`, `src/source/postgres/mod.rs`, `src/engine.rs` (fake source), `src/run.rs` (test source), `src/dest/jsonl/*.rs` (identity literals)
- Test: `src/source/postgres/pgoutput.rs`, `src/source/postgres/mapper.rs`, `tests/checks.rs`

**Interfaces:**
- Produces (`src/source/mod.rs`):
  - `#[derive(Debug, Clone, PartialEq, Eq)] pub struct TableShape { pub table: TableName, pub columns: Vec<ColumnSpec>, pub key: Vec<usize> }`: the columns the source's changes will carry, in table order, as the source's catalog has them at startup. `key` holds column indices in key order.
  - `Source` gains `fn shape(&self) -> &TableShape;`.
  - `StreamIdentity` gains `pub head: Position`: "Where the source's stream ended when it connected. For Postgres, the WAL flush position `IDENTIFY_SYSTEM` reported. A destination ahead of it holds changes the source no longer has." Existing literals use the same value as `confirmed`.
- Produces (`src/source/postgres/pgoutput.rs`): `RelColumn` gains `pub type_mod: i32` (the decoded `u32` cast to `i32`; `-1` means none).
- Produces (`src/source/postgres/checks.rs`):
  - `#[derive(Debug, Clone, Copy, PartialEq, Eq)] pub enum Generated { No, Stored, Virtual }` from `attgenerated` `''`, `'s'`, `'v'`.
  - `CatalogColumn` gains `pub type_mod: i32`, `pub declared: String` (`format_type(atttypid, atttypmod)`), `pub builtin: bool`, `pub generated: Generated`.
  - `check_publication` returns `Result<bool, CheckError>`: whether the publication publishes stored generated columns. That is `pubgencols = 's'` on Postgres 18 and later, and false before 18.
  - `TableInfo::shape(&self, stored_generated: bool) -> TableShape`: every column except generated columns the publication does not publish (a `Virtual` one never, a `Stored` one only when `stored_generated`). Each column gets `kind` from `mapper::kind` (make it `pub(super)`) and `source_type: Some(SourceType { system: "postgres", name: declared, builtin })`.
- Produces (`src/source/postgres/mod.rs`): `PostgresSource` keeps `shape` and implements `Source::shape`. `identity.head` is `Position(system.xlogpos.0)`.
- Mapper: in `on_relation`, a Relation column gets the hint of the catalog column with the same name, type oid, and type modifier, and `None` when there is no such column.

The catalog column query becomes (the `builtin` rule is: in `pg_catalog` and a base, range, or multirange type, looking through arrays at their element):

```sql
select a.attnum, a.attname, a.atttypid, a.attlen = -1 and a.attstorage <> 'p',
       a.atttypmod, pg_catalog.format_type(a.atttypid, a.atttypmod), a.attgenerated,
       t.typnamespace = 'pg_catalog'::pg_catalog.regnamespace
         and coalesce(e.typtype, t.typtype) in ('b', 'r', 'm')
from pg_catalog.pg_attribute a
join pg_catalog.pg_type t on t.oid = a.atttypid
left join pg_catalog.pg_type e on e.oid = t.typelem and t.typcategory = 'A'
where a.attrelid = {oid} and a.attnum > 0 and not a.attisdropped
order by a.attnum
```

- [ ] **Step 1: Write the failing tests**

In `pgoutput.rs`, the existing Relation decoding test asserts `type_mod` for one column with a modifier (encode `14 << 16 | 2 + 4` for `numeric(14,2)`, which is 917510) and `-1` for one without.

In `mapper.rs`:

```rust
#[test]
fn a_column_carries_its_declared_type_only_while_it_matches_the_catalog() {
    // catalog: id int8 (typmod -1, "bigint"), amount numeric(10,2) (typmod 655366)
    // Relation 1: both match -> batch.column_specs() hints are bigint and numeric(10,2), builtin
    // Relation 2: amount with typmod 917510 -> amount has no hint, id keeps its hint
    // Relation 3: adds column `extra` int4 -> extra has no hint
}
```

In `tests/checks.rs`, extend `passing_checks_give_the_key_and_the_stream_identity`:

```rust
let shape = source.shape();
let specs: Vec<(&str, ValueKind, &str, bool)> = shape.columns.iter()
    .map(|c| { let t = c.source_type.as_ref().unwrap(); (c.name.as_str(), c.kind, t.name.as_str(), t.builtin) })
    .collect();
assert_eq!(specs, [("b", ValueKind::Int32, "integer", true), ("a", ValueKind::Int64, "bigint", true), ("n", ValueKind::Boolean, "boolean", true)]);
assert_eq!(shape.key, [0, 1]);
assert!(identity.head >= identity.confirmed);
```

Add:

```rust
#[test]
fn generated_columns_are_left_out_unless_published_and_other_types_are_not_builtin() {
    // create type s_gen_mood as enum ('a'); create table s_gen (id bigint primary key, m s_gen_mood,
    //   twice bigint generated always as (id * 2) stored); publication s_gen for table s_gen; slot s_gen
    // shape columns are id and m; m's hint is ("s_gen_mood", builtin false), kind Text
    // on server.version_num >= 180000 only: publication s_gen18 for table s_gen with (publish_generated_columns = stored),
    //   slot s_gen18 -> shape columns are id, m, twice
}
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `cargo test`
Expected: FAIL: compile errors for `type_mod`, `shape`, `head`.

- [ ] **Step 3: Implement** the above. The fake sources in `engine.rs` and `run.rs` hold a `TableShape` (table `public.orders`, one `id` column, key `[0]`).

- [ ] **Step 4: Run the tests to verify they pass**

Run: `cargo test`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "Report the source's columns, their declared types, and its WAL position"
```

---

### Task 4: An asynchronous destination contract, and flushing only between transactions

**Files:**
- Modify: `src/dest/mod.rs`, `src/dest/jsonl/mod.rs`, `src/engine.rs`, `src/run.rs`
- Test: `src/engine.rs`, `src/dest/jsonl/mod.rs`, `src/run.rs`

**Interfaces:**
- Produces (`src/dest/mod.rs`), replacing the trait:

```rust
pub trait Destination {
    type Error: std::error::Error + Send + Sync + 'static;
    /// Checks the destination against the source's stream and table, creates what it
    /// needs, and returns the last position it durably holds. The engine may confirm
    /// that position to the source at once.
    fn open(&mut self, identity: &StreamIdentity, table: &TableShape)
        -> impl Future<Output = Result<Option<Position>, Self::Error>> + Send;
    fn changes(&mut self, batch: &ChangeBatch) -> impl Future<Output = Result<(), Self::Error>> + Send;
    fn truncate(&mut self, table: &TableName) -> impl Future<Output = Result<(), Self::Error>> + Send;
    fn commit(&mut self, end: Position, committed_at: SystemTime) -> impl Future<Output = Result<(), Self::Error>> + Send;
    fn progress(&mut self, position: Position) -> impl Future<Output = Result<(), Self::Error>> + Send;
    /// Only between transactions. Makes everything received durable and returns the last
    /// marker position now durable. When `confirm` is true, the engine will confirm that
    /// position to the source, so the destination records it durably first.
    fn flush(&mut self, confirm: bool) -> impl Future<Output = Result<Option<Position>, Self::Error>> + Send;
    /// Instead of a flush, on a stop inside a transaction: nothing received since the last
    /// flush may become durable as a whole transaction.
    fn discard(&mut self) -> impl Future<Output = Result<(), Self::Error>> + Send;
}
```

- `JsonlFile` implements it. Its method bodies stay as they are. `open` ignores `table`, `flush` ignores `confirm`, and `discard` does nothing: the next `open` cuts an unfinished transaction.
- Produces (`src/engine.rs`): `Timings` gains `pub confirm_every: Duration` (default 1 s). `stream` keeps its signature. A clean stop returns the last position the destination reported durable, or `resume`.
- Produces (`src/run.rs`): `RunError { DestinationNotSupported { name }, Source(Box<dyn Error + Send + Sync>), Destination(Box<dyn Error + Send + Sync>) }` (`File` goes). `pub async fn run_with<S: Source, D: Destination>(source: S, dest: D, timings: Timings, stop: impl Future<Output = ()>) -> Result<(), RunError>` calls `dest.open(source.identity(), source.shape())`.

Engine rules:
- The flush timer fires only when not inside a source transaction. A flush that came due inside one happens right after its `Commit`.
- A flush confirms (`flush(true)`, then `source.confirm` of the returned position) when no confirmation happened yet, or `confirm_every` has passed since the last one. Otherwise it is `flush(false)` and nothing is confirmed.
- When the last durable position is past the last confirmed one, no flush is pending, and no transaction is open, a confirm timer fires at the last confirmation plus `confirm_every`. It runs `flush(true)` and confirms.
- On a stop, or the source's end, between transactions: `flush(true)` and confirm. Inside a transaction: `discard()`, and confirm nothing.
- The progress arm's flush follows the same confirm rule.

- [ ] **Step 1: Write the failing tests**

In `src/engine.rs`, `Call::Flush` becomes `Flush(bool, Option<u64>)` (the `confirm` flag and the reported position), and `Call::Discard` is added. `FakeDest` implements the new trait, and `discard` records `Discard`. Existing expectations change only as follows:
- `transactions_at_or_before_resume_are_skipped`, `a_quiet_table_gets_a_progress_marker_after_the_quiet_period`, `progress_inside_the_quiet_period_writes_nothing`, `progress_never_lands_inside_a_transaction`, `stop_flushes_and_confirms_the_last_marker`: every `Flush(p)` becomes `Flush(true, p)`.
- `confirmations_follow_flushes_and_never_lead_them` expects:

```rust
[(0, Changes(1)), (0, Commit(0x110)), (50, Changes(2)), (50, Commit(0x120)),
 (100, Flush(true, Some(0x120))), (100, Confirm(0x120)),
 (250, Changes(3)), (250, Commit(0x130)), (350, Flush(false, Some(0x130))),
 (1000, Flush(true, Some(0x130))), (1000, Confirm(0x130))]
```

and its loop asserts that each `Confirm(p)` directly follows `Flush(true, Some(p))`.

New tests (default timings, `start_paused`):

```rust
#[tokio::test(start_paused = true)]
async fn a_flush_waits_for_the_source_transaction_to_end() {
    let mut script: Vec<Step> = txn(0x100, 1, 0x110).into();
    script.extend([wait(50), begin(0x110), row(2), wait(500), commit(0x200)]);
    let (result, calls) = run(script, 0x10, 1000, None).await;
    assert_eq!(position(result), 0x200);
    assert_eq!(calls, [(0, Changes(1)), (0, Commit(0x110)), (50, Changes(2)), (550, Commit(0x200)),
        (550, Flush(true, Some(0x200))), (550, Confirm(0x200)),
        (1000, Flush(true, Some(0x200))), (1000, Confirm(0x200))]);
}

#[tokio::test(start_paused = true)]
async fn a_stop_inside_a_transaction_discards_it() {
    let mut script: Vec<Step> = txn(0x100, 1, 0x110).into();
    script.extend([wait(200), begin(0x110), row(2)]);
    let (result, calls) = run(script, 0x10, 300, None).await;
    assert_eq!(position(result), 0x110);
    assert_eq!(calls, [(0, Changes(1)), (0, Commit(0x110)),
        (100, Flush(true, Some(0x110))), (100, Confirm(0x110)), (200, Changes(2)), (300, Discard)]);
}

#[tokio::test(start_paused = true)]
async fn confirmations_come_at_most_once_a_second() {
    let mut script: Vec<Step> = txn(0x100, 1, 0x110).into();
    script.push(wait(300)); script.extend(txn(0x200, 2, 0x210));
    script.push(wait(300)); script.extend(txn(0x300, 3, 0x310));
    let (result, calls) = run(script, 0x10, 3000, None).await;
    assert_eq!(position(result), 0x310);
    assert_eq!(calls, [(0, Changes(1)), (0, Commit(0x110)),
        (100, Flush(true, Some(0x110))), (100, Confirm(0x110)),
        (300, Changes(2)), (300, Commit(0x210)), (400, Flush(false, Some(0x210))),
        (600, Changes(3)), (600, Commit(0x310)), (700, Flush(false, Some(0x310))),
        (1100, Flush(true, Some(0x310))), (1100, Confirm(0x310)),
        (3000, Flush(true, Some(0x310))), (3000, Confirm(0x310))]);
}
```

The `jsonl` tests become `#[tokio::test]` and `.await` each call; `open` gets a one-column `TableShape`. The `run.rs` test passes a `JsonlFile` to the generic `run_with` unchanged.

- [ ] **Step 2: Run the tests to verify they fail**

Run: `cargo test --lib`
Expected: FAIL: compile errors for `flush(bool)`, `discard`, and `Discard`.

- [ ] **Step 3: Implement** the trait, the engine rules, `JsonlFile`'s impl, and `run_with`. `run_pipeline` maps a `FileError` from `JsonlFile::lock` to `RunError::Destination`.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `cargo test`
Expected: PASS, including the 1.2 end-to-end and kill tests.

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "Make the destination contract async and flush only between transactions"
```

---

### Task 5: The copy's types and SQL, and batches reduced to the last change per key

**Files:**
- Create: `src/dest/postgres/mod.rs` (`pub mod apply; pub mod sql;` for now), `src/dest/postgres/sql.rs`, `src/dest/postgres/apply.rs`
- Modify: `src/dest/mod.rs` (`pub mod postgres;`)
- Test: both new files

**Interfaces:**
- Produces (`sql.rs`):
  - `pub const PROGRESS: &str = "_slip_stream_progress";`, `pub const CONFIRMED: &str = "_slip_stream_confirmed";`
  - `#[derive(Debug, Clone, PartialEq, Eq)] pub struct CopyColumn { pub name: String, pub sql_type: String }`
  - `pub fn copy_type(column: &ColumnSpec) -> String`: the hint's `name` when the hint's `system` is `"postgres"`, it is `builtin`, and it is loadable. Otherwise by kind: `Int16` `smallint`, `Int32` `integer`, `Int64` `bigint`, `Boolean` `boolean`, `Text` `text`.
  - `pub fn copy_columns(columns: &[ColumnSpec]) -> Vec<CopyColumn>`
  - `const UNLOADABLE: &[&str]`: `aclitem, gtsvector, pg_brin_bloom_summary, pg_brin_minmax_multi_summary, pg_dependencies, pg_mcv_list, pg_ndistinct, pg_node_tree, regclass, regcollation, regconfig, regdictionary, regnamespace, regoper, regoperator, regproc, regprocedure, regrole, regtype`. A type is unloadable when its name, with every trailing `[]` removed, is in the list.
  - `pub fn create_sql(schema: &str, copy: &str, columns: &[CopyColumn], key: &[usize], create_schema: bool) -> String`: one script, `;`-separated, in this order: `CREATE SCHEMA {s}` (only if `create_schema`), then the copy, the progress table, and the confirmed table. The progress row's `INSERT` is a separate statement with parameters.
  - `pub fn upsert_sql(schema: &str, copy: &str, columns: &[CopyColumn], key: &[usize]) -> String`
  - `pub fn delete_sql(schema: &str, copy: &str, columns: &[CopyColumn], key: &[usize]) -> String`
- Produces (`apply.rs`):
  - `#[derive(Debug, Default, PartialEq, Eq)] pub struct Reduced { pub upserts: Vec<Vec<Option<String>>>, pub deletes: Vec<Vec<Option<String>>> }`. Both are column-major. `upserts[c][r]` holds every column of each upserted row. `deletes[k][r]` holds the key columns of each deleted row, in key order.
  - `pub fn reduce(batch: &ChangeBatch) -> Reduced`: keeps the last change per key, ordered by the row index of that last change. Values become text: integers in decimal, booleans `true`/`false`, text as is, NULL `None`.

- [ ] **Step 1: Write the failing tests**

In `sql.rs`, with columns `id bigint`, `Note text`, `total numeric(10,2)` and key `[0]`:

```rust
#[test]
fn the_copy_is_created_with_its_bookkeeping() {
    assert_eq!(create_sql("search", "orders", &cols(), &[0], true),
        "CREATE SCHEMA search; \
         CREATE TABLE search.orders (id bigint, \"Note\" text, total numeric(10,2), PRIMARY KEY (id)); \
         CREATE TABLE search._slip_stream_progress (version integer NOT NULL, source jsonb NOT NULL, source_timeline bigint NOT NULL, slot_start pg_lsn NOT NULL, position pg_lsn, last_commit_at timestamptz); \
         CREATE TABLE search._slip_stream_confirmed (position pg_lsn PRIMARY KEY, recorded_at timestamptz NOT NULL)");
    assert!(!create_sql("search", "orders", &cols(), &[0], false).contains("CREATE SCHEMA"));
}

#[test]
fn a_batch_is_one_upsert_and_one_delete() {
    assert_eq!(upsert_sql("search", "Order Lines", &cols(), &[0]),
        "INSERT INTO search.\"Order Lines\" (id, \"Note\", total) SELECT v1::bigint, v2::text, v3::numeric(10,2) \
         FROM unnest($1::text[], $2::text[], $3::text[]) AS u(v1, v2, v3) \
         ON CONFLICT (id) DO UPDATE SET \"Note\" = excluded.\"Note\", total = excluded.total");
    assert_eq!(delete_sql("search", "Order Lines", &cols(), &[0]),
        "DELETE FROM search.\"Order Lines\" AS t USING unnest($1::text[]) AS u(v1) WHERE t.id = u.v1::bigint");
    // every column in the key: nothing to update
    assert!(upsert_sql("search", "links", &cols()[..1], &[0]).ends_with("ON CONFLICT (id) DO NOTHING"));
}

#[test]
fn built_in_types_keep_their_declared_type_and_others_become_text() {
    // ("numeric(10,2)", builtin) -> "numeric(10,2)"; ("integer[]", builtin) -> "integer[]";
    // ("\"char\"", builtin) -> "\"char\""; ("regclass", builtin) and ("regclass[]", builtin) -> "text";
    // ("mood", not builtin) -> "text"; a hint with system "mysql" -> by kind;
    // no hint: Int16/Int32/Int64/Boolean/Text -> smallint/integer/bigint/boolean/text
}
```

The keys use `quote_ident`, so a key column named `select` appears as `"select"` in both statements.

In `apply.rs`:

```rust
#[test]
fn only_the_last_change_per_key_is_kept() {
    // rows: upsert (1,"a"), upsert (2,"b"), delete (1), upsert (3,"c"), upsert (2,"d"), delete (4)
    let r = reduce(&batch);
    assert_eq!(r.upserts, [vec![Some("3".into()), Some("2".into())], vec![Some("c".into()), Some("d".into())]]);
    assert_eq!(r.deletes, [vec![Some("1".into()), Some("4".into())]]);
}

#[test]
fn values_become_their_text() {
    // a row of (Int(-5), Bool(false), Text("x\n'\"\\é"), Null) -> ["-5", "false", "x\n'\"\\é", None]
    // a compound key (b text, a int) keyed [1, 0]: rows with equal (a, b) collapse; deletes are [a column, b column]
}
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `cargo test --lib dest::postgres`
Expected: FAIL: the functions are missing.

- [ ] **Step 3: Implement** the functions.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `cargo test --lib dest::postgres`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "Write the copy's SQL and reduce batches to the last change per key"
```

---

### Task 6: The destination's problems and the checks that need no server

**Files:**
- Create: `src/pg.rs`, `src/dest/postgres/checks.rs`
- Modify: `src/lib.rs` (`pub mod pg;`), `src/source/postgres/connect.rs` (move `Endpoint` out; keep `pub use crate::pg::Endpoint;`), `src/dest/postgres/mod.rs` (`pub mod checks;`)
- Test: `src/dest/postgres/checks.rs`

**Interfaces:**
- Produces (`src/pg.rs`):
  - `Endpoint`, moved unchanged from `source/postgres/connect.rs`, with its `From<&PostgresConn>` and `Display`.
  - `#[derive(Debug, Clone, PartialEq, Eq)] pub struct ServerInstance { pub system_id: String, pub started_at: String, pub database: String, pub encoding: String }`: the running server (system identifier, `pg_postmaster_start_time()::text`), the database, and its encoding (`server_encoding`).
- Produces (`src/dest/postgres/checks.rs`):
  - `#[derive(Debug, Clone, PartialEq, Eq)] pub struct StartOver { pub schema: String, pub copy: String, pub slot: Option<String> }` with `Display` (below).
  - `#[derive(Debug)] pub enum DestError` with the variants in the table below and `impl Display` and `impl std::error::Error`.
  - `pub fn check_version(version_num: u32, at: &Endpoint, version: &str) -> Result<(), DestError>`: D3 below 140000.
  - `pub fn compare_servers(source: &ServerInstance, dest: &ServerInstance, at: &Endpoint) -> Result<(), DestError>`: D9 when `system_id`, `started_at`, and `database` are all equal. Then D10 when the destination's encoding is neither `UTF8` nor the source's.
  - `#[derive(Debug, Clone, Copy, PartialEq, Eq)] pub struct SlotCheck { pub position: Position, pub slot_start: Position, pub confirmed: Position, pub head: Position, pub recorded: bool, pub oldest: Position }`. `recorded` means `confirmed` is in `_slip_stream_confirmed`, and `oldest` is the least of `slot_start` and the table's positions.
  - `#[derive(Debug, Clone, Copy, PartialEq, Eq)] pub enum SlotFault { SourceBehind, SlotPast, SlotReplaced }`
  - `pub fn check_slot(c: &SlotCheck) -> Result<(), SlotFault>`, in this order:
    - `head < position` is `SourceBehind` (D13);
    - `confirmed > position` is `SlotPast` (D14);
    - `confirmed < position && confirmed != slot_start && !recorded && confirmed >= oldest` is `SlotReplaced` (D15);
    - anything else is `Ok`.
  - `pub fn first_difference(copy: &[CopyColumn], copy_key: &[String], source: &[CopyColumn], source_key: &[String]) -> Option<String>` (texts below).
  - `pub fn lock_key(schema: &str) -> (i32, i32)`: `(0x736C_6970, fnv1a32(schema) as i32)`. FNV-1a 32 has offset basis `0x811C9DC5` and prime `0x0100_0193`.
  - `pub fn reason(error: &tokio_postgres::Error) -> String`: for a server error, `format!("server error: {} (SQLSTATE {})", db.message(), db.code().code())`, else `error.to_string()`. (Add `tokio-postgres = "0.7"` to `Cargo.toml` in this task.)

`{at}` is an `Endpoint`. SQL names go through `quote_ident`; prose shows them plain. Messages (exact):

| Variant | Message |
|---|---|
| D1 `CannotConnect { at, reason }` | `cannot connect to the destination {at}: {reason}` |
| D2 `LoginRejected { at, reason }` | `the destination {at} rejected the login: {reason}` |
| D3 `ServerTooOld { at, version }` | `the destination {at} runs Postgres {version}; slip-stream needs Postgres 14 or later` |
| D4 `ReadOnly { at, standby: true }` | `the destination {at} is a standby, which cannot be written to: point slip-stream at the primary` |
| D4 `ReadOnly { at, standby: false }` | `the destination {at} is read-only: default_transaction_read_only is on for its database or role` |
| D5 `Locked { at, schema }` | `another slip-stream process is writing to schema {schema} in the destination {at}` |
| D6 `CannotCreateSchema { at, schema }` | `schema {schema} does not exist in the destination {at}, and role {user} cannot create it. Let the role create schemas:\n  GRANT CREATE ON DATABASE {database} TO {user};\n  or have an administrator create the schema for it:\n  CREATE SCHEMA {schema} AUTHORIZATION {user};` |
| D7 `SchemaNotOurs { at, schema, objects, more }` | ``schema {schema} in the destination {at} holds objects slip-stream did not create: {objects joined ", "}{", and more" if more}. slip-stream writes only to a schema that is new, empty, or its own: name another one in `schema` `` |
| D8 `MissingPrivileges { at, schema, missing, schema_grant, table_grant }` | `role {user} lacks privileges slip-stream needs in schema {schema} of the destination {at}: {missing joined ", "}`, then `\n  GRANT USAGE, CREATE ON SCHEMA {schema} TO {user};` if `schema_grant`, then `\n  GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA {schema} TO {user};` if `table_grant` |
| D9 `SameDatabase { at }` | `the destination {at} is the source database: slip-stream never writes to the source. Use another database for the destination; one on the same server is fine` |
| D10 `Encoding { at, source, destination }` | `the destination {at} has encoding {destination}, which cannot hold every value the source's encoding {source} can: use a destination database with encoding UTF8` |
| D11 `OtherStream { schema, field, copy_value, source_value }` | `{schema}._slip_stream_progress was written for {field} {copy_value}, but the source has {field} {source_value}` |
| D12 `Timeline { recorded, source, start_over }` | `the source is on timeline {source}, but the copy in schema {schema} was written on timeline {recorded}: the source failed over or was restored, and the copy may hold changes the source no longer has.{start_over}` |
| D13 `SourceBehind { head, position, start_over }` | `the source's WAL ends at {head}, before the copy's position {position} in schema {schema}: the source has lost changes the copy holds, for example in a restore.{start_over}` |
| D14 `SlotPastCopy { confirmed, position, start_over }` | `the source's slot has confirmed position {confirmed}, past the copy's position {position} in schema {schema}: the changes in between are missing from the copy.{start_over}` |
| D15 `SlotReplaced { confirmed, position, start_over }` | `the source's slot has confirmed position {confirmed}, behind the copy's position {position} in schema {schema}, at a position slip-stream never confirmed: the slot was most likely replaced, and continuing could skip changes.{start_over}` |
| D16 `CopyMissing { missing, start_over }` | `schema {schema} has _slip_stream_progress, but {missing} is gone: someone dropped it.{start_over}`. `missing` is `the copy {schema}.{copy}` or `{schema}._slip_stream_confirmed`. |
| D17 `CopyDiffers { table, difference, start_over }` | `the copy {schema}.{copy} does not match the source table {table}: {difference}.{start_over}` |
| D18 `ColumnsChanged { table, difference, start_over }` | `the source table {table} changed while slip-stream was running: {difference}. slip-stream follows column changes from slice 4.7.{start_over}` |
| `ProgressUnreadable { detail, start_over }` | `{schema}._slip_stream_progress does not hold the one row slip-stream wrote: {detail}.{start_over}` |
| `Failed { at, during, reason }` | `the destination {at} failed {during}: {reason}` |

In D12 to D18 and `ProgressUnreadable`, `{schema}` and `{copy}` come from `start_over`. `user` and `database` come from `at`. The D7 `objects` are at most five names. `ProgressUnreadable` (the row is missing, there is more than one, or `version` is not 1) is this plan's addition, for a progress table changed by hand.

`StartOver` displays, with `slot` set:

```
\n  To start over, in the destination:\n    DROP TABLE IF EXISTS {s}.{c}, {s}._slip_stream_progress, {s}._slip_stream_confirmed;\n  and on the source:\n    SELECT pg_drop_replication_slot('{slot}');\n    SELECT pg_create_logical_replication_slot('{slot}', 'pgoutput');
```

With `slot` unset, the part after `;` reads `\n  and drop and recreate the source's replication slot.`

`first_difference` compares column by column, then the key, and returns the first of:
- `column {n} is {copy_name} in the copy but {source_name} in the source` (`n` counts from 1);
- `column {name} is {copy_type} in the copy but {source_type} in the source`;
- `the copy has column {name}, which the source does not`;
- `the source has column {name}, which the copy does not`;
- `the copy's primary key is ({a, b}) but the source's key is ({c})`.

- [ ] **Step 1: Write the failing tests**

```rust
#[test]
fn every_destination_problem_says_what_to_fix() {
    // at = postgres@db:5432/search; schema search; copy orders; slot slot_a; table public.orders.
    // One assert_eq! per row of the table above, with the full text, for example:
    assert_eq!(DestError::SlotReplaced { confirmed: Position(0x10), position: Position(0x20), start_over: start_over() }.to_string(),
        "the source's slot has confirmed position 0/10, behind the copy's position 0/20 in schema search, at a position slip-stream never confirmed: the slot was most likely replaced, and continuing could skip changes.\n  To start over, in the destination:\n    DROP TABLE IF EXISTS search.orders, search._slip_stream_progress, search._slip_stream_confirmed;\n  and on the source:\n    SELECT pg_drop_replication_slot('slot_a');\n    SELECT pg_create_logical_replication_slot('slot_a', 'pgoutput');");
}

#[test]
fn the_slot_must_sit_where_slip_stream_left_it() {
    // base: position 0x500, slot_start 0x100, head 0x900, recorded false, oldest 0x100
    // confirmed 0x500 -> Ok; 0x600 -> SlotPast; 0x300 unrecorded -> SlotReplaced; 0x300 recorded -> Ok;
    // 0x100 (slot_start) -> Ok; 0x80 (older than every position: oldest 0x100) -> Ok;
    // head 0x400 -> SourceBehind, even with confirmed 0x500
}

#[test]
fn the_source_database_and_narrow_encodings_are_refused() {
    // same system_id, started_at, database -> D9; same system_id and database, other started_at (a clone) -> Ok;
    // destination LATIN1, source UTF8 -> D10; destination UTF8, source LATIN1 -> Ok; both LATIN1 -> Ok
}

#[test]
fn the_version_check_needs_14() { /* 130012 -> D3 with version "13.12"; 140000 -> Ok */ }

#[test]
fn differences_name_the_first_column_that_differs() { /* one case per text above */ }

#[test]
fn the_lock_key_is_slip_and_the_schemas_hash() {
    assert_eq!(lock_key("search"), (1936484720, -2144130903));
}
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `cargo test --lib dest::postgres::checks`
Expected: FAIL: `DestError` is missing.

- [ ] **Step 3: Implement** them.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `cargo test`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "Word the destination's problems and the checks that need no server"
```

---

### Task 7: Connecting to the destination and checking it (D1–D10)

**Files:**
- Create: `src/dest/postgres/connect.rs`, `tests/dest_checks.rs`
- Modify: `Cargo.toml` (tokio `"net"`), `src/pg.rs` (gains `OPTIONS`, `APPLICATION_NAME`, and `pub fn tls_config(tls: &Tls) -> TlsConfig`, moved from the source's `connect.rs`), `src/source/postgres/connect.rs` (uses them from `crate::pg`; its tests of `tls_config` stay with it), `src/source/postgres/checks.rs`, `src/source/postgres/mod.rs`, `src/dest/postgres/mod.rs`, `src/run.rs`, `tests/support/pg.rs`, `tests/support/stream.rs`, `tests/cli.rs`, `tests/stream.rs`
- Test: `src/dest/postgres/mod.rs`, `tests/dest_checks.rs`, `tests/cli.rs`

**Interfaces:**
- Consumes: `DestError`, `check_version`, `compare_servers`, `lock_key`, `reason`, `ServerInstance`, `Endpoint` (Task 6); `PostgresDestConfig` (Task 1).
- Produces (`src/source/postgres`): `pub async fn server_instance(client: &mut ReplicationClient, system_id: &str) -> Result<ServerInstance, CheckError>` in `checks.rs`. It runs `select pg_postmaster_start_time()::text, current_database(), current_setting('server_encoding')`, once, after the version check. `PostgresSource::instance(&self) -> &ServerInstance`.
- Produces (`src/dest/postgres/connect.rs`): `pub async fn open_client(conn: &PostgresConn, at: &Endpoint) -> Result<tokio_postgres::Client, DestError>`.
  - A host starting with `/` is a socket folder: `UnixStream::connect("{host}/.s.PGSQL.{port}")`.
  - Any other host, without its IPv6 brackets: `TcpStream::connect`, then `maybe_upgrade_to_tls(tcp, &tls_config(&conn.tls), host)`.
  - Then `tokio_postgres::Config` with user, dbname, password, `options` (the shared `OPTIONS` plus the destination's three timeouts), `application_name`, and `ssl_mode(Disable)`, and `connect_raw(stream, NoTls)`. The connection future is spawned.
  - Errors: SQLSTATE `28P01` or `28000` is D2 with the server's message. An `io::Error` is D1 with `format!("io error: {error}")`. A `PgWireError` is D1 with its `to_string()`. Any other is D1 with `reason(&error)`.
- Produces (`src/dest/postgres/mod.rs`):
  - `pub struct PostgresDest` (no `Debug`; it holds the client).
  - `pub async fn connect(config: &PostgresDestConfig, copy: &str) -> Result<PostgresDest, DestError>`: everything below within 30 s. Otherwise D1 with `no answer within 30 s`, through `connect_within(config, copy, limit)` as on the source side. In order:
    1. `open_client`.
    2. `SHOW server_version_num` and `SHOW server_version`, then `check_version` (D3).
    3. `select pg_is_in_recovery(), current_setting('default_transaction_read_only') = 'on'` (D4, standby first).
    4. The session settings from Global Constraints.
    5. `select pg_try_advisory_lock($1, $2)` with `lock_key(schema)` (D5).
    6. The schema's state. If the schema is missing, `has_database_privilege(current_database(), 'CREATE')` (D6). If it exists without `_slip_stream_progress`, it must hold none of: relations other than indexes and TOAST tables (`relkind not in ('i', 'I', 't')`), functions, or types with `typtype in ('b', 'd', 'e', 'r')` that are not implicit array types (`not exists (select 1 from pg_catalog.pg_type e where e.typarray = t.oid)`) (D7, listing up to five names in name order).
    7. D8, when the schema exists: `has_schema_privilege` `USAGE` and `CREATE`, and for each of the copy, `_slip_stream_progress`, and `_slip_stream_confirmed` that exists, `has_table_privilege` for `SELECT`, `INSERT`, `UPDATE`, `DELETE`, and `TRUNCATE`, each checked on its own. A missing table privilege reads `{PRIVILEGE} on {table}`.
    8. `select system_identifier::text, pg_postmaster_start_time()::text, current_database(), current_setting('server_encoding') from pg_control_system()` for the `ServerInstance`.

    A failed query is `Failed { during: "while checking it", .. }`.
  - `pub fn endpoint(&self) -> &Endpoint`, `pub fn server_version(&self) -> &str`, `pub fn instance(&self) -> &ServerInstance`, `pub fn schema(&self) -> &str`.
- `run_pipeline` for a postgres destination:
  1. Connects the destination (raced against `stop`, like the source).
  2. Prints `info: connected to the destination {endpoint} (Postgres {version})` and `info: destination checks passed for schema {schema}`.
  3. Connects the source, printing its two lines as today (move that into `async fn connect_source(..) -> Result<Option<PostgresSource>, RunError>`, where `None` means stopped).
  4. Runs `compare_servers` (D9, D10).
  5. Until Task 9, returns `RunError::DestinationNotSupported` as before.

  The jsonl path is unchanged.
- Tests support:
  - `PgServer::start` also creates database `slip_dest`, in its own statement: `CREATE DATABASE` cannot share a batch.
  - `pub fn dest_url(server: &PgServer, user: &str, database: &str) -> String` in `tests/support/stream.rs` gives `postgres://{user}:{PG_PASSWORD}@127.0.0.1:{port}/{database}?sslmode=disable`.
  - `StreamFixture::postgres(server, table, publication, slot, schema) -> StreamFixture` writes `[destination.copy]` with `kind = "postgres"`, `url_env = "SLIP_TEST_DEST_URL"`, and `schema = "{schema}"`, and sets `SLIP_TEST_DEST_URL` to `dest_url(server, "postgres", "slip_dest")`.

- [ ] **Step 1: Write the failing tests**

In `src/dest/postgres/mod.rs`, `a_destination_that_never_answers_is_d1_after_the_limit` mirrors the source's test: a silent `TcpListener`, a 200 ms limit, and the text `cannot connect to the destination rep@127.0.0.1:{port}/search: no answer within 200 ms`.

`tests/dest_checks.rs` runs the binary. Each test makes its own table, publication, and slot where the source checks must pass. Helpers `failed(out) -> String` and `setup_dest(server, sql)` run SQL as the superuser in `slip_dest`.

```rust
#[test] fn a_refused_destination_is_d1_before_the_source_is_touched() {
    // dest port = free_port(); source table/slot do not exist (S6 would fire if the source came first)
    // stderr starts with "error: cannot connect to the destination postgres@127.0.0.1:{port}/slip_dest: io error: "
}
#[test] fn a_tls_failure_is_d1() { /* dest URL sslmode=require -> starts with "error: cannot connect to the destination", contains "server does not support TLS" */ }
#[test] fn a_wrong_password_is_d2() { /* dest URL password hunter2 -> "error: the destination postgres@127.0.0.1:{port}/slip_dest rejected the login: password authentication failed for user \"postgres\"\n" */ }
#[test] fn a_read_only_database_is_d4() { /* create database d4 ; alter database d4 set default_transaction_read_only = on -> exact D4 text */ }
#[test] fn a_schema_another_process_holds_is_d5() { /* admin session in slip_dest holds pg_advisory_lock(1936484720, -1944249806) (lock_key("d5")) -> exact D5 text */ }
#[test] fn a_role_that_cannot_create_the_schema_is_d6() { /* role d6_user login password PG_PASSWORD; schema d6 missing -> exact D6 text with GRANT CREATE ON DATABASE slip_dest TO d6_user; */ }
#[test] fn a_schema_with_other_objects_is_d7() { /* create schema d7; create table d7.other (x int); create view d7.v as select 1 -> lists "other, v" */ }
#[test] fn missing_privileges_are_d8() { /* role d8_user; create schema d8; grant usage on schema d8 to d8_user -> "CREATE on the schema" and only the schema GRANT line */ }
#[test] fn the_source_database_as_destination_is_d9() { /* dest database slip; valid table/pub/slot -> exact D9 text */ }
#[test] fn a_latin1_destination_is_d10() { /* create database d10 encoding 'LATIN1' lc_collate 'C' lc_ctype 'C' template template0 -> D10 naming LATIN1 and the source's server_encoding */ }
#[test] fn a_destination_that_passes_its_checks_is_still_refused() {
    // valid everything -> stderr has the two destination info lines, then the source's, then
    // "error: [destination.copy] is a postgres destination, which slip-stream cannot write to yet: use a jsonl destination\n";
    // nothing was created in schema refused_ok. Task 9 deletes this test.
}
```

Every role these tests create gets `PG_PASSWORD`, so `assert_no_secrets` covers it.

In `tests/cli.rs`, add `const OFFLINE_DEST_URL: &str = "postgres://search:pw-dst-91c2@%2Fno-such-place/search?sslmode=require";`. The three tests that get past loading (`run_prints_the_pipeline_it_loaded`, `the_config_path_can_come_from_slip_stream_config`, and `relative_config_path_resolves_against_the_config_folder`) call `f.set_env("SEARCH_DATABASE_URL", OFFLINE_DEST_URL)` first. `command()` itself stays as it is, because some config-mistake cases set that variable themselves. A socket folder keeps the tests off the network and keeps the summary's column widths. `NOT_JSONL` goes away. The expected destination line shows `search@/no-such-place:5432/search`. Stderr is checked to start with `error: cannot connect to the destination search@/no-such-place:5432/search: io error: `.

Delete `a_postgres_destination_is_refused_after_the_summary` from `tests/stream.rs`. Its replacement is the last test above.

- [ ] **Step 2: Run the tests to verify they fail**

Run: `cargo test --test dest_checks --test cli`
Expected: FAIL: `StreamFixture::postgres` is missing, and the refusal comes before any check.

- [ ] **Step 3: Implement** the above.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `cargo test`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "Connect to a Postgres destination and check it before the source"
```

---

### Task 8: Creating the copy and writing changes to it

**Files:**
- Modify: `src/dest/postgres/mod.rs`
- Create: `tests/dest_apply.rs`, `tests/support/copy.rs`
- Modify: `tests/support/mod.rs` (`pub mod copy;`)

**Interfaces:**
- Consumes: Tasks 4 to 7.
- Produces: `impl Destination for PostgresDest { type Error = DestError; .. }`:
  - `open(identity, shape)`. Builds `StartOver` from the schema, `copy`, and the identity's `slot` name.
    - **New** (connect found the schema missing or empty): one transaction runs `create_sql` and inserts the progress row: version 1, `source` from the identity's names (sent as text and cast with `$1::text::jsonb`), `source_timeline`, `slot_start` = `identity.confirmed`, and NULL `position` and `last_commit_at`. Prints `info: created the copy {schema}.{copy}`. Returns `None`.
    - **Existing**: in order:
      1. Read the one progress row (`ProgressUnreadable`).
      2. Compare `source` with the identity's names, by name (D11). The first name that differs is reported, with `(none)` for a missing one, as F2 does.
      3. Compare the timeline (D12).
      4. Check that the copy and `_slip_stream_confirmed` exist (D16).
      5. Compare the copy's columns (`format_type` per `attnum`) and primary key, in key order, with `copy_columns(shape)` and the shape's key, through `first_difference` (D17).
      6. Run `check_slot` with `position` = the row's position, or `slot_start` when NULL. Its `recorded` and `oldest` come from `_slip_stream_confirmed` (D13–D15).
      7. In one transaction, record `position` in `_slip_stream_confirmed` (`ON CONFLICT (position) DO NOTHING`, `recorded_at` `now()`) and prune rows with `recorded_at < now() - interval '7 days'`.

      Then prints `info: found the copy {schema}.{copy}` and returns `Some(position)`.
    - Both paths prepare the upsert and delete statements and keep the copy's columns for D18.
  - `changes(batch)`:
    1. D18 if `first_difference(&self.columns, &self.key, &copy_columns(&batch.column_specs()), &self.key)` finds one, where `self.columns` and `self.key` are the copy's, kept at open. The copy's key is passed on both sides, because the source stops key changes itself. Nothing is applied.
    2. `BEGIN` if no transaction is open.
    3. `reduce`, then the delete statement when there are deletes and the upsert statement when there are upserts, with each column's values as one `text[]` parameter.
  - `truncate`: `BEGIN` if needed, then `TRUNCATE {s}.{c}`.
  - `commit(end, at)`: sets the in-memory position and `last_commit_at`. `progress(p)`: sets the position.
  - `flush(confirm)`:
    - With nothing new, nothing to record, and no transaction open, returns the durable position.
    - Otherwise, in the open transaction or a new one: `UPDATE {s}._slip_stream_progress SET position = $1, last_commit_at = $2` when the position moved. When `confirm` and the position is not yet recorded, the insert into `_slip_stream_confirmed`, plus the prune when the last one was an hour or more ago. Then `COMMIT`.
    - Returns the new durable position.
  - `discard`: `ROLLBACK` if a transaction is open, and the in-memory position and time go back to their durable values.
  - Errors from these statements are `Failed { during, .. }` with `during` one of `while creating the copy`, `while reading the copy's progress`, `while applying changes`, and `while committing`.
- Produces (`tests/support/copy.rs`):
  - `pub type Rows = BTreeMap<String, Vec<Option<String>>>`, keyed by the first selected column's text.
  - `pub fn copy_rows(server: &PgServer, database: &str, from: &str, columns: &str) -> Rows`: `select {columns} from {from}`, each column `::text`.
  - `pub fn source_rows(server: &PgServer, from: &str, columns: &str) -> Rows`: the same from database `slip`.
  - `pub struct Progress { pub position: Option<Position>, pub last_commit_at: Option<String> }` and `pub fn progress(server: &PgServer, schema: &str) -> Option<Progress>` (`None` when the table is missing).
  - `pub fn wait_rows(read: impl Fn() -> Rows, expected: &Rows, timeout: Duration) -> Rows`: polls every 20 ms. On timeout it panics with the differences.

`tests/dest_apply.rs` drives a `PostgresDest` directly on the shared server. It runs on `#[tokio::test(flavor = "multi_thread")]`, with blocking `postgres` calls inside `tokio::task::block_in_place`, as `tests/source.rs` does. Its config comes from `StreamFixture::postgres(..).load()`. Its identity is names `system_id 1`, `database slip`, `table public.t`, `slot s`, timeline 1, confirmed `0/1000`, head `FFFF/0`. Its shape is `id` bigint (key), `note` text, and `amount` numeric(10,2), with `postgres` builtin hints.

- [ ] **Step 1: Write the failing tests** (each uses its own schema):

```rust
async fn a_new_copy_and_its_bookkeeping_are_created_together()
    // open -> None; copy columns [(id, bigint), (note, text), (amount, numeric(10,2))], primary key (id);
    // progress row: version 1, source->>'table' = 'public.t', source_timeline 1, slot_start '0/1000', position and last_commit_at NULL;
    // _slip_stream_confirmed empty; stderr is not checked here
async fn changes_become_visible_only_at_the_flush()
    // changes(upsert 1, upsert 2, delete 2, upsert 3) + commit(0/2000, t): another connection sees no rows;
    // flush(false) -> Some(0/2000); it sees ids {1, 3}; progress position 0/2000, last_commit_at = t (to the microsecond)
async fn applying_the_same_changes_twice_leaves_the_same_copy()
    // the same batches and commit twice (second end 0/3000) -> the same rows as after the first
async fn only_confirming_flushes_record_their_position()
    // flush(false) -> 0/2000 not in _slip_stream_confirmed; another commit + flush(true) -> 0/2100 is
async fn reopening_resumes_at_the_copys_position_and_records_it()
    // after flush(false) at 0/2000, drop the destination, connect + open (confirmed 0/1000) -> Some(0/2000), and 0/2000 is now recorded
async fn a_copy_with_no_position_yet_resumes_at_slot_start()
    // open new, drop, connect + open with confirmed 0/1000 -> Some(0/1000); with confirmed 0/800 (behind slot_start) -> Some(0/1000)
async fn old_confirmed_positions_are_pruned_at_open()
    // insert positions 0/10 at now() - 8 days and 0/20 at now() - 6 days; reopen -> 0/10 gone, 0/20 kept
async fn discard_rolls_back_everything_since_the_last_flush()
    // txn A + flush; txn B (commit) + part of txn C; discard -> only A's rows and A's position
async fn a_truncate_empties_the_copy_in_the_same_transaction()
async fn a_batch_whose_columns_differ_is_d18_and_is_not_applied()
    // a batch with an extra column `extra` integer -> Err; its text ends with the start-over SQL and contains
    // "the source has column extra, which the copy does not"; the copy is unchanged
async fn a_table_of_only_key_columns_takes_upserts_and_deletes()
    // shape (a integer, b text), key [0, 1]: upsert twice, delete one -> exact rows
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `cargo test --test dest_apply`
Expected: FAIL: `PostgresDest` does not implement `Destination`.

- [ ] **Step 3: Implement** the above.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `cargo test`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "Create the copy and apply changes to it in one transaction per flush"
```

---

### Task 9: Streaming into a Postgres destination end to end

**Files:**
- Modify: `src/run.rs` (the postgres path calls `run_with`; `DestinationNotSupported` goes), `tests/dest_checks.rs` (delete `a_destination_that_passes_its_checks_is_still_refused`)
- Create: `tests/dest_stream.rs`

**Interfaces:**
- Consumes: `StreamFixture::postgres`, `tests/support/copy.rs`, `Slot`, `wait_slot_inactive`.

Each test makes table `{name}`, publication `{name}`, and slot `{name}` in `slip`, uses schema `{name}`, waits with `wait_rows`, and stops with SIGTERM. A clean exit is exit 0, no `error:`, and no secrets.

- [ ] **Step 1: Write the failing tests**

```rust
#[test] fn each_kind_of_change_reaches_the_copy()
    // inserts 1..=3, update a non-key column of 1, update key 2 -> 20, delete 3: copy == table;
    // then one transaction: truncate, insert 7: copy == {7}. stderr has "info: created the copy each_kind.each_kind".
#[test] fn built_in_types_keep_their_type_and_values()
    // REPLICA IDENTITY FULL table with: id bigint key, s smallint, i int, b boolean, n numeric, n2 numeric(10,2),
    // ts timestamptz, t3 timestamp(3), d date, iv interval, j jsonb, by bytea, t text, v varchar(5), ia int[],
    // ta text[], u uuid, m (an enum). Rows: extremes, NULLs, '' vs NULL, and text with quotes, backslashes, a newline, and emoji.
    // The copy's format_type per column equals the source's, except m -> text;
    // every row's values ::text are equal between the source and the copy.
#[test] fn a_multi_batch_transaction_is_never_partly_visible()
    // the copy exists first (wait for the progress row); one transaction inserts 5000 rows;
    // a watcher polls count(*) every millisecond until it sees 5000; every count it saw is 0 or 5000
#[test] fn a_generated_column_is_left_out_of_the_copy()
    // (id bigint key, n int, twice int generated always as (n * 2) stored): copy columns are id, n
#[test] fn a_stop_and_restart_resume_without_duplicates()
    // 3 inserts, run, stop: stderr ends "info: stopped cleanly at {p}\n" and progress position == p;
    // 2 more inserts, run: stderr has "info: found the copy" and "info: resuming after {p}"; copy == table
#[test] fn a_stop_inside_a_source_transaction_rolls_it_back()
    // a 20000-row transaction; SIGTERM once a slip-stream session in slip_dest is in a transaction running a query
    // containing "unnest(" (pg_stat_activity, application_name 'slip-stream');
    // exit 0; the copy has none of the rows; a restart brings all 20000.
    // If the test cannot catch the transaction open, raise the row count, and report the new count and the test's duration.
#[test] fn last_commit_at_is_the_source_commit_time()
    // in one source transaction: insert, then select clock_timestamp() (before), commit, then clock_timestamp() (after);
    // before <= last_commit_at <= after
#[test] fn a_table_whose_names_need_quoting_reaches_its_copy()
    // create table "Order Lines" ("Note" text, position int, "select" int, id bigint primary key): copy "Order Lines" == table
#[test] fn database_timeouts_never_cut_an_apply_short()
    // create database dt; alter database dt set statement_timeout = '50ms', lock_timeout = '50ms',
    // idle_in_transaction_session_timeout = '50ms', synchronous_commit = off; destination is dt;
    // one 20000-row transaction arrives whole. The test's own reads in dt run `SET statement_timeout = 0` first.
#[test] fn two_schemas_in_one_database_stream_side_by_side()
    // two tables, two slots, two fixtures (schemas two_a, two_b) running at once: both copies == their tables
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `cargo test --test dest_stream`
Expected: FAIL: the binary still refuses postgres destinations.

- [ ] **Step 3: Implement**: `run_pipeline`'s postgres arm calls `run_with(source, dest, timings, stop)`. Delete `RunError::DestinationNotSupported`.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `cargo test`
Expected: PASS. Report the suite's duration and its five slowest tests.

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "Stream changes into a Postgres destination"
```

---

### Task 10: The checks against an existing copy (D11–D18), and a source crash

**Files:**
- Modify: `tests/dest_checks.rs`, `tests/support/pg.rs`

**Interfaces:**
- Produces (`tests/support/pg.rs`): `PgServer::restart_immediately(&mut self)`.
  1. Sends SIGQUIT to the postmaster: the pid is the first line of `{dir}/data/postmaster.pid`. That is an immediate shutdown, as in a crash.
  2. Waits for the pid file to go.
  3. Starts `postgres` again as the test's own child, with the same arguments on the same port.
  4. Waits until it accepts connections.

  `Drop` stops that child (SIGINT, then wait) before closing the wrapper's stdin, so the wrapper deletes the folder only after the server stops.
- Helper in `dest_checks.rs`: `fn copy_made(f: &StreamFixture, server: &PgServer, table: &str)` inserts one row, runs until the copy holds it, and stops cleanly.

- [ ] **Step 1: Write the tests** (each asserts the full message through `failed`):

```rust
#[test] fn a_copy_of_another_stream_is_d11()
    // copy made with slot d11_a; switch the fixture to slot d11_b (same table and publication) ->
    // "error: d11._slip_stream_progress was written for slot d11_a, but the source has slot d11_b\n"
#[test] fn another_timeline_is_d12()      // update d12._slip_stream_progress set source_timeline = 2
#[test] fn a_source_behind_the_copy_is_d13()  // set position = 'FFFF/0'
#[test] fn a_slot_past_the_copy_is_d14()
    // stop, insert into the table, pg_replication_slot_advance(slot, pg_current_wal_lsn())
#[test] fn a_replaced_slot_is_d15()
    // stop; delete from d15._slip_stream_confirmed; update d15._slip_stream_progress set slot_start = '0/1',
    // position = <source's pg_current_wal_lsn() after writing to another table> -> D15 with the slot's position
#[test] fn a_dropped_copy_is_d16()        // drop table d16.d16 -> "the copy d16.d16 is gone"
#[test] fn a_changed_copy_is_d17()
    // alter table d17.d17 alter column n type bigint ->
    // "…: column n is bigint in the copy but integer in the source.…"
#[test] fn a_column_added_while_running_is_d18()
    // running; alter table d18 add column extra int; insert -> exit 1, D18 text with
    // "the source has column extra, which the copy does not"; the insert is not in the copy
#[test] fn a_source_restarted_in_immediate_mode_resumes_without_a_false_d15()
    // own server (PgServer::start); table/publication/slot r; checkpoint; inserts 1..=3; run until the copy has them; stop;
    // restart_immediately; eprintln the slot's confirmed position before and after;
    // inserts 4..=6; run: clean exit, no D15, copy == table
```

- [ ] **Step 2: Run them**

Run: `cargo test --test dest_checks`
Expected: PASS. A failure here is a bug in Task 8, so fix it there.

- [ ] **Step 3: Commit**

```bash
git add -A && git commit -m "Test the checks against an existing copy and a source crash"
```

---

### Task 11: The kill test with a Postgres destination

**Files:**
- Modify: `tests/kill.rs`

Move the writer thread and the kill loop into `fn kill_and_restart(f: &StreamFixture, server: &PgServer, slot: &str, sql: Vec<String>, kills: &[Kill], seed: u64) -> (Running, usize)`. It starts the last run, waits for the writer to finish (as today), and returns that run, still going, with the count of in-flight kills. `slot_position` and `wait_slot_past` take the slot's name, and `Workload::generate` takes the table's name. The file test keeps its own setup and final checks.

Add `kills_at_random_points_keep_a_postgres_copy_equal_to_the_table`:
1. Table `kill_p`, set up as `kill_t` is (replica identity full, `s` storage external), with publication `kill_p` and slot `kill_p`.
2. `StreamFixture::postgres(server, "kill_p", "kill_p", "kill_p", "kill_p")`, with the same `TRANSACTIONS` and `KILLS`.
3. After the kills, wait with `wait_rows` until `copy_rows(server, "slip_dest", "kill_p.kill_p", "id, n, s, amount, flag")` holds id `-1`. Stop: exit 0, no secrets.
4. Assert the copy equals `source_rows(server, "kill_p", "id, n, s, amount, flag")`, naming the seed and the differences on failure.
5. Print the seed, the kills, and the duration, as the file test does.

- [ ] **Step 1: Write the test and the refactor.**
- [ ] **Step 2: Run it**

Run: `cargo test --test kill`
Expected: PASS. Report both kill tests' durations. If the new one takes over 1.5 times the file test's, say so and wait for the project owner's call on sizing. Do not change the constants on your own.

- [ ] **Step 3: Commit**

```bash
git add -A && git commit -m "Run the kill test with a Postgres destination"
```

---

### Task 12: The destination-setup guide, the example, and final verification

**Files:**
- Create: `docs/postgres-destination-setup.md`
- Modify: `example/pipeline.toml`, `.gitignore` (drop `/example/changes.jsonl`), `tests/cli.rs` (`the_example_pipeline_loads`), `docs/postgres-source-setup.md`

The guide covers the spec's "The destination-setup guide" list, in that order. In addition:
- Tell readers to create views in their own schema, not slip-stream's. A view left behind in slip-stream's schema after starting over would make the schema count as "not ours" (D7).
- Give the start-over SQL as the messages print it.

Check every Postgres fact against the current documentation on postgresql.org, not memory. In particular check:
- `ALTER DEFAULT PRIVILEGES ... FOR ROLE ... IN SCHEMA`;
- that only the owner or a member of the owning role can `CREATE INDEX`;
- that `TRUNCATE` takes an `ACCESS EXCLUSIVE` lock and so waits for readers;
- what `synchronous_commit = off` risks.

The example's destination becomes `[destination.search]` with `kind = "postgres"`, `host = "search.internal"`, `port = 5432`, `database = "search"`, `user = "slip_stream"`, `password_env = "SEARCH_PG_PASSWORD"`, and `schema = "search"`. Its comment names both variables. `the_example_pipeline_loads` points both hosts at `127.0.0.1` on a free port, sets `SEARCH_PG_PASSWORD`, and expects stderr to start with `error: cannot connect to the destination slip_stream@127.0.0.1:{port}/search: `. In the source guide, after its minimal pipeline, add one sentence pointing to `docs/postgres-destination-setup.md` for a Postgres destination.

- [ ] **Step 1: Write the guide and update the example and the test.**
- [ ] **Step 2: Follow the guide by hand** on a fresh local cluster: a source database and a destination database, the guide's role and grants, and the example config pointed at them. Insert, update, and delete a row, and confirm the copy follows. Then check `last_commit_at`. Fix the guide wherever following it fails.
- [ ] **Step 3: Run the whole suite on every supported version**

Run: `for v in 14 15 16 17 18 19; do docker compose run --rm pg$v || break; done`
Expected: PASS on each. Report each run's duration and the five slowest tests.

- [ ] **Step 4: Run fmt and clippy, and check the boundaries**

Run: `cargo fmt --check && cargo clippy --all-targets -- -D warnings`
Expected: no output.

Run: `grep -rlE 'dest::postgres|PostgresDest|DestError|tokio_postgres|source::postgres|PostgresSource|pgwire_replication|crate::pg' src | grep -vE '^src/(source|dest)/postgres/|^src/pg.rs$'`
Expected: `src/run.rs` only. In `src/run.rs` those names appear only in its `use` lines, `run_pipeline`, and `connect_source`, never in `run_with`.

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "Add the Postgres destination-setup guide"
```
