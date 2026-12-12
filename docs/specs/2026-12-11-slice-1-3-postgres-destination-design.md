# Slice 1.3: Postgres destination

Status: design, 2026-12-11. Approved by the project owner.

From `docs/first-release.md`:

> **Delivers:** The engine creates the destination table and applies keyed
> upserts and deletes to a second Postgres.
>
> **Done when:** Live changes to the source table show up in the destination
> table. Applying the same changes twice gives the same result.

## Intent

The roadmap's first use case is Postgres to Postgres. The second Postgres
powers search or analytics, so people and programs read from it while
slip-stream writes. This slice gives them that second Postgres: slip-stream
keeps a copy of the source table current there.

In this slice, the copy is the whole table. Models (slice 1.6) later choose
what the destination holds. Everything here is built so that 1.6 changes what
is written, not how it is written.

The slice also settles how slip-stream treats the destination database. In
1.2, slip-stream was ruled never to change the source. At the destination, it
owns one schema and touches nothing outside it.

## Goals

- `slip-stream run` with a `postgres` destination creates the copy of the
  source table and keeps it current until it is stopped.
- Readers never see part of a source transaction. A source transaction
  appears in the copy whole, about 100 ms after it commits under light load.
- After a stop or a crash, a restart continues from the position the
  destination holds. No change is lost or applied twice.
- Readers can see how current the copy is, from a table in the destination.
- Each way the destination can be set up wrong is caught at startup, before
  anything is created, with its own clear message. Where the fix is SQL, the
  message gives it with the configured names filled in.
- A guide to setting up the destination.

## Non-goals

- Copying rows that already exist (slice 1.4).
- Models (slice 1.6).
- The full type mapping (slice 1.7). This slice keeps built-in types, as
  described under "The copy", and carries everything else as text.
- The local state store (slice 1.8).
- Lag reporting (slice 1.9). This slice does record each source commit time
  in the destination.
- Throughput tuning, backpressure, memory budgets, and speed on very large
  transactions (item 4).
- Retrying when the destination is unreachable (slice 4.5). In this slice the
  process exits, and a restart resumes.
- Following source column changes (slice 4.7). In this slice they stop the
  pipeline.
- Removing or changing a copy (slices 3.5 and 3.6).
- Granting readers access. The guide covers it, but slip-stream grants
  nothing.
- More than one table.

## Anti-goals

- Readers see part of a source transaction.
- The slot is told a position is safe before the destination durably holds
  it.
- slip-stream writes to a schema that is neither empty nor its own, or creates
  or changes anything outside its schema, apart from creating that schema.
- A source column change produces a copy that is quietly wrong.
- Memory that grows with the size of a source transaction.
- Work at startup that grows with the size of the copy.
- A secret appears anywhere: stdout, stderr, an error message, or `Debug`
  output. This rule carries over from slice 1.1.

## Decisions and approaches considered

### slip-stream owns one schema in the destination

Decided by the project owner.

The destination names a schema. slip-stream creates it if it is missing, and
creates the copy and its bookkeeping table inside it. It refuses a schema that
holds anything it did not create, and it changes nothing outside the schema.

Considered: **shared schemas**, where tables go wherever the config says (for
example `public`) and slip-stream takes over a table someone made ahead of
time if its columns fit. It is more flexible for readers who already have
tables in place. It was rejected because ownership becomes unclear, and there
are more cases to check.

### How changes are applied: one destination transaction per flush

Decided by the project owner, from three approaches Claude laid out.

**Chosen: one destination transaction per flush.** The first change after a
flush opens a destination transaction. Each change batch is applied as it
arrives. The flush records the new position in the same transaction and
commits. slip-stream holds one batch in memory at a time. Readers see whole
source transactions. A crash rolls back everything since the last flush, and
the position rolls back with it.

Considered:

- **Hold each flush window in memory and apply it at the flush.** Repeated
  changes to a busy row could be merged across transactions, so fewer
  statements would reach the destination. Rejected because it holds whole
  source transactions in memory, which 1.2 ruled out. It would need spilling
  to disk to be safe.
- **One destination transaction per source transaction.** This is the
  simplest mapping, with the lowest lag under light load. Rejected because
  every commit waits for the destination's disk. A source running thousands of
  small transactions a second would outpace it, and slice 4.2 would have to
  rebuild it as the chosen approach.
- **Writing outside transactions and recording the position separately.**
  Replays would be harmless, but readers would see parts of source
  transactions. It was dropped before the comparison.

### The position lives in the destination

Claude's call, part of the chosen approach.

The position the destination holds is written in the same transaction as the
rows it covers. The copy and its position therefore always agree. The engine
skips transactions at or before that position, as in 1.2. Upserts and deletes
are also harmless to apply twice, so the roadmap's at-least-once rule holds
even without the skipping.

### Client library: `tokio-postgres`

Claude's call.

`tokio-postgres` is the standard asynchronous Postgres client for Rust. It
runs ordinary SQL, which the destination needs. `pgwire-replication` only
opens replication connections. Its own connection-string parser is not used.
As decided in 1.2, slip-stream keeps its own parser and builds the client's
settings from the result. TLS uses `rustls`, with the same rules as the source
(see "Connection").

Considered: **`sqlx`**. It is heavier, parses connection strings its own way,
and offers nothing this slice needs.

### Checking the slot's position at startup

Decided by the project owner, from two options Claude laid out, with two
additions Claude proposed.

Postgres saves a slot's confirmed position to disk only now and then: when
the slot's restart point moves, which is roughly every 15 seconds on a busy
server and never while a long write transaction is open, and from Postgres 17
also at a clean shutdown. After a source crash, or any restart on 14 to 16, the
slot comes back at its last saved position, which can be minutes or hours
behind the destination. That is normal and must not stop the pipeline.

**Chosen: exact matching against a history of confirmed positions.** The
destination records every position slip-stream confirms to the slot, for 7
days, in `_slip_stream_confirmed`. A slot behind the destination must sit
exactly at one of them. Silently skipping changes is worse than a loud stop
that turns out to be unnecessary, so the check that catches more wins. The two
additions:

- **The WAL check.** slip-stream also refuses to start if the source's current
  WAL position is behind the destination's position (D13). That means the
  server lost history the copy already holds, for example after a restore.
  It catches a restored slot that sits at an old position the destination did
  record, which exact matching passes.
- **Older than the history is accepted.** A slot behind every recorded
  position, including `slot_start`, is accepted. There, a slot left unsaved for
  a long time and a replaced slot look the same, and stopping would be the
  check's only false alarm. A slot can even come back behind `slot_start`, if
  the source crashes soon after the copy is created.

Considered: **accepting any position** from `slot_start` up to the
destination's, on the same server and timeline, plus the WAL check. It never
raises a false alarm and needs no second table. Rejected because it misses one
case: after a restore that keeps the timeline, a slot recreated behind the
destination, once the restored server has written past the destination's
position. The changes in between would be skipped without warning.

The 1.2 file check (F6) has the same false alarm after a source crash, in a
milder form: the file keeps every marker, and its scan looks back up to a
million of them. It is left alone in this slice and noted for slice 4.6.

### Source column changes stop the pipeline

Claude's proposal, accepted by the project owner.

If the source table gains, loses, or retypes a column while slip-stream runs,
a `postgres` destination stops with a clear message. Following the change
automatically would be quietly wrong. For example, if a column is added with a
default, rows nobody has touched since would hold NULL in the copy and the
default in the source. Slice 4.7 decides how to follow changes properly. Until
then, the fix is to start over, as the message explains. The `jsonl`
destination still follows column changes, as in 1.2.

### Built-in types keep their declared type

Claude's proposal, accepted by the project owner.

Without this, every column except integers and booleans would be `text` in the
copy until slice 1.7. Values already travel in Postgres's text form, so the
destination can parse them back into the declared type at little cost. This
brings part of 1.7 forward.

## Configuration

A `postgres` destination gains one required key:

```toml
[destination.search]
kind    = "postgres"
url_env = "SEARCH_DATABASE_URL"
schema  = "search"
```

| Key | Required | Meaning |
|---|---|---|
| `schema` | yes | The schema slip-stream owns in the destination database. It is created if it is missing. |

The connection keys are the same as for a source, from slice 1.1, including
`sslmode` and `sslrootcert` from slice 1.2.

Settings that are spelled out are clearer than defaults, so `schema` has no
default. This is Claude's call, following 1.2.

New kinds of config mistake, numbered on from the 1.2 list. Each one has its
own message and its own test.

25. A `schema` that does not start with a lowercase letter and continue with
    lowercase letters, digits, or underscores, that is over 63 bytes, or that
    starts with `pg_`. Postgres reserves the `pg_` prefix for system schemas.
26. A source `table` whose name, without its schema, starts with
    `_slip_stream`, when the destination is `postgres`. The copy would collide
    with slip-stream's own tables.

A missing `schema`, a `schema` on a `jsonl` destination, and wrong value types
are covered by the existing 1.1 kinds.

## Connection

- TLS follows exactly the same rules as the source, from 1.2. The two must not
  drift, so the mapping from `sslmode` and `sslrootcert` to TLS settings is
  shared.
- Connecting gives up after 30 seconds, as for the source.
- The session pins the same settings the source pins: `DateStyle=ISO`,
  `IntervalStyle=postgres`, `TimeZone=UTC`, `extra_float_digits=3`,
  `bytea_output=hex`, and `lc_monetary=C`. A value's text form then reads back
  as the same value.
- The session turns off `statement_timeout`, `lock_timeout`,
  `idle_in_transaction_session_timeout`, and (on Postgres 17 and later)
  `transaction_timeout` for itself, so a long apply is never cut short.
  Managed providers often set them. It also turns off `idle_session_timeout`,
  so a quiet source never ends the session.
- A commit must be durable before its position is confirmed. If the
  destination's `synchronous_commit` is `off`, the session turns it back on.
  Any other value is kept.
- Every statement names the schema and quotes every identifier.

## The copy

The copy lives in the configured schema and takes the source table's name,
without the source's schema. With `schema = "search"`, the source table
`public.orders` becomes `search.orders`, and `billing.Invoices` becomes
`search."Invoices"`. From slice 1.6, tables are named after models instead.

- **Columns:** the columns the source's changes carry, in table order, with
  the same names. That is every column except generated columns the
  publication does not publish. Postgres 14 to 17 never publish generated
  columns. Postgres 18 publishes stored ones only when the publication sets
  `publish_generated_columns`, and never publishes virtual ones. A generated
  column left out is missing from the copy. This is Claude's call, made after
  the design review. Including it would make every change look like a column
  change (D18), so the pipeline could never run on such a table.
- **Key:** the source table's key (as defined in 1.2) becomes the copy's
  primary key. Key columns are already `NOT NULL` on the source: a primary key
  requires it, and so does a replica identity index.
- **Types:** these are Claude's proposal, accepted by the project owner.
  - A column of a built-in type keeps its declared type, with its modifier,
    as `format_type` writes it: `numeric(10,2)`, `character varying(50)`,
    `timestamp with time zone`, `integer[]`. "Built-in" means the type lives
    in `pg_catalog`.
  - The exception: built-in types whose text form cannot be loaded into
    another database become `text`. That covers types whose text names
    objects in the source database (the `reg*` types and `aclitem`) and
    internal types that accept no input (such as `pg_node_tree`). The builder
    keeps the list.
  - Every other type becomes `text`: enums, domains, composite types, and
    extension types. They may not exist in the destination database. Slice
    1.7 restores them.
- **Nothing else.** slip-stream creates no other constraints, indexes,
  defaults, or triggers on the copy.

What readers may and may not do with the copy goes in the guide:

- They may add indexes and create views. Only the table's owner, or a member
  of the owner role, can add an index, so the guide explains how to grant that
  membership.
- They must not write to the copy, add columns, add unique indexes, point
  foreign keys at it, or add triggers or rules. Any of these can make
  slip-stream's writes fail or make the copy wrong.
- A long reader query on the copy delays a source `TRUNCATE` and everything
  after it, because truncating waits for readers to finish.

## `_slip_stream_progress`

Name chosen by the project owner.

One row in the schema records which stream the copy follows and how far it
has got. Its name starts with `_`, so it can never collide with a model name,
because model names start with a letter.

It holds:

- a format version, starting at 1;
- the source stream's identity, as the file header holds it in 1.2: the
  source server's system identifier and timeline, the source database, the
  source table, the slot, and `slot_start` (the slot's confirmed position when
  the copy was created);
- `position`: the last position the destination holds, in Postgres's `X/Y`
  form, or NULL before the first one;
- `last_commit_at`: the commit time of the last source transaction applied, or
  NULL before the first. Progress markers do not change it.
Column names are the builder's call, except `position` and `last_commit_at`,
which the guide documents. Column names must make clear which ones describe
the source. A reader checks freshness with:

```sql
SELECT last_commit_at FROM search._slip_stream_progress;
```

## `_slip_stream_confirmed`

Name and purpose decided by the project owner (see "Checking the slot's
position at startup").

This table holds every position slip-stream has confirmed, or may yet
confirm, to the slot during the last 7 days, with the time each was recorded.
Readers never need it.

- **Recorded before confirmed.** A position goes in, in the same destination
  transaction that makes it durable, before the engine confirms it to the
  source. After a crash, every position the slot could hold is therefore in
  the table.
- **At most one confirmation a second.** The engine confirms at most once a
  second, which is how often the source sends a confirmation anyway, so the
  slot holds the same WAL as before. Only positions that will be confirmed are
  recorded. Seven days is then at most about 600,000 rows. The destination
  still commits at every flush. This is Claude's call.
- **Pruning.** Rows older than 7 days are deleted as part of normal writing,
  so the table stays bounded. How often is the builder's call.
- `slot_start` stays in `_slip_stream_progress` and is matched as well.

## Startup

In order:

1. Load the config and print the summary, as before. Config mistakes stop
   here with exit code 1.
2. Connect to the destination and run its first checks (D1 to D8). A
   destination problem is reported before the source is touched. This is
   Claude's call: it keeps the slot check last overall, so someone fixing
   problems one message at a time still creates the slot last, as the source
   guide says. Nothing is created in the destination yet.
3. Connect to the source and run its checks (S1 to S17), as in 1.2.
4. Compare the destination with the source (D9 to D17).
5. If the schema is new or empty, create the schema if it is missing, then
   the copy, `_slip_stream_progress`, and `_slip_stream_confirmed`, all in one
   destination transaction.
   `position` starts as NULL and `slot_start` as the slot's confirmed
   position. Readers can see the empty copy at once.
6. Start replication after the destination's position, or at the slot's
   position for a new copy, as in 1.2.

### Destination checks

Each problem has its own message and its own test. Messages name the
configured destination, schema, and table, and never a secret.

Before the source is touched:

| # | Problem | The message includes |
|---|---|---|
| D1 | Cannot connect: name lookup, refused, timeout, TLS failure, or a certificate check failure. | `user@host:port/database` and the reason |
| D2 | The server rejects authentication. | |
| D3 | The server is older than Postgres 14. | the server's version |
| D4 | The destination is read-only: a standby, or a database with `default_transaction_read_only` on. | which one |
| D5 | Another slip-stream process is writing to this schema. slip-stream holds a lock for the schema while it runs. | |
| D6 | The schema does not exist, and the role cannot create schemas in the database. | `GRANT CREATE ON DATABASE <database> TO <user>;`, or that an administrator can run `CREATE SCHEMA <schema> AUTHORIZATION <user>;` |
| D7 | The schema exists, holds no `_slip_stream_progress`, and is not empty. "Empty" means no tables, views, sequences, functions, or types. | a few of the objects in it |
| D8 | The role lacks a privilege it needs on the schema or on the tables in it. | the missing privileges and the `GRANT` that fixes them |

After the source's checks:

| # | Problem | The message includes |
|---|---|---|
| D9 | The destination database is the source database. Writing there would change the source. | that the destination must be another database; another database on the same server is fine |
| D10 | The destination database's encoding cannot hold every value the source's can. It must be `UTF8`, or the same as the source database's. | both encodings |
| D11 | `_slip_stream_progress` was written for another server, database, table, or slot. | which one differs, with both values |
| D12 | The source's timeline differs from the one recorded. A failover or restore happened. | both timelines, and that the fix is to start over |
| D13 | The source's current WAL position is behind the destination's position. The server has lost history the copy already holds, for example after a restore. | both positions, and that the fix is to start over |
| D14 | The slot's confirmed position is past the destination's position, so changes in between are missing. | both positions |
| D15 | The slot's confirmed position is behind the destination's position, not in `_slip_stream_confirmed` or at `slot_start`, and not older than every position recorded there. The slot was most likely replaced. | both positions, and that the fix is to start over |
| D16 | `_slip_stream_progress` exists but the copy does not. Someone dropped it. | that the fix is to start over |
| D17 | The copy's columns, column types, or primary key differ from the columns the source's changes will carry, as the source catalog has them now. | the first difference, and that the fix is to start over |

D9 and D10 are Claude's calls, made after the design review. D9 follows from
the rule that slip-stream never changes the source. How slip-stream recognizes
the source database from the destination connection is the builder's call. D10
matters because a value the destination cannot store fails on every restart,
and the pipeline could only get past it by starting over.

D11, D12, D14, and D15 are the file's F2, F7, F4, and F6 checks from 1.2.
D15's rule differs from F6's, as "Checking the slot's position at startup"
explains. A destination ahead of the slot is expected after a crash between
the destination's commit and the confirmation, or after a source crash that
brought the slot back at an older saved position. The destination's position
can be confirmed at once.

D13 uses the WAL position the source reports when slip-stream connects
(`IDENTIFY_SYSTEM`). It needs no new query.

D17 ignores indexes readers have added.

**Starting over** means dropping the copy and `_slip_stream_progress` in the
destination, and dropping and recreating the slot on the source. The messages
that send the user here give the SQL with the configured names filled in. The
slot must be recreated because its backlog would otherwise replay the changes
that caused the problem. Until slice 1.4, the copy then holds only rows
changed after the new slot was made.

## Writing changes

- **The destination transaction** opens at the first change, truncate, or
  marker after a flush.
- **Change batches** are applied as they arrive, in order. For each batch,
  slip-stream keeps only the last change per key. It deletes the keys whose
  last change is a delete, and inserts or updates the keys whose last change is
  an upsert with `INSERT ... ON CONFLICT (<key>) DO UPDATE`. A batch lies
  within one source transaction and the copy has no other unique constraint,
  so the result matches applying the rows one by one. Statements cover the
  whole batch, never one row at a time. Whether that uses parameter arrays or
  `COPY` into a staging table is the builder's call.
- **A truncate** runs `TRUNCATE` on the copy, inside the same transaction.
- **Commit and progress markers** update the position held in memory, and
  `last_commit_at` for a commit.
- **The flush** writes `_slip_stream_progress` and commits, then reports the
  position as durable. A flush with nothing new commits nothing. When the
  engine will confirm this flush's position (at most once a second), the same
  transaction also records it in `_slip_stream_confirmed`. The engine confirms
  it to the source only after the commit.
- **Flushes happen only between source transactions.** This is an engine
  change. Today the flush timer can fire between a transaction's begin and its
  commit, which the file tolerates and a database transaction cannot. The
  engine already holds progress markers until a transaction ends, and flushes
  now wait the same way. A flush that comes due inside a source transaction
  happens at its commit. For a large transaction, that delays the
  transactions before it in the same flush window too.
- **A source column change** shows up as a batch whose columns differ from the
  copy's (D18 below). slip-stream stops before applying that batch.

### A source transaction of a million rows

The source sends it in batches of at most 1,024 rows. Each batch is applied as
it arrives, inside one destination transaction that commits at the source
transaction's end. slip-stream's memory holds one batch. Readers see none of it
until the commit, then all of it. A crash part-way rolls it all back, and a
restart replays the whole source transaction.

This slice does not make that fast. About a thousand batch round trips take a
while, and later transactions wait behind it. Slices 4.1 and 4.4 measure this,
and 4.4 decides whether a restart should resume part-way through.

## Stopping and failures

- `SIGINT` or `SIGTERM` between source transactions: flush, confirm, and exit
  0, as in 1.2.
- A stop inside a source transaction: the destination's open transaction is
  rolled back, not committed. The engine confirms only what the destination
  already holds durably, then exits 0. What was rolled back is replayed at the
  next start. The stop does not wait for the source transaction to finish.
  This is Claude's call. Waiting could take a long time on a large
  transaction, and the replay is cheap.
- **D18:** a batch whose columns, by name and destination type, differ from
  the copy's stops the process with exit 1, before the batch is applied. The
  message names the first difference, says slip-stream follows column changes
  from slice 4.7, and gives the steps to start over. A change to a key column
  is already stopped earlier, by the source, as in 1.2.
- A lost destination connection, a statement the destination rejects, or a
  failed commit: log the error and exit 1. The destination rolls back the open
  transaction, nothing past the last commit is confirmed, and a restart
  resumes.
- Exit codes are unchanged: 0 after a clean stop, 1 for any error, 2 for a
  command-line usage error.

## Command line and output

The summary's destination line gains the schema. The exact layout is the
builder's call. For example:

```
  destination  search  postgres  search@pg.example.com:5432/search  from $SEARCH_DATABASE_URL  sslmode require  schema search
```

Log lines add, at minimum:

- the destination connection and server version;
- that the destination checks passed;
- whether the copy was created or found, and its name;
- where streaming starts, as in 1.2.

The example pipeline switches to a `postgres` destination with `schema`. The
`jsonl` destination stays supported.

## Contract changes

These change the first forms from 1.2. Their shape in code is the builder's
call.

### Source contract

- At startup, the source reports the columns its changes will carry, in table
  order, with each column's type and the key. A destination uses this to
  create or check its copy before the first change arrives. For Postgres it
  comes from the catalog and the publication, leaving out generated columns
  the publication does not publish.
- At startup, the source also reports its current position (for Postgres, the
  WAL position from `IDENTIFY_SYSTEM`), for D13.

### Arrow change format

- A column may carry a **source type**, a hint in the source's own terms, as
  field metadata. The Postgres source sets it to the declared type, as
  `format_type` gives it, and marks whether the type is built-in.
- The hint describes the column as the startup catalog has it. When a stream
  column's name, type, or modifier differs from the catalog's, or the column is
  new, the source sets no hint. The Postgres source keeps the type modifier
  from Relation messages for this comparison. It is decoded today but thrown
  away.
- 1.2's rule still holds: nothing outside the Postgres source may depend on
  Postgres. A destination may use a hint it understands and must work without
  one. Without a hint, the Postgres destination maps `Int16`, `Int32`,
  `Int64`, `Boolean`, and `Utf8` to `smallint`, `integer`, `bigint`,
  `boolean`, and `text`.

### Destination contract

- The destination's methods become asynchronous, because writes go over the
  network.
- Opening receives the source table's columns as well as the stream's
  identity.
- The engine flushes only between source transactions.
- The engine confirms at most once a second. At a flush whose position it will
  confirm, it tells the destination first, so the destination can record the
  position durably before the confirmation. The file has no use for this: it
  keeps every marker already.
- On a stop inside a source transaction, the engine tells the destination to
  drop what it holds of that transaction instead of flushing it. For the
  file, nothing changes: lines after the last marker are already cut at the
  next start.

## The destination-setup guide

A new document, `docs/postgres-destination-setup.md`. It covers:

- A login role for slip-stream.
- Either `GRANT CREATE ON DATABASE` to that role, or creating the schema ahead
  with `CREATE SCHEMA <schema> AUTHORIZATION <role>;`.
- Giving readers access: `GRANT USAGE ON SCHEMA`,
  `GRANT SELECT ON ALL TABLES IN SCHEMA`, and
  `ALTER DEFAULT PRIVILEGES FOR ROLE <role> IN SCHEMA <schema> GRANT SELECT ON TABLES TO <reader>;`
  so that tables created later (from slice 1.6) are covered too.
- Adding indexes to the copy, as slip-stream's role or a member of it.
- What readers must not do with the copy (see "The copy").
- Reading freshness from `_slip_stream_progress`.
- That a long reader query delays a source truncate.
- `synchronous_commit`, and why slip-stream turns it back on.
- Starting over.

Facts in the guide are checked against the current Postgres documentation, not
written from memory.

## Testing

- **The destination is a second database** on each test binary's throwaway
  server. A second server is not needed. This is Claude's call, to keep the
  suite fast. The Docker Compose matrix runs everything on Postgres 14 to 19,
  so source and destination are always the same version in tests. Mixed
  versions are not tested.
- **Unit tests:**
  - keeping the last change per key in a batch;
  - choosing each column's destination type, with and without hints;
  - comparing batch columns with the copy's;
  - matching the slot's position against the destination's (D13 to D15),
    including a slot older than every recorded position and one behind
    `slot_start`;
  - pruning `_slip_stream_confirmed`;
  - the version check (D3);
  - the new config mistakes;
  - the engine holding a flush until the transaction ends, dropping an open
    transaction on a stop inside one, and confirming at most once a second.
- **End-to-end tests** run the binary against the throwaway server:
  - each kind of change, including a key-changing update and a truncate, shows
    up in the copy;
  - a column of each built-in type the source tests already use reads back
    equal to the source, and an enum column arrives as text;
  - applying the same transactions twice, directly through the destination,
    leaves the same copy;
  - a source transaction spanning several batches is invisible to another
    connection until its flush commits it;
  - each check D1 to D18, using a role without the needed privileges for D6
    and D8, and `default_transaction_read_only` for D4;
  - a table with a generated column, whose copy leaves it out;
  - a clean stop and resume, and a stop inside a source transaction;
  - a source server stopped in immediate mode and restarted, after which
    slip-stream resumes without a false D15. This needs its own server, like
    1.2's S5 test.
  - `last_commit_at` matches the source's commit time;
  - secrets never appear in output, including the destination's password.
- **The kill test** from 1.2 also runs with a `postgres` destination. At the
  end, the copy equals the source table. Its size follows the fast-test rule:
  the smallest workload that still proves the property. The builder reports
  the suite's duration and its slowest tests.

## Done when

Everything below holds on Postgres 14 to 19.

- Against a table under random changes, with slip-stream killed and restarted
  at random points, the copy ends equal to the source table.
- Applying the same changes twice leaves the same copy.
- A multi-batch source transaction is never partly visible to readers.
- Each destination check, and each new config mistake, has its own message and
  test. The fix is shown wherever it is SQL.
- No secret appears in any output, checked with known passwords.
- Following the destination guide on a fresh local Postgres gives a running
  pipeline.
- `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and
  `cargo test` pass.

## Constraints

- Rust 1.100 stable, edition 2024, as before.
- New dependencies: `tokio-postgres`, and whatever `rustls` adapter it needs.
  Use the `rustls` version `pgwire-replication` already brings in where
  possible, so the tree holds one TLS stack.
- slip-stream still runs no SQL that changes the source.
- At the destination, slip-stream creates or changes nothing outside its
  schema, apart from creating the schema itself.
- The secret rules from slice 1.1 hold for the destination's password.
- Never call `std::env::set_var`.

## Known limits after this slice

These go into `first-release.md`.

- A source column change stops a pipeline with a `postgres` destination until
  slice 4.7. The fix is to start over.
- Enums, domains, composite types, and extension types arrive as `text` until
  slice 1.7.
- Generated columns the publication does not publish are missing from the
  copy.
- D15 does not catch a slot replaced at a position older than 7 days of
  history.
- The file's F6 check from 1.2 can stop a pipeline after an ordinary source
  crash, when the slot comes back more than a million markers behind the file
  or behind `slot_start`. Slice 4.6 moves it to the destination's rule.
- Readers must not write to the copy, add columns, unique indexes, foreign keys
  pointing at it, triggers, or rules.
- A very large source transaction is applied correctly but slowly, delays the
  transactions around it, and is replayed whole after a crash (slice 4.4).
- A lost destination connection stops the process. Slice 4.5 adds retrying.

## Left to the builder

- Module layout, types, error types, and the shape of the contract changes in
  code.
- How batches are sent: parameter arrays, `COPY` into a staging table, or
  another set-based form.
- The field-metadata keys for the source type hint.
- How the Postgres source builds declared type names, within the rules above.
- The list of built-in types that become `text`.
- Column names in `_slip_stream_progress`, apart from `position` and
  `last_commit_at`, and the columns of `_slip_stream_confirmed`.
- How often `_slip_stream_confirmed` is pruned.
- How the destination recognizes the source database (D9).
- The lock mechanism behind D5, for example a session advisory lock.
- Exactly which privileges D8 checks.
- The layout of the summary line and log lines.
- The exact wording of messages, each pinned by a test.
- How the kill test is shared between the two destinations.

## Changes to other documents

Made together with this design, in `docs/first-release.md`:

- **1.3:** the copy lives in a schema slip-stream owns, readers see whole
  source transactions, and built-in types keep their declared type.
- **1.7:** built-in types already keep their declared type at a Postgres
  destination. 1.7 widens the Arrow mapping and restores the remaining types.
- **4.6:** also moves the file's F6 check to the destination's rule.
- **New known limits:** the ones listed above.
