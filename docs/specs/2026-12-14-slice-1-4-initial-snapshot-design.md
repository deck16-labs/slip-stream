# Slice 1.4: initial snapshot and handoff

Status: design, 2026-12-14. Approved by the project owner.

From `docs/first-release.md`:

> **Delivers:** Rows that already exist are copied first. Live changes then
> follow without a gap. The slot already exists before the snapshot, because
> slip-stream does not create slots, so changes are replayed from the slot's
> position over the snapshot. Some rows briefly show older values while the
> replay catches up.
>
> **Done when:** Starting against a table that is being written to gives a
> destination with no missing rows and no duplicates.

## Intent

Until now a new copy holds only rows changed after the slot was created. The
roadmap's first use case needs the whole table in the second Postgres, so
search and analytics see every row. This slice fills a new copy with the rows
that already exist, then hands over to the live stream without losing or
doubling anything.

Readers of the destination should never see a copy that is half filled or
still catching up. The copy appears under its real name only once it is
current.

## Goals

- A new copy is filled with every row the source table holds, then kept
  current by the live stream, as in 1.3.
- The copy is hidden while it fills and catches up. It appears under its real
  name in the same destination transaction that brings it up to date.
- The fill is resumable. After a stop or a crash, it continues after the last
  rows it committed.
- The fill never holds a long transaction on the source.
- The person running slip-stream can see how the fill is going and how much
  WAL the slot can still hold. Every warning and error about it gives the
  steps to fix it.
- The `jsonl` destination receives the fill too, since it proves the
  destination contract.
- The new parts of the source and destination contracts carry nothing
  specific to Postgres.

## Non-goals

- Filling while the live stream runs (approach C below). Slice 3.3 needs it
  and builds it on the mirrors from slice 2.1.
- Fill speed. Batches are read in key order and not tuned. Slices 2.7 and 4.1
  measure fill rate.
- Making positions and the resume checks source-neutral. Slice 1.8 does it
  (see "Changes to other documents").
- Upgrading copies and files made by slices 1.2 and 1.3. They are refused,
  and starting over now gives a full copy.
- Rate limiting the fill's reads on the source.
- More than one table.

## Anti-goals

- A row that exists in the source is missing from a copy that has gone live,
  or a row that no longer exists is still in it.
- Readers see the copy under its real name before it is current.
- The fill holds a transaction open on the source for longer than one batch.
- The slot is confirmed past a position the destination does not durably
  hold. During the fill nothing is confirmed.
- A row-level security policy quietly hides rows from the fill.
- A warning or error the person can act on that does not say what to do.
- Memory that grows with the size of the table.
- slip-stream changes anything on the source.

## How the fill and handoff work

1. At startup, the source's checks read the slot's confirmed position, as in
   1.2. For a new copy, this becomes `slot_start`.
2. The destination creates the copy under a hidden name.
3. slip-stream reads the source table in key order, in batches. Each batch is
   its own short read. Batches are written to the hidden copy, and the last
   key copied is recorded in the same destination transaction.
4. When a read returns no rows, slip-stream asks the source for its current
   position and records it as the **fill end**.
5. Replication starts at `slot_start`. Every change since then is replayed
   over the filled rows, as upserts and deletes. Positions are confirmed as in
   1.3.
6. At the first flush whose position is at or past the fill end, the same
   destination transaction renames the copy to its real name.

### Why the result is correct

For every key, the copy at going live equals the source:

- If the row changed after `slot_start`, the replay applies its changes in
  commit order, and the last one wins. It does not matter what a batch read
  for that key, or whether a batch saw it at all.
- If the row did not change after `slot_start`, it held the same value the
  whole time, and the batch that covered its key read that value.
- A truncate after `slot_start` is replayed and empties the copy. Every row
  the source holds afterwards was inserted later, so the replay restores it.

Two things this depends on:

- **Batches may be read at different times.** No consistent snapshot of the
  whole table is needed, because the replay covers every change after
  `slot_start`. This is what makes short reads and resuming possible.
- **Every transaction that committed at or before `slot_start` is visible to
  every batch.** It holds in practice. The one exception is in "Known limits".

The fill end must be at or past the commit of every transaction any batch
saw. Otherwise the copy could go live while the replay has written an older
value over a batch's newer one, and readers would see it until the replay
passed. For Postgres, the fill end is the WAL **insert** position
(`pg_current_wal_insert_lsn()`), read after the last read returns. The flush
position is not enough: with `synchronous_commit = off`, a transaction is
visible before its commit is flushed. Its commit record is always inserted
first.

**On a standby** (see "A standby source"), the fill end is the replay
position (`pg_last_wal_replay_lsn()`), read after the last read returns. On a
standby a commit becomes visible when its record is replayed, so every commit
a batch saw is at or before it. The insert position does not exist there.

## Decisions and approaches considered

### Fill first, then replay

Decided by the project owner, from three approaches Claude laid out.

**Chosen: A. Fill first in key-ordered batches, then replay from the slot.**
It is simple to reason about, as shown above, and it resumes after a crash.
The engine gains a fill phase before the streaming it already does.

Its cost: the slot holds WAL for the whole fill, and the catch-up afterwards
takes about as long as the fill. On a busy table, the replay applies every
change made during the fill. The copy goes live once the replay passes the
fill end. That target is fixed, so it is reached as long as the replay is
faster than the source writes, which is the same condition as normal
streaming.

Considered:

- **B. One consistent snapshot, then replay.** One transaction reads the
  whole table with a single `COPY`. It is the fastest read and the least code.
  Rejected because it holds a transaction open on the source for the whole
  fill, which stops vacuum on the table and bloats busy tables fastest. A
  crash also starts the fill over.
- **C. Fill alongside the live stream**, in the manner of Netflix's DBLog.
  Live changes go into the hidden copy from the start, with fill batches in
  between. Where they disagree, the newer value wins. The slot keeps moving,
  so no WAL builds up, and there is almost no catch-up. Rejected for now:
  telling which value is newer means tracking each batch's snapshot against
  transaction ids, with edge cases such as commits that become visible late
  under synchronous replication. Slice 3.3 needs this kind of filling anyway,
  and the mirrors from slice 2.1 make it cheaper there.
- **Batches by physical location** (`ctid` ranges) instead of key order. They
  read the table sequentially, which is faster. Rejected, Claude's call:
  `VACUUM FULL`, `CLUSTER`, or `pg_repack` during the fill move rows without
  any change in the replication stream, so a batch could miss rows. Keys do
  not move unless the row changes, and then the replay covers it.

### Hidden until current

Decided by the project owner.

The copy fills under a hidden name and takes its real name in the same commit
that makes it current. Readers never see a partial or stale copy. Until then,
a query by the real name finds no table.

Considered: **visible as it fills**, with `_slip_stream_progress` saying
whether the copy is current. It is simpler, but search readers would get
incomplete results for a while.

### What the person running slip-stream sees about the slot's WAL

Decided by the project owner, after Claude asked who would act on a warning.

Only the person running slip-stream, or the source's owner, can act. Their fix
is to raise `max_slot_wal_keep_size` on the source, which takes a reload and
not a restart. slip-stream keeps going meanwhile. slip-stream cannot act
itself: it never changes the source, and slowing down would make it worse.

So slip-stream reports plain numbers, with no prediction of how long the fill
will take: the room left at the start, and the room left in each progress
line. It warns when the room runs low (W1), warns at the start when an
idle-slot timeout could end the fill (W2), and stops when the slot is lost
(S21). The project owner's rule: **every warning and error gives the steps to
fix it**, with the configured names and concrete values filled in. Alerting
that nobody has to watch belongs to slice 4.8's metrics.

### The `jsonl` file receives the fill

Claude's proposal, accepted by the project owner.

The file proves the destination contract, so it carries the fill too: existing
rows as upsert lines first, then live changes. There is nothing to hide in a
file.

### Copies and files from earlier slices are refused

Claude's proposal, accepted by the project owner for copies. Extending it to
change files is Claude's call.

A 1.3 copy has no record of a fill and holds only rows changed since its slot
was made. A 1.2 file is the same. Both are refused with the start-over steps
(D19, F8). Starting over now gives a full copy. Upgrading formats nobody
depends on is not worth the code.

### The source must be readable in full

Claude's call.

The fill reads rows with ordinary queries, so two things that never affected
the replication stream now matter, and each gets a startup check:

- The role needs `SELECT` on the table and `USAGE` on its schema (S18). The
  source guide has asked for `SELECT` since 1.2. The check runs on every
  start, not just for a new copy, because starting over must always work.
- A row-level security policy that applies to the role would hide rows from
  the fill, but not from the stream (S19). Every session that reads rows also
  sets `row_security = off`. With it off, Postgres raises an error instead of
  quietly filtering rows, so a policy added later still cannot shorten a fill.

### A standby source

Decided by the project owner, after the design review found that 1.2 and 1.3
already stream from a standby on Postgres 16 and later, where standbys can
hold logical slots. Refusing a standby would have stopped such pipelines.

- **The fill end** is the replay position on a standby, as described under
  "Why the result is correct". The source asks whether the server is in
  recovery (`pg_is_in_recovery()`) when it reads the fill end.
- **The WAL the slot holds,** in progress lines, is measured from the replay
  position on a standby, as the source guide already advises.
- **Recovery conflicts.** On a standby, replay cancels a query that blocks it
  for longer than `max_standby_streaming_delay`. A fill read is short and
  harmless to repeat, so a read cancelled this way is retried a few times. If
  it keeps being cancelled, slip-stream stops with S22. This is Claude's call.
- **Promotion** during a fill changes the timeline. As in 1.3, the next start
  stops with D12 and gives the start-over steps.

A standby is also a good place to run a fill, because the fill's read load
stays off the primary. The source guide says so.

## Startup

In order. Steps 1 to 4 are unchanged from 1.3.

1. Load the config and print the summary.
2. Connect to the destination and run D1 to D8.
3. Connect to the source and run S1 to S17, then S18 and S19.
4. Compare the destination with the source: D9 to D17, and D19.
5. If the schema is new or empty, create, in one destination transaction: the
   schema if it is missing, the hidden copy, `_slip_stream_progress` with
   `phase` set to `filling`, and `_slip_stream_confirmed`.
6. If `phase` is `filling`, fill (see "The fill"), starting after the
   recorded key, or at the start of the table.
7. Start replication after the destination's position, or at `slot_start` for
   a copy that has none yet. Just before, the source reads the slot's
   confirmed position again. If it has moved past the position the startup
   checks read, another consumer has used the slot during the fill (S20).
8. Stream. If `phase` is `catching up`, go live at the first flush at or past
   the fill end (see "Going live").

The S20 check is needed because Postgres does not refuse a start position
behind a logical slot's confirmed position. It quietly starts from the slot's
position instead, which would skip the changes in between.

### New checks and messages

Each has its own message and its own test. Following the project owner's rule,
each gives the steps to fix it, with the configured names filled in. Messages
never include a secret.

| # | When | Problem | The message includes |
|---|---|---|---|
| S18 | startup | The role cannot read the table: no `SELECT` on it, or no `USAGE` on its schema. | the `GRANT` statements that fix it |
| S19 | startup | The table has row-level security that applies to the role. The role is not a superuser, does not have `BYPASSRLS`, and is not an owner the policy exempts. | that the fill would miss rows; `ALTER ROLE <user> BYPASSRLS;`, which a superuser must run; and that managed providers have their own way, which slice 4.10 covers |
| S20 | before replication starts | The slot's confirmed position moved past the one read at startup. Another consumer is using the slot. | both positions, that a slot cannot be shared, and the start-over steps |
| S21 | during the fill or catch-up | The source invalidated the slot (`wal_status` is `lost`). | the cause, the steps for that cause (below), rows copied against the estimated total, and then the start-over steps |
| W1 | during the fill or catch-up | A warning, not a stop: the slot's room fell below a quarter of what it had when the fill started, or `wal_status` turned `unreserved`. It repeats when the room falls below a tenth. | the room left, the WAL held, rows copied against the estimate, the suggested `max_slot_wal_keep_size` (below), the SQL to set it (`ALTER SYSTEM SET max_slot_wal_keep_size = '<value>'; SELECT pg_reload_conf();`), that managed providers set it in their parameter settings, and that slip-stream keeps going and needs no restart |
| W2 | when the fill starts | A warning, not a stop, on Postgres 18 and later: `idle_replication_slot_timeout` is set. Nothing streams during the fill, so the slot is idle the whole time, and a checkpoint after the timeout invalidates it. | the timeout, the estimated row count, that the slot is idle until the fill ends, the SQL to turn the timeout off or raise it (`ALTER SYSTEM SET idle_replication_slot_timeout = 0; SELECT pg_reload_conf();`), that managed providers set it in their parameter settings, and that slip-stream keeps going and needs no restart |
| S22 | during the fill | On a standby, replay keeps cancelling the fill's reads, even after retries. | that the standby cancels queries that hold up replay, and the steps: `hot_standby_feedback = on` on the standby, or a higher `max_standby_streaming_delay` there, each with the SQL to set it (`ALTER SYSTEM SET ...; SELECT pg_reload_conf();`), and that managed providers set them in their parameter settings. The next start resumes the fill. |
| D19 | startup | `_slip_stream_progress` was written by an earlier slip-stream (format version 1). The copy has no record of a fill. | that the copy is missing rows that existed before its slot, and the start-over steps |
| F8 | startup | The change file was written by an earlier slip-stream (header version 1). | the same, for a new file and a new slot |

**The suggested `max_slot_wal_keep_size`** is twice the WAL the slot holds now,
divided by the share of rows copied so far, rounded up to a whole gigabyte.
During catch-up the share is 1. The message says it is an estimate. This is
Claude's call. The builder may refine the formula, but the message must always
name a concrete value, and it must err high.

**S21 names the actual cause,** from `invalidation_reason` on Postgres 17 and
later, and gives the steps for it. This is Claude's call, after the design
review found that WAL size is not the only way to lose a slot during a fill:

- too much WAL held (`wal_removed`, and the only cause before 17): how much
  WAL the slot held, the suggested `max_slot_wal_keep_size`, and the SQL to set
  it, as for W1;
- the idle timeout (`idle_timeout`, Postgres 18 and later): the timeout, and
  the SQL to turn it off or raise it, as for W2;
- any other cause: the reason as Postgres gives it.

S21 is caught as soon as it happens, not at the next start. slip-stream reads
`pg_replication_slots` at each progress line. A fill that cannot finish is
stopped before it wastes more time.

Slot retention is source knowledge. The Postgres source does these reads and
builds these messages, and reports them through the contract (see "Contract
changes"). Nothing outside the Postgres source knows about slots.

**Starting over** is as in 1.3. The steps also drop the hidden copy, whichever
of the two tables exists.

### Changed checks

- **D16** ("`_slip_stream_progress` exists but the copy does not") looks for
  the hidden copy while `phase` is `filling` or `catching up`, and for the
  real name once it is `current`.
- **D17** compares the columns of whichever of the two exists.
- **D14 and D15** need no change. A copy that is still filling has no
  position, so its slot is compared against `slot_start`, as for a new copy in
  1.3. A slot past `slot_start` is D14. A slot behind it is accepted, because
  replaying from further back covers more.
- The file's **F4 and F6** need no change, for the same reason.

## The fill

- **Reads.** Each batch is one query in its own short transaction, in key
  order, after the last key read:

  ```sql
  SELECT <columns> FROM ONLY <table>
  WHERE (<k1>, <k2>) > (<v1>, <v2>)
  ORDER BY <k1>, <k2>
  LIMIT <n>
  ```

  - `<columns>` are the columns of the source's shape, in table order: the
    columns the stream carries. Generated columns the publication does not
    publish are left out, as in 1.3.
  - `ONLY` matters. A publication that names a table includes the tables that
    inherit from it, and their rows would show up in a plain `SELECT`.
    slip-stream follows only the configured table.
  - The key is the table's key from 1.2. Its columns are `NOT NULL` and have a
    unique btree index, so the comparison has a total order and the index
    serves it.
  - Rows are carried exactly as the stream carries them: the same Arrow kinds,
    the same text forms, and the same type hints. The reading session pins the
    same settings as the replication session, plus `row_security = off`.
- **Writes.** Each batch is written to the hidden copy as upserts. Applying a
  batch twice gives the same copy. The destination commits about once a
  second, and the last key copied and `rows_copied` are recorded in that same
  transaction. Memory holds one batch.
- **The end.** A read that returns no rows ends the fill. The source then
  reports the fill end. The destination records it and sets `phase` to
  `catching up`, in one transaction. A crash in between leaves `phase` as
  `filling` with the last key at the end of the table, so the next start reads
  one empty batch and finishes.
- **An empty table** fills with no rows and goes straight to catching up.
- **Stopping during the fill.** `SIGINT` or `SIGTERM` commits what has been
  written, then exits 0. Unlike a source transaction, a fill batch can be
  committed at any point. Nothing is confirmed to the source. The next start
  resumes.
- **Failures** during the fill (a lost connection, a failed write, S21) exit 1
  after rolling back the open destination transaction. The next start resumes
  after the last commit.

## Going live

- While `phase` is `catching up`, the stream runs exactly as in 1.3, into the
  hidden copy. Positions are confirmed as usual, so the slot releases WAL as
  the replay advances.
- The first flush whose position is at or past the fill end also renames the
  hidden copy to its real name and sets `phase` to `current`, in the same
  destination transaction.
- On a quiet source, no transaction for the table may arrive. A position the
  source reports between transactions that is at or past the fill end is
  written and flushed at once, without waiting for the usual quiet period, so
  the copy goes live within a few seconds.
- The primary key is created under the name the real copy would give it, so
  nothing else needs renaming.

## `_slip_stream_progress`

The format version becomes 2. It gains:

| Column | Meaning |
|---|---|
| `phase` | `filling`, `catching up`, or `current`. Documented in the guide. |
| `rows_copied` | Rows written by the fill so far. Documented in the guide. |
| the last key copied | NULL before the first batch. |
| the fill end | NULL until the fill ends. |

The names of the last two columns and how they are stored are the builder's
calls. `position` and `last_commit_at` keep their 1.3 meaning. A reader checks
whether the copy is live with:

```sql
SELECT phase, rows_copied FROM search._slip_stream_progress;
```

## The hidden copy

- Its name starts with `_slip_stream`, which slice 1.3 already reserves (config
  mistake 26), so it cannot collide with a source table. It must fit
  Postgres's 63-byte limit, which cuts longer names without warning. It must
  stay unique per copy once slice 1.6 brings several models into one schema.
  The exact name is the builder's call.
- It has the same columns, types, and primary key the real copy would have.
- Readers who can see every table in the schema can read it. The guide says it
  is internal and not to be used.

## The `jsonl` file

- The header's version becomes 2.
- During the fill, existing rows are written as ordinary upsert lines. After
  each durable group of rows, a fill marker records the last key and the row
  count:

  ```
  {"fill":"rows","after":{"id":3072},"rows_copied":3072}
  ```

- When the fill ends:

  ```
  {"fill":"done","end":"0/16C4000"}
  ```

- Live changes and their markers follow, as in 1.2.
- The file is flushed to disk at least once a second during the fill, and at
  the fill's end.
- **Recovering the tail.** During the fill, the file has no position markers
  yet. Recovery cuts back to the last fill marker, or to the header, using the
  same rules as 1.2 for lines that do not parse. The work stays proportional
  to what was written since the last flush. The fill resumes after that
  marker's key.
- The exact marker spelling is the builder's call.

## Logging

At minimum, on stderr:

- **When the fill starts:** the table, its estimated row count from the
  catalog (`reltuples`, or "unknown" if never analyzed), and the slot's room:
  - with a limit: "the slot can hold 12 GB more WAL before the source
    invalidates it. The fill must finish before then." It also says how to
    raise the limit if it runs short;
  - without one (`max_slot_wal_keep_size = -1`): that the source keeps WAL on
    its disk until the fill ends, so its free disk space is the limit.
- **Every 10 seconds or so during the fill:** rows copied against the
  estimate, the rate, the WAL the slot holds, and its room.
- **When the fill ends:** rows copied, how long it took, and the fill end.
- **While catching up,** at the same interval: the replay's position against
  the fill end.
- **When the copy goes live:** its real name.
- W1, W2, and S21, as above.

## Contract changes

Their shape in code is the builder's call. Nothing in them may depend on
Postgres. Positions stay the opaque, ordered type from 1.2 until slice 1.8.

### Source contract

- **Reading rows:** the source returns the rows after a given key, or from the
  start, in key order, as change batches of upserts with the same columns and
  hints as its stream. An empty result means no rows are left.
- **The current position:** the source reports a position at or past the
  commit of every change any earlier read could have seen.
- **Checking during the fill:** the source can report, at each progress line,
  a warning to log (W1, W2) or an error that stops the run (S21), with its message
  already written. It also reports the numbers for the progress line.
- **Starting:** `start` may fail if the source can no longer stream from the
  position it was asked for (S20).

### Destination contract

- **Opening** reports one of three states: filling (with the last key and the
  rows copied, or none), catching up (with the position held), or current
  (with the position held).
- **Fill rows:** the destination receives fill batches, each with the last key
  it holds. A flush makes them durable together with that key. A fill batch
  may be flushed at any time.
- **Fill end:** the destination receives the fill end and records it durably.
- **Going live** is the destination's own business. The engine passes no new
  signal. The Postgres destination renames at the first flush at or past the
  fill end. The file has nothing to do.

### Engine

- A fill phase runs between opening the destination and starting the source,
  when the destination reports filling.
- A stop during the fill flushes and exits. Nothing is confirmed during the
  fill.
- During catch-up, a source position between transactions that reaches the
  fill end is written and flushed at once (see "Going live"). The engine
  learns the fill end from the destination when it opens, or from the fill.

## The guides

**`docs/postgres-source-setup.md`:**

- `SELECT` on the table is now used and checked (S18).
- Row-level security, and `BYPASSRLS` (S19).
- `max_slot_wal_keep_size` and the fill: the slot holds WAL from before the
  fill until the replay passes it. Size the limit for the whole fill plus the
  catch-up, or watch the progress lines.
- `idle_replication_slot_timeout` (Postgres 18 and later) and the fill (W2).
- Running from a standby (Postgres 16 and later): it keeps the fill's reads
  off the primary. `hot_standby_feedback` keeps replay from cancelling them
  (S22).

**`docs/postgres-destination-setup.md`:**

- The copy appears under its real name only once it is current. `phase` and
  `rows_copied` show how far it has got.
- The hidden table is internal.
- Add indexes once the copy is live, with `CREATE INDEX CONCURRENTLY` on a big
  table.
- Starting over now gives a full copy. The note "Until slice 1.4, the new copy
  holds only the rows..." goes.

Facts in the guides are checked against the current Postgres documentation,
not written from memory.

## Testing

- **Unit tests:**
  - the engine's fill phase, with a fake source and destination: resuming
    after a key, an empty table, a stop during the fill flushing what it has,
    nothing confirmed during the fill, and the fill end recorded;
  - going live at the first flush at or past the fill end, including through
    a source position on a quiet stream;
  - the keyset query for one-column and multi-column keys, including keys that
    need quoting;
  - the suggested `max_slot_wal_keep_size`;
  - the file's fill lines, and tail recovery cutting back to the last fill
    marker;
  - the destination's phases, D16 and D17 against the hidden copy, and D19.
- **End-to-end tests,** against the throwaway servers:
  - a table with rows in it, and a writer running inserts, updates including
    key changes, deletes, and truncates from before the start: once current,
    the copy equals the source table;
  - the real name does not exist for another connection until the copy is
    current, and appears in the same commit that sets `phase` to `current`;
  - a kill during the fill and a kill during catch-up, each followed by a
    restart: the copy still ends equal to the source;
  - a stop during the fill exits 0 and resumes;
  - an empty table, and a quiet source that goes live within a few seconds;
  - rows of a table that inherits from the configured one stay out of the
    copy;
  - a table with a generated column;
  - for each type the source tests already use, a row copied by the fill reads
    back equal to the source;
  - each new check: S18 to S21, W1, W2, D19, and F8. S21 and W1 need their own
    server with a small `max_slot_wal_keep_size`, made to hold too much WAL
    with `pg_switch_wal()` and `CHECKPOINT`, like 1.2's S5 test. W2 needs
    `idle_replication_slot_timeout` set, which is server-wide, so it shares
    that server rather than the suite's. S21's choice of steps for each cause
    is a unit test;
  - a fill from a physical standby, on Postgres 16 to 19, with the writer on
    the primary: once current, the copy equals the source table. This needs a
    primary and a standby of its own, made with `pg_basebackup`;
  - S22: telling a recovery conflict from other errors, and the retries, as
    unit tests;
  - secrets never appear in output.
- **The kill test** from 1.2 and 1.3 now starts with rows in the table and the
  writer already running, and kills during both the fill and the catch-up. For
  `postgres`, the copy ends equal to the source. For `jsonl`, replaying the
  file gives the source's contents.
- The fast-test rule holds: the smallest tables and workloads that still prove
  each property. The builder reports the suite's duration and its slowest
  tests.

## Done when

Everything below holds on Postgres 14 to 19.

- Starting against a table that is being written to gives a copy with no
  missing rows and no duplicates, for both destinations, and on Postgres 16
  to 19 also when the source is a standby.
- The same holds with slip-stream killed and restarted at random points during
  the fill and the catch-up.
- Readers never see the copy under its real name before it is current.
- Each new check and warning has its own message and test, and gives the steps
  to fix it.
- No secret appears in any output, checked with known passwords.
- Following both guides on a fresh local Postgres, with a table that already
  has rows, gives a running pipeline and a full copy.
- `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and
  `cargo test` pass.

## Constraints

- Rust 1.100 stable, edition 2024, as before.
- No new dependencies are expected. If the fill reads over a second source
  connection, it uses `tokio-postgres`, already in the tree.
- slip-stream still runs no SQL that changes the source. The fill adds only
  `SELECT`s on the table, `pg_is_in_recovery()`,
  `pg_current_wal_insert_lsn()` or `pg_last_wal_replay_lsn()`, and `SELECT`s
  on `pg_replication_slots`.
- At the destination, nothing outside slip-stream's schema changes.
- The secret rules from slice 1.1 hold.
- Never call `std::env::set_var`.

## Known limits after this slice

These go into `first-release.md`.

- The slot holds the source's WAL from before the fill until the replay passes
  the fill end. On a busy server with `max_slot_wal_keep_size` set, a long fill
  can lose the slot. The fix is to raise the limit and start over.
- The fill reads in key order and is not tuned for speed (slices 2.7 and 4.1).
- A copy appears only once it is current. Until then, readers' queries find no
  table.
- Copies made by slice 1.3, and files made by slice 1.2, must start over.
- A transaction that has committed but is still waiting for a synchronous
  standby is invisible to the fill. If another consumer had advanced the slot
  past such a transaction before slip-stream started, the copy misses its
  changes. This needs synchronous replication, a standby that is stuck as the
  fill starts, and a slot reused from another consumer. The setup guide's
  slots are new, so it does not arise when the guide is followed.

## Left to the builder

- Module layout, types, and the shape of the contract changes in code.
- Whether the fill reads over the replication session or a second connection.
  Either must pin the same session settings, plus `row_security = off`.
- How many rows a read fetches, within a memory bound of about one batch.
- How the destination writes fill batches: the 1.3 upsert statement, or
  `COPY` into a staging table.
- The hidden copy's name, within the rules above.
- The names and storage of the last key and the fill end in
  `_slip_stream_progress`.
- The file's fill marker spelling.
- The progress line interval and layout.
- The suggested-limit formula, within the rules above.
- The exact wording of messages, each pinned by a test.

## Changes to other documents

Made together with this design, in `docs/first-release.md`:

- **1.4:** the fill reads in key-ordered batches, resumes after a crash, and
  holds no long transaction on the source. The copy is hidden until it is
  current. The slot's WAL room is reported, with steps when it runs low. A
  standby source is supported.
- **1.8:** decided by the project owner. It makes positions opaque to
  everything but the source, removes `timeline` from the shared stream
  identity, and moves the resume checks (the file's F4, F6, and F7, and the
  destination's D12 to D15, with their start-over steps) from the destinations
  to the source side. Slice 1.8 starts saving positions in redb, so this is
  done before mirrors (2.1) save them too.
- **Known limits:** the ones above.
