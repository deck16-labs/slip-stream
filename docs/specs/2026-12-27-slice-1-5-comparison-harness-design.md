# Slice 1.5: comparison test harness

Status: design, 2026-12-27. Approved by the project owner.

From `docs/first-release.md`:

> **Delivers:** A repeatable test that runs random inserts, updates, and
> deletes against the source, then compares the destination with the source.
>
> **Done when:** The harness passes for a whole-table copy. It fails when a
> change is deliberately dropped.

## Intent

Most later slices are done when "the harness passes": filtered models, crash
recovery, joins, backfill, outages. The harness has to be something those
slices can build on, and a pass has to mean something.

The kill tests (`tests/kill.rs`) already run a random workload and compare the
result with the source. They fall short in two ways:

- **Nothing shows that they would catch a lost change.** The Postgres copy is
  compared once, at the end, when a later change to the same row may have
  covered the loss. In a simulation of their workload, 52% of single dropped
  changes leave no trace at the end, and 89% when the workload truncates.
- **They cannot be reused.** The workload and the comparison are tied to one
  table and to killing the process.

## Goals

- A shared test harness that runs the real `slip-stream` binary, applies random
  changes to the source, and compares the copy with the source at checkpoints.
- Proof that it catches a dropped insert, a dropped update, and a dropped
  delete.
- A failure that says which seed, which checkpoint, and which rows.
- The kill tests use the same workload and comparison.
- Later slices can bring their own tables, their own query, and their own
  disturbances without changing the harness's core.

## Non-goals

- Models, more types, lag, and more than one table. Slices 1.6, 1.7, 1.9, and
  2.3 add them on top.
- Checkpoints between kills. Slice 1.8 adds them.
- The `jsonl` destination. The kill tests already compare every transaction in
  the file, which is stricter than a checkpoint.
- Long runs (slice 4.11), and a standalone tool that can be pointed at any two
  databases.
- Dropping a row of the fill, a truncate, or a whole transaction on purpose.

## Anti-goals

- A pass that proves nothing, such as one where the workload changed no rows.
- A failure caused by a slow copy and reported as a wrong one, or the reverse.
- A test that fails now and then with nothing wrong.
- Test-only code or switches in the shipped binary.
- A slow suite.

## Decisions and approaches considered

### Compare at checkpoints

Decided by the project owner, from two options Claude laid out.

- **Once at the end:** simplest and fastest, but a pass can hide a lost change.
- **At checkpoints (chosen):** the writer pauses every few dozen transactions,
  the copy catches up, and the two are compared.

A dropped change leaves no trace when a later change to the same row, or a
truncate, comes before the next comparison: slip-stream writes whole rows, so
the later one repairs the copy. The simulation of the kill tests' workload
gives, for a single dropped change:

| Compared | No trace | No trace, with truncates |
|---|---|---|
| Once at the end | 52% | 89% |
| Every 30 transactions | 4.2% | 13.3% |
| Every transaction | 0.2% | 0.5% |

Added after the project owner asked what is done about the rest: **one short
run compares after every transaction.** What still leaves no trace there is
covered within its own transaction, and readers never see that, since they only
get whole transactions. The other runs keep 30 transactions to a checkpoint, so
that many transactions share one write to the copy, as they do under load.

### How slip-stream runs, and how a change is dropped

Decided by the project owner, from three approaches Claude laid out.

- **A. A shared test module that runs the real binary (chosen).** A trigger on
  the destination table skips one chosen write. It tests what ships, and the
  kill tests can share the harness. The drop happens at the very last step, and
  only a Postgres destination can have one.
- **B. The engine inside the test process,** with a wrapper that throws a change
  away. It is closer to a real bug and works for any destination, but it skips
  the binary's own startup path, and it cannot be killed like a process.
- **C. A standalone tool** for any two databases. It needs its own options and
  reporting, and nothing needs it before item 4. It can be built from A's parts.

A hidden switch in slip-stream was ruled out because it would ship to users.

## The harness

The rest of this document is Claude's proposal unless it says otherwise.

It has two parts that know nothing of each other's details:

- **The workload** makes batches of SQL transactions from a seed. It knows the
  table. It also supplies the two marker statements that steps 2 and 4 below
  run, so a later slice can choose a marker that suits its own tables.
- **The core** runs a batch, waits for the copy, compares, and reports. It is
  given the source query, the copy's schema and table, and the key columns. It
  does not know the workload's table.

A test drives the core one checkpoint at a time, so it can act in between. The
drop tests use this to install their trigger. Later slices use it to kill the
process or stop a server.

A checkpoint returns its result as a value. It does not panic on a mismatch, so
the drop tests can check what it found.

### One checkpoint

1. The writer commits the batch's transactions, one after the other, on one
   session.
2. The harness makes sure its marker row is in the source table, since a
   truncate may have removed it. The marker row has a fixed id the workload
   never uses.
3. It reads `pg_current_wal_lsn()`. Everything so far is at or before it.
4. It updates the marker row to the values it already has. Postgres still
   sends this update, so slip-stream's position moves past the one just read
   even on a quiet server, and the data is the same whether or not it has
   arrived.
5. It waits until `_slip_stream_progress` has `phase` `current` and a
   `position` past the one from step 3. slip-stream writes the position in the
   same commit as the rows, so every change of the batch has then been applied.
6. It compares once, without retrying.

Because the wait does not look at the rows, a slow copy and a wrong copy fail
differently: "did not catch up within 30 s" and "rows differ".

The first batch starts before slip-stream does. The slot is older than the
batch, so its changes always run through the catch-up. Some may also land during
the fill, but a fill this small can be over in a few milliseconds, so no test
relies on that. The kill tests already cover changes during a fill.

### The comparison

- The source side is a query. For this slice it selects every column of the
  table. Slice 1.6 passes the model's SQL.
- The copy side selects the same columns from the copy.
- Every value is compared as Postgres's text form, on sessions with the same
  settings.
- Rows are matched by the key columns. A row is missing, extra, or different. A
  key that appears twice on either side is also a difference. The copy's
  primary key rules that out today, but the source query of a join may not.

### What a failure says

```
seed 1798389: checkpoint 7 of 20 (transactions 181 to 210): 1 row differs
  id 412: the copy has 412, 5, "abc", ...; the source has 412, 9, "xyz", ...
repeat with SLIP_STREAM_TEST_SEED=1798389
```

It shows the first ten rows, with long values cut, as the kill tests do now. It
also shows slip-stream's stderr.

The seed repeats the workload exactly. It does not repeat the timing, such as
which transactions share a flush.

## The workload

It moves out of `tests/kill.rs` and keeps its mix: transactions of 1 to 20
statements; upserts, updates, key changes, and deletes; one transaction in
twenty rolled back; NULLs, long values, and characters that need escaping; and
truncates when a test asks for them. Two things change:

- **Every write stamps its row.** A new `stamp` column gets a number that is
  different for every statement. Without it, an update that happens to write
  the values already there could be dropped and nobody could tell.
- **About half of the ids start with a row** in the harness's own tests, so
  that inserts, updates, and deletes all find real work. The kill tests keep
  their 40,000 rows, which make the fill last long enough to be killed.

The workload also records, for each batch, which ids changed, how, and how many
times. The drop tests choose from this.

## Tests

- **The whole-table copy passes.** Three runs over 3000 ids. Each prints how
  many rows and transactions it checked.
  - Two of 20 checkpoints of 30 transactions, one with truncates and one
    without. They fail if a batch changed nothing.
  - One of 40 checkpoints of a single transaction, without truncates. One
    transaction may change nothing, because it was rolled back or found no
    rows, so this run fails only if all of them together changed nothing. Each
    checkpoint waits about 100 ms for slip-stream's flush, so it should take
    about 5 s.
- **A dropped change is caught.** One test each for an insert, an update, and a
  delete, without truncates:
  1. Run two checkpoints. Both must pass.
  2. Pick at random, from the third batch, an id changed exactly once in it, by
     the wanted kind of change. A key change does not count as any of the three.
  3. While the writer is paused, put a trigger on the copy that skips the first
     write to that id and records that it did.
  4. Run the third checkpoint. It must fail with exactly one row, that id, with
     the right contents on each side: no row in the copy for the insert, the old
     row for the update, and no row in the source for the delete.
  5. The trigger must have recorded exactly one skipped write.
- **The comparison itself** has unit tests: equal, missing, extra, different, a
  NULL against an empty string, and a key that appears twice.
- **The kill tests** use the shared workload and comparison. The Postgres ones
  wait for the last position as a checkpoint does, then compare. Their kills,
  their pacing, and what they prove stay as they are.

The trigger is one `BEFORE INSERT OR DELETE` row trigger whose function returns
NULL. slip-stream upserts with `INSERT ... ON CONFLICT`, so this covers updates
too. It was tried on Postgres 14 and 19 and skipped exactly one write of each
kind. The function and its record live outside slip-stream's schema.

## How later slices use it

| Slice | Adds |
|---|---|
| 1.6 | The model's SQL as the source query. |
| 1.7 | A workload whose table has a column of every type. |
| 1.8 | Kills between and during checkpoints. |
| 1.9 | The harness's own measure of lag. |
| 2.3 and later | Workloads over several tables, and join queries. |
| 4.5, 4.6 | Stopping the destination, and restarting the source. |

None of this is built now. It is here to check that the split holds.

## Done when

Everything below holds on Postgres 14 to 19.

- The harness passes for a whole-table copy, with and without truncates, and
  with a checkpoint after every transaction.
- A dropped insert, update, and delete each fail at the checkpoint they belong
  to, and the failure names the row.
- The kill tests pass on the shared workload and comparison.
- `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and
  `cargo test` pass.
- The builder reports the suite's duration before and after, and its five
  slowest tests. If the harness's test binary takes more than about 10 s to run,
  the builder says so and the project owner decides on sizes.

## Constraints

- Nothing in `src/` changes.
- No new dependencies.
- The harness runs on the throwaway servers the tests already use, with the
  destination as a second database on the source's server.
- The secret rules from slice 1.1 hold: no known password in any output.
- Never call `std::env::set_var`.

## Known limits after this slice

- In the runs of 30 transactions to a checkpoint, a dropped change that a later
  one in the same batch covers goes unnoticed: about 4% of them, or 13% with
  truncates, in the simulation. The run that compares after every transaction
  closes this for all but changes covered within their own transaction, but it
  makes only about 400 changes. A new seed for each run tries new cases.
- The simulation started with every row present, and the harness starts with
  about half, so its own figures will differ a little.
- The drop tests show that the comparison catches a lost change. They do not
  show that every place in slip-stream that could lose one is exercised.
- Source and destination are always the same Postgres version.

## Left to the builder

- Module layout, names, and types.
- How the first batch is paced against slip-stream's start.
- The marker row's id, and whether the kill tests' own last row stays.
- The exact wording of failures.
- The sizes above, if smaller ones still prove each property.

## Changes to other documents

Made together with this design, in `docs/first-release.md`:

- **1.5:** the comparison happens at checkpoints during the run, not only at the
  end, and the kill tests share the harness.
- **1.8:** adds checkpoints between kills to its row.
- **A new known limit, and 4.7:** the publication is checked only at startup, so
  changes it stops publishing while slip-stream runs are missed without an
  error. This was found by reading the code while designing this slice and has
  not been tested. The harness does not cover it. Slice 4.7 fixes it.
