# slip-stream first release: slices

Status: draft, 2026-12-09. Not yet approved.

The first release is Postgres to Postgres with joins. It covers items 1 to 4
of `roadmap.md`. This document lists every slice needed to ship it.

Slices are taken one at a time, in the order listed. Each one is brainstormed,
planned, and implemented on its own. An entry says what the slice delivers and
how we know it is done. How it is built is decided in that slice's brainstorm.

"The harness" below means the comparison test harness from slice 1.5.

| Item | Slices |
|---|---|
| 1. One table, end to end | 8 |
| 2. Joins with on-disk state | 7 |
| 3. Backfill and model changes | 6 |
| 4. Ready to run for real | 11 |

## 1. One table, end to end

| # | Slice | Delivers | Done when |
|---|---|---|---|
| 1.1 | Project skeleton and configuration | The Rust project and one binary. A configuration file names sources, destinations, and the state directory. Model files load from a directory. Secrets come from the environment. | The binary starts from a configuration file and reports the pipeline it loaded. Each kind of configuration mistake gets a clear message. |
| 1.2 | Live changes from Postgres to a file | The engine follows one Postgres table through logical replication and writes each insert, update, and delete as a JSON line. This sets the first form of the source contract, the Arrow change format, and the destination contract. The table, publication, and replication slot are named in configuration for now. The source's owner creates the publication and slot by following a setup guide. slip-stream checks them at startup and never creates or changes anything on the source. After a stop or crash, the file resumes from where it ends. | Every change to the table appears in the file once, in commit order, with its key, including across kills and restarts. |
| 1.3 | Postgres destination | The engine creates the destination table and applies keyed upserts and deletes to a second Postgres. The copy lives in a schema slip-stream owns there. Readers see whole source transactions, never part of one. Built-in types keep their declared type. | Live changes to the source table show up in the destination table. Applying the same changes twice gives the same result. |
| 1.4 | Initial snapshot and handoff | Rows that already exist are copied first. Live changes then follow without a gap. The slot already exists before the snapshot, because slip-stream does not create slots, so changes are replayed from the slot's position over the snapshot. The snapshot reads the table in key-ordered batches, each a short read, so it holds no long transaction on the source and resumes after a crash. The copy fills under a hidden name and takes its real name in the same commit that makes it current, so readers never see a partial or stale copy. The WAL the slot holds during the fill is reported, and every warning about it gives the steps to fix it. A standby source is supported. | Starting against a table that is being written to gives a destination with no missing rows and no duplicates. |
| 1.5 | Comparison test harness | A repeatable test that runs random inserts, updates, and deletes against the source, and compares the destination with the source at checkpoints during the run, not only at the end. The kill tests share its workload and comparison. | The harness passes for a whole-table copy. It fails when a change is deliberately dropped. |
| 1.6 | SQL models on one table | Model files replace the configured table list. A model selects columns, computes expressions, and filters with `WHERE` over one table, and different models may read different tables. Expressions cover integers, booleans, and equality on text; slice 1.7 adds the other types. DataFusion parses the SQL and computes the rows; slip-stream checks names and types itself. The output key comes from the table's key: its primary key, or its replica identity index. A pipeline can hold several models, which share one position and go live together. | The harness passes for filtered and reshaped models, including rows that move into and out of a filter. Unsupported SQL is refused at startup with a message naming the model and the construct. |
| 1.7 | Postgres type coverage | A defined mapping from Postgres types to Arrow and back. Common types are covered fully. All other types travel as text and are restored at a Postgres destination. Since slice 1.3, built-in types already keep their declared type at a Postgres destination. This slice widens the Arrow mapping and restores the remaining types: enums, domains, composite types, and extension types. Models can then compute and compare with the types it maps, and use text functions and text ordering. | A table with a column of every listed type arrives with identical values, including NULLs and extreme values. Expressions over the mapped types give what Postgres gives. |
| 1.8 | Restart and crash recovery | A local state file (redb behind the storage interface) with everything the engine needs to resume, saved together with the source position. It is saved after the destination has the changes and before they are confirmed to the source, so it never gets ahead of the destination. It also makes positions opaque to everything but the source, takes the Postgres timeline out of the shared stream identity, and moves the resume checks (the file's F4 and F7, and the destination's D12 to D15) from the destinations to the source side, before mirrors save positions too. D15 replaces the file's F6. A destination is told only its copies' names, columns, and keys, and no longer the models or the source tables. A state folder that is lost is refused with the steps to start over. One that belongs to other copies is refused without them, because it may be another pipeline's. | The harness passes with the process killed at random points and restarted, with checkpoints between the kills. |
| 1.9 | Lag measurement | Dropped on 2026-12-29. The benchmark (4.1) measures lag from outside, and the metrics endpoint (4.8) reports it per model. | Nothing to do. |

Known limits with no slice yet:

- Tables with neither a primary key nor a replica identity index are not
  supported. They are common at real companies and need their own design,
  probably insert-only with a generated key.
- Partitioned tables and partitions are not supported.
- A publication that filters a table's rows or columns is refused, because a
  destination must be a copy of the whole table.

Known limit until slice 4.6: after a failover or a restore of the source, a
pipeline must start over. slip-stream detects both cases and refuses to
continue, rather than skip changes.

Known limit until slice 4.7: the publication is checked only at startup. If it
is changed, while slip-stream runs or is stopped, so that it leaves out the
table, a kind of change, or, with a row filter, some rows, Postgres does not send
those changes and the destination misses them without an error. A column list that
leaves out a column a model reads stops slip-stream at the next change instead. A
restart refuses only a publication that is still wrong. The fix is to start over.

Known limits from slice 1.3, the Postgres destination:

- A source column change stops a pipeline with a `postgres` destination until
  slice 4.7. From slice 1.6, only a change to a column a model reads does, with
  either kind of destination. The fix is to start over.
- Generated columns the publication does not publish are missing from the
  copy. Postgres 14 to 17 never publish them, and 18 publishes stored ones
  only when the publication sets `publish_generated_columns`. A stored
  generated column in the table's key is then missing from the copy's key
  too: rows that differ only in it collide in the copy, and a key made only of
  such columns makes creating the copy fail. Slice 1.6 refuses a model that
  reads such a column instead.
- A change the replication stream does not show is not caught: a rewrite that
  keeps a column's type (`ALTER COLUMN note TYPE text USING upper(note)`). The
  copy keeps the old values of rows the source has not changed since. From
  slice 1.6, a column that is dropped and added back with the same name and
  type is caught, at the table's next change or at the next start. The rewrite
  stays unseen, also by the next start, and also when a model only filters by
  the column. The fix is to start over after one.
- The slot check (D15, and S30 since slice 1.8) lets a replaced slot through when
  its position is older than every one in the state file's records, the slot's
  first one included. It can also stop a pipeline that is fine: after a source
  crash, the slot can come back at a position slip-stream confirmed more than 7
  days before and no longer has on record. Postgres saves a slot's position only
  now and then, and an open source transaction holds that back, so this takes a
  source transaction left open for over 7 days.
- A stop request waits while a destination statement waits for a lock, for
  example a `TRUNCATE` behind a long reader query. After a forced kill, the
  old destination session can hold the schema's lock for a moment, so a
  restart straight away may stop with "another slip-stream process is writing
  to schema" (D5); the next try works.
- Readers must not write to the copy, add columns, unique indexes, foreign keys
  pointing at it, triggers, or rules.
- A very large source transaction is applied correctly but slowly, delays the
  transactions around it, and is replayed whole after a crash (slice 4.4).
- A lost destination connection stops the process. Slice 4.5 adds retrying.

Known limits from slice 1.4, the initial snapshot:

- The slot holds the source's WAL while the tables are read, and from slice 2.1
  again while the copies are written. On a busy server with
  `max_slot_wal_keep_size` set, a long fill can lose the slot. The fix is to raise
  the limit and start over.
- The fill reads in key order and is not tuned for speed (slices 2.7 and 4.1).
- A copy appears only once it is current. Until then, readers' queries find no
  table.
- Copies made by slice 1.3, and change files made by slice 1.2, must start
  over.
- A transaction that has committed but is still waiting for a synchronous
  standby is invisible to the fill. If another consumer had advanced the slot
  past such a transaction before slip-stream started, the copy misses its
  changes. Slots made by following the source guide are new, so it does not
  arise then.

Known limits from slice 1.6, SQL models:

- Adding, editing, or removing a model means starting every model over until
  item 3. slip-stream detects it at startup and refuses to continue.
- A row that a model cannot compute, such as a division by zero, stops all
  models. During the first copy, so does an old version of a row that has been fixed
  since, but from slice 2.1 only one that is replayed after the copies are written
  (step 4). The fix is a model that guards against it, and starting over.
- On the first start all models wait for the largest table, and the slot holds
  the WAL of all the fills together.
- With `SELECT *`, a column added to the source makes the next start refuse the
  copy. Naming the columns avoids it.
- A table that other tables inherit from is not supported.
- A table with a deferrable primary key is not supported.
- A few filters that Postgres runs, because it skips a part that would fail,
  stop slip-stream. `NULLIF` around the divisor avoids it.
- A reader of several copies can deadlock with slip-stream when the copies go
  live or the source truncates. If Postgres ends slip-stream's side, it exits
  with an error, and the next start resumes.
- Copies and change files made by earlier slices must start over.

Known limits from slice 1.7, type coverage:

- A `NaN` in a `numeric` with a size, or a timestamp past 294247-01-10 04:00:54, stops
  slip-stream when a model reads its column: Arrow's types have no place for them.
- Arrow has no type for a `numeric` without a size, so it travels as text, marked as a
  `numeric`. A destination that is not Postgres must decide what to make of it.
- `infinity` in a date or a timestamp is the greatest value of its Arrow type. Every
  destination must look for it.
- A `LIKE` pattern that ends in its escape character does not fail, as it does in Postgres.
- Computing with `json`, `jsonb`, `time`, `interval` columns, arrays, and ranges is
  not supported. They can be selected, and most can be cast to `text`.
- UTC is the only time zone in expressions, and it must be written out.
- Text order needs `collate "C"` under most collations, and `lower`, `upper`, and
  `ILIKE` need it under ICU ones.
- The copy's domains have no constraints.
- In a source database whose encoding is not UTF8, a model cannot order texts or use
  most functions on them.
- An extension type needs its extension in the destination. Most can be cast to `text`
  instead, but not those with a cast function of their own, such as `geometry`.
- A `citext` key needs the same locale in both databases.
- Ranges made by the user, and base types without an extension, arrive as `text`.
- An `xml` value arrives without a plain `<?xml version="1.0"?>`, which Postgres does
  not send.
- A batch whose texts come to more than 2 GB in one column ends the process. A batch
  has up to 1024 rows, so this takes very large rows, or a model that makes them so.
  Slice 4.3 gives every buffer a limit.
- Renaming a label of an enum, or changing a composite type's fields, means starting
  over a `postgres` destination.
- Copies made by earlier slices must start over.

Known limits from slice 1.8, restart and crash recovery:

- Losing the state folder means starting over. So does restoring the state, the
  destination, or both from a backup, and a destination that fails over to a replica
  that was behind. Put `state_dir` on a disk that outlasts the process.
- Copies and change files made by earlier slices must start over.
- Until slice 4.8, only the log tells how far the first copy is.
- S27, the check that the source's history went another way, does not wait for a
  standby that restarted from before a timeline change. It can refuse a pipeline
  there that is fine. D12 had the same limit.
- slip-stream cannot tell a source from a clone made of its files, nor a physical
  standby from its primary: they have the same system identifier. When a config was
  copied to such a clone, S27 can print steps that delete the original's state and
  copies. T4 (copies without a state file) and T6 (a state file without copies) need
  no clone for that: when a copied config keeps its slot, their steps delete the
  original's copies or its state, and its slot.

Connection strings: the plan to hand them to the client library's parser was
dropped in slice 1.2. The replication client has no parser, and
`tokio-postgres`'s parser rejects `sslmode=verify-full`. slip-stream keeps its
own parser. See `docs/specs/2026-12-09-slice-1-2-live-changes-design.md`.

## 2. Joins with on-disk state

| # | Slice | Delivers | Done when |
|---|---|---|---|
| 2.1 | Table mirrors | Each source table a model reads is mirrored on disk, keyed by the table's key and trimmed to the columns models use. The mirror is filled by the snapshot, kept current by live changes, and saved together with the source position. It supplies old row values, which removes the `REPLICA IDENTITY FULL` limit. | After random changes and random kills, each mirror equals its source table. Single-table models pass the harness with default replica identity. |
| 2.2 | Join-key indexes | Indexes over mirrors by join-key columns, with a key encoding that preserves order. An index is updated in the same commit as its mirror. | Looking up a join key returns exactly the matching rows after random changes and random kills. |
| 2.3 | Two-table inner join | A model can join two tables on equality. A change on either side finds its matches through the index and produces the right upserts and deletes. The output key is derived from both tables' keys. | The harness passes for inner joins with changes on both sides, including changed join keys and deletes. |
| 2.4 | Left joins | Left joins between two tables, including rows that move between matched and unmatched. | The harness passes for left joins, including the first match arriving and the last match leaving. |
| 2.5 | Joins across three or more tables | Chains and stars of inner and left joins in one model. The working assumption is that no intermediate join results are stored. | The harness passes for three-table and four-table models with changes on every table. |
| 2.6 | Models sharing mirrors | Several models over the same tables share one mirror per table and one index per join key. One source change updates every affected model. | Several overlapping models all pass the harness, and the state holds one mirror per table. |
| 2.7 | Scale check | A run with tables of several million rows, a configurable memory budget, and fixes for whatever the run exposes in snapshot loading and index building. | Joined models over tables of several million rows fill and then run within the memory budget. Fill rate and cost per change are recorded. |

Known limits from slice 2.1, table mirrors. The first copy has four steps: read, catch up,
write, go live.

- The first copy takes longer, because the destination is written after the source is
  read.
- A change file does not have the single transactions made while the mirrors were filled.
- While a source transaction that moved a row with a large value waits for a synchronous
  standby that does not answer, the first copy cannot get past step 2.
- While the same rows with large values get a new key in every round of step 2, that step
  does not end. On a primary a round is over in a moment. On a standby it takes at least as
  long as the replay is behind.
- `state_dir` needs room for the columns that the models read of every row: about twice
  their size, a good three times while the file grows, and four to five times for rows of
  some 20 bytes.
- A process takes up to about 400 MB of memory with a full backlog, and does not give it
  back. A first copy of 2 million rows took 160 MB. Before the mirrors it was 43 MB.
- The mirrors' changes of one source transaction are in memory until it ends. A
  transaction of millions of rows can take gigabytes (slice 4.4).
- The marks of rows whose large values are still missing are not counted in the limit of what
  may wait in memory. A change of most keys of a table with large values during the first copy
  makes many of them, at about 630 bytes each.
- One read of the source takes up to 1024 rows, or 100 when rows are read again, without
  a limit by size: 100 rows of 10 MB are 1 GB in memory, and 1024 are 10 GB (slice 4.3).
- A lookup waits for the disk when the row is not in memory. On a slow disk, a busy table
  whose updates omit values can lag. `REPLICA IDENTITY FULL` avoids those lookups.
- A damaged state file is not always noticed at the start. A damaged row is refused when it
  is read. A row that is missing, or is as it was before an earlier save, is not noticed: a
  copy can then lack it, or have the old one. Damage in what the file has beside the rows,
  such as which values are still missing, can also go unnoticed and put a wrong value into a
  copy. In rare cases, a damaged file ends the process without slip-stream's own error,
  because redb panics twice (3 of 12,000 runs over damaged files).
- A model that cannot compute an old version of a row still stops all models when that
  version is replayed in step 4.
- A delete can still name a row the copy never had, when the model cannot compute the row
  as it was before, in its `WHERE` or in a column. That takes a version that an earlier
  change in the same transaction made.
- All or nearly all rows of a live copy are deleted, and that is committed. Then another,
  large transaction writes rows anew. If autovacuum has looked at the copy between the two,
  Postgres takes it for empty. A batch of deletes can then read all of it, until autovacuum
  comes again. `ANALYZE` on the copy puts it right at once.
- A row filter that is added to the publication while slip-stream runs can put an old value
  into the copy, until slice 4.7.
- Each time the first copy catches up from a standby, it waits until that has replayed what
  it had received: with `recovery_min_apply_delay` for the delay, and while replay is paused
  until it is resumed.
- From a standby without a stream from its primary, because it has just restarted or reads
  from an archive, the first copy can miss a commit whose dropped files take more than 5 s
  to remove.
- A commit made with `synchronous_commit = off` can be lost in a crash of the source. If
  slip-stream had read its rows during the first copy, they stay in the copy. The fix is to
  start over.
- An index that takes the place of the key's, and tells values apart that the column's type
  calls equal, is noticed only at the next start (S31). Until then, the copy can miss rows.
- S31 also refuses a table whose key's index has one of a few operator classes that would do
  no harm.
- State files made by earlier slices, and with them their copies, must start over.

## 3. Backfill and model changes

| # | Slice | Delivers | Done when |
|---|---|---|---|
| 3.1 | Model catalog | The engine records the models it maintains and the state each one uses. At startup it compares the model files with that record and classifies each model as unchanged, new, changed, or removed. Unchanged models resume. The other cases stop with a clear message until their slices land. | A restart with unchanged models resumes with no rework. Each other case is detected and reported by model name. |
| 3.2 | Adding a model over mirrored tables | A new model fills its output from the local mirrors in small pieces between live changes, then goes live. The source is not read. | A model added under live load passes the harness. Existing models stay within the lag target while it fills, as the harness measures it from outside, since slip-stream does not report lag before slice 4.8. The source sees no snapshot. |
| 3.3 | Adding a model that needs a new table | The new table is snapshotted from the source and joined to the live stream while existing models keep running. | Same as 3.2, for a model that reads a table not yet mirrored. |
| 3.4 | Adding a model that needs new columns | When a model needs columns a mirror lacks, that one mirror is rebuilt from the source in the background and swapped in. | Same as 3.2, and existing models on that table run uninterrupted through the swap. |
| 3.5 | Removing a model | The engine stops maintaining a removed model and releases the mirrors and indexes only it used. What happens to its destination table is decided in this slice. | Unused state is gone from disk. The remaining models pass the harness. |
| 3.6 | Changing a model | Defined behavior when a model's SQL changes, including what happens to the destination table when its columns or key change. | A changed model converges to the result of its new SQL. Other models are unaffected. |

## 4. Ready to run for real

| # | Slice | Delivers | Done when |
|---|---|---|---|
| 4.1 | Targets and benchmark | An agreed reference machine and peak change rate. A one-command benchmark that reports lag percentiles, memory, CPU, and disk. | The benchmark produces a baseline report for the release so far. |
| 4.2 | Low lag under light and heavy load | Changes are written immediately when the destination is idle and batched while a write is in flight. | Lag targets are met at light load and at the peak change rate on the reference machine. |
| 4.3 | Bounded memory and backpressure | Every buffer has a limit. The engine slows its reading when the destination falls behind. | With the destination slowed deliberately, memory stays within budget and the engine catches up afterwards. |
| 4.4 | Very large transactions | A source transaction that touches millions of rows is processed in pieces within the memory budget. | A single multi-million-row transaction is applied correctly within the memory budget. |
| 4.5 | Destination outages | When the destination is unreachable or returns errors, the engine pauses, retries, and resumes without losing or duplicating results. | The harness passes with the destination stopped for several minutes under load. |
| 4.6 | Source disconnects and replication slot trouble | The engine reconnects after a source restart. A lost or invalidated replication slot is detected and reported, with a defined way to rebuild. The amount of log the source is holding for the engine is reported. | The harness passes across a source restart. A dropped slot produces the defined behavior. |
| 4.7 | Source schema changes | Defined behavior for added, dropped, renamed, and retyped columns and tables. The working assumption is that changes touching no model are ignored and the rest stop the affected models with a clear error. A publication changed while slip-stream runs, so that it leaves out some of a table's changes, is detected. | Each kind of schema change produces its defined behavior. |
| 4.8 | Metrics and health | A metrics endpoint with lag per model, change rates, state size, backfill progress per model, and replication slot lag. Lag runs from source commit to destination commit. It allows for a source clock that differs from slip-stream's, and it keeps rising while the destination is stalled. A health check. | The metrics agree with the benchmark's own measurements. |
| 4.9 | Model check command | A command that validates the configuration and every model against the live source without running the pipeline. It reports the state each model will need. | Every model error that would stop startup is reported by the check first. |
| 4.10 | Packaging and getting started | Release binaries, a container image, an example pipeline, and a quick-start guide that covers source setup on managed Postgres, building on the source-setup guide from slice 1.2. | Following the guide on a clean machine gives a running pipeline against a managed Postgres. |
| 4.11 | Soak test and release | A 24-hour run with random changes, kills, and outages. | The run ends with no divergence and no memory growth, and the targets are still met. |

## Decisions waiting in slices

These need an answer from the project owner when the slice is brainstormed.

- **3.5:** what happens to a removed model's destination table.
- **3.6:** how a changed model is rebuilt, and whether readers see a gap while
  it rebuilds.
- **4.1:** the reference machine size and the peak change rate.
- **4.7:** how the engine behaves on each kind of source schema change.
- **Before 4.10:** where the state can be kept besides local disk, such as a bucket.
  Refusing a lost state folder is only acceptable once there is such a place. The design
  of slice 1.8 has what is known so far.
