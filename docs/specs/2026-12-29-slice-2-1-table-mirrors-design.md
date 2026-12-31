# Slice 2.1: Table mirrors

Status: approved by the project owner on 2026-12-29. Written by Claude, and checked once by a
second agent against the code. The project owner decided two things: the copies are written
from the mirrors once those are current, and stream lag matters while the time of the first
copy does not. They were shown the plan for live changes, for the first copy, and for values
that Postgres never sends, and asked for this document. The other decisions here are
Claude's calls.

From `docs/first-release.md`:

> **Delivers:** Each source table a model reads is mirrored on disk, keyed by the table's
> key and trimmed to the columns models use. The mirror is filled by the snapshot, kept
> current by live changes, and saved together with the source position. It supplies old row
> values, which removes the `REPLICA IDENTITY FULL` limit.
>
> **Done when:** After random changes and random kills, each mirror equals its source
> table. Single-table models pass the harness with default replica identity.

## Intent

Joins (item 2) need the rows of every table at hand: when a row of one table changes, the
engine must find its partners in the others without asking the source. This slice builds
that local copy of each table, the mirror.

It pays off before there are joins. Postgres leaves large, unchanged values out of what it
sends, and names a deleted row only by its key. The mirror has both. So a source table no
longer needs `REPLICA IDENTITY FULL`, which costs its owner extra WAL and a change to a
production table.

## Goals

- Each source table that a model reads has one mirror, however many models read it.
- At every saved position, a mirror that is current equals its table at that position, in
  the columns it holds.
- Models work with default replica identity, or an index's, whatever the table's columns.
- The mirror adds as little as possible to stream lag. Saving it adds nothing, unless the
  disk cannot keep up at all.
- Models only ever see rows that existed on the source.
- A delete names a row the copy has, except where that cannot be told.
- A start after a kill does not read the whole state file.

## Non-goals

- Indexes by join key (2.2), and any use of a mirror to join.
- A fast first copy. It gets slower.
- Applying changes while a table is still being read. Slice 3.3 needs that, to add a table
  to a running pipeline.
- Filling a new model from the mirrors of a running pipeline (3.2).
- A memory budget the user can set (2.7), limits for every buffer (4.3), and processing one
  huge transaction in pieces (4.4).
- Upgrading earlier state files and copies.

## Anti-goals

- A mirror that differs from its table without anyone noticing.
- The stream waiting for a save.
- A value that the source never sent, passed on as if it were the row's.
- A model stopped by a row that never existed.

## Terms

| Term | Meaning |
|---|---|
| Mirror | The local copy of one source table, in the state file. It has the columns that the models read, and the key. |
| Omitted value | A value that a change says is unchanged, without giving it. Postgres does this for large (TOASTed) values. |
| Missing value | An omitted value of a row in a mirror that is still catching up, which slip-stream could not fill in yet. |
| Fill end | The position a mirror must reach to be right. Everything a read of the source could have seen lies before it. |
| Copy | A model's table at the destination, as before. |

## Decisions and approaches considered

### Where the first copy comes from

Decided by the project owner.

- **From the mirrors, once they are current (chosen).** The source's rows go to the
  mirrors alone. The changes made meanwhile are applied to them. Then the models run over
  the mirrors, and their rows go to the destination. Models see only rows that existed,
  and slice 3.2 needs this path anyway. The destination is written after the source has
  been read, so the first copy takes longer.
- **From the source, as since slice 1.4.** Rows go to the mirror and the destination
  together, and the changes are replayed over both. The copies go live sooner. But an old
  update that omits a large value would get the newer one that the read found. That row
  never existed, and a model that fails on it stops the pipeline for good.

What follows for a change file: it no longer gets each transaction made during steps 1 and 2
of the first copy. It gets the rows as they are after them, and then every transaction from
there on. Replaying the file gives the same rows as before. Claude's call: a second path only
for change files would be code that no other destination uses.

The owner asked how others do it. RisingWave's materialized views and Materialize's tables
cannot be read until they are filled, as here. RisingWave takes omitted values from its own
stored row, as here. Materialize requires `REPLICA IDENTITY FULL`.

### When the changes made during the fill are applied

Claude's call, shown to the project owner.

- **After it (chosen),** as since slice 1.4. Every change from the slot's position on is
  replayed over what the reads found. Nobody has to know which changes a read already saw.
- **During it, for the part already read,** as RisingWave does. The source could drop its
  WAL sooner. But it has to be worked out for each change whether a read saw it, and a
  transaction that becomes visible late is easy to get wrong. It comes with slice 3.3.
- **One consistent snapshot of all tables,** as Materialize does. It holds a transaction
  open on the source for as long as the reads take. The owner rejected that in slice 1.4.

### How saves and the stream share the time

Claude's call, shown to the project owner. Today the stream waits for each save. A save was
one small write then. Now it carries every row changed since the last one. Measured with
redb 5.0.1 on a mirror of 5 million rows of 200 bytes (2.2 GB), with 64 MiB of cache, on the
project's Mac, for random rows and the file in the operating system's cache:

| Changed rows in a save | A save takes, at the median |
|---|---|
| 1 | 15 ms |
| 100 | 40 ms |
| 1,000 | 100 ms |
| 5,000 | 230 ms |
| 20,000 | 780 ms |

There is one save a second. So:

- **Saves run in the background (chosen).** Changes made meanwhile stay in memory. Reads of
  the file go on during a save: at the median they took under 30 µs, and 7 ms at worst.
- **The stream waits.** It is the simplest, and adds up to a quarter of a second of lag at
  5,000 changes a second.
- **Fewer saves.** Each is larger, and the wait comes less often but is longer. A kill then
  costs a longer replay, and the source holds WAL for longer.

### When the mirror is read

Claude's call, shown to the project owner.

- **Only for a change that needs it (chosen).** See "Live changes". Most changes to most
  tables do not.
- **For every change.** One rule for all, and joins will come close to it. But until then it
  makes every change wait for a lookup that nobody uses.

### Opening the file after a kill

Claude's call, shown to the project owner. Slice 1.8 left it to this one.

- **redb's quick repair (chosen).** Each save also stores what redb needs to open the file
  again. After a kill, the 2.2 GB file opened in 13 ms.
- **Reading the whole file at every start,** as since slice 1.8. That took 2.5 s with the
  file in memory, and grows with the tables. Tens of gigabytes would take minutes from an
  ordinary cloud disk.

The price: a file that the disk or a person damaged is no longer always noticed at the
start. A damaged row is noticed when it is read. See "A damaged file".

### Values that Postgres never sends

Claude's call, shown to the project owner. See "Missing values" for how they come about.

- **Read just those rows from the source again (chosen).**
- **Go on requiring `REPLICA IDENTITY FULL`.** That is the limit this slice removes.
- **Stop when it happens.** A pipeline would fail by chance, and again after starting over.

## The first copy

| Step | What happens | Saved position |
|---|---|---|
| 1. Read | The source's tables are read into the mirrors, in key order and in short reads, as since slice 1.4. Then the source gives the fill end. | stays at the start |
| 2. Catch up | The changes since the start are applied to the mirrors, up to the fill end. Rows with missing values are read again. No model runs, and nothing goes to the destination. | moves, and is confirmed to the source |
| 3. Write | The stream is closed. The models run over the mirrors, and their rows go to the hidden copies, in numbered flushes as today. Then the source gives a second fill end, for the copies. | stands still |
| 4. Go live | The stream starts again at the saved position. Changes go through the models to the copies. At the first flush at or past the second fill end, the copies go live. | moves |

- **Killed in any step,** the next run goes on in that step: in step 1 after the last key
  saved for each table, in step 2 at the saved position, in step 3 after the last mirror
  row that the destination has.
- **The mirrors do not change in step 3.** So the copies are exactly the tables at one
  position, and a resumed run writes from the same rows.
- **Step 3 ends with an `ANALYZE` of the copies,** in the transaction that records its end:
  a vacuum that looked at a copy before its first rows were committed makes Postgres take it
  for empty, and then every batch of deletes can read all of it.
- **The source holds WAL** from the start until step 2 passes it, and from the saved
  position on during step 3 until step 4 passes it. In step 2 it can drop what is applied.
- **Nothing reads the slot in steps 1 and 3.** The warning about the idle-slot timeout (W2)
  and the errors for a lost slot (S20, S21) cover both.
- The destination's position is not there yet in steps 1 to 3. The rule of slice 1.8,
  slot's position ≤ saved position ≤ destination's position, holds from step 4 on. Before
  that, the destination has no change that it could miss.
- The copies stay hidden until they are current, as the owner decided in slice 1.4.

The source gives a fill end only once everything a read could have seen lies before it:

- **On a standby, the end is not the position that it has replayed.** A standby shows what a
  commit did before that position is past the commit. So the end is the position that it has
  received, or, without a stream from its primary, the one that it has replayed once that has
  moved on, or after 5 s if it has not. So without a stream, a commit that takes longer to
  remove its files can be missed. A standby that has crashed starts again from an earlier
  position than it showed before. So the state keeps how far a standby had shown its WAL when
  the rows of step 1 were read, and step 2 catches up at least to there.
- **On a silent source,** step 2 waits up to a second for the server to say that it is at
  the end.

### Why the mirrors are right after step 2

For every key, as in slice 1.4:

- A row that did not change since the start is as some read found it.
- For a row that changed, the replay applies its changes in commit order, and the last one
  wins. That holds for each value on its own: a change that sets a value sends it.
- An update that omits a value leaves the one in the mirror. A read may have found a newer
  value there than the one at the time of the update. Then the change that set it is still
  to be replayed. So the mirror can hold rows that never existed until it reaches the fill
  end, which is why no model runs before.
- An update can be to a row that no read found, because it was deleted before. The row goes
  into the mirror with what the update has, and its delete is still to come.

### Missing values

This does not hold for a row whose key changed. Its values are then sent under the new key,
without the omitted ones. The old key's row in the mirror may not help:

- **It may not be there.** A row moves from key 10 to key 5 during step 1. The reads were at
  5 before the move and at 10 after it, so neither found the row.
- **It may be another row.** After the move, a new row gets the key 10, and the read finds
  that one. Its value would end up in the row 5 for good, and nobody would notice.

So in step 2:

1. While the mirrors catch up to the fill end, an omitted value of a row whose key changed
   is **marked missing**. It is never taken from the old key's row. An update that omits a
   value for a row that is not in the mirror marks it missing too.
2. A later change that sends the value, a delete, or a truncate clears the mark.
3. At the fill end, every row without a mark is exact. That position is saved and confirmed.
   Then the rows with a mark are read from the source again, by their keys, in short reads,
   while no change is applied. That fills only their missing values.
4. After the reads, the source gives a new fill end, and the changes up to it are applied.
   In this round, a value that is omitted because of a key change is taken from the old
   key's row, unless that row was read again in this round or has a missing value. Then it
   is marked again.
5. This repeats from 3 until the fill end is reached and no row has a mark. A round only
   meets the rows whose key changed again within the last one, so there are few. But a round
   stops reading when its rows come to 128 MiB, and those that it did not read keep their
   marks and are read in the next one.

A row that is no longer there under its key when it is read again keeps its mark. The change
that moved or deleted it is before the new fill end.

**The read must see what the stream has already brought.** Postgres can stream a transaction
before other sessions see what it did, and for as long as its commit waits for a synchronous
standby. A read at that moment finds the row that was there before, or none:

- Key 5 holds one row. A transaction deletes it and moves another row to key 5. The stream
  has it, but the read still finds the deleted row, and its value would stay in the mirror.

So a mark also says which transaction last changed the row, in a form that only the source
reads. The source reads a row again only once that transaction is over, as it already does
before it compares a table's columns. Earlier changes to the same key are over by then too,
because Postgres makes two changes of one key wait for each other. slip-stream can itself
be the standby that the commit waits for. That is why the position is confirmed first. When
the transaction is not over within the source's answer limit, the run ends with an error
that says which transaction it waits for and what holds it up, as the one for a table's
columns does today. The next start goes on in step 2.

**The new values and the new fill end are saved together,** with the marks they clear and
which rows were read again. Until the new fill end is reached, such a row can have a value
that is newer than the rest of it. A run that found the new values with the old fill end
would take the mirrors for current.

From step 3 of the first copy on, no mirror has a missing value.

## Live changes

For each change, in the order they come:

1. If the source omitted a value, it is filled in from the mirror's row. For a row whose key
   changed, that is the row under its old key.
2. The models run on the complete row and write to the destination, as today.
3. The change goes into the mirror.

A model never sees that a value was omitted. The change format between the source and the
engine gets a way to say it, and a way to say which key a row had before. Neither names
Postgres.

A change is filled in from the row as it was just before it, with all earlier changes of the
same transaction and batch.

Changes that are replayed for the state alone after a restart (slice 1.8) go through the
same steps, without the destination.

### Deletes

A model with a `WHERE` no longer writes a delete for a row that its filter never let
through. When a source row is deleted, its key changes, or its new version does not pass,
the old row is looked up and the filter runs on it. The delete is written if the old row
passed.

- A model without a `WHERE` needs no lookup: every row of the table is in its copy.
- If the model cannot compute the old row, in its filter or in a column, the delete is
  written, although the copy may not have the row. That takes a version that an earlier
  change in the same transaction made: nobody could read it, so it did not stop the
  pipeline. The delete does no harm if there is nothing to delete.

### Which changes wait for a lookup

| Change | Lookup |
|---|---|
| Insert, or an update that omits nothing, keeps its key, and passes every filter | none |
| Update that omits a value a model reads | the row |
| Update that does not pass a model's `WHERE` | the row |
| Delete, or an update that changes the key, on a table that a model with a `WHERE` reads | the row, under its old key |
| Truncate | none |

A table that is `REPLICA IDENTITY FULL` sends the old row with every change. slip-stream
goes on using it for omitted values, so such a table needs no lookup for them.

A row that changed recently is still in memory. Any other lookup reads the file. It must not
hold up the async runtime, and with it the replies that keep the source's connection open.

## Saving

- Changes go into memory first. A lookup sees them there, then those of a save that is
  running, then the file.
- After a flush of the destination, if a save is due and none is running, everything up to
  that point is handed to one: the mirrors' changes, the position, and the source's records,
  durable together or not at all. The stream goes on meanwhile.
- When the save is done, the saved position moves and the source is told. Slice 1.8's order
  stays: destination, state, source.
- A save is due once a second at most, as today. On a disk that takes longer than a second
  for one, the next save starts at the first flush after it is done, and carries more.
- **A limit:** when the rows waiting to be saved come to 128 MiB, the stream waits between
  two transactions until they are fewer. A transaction by itself can go past the limit,
  because it can be saved only once it has ended. Slice 4.4 ends that. Step 1 begins a save
  at 32 MiB already. It waits for each one, so a larger one gains nothing there: with 2
  million rows of 200 bytes, the first copy took no longer, and the process 158 MB of memory
  instead of 367.
- A save that fails stops slip-stream, and nothing is confirmed, as today.
- A clean stop waits for the running save, then flushes and saves the rest.
- In steps 1 and 2 of the first copy there is nothing at the destination to wait for. The
  mirrors' rows are saved with how far each table is, and then with the position.

## The state file

New in it:

| What | Used for |
|---|---|
| For each source table, its mirror: every row by its key | Lookups, and the first copy |
| The step the first copy is in, and the fill end of the mirrors | Resuming it |
| The position the copies were written at in step 3 | Telling a destination that lost changes (T7) |
| For each source table, the last key read and the rows read | Resuming step 1 |
| How far a standby had shown its WAL when the rows of step 1 were read (`seen`). A primary has none | The fill end after a crash of the standby |
| The rows with missing values, each with the transaction that last changed it, and the rows read again in this round | Resuming step 2 |
| For each source table, the last mirror row that the destination has | Resuming step 3 |

The rest stays as slice 1.8 has it. The file's format becomes 2.

- **A mirror holds the columns that the models read and the key,** as the plan already has
  them for each table. The state already records these columns and refuses changed ones (T9,
  T10).
- **Two rows have the same key when the source writes their keys the same.** The source's
  changes go by that too: an update of a `numeric` key from `1.0` to `1.00` is a key change
  there.
- **Every value comes back from the mirror as it went in,** for every type of slice 1.7.
- **Each row has a checksum behind it in the file,** 4 bytes: the CRC-32C of the length of its
  key there, the key, and its bytes. A save computes it on its own thread, and it is checked
  and taken off where the file is read. Rows in memory do not have it. A save copies its rows
  for that, so while it runs they are in memory twice.
- **A truncate** must not take time for each row of a large mirror while the stream waits.
- **Size:** in the measurement before the slice, the file was about twice as large as the rows
  in it. With the finished code, it was a good three times as large while it grew, and four to
  five times for rows of some 20 bytes. It does not shrink when rows are deleted, but uses
  the room again. The checksums add 4 bytes a row. The file grows in large steps, and with 2
  million rows of 20 or of 200 bytes it was as large as without them.

### A damaged file

- redb's quick repair is on for every save, and the check of the whole file at the start is
  off.
- A file that is no redb file or was cut short is still refused at the start (T1). So is one
  with a damaged header, unless the damage is where it changes nothing that is read, or in
  the one bit that is told of below.
- Other damage shows when that part of the file is read. redb may panic there. A panic of
  redb is caught and ends the run with T1. Only a second panic, while the first one unwinds,
  cannot be caught: the process ends without T1 (3 of 12,000 runs over damaged files).
- redb does not notice all damage, but the checksums do where it is in a row of a mirror. A
  row that does not fit its checksum, or is under another row's key, is not used: the run
  ends with T1. Of 10,000 copies of a file with mirrors, each with up to 64 bytes altered,
  none gave an altered row. Without the check, 1,095 did.
- A row that is missing or old stays unnoticed. It is missing when its key or redb's way to
  it is damaged (in 22 of those copies, but reading all of the file gave T1 for each). It is
  as it was before an earlier save when, for example, the disk has lost the write of a page.
  A copy can then lack the row, or have the old one.
- The checksums guard the mirrors' rows, not the small tables beside them. Damage there is
  noticed only if no such value could be there. Otherwise it can put a wrong value into a
  copy: when the mark of a missing value is altered or gone, step 3 writes the NULL that the
  row has in its place. Or a copy lacks rows, when it is noted that they are written.
- One bit of the header says which of the file's two latest saves counts. If it is wrong, the
  whole file is as it was before the last save, or unchanged, or redb notices it (T1).
- An older file, from that bit or put back by hand, does no harm. The start refuses it if the
  slot was told a later position (S29), if the copies are of a pipeline that a later save
  began (T5), if it is from before the file's first save (T1), or if it is older than what the
  copies hold (T11). Otherwise slip-stream goes on as after a kill before the save that is
  missing.
- A change file is cut back to where an older file is, in every step of the first copy. Tables
  keep what they have. So T11 is for them alone, where rows would be written that are older
  than what they have, or where rows would stay that are gone:
  - The state is in step 1 or 2, and the tables have a flush of the first copy, or a position.
  - The state is in step 3 with a table that is not all written, and the tables have a
    position. Without one they still are as they were written, and the same rows come again.
    With every table written, no row comes again. The changes up to the tables' position go
    into the mirrors alone, and it does not matter whether the copies are live already.
- No kill leads to T11: the state is in step 3 before a copy gets its first row, and in step 4,
  with every table written, before a copy gets a position.
- That bit can do harm if slip-stream was also killed while it wrote to the file, because a
  save uses the room of the one before the last. As a rule, the start or a read then gives
  T1. But rows from different saves can also come together unnoticed.
- A kill or a power cut does not cause any of this: a save is whole or absent. It takes a
  faulty disk, or someone who writes to the file.

## Checks and messages

| # | Change |
|---|---|
| S9 | Goes, with every form of it: a table with large values needs no `REPLICA IDENTITY FULL`. Its number is not used again. |
| R2 | Is now for two cases that a source set up by the guide does not have. See below. |
| S31 | New: the table's key comes from an index that tells values apart that the column's type calls equal, such as one with `text_ops` on a `citext` column. The reads go by the type's comparison, so the copy could miss rows. S9 refused most of these tables before. It is asked at the start only, and prints the steps. |
| T3 | An older state file: the message gives the steps to start over, all three parts. A newer one is refused as today. |
| T1 | Also for a failed lookup, for a damaged row of a mirror, and for a panic of redb. So it can come after days of running, where a new start may simply go on. It says to start again first, and then to move the file aside, no longer to delete it. The next start finds copies without a state (T4) and prints the steps. |
| T7 | A destination that has no position of its own yet is where the copies were written, no longer where the pipeline began. Before step 4 only the number of its last flush counts. |
| T11 | New: the state is older than the copies, for example after an older state file was put back. What was written since then cannot be told from what is to be written again. It prints the steps. See "A damaged file". |
| S28 | Is asked for a new pipeline too, before the destination has its copies. A standby that has crashed can be behind the slot. What is read from it then lacks changes that never come again. So the first start waits for it as any other does. The text says "this pipeline's position" now, because a new one has no copies that could have one. It has no steps there: nothing is made yet. |
| S20 | Compares the slot with the last position slip-stream confirmed, no longer with where the start found it: step 2 moves the slot, and step 4 opens the stream again. |

**R2:**

- **A change omits a value, and the state has no such row,** after the mirrors were current.
  The state then does not match the source, for example because the publication left out
  inserts for a while (a known limit until 4.7). The message says that, and gives the steps
  to start over. It has a second text for a row with a missing value that is not at the
  source when it is read again, while no change up to the new fill end says why.
- **A change omits a key value and does not give the old key.** Without it, nobody can tell
  which row it is. Postgres sends the old key for this since 14.3 of May 2022. The
  message names the table and says to update Postgres to its latest minor release, or to set
  `REPLICA IDENTITY FULL`, and then to start over. It adds which publications make Postgres
  refuse updates on such a table. The builder confirms on 14 to 19 that a current minor
  release sends it, and that a key that did not change is not taken for a changed one there.

The checks for tables that are `REPLICA IDENTITY FULL` by their owner's choice stay: that
`FULL` needs a primary key in slip-stream, and that some publications make Postgres refuse
updates on such a table. Where their steps now offer a way that keeps `FULL` only for large
values, they offer the default identity instead.

## Logs

One line for each step, so that whoever runs slip-stream can see where the first copy is. In
the present style:

```
info: reading the rows of public.orders, table 1 of 2: about 5000000 rows
info: read 5200000 rows in 61.3 s; catching up to 0/1A2B4F0
info: reading 12 rows again whose key changed meanwhile
info: the mirrors are current at 0/1A2B5A8; writing the copies
info: wrote 5100000 rows in 74.0 s; catching up to 0/1A9C3D8
```

Progress lines come every 10 s in each step, with the slot's status, as today. No line has a
value of a row.

## Contract changes

Their shape in code is the builder's call.

- **The source** says for a change which values it omitted, and for a moved row which key it
  had. It gives each transaction a mark of its own that only it can read. It can read given
  rows again, by their keys, once given transactions are over. Its stream can be closed and
  started again in one run.
- **The destination's contract does not change.** The rows of the first copy come as
  before, in numbered flushes. Only where they come from is different, and that is not the
  destination's matter.
- **The engine** owns the mirrors. The models get complete rows, and the old row where a
  filter needs it.
- **The storage interface** allows reads while a save runs. It still has only what is used,
  and only its redb implementation knows redb.

## The guides and other documents

- **`docs/postgres-source-setup.md`:** step 4 (setting `FULL`) goes. In its place, a short
  part says that default replica identity is enough, that `FULL` still works, and how to go
  back to the default on a table that was set to `FULL` for slip-stream. The mentions of
  `FULL` in the other parts follow. "The state folder" says that the file holds rows of the
  tables, how large it gets, and what to do about a damaged one. "The change file" says
  from where on it has every transaction, and its note on deletes is corrected.
- **`docs/postgres-destination-setup.md`:** what follows from the longer first copy.
- **`docs/first-release.md`:** the "Known limit until slice 2.1" paragraph and the line "A
  delete can name a row the copy never had" go. The limits below are added. The line on a
  model stopped by an old row version is narrowed to step 4.

## Tests

- **The mirror equals its table.** The harness compares every mirror with its source table,
  row by row and column by column, at checkpoints where slip-stream was stopped, also after
  runs with kills. A difference names the table and the key's place, and prints the seed.
- **Default replica identity.** The harness's tables have it. Its workload leaves large
  values unchanged in updates and in key changes. Both kinds of destination pass, with and
  without truncates and kills. A smaller run keeps `FULL`, and one a replica identity index.
- **The first copy against random histories.** Against a fake source that knows its table at
  every position: random inserts, updates, deletes, key changes, reused keys, omitted
  values, and truncates, while step 1 reads at random moments. The run is ended before and
  after every save, in every step. After step 2, and at every saved position from then on,
  each mirror equals the table at that position. The fake source streams some transactions
  before its reads see them, as Postgres can.
- **Each case under "Missing values",** by itself: a row that no read found, a key that was
  reused, a row whose key changes again while it is read again, a transaction that the
  stream has and the read does not see yet, and a kill between a read and its save. The
  first three also with a real Postgres, on a primary and on a standby, and the fourth on a
  primary, with another synchronous standby and with slip-stream as the only one.
- **A start in every step** goes on there, with both kinds of destination, and is not taken
  for one that lost something. A destination put back to how it was at the end of step 3,
  while the state has moved on, is refused (T7). An older state file is put back over copies
  that went on, once from each step: it ends right, or it is refused with steps that work
  (T11).
- **No row that never existed reaches a model** in the first copy. The model of this test
  fails on a mix of an old and a new version.
- **A slow save does not hold up the stream.** With a store whose save does not return, the
  destination goes on receiving changes, lookups see them, and nothing is confirmed. At the
  limit the stream waits, and goes on after the save.
- **Lookups** see a row's newest version: in the same batch, from before the running save,
  in the running save, and in the file; after a delete, a key change, and a truncate, too.
- **Deletes and lookups:** each row of the table under "Which changes wait for a lookup",
  for two models of which one has a `WHERE`, and a key change from a row that did not pass
  the filter to one that does.
- **The kill tests** ask of a change file: every copied row once, and every transaction after
  the position the copies were written at once, in order. Replaying it still gives the
  models' rows.
- **Values:** every type of slice 1.7, `NULL`, the empty text, and a text of some megabytes
  come back from a mirror as they went in, also as keys.
- **The file:** a 2 GB file opens in well under a second after a kill. The damage tests of
  slice 1.8 pass in their new form: damage is either told as T1, or the rows read right,
  or, where only redb's full check would find it, the test counts and reports it.
- **Damaged rows:** a row with any byte altered, one that is cut short, and one under another
  row's key are T1. So is one whose border with its key has moved, when a page of rows is
  read. A lookup does not find such a row, as if it were missing. A damaged row that is read
  ends the run in step 2, in step 3 before anything of its page is written, and in the
  stream. No altered copy of a file with mirrors gives a row with a wrong value.
- **Messages:** R2 in both cases, T1 for a panic, and T3 with its steps, which are followed
  as printed.

## Done when

Everything below holds on Postgres 14 to 19.

- The tests above pass, with every existing test that still applies.
- No test sets `REPLICA IDENTITY FULL` except those that are about it.
- `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test` pass.
- The builder reports, before and after: the time from a source commit to the destination's
  commit at a light and at a steady load, with and without lookups; how long a save takes
  for 1,000, 5,000, and 20,000 rows; a lookup with the file out of the operating system's
  cache; the time of a first copy; the state file's size; the binary's size; and the suite's
  duration. If the harness's test binary takes more than about 10 s, the project owner
  decides on sizes. (It took 19 s. The owner had each of its two runs of 20 checkpoints
  split into two of 10, and it takes 12 to 14 s.)
- **Lag:** at a steady load with a save every second, the slowest hundredth of the changes
  reaches the destination no later than before this slice, within what the measurement
  varies by. If it does not, the builder brings the numbers to the project owner.

## Constraints

- No new dependency.
- slip-stream still creates and changes nothing on the source.
- The secret rules from slice 1.1, and the rule against customer data in messages and logs,
  hold. The state file has whole rows now. Only its user can read it, as before.
- Never call `std::env::set_var`.

## Known limits after this slice

- The first copy takes longer, because the destination is written after the source is read.
- A change file does not have the single transactions made while the mirrors were filled.
- While a source transaction that moved a row with a large value waits for a synchronous
  standby that does not answer, the first copy cannot get past step 2.
- `state_dir` needs room for the columns that the models read of every row, about twice, and
  more for short rows (see "The state file").
- The mirrors' changes of one source transaction are in memory until it ends. A transaction
  of millions of rows can take gigabytes (slice 4.4).
- The marks of rows with missing values are not counted in the 128 MiB, and take about 630
  bytes each. Only a change of most keys of a table with large values, during the first copy,
  makes many of them.
- One read of the source takes up to 1,024 rows, or 100 when rows are read again, without a
  limit by size. Step 3 reads 1,024 rows of a mirror at once in the same way (slice 4.3).
- A lookup waits for the disk when the row is not in memory. On a slow disk, a busy table
  whose updates omit values can lag. `REPLICA IDENTITY FULL` avoids those lookups.
- A damaged state file is not always noticed at the start. A damaged row is refused when it
  is read, but a row that is missing, or is as it was before an earlier save, is not noticed.
  Nor is all damage in the small tables beside the mirrors, which can put a wrong value into
  a copy.
- A model that cannot compute an old version of a row still stops all models when that
  version is replayed in step 4.
- A delete can still name a row the copy never had, in the one case under "Deletes".
- All or nearly all rows of a live copy are deleted, and that is committed. Then another,
  large transaction writes rows anew. If autovacuum has looked at the copy between the two,
  Postgres takes it for empty. A batch of deletes can then read all of it, until autovacuum
  comes again, usually about a minute later. `ANALYZE` on the copy puts it right at once.
- State files made by earlier slices, and with them their copies, must start over.

## How later slices build on this

| Slice | Uses |
|---|---|
| 2.2 | Indexes change in the same save as their mirrors, and are looked up in memory first, as mirrors are. |
| 2.3 on | The old row says which joined rows must go. Joins look up far more rows, so the measurements here are their starting point. |
| 2.6 | One mirror for each table is there already. |
| 2.7 | Makes the cache and the limit of 128 MiB part of a budget. |
| 3.2 | Writes a new model's copy from the mirrors, as step 3 does, but between live changes. |
| 3.3 | Fills a new mirror while the stream runs. It needs the approach not chosen here. |
| 4.4 | Lets a huge transaction out of memory before it ends. |

None of this is built now. It is here to check that the design holds.

## Left to the builder

- Module layout, names, and types, and the shape of the contracts in code.
- How rows and keys are encoded, and how the state file's tables are laid out. The order of
  the keys in a mirror need not be the source's.
- How changes are kept in memory, and what counts toward the limit.
- Whether the lookups of a batch run side by side. The measurements decide.
- How many rows are read again at once.
- How a truncate empties a mirror quickly.
- How T3 gets its steps when the older file cannot be read any further.
