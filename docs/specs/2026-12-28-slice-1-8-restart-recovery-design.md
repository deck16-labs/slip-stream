# Slice 1.8: Restart and crash recovery

Status: design, approved by the project owner on 2026-12-28. Written by Claude. The owner
decided three things: a lost state folder means starting over, the state stays on local
disk for now, and everything the engine needs to resume moves into the state file. In
review they also objected to a destination that knows how its rows were made, which led to
"What a destination knows". The other decisions here are Claude's calls.

From `docs/first-release.md`:

> **Delivers:** A local state store (redb behind the storage interface) for engine
> state, saved together with the source position. [...] It also makes positions opaque to
> everything but the source, takes the Postgres timeline out of the shared stream
> identity, and moves the resume checks (the file's F4, F6, and F7, and the
> destination's D12 to D15, with their start-over steps) from the destinations to the
> source side, before mirrors save positions too.
>
> **Done when:** The harness passes with the process killed at random points and
> restarted, with checkpoints between the kills.

## Intent

From slice 2.1 on, slip-stream keeps table mirrors on disk. They are only right if they
are saved together with the position they are at. This slice builds that saved state and
the rules for resuming from it while the state is still small.

It also ends the arrangement where each destination knows what a Postgres slot or timeline
is, and how its copies are made: from which source tables, by which SQL. A new destination
should not have to.

## Goals

- One state file holds everything the engine needs to resume.
- Killed at any point, slip-stream resumes with nothing lost and nothing applied wrongly.
- Only the source knows what a position means, and only the source judges whether its
  stream can go on.
- The checks on models, tables, and the slot exist once, for every kind of destination.
- A destination knows its copies, and nothing of how their rows come about.
- An ordinary crash of the source stops neither kind of destination.

## Non-goals

- Table mirrors and indexes (2.1, 2.2).
- Keeping the state anywhere but on local disk. See "Deferred".
- Rebuilding a lost state from the destination or the source.
- Going on with changed models (item 3), after a failover (4.6), or after a source
  column change (4.7).
- Upgrading copies and change files of earlier slices.

## Anti-goals

- A state that is ahead of the destination.
- A position confirmed to the source that is not yet saved in the state file.
- Resuming on a state that belongs to other copies.
- Steps to start over that leave one out, or that delete another pipeline's state or
  copies.

## Terms

| Term | Meaning |
|---|---|
| State file | `state.redb` in `state_dir`. |
| Saved position | The position the state file holds. |
| Destination's position | The position the destination holds durably. |
| Slot's position | The position the source has been told it may forget changes up to. |

## Decisions and approaches considered

### When the state folder is lost

Decided by the project owner.

- **Refuse, with the steps to start over (chosen).** The state file is the only home of
  what the engine needs. Losing the folder means copying every table again.
- **Resume from the destination.** The destination would go on recording everything, and
  the state file would be a second copy that has to agree with it. It would work only
  until 2.1, because a lost mirror means reading its table again anyway.

### Where the state is kept

Decided by the project owner: on local disk for now. They also said that slip-stream
cannot refuse a lost folder without offering a durable place for the state, such as S3.
Nothing ships before item 4, so this is decided before the release and not in this slice.
See "Deferred" for what was found.

### How much moves into the state file

Decided by the project owner.

- **Everything the engine needs to resume (chosen).** The model and table checks then
  exist once.
- **Only the position and the source's own records.** A smaller change. But 2.1 needs
  the tables' columns in the state, and 3.1 the models, so the rest would move soon.

### What a destination knows

Raised by the project owner in the review of this design: a destination that keeps a table
of models, their source tables, and their progress mixes concerns. What follows from it is
Claude's proposal.

- **Only its copies (chosen).** The engine gives it, for each copy, a name, the columns with
  their types, and the key; and then rows, deletes, and truncates of a copy. It never sees a
  model's SQL, a source table, or a source row's key. The numbered flushes under "Saving and
  confirming" make this possible: they are all it has to remember of the fill.
- **A status table of models beside the copies,** as since slice 1.6. Readers could follow the
  first copy in SQL, table by table. But it is the engine's progress, written into a place
  that belongs to the destination, and each new kind of destination would have to do the same.

What readers lose is `phase` and `rows_read` for each model. The log has the same progress,
and the metrics endpoint of slice 4.8 will. What they keep is what a destination can say of
itself: a copy that has its real name is live, and `last_commit_at` tells how fresh it is.

### Which is saved first

Claude's call, shown to the project owner.

**The state file never gets ahead of the destination:**

```
slot's position  ≤  saved position  ≤  destination's position
```

This matters once there are mirrors. When a row is deleted on the source, the change
names only its key. The mirror's old row says which joined rows must go. If the mirror
were saved first and slip-stream died before the destination had the change, the next run
could no longer find those rows, and they would stay in the copy for good.

The other order is safe. The next run replays from the saved position, brings the state
up to date, and writes nothing until it is past the destination's position.

### What a position is

Claude's call.

- **A fixed-size value that sorts in stream order (chosen).** The source makes it, and
  everyone else may only copy it, compare it, store it, and read it back. It is written as
  hexadecimal digits of a fixed length, so that its text sorts in the same order. Only the
  source can turn it into what a person knows, such as `0/16B3748`.
- **A type that each source defines for itself.** Every destination and the engine would
  become generic over it, and a pipeline with two kinds of source would not fit.
- **Text that only the source can compare.** A file or a table could then not say which of
  two positions is later without asking the source.

Messages and logs go on showing Postgres's form. The change file's markers and
`_slip_stream_progress` show the new one.

## The state file

**Contents:**

| What | Used for |
|---|---|
| Format version | Telling an older state file apart |
| Pairing ID | Telling whose copies the state belongs to |
| Whether the destination was made | Telling a dropped copy from a start that was cut short |
| The number of the last fill flush saved | Telling a destination that lost rows of the fill |
| The stream's names: server, database, slot | Refusing another stream |
| The models and the source tables, as recorded since slice 1.6 | Refusing changed ones |
| How far the fill is: for each table, the last key, the rows read, and whether it is done; then the fill's end | Resuming the fill |
| The saved position | Resuming the stream |
| The source's own records | The source's checks. The engine stores them and does not look inside. |

For Postgres, the source's own records are the timeline, the slot's position when the
pipeline was made, and every position confirmed in the last 7 days. The 7 days count from
when the slot was last seen at the position or told it, in any run. Otherwise a pipeline
that was stopped for 8 days would drop the slot's own position at its first save, and a
crash right after that would look like a replaced slot.

**The storage interface** is narrow: named tables of byte keys and values, reads by key
and in key order, and writes that become durable together or not at all. Only its redb
implementation knows redb. It has what this slice uses and nothing more.

**The file:**

- One process has it open at a time. redb locks it.
- Only the user slip-stream runs as can read it (mode 0600). It holds key values of the
  customer's rows, and from 2.1 on whole rows. Claude's call.
- It holds no password.
- **It is made under another name,** with the first save in it, and gets its own name once
  it is on disk. redb needs two flushes to make a file, and one killed in between is no
  redb file. So a `state.redb` that cannot be read is always damaged (T1), and never one
  that was cut short. It must not replace a file that another process made meanwhile.
- It is a file of one machine. The guide says to put `state_dir` on a disk that outlasts
  the process, and not on a network share such as NFS.

## What a destination keeps

**Postgres:** the copies, and

- `_slip_stream_progress`: the format version, the pairing ID, the stream's names, the
  destination's position, `last_commit_at`, whether the copies are live, and the number of
  the last fill flush.
- The names of the copies and of the types it made, so that the steps to start over can name
  what to drop, also when the state is lost. The types keep their definitions, as today.

`_slip_stream_models`, `_slip_stream_tables`, and `_slip_stream_confirmed` go.

The stream's names are there so that a message can say whose copies these are. The
destination stores them and does not look inside.

**Change file:** the header has the format version, the pairing ID, the stream's names, and
each copy's name, columns with their types, and key, for whoever reads the file. The source
tables, the SQL, `timeline`, and `slot_start` go. The markers of the fill have the flush's
number in place of a source table and a key. The one that ends the fill, `commit`, and
`progress` stay, with positions in the new form. Change lines stay as they are.

Both get a new format version. Earlier copies and files are refused with the steps to
start over, as in slices 1.4, 1.6, and 1.7.

A destination still checks what only it can know: that its copies are there and have the
right columns (D16, D17), its types (D22, D23), and its format (D19, F8). It reports how
far it is and leaves the judgment to the engine and the source.

## Saving and confirming

While streaming, in this order:

| Step | If slip-stream dies right after it |
|---|---|
| 1. The destination makes changes and its position durable. | The next run replays from the saved position and writes nothing the destination has. |
| 2. The state file saves the position and the source's record of it, together. | The slot is behind, at a position the source's records know. |
| 3. The source is told. | Nothing is left to do. |

- The saved position only moves to a point that the engine has processed itself and the
  destination holds durably. After a restart it does not jump to the destination's
  position. It gets there by replaying, because mirrors must see those changes.
- Step 2 happens when step 3 is due, which is at most once a second. A change reaches the
  destination before that, so the state file does not delay it.
- On a quiet source, the saved position and the slot go on moving as they do today.
- A failed save stops slip-stream, and nothing is confirmed.

During the fill, the state file saves how far each table is after the destination has made
the rows durable, about once a second and at the end of each table. The next run resumes
from what the state file says. What the destination has beyond that is dealt with as
follows:

- **Postgres:** the rows are read and written again. That gives the same copy, because the
  copies are still hidden and the replay that follows starts before the fill.
- **Change file:** the file is cut back to the marker the state file names, so each row is
  in it once.

A destination can also have less than the state file says, for example after a failover to
a replica that was behind. During the fill there is no position to tell. So the engine
numbers the flushes of the fill, the end of each table included, and goes on counting
after a restart from the higher of the two numbers. The destination makes the number
durable with the rows, and the state file saves it after, together with the table and the
key it stands for. A destination whose number is lower than the saved one has lost rows,
and is refused (T7), during the fill and after it. In a change file, the marker that the
state file names is missing then. Without this, the fill would go on after rows the copy
no longer has. Claude's call: refusing, and not resuming from where the destination is,
because the mirrors of 2.1 would be past it.

The change file's recovery starts from the saved position in place of the slot's. It reads
back from the end to that marker, and forward again to the last whole transaction. It can
stop looking at the first marker before the saved position, so the limit of a million
markers goes.

## Starting

1. Open the state file, or see that there is none.
2. Connect to the destination, then to the source, with their checks as today.
3. Compare the stream's names with those in the state file, and with those in the
   destination (T8).
4. Pair the state with the destination, by the table below.
5. Compare the models and the source tables with the state.
6. Let the destination check its copies.
7. Compare how far the destination and the state are, and let the source judge both
   against its slot.
8. Resume, or start the fill.

Nothing is written until step 8, apart from making a new pipeline. The names come first
because a config copied from another pipeline can still point at that one's folder or
schema. Then no message may tell the user to delete what is there.

| State file | Destination | What happens |
|---|---|---|
| none | empty | A new pipeline. |
| none | copies | Refused: the state is lost (T4). |
| there | copies with its pairing ID | Resume. |
| there | copies with another ID | Refused: the state belongs to other copies (T5). |
| there, destination made | empty | Refused: the copies are gone (T6). |
| there, destination not made yet | empty | A start was cut short. Make a new pipeline in its place. |

**A new pipeline** gets a random pairing ID. The state file is saved first, then the
destination is made with the ID, then the state file notes that it was. A crash between
two of these steps ends in one of the rows above, and none of them needs a person.

## Checks

New, for the state. The letter is T, because R1 to R7 are the source's errors while
running.

| # | Check | The message includes |
|---|---|---|
| T1 | The state file cannot be opened, read, or written, or is damaged. | the path and the reason |
| T2 | Another slip-stream process has the state file open. | the path, and that each pipeline needs its own `state_dir` |
| T3 | The state file has a format this version does not know. | both versions |
| T4 | The destination has copies and there is no state for them. | that `state_dir` may point at the wrong folder, and the steps to start over |
| T5 | The state belongs to other copies. | both places, and to correct `state_dir` or the destination. No steps, because one of the two may be another pipeline's; it names the guide's "Starting over" for the case that both are this one's. |
| T6 | The state is there and the copies are gone. | that the destination's settings may have changed, and the steps to start over |
| T7 | The destination has less than the state file says: its position is before the saved one, or its fill is. For example after a restore of the destination. | what each has, and the steps to start over |

Moved, once for both kinds of destination:

| Now | Was | Check | Where |
|---|---|---|---|
| T8 | F2, D11 | The state or the copies were made for another server, database, or slot. As today, the message has no steps to start over. It says that each pipeline needs its own `state_dir` and destination. | engine |
| T9 | F9, D20 | The models are not the recorded ones. | engine |
| T10 | F10, D21 | A source table's key or a column a model reads changed. | engine |
| S27 | F7, D12 | The source's timeline is not the recorded one. | source |
| S28 | D13 | The source's WAL ends before the destination's position. | source |
| S29 | F4, D14 | The slot's position is past the saved position. | source |
| S30 | F6, D15 | The slot is behind the saved position, at one slip-stream never confirmed. | source |

- S30 keeps D15's rule from slice 1.3, for both kinds of destination: the slot must be at a
  position in the source's records, at the slot's first one, or before all of them. F6's
  own rule goes, and its false alarm after a source crash with it. That was planned for
  slice 4.6.
- A change file gets S28, which only the Postgres destination had.
- S29 also catches a state folder restored from an old backup.
- S28 on a standby waits. A standby that has just restarted can take connections before it
  has replayed all that it sent slip-stream earlier. So S28 asks again for up to 30 s
  before it refuses, and its message says that the standby may only be behind. A primary
  is refused at once, as today.

Messages keep today's wording where a check moves, and say "the state" or "the copies"
where they said "the file".

For example, T4:

```
error: schema search has copies slip-stream made, but /srv/slip/state has no state for them. If the state folder was moved, point `state_dir` at it. Otherwise start over.
  To start over, delete the state file, if it is there:
    rm -f /srv/slip/state/state.redb
  then in the destination:
    DROP TABLE IF EXISTS search.orders, [...];
  and on the source:
    SELECT pg_drop_replication_slot('slip_stream_app');
    SELECT pg_create_logical_replication_slot('slip_stream_app', 'pgoutput');
```

### Starting over

The steps have three parts now: the state file, the destination, and the source. Each part
is worded by the side that knows it, and one place puts them together. Every message that
gives the steps gives all three, also those of the source that today only say "start the
destination over too" (such as S20 and S21). T5 and T8 give none, as said above.

Someone who does only some of the steps is told the rest: a state file without copies is
T6, and copies without a state file are T4. A slot that was not made again is not noticed,
as today.

## Contract changes

Their shape in code is the builder's call.

- **The stream's identity** is its names alone. The timeline, the slot's position, and the
  WAL's end stay inside the source.
- **The source** gets three new duties. It says what it wants remembered when a pipeline
  is made, and with each saved position. At a start it is given its own records, the
  saved position, and the destination's position, and says whether the stream can go on.
  And it writes a position the way a person knows it.
- **The destination** no longer gets the plan. When it opens, it is told the pairing ID, the
  copies it is to hold, and where the state stands: new, filling and after which flush,
  catching up and to which position, or current. It returns how far it is itself: its
  position, and the number of its last fill flush. During the fill it gets rows for its
  copies and numbered flushes, and is not told which source table they come from. It no
  longer gets the stream's position or timeline, and is not told whether a flush will be
  confirmed.
- **Messages** that need both sides are put together by the engine. D22 is one: the
  destination knows which extension it lacks, and the engine that the model could select the
  column as `text`.
- **The engine** owns the state file. It alone decides what to skip, what to save, and
  when to confirm.

## Tests

- **The harness** restarts slip-stream at random: killed between two checkpoints, and
  killed while a batch is being written or caught up with. Every checkpoint must still
  pass, for all of its models, with and without truncates.
- **The kill tests** go on as they are, for both kinds of destination. What they ask of a
  change file stays: every transaction and every copied row once, in order. They read how
  far the fill was from the state file of the run that was killed.
- **Dying between two steps.** A random kill rarely falls between the destination's commit
  and the save. So a test ends the run at each point on purpose: before and after the
  destination's flush, the save, and the confirmation, while streaming, during the fill,
  at the end of a table, at the fill's end, and at each step of making a new pipeline. The
  next run must resume and give the right copy. This runs against the engine with fakes,
  and for the gaps around a save also against both real destinations.
- **The rule itself:** the engine's tests assert after every step that the slot's position
  is not past the saved one, and the saved one is not past the destination's.
- **A replay for the state alone:** when the destination is ahead, the engine processes the
  changes in between and writes none of them.
- **Every row of the pairing table,** and each check T1 to T10 and S27 to S30, with its
  message. For T7, the destination is put back to an earlier copy of itself, once in the
  middle of the fill and once after it. For S29, the state file is.
- **A config copied from another pipeline,** with its `state_dir` or its schema: refused,
  and the message has no `rm` and no `DROP`.
- **A pipeline stopped for 8 days** that dies right after its first save starts again.
- **A state file cut short** while it is made, at each flush, does not stop the next start.
- **A source crash** after which the slot comes back behind, also before its first
  position, stops neither kind of destination.
- **Two processes** with one `state_dir`: the second is refused.
- **The steps to start over** are followed as printed, for both kinds of destination, and
  give a running pipeline.
- **Positions:** their text sorts as they do, and nothing outside the source's module can
  read or make one from an LSN.
- **No secret** and no key value appears in any output.

## Done when

Everything below holds on Postgres 14 to 19.

- The tests above pass, with every existing test that still applies.
- No module outside the Postgres source mentions a timeline, an LSN, or a slot's position.
- No destination's code mentions the plan, a model's SQL, or a source table.
- Both setup guides describe the state folder, the new step in starting over, slip-stream's
  tables as they are now, how to see that the copies are live, and the new header and markers
  of a change file.
- `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test` pass.
- The builder reports how long a save takes, the binary's size, and the suite's duration,
  before and after. If the harness's test binary takes more than about 10 s, the project
  owner decides on sizes.

## Constraints

- One new dependency: redb, at its current version (5.0.1 when this was written). Nothing
  else.
- slip-stream still creates and changes nothing on the source.
- At the destination, nothing outside slip-stream's schema changes.
- The secret rules from slice 1.1 and the rule against customer data in messages hold.
- Never call `std::env::set_var`.

## Known limits after this slice

- Losing the state folder means starting over. So does restoring only one of the state and
  the destination from a backup, or a destination that fails over to a replica that was
  behind. Restoring both from one backup means it too, because the slot has moved on (S29).
- Copies and change files made by earlier slices must start over.
- Until slice 4.8, only the log tells how far the first copy is.
- S30 has D15's limit: it lets a replaced slot through when its position is older than every
  one in the source's records. It can also stop a pipeline that is fine, when a source crash
  brings the slot back to a position it left more than 7 days before.

## How later slices build on this

| Slice | Uses |
|---|---|
| 1.9 | Nothing new. Lag is measured to the destination's commit, which comes before the save. |
| 2.1 | Mirrors are saved with the position, and see the replayed changes. It also decides how redb repairs a big file after a kill: by default it reads all of it, and its quick repair avoids that for slower saves. |
| 3.1 | The recorded models. |
| 4.6 | Nothing is left of F6. A failover is judged in one place. |
| 4.8 | The state file has each model's progress for the metrics endpoint. A dbt adapter, which the design of slice 1.6 had watching a status table, uses that endpoint. |

None of this is built now. It is here to check that the design holds.

## Deferred: a durable copy of the state elsewhere

The project owner wants this decided before the release. What was found in this
discussion:

- **A copy of the state file in a bucket** (S3 and services with its API) was Claude's
  proposal. redb lets the program see every write to its file, so only the changed parts
  need uploading. The rule above gets one more place: the slot's position is never past
  the last copy in the bucket. A copy that is some seconds old then still resumes, because
  the source has every change since. The price is that much more WAL held on the source.
  How much a busy mirror uploads is not known, and has to be measured.
- **SlateDB in place of redb** keeps its data in a bucket itself. It is at version 0.18,
  promises no stable interface, and reads from the bucket whatever its local cache lacks,
  which hurts lag in joins.
- **A network volume** such as EBS under `state_dir` needs no code and works today.

## Left to the builder

- Module layout, names, and types, and the shape of the contracts in code.
- The tables inside the state file, and how values are encoded.
- A position's size, as long as it is cheap to copy and has room for other sources.
- How the pairing ID is made. It must not need a new dependency.
- How a save runs without holding up the async runtime.
- Which of several faults is reported first.
- The names and columns of slip-stream's own tables, apart from `last_commit_at`, which the
  guide documents.
- The exact wording of messages, each pinned by a test.
- How often the harness kills, within the time above.

## Changes to other documents

Made together with this design, in `docs/first-release.md`:

- **1.8:** says what this slice does with the state, and that the state never gets ahead.
- **4.6:** no longer changes F6.
- **4.8:** the backfill progress is per model.
- **Known limits:** the ones above. F6's goes when this slice is built.
- **Decisions waiting:** where the state can be kept besides local disk, before 4.10.
