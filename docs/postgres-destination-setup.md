# Setting up a Postgres destination

slip-stream can keep a table for each of your models in a Postgres database. It
owns one schema in that database, writes only there, and changes nothing else
except creating that schema if it is missing. Whoever owns the destination
database does the setup below, once. slip-stream checks it at startup and
refuses to run on a mistake, with a message saying what to fix.

Adding, editing, or removing a model later means starting over: slip-stream
copies the tables of every model again, and readers have no copies until all of
them are current. So begin with the models you know you need, and give models
that change often a pipeline of their own, with its own slot and schema
("Several pipelines on one source" in the source guide).

You need Postgres 14 or later on the destination. The destination must be a
different database from the source, with encoding `UTF8` (or the same encoding
as the source). Another database on the same server is fine.

The names below are examples: `slip_stream` is the role slip-stream connects
as, `search` is both the destination database and the schema slip-stream owns,
and `reader` is an existing role that reads the copies. The models are the two
of the source guide, `customers.sql` and `orders.sql`.

## 1. Create a role

```sql
CREATE ROLE slip_stream WITH LOGIN PASSWORD '<password>';
```

`pg_hba.conf` must let this role connect to the destination database from the
machine slip-stream runs on, as in the source guide. It needs no `REPLICATION`
attribute here: that belongs on the source only.

Put the password in an environment variable, never in the config file.

## 2. Give the role a schema

Pick one way. Either let the role create the schema itself:

```sql
GRANT CREATE ON DATABASE search TO slip_stream;
```

or create the schema ahead and hand it over:

```sql
CREATE SCHEMA search AUTHORIZATION slip_stream;
```

With the second way the role needs no right to create schemas. Either way,
slip-stream writes only inside this schema, and starts only on a schema that
is new, empty, or already its own. A schema that holds tables, views,
sequences, functions, or types slip-stream did not create is refused, so use
a schema made for it.

The role must own the schema, or hold `USAGE` and `CREATE` on it plus every
privilege on the tables in it. Owning it is simpler.

## 3. Let readers see the copies

Each model has a table of its own, named after its file, whatever the source
table is called. With `schema = "search"`, the model `orders.sql` becomes
`search.orders`. Its columns are the model's columns, and its primary key is the
source table's key. Its columns have the types they have on the source; "Types of
your own" below says how.

None of these tables exists until all of them are current. On its first start,
slip-stream makes hidden tables in the same schema, whose names start with
`_slip_stream_fill_`. They stay empty until it has read all the source's tables
into its state folder. Then it writes the copies into them, and applies the
changes made in the meantime. Then it gives every table its real name, in one
commit. So readers never see part of a copy, and all copies appear at once. A
small one waits for the largest. Until then a query on `search.orders` fails,
because there is no such table. The hidden tables are slip-stream's own: do not
read them, change them, or build anything on them. Step 7 says how to see how far
the first copy is, and that the copies are there.

From then on, one source transaction reaches all copies in one transaction. A
query that joins two copies sees all of it or nothing of it.

Give readers `USAGE` on the schema and `SELECT` on the tables in it:

```sql
GRANT USAGE ON SCHEMA search TO reader;
GRANT SELECT ON ALL TABLES IN SCHEMA search TO reader;
```

`GRANT ... ON ALL TABLES` covers only tables that exist now. A grant on a
hidden table stays when the table gets its real name, so you can run it as soon
as slip-stream has made its tables. A `GRANT` that names `search.orders` fails
until the copy has that name.

Cover the tables slip-stream creates later, such as new copies after starting
over, with a default privilege for the role that will create them:

```sql
ALTER DEFAULT PRIVILEGES FOR ROLE slip_stream IN SCHEMA search
    GRANT SELECT ON TABLES TO reader;
```

This affects only tables `slip_stream` creates after it runs, and it needs the
schema to exist. If you chose `GRANT CREATE ON DATABASE` in step 2, the schema
exists only after slip-stream has started once. Run these grants then.

### Types of your own

slip-stream makes the enums, domains, and composite types that the copies need in
their schema, under the names they have on the source: `public.order_status` becomes
`search.order_status`. When two of them share a name, or one has a model's name, it
gets its schema in front: `search.billing_order_status`.

- **Domains come without their constraints and defaults.** The source has checked
  the values already. A copy that checked them again could stop at a row that the
  source accepts.
- **A type from an extension needs the extension.** Install it in the destination
  before you start slip-stream, in any schema that the role may use:

  ```sql
  CREATE EXTENSION citext;
  ```

  Without it, slip-stream refuses to start. If you cannot install it, have the model
  select `email::text`, or leave the column out if the message says so: some types,
  such as PostGIS's `geometry`, have a cast to `text` of their own that slip-stream
  cannot follow. `citext` ignores case by the rules of the database it is in, so a
  `citext` key needs the same locale on both sides.
- **A new label is added by itself.** After `ALTER TYPE ... ADD VALUE` on the source,
  slip-stream adds the label to the copy's enum, in the same place, when it starts or
  when the first row with it arrives. For that it connects again, which takes a
  moment and shows in its output.
- **A few types arrive as `text`:** ranges you made with `CREATE TYPE ... AS RANGE`,
  types that only mean something in their own database, such as `regclass`, and types
  written in C that belong to no extension.

## 4. Add indexes to the copies

slip-stream creates each copy with its primary key and nothing else. Readers may
add indexes, once the copy has its real name. Only the table's owner, or a
member of the owner's role, can create one. The owner is `slip_stream`, so
either connect as `slip_stream`, or make a role a member of it:

```sql
GRANT slip_stream TO indexer;
```

Membership gives every right `slip_stream` has, not only indexing: a member
can also write to the copies and drop them. Grant it only to people you trust to
keep to step 6.

A member uses the role's rights directly, unless the member role was created
`NOINHERIT`. Such a role runs `SET ROLE slip_stream` first. A role that is not
a member, such as `reader`, gets `must be owner of table orders`.

Build indexes with `CONCURRENTLY`. A plain `CREATE INDEX` blocks slip-stream's
writes to the copy until the build ends, which on a big table takes long. The
writes to every other copy wait with it.

```sql
CREATE INDEX CONCURRENTLY orders_customer_id_idx ON search.orders (customer_id);
```

slip-stream ignores indexes when it compares a copy with its model. Starting
over (below) drops them along with the table.

## 5. Create views in your own schema

Readers may create views over the copies, once they have their real names.
Create them in a schema of your own, not in `search`. A view left in
slip-stream's schema counts as an object slip-stream did not create, and after
starting over the schema would be refused.

```sql
CREATE SCHEMA reporting AUTHORIZATION reader;
```

Then, connected as `reader`, so that `reader` owns the view:

```sql
CREATE VIEW reporting.customer_orders AS
    SELECT o.id, o.total, c.name, c.email
    FROM search.orders o JOIN search.customers c ON c.id = o.customer_id;
```

A view depends on the tables it reads, so `DROP TABLE` in the start-over steps
fails while one exists. Drop your views first, and create them again after.

## 6. What not to do with the copies

Any of these can make slip-stream's writes fail, or make a copy wrong:

- Do not write to a copy: no `INSERT`, `UPDATE`, `DELETE`, or `TRUNCATE`.
- Do not add columns, or drop or rename them.
- Do not add unique indexes or unique constraints.
- Do not point foreign keys at a copy.
- Do not add triggers or rules on it.

Add indexes (step 4) and views (step 5) only.

## 7. See that the copies are live, and how fresh they are

A copy is live once there is a table with its real name. All of them get their
names together, so it is enough to ask for one:

```sql
SELECT to_regclass('search.orders');
```

This gives the table's name when the copies are live, and `NULL` before that.
Until then, slip-stream's output says how far it is, about every 10 seconds:

```
info: reading the rows of public.orders, table 2 of 2: about 2000010 rows
info: read 377856 of about 2000010 rows of public.orders, table 2 of 2, 44571 rows a second; the slot holds 29 MB of WAL
info: read 2060010 rows in 52.9 s; catching up to 0/5AC4C698
info: catching up: at 0/5A048560 of the fill end 0/5AC4C698; the slot holds 344 MB of WAL
info: reading 86 rows again whose key changed meanwhile
info: the mirrors are current at 0/5EA023C8; writing the copies
info: wrote 941056 of about 2000010 rows of public.orders, table 2 of 2, 101887 rows a second; the slot holds 77 MB of WAL
info: wrote 2060010 rows in 20.5 s; catching up to 0/64167320
info: catching up: at 0/626C6C00 of the fill end 0/64167320; the slot holds 132 MB of WAL
info: the copy search.customers is live
info: the copy search.orders is live
```

These are the four steps of the first copy ("While the first copy runs" in the source
guide). The mirrors are what slip-stream has of the source's tables in its state
folder.

The rows it counts are those of the source's tables, also while it writes. A copy can
have fewer, because the model's `WHERE` leaves rows out.

If slip-stream stops before the copies are live, its next start goes on in the same
step. Tables that it has read are not read again, and copies that it has written are
not written again.

Once the copies are live, see how fresh they are:

```sql
SELECT last_commit_at FROM search._slip_stream_progress;
```

`last_commit_at` is the commit time, on the source, of the last source
transaction slip-stream applied. It holds for all copies together, and is null
before the first one. Quiet tables leave it unchanged, so an old value means no
changes arrived, not that slip-stream is behind.

You may query this column. The others, and slip-stream's tables
`_slip_stream_copies` and `_slip_stream_types`, are its own bookkeeping. Read
them if you like, but never change any of them.

slip-stream can fall behind after this: nearly all rows of a table were deleted, that
was committed, and then another, large transaction wrote rows anew. If autovacuum looked
at the copy between the two, Postgres takes it for empty. Then run
`ANALYZE search.orders;` as `slip_stream`, or wait until autovacuum comes again.

## 8. Long queries can hold slip-stream up

slip-stream needs a copy to itself for a moment, with an `ACCESS EXCLUSIVE`
lock, in two cases:

- **The source truncates a table.** slip-stream truncates the copies that read
  it.
- **The copies go live.** slip-stream gives every hidden table its real name.
  Anyone who holds a lock on one of them holds up all of them, such as a backup
  with `pg_dump`, which locks every table until it ends.

The lock waits for every transaction that has read the table to end. Until it
gets the lock, slip-stream applies nothing further to any copy, so every later
change waits too. slip-stream sets no lock timeout. Keep queries on the copies
short, or run long reports against a copy of your own.

### Deadlocks

slip-stream locks several copies, one after another, when they go live, and when
the source truncates several tables in one transaction, or one table that
several models read. A transaction that reads several copies locks them one
after another too, also when it is a single query that joins them. If the order
differs, each can wait for the other. Postgres notices, and ends one of the two
with `deadlock detected`:

- If it was your query, run it again.
- If it was slip-stream, it stops with an error. Nothing is lost. Start it
  again, and it resumes.

## 9. `synchronous_commit`

slip-stream confirms a change to the source only after the destination has
committed it. With `synchronous_commit = off`, Postgres reports a commit before
its WAL reaches disk, and a crash can lose commits it already reported, up to
three times `wal_writer_delay` of them (600 ms by default). The source would
have been told to forget changes the copies no longer hold.

So slip-stream turns `synchronous_commit` back on for its own session when the
destination has it `off`. Any other value is kept. This changes nothing for
other sessions.

slip-stream also turns off `statement_timeout`, `lock_timeout`,
`idle_in_transaction_session_timeout`, and (on Postgres 17 and later)
`transaction_timeout` for its session, so a long apply is never cut short.
It turns off `idle_session_timeout` too, so a quiet source never ends its
session.

## The config

Put this in the pipeline file in place of the source guide's
`[destination.out]`:

```toml
[destination.search]
kind         = "postgres"
host         = "search.internal"
port         = 5432
database     = "search"
user         = "slip_stream"
password_env = "SEARCH_PG_PASSWORD"
schema       = "search"
```

```
export SEARCH_PG_PASSWORD='...'
```

`schema` is required. It starts with a lowercase letter, continues with
lowercase letters, digits, and underscores, is at most 63 bytes, and does not
start with `pg_`. The connection keys, TLS included, work as for a source (see
the source guide).

`example/` in this repository holds the whole pipeline of both guides.

The copies go with the state file that slip-stream keeps in `state_dir`: it
cannot go on with one and without the other. "The state folder" in the source
guide says where to keep it, and how much room it needs.

## When a restart is refused

slip-stream records the models it copied and the tables they read, in its state
file. At every start it compares them with the model files and with the source,
and does not go on when they differ. This message and the next go on with the
steps to start over, which are left out here:

```
error: the models are not the ones the copies in schema search were made from:
  edited: orders
  added: paid_orders
  removed: customers
  Put the model files back as they were, or start over.
```

There are two ways on:

- **Put the model files back as they were.** slip-stream then resumes where it
  stopped.
- **Start over,** as below. That copies the tables of all models again, not
  only of the one you changed.

Only what a model means counts. You can change comments, spacing, and the case
of keywords and unquoted names without starting over.

A source table that changed while slip-stream was stopped is refused as well,
when the change is to its key or to a column a model reads:

```
error: public.orders changed on the source since the copies were made: column `total` was numeric(10,2) and is now numeric(12,2). The copies may hold rows that no longer match.
```

The way on is then to start over. "Changing the source's tables" in the source
guide says which changes matter. A type of your own that changed on the source is
refused in the same way, unless it is an enum that only got new labels.

### The state file and the copies

The state file and the copies belong together, and to one slot. When they do not
fit, slip-stream refuses to start and leaves both as they are.

First make sure that they are this pipeline's. slip-stream tells pipelines apart
by the source's server, the database, and the slot, and by nothing else. A config
that was copied from another pipeline and still names its slot passes for that
pipeline. The message then prints steps that delete what the other one has: its
state file or its copies, and its slot. Do not run them. Give the copied config a
`slot`, a `state_dir`, and a schema or a change file of its own. A clone made of
the source's files, and a physical standby, pass for the same server.

If they are this pipeline's, slip-stream has found

- **copies and no state file.** The state folder was moved or lost, another
  volume is mounted there, or `state_dir` names another folder. Bring the right
  one back. If it is lost, start over.
- **a state file and no copies.** The destination's settings changed, its host
  name leads to another server, or the copies were dropped. Put the settings or
  the address right. If the copies are gone, start over.
- **copies that are behind the state file.** The destination was restored from a
  backup, failed over to a replica that was behind, or the address leads to an
  older server. Rows or changes are missing from the copies. Put the address
  right, or start over.
- **a state file that is behind the slot.** It is an older copy, or another
  program has read from the slot. The source no longer has the changes in
  between. Bring the newest state file back, or start over if there is none.
- **a state file that is older than the copies.** It is an older copy too, from the
  time of the first copy. Bring the newest one back, or start over if there is none.
- **a state file or copies of something else:** the state file belongs to other
  copies, or one of the two is of another server, database, or slot. The message
  prints no steps then. "When the message has no steps" below says what to do.

## Starting over

Some problems cannot be repaired in place: a model or a source table changed, a
model could not compute a row, the source failed over or was restored, the slot
was replaced or invalidated, a copy was dropped or changed, the state file was
lost, the destination was restored, or the state file or the copies were made by
an earlier slip-stream. The error message says so, and prints the steps. **If it
prints none, delete nothing,** and read "When the message has no steps" below first.

1. Make your changes first, while readers still have the old copies. Edit the
   models. If they now read another table or column, do steps 2 to 5 of the
   source guide for it. The role and the publication are there already, so a new
   table needs only the grants of step 2, and in step 5 the statement below. If
   the table has a generated column, read "Generated columns" in the source guide
   before you run it: on Postgres 18 and later, it can make the application's own
   updates and deletes fail.

   ```sql
   ALTER PUBLICATION slip_stream ADD TABLE public.items;
   ```

2. Stop slip-stream if it runs, and start it once with the old copies still
   there. It checks the models, the tables, the publication, the slot, and the
   grants before it looks at the copies. Fix what it reports and start it again,
   until what it refuses is the slot, the state file, or the copies themselves:
   as above, or because a copy is gone or was made by an earlier slip-stream. It
   can also stop at the same error as before. The copies stay as they are, and
   the message prints steps 3 to 5 with your names filled in.

   When it refuses the slot, it has not checked the grants yet. Then check
   yourself that the role may read every table (step 2 of the source guide).

   **Go on only if the message printed the steps, and no other pipeline's config
   names this slot.** If slip-stream runs instead, stop it again, and go on only if
   no other pipeline's config names this slot. In any other case the state file or
   the copies can be another pipeline's. Delete nothing, and read "When the message
   has no steps" below.
3. Delete the state file, `state.redb` in this pipeline's `state_dir`:

   ```
   rm -f /srv/slip/state/state.redb
   ```

4. Drop your views on the copies (step 5 of the setup). Then, in the
   destination, as `slip_stream` (the tables' owner) or a member of it, drop
   every model's copy, under its real name and its hidden one, and
   slip-stream's three tables. Then drop the types it made, if there are any.
   The message has the names. Without it, these list the tables in the schema,
   with yours if they are there, and the types slip-stream made:

   ```sql
   SELECT tablename FROM pg_tables WHERE schemaname = 'search';
   SELECT type_name FROM search._slip_stream_types;
   ```

   For the two models of the example:

   ```sql
   DROP TABLE IF EXISTS search.customers, search._slip_stream_fill_customers_c09344de, search.orders, search._slip_stream_fill_orders_325e96ec, search._slip_stream_progress, search._slip_stream_copies, search._slip_stream_types;
   ```

   With a type of your own, such as `order_status`, its copy goes too:

   ```sql
   DROP TYPE IF EXISTS search.order_status;
   ```

5. On the source, drop the slot and create it again:

   ```sql
   SELECT pg_drop_replication_slot('slip_stream_app');
   SELECT pg_create_logical_replication_slot('slip_stream_app', 'pgoutput');
   ```

6. Start slip-stream. It copies every table again. Readers have none of the
   copies until all of them are current. Then run the grants of the setup's step
   3 again unless a default privilege covers them, and create your indexes and
   views again.

Do all of steps 3 to 5. If only the state file or only the copies are gone, the
next start says so and gives the steps again. It does not notice that the slot is
still the old one. But the slot has to be replaced: its backlog would otherwise
replay the changes that caused the problem. Make the new one after you change the
publication, not before: a slot gives each change as the publication was at that
time.

Use the steps from the message when you have it. After you removed or renamed a
model file, it still names the old copies, which the schema holds.

### With a change file

A change file starts over in the same way, with a new file in place of new
tables:

1. Make your changes first, as in step 1 above.
2. Stop slip-stream if it runs, and start it once, as in step 2 above. It
   refuses the old file and leaves it as it is, or it stops at the same error as
   before. **Go on only if the message printed the steps, and no other pipeline's
   config names this slot.** If slip-stream runs instead, stop it again, and go on
   only if no other pipeline's config names this slot. In any other case delete
   nothing, and read "When the message has no steps" below.
3. Delete the state file, as in step 3 above.
4. Move the change file aside, with the `mv` from the message. It has a name that
   no file has yet, such as `changes.jsonl.old2` when there is a
   `changes.jsonl.old`. If you choose the name, take one that is free, because
   `mv` replaces a file. With `-i` it asks first:

   ```
   mv -i /srv/slip/changes.jsonl /srv/slip/changes.jsonl.old
   ```

   You can also delete the change file instead.

5. On the source, drop the slot and create it again, as in step 5 above.
6. Start slip-stream. It writes a new file.

A crash of the machine right after slip-stream made the file can lose its first
line. The next start then says that the file
`is not a slip-stream change file; slip-stream will not write to it`. Check that
`path` names the right file. If it does, delete the file and start slip-stream
again.

### When the message has no steps

slip-stream leaves the steps out when it sees that the state file or the copies
may be another pipeline's. All settings of this pipeline can be right all the
same: in containers, for example, every pipeline can have `state_dir = "/state"`,
and the volume of another one is mounted there. So delete nothing before you know
whose they are. (Steps are no proof that they are this pipeline's: see "The state
file and the copies" above.) How to go on depends on the message.

**It says that something is in use,** or that another slip-stream process writes
there: the state file, the change file, the schema, or the slot. If this pipeline
still runs, stop it. If it has just crashed or was killed, start it again: its last
session can hold these for a moment longer. Otherwise that is another pipeline's, and
is needed: correct the mount or the setting. This is never a reason to delete anything.

**It says what the state or the copies are of:**

```
error: the state in /state is of a stream with slot slip_stream_billing, but the source has slot slip_stream_app. Each pipeline needs its own `state_dir` and destination.
```

The first name is what the state file, or the copies, were made for. The second is
this pipeline's. If the first belongs to another pipeline, then so does the state
file, or the schema or change file, whatever the settings say. Mount the right
volume, or correct the setting or the address that leads there, and start
slip-stream again. Nothing is lost.

A message has only the first name that differs. All names of the copies are in the
first line of a change file, and in a Postgres destination here:

```sql
SELECT source FROM search._slip_stream_progress;
```

`system_id` stands for the server. On a source, this gives its number:

```sql
SELECT system_identifier FROM pg_control_system();
```

Only if the first name is this pipeline's own from before, because you moved it to
another server, database, or slot, start over, if no other pipeline's config names
this slot: do steps 3 to 6 above with the names of this pipeline. The slot it had
before keeps holding WAL, so drop that one too, if it is still there and no other
pipeline's config names it. Do that before step 5, on the server and in the database
where the pipeline was, under the name the slot had there. After step 5, a slot of
that name can be the new one.

**It says that the state belongs to other copies,** that the state file is
damaged, or that the slot was invalidated. If the file is damaged, start slip-stream
again first: it may simply go on, and starting over takes long. When the message comes
again, no name tells whose the state file is. First make sure that the right folder or
volume is at `state_dir`. If it is, the file can still be from before you last started
over, for example because you restored it, or the copies. Move it aside, and do not
delete it:

```
mv -i /srv/slip/state/state.redb /srv/slip/state/state.redb.aside
```

Start slip-stream once more. The copies have no state now, and the message prints
the steps. Before you follow them, make sure that no other pipeline's config names
this slot, or this schema or change file. If one does, or if there are still no
steps, move the file back, and correct `state_dir` or the destination:

```
mv -i /srv/slip/state/state.redb.aside /srv/slip/state/state.redb
```

If you started over, keep the file that you moved aside until all your other
pipelines have started again. One that now finds copies and no state file misses
it: move it back for that one. After that, delete the file, because it holds rows of
your tables.

**It says that `_slip_stream_progress` does not hold the one row slip-stream wrote,**
or has `(none)` where it says what the copies are of:

```
error: search._slip_stream_progress does not hold the one row slip-stream wrote: the table is empty.
```

Something else changed that table, or the first line of the change file, and
slip-stream cannot tell whose the copies are. Find out yourself, for the state file
too. They are this pipeline's if all of this is so:

- The destination's settings lead to the schema or change file that this pipeline
  writes to, and its own folder or volume is at `state_dir`.
- No other pipeline's config names this slot, or this schema or change file.
- What is left in the table, or in the file's first line, names no other pipeline. For
  the table, `SELECT * FROM search._slip_stream_progress;` shows it.

Then start over by hand: do steps 3 to 6 above with the names of this pipeline.
Otherwise delete nothing, and correct the setting or the mount.

**It says anything else.** Then it says what is wrong: a setting or a grant, a server
that does not answer, a full disk, or a state file from a newer version of
slip-stream. Put that right and start slip-stream again. That is no reason to start
over. If the message does tell you to, begin with step 1 of "Starting over" above. If
there is nothing you can put right, check the three points above, and do steps 3 to 6
by hand only if all of them are so.

If you cannot find out whose the state file or the copies are, delete nothing. Give
this pipeline a slot, a `state_dir`, and a schema or a change file of its own.

### After an upgrade

A state file of an earlier slip-stream cannot be carried on, and with it its copies or
its change file. It holds no rows of the source's tables, and slip-stream needs them
now. The message goes on with the steps, which are left out here:

```
error: the state file /srv/slip/state/state.redb was written by an earlier slip-stream (format 1), which kept no mirrors of the source's tables. Start over.
```

Start over with the models as they are:

1. See that the disk of `state_dir` has room for the rows of your tables ("The state
   folder" in the source guide), and that the process may take 500 MB of memory ("The
   config" there). Choose a time that suits your readers. The first copy takes up to twice
   as long as with the version before, and they have no copies until it is done.
2. Stop the earlier slip-stream, and start the new one once. It refuses the state file,
   and leaves it and the copies as they are, so readers still have them. **Go on only if
   the message printed the steps, and no other pipeline's config names this slot,** as in
   step 2 of "Starting over" above.
3. Do steps 3 to 6 of "Starting over", or of "With a change file".
4. If you set `REPLICA IDENTITY FULL` on a table only for slip-stream, you can take it
   back once the copies are live. "Going back from `FULL` to the default" in the source
   guide says how.

#### From before there was a state file

Copies and change files from before slip-stream kept a state file cannot be
carried on either. The message about them names the format, 1 to 4 for copies and 1
to 3 for a change file. It goes on with the steps too:

```
error: search._slip_stream_progress was written by an earlier slip-stream (format version 4), which kept no state file, so slip-stream does not know how to go on from its copies.
```

Start over with the models as they are. For the older formats there is more to do
first:

- **Copies of format version 3** are from before slip-stream restored types. If a
  model reads a type from an extension, install the extension first ("Types of
  your own" above).
- **Copies and change files of format version 1 or 2** are from before slip-stream
  had models. Take the `table` setting out of the config, and write a model for
  the table. The model `select * from orders`, in `orders.sql`, gives the copy
  that `table` gave.

In a change file, a column whose type is a domain over an integer type or
`boolean` was a string before slip-stream restored types. It is a JSON number or
boolean now.

## Retiring a pipeline

Drop the slot on the source, and delete the state file (see the source guide).
The copies stay in the destination until you drop them.
