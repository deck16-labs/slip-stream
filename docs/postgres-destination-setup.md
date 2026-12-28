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
slip-stream copies the source's rows into hidden tables in the same schema,
whose names start with `_slip_stream_fill_`, and applies the changes made in
the meantime. Then it gives every table its real name, in one commit. So
readers never see part of a copy, and all copies appear at once. A small one
waits for the largest. Until then a query on `search.orders` fails, because
there is no such table. The hidden tables are slip-stream's own: do not read
them, change them, or build anything on them. Step 7 shows how far the copies
have got.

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

## 7. Check how far and how fresh the copies are

One row for each model says how far its first copy has got:

```sql
SELECT model, phase, rows_read FROM search._slip_stream_models;
```

`phase` is one of these:

- `waiting`: slip-stream copies one source table after another, and has not
  come to this model's table yet.
- `filling`: the table's rows are being copied. `rows_read` says how many rows
  of the source table have been read, and grows about once a second. The copy
  can have fewer, because the model's `WHERE` leaves rows out.
- `catching up`: every row of the table is copied. The other tables are still
  being copied, or the changes made in the meantime are being applied.
- `current`: the copy has its real name and follows the source. All models
  become `current` together.

If slip-stream stops before that, its next start resumes where it was. It does
not read a table again that is already copied.

Once the copies are current, see how fresh they are:

```sql
SELECT last_commit_at FROM search._slip_stream_progress;
```

`last_commit_at` is the commit time, on the source, of the last source
transaction slip-stream applied. It holds for all copies together, and is null
before the first one. Quiet tables leave it unchanged, so an old value means no
changes arrived, not that slip-stream is behind.

You may query these columns. The others, and slip-stream's tables
`_slip_stream_tables`, `_slip_stream_types`, and `_slip_stream_confirmed`, are its
own bookkeeping.
Read them if you like, but never change any of them.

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

## When a restart is refused

slip-stream records the models it copied and the tables they read. At every
start it compares them with the model files and with the source, and does not
go on when they differ. This message and the next go on with the SQL to start
over, which is left out here:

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

## Starting over

Some problems cannot be repaired in place: a model or a source table changed, a
model could not compute a row, the source failed over or was restored, the slot
was replaced or invalidated, a copy was dropped or changed, or the copies were
made by an earlier slip-stream. The error message says so. Then:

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
   until what it refuses is the slot or the copies themselves: as above, or
   because a copy is gone, was made by an earlier slip-stream, or belongs to
   another server or slot. If it stops at the same error as before, go on to the
   next step. The copies stay as they are, and the message about them has the SQL
   for steps 3 and 4 with your names filled in. If slip-stream runs instead,
   stop it again.

   When it refuses the slot, it has not checked the grants yet. Then check
   yourself that the role may read every table (step 2 of the source guide).
3. Drop your views on the copies (step 5 of the setup). Then, in the
   destination, as `slip_stream` (the tables' owner) or a member of it, drop
   every model's copy, under its real name and its hidden one, and
   slip-stream's five tables. Then drop the types it made, if there are any:

   ```sql
   DROP TABLE IF EXISTS search.customers, search._slip_stream_fill_customers_c09344de, search.orders, search._slip_stream_fill_orders_325e96ec, search._slip_stream_progress, search._slip_stream_tables, search._slip_stream_models, search._slip_stream_types, search._slip_stream_confirmed;
   DROP TYPE IF EXISTS search.order_status;
   ```

   The end of a hidden name depends on the model's name. These list the tables in
   the schema, with yours if they are there, and the types slip-stream made:

   ```sql
   SELECT tablename FROM pg_tables WHERE schemaname = 'search';
   SELECT type_name FROM search._slip_stream_types;
   ```

4. On the source, drop the slot and create it again:

   ```sql
   SELECT pg_drop_replication_slot('slip_stream_app');
   SELECT pg_create_logical_replication_slot('slip_stream_app', 'pgoutput');
   ```

5. Start slip-stream. It copies every table again. Readers have none of the
   copies until all of them are current. Then run the grants of the setup's step
   3 again unless a default privilege covers them, and create your indexes and
   views again.

The slot has to be replaced. Its backlog would otherwise replay the changes
that caused the problem. Make the new one after you change the publication, not
before: a slot gives each change as the publication was at that time.

Use the SQL from the message when you have it. After you removed or renamed a
model file, it still names the old copies, which the schema holds.

### With a change file

A change file starts over in the same way, with a new file in place of new
tables:

1. Make your changes first, as in step 1 above.
2. Stop slip-stream if it runs, and start it once, as in step 2 above. It
   refuses the old file and leaves it as it is, or it stops at the same error as
   before.
3. Move the change file aside, or delete it.
4. On the source, drop the slot and create it again, as in step 4 above.
5. Start slip-stream. It writes a new file.

A crash of the machine right after slip-stream made the file can lose its first
line. The next start then says that the file
`is not a slip-stream change file; slip-stream will not write to it`. Check that
`path` names the right file. If it does, delete the file and start over.

### After an upgrade

Copies made before slip-stream restored types cannot be carried on. The message says
that they were `written by an earlier slip-stream (format version 3)`. Start over
with the models as they are. If one of them reads a type from an extension, install
the extension first. Change files of that version carry on, with one difference: a
column whose type is a domain over an integer type or `boolean` was a string in
them, and is a JSON number or boolean from then on.

Copies and change files from before slip-stream had models cannot be carried on.
The message says that they were
`written by an earlier slip-stream (format version 2)`, or `1`. Take the `table`
setting out of the config, write a model for the table, and start over. The
model `select * from orders`, in `orders.sql`, gives the copy that `table`
gave.

## Retiring a pipeline

Drop the slot on the source (see the source guide). The copies stay in the
destination until you drop them.
