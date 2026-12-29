# Setting up a Postgres source

slip-stream keeps a table current for each of your models, or writes their
changes to a file. A model is an SQL file that selects from one source table.
slip-stream copies the rows the source tables already hold, then follows their
changes through logical replication. It never creates or changes anything on
the source: no tables, publications, slots, or settings. It never runs a model
there either. Whoever owns the database does the setup below, once, and
slip-stream checks it at startup and refuses to run on a mistake, with a
message saying what to fix.

Decide on your models first, because every table they read needs steps 2 to 5.
"Writing models" below says what a model may contain. Then do the steps in this
order. The slot comes after the rest of the setup, and the order matters (see
step 6).

Adding, editing, or removing a model later means starting over: slip-stream
copies the tables of every model again, and readers have no copies until all of
them are current. So begin with the models you know you need, and give models
that change often a pipeline of their own ("Several pipelines on one source"
below).

You need Postgres 14 or later.

The steps use two tables of a database `app` as their example:

```
customers (id bigint PRIMARY KEY, name text, email text)
orders (id bigint PRIMARY KEY, customer_id bigint, status text, quantity integer, total numeric(10,2))
```

and two models, one for each:

```sql
-- models/customers.sql
select id, name, email from customers
```

```sql
-- models/orders.sql
select id, customer_id, total from orders
```

## 1. Check the server's settings

### `wal_level`

In `postgresql.conf`:

```
wal_level = logical
```

Changing `wal_level` needs a server restart. A reload is not enough. Check it
afterwards:

```sql
SHOW wal_level;
```

On a managed provider, this is a setting or a parameter group. Ask your
provider's docs how to turn on logical replication.

### `synchronous_standby_names`

Leave slip-stream out of this setting, which names the standbys that commits
wait for:

```sql
SHOW synchronous_standby_names;
```

Empty, the default, is fine. So is a list of your standbys, as long as none of
them is called `slip-stream`. Postgres knows a standby by the
`application_name` of its connection, and that is slip-stream's. The entry `*`
covers every connection, slip-stream's too.

If the setting covers slip-stream, commits on the source can wait until
slip-stream has written them to the destination. And a transaction that alters
or truncates a table a model reads, and writes rows to it as well, waits for
slip-stream while slip-stream waits for it. slip-stream then stops with an
error after 30 seconds. So name your own standbys, which takes a reload:

```sql
ALTER SYSTEM SET synchronous_standby_names = '<the standbys, without slip-stream>';
SELECT pg_reload_conf();
```

## 2. Create a role

The role slip-stream connects as needs the `REPLICATION` attribute, which lets
it open a replication connection. It also needs `LOGIN` and a password:

```sql
CREATE ROLE replicator WITH LOGIN REPLICATION PASSWORD '<password>';
```

Grant it `SELECT` on every table your models read, and `USAGE` on their schemas
if those are not `public`. slip-stream needs both to copy the rows the tables
already hold, and checks them at startup:

```sql
GRANT USAGE ON SCHEMA public TO replicator;
GRANT SELECT ON TABLE public.customers, public.orders TO replicator;
```

A key column can have a type that comes from an extension, such as `citext`. If
the extension is in a schema of its own, the role needs `USAGE` there too,
because slip-stream compares keys with the type's own operators. With `citext`
in a schema `ext`:

```sql
GRANT USAGE ON SCHEMA ext TO replicator;
```

If a table has row-level security, its policies could hide rows from the
copy, so slip-stream refuses to start when they apply to its role. They do not
apply to a superuser or to a role with `BYPASSRLS`. They do not apply to the
table's owner either, unless the table is set to `FORCE ROW LEVEL SECURITY`. To
let the role bypass them, run this as a superuser:

```sql
ALTER ROLE replicator BYPASSRLS;
```

The role then bypasses the policies of every table it can read, not only those
your models read.

`REPLICATION` is a highly privileged attribute. Use it only on the role
slip-stream uses. Managed providers have their own equivalent (a role
membership, for example) instead of the attribute, and may have one for
`BYPASSRLS` too. Slice 4.10 will cover them.

Your `pg_hba.conf` must also let this role connect to the database from the
machine slip-stream runs on. One line for the database is enough, for
example:

```
host  app  replicator  10.0.0.5/32  scram-sha-256
```

slip-stream opens a logical replication connection, which Postgres matches
against the database name (or `all`), as it does a normal connection. A line
with `replication` in the database column matches only physical replication
connections. slip-stream does not need one, and it would let the role copy
the whole cluster, with `pg_basebackup` for example. Reload the server after
editing `pg_hba.conf` (`SELECT pg_reload_conf();`).

Put the password in an environment variable, never in the config file.

## 3. Check that each table can be followed

slip-stream follows ordinary tables. Views, foreign tables, partitioned tables,
and partitions are refused. Each table needs a key, and no other table may
inherit from it. Check this before you add a table to a publication.

### The key

slip-stream accepts a table that has a primary key, or a replica identity that
names a unique index:

```sql
SELECT c.relname, c.relreplident, i.indisprimary, i.indimmediate
FROM pg_class c
LEFT JOIN pg_index i ON i.indrelid = c.oid AND i.indisprimary
WHERE c.oid IN ('public.customers'::regclass, 'public.orders'::regclass);
```

`relreplident` is `d` for the default, `i` for an index, `f` for full, and
`n` for nothing. A row with `d` or `f`, and with `indisprimary` and
`indimmediate` both true, is fine.

A published table with no usable key makes Postgres reject every `UPDATE` and
`DELETE` on it, including the application's own. The error reaches the
application. So fix the key first:

```sql
ALTER TABLE public.orders ADD PRIMARY KEY (id);
```

If the table has no primary key but has a unique, non-partial, non-deferrable
index on `NOT NULL` columns, you can name it instead. For an index
`orders_id_idx` on `id`:

```sql
ALTER TABLE public.orders REPLICA IDENTITY USING INDEX orders_id_idx;
```

The index's columns are then the key. Dropping that index later leaves the
table with no replica identity, and updates and deletes on it fail. A table
with no key at all is not supported yet.

### A deferrable primary key

If `indimmediate` is false, the primary key is deferrable, and slip-stream
refuses the table. Within one statement two rows can then have the same key,
and the changes no longer say which one is left. Make it an ordinary key. The
table is locked while its index is built again:

```sql
ALTER TABLE public.orders DROP CONSTRAINT orders_pkey, ADD PRIMARY KEY (id);
```

### Parent tables

slip-stream refuses a table that other tables inherit from. In Postgres a model
over it would include their rows, and slip-stream follows only the table
itself. This lists the tables that inherit from `orders`, and no rows is fine:

```sql
SELECT inhrelid::regclass FROM pg_inherits WHERE inhparent = 'public.orders'::regclass;
```

A table can be taken out. Queries on the parent no longer see its rows then, so
check that nobody relies on that:

```sql
ALTER TABLE public.old_orders NO INHERIT public.orders;
```

## 4. Set `REPLICA IDENTITY FULL` where a model reads large values

Postgres leaves a large, unchanged value (a TOASTed value) out of the update
messages it sends. slip-stream does not yet keep a copy of the table to fill it
in. So until slice 2.1, a table must be `REPLICA IDENTITY FULL` when a model
reads a column of it that can hold a large value. With `FULL`, Postgres sends
the whole old row, and slip-stream takes the missing value from it.

A column can hold a large value when its type has variable length and its
storage is not `plain`. That covers `text`, `varchar`, `jsonb`, `bytea`,
arrays, and `numeric`. Only the columns your models read count, in the select
list or in `WHERE`, and the key's columns. A table whose models read only
integers and dates, for example, needs nothing here.

On Postgres 15 and later, first check whether a publication has a column list
for the table. Once the table is `FULL`, such a publication makes Postgres
reject every `UPDATE` and `DELETE` on it, including the application's own, even
when the list names every column. This finds them. No rows is fine, and any row
is a publication that does this:

```sql
SELECT p.pubname, r.prrelid::regclass AS table_name
FROM pg_publication_rel r JOIN pg_publication p ON p.oid = r.prpubid
WHERE r.prattrs IS NOT NULL AND (p.pubupdate OR p.pubdelete)
  AND r.prrelid IN ('public.customers'::regclass, 'public.orders'::regclass);
```

From Postgres 18, a publication does the same when it leaves out one of the
table's generated columns (see step 5), also a publication of all tables or of a
schema. This finds those columns, and no rows is fine again:

```sql
SELECT t.pubname, t.tablename, a.attname
FROM pg_publication_tables t
JOIN pg_publication p ON p.pubname = t.pubname
JOIN pg_attribute a ON a.attrelid = format('%I.%I', t.schemaname, t.tablename)::regclass
WHERE t.schemaname = 'public' AND t.tablename IN ('customers', 'orders')
  AND (p.pubupdate OR p.pubdelete)
  AND a.attgenerated <> '' AND a.attname <> ALL (t.attnames);
```

Before 18, a generated column can be left out without harm, and you do not need
the second query. A row filter does no harm to a `FULL` table, and neither does a
publication that sends no updates and no deletes: both queries leave these out.
When slip-stream asks for `FULL` at startup, it looks for all this and says what
to do.

Both tables of the example need it: `customers` for `name` and `email`, and
`orders` for `total`:

```sql
ALTER TABLE public.customers REPLICA IDENTITY FULL;
ALTER TABLE public.orders REPLICA IDENTITY FULL;
```

`FULL` needs a primary key in slip-stream, because it takes the key from it. If
your table uses `REPLICA IDENTITY USING INDEX`, give it a primary key first. An
index made by `CREATE UNIQUE INDEX`, in the default sort order, can become the
primary key, and is not built again:

```sql
ALTER TABLE public.orders ADD PRIMARY KEY USING INDEX orders_id_idx;
ALTER TABLE public.orders REPLICA IDENTITY FULL;
```

An index that belongs to a `UNIQUE` constraint cannot. Postgres says that it
`is already associated with a constraint`. Then add a primary key on the same
columns. That builds an index of its own, and locks the table meanwhile:

```sql
ALTER TABLE public.orders ADD PRIMARY KEY (id);
ALTER TABLE public.orders REPLICA IDENTITY FULL;
```

`FULL` makes Postgres write more WAL for updates and deletes.

## 5. Create the publication

If a table has a generated column, read "Generated columns" below before you run
this. On Postgres 18 and later, such a table can make the application's own
updates fail.

One publication holds every table your models read:

```sql
CREATE PUBLICATION slip_stream FOR TABLE public.customers, public.orders;
```

By default a publication publishes all four operations: insert, update,
delete, and truncate. slip-stream needs all four, and refuses a publication
that leaves one out. On Postgres 15 and later, publish whole tables:
slip-stream refuses a publication with a row filter or a column list on one of
them. Other tables in the publication are ignored.

If you use a publication that exists already, check every table in it before you
let it publish updates and deletes. It may publish only inserts because some of
its tables have no key. Once it publishes updates and deletes, Postgres rejects
them, including the application's own, on a table

- that has no replica identity (see step 3),
- whose row filter or column list does not fit its replica identity: the filter
  may use only the identity's columns, and the list must have them all (Postgres
  15 and later),
- that is `REPLICA IDENTITY FULL` and has a column list, even one that names
  every column (15 and later), or
- whose replica identity has a generated column that the publication leaves out
  (18 and later, see below). The identity is the key, or every column when the
  table is `REPLICA IDENTITY FULL`.

Other programs that read the publication will also get what it did not publish
before. A truncate, for example, then empties their tables too. A publication of
slip-stream's own, for the tables your models read, touches no other table and no
other program.

### Generated columns

By default a publication leaves generated columns out, and slip-stream refuses
a model that reads one it leaves out, also through `*`. Name the other columns
in the model instead. From Postgres 18, a publication can publish the stored
ones:

```sql
ALTER PUBLICATION slip_stream SET (publish_generated_columns = stored);
```

Do this before you make the slot. The changes a slot already holds lack the
column, and slip-stream stops at the first of them. Postgres 14 to 17 never
publish generated columns, and no version publishes virtual ones.

If other programs read the publication, check first that they can take the
generated columns of all its tables. A Postgres subscription, for example, stops
when its own table generates the same column.

From Postgres 18, a publication that leaves a generated column out can also stop
the application's writes. Postgres rejects every `UPDATE` and `DELETE` on a
published table when the column left out

- is in the table's key, or
- is any column of a table that is `REPLICA IDENTITY FULL` (step 4), also one
  that no model reads.

For a stored column, create the publication with the setting:

```sql
CREATE PUBLICATION slip_stream FOR TABLE public.customers, public.orders
    WITH (publish_generated_columns = stored);
```

If the publication exists already, set it with the `ALTER PUBLICATION` above
before you add the table.

A virtual column cannot be in a key, but no setting publishes it. Do not publish
a table that has one while it is `FULL`. slip-stream can then follow the table
only if its key and the columns its models read cannot hold large values.

## 6. Create the slot, last

```sql
SELECT pg_create_logical_replication_slot('slip_stream_app', 'pgoutput');
```

Use `pgoutput`. Slot names are lowercase letters, digits, and underscores, up
to 63 bytes. One slot serves all the models.

The tables can already hold rows, and can be written to all the while. On its
first start, slip-stream copies the rows, then applies the changes the slot
has kept since it was made.

A slot holds history from the moment it is created, and only from then. That
is why it comes last:

- A slot made before the publication cannot stream the changes made in
  between. On Postgres 14 to 17, slip-stream stops with an error at the first
  of them, saying the publication does not exist for that change, and cannot
  get past it. Postgres 18 and later skip those changes, with a warning in the
  server log, and stream the ones after.
- Changes made before `REPLICA IDENTITY FULL` was set are not streamed
  correctly either: the slot holds updates without their old rows.

If you created things out of order, drop the slot and create it again:

```sql
SELECT pg_drop_replication_slot('slip_stream_app');
SELECT pg_create_logical_replication_slot('slip_stream_app', 'pgoutput');
```

If slip-stream has run already, delete its state file and start the destination
over too (see "Starting over" in `docs/postgres-destination-setup.md`). What was
written from the old slot does not match the new one.

A slot keeps WAL until slip-stream confirms it. If slip-stream is stopped for
a long time, the WAL piles up on the source's disk (see steps 7 and 8).

Make the slot while no migration runs. Postgres can make a slot that misses a table
created at that very moment, if a long transaction is open too. slip-stream then stops,
at once or later, and at every start, with this error from the source:

```
could not map filenumber "base/16384/17005" to relation OID (SQLSTATE XX000)
```

Drop the slot, make it again, and start over.

## 7. Limit how much WAL a slot can hold

A slot that nothing reads keeps every WAL file since its position, and the
source's disk can fill. `max_slot_wal_keep_size` caps that. It is available
from Postgres 13. In `postgresql.conf`:

```
max_slot_wal_keep_size = 10GB
```

This takes a reload, not a restart (`SELECT pg_reload_conf();`). Without a
unit the value is in megabytes. The default, `-1`, means no limit.

The cap applies to every slot on the server, not just slip-stream's, and each
slot is measured against it separately. It is not an instant cutoff: Postgres
applies it at each checkpoint, to the WAL files kept in `pg_wal`. A slot whose
`restart_lsn` has fallen more than that far behind the current WAL position by
then may lose WAL it still needs. When that happens the slot's `wal_status`
becomes `lost` and the slot cannot be used again. slip-stream then refuses to
start, because the changes since are lost. The fix is to start over, with a new
slot. Pick a size you can afford on the disk, and long enough to cover the
longest time slip-stream might be stopped.

### While the first copy runs

slip-stream copies the tables one after another, and confirms nothing to the
slot until the last one is copied. So the slot keeps all the WAL written since
it was made, by every table on the server, for the copies of all your tables
together. Then slip-stream catches up on the changes, and confirms them about
once a second, so that the slot can let go of WAL again. The cap has to cover
the copies and the catch-up, or Postgres invalidates the slot and the copy must
start over. Create the slot shortly before you start slip-stream.

You do not have to guess the size. While it copies and catches up, slip-stream
logs every 10 seconds how much WAL the slot holds, and with a cap how much more
it can hold. It warns when less than a quarter of the room is left, and again
below a tenth, with the SQL to raise the cap to a size it suggests. Raising it
takes a reload, and slip-stream keeps going.

### `idle_replication_slot_timeout`

Postgres 18 and later can also invalidate a slot for being idle. Check the
setting on those versions:

```sql
SHOW idle_replication_slot_timeout;
```

`0`, the default, means never. A value without a unit is in seconds. Any other
setting is a risk to the first copy: nothing reads the slot until the rows are
copied, and Postgres counts the idle time from when the slot was made or last
read. The first checkpoint after the timeout invalidates the slot. Turn the
timeout off, or raise it to cover the copy too:

```sql
ALTER SYSTEM SET idle_replication_slot_timeout = 0;
SELECT pg_reload_conf();
```

slip-stream warns about it when the copy starts. Later, the timeout also limits
how long slip-stream can be stopped.

## 8. See how much WAL a slot is holding

```sql
SELECT slot_name,
       active,
       wal_status,
       safe_wal_size,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS held
FROM pg_replication_slots
WHERE slot_name = 'slip_stream_app';
```

- `held` is how far the slot's `restart_lsn` is behind the current WAL
  position: about how much WAL the slot is keeping, as a readable size such as
  `120 MB`.
- `wal_status` is `reserved` or `extended` while the WAL is kept, `unreserved`
  when some of it is to be removed at the next checkpoint, and `lost` when the
  slot is no longer usable. An `unreserved` slot can still be saved by raising
  the cap before that checkpoint.
- `safe_wal_size` is how many more bytes can be written before the slot is in
  danger of `lost`. It is null when `max_slot_wal_keep_size` is `-1`, and for
  lost slots.

Watch `held` and `wal_status` on any slot that is stopped.

On a standby, `pg_current_wal_lsn()` fails because the server is in recovery.
Use `pg_last_wal_replay_lsn()` in its place there.

## Running from a standby

On Postgres 16 and later, the source can be a physical standby. That keeps the
first copy's reads, and the decoding of changes, off the primary. In the
config, `host` and `port` are then the standby's.

Do steps 2 to 5 on the primary. The standby gets the role, the grants, the key,
and the publication from there. These belong on the standby:

- **`wal_level = logical`** (step 1), on the primary and on the standby.
- **`pg_hba.conf`** (step 2), which each server has for itself.
- **`hot_standby_feedback = on`**, and a physical slot on the primary that the
  standby streams through (`primary_slot_name`). Without both, the primary can
  remove catalog rows the logical slot still needs, and Postgres then
  invalidates the slot. Set them before you make the logical slot. Each takes a
  reload.
- **The logical slot** (step 6). Making it waits until the primary has logged
  its running transactions, which can take a while when the primary is quiet.
  To speed it up, run this on the primary while the slot is being made:

  ```sql
  SELECT pg_log_standby_snapshot();
  ```

- **The limits on the slot** (step 7), and the query in step 8.

A standby cancels queries that hold up its replay of the primary's WAL for
longer than `max_standby_streaming_delay`, 30 seconds by default. The copy
reads in short queries, and tries a cancelled one again, up to five times in
all. If the standby still cancels it, slip-stream stops, and the next start
resumes the copy.

`hot_standby_feedback` prevents the conflicts that come from the primary
removing old rows. The primary keeps those rows longer, so its tables can grow.
It does not prevent conflicts over locks, such as the one an `ALTER TABLE` on
the primary takes. For those, raise `max_standby_streaming_delay` on the
standby, which takes a reload.

If the standby is promoted, slip-stream does not resume from it. The startup
message gives the steps to start over.

## Writing models

A model is a file in `models_dir` whose name ends in `.sql`. The name without
`.sql` is the model's name, and the name of its table at the destination. It
starts with a lowercase letter, continues with lowercase letters, digits, and
underscores, and is at most 63 characters long. Files in folders inside
`models_dir` are not read.

The file holds one `SELECT`, in Postgres's SQL. That is the language of models
whatever the source, so a model will mean the same on other kinds of source,
once slip-stream reads them. The model's table holds the rows that this
`SELECT` gives on the source:

```sql
-- models/paid_orders.sql
select id as order_id, customer_id, total, quantity * 2 as doubled
from orders
where status = 'paid' and quantity > 0
```

### What a model may contain

- **One table.** `orders` means `public.orders`, whatever the role's
  `search_path` is. `billing.orders` names another schema. `app.public.orders`
  is fine when `app` is the config's `database`. As in Postgres, a name without
  double quotes is read in lowercase. Several models may read the same table.
- **Columns**, renamed or not, and expressions with an `AS` name.
- **The table's key.** Every key column must be selected as a plain column. It
  may be renamed.
- **`WHERE`.**
- **CTEs and nested selects**, when together they come down to selecting and
  filtering one table.
- **Comments**, and one `;` at the end.

`select *` means the columns the table has when slip-stream starts. Naming the
columns is safer: with `*`, a column added to the table later makes the next
start refuse the copy, because the model now has another column.

What a model may do with a column depends on its type:

| Column's type | A model can |
|---|---|
| `smallint`, `integer`, `bigint`, `numeric`, `real`, `double precision`, `boolean`, `date`, `timestamp`, `timestamptz`, `uuid` | use it in everything below that fits its type |
| `text`, `varchar`, `char(n)` | the same, but see "Collations" |
| an enum | select it, rename it, test it for `NULL`, compare it with `=`, `<>`, `IN`, and `IS [NOT] DISTINCT FROM`, cast it to `text`, and use it in `CASE`, `COALESCE`, and `NULLIF` |
| a domain | what the type under it allows |
| a composite type | select it and rename it |
| every other type, such as `jsonb`, `time`, `interval`, or an array | select it, rename it, and test it for `NULL`; many can be cast to `text` too |

A text column with a nondeterministic collation counts as "every other type",
unless the model gives it another one with `collate "C"`.

Expressions can use:

- `+`, `-`, `*`, `/`, `%`, `abs`, `sign`, `round`, `trunc`, `ceil`, and `floor` on
  numbers
- `=`, `<>`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `IN` with a list, and
  `IS [NOT] DISTINCT FROM`
- `AND`, `OR`, `NOT`, and `IS [NOT]` with `NULL`, `TRUE`, `FALSE`, or `UNKNOWN`
- `CASE`, `COALESCE`, and `NULLIF`
- a `date` plus or minus days, one `date` minus another, and a `date` or
  `timestamp` plus or minus a literal such as `interval '1 month'`
- `date_trunc`, `extract`, and `date_part`, and `at time zone 'UTC'`
- `||`, `concat`, `length`, `lower`, `upper`, `trim`, `btrim`, `ltrim`, `rtrim`,
  `substring`, `left`, `right`, `replace`, `position`, `strpos`, `split_part`, and
  `starts_with` on texts
- `LIKE`, `ILIKE`, and `collate "C"`
- casts between the kinds of numbers, to `numeric(10,2)` and the like, between
  `date` and `timestamp`, between `integer` and `boolean`, and to `text`
- numbers such as `5` and `1.5`, `true` and `false`, and texts such as `'paid'`

As in Postgres, a text literal takes the type of what it is next to:
`created_on >= '2026-01-01'`, `status = 'paid'`. Dates and times are written as
above, and a `timestamptz` needs its offset: `'2026-01-01 00:00:00+00'`.

slip-stream refuses everything else, because it might not do exactly what
Postgres does:

- joins, and a model that reads another model
- `GROUP BY`, aggregates, `DISTINCT`, and window functions
- `ORDER BY`, `LIMIT`, `OFFSET`, `UNION`, `INTERSECT`, and `EXCEPT`
- a subquery inside an expression
- every other function and operator, such as `now()`, `to_char()`, or `->>`
- `NULL` as a value: leave out the `ELSE` of a `CASE`, or use `NULLIF`

#### Time zones

Casting a `timestamptz` to a `date` gives another day in Tokyo than in New York:
Postgres uses the time zone of the session that asks. slip-stream refuses
whatever depends on that. Say which time zone you mean, which can only be UTC:

```sql
select id, (created_at at time zone 'UTC')::date as created_on from orders
```

#### Collations

What comes first in `name < 'm'`, and what `lower('É')` is, depends on the
collation of the text. slip-stream does the same as Postgres, or refuses:

- `<`, `>`, `BETWEEN`, and the like work under the collations `C` and `POSIX`, and
  under those of Postgres's own provider, such as `C.UTF-8` on Postgres 17 and
  later.
- `lower`, `upper`, and `ILIKE` work under all but ICU collations and
  `PG_UNICODE_FAST`. slip-stream asks the source at startup what each letter
  becomes.

Anywhere else, add `collate "C"`: `name collate "C" < 'm'` compares by character
code, and `lower(name collate "C")` changes only A to Z. `=`, `LIKE`, and the other
functions work under every deterministic collation.

In a database whose encoding is not UTF8, a model can compare texts with `=` and the
like, and join them with `||` and `concat`. The other functions, `LIKE`, and `<` are
refused there, because they count or order characters.

### How models are checked

Every start checks all the models, in two rounds. Each round lists the problems
of every model, with their files and lines. The first looks only at the SQL,
before slip-stream connects. It finds syntax errors, and what a model cannot
have. This is what it says when the example's `orders.sql` gets a third line
`order by id`:

```
error: /srv/slip/pipeline.toml has 1 problem
  /srv/slip/models/orders.sql line 3: ORDER BY is not supported in a model
```

Once the first finds nothing, the second compares the models with the source's
tables. It finds missing tables and columns, and types a model cannot compute
with. This is with `emial` in `customers.sql`, and with a third line
`where total > status` in `orders.sql`:

```
error: 2 models have problems
  /srv/slip/models/customers.sql line 2: public.customers has no column `emial` (did you mean `email`?)
  /srv/slip/models/orders.sql line 3: `total > status` compares numeric with text
```

### Models from dbt

`dbt compile` writes each model as plain SQL to a folder below
`target/compiled`. slip-stream reads these compiled files. A file with `{{` or
`{%` in it is refused. Copy the compiled files into `models_dir` itself. Names
as dbt writes them, such as `"app"."public"."orders"`, are fine.

### When a row cannot be computed

A division by zero, or a result that its type cannot hold, fails in slip-stream
as it does in Postgres. slip-stream then stops, for all models, and
commits nothing of the source transaction that holds the row:

```
error: model per_item cannot compute `x` for a row of public.orders: division by zero, in the transaction that ends at 0/1A2B3C8. A restart meets the same row again. Make the model guard against it, for example with a / nullif(b, 0), or fix the row on the source. Then start over.
```

The message names the model, the output column or `WHERE`, and the transaction's
place in the WAL, or says that the table was being copied. It never holds a
value from the row. The steps to start over follow it, and are left out here. A
change file can end with lines of that transaction, without a `commit` line
after them ("The change file" below says what to do with such lines).

There are two ways on. Both end with starting over, because the slot still holds
the change that failed:

- Guard the model, so that it can compute every row.
- Fix the row on the source.

Guard a division with `nullif`. The result is then `NULL` where `quantity` is
0:

```sql
-- models/per_item.sql
select id, 100 / nullif(quantity, 0) as x from orders
```

A row that is wrong only for a moment, and fixed in the same source
transaction, does not stop slip-stream. A row fixed in a later transaction
does, also during the first copy, when the slot still holds the version before
the fix.

The conditions that `AND` joins in a `WHERE` may be in any order. A row is left
out when any of them is false or `NULL`, even if another one cannot be
computed. So this filter is safe as it is:

```sql
-- models/large_shares.sql
select id from orders where 100 / quantity > 10 and quantity <> 0
```

Postgres sometimes sees that a part of a filter cannot matter, and skips it
where slip-stream computes it. A few filters that rely on this can stop
slip-stream where Postgres would run them:

- `100 / quantity > 10 or id is not null`, where `id` can never be `NULL`, on
  Postgres 17 and later
- `customer_id = 100 / quantity and 100 / quantity = 5`

A `nullif` around the divisor fixes both.

In three rare cases the two differ on whether a row can be computed:

- A `LIKE` pattern that ends in its escape character, such as `'50\'`. slip-stream takes
  that character for itself.
- A cast to `numeric(10,2)` and the like, as a column of its own, fails for `NaN`.
- A timestamp that a model computes, such as `created_at + interval '1000 years'`, fails
  past 294247-01-10 04:00:54, and in Postgres 30 years later.

### Values that slip-stream cannot carry

Two kinds of values stop slip-stream when a model reads their column:

- `NaN` in a `numeric` with a size, such as `numeric(10,2)`. In a plain `numeric` it is
  fine.
- a `timestamp` or `timestamptz` past 294247-01-10 04:00:54. `infinity` is fine.

The message names the column, and never the value:

```
error: public.orders: column total of a row holds NaN in a numeric with a size, in the change at 0/1A2B3C8, and slip-stream cannot carry that. A restart meets the same row again. Correct the row on the source, or have no model read the column.
```

The steps to start over follow it. slip-stream passes every value on in a form that is
not Postgres's own, and that form has no place for these.

## The config

A minimal pipeline file, with the secret in the environment. It writes to a
file. To write to a Postgres destination instead, see
`docs/postgres-destination-setup.md`.

```toml
state_dir  = "./state"
models_dir = "./models"

[source.app]
kind         = "postgres"
host         = "db.internal"
port         = 5432
database     = "app"
user         = "replicator"
password_env = "APP_PG_PASSWORD"
publication  = "slip_stream"
slot         = "slip_stream_app"

[destination.out]
kind = "jsonl"
path = "./changes.jsonl"
```

Put the two models of the example into `models`, next to this file. Then:

```
export APP_PG_PASSWORD='...'
slip-stream run --config pipeline.toml
```

slip-stream prints what it loaded, each model with the table it reads:

```
loaded /srv/slip/pipeline.toml
  source       app  postgres  replicator@db.internal:5432/app  password from $APP_PG_PASSWORD  sslmode prefer
  destination  out  jsonl     /srv/slip/changes.jsonl
  stream       publication slip_stream  slot slip_stream_app
  state dir    /srv/slip/state
  models       2 in /srv/slip/models
    customers  from public.customers
    orders     from public.orders
```

Earlier versions had a `table` setting. Remove it: each model names its table in
`FROM`. Publication and slot names are lowercase letters, digits, and
underscores.

Stop slip-stream with SIGTERM or Ctrl-C. It finishes writing and exits with
code 0. Starting it again resumes from where it stopped, also in the middle of
the first copy.

### Several pipelines on one source

You can run several pipelines side by side, for example to keep models that
change often apart from the rest. Starting one over does not touch the others.
Each is a slip-stream process with a config file of its own, and in it:

- its own `models_dir` and `state_dir`
- its own `slot`
- its own `schema` in a Postgres destination, or its own change file

They can share the role and the publication, which must hold the tables of them
all. Each slot keeps WAL for itself, and Postgres reads the WAL once for each.
Only the copies of one pipeline show a source transaction at the same moment.

### The state folder

slip-stream keeps a file of its own, `state.redb`, in the folder that `state_dir`
names, and makes the folder if there is none. The file holds what slip-stream
needs to resume: how far the first copy has come, up to where the destination
has the source's changes, and the models and tables that the copies were made
from. slip-stream saves it after the destination has the changes, and before it
confirms them to the source. So the next start also resumes after a crash or a
`kill -9`, and no change is lost.

Nothing else holds what this file does:

- **Losing it means starting over.** slip-stream refuses copies that it has no
  state for. Starting over copies the tables of every model again, and readers
  have no copies until all of them are current. So put `state_dir` on a disk that
  outlasts the process. In a container, that is a volume: the container's own
  files go when it does.
- **It belongs on a disk of one machine,** not on a network share such as NFS.
  slip-stream locks the file, so that no second process uses it, and relies on
  what it has flushed being on disk. Not every share keeps to both.
- **Do not restore it from a backup, and do not restore the destination
  either.** The source forgets a change once both have it. A backup lacks the
  changes since, so after restoring one of them, or both, you have to start over.
  slip-stream refuses to go on when it sees that they do not fit together, but it
  cannot see every case.
- **It holds key values of your rows,** such as the last key copied of each
  table. Only the user slip-stream runs as can read it (mode 0600). Take the same
  care of any copy of it. It holds no password.

### What slip-stream asks the source at startup

slip-stream reads Postgres's catalogs to check the steps above. It also has
Postgres prepare each model's SQL. That names the model's columns and their
types, and does not run the model. If Postgres reads a model in another way
than slip-stream does, slip-stream refuses to run it. When a model uses `lower`,
`upper`, or `ILIKE`, slip-stream also asks what the letters of Unicode become, in one
query that reads no table.

To prepare a model, Postgres takes a short lock on its table, as for a
`SELECT`. An `ALTER TABLE` or a `TRUNCATE` whose transaction is still open
holds that up. When a table stays locked for 10 seconds, slip-stream stops, and
its message has a query that shows which session holds the lock. Start it again
once that session is done.

### TLS

Two optional keys, only in the form with `host`, `database`, and `user`. The
URL forms take them as URL parameters.

- `sslmode` is one of `disable`, `prefer`, `require`, `verify-ca`, and
  `verify-full`. The default is `prefer`, as in libpq.
- `sslrootcert` is a PEM file of trusted root certificates, relative to the
  config file's folder, or `system`.

`sslrootcert = system` does not mean the operating system's certificate store.
It means the root certificates bundled with slip-stream's TLS library, which
are Mozilla's list. A server certificate signed by a private or internal CA is
not trusted with `system`. Give a PEM file for it instead.

slip-stream refuses combinations it cannot honor the way libpq would, rather
than doing something quieter:

- `verify-ca` and `verify-full` need an `sslrootcert`. libpq would look for
  `~/.postgresql/root.crt`, but slip-stream reads no file it isn't told about.
- `require` with an `sslrootcert` checks the certificate chain, as in libpq.
- `sslrootcert = system` is allowed only with `verify-full`. Given without an
  `sslmode`, it means `verify-full`.
- An `sslrootcert` with `disable` or `prefer` is refused.
- A URL parameter slip-stream does not act on is an error.

Use `verify-full` for anything that crosses a network you do not control.

## The change file

With `kind = "jsonl"`, slip-stream writes one JSON object a line. A file gets
the copied rows first, and then the changes made since the slot was made, some
of which are in the copied rows already.

The first line, the header, says whose file it is and what is in it: an ID that
the state file has too, the server, the database, the slot, and for each model
its name, its columns with their types, and its key. This one is cut short:

```json
{"slip_stream":"changes","version":4,"pairing":"60c1e74dfb63385cfae8e0a129cf6e96","system_id":"7555012345678901234","database":"app","slot":"slip_stream_app","copies":[{"name":"customers","columns":[{"name":"id","type":"bigint"},{"name":"name","type":"text"},{"name":"email","type":"text"}],"key":["id"]}]}
```

Every change names its model:

```json
{"model":"orders","op":"upsert","key":{"id":1},"row":{"id":1,"customer_id":1,"total":"129.50"}}
{"model":"orders","op":"delete","key":{"id":1}}
{"model":"orders","op":"truncate"}
```

Integers and booleans are JSON's own. Every other value is a string, as
Postgres writes it, and `NULL` is `null`.

The other lines are markers. They say that a part of the first copy is written,
that all of it is, where a source transaction ended, and how far a quiet source
has come:

```json
{"fill":"rows","flush":4}
{"fill":"done","flush":5,"end":"00000000000000000000000001a2b4f0"}
{"commit":"00000000000000000000000001a2b5a8","committed_at":"2026-12-09T14:03:11.204517Z"}
{"progress":"00000000000000000000000001a2b600"}
```

`end`, `commit`, and `progress` hold a position in the source's changes. All
positions are equally long, so compare them as texts: the greater one is later.
The numbers in `flush` are for slip-stream itself. They grow, and can skip some.

Replay the file for each model by itself. Take the lines with the model's name,
in order, and keep its rows by their key: an `upsert` puts its row in place, a
`delete` takes one out, and a `truncate` takes all of them out. The rows are
those of the model's SQL on the source once a `commit` or `progress` line has
reached the `end` of the `"fill":"done"` line.

- A `delete` can name a row the file never had. slip-stream writes one for every
  deleted row, and for every updated row that does not pass the model's
  `WHERE`, without looking whether the file has the row. Ignore a `delete` with
  nothing to take out.
- After the first copy, a source transaction's changes, of all models, come
  before its one `commit` line. Do not use changes that have no `commit` line
  after them yet. If slip-stream ended in the middle, its next start cuts them
  off and reads them again.
- Until the first `commit` or `progress` line, a start can cut off more, `"fill"`
  lines too, and read those rows again. A program that follows the file as it
  grows should begin only once that line is there.

## Changing the source's tables

slip-stream stops with an error when a change on the source could make a copy
wrong:

- A column that a model reads, also one it only filters by, is dropped,
  renamed, given another type, or replaced by another column of its name.
- The table's key changes: it gets other columns, or the same ones in another
  order, or it is dropped or made deferrable. The key is the one from step 3,
  also when the table is `REPLICA IDENTITY FULL`. A `REINDEX`, a new name for
  the index, or a new index on the same columns is no change.
- The table's replica identity no longer holds the key, or is no longer `FULL`
  where step 4 needs it.
- The table is renamed or dropped, or another table takes its name. A migration
  that builds `orders_new` and renames it to `orders` does that.

If slip-stream was stopped, it sees this when it starts. While it follows the
source, it sees this when the next change to the table arrives, with these
exceptions:

- That a table is no longer `FULL` shows at the first update that leaves a large
  value out, or at the next start.
- That a table was dropped, or replaced by one that the publication does not
  hold, shows only at the next start.

During the first copy, slip-stream compares the columns, the keys, and the names
of the tables only once every table is copied. If one has changed by then, the
whole copy is lost. So do not alter these tables until the copies are current.

The way on is to start over, with models that fit the new table: see "Starting
over" in `docs/postgres-destination-setup.md`.

A new label of an enum is no such change: slip-stream adds it to the copy's type.
A change file takes it as it comes. A label that is renamed, or a composite type
that gets or loses a field, means starting over a `postgres` destination.

A column that no model reads can be added, dropped, renamed, or given another
type at any time. A model with `*` reads every column.

## Known limits

- **Changing the models means starting over.** After a model is added, edited,
  or removed, slip-stream copies the tables of every model again, and readers
  have no copies until all of them are current. Models that change often can have
  a pipeline of their own.
- **A replaced column or table can go unnoticed for a while.** Postgres tells
  slip-stream nothing when a column or a table is replaced, only when a row
  changes afterwards. Until the table's next change, or slip-stream's next
  start, the copy keeps the old values.
- **A key that is changed and changed back can go unnoticed.** slip-stream
  compares the key the table has at that moment. If it was stopped or behind
  during both changes, it finds the same key as before, although two rows may
  have had the same value there in between. The copy can then miss a row. Start
  over after that.
- **A key column's collation must not change while the first copy is stopped.**
  slip-stream reads the rows in the key's order and refuses a new `COLLATE` only
  while it runs, so a copy that it resumes after such a change can miss rows.
- **New values under the same type are never noticed.** This statement gives
  every row a new `quantity`, and Postgres does not send any of them. The column
  looks the same afterwards, so no check can see it. Start over after a
  statement like it:

  ```sql
  ALTER TABLE public.orders ALTER COLUMN quantity TYPE integer USING -quantity;
  ```

- **A replica identity index must compare values as the column's type does.**
  An index can tell values apart that the type calls equal, such as one with
  `text_ops` on a `citext` column, or one with another collation than the
  column's own, nondeterministic one. The first copy can then miss rows. Most of
  these tables are refused anyway, because step 4 asks them for a primary key.
  One whose key column has `plain` storage is not.
- **The publication is checked only at startup.** If it leaves out a table, a
  kind of change, or, with a row filter, some rows, the destination misses those
  changes without an error. It does not matter whether slip-stream runs or is
  stopped at that time. A start refuses a publication that is still wrong, and
  notices nothing once it is put right. A column list can leave out a column that a
  model reads: slip-stream then stops at the first change made with it. Start over
  after any of these.

## Retiring a pipeline

When you stop a pipeline for good, drop its slot. A slot that nothing reads
keeps holding WAL until the disk fills. Then drop the publication, if nothing
else uses it:

```sql
SELECT pg_drop_replication_slot('slip_stream_app');
DROP PUBLICATION slip_stream;
```

Dropping a slot that slip-stream is still connected to fails. Stop slip-stream
first.

Delete `state.redb` in the pipeline's `state_dir` too. It holds key values of
your rows, and no other pipeline can use it.
