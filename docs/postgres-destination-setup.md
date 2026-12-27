# Setting up a Postgres destination

slip-stream can keep a copy of a source table in a Postgres database. It owns
one schema in that database, writes only there, and changes nothing else
except creating that schema if it is missing. Whoever owns the destination
database does the setup below, once. slip-stream checks it at startup and
refuses to run on a mistake, with a message saying what to fix.

You need Postgres 14 or later on the destination. The destination must be a
different database from the source, with encoding `UTF8` (or the same encoding
as the source). Another database on the same server is fine.

The names below are examples: `slip_stream` is the role slip-stream connects
as, `search` is both the destination database and the schema slip-stream owns,
and `reader` is an existing role that reads the copy.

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

## 3. Let readers see the copy

The copy takes the source table's name, without the source's schema. With
`schema = "search"`, the source table `public.orders` becomes `search.orders`.

`search.orders` does not exist until the copy is current. On its first start,
slip-stream copies the table's rows into a hidden table in the same schema,
whose name starts with `_slip_stream_fill_`, and applies the changes made in
the meantime. Then it gives the table its real name, in the commit that brings
it up to date. So readers never see part of a copy. Until then a query on
`search.orders` fails, because there is no such table. The hidden table is
slip-stream's own: do not read it, change it, or build anything on it. Step 7
shows how far the copy has got.

Give readers `USAGE` on the schema and `SELECT` on the tables in it:

```sql
GRANT USAGE ON SCHEMA search TO reader;
GRANT SELECT ON ALL TABLES IN SCHEMA search TO reader;
```

`GRANT ... ON ALL TABLES` covers only tables that exist now. A grant on the
hidden table stays when the table gets its real name, so you can run it as soon
as slip-stream has made its tables. A `GRANT` that names `search.orders` fails
until the copy has that name.

Cover the tables slip-stream creates later, such as a new copy after starting
over, with a default privilege for the role that will create them:

```sql
ALTER DEFAULT PRIVILEGES FOR ROLE slip_stream IN SCHEMA search
    GRANT SELECT ON TABLES TO reader;
```

This affects only tables `slip_stream` creates after it runs, and it needs the
schema to exist. If you chose `GRANT CREATE ON DATABASE` in step 2, the schema
exists only after slip-stream has started once. Run these grants then.

## 4. Add indexes to the copy

slip-stream creates the copy with its primary key and nothing else. Readers may
add indexes, once the copy has its real name. Only the table's owner, or a
member of the owner's role, can create one. The owner is `slip_stream`, so
either connect as `slip_stream`, or make a role a member of it:

```sql
GRANT slip_stream TO indexer;
```

Membership gives every right `slip_stream` has, not only indexing: a member
can also write to the copy and drop it. Grant it only to people you trust to
keep to step 6.

A member uses the role's rights directly, unless the member role was created
`NOINHERIT`. Such a role runs `SET ROLE slip_stream` first. A role that is not
a member gets `must be owner of table orders`.

Build indexes with `CONCURRENTLY`. A plain `CREATE INDEX` blocks slip-stream's
writes to the copy until the build ends, which on a big table takes long.

```sql
CREATE INDEX CONCURRENTLY orders_ref_idx ON search.orders (ref);
```

slip-stream ignores indexes when it compares the copy with the source. Starting
over (below) drops them along with the table.

## 5. Create views in your own schema

Readers may create views over the copy, once it has its real name. Create them
in a schema of your own, not in `search`. A view left in slip-stream's schema
counts as an object slip-stream did not create, and after starting over the
schema would be refused.

```sql
CREATE SCHEMA reporting AUTHORIZATION reader;
```

Then, connected as `reader`, so that `reader` owns the view:

```sql
CREATE VIEW reporting.recent_orders AS
    SELECT id, ref FROM search.orders WHERE note IS NOT NULL;
```

A view depends on the table it reads, so `DROP TABLE` in the start-over steps
fails while one exists. Drop your views first, and create them again after.

## 6. What not to do with the copy

Any of these can make slip-stream's writes fail, or make the copy wrong:

- Do not write to the copy: no `INSERT`, `UPDATE`, `DELETE`, or `TRUNCATE`.
- Do not add columns, or drop or rename them.
- Do not add unique indexes or unique constraints.
- Do not point foreign keys at the copy.
- Do not add triggers or rules on it.

Add indexes (step 4) and views (step 5) only.

## 7. Check how far and how fresh the copy is

While the first copy runs, see how far it has got:

```sql
SELECT phase, rows_copied FROM search._slip_stream_progress;
```

`phase` is one of these:

- `filling`: the table's rows are being copied. `rows_copied` says how many
  are, and grows about once a second.
- `catching up`: every row is copied, and the changes made in the meantime are
  being applied.
- `current`: the copy has its real name and follows the source.

If slip-stream stops in the first two, its next start resumes where it was.

Once the copy is current, see how fresh it is:

```sql
SELECT last_commit_at FROM search._slip_stream_progress;
```

`last_commit_at` is the commit time, on the source, of the last source
transaction slip-stream applied. It is null before the first one. A quiet
table leaves it unchanged, so an old value means no changes arrived, not that
slip-stream is behind. The table's other columns are slip-stream's own
bookkeeping. `_slip_stream_confirmed` is too. Read them if you like, but never
change them.

## 8. Long queries delay a source `TRUNCATE`

When the source truncates the table, slip-stream truncates the copy.
`TRUNCATE` takes an `ACCESS EXCLUSIVE` lock, which waits for every query
reading the table to finish. Until it gets the lock, slip-stream applies
nothing further, so every later change waits too. slip-stream sets no lock
timeout. Keep queries on the copy short, or run long reports against a copy of
your own.

## 9. `synchronous_commit`

slip-stream confirms a change to the source only after the destination has
committed it. With `synchronous_commit = off`, Postgres reports a commit before
its WAL reaches disk, and a crash can lose commits it already reported, up to
three times `wal_writer_delay` of them (600 ms by default). The source would
have been told to forget changes the copy no longer holds.

So slip-stream turns `synchronous_commit` back on for its own session when the
destination has it `off`. Any other value is kept. This changes nothing for
other sessions.

slip-stream also turns off `statement_timeout`, `lock_timeout`,
`idle_in_transaction_session_timeout`, and (on Postgres 17 and later)
`transaction_timeout` for its session, so a long apply is never cut short.
It turns off `idle_session_timeout` too, so a quiet source table never ends
its session.

## The config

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

A source table whose name starts with `_slip_stream` is refused, because the
copy would collide with slip-stream's own tables.

## Starting over

Some mistakes cannot be repaired in place: the source failed over or was
restored, the slot was replaced or invalidated, the copy was dropped, the
copy's columns no longer match the source, or the copy was made by an earlier
slip-stream that did not copy the rows the table already held. The error
message says so. To start over:

1. Stop slip-stream, and drop your views on the copy (step 5).
2. In the destination, as `slip_stream` (the tables' owner) or a member of
   it, drop the copy, under its real name and its hidden one, and
   slip-stream's two tables:

   ```sql
   DROP TABLE IF EXISTS search.orders, search._slip_stream_fill_orders_325e96ec, search._slip_stream_progress, search._slip_stream_confirmed;
   ```

   The end of the hidden name depends on the table's name. This lists the
   tables in the schema, with yours if it is there:

   ```sql
   SELECT tablename FROM pg_tables WHERE schemaname = 'search';
   ```

3. On the source, drop the slot and create it again:

   ```sql
   SELECT pg_drop_replication_slot('slip_stream_app');
   SELECT pg_create_logical_replication_slot('slip_stream_app', 'pgoutput');
   ```

4. Start slip-stream. It copies the whole table again. Readers have no
   `search.orders` until the new copy is current. Then run step 3's grants
   again unless a default privilege covers them, and create your indexes and
   views again.

The slot has to be replaced. Its backlog would otherwise replay the changes
that caused the problem.

Most of these error messages print this SQL with your names filled in. Use that
text when you have it.

## Retiring a pipeline

Drop the slot on the source (see the source guide). The copy stays in the
destination until you drop it.
