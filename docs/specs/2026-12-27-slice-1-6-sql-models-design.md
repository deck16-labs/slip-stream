# Slice 1.6: SQL models on one table

Status: design, 2026-12-27. Approved by the project owner.

From `docs/first-release.md`:

> **Delivers:** Model files replace the configured table list. A model selects
> columns, computes expressions, and filters with `WHERE` over one table.
> DataFusion parses and checks the SQL. The output key comes from the table's
> key: its primary key, or its replica identity index. A pipeline can hold
> several models.
>
> **Done when:** The harness passes for filtered and reshaped models, including
> rows that move into and out of a filter. Unsupported SQL is refused at startup
> with a message naming the model and the construct.

## Intent

Until now a pipeline copies one whole table. From this slice, a folder of SQL
files says what the destination holds. Each file is one table there, named
after the file. The user writes ordinary Postgres SQL, and the table holds what
that SQL would return on the source.

## Goals

- Several models in one pipeline. Each reads one source table, and different
  models may read different tables.
- A model's table always equals its SQL run on the source.
- SQL that slip-stream cannot run with Postgres's meaning is refused at
  startup, naming the model, the line, and the construct. One run reports the
  problems of every model, not only the first.
- A model file that was edited since the copy was made is noticed.
- A dbt adapter could be written later without changing what a model file is.

## Non-goals

- Joins (item 2), and one model reading another (roadmap item 9).
- Expressions over numeric, date, timestamp, float, and every other type that
  travels as text. Slice 1.7 adds them.
- Functions on text, `LIKE`, and ordering text. Slice 1.7.
- Adding, changing, or removing a model without starting over. Item 3.
- The dbt adapter itself, and any templating.
- Settings for a single model.

## Anti-goals

- A model runs with a different meaning than Postgres would give it.
- A model that Postgres can run stops slip-stream because of how slip-stream
  evaluates it.
- An old copy carries on under an edited model.
- A row's values appear in an error message.

## Decisions and approaches considered

### How several models share a pipeline

Decided by the project owner, from the approaches Claude laid out.

- **A. All models move together (chosen).** One slot, one stream, one position.
  Each source table is read once and its rows go to every model that reads it.
  A source transaction reaches all the copies in one destination transaction.
  On the first start all models go live together, so a small one waits for the
  largest table, and the slot holds WAL for the whole fill. A model that cannot
  compute a row stops every model.
- **B. Each model fills on its own** and goes live when its own table is
  copied. Small models appear sooner. It needs a table to fill beside a live
  stream, which is the hard part of slices 3.2 and 3.3.
- **C. One slot per model.** Ruled out: the source decodes the same WAL once per
  model, and a transaction shows in one copy before another.

A holds for joins too. A model that joins two tables is reached from both, and
both tables are at the same position when its rows are worked out.

### Types in expressions

Decided by the project owner. Only integers and booleans have their own form
inside slip-stream until slice 1.7; every other type travels as text. In a
trial, DataFusion found `'100.00' > '50'` false on such a column.

- **Pass-through only (chosen).** Those columns can be selected, renamed, and
  tested for NULL. Anything else is refused until 1.7.
- **Move numeric, date, timestamp, and float into 1.6.** Useful sooner, but a
  much larger slice.

### An edited model

Decided by the project owner.

- **Refuse, and start over (chosen).** Item 3 brings the proper way.
- **Refill only the edited model from the source** while the others wait. Item 3
  would replace much of it.

### Room for a dbt adapter

Asked for by the project owner; the consequences are Claude's proposal, shown to
the project owner. dbt compiles a model to a plain `SELECT`. The likely adapter
writes compiled models into `models_dir` and watches their progress. So:

- Model files are plain SQL, without templating or syntax of our own.
- `database.schema.table` is accepted.
- CTEs and nested selects are accepted when they come down to one table.
- Whether a model was edited is judged by its meaning, not its text.
- Every model has its own status row.

### How a model keeps Postgres's meaning

Claude's call.

- **A checked list (chosen).** Only operators and functions that were compared
  with Postgres are accepted. The rest is refused.
- **Accept what DataFusion accepts.** Ruled out: by default `n + n` wraps to a
  negative number where Postgres reports an error, and text is ordered by byte
  instead of by the database's collation.
- **Let a Postgres evaluate the expressions.** Exact, but it ties the engine to
  Postgres destinations or puts load on the source, and the roadmap rules out
  both.

The rest of this document is Claude's proposal unless it says otherwise.

## What a model may contain

One `SELECT` over one ordinary table, with an optional `WHERE`. Comments and one
trailing `;` are fine. CTEs and nested selects are fine when, together, they
select and filter one table.

```sql
with source as (
    select * from "app"."public"."orders"
)
select id as order_id, status, total, quantity * 2 as doubled
from source
where status = 'paid' and quantity > 0
```

**Table names.** `orders` means `public.orders`, as the `table` setting did.
`billing.orders` names the schema. `app.billing.orders` is accepted when `app`
is the source's database. Names follow Postgres's rules: unquoted names are
lowercased, quoted ones are not.

**Columns.** Each output column is a column of the table, renamed or not, or an
expression with an `AS` name. Two output columns cannot have the same name.
`SELECT *` means the table's columns at startup.

**Key.** The copy's key is the table's key. Every key column must be in the
output as a plain column. It may be renamed. If it is selected twice, the first
is the key. A model without its key is refused, naming the missing columns.

**What each type allows:**

| Column's type | Select, rename | `IS [NOT] NULL` | `=`, `<>`, `IN`, `IS [NOT] DISTINCT FROM` | Everything on the list below |
|---|---|---|---|---|
| `smallint`, `integer`, `bigint`, `boolean` | yes | yes | yes | yes |
| `text`, `varchar` | yes | yes | yes | only as a result of `CASE`, `COALESCE`, `NULLIF` |
| Every other type | yes | yes, except composite types | until 1.7, no | until 1.7, no |

- A composite value whose fields are all NULL counts as NULL in Postgres, and
  its text does not show that. So the NULL test is refused for composite types
  and domains over them.
- Text equality is refused on a column whose collation is nondeterministic,
  where Postgres may call different texts equal.

**The list:**

- `+`, `-`, `*`, `/`, `%`, unary minus, and `abs` on integers.
- `=`, `<>`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `IN` with a list, and
  `IS [NOT] DISTINCT FROM`.
- `AND`, `OR`, `NOT`, and `IS [NOT] TRUE`, `FALSE`, `UNKNOWN`, and `NULL`.
- `CASE` in both forms, `COALESCE`, and `NULLIF`.
- Casts between the three integer types, between `integer` and `boolean`, and
  from integers, booleans, and `varchar` to `text`.
- Integer, boolean, and text literals. A text literal is only ever text, so
  `n = '5'` is refused.

**Refused, each with its own message:** joins and more than one table; a table
that is another model's name and not a source table (one model reading another);
`GROUP BY`, `HAVING`, and aggregates; `DISTINCT`; window functions; `ORDER BY`;
`LIMIT`, `OFFSET`, and `FETCH`; `UNION`, `INTERSECT`, and `EXCEPT`; subqueries
inside expressions; a `SELECT` without a table; `FOR UPDATE`; `TABLESAMPLE`;
query parameters; a file with more than one statement; and a statement that is
not a `SELECT`. A file with `{{` or `{%` gets a message that slip-stream reads
compiled SQL. Any other function, operator, or cast is refused by name, which
covers `now()` and `random()`.

A construct in a CTE that nothing uses is refused all the same. So is a constant
part that fails, such as `1 / 0`: Postgres may compute it while planning and fail
even if no row needs it, and its versions differ in when they do.

## Checking models at startup

Checks run in two steps. Each reports every problem it finds in every model, and
the second runs only when the first finds none.

1. **Before connecting,** with the config's own problems: syntax, constructs,
   functions, and duplicate or missing output names.
2. **With the source's catalog:** the table and its columns exist, the types
   allow what the model does with them, the key is in the output.

```
error: 2 models have problems
  /srv/slip/models/customers.sql line 1: public.customers has no column `emial` (did you mean `email`?)
  /srv/slip/models/paid_orders.sql line 4: `total` is numeric(10,2); until slice 1.7 a model can only select it, rename it, or test it for NULL
```

Then **Postgres is asked what the model means.** slip-stream has the source
prepare the model's SQL, which parses it and names its columns and their types
without running it. The answer must match slip-stream's own reading. This
catches a gap in our checks before any row is written: a difference stops
startup and names the model, the column, and both types. The session doing this
uses `search_path = public` and `standard_conforming_strings = on`. Postgres
reports a domain as the type under it, so domains are resolved before comparing.

A computed column gets the type Postgres reports. A plain column keeps its
declared type, as today.

## Computing rows

- One evaluator serves the fill and the stream, so a row means the same in both.
  `WHERE` is not sent to the source with the fill's reads.
- The filter runs first. Output columns are computed only for rows that pass,
  and a value nobody uses is never computed.
- Integer overflow is an error, as in Postgres, also in casts, `abs`, and unary
  minus. An integer literal, together with its sign, has the type Postgres gives
  it.
- **When a batch fails, it is computed again one row at a time.** In a trial,
  `n <> 0 and 10 / n > 1` failed with a division by zero on a batch and gave the
  right answer on each row alone.
- **A filter is a set of conditions,** as in Postgres: every `WHERE` in the
  model, split at its top-level `AND`s, with `NOT` moved inward first. A row is
  dropped when any condition is false or NULL, even if another one fails. It
  fails only when a condition fails and none drops it. Without this, two filters
  that work on Postgres 14 and 19 would stop slip-stream:
  `10 / n > 1 and n <> 0`, because Postgres tries the cheaper condition first,
  and `a <> 0 and b / c > 1` when `a` is NULL, because DataFusion goes on after a
  NULL and Postgres does not.

What a model writes for each source change:

| Source change | New row passes the filter | Written |
|---|---|---|
| Insert | yes | upsert |
| Insert | no | nothing |
| Update | yes | upsert, after a delete of the old key if the key changed |
| Update | no | delete of the old key |
| Delete | | delete |
| Truncate | | truncate, for every model on the table |

slip-stream does not work out whether the old row passed the filter, so a delete
can name a row the copy never had. That is harmless in Postgres. In a change file
it is an extra line, and the contract says so. Only a `REPLICA IDENTITY FULL`
table sends the old row, and one rule for all tables is simpler. Mirrors (2.1)
bring the old row for every table.

Today a change batch does not tell an insert from an update. It must from now
on. Otherwise a model that keeps one insert in a hundred would send 99 deletes
for nothing.

**A row that cannot be computed stops the run, once its source transaction
commits.** Until then the failure is only held, per model and key, and a later
change to that key or a truncate in the same transaction clears it. Nobody could
read the failing version on the source, and the model's SQL never failed there.

The message names the model, the output column or `WHERE`, the kind of error (such
as division by zero), and the source position, and never a value. A restart meets
the same row again. The way out is to start over, with a model that guards
against it, such as `a / nullif(b, 0)`, or after the row is fixed on the source.
The message says both.

During the catch-up a committed version that fails also stops the run, even if a
later transaction has already fixed it. Holding failures until the fill's end
would need them saved across restarts, for a rare case that starting over
solves.

## Following several tables

- slip-stream follows exactly the tables its models read. Each must pass the
  source checks that exist today, and problems of all tables are reported
  together. One publication must include them all.
- The `table` setting is gone. Using it gives a message that models name their
  table in `FROM`.
- A source transaction stays whole across tables. Changes to one table keep
  their order.
- **Only the columns models read are carried**, plus the key. This narrows two
  limits:
  - `REPLICA IDENTITY FULL` is needed only when a model reads a column that can
    hold large values.
  - A column change on the source stops the run only when a model reads that
    column.
- A generated column the publication does not publish is refused when a model
  reads it, also through `*`. Today it is silently missing from the copy.
- A table that other tables inherit from is refused. In Postgres the model would
  include their rows, and slip-stream follows only the table itself.

## The first fill

- Tables fill one after another, in name order. Each table is read once, and its
  rows go to every model that reads it. Rows that fail the filter are dropped.
- Progress is saved per table. After a restart, a finished table is not read
  again, and the one in progress resumes after its last key.
- The fill ends once, after the last table. The stream then replays from the
  slot's position, and when it passes the fill's end, all copies take their real
  names in one commit.
- Progress lines name the table and count it, such as "table 2 of 3".

## What the destination records

**Postgres.** The schema holds one table per model, and slip-stream's own
tables, which record:

- For the stream: what is recorded today, without the table's name.
- For each source table: its key, the name and declared type of every column the
  models read, and how far its fill has come.
- For each model: its name, its source table, its SQL, its phase, and how many
  rows of its table have been read. The phase is `waiting` until its table's turn
  comes, `filling` while its table is copied, `catching up` from then on, and
  `current` once it is live. This is the status row that readers and tools may
  query, and the setup guide documents it.

A model's key index takes the name `<model>_pkey`. When that is longer than
Postgres's 63 bytes, or another model has that name, it gets a name that no other
model's table or key index can have.

**Change file.** The header holds the same facts about the models and the source
tables' columns, instead of one table's name. Each change line names its model
instead of a table.

Both formats get a new version. Copies and files from earlier slices must start
over, with a message like the one slice 1.4 added.

## Restarting

At startup the recorded models are compared with the files:

- **Same models, same meaning:** resume.
- **Anything else:** refuse, and list every model that was edited, added, or
  removed. The message offers two ways on: put the files back as they were, or
  start over. The start-over steps drop the tables of every recorded model.

Comments, spacing, and the case of keywords and unquoted names do not count as
an edit. The recorded SQL is stored as written, and both texts are read by the
running version, so upgrading slip-stream is not taken for an edit.

**A changed source table** is refused, for both kinds of destination, when its key
or the name or type of a column a model reads is not what was recorded. This
includes columns a model only filters or computes with. If `quantity` is rewritten
by a type change while slip-stream is stopped, the copy of
`select id from orders where quantity > 0` looks the same but holds the wrong
rows. The same check applies while running, where today only the Postgres
destination makes it.

## What the user sees

`run` prints each model with its table:

```
  models       2 in /srv/slip/models
    customers    from public.customers
    paid_orders  from public.orders
```

The example pipeline runs its two models as they are, without `table`.

## Tests

- **Expressions match Postgres.** Everything on the list, alone and in random
  nestings, over rows of edge values (NULL, zero, the least and greatest of each
  integer type, empty text). Each is computed by slip-stream and by Postgres.
  Values and types must agree, and an output column must fail for the same rows.
  A filter must give Postgres's rows whenever Postgres does not fail. The
  generator makes no constant part that fails. A failure prints its seed.
- **Models that Postgres can run keep running:** the two filters above; a row
  that is inserted with a zero and fixed in the same transaction; and a model
  that selects a domain column.
- **Refusals.** One test per refused construct, for its message and line.
- **The harness** runs a workload over two tables, with several models: a whole
  table, a filtered one, a reshaped one, a dbt-style CTE, and two on one table.
  Every checkpoint compares every model with its SQL on the source. The workload
  makes rows enter and leave the filter often, and the test fails if either
  never happened. A deliberately skipped delete, for a row leaving a filter,
  must be caught.
- **Whole transactions across tables.** While the source moves an amount between
  two tables in single transactions, a reader of both copies always sees the same
  total.
- **Fill.** All models go live in one commit. Killed while the second table
  fills, slip-stream does not read the first again.
- **Restart.** An edited, an added, and a removed model are each refused and
  named. A file that changed only in comments and spacing resumes. A column that
  a model only filters by, retyped while slip-stream is stopped, is refused, for
  both kinds of destination.
- **Batch errors.** A model whose `WHERE` guards a division keeps running on rows
  with zero. One without a guard stops, and its message holds no value.
- The kill tests run with models over two tables.

## Done when

Everything below holds on Postgres 14 to 19.

- The tests above pass, and so does every existing test that still applies.
- The example pipeline loads and prints its models.
- Both setup guides describe models, several tables, and the status rows.
- `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and
  `cargo test` pass.
- The builder reports the build time, the binary's size, and the suite's
  duration before and after. DataFusion is by far the largest dependency so far:
  a scratch project with a narrow set of its features locked 243 packages.

## Constraints

- DataFusion parses, checks, and evaluates expressions. Its execution engine is
  not used (roadmap). Take only the parts and features this needs, at a version
  that shares the Arrow version slip-stream already uses. Version 56 does.
- Nothing on the source is created or changed, and no model is ever run there.
- The secret rules from slice 1.1 and the rule against customer data in messages
  hold. A model's own SQL may be quoted.
- What a model means is kept apart from Postgres-specific code where it can be:
  asking the source what a model means is the source's part, so another kind of
  source can answer in its own way.
- Never call `std::env::set_var`.

## Known limits after this slice

- Adding, editing, or removing a model means starting every model over, until
  item 3.
- One row that a model cannot compute stops all models. During the catch-up, so
  does an old version of a row that has been fixed since.
- All models wait for the largest table on the first start, and the slot holds
  WAL for all the fills together.
- With `SELECT *`, a column added to the source makes the next start refuse the
  copy, because the model now has another column. Naming the columns avoids it.
- Deletes can name rows the copy never had.
- Expressions work on integers, booleans, and, for equality, text.

## How later slices build on this

| Slice | Uses |
|---|---|
| 1.7 | Moves more types into the right-hand columns of the type table, and adds text functions. |
| 1.8 | Takes over the recorded models along with the position. |
| 2.1 | The columns models read say what a mirror holds. |
| 2.3 | A model listed under two tables. |
| 3.1 | The comparison of recorded models with the files. |

None of this is built now. It is here to check that the design holds.

## Left to the builder

- Module layout, names, and types, and how the source and destination contracts
  carry several tables and models.
- Which DataFusion crates to use, and whether slip-stream evaluates its plan or
  only its expressions.
- The layout and names of slip-stream's own tables, and of the change file's
  header.
- How an insert is marked in a change batch.
- The exact wording of messages, each pinned by a test.
- How the harness's workload spreads over two tables.

## Changes to other documents

Made together with this design:

- **`first-release.md`, 1.6:** models may read different tables, and expressions
  cover integers, booleans, and text equality.
- **`first-release.md`, 1.7:** adds expressions over the types it maps, and text
  functions.
- **`first-release.md`, known limits:** the ones this slice narrows or adds.
- **`roadmap.md`:** a dbt adapter joins the list after the first release. It
  depends on item 9.
