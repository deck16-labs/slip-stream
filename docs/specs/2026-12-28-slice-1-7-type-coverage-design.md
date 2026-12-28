# Slice 1.7: Postgres type coverage

Status: design, 2026-12-28, revised the same day. Written by Claude. The first
version was built without a design discussion. The project owner then decided how
values travel: as native Arrow types between sources, the engine, and destinations,
which revises "How a value travels", "What computes", and "What has to match
Postgres" below. They approved that revision as it is summarized there, and later two
more decisions: that domains arrive without their constraints, and that extension types
need their extension on the destination. The other decisions here are Claude's calls.

From `docs/first-release.md`:

> **Delivers:** A defined mapping from Postgres types to Arrow and back. Common
> types are covered fully. All other types travel as text and are restored at a
> Postgres destination. [...] This slice widens the Arrow mapping and restores
> the remaining types: enums, domains, composite types, and extension types.
> Models can then compute and compare with the types it maps, and use text
> functions and text ordering.
>
> **Done when:** A table with a column of every listed type arrives with
> identical values, including NULLs and extreme values. Expressions over the
> mapped types give what Postgres gives.

## Intent

A model can filter and compute on money, dates, and statuses, not only on
integers. A copy has the source's types, so readers use it as they would use the
source.

## Goals

- Models compute with `numeric`, `real`, `double precision`, `date`,
  `timestamp`, `timestamptz`, `uuid`, `char(n)`, and enums.
- Text functions, `LIKE`, and text ordering, wherever they can be exact.
- Enums, domains, composite types, and extension types arrive as themselves.
- A label added to an enum on the source does not mean starting over.

## Non-goals

- Computing with `json`, `jsonb`, `time`, `interval` columns, arrays, ranges, and
  every other type. They pass through, as today.
- Time zones other than UTC in expressions.
- Following any other change of a type while running (slice 4.7).

## Anti-goals

- A result that is silently wrong: see "What has to match Postgres".
- A value that arrives changed because slip-stream decoded it and wrote it again.
- A source or a destination that has to know how another system writes a value.
- A pipeline that stops because the copy enforces a rule the source does not.

## Decisions and approaches considered

### What has to match Postgres

Models are written in Postgres's SQL, so what Postgres gives is what a result is
checked against. That is not worth any price:

- **It must match** where a difference changes a result that people use: `NULL`s,
  integer division, exact decimals, rounding, calendar dates, and the order of texts.
- **It must fail, and never go wrong silently,** where slip-stream cannot give the
  result: an overflow, a value with no place in its type. What is known before a row
  is read is refused at startup.
- **It may differ** in what nobody is likely to use, if this document and the guides
  say so. "Known limits" lists all there is.

### How a value travels

- **As native Arrow types (chosen).** A source turns what it reads into Arrow's types,
  and a destination turns those into what it writes. So a MySQL source or a Parquet
  destination never has to know how Postgres writes a date, and other tools can read a
  batch as it is.
- **As Postgres's text, with its kind beside it.** The first version of this slice. A
  value that is only copied is never decoded, so it cannot change, and every value
  Postgres has fits. But it makes Postgres's text the contract between all sources and
  destinations.

The chosen way costs time: a value that is only copied is read into its Arrow type and
written again. For a row of seven columns of different types that came to 2.2
microseconds more in a release build, or about 2 seconds for a million rows. Floats and
timestamps make up most of it.

| Postgres | In a change batch |
|---|---|
| `smallint`, `integer`, `bigint`, `boolean`, `text`, `varchar` | the Arrow type |
| `real`, `double precision` | `Float32`, `Float64` |
| `numeric(p,s)` up to 76 digits | `Decimal128` up to 38 digits, `Decimal256` past them |
| `date`, `time` | `Date32`, `Time64` in microseconds |
| `timestamp`, `timestamptz` | `Timestamp` in microseconds, the second with the zone `UTC` |
| `bytea` | `Binary` |
| `uuid` | `FixedSizeBinary(16)`, as Arrow's extension type `arrow.uuid` |
| `json`, `jsonb` | text, as `arrow.json` |
| `numeric` without a size, or past 76 digits | text, marked as a `numeric` |
| `char(n)`, enums | text, marked as such |
| everything else | text, as `arrow.opaque` with the type's name |

A domain travels as the type under it. Arrow has no type for a `numeric` without a
size: a decimal has one scale for its whole column. Arrow's own Postgres driver reads
every `numeric` as text for that reason.

Some values have a type with a place in Arrow, and none for themselves:

- **`infinity`** in a date or a timestamp is the greatest value its Arrow type holds, and
  `-infinity` the least, as inside Postgres. That is part of the interface: a destination
  must look for them. DataFusion does not, and makes `294247-01-10` of an infinite
  timestamp cast to a date, so nothing but our own code may compute with them.
  Comparing them is safe.
- **`24:00:00`** is the number of microseconds in a day, one past what Arrow allows for.
- **`NaN` in a `numeric` with a size, and timestamps past 294247-01-10 04:00:54,** have no
  place. slip-stream stops at such a row, and names the column. Both can be left
  behind: they are rare, and carrying them would cost every other value its type.

### What computes

Measured, not guessed: DataFusion's own operators and functions computed 522
expressions over native types, on Postgres 19, for 300 rows of everyday values and 300
of extreme ones. On everyday values 53 expressions gave another result or none, and on
extreme ones 129. Among them: `3.5::integer` is 3 and not 4, `1 / 19.99` is 0.0500 and
not 0.05002501, the seconds of a timestamp lose their fraction, and a float divided by
zero is infinite and not an error.

- **Numbers, dates, and times: our own code (chosen), on Arrow's types.** It gives what
  Postgres gives for all 522.
- **Texts: DataFusion's functions (chosen)** for `||`, `concat`, `length`, the trims,
  `substring`, `left`, `right`, `replace`, `position`, `starts_with`, and `LIKE`. They agree
  with Postgres wherever it gives a result. Three stay ours: `lower` and `upper`, which
  follow the source's collation; `ESCAPE`, which DataFusion does not have; and
  `split_part`, which DataFusion splits from the other end for a negative number.
- **DataFusion for all, with corrections.** With five corrections, 24 everyday expressions
  still differed, and infinite dates had to be kept from it.

A `numeric` without a size is text between two steps also, and each step reads it as an
exact decimal of our own. Postgres's rules for the number of digits of a result are
short, and can be followed exactly.

### What depends on the source's settings

Some of Postgres's answers depend on a server's collation, its time zone, or its
date style. slip-stream cannot know all of these, so:

- **Time zone:** whatever depends on the session's time zone is refused:
  `timestamptz` to `date`, `timestamp`, or `text`, `date_trunc`, `extract`, and
  arithmetic on it, and comparing it with a `date` or `timestamp`. The message
  offers `at time zone 'UTC'`, which says what is meant and is exact.
- **Text order** follows the collation, whose rules are in the server's operating
  system or ICU version. `<`, `>`, `BETWEEN`, and the like work where Postgres
  orders by byte: the collations `C` and `POSIX`, and the built-in provider's. Any
  other text needs `collate "C"`, and the message says so.
- **`lower`, `upper`, and `ILIKE`** follow the collation too, one character at a
  time, except with ICU. slip-stream asks the source at startup what each
  character becomes under the collations its models use. For an ICU collation it
  refuses, and offers `collate "C"`.
- **Encodings:** a function that counts, orders, or changes characters is refused in a
  database whose encoding is not UTF8, where characters are others or have another
  order.
- **Dates as text** are written as `DateStyle = ISO`, Postgres's default, and that
  is the one form a literal may have.

### Where a type of the source's own lives in the destination

- **slip-stream makes it, in its own schema (chosen).** Nothing to prepare, and
  the schema stays the only place slip-stream writes to.
- **The user makes the types first.** One more thing to do and to keep in step.

Extension types cannot be made this way. The destination must have the extension.
If it does not, slip-stream refuses at startup, names the column and the extension,
and offers `CREATE EXTENSION`, or selecting `column::text` instead.

### Domains

- **The domain, without its constraints and default (chosen).** The source has
  already checked the values. A `NOT VALID` constraint holds only for new rows,
  and a constraint may be changed or call a function the destination lacks. Each of
  these would stop the copy for a row that the source accepts.
- **With its constraints.** Ruled out for that reason.

### A new label of an enum

Today a new label is just another text. With a real enum in the copy, the
destination refuses it. So slip-stream adds it, in its place among the others:

- At every start, labels that the source has and the copy's type lacks are added.
- While running, a value the destination refuses for this reason makes slip-stream
  connect again, once, which adds the label. The transaction is then written
  whole.

A label that was removed or renamed, or a composite type whose fields changed, is
refused like a changed column, with the steps to start over. A value the destination
refuses is never quoted in a message, though Postgres's own error quotes it.

## What a model may contain

Added to slice 1.6's list:

**Literals.** Numbers with a point or an exponent, or past `bigint`, are
`numeric`. A text literal next to a value of another kind takes that kind, as in
Postgres: `created_on >= '2026-01-01'`, `status = 'paid'`. `date '...'`,
`timestamp '...'`, `timestamptz '...'`, and `interval '...'` work too. A
`timestamptz` must have its offset.

**Numbers.** `+ - * / %`, unary minus, and comparisons over every pair of numeric
kinds, with Postgres's result type. `abs`, `round`, `trunc`, `ceil`, `ceiling`,
`floor`, and `sign`. Casts between all of them, to `numeric(p,s)`, and to `text`.

**Dates and times.** Comparisons; `date + integer`, `date - integer`,
`date - date`; a `date` or `timestamp` plus or minus an `interval` literal; casts
between `date` and `timestamp`, and from both to `text`; `date_trunc`, `extract`,
and `date_part`; `at time zone 'UTC'` on both kinds of timestamp.

A `char(n)` compares only with another `char(n)` or a literal, and not with a `text`:
Postgres picks a different comparison for `varchar` than for `text` there.

**Text.** `||`, `length`, `char_length`, `character_length`, `lower`, `upper`,
`trim`, `btrim`, `ltrim`, `rtrim`, `substring`, `substr`, `left`, `right`,
`replace`, `strpos`, `position`, `split_part`, `starts_with`, `concat`, `LIKE`,
`ILIKE`, and `collate "C"`.

**Enums** compare with `=`, `<>`, `IN`, and `IS [NOT] DISTINCT FROM`. A domain
works as the type under it.

**`::text`** works on any type whose text does not depend on a setting, also on
one that a model can otherwise only select.

## Restoring types

- slip-stream creates each enum, domain, and composite type that a model's output
  uses, and those they are made of. It keeps the type's name when no other type
  or model of the pipeline has it, and else puts the source's schema in front.
- `_slip_stream_types` records each with its definition. The steps to start over
  drop the types too.
- Ranges made by the user, and base types that no extension owns, still arrive as
  `text`.
- Copies of earlier slices must start over. Change files are unchanged, except that a
  domain over an integer type or `boolean` is a JSON number or boolean now. Every other
  value is a string still, as Postgres writes it.

## Tests

- **Expressions match Postgres:** the comparison test from slice 1.6, with columns
  of every new kind holding extreme values, every construct above, and the random
  nestings. Values, types, and failures must agree.
- **Every type arrives:** a table with a column of every listed type, with NULLs
  and extreme values, is filled and streamed. The copy's values equal the
  source's, and so do its column types.
- **Nothing changes on the way:** many random values of each type that is decoded reach a
  change file as the text that Postgres writes for them.
- **What has no place** stops slip-stream, in the first copy and in the stream, with a
  message that names the column.
- **The harness** runs a workload over such a table.
- **Types:** a label added while running and while stopped, a label renamed, an
  extension missing, two types of one name, and a domain whose old rows break its
  constraint.
- **Refusals:** each has its message.

## Done when

- The tests above pass on Postgres 14 to 19, with every existing test that still
  applies.
- Both setup guides and `first-release.md` describe what changed.
- `cargo fmt --check` and `cargo clippy --all-targets -- -D warnings` pass.

## What testing against Postgres corrected

Each of these differed from the first version, and has a test now:

- `sign('NaN')` is 0 for a float, and `NaN` for a numeric.
- `nullif(real, integer)` stays a `real`, and `nullif(integer, real)` does not.
- Of two shortest forms of a float that are equally near, Postgres writes the even one.
- A timestamp compares with a date that no timestamp can hold.
- A step whose arguments are all constants gave one value for a whole batch, which
  ended the process.
- `LIKE` with a long pattern overflowed the stack.

An independent review found more, which the comparison could not reach:

- `substring(x, '2')` is a regular expression to Postgres, and is refused now.
- `LIKE ... ESCAPE` with `%`, `_`, or a letter under `ILIKE`.
- `xml::text` keeps a declaration that the value's own text form leaves out, so the
  cast is refused.
- Texts in another encoding than UTF8.
- Postgres's error for a refused value quotes the value for more codes than one.

The change to Arrow's types found more, partly in a second review:

- `split_part` with a negative number and a separator that can overlap itself is not what
  DataFusion makes of it.
- `coalesce(total)` is simplified to the column `total`, whose decimals did not match the
  text that the output was declared as. That ended the process.

## Known limits after this slice

- A `NaN` in a `numeric` with a size, or a timestamp past 294247-01-10 04:00:54, stops
  slip-stream if a model reads its column. A computed timestamp past that is out of range.
- A `LIKE` pattern that ends in its escape character fails in Postgres when a text gets
  that far. Here the character stands for itself.
- A cast to a `numeric` with a size fails for `NaN` where it is a column of its own, which
  travels as an Arrow decimal.

- `lower`, `upper`, `ILIKE`, and text ordering need `collate "C"` under some
  collations.
- Time zones other than UTC are not available in expressions.
- A renamed enum label, or a composite type whose fields changed, means starting
  over.
- The copy's domains do not check anything.
