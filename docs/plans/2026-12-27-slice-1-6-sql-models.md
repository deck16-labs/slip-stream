# Slice 1.6: SQL Models on One Table Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A folder of SQL files says what the destination holds. Each file selects, computes, and filters one source table, several run in one pipeline, and each destination table always equals its SQL run on the source.

**Architecture:**

- **`src/model/` is new and knows no source.** A model file is parsed and its constructs checked at load, then its names and types are checked against the source's catalog. The result is a `Plan`: the models, and for each source table the columns they read.
- **The engine runs the models.** The source sends rows of the tables. One evaluator, used by the fill and the stream, turns each batch into writes per model. The engine holds a row that cannot be computed until its transaction commits.
- **The edges carry several tables and models.** The source follows every table in the plan. Each destination keeps one copy per model, records the models and tables it was made from, and refuses to resume when they changed.

**Tech Stack:** Rust 1.100 (edition 2024). New: `sqlparser` 0.63 (DataFusion's parser), `datafusion-common`, `datafusion-expr`, and `datafusion-physical-expr` 56 (all `default-features = false`), `arrow-select` 60.

**Spec:** `docs/specs/2026-12-27-slice-1-6-sql-models-design.md`. Read it with this plan. The plan cites its sections and does not repeat its tables.

## Global Constraints

- Nothing on the source is created or changed, and no model is ever run there. New on the source: catalog `SELECT`s, and `prepare` of a model's SQL on the reader's session.
- `src/model/`, `src/engine*`, `src/fill.rs`, `src/change.rs`, `src/source/mod.rs`, `src/dest/mod.rs`, and `src/dest/jsonl/` never use `crate::pg`, `tokio_postgres`, `pgwire_replication`, or `source::postgres`.
- A row's values never appear in a message. DataFusion and Arrow quote them (`Can't cast value 3000000000 to type Int32`), so never format one of their errors: match its kind. A model's own SQL may be quoted. The secret rules from slice 1.1 hold.
- Every error a person can act on gives the steps to fix it, with real names filled in. Messages below are exact, and each is pinned by a test.
- No test-only code or switches in the shipped binary. Never call `std::env::set_var`.
- DataFusion's execution engine is not used, and neither is its planner (see below).
- Start every shell with `export PATH="$HOME/.cargo/bin:$PATH"`. This machine has no Postgres: run tests in the containers from the worktree, such as `docker compose run --rm pg18 cargo test --locked --test harness`. Run a `cargo build` locally first after changing `Cargo.toml`, because the container mounts the source read-only.
- Each task ends with `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and the whole suite on pg18 passing.
- Commit messages: a short imperative sentence, like the existing history, ending with the Co-Authored-By trailer your session supplies.

## Decisions made in this plan

Trials against DataFusion 56 and Postgres 14, 18, and 19 settled these. The first two are worth the project owner's look.

1. **DataFusion parses and evaluates; our code checks names and types on its syntax tree.** Its planner does not fit: it drops a CTE nothing uses, fails `total + 1` with its own message before ours, types every integer literal as `bigint`, and gives no line for `*`.
2. **`NULL` as a value is refused** (`case when x then null end`), because the spec's list of literals leaves it out. An omitted `ELSE` and `nullif` still give NULL.
3. **Only `'...'` and `$$...$$` are text literals.** `E'...'` and `U&'...'` are refused: a difference in how an escape is read would change a filter, and Postgres's answer about types would not show it.
4. **Equality between two columns of different, non-default collations is refused.** Postgres prepares it and then fails on the first row.
5. **A cast to the type a value already has is accepted,** such as `'paid'::text`.
6. **Filters are simplified as Postgres simplifies them** (Task 3): constants are folded, and what every arm of an `OR` shares is taken out. All three versions run `(flag and 10 / n > 1) or (flag and n = 3)` without an error when `flag` is NULL and `n` is 0.

## Review Focus

1. **Text literals holding quotes, backslashes, newlines, or non-ASCII.** `where note = 'it''s a \ b'` must match exactly those rows. Tests: `text_literals_are_read_as_postgres_reads_them` (Task 1), and the edge texts in Task 3's comparison.
2. **Operators without parentheses**, such as `not a = b is null` or `-n % 2`. A different binding changes the meaning without changing a type. Test: Task 3's generator leaves the parentheses out half the time.
3. **Names that need quotes, are 63 bytes long, or collide:** a table `"Order Lines"`, an output `"Mixed Case"`, models `orders` and `orders_pkey` side by side. Tests: `quoted_names_keep_their_case` (Task 2), `every_model_gets_its_own_key_name` (Task 6).
4. **Two tables of one name in different schemas**, `public.orders` and `billing.orders`. Rows must never reach the other's model, in the fill or the stream. Test: `tables_of_one_name_in_two_schemas_stay_apart` (Task 8).
5. **A filter that keeps nothing.** The fill must still record its progress, resume, and go live with an empty table. Test: `a_filter_that_keeps_nothing_still_fills_resumes_and_goes_live` (Task 8).

---

## File Structure

```
src/model/mod.rs                Model, ModelProblem
src/model/parse.rs              text -> Parsed: one SELECT, its constructs, its table
src/model/expr.rs               Expr and Postgres's type rules
src/model/check.rs              names and scopes: Parsed + Catalog -> CheckedModel
src/model/plan.rs               Catalog, CheckedModel, Plan; comparing with what was recorded
src/model/eval.rs               folding, conditions, Evaluator
src/config/{mod,models}.rs      models parsed at load; the `table` setting goes
src/summary.rs                  models with their tables
src/change.rs                   Op::Insert
src/fill.rs                     Opened by table; FillRows
src/engine.rs, engine/fill.rs   run the models; fill table by table
src/engine/models.rs            evaluators per table, held failures, ModelError
src/source/mod.rs, dest/mod.rs  contracts carry a Plan
src/source/postgres/checks.rs   many tables; S23; problems reported together
src/source/postgres/mapper.rs   many tables; only the columns read; R6
src/source/postgres/describe.rs what Postgres says a model means
src/dest/postgres/*             one copy per model; format 3; D20, D21
src/dest/jsonl/*                lines name the model; format 3; F9, F10
tests/expressions.rs            slip-stream and Postgres compute the same (Task 3)
tests/models.rs                 models end to end, for both destinations (Tasks 8, 9, 10)
tests/support/*, tests/harness.rs, tests/kill.rs   several models over two tables
```

---

### Task 1: Read model files

**Files:**
- Create: `src/model/mod.rs`, `src/model/parse.rs`
- Modify: `Cargo.toml` (`sqlparser = "0.63"`), `src/lib.rs`, `src/config/models.rs`, `src/config/mod.rs`, `src/summary.rs`, `tests/support/cases.rs`, `tests/cli.rs`

**Interfaces:**
- Produces (`src/model/mod.rs`); `config` re-exports `Model` in place of its own:

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Model { pub name: String, pub path: PathBuf, pub sql: String, pub parsed: Parsed }
impl Model {
    pub fn parse(name: &str, path: &Path, sql: &str) -> Result<Model, Vec<ModelProblem>>;
    pub fn table(&self) -> &TableName;
}
/// Displays as "{path} line {line}: {message}".
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelProblem { pub path: PathBuf, pub line: usize, pub message: String }
```

- Produces (`src/model/parse.rs`): `pub struct Parsed`, holding the `Query`, the one `table: TableName`, its line, and the `database: Option<String>` before it.

Rules:
- Parse with `PostgreSqlDialect`. Walk every part of the tree, also CTEs nothing uses. Report every problem, in line order.
- Destructure `Query`, `Select`, `Function`, `TableFactor::Table`, and `Cte` without `..`, so that a parser upgrade that adds a construct does not compile until someone decides on it. Every enum's catch-all arm refuses.
- A problem's line is where its node's `span()` starts. `LIMIT`, `FOR UPDATE`, `DISTINCT`, and others have no span: take the first token with their keyword at or after the enclosing `SELECT`, from `Tokenizer::tokenize_with_location`.
- `Expr::Nested` is transparent. Unquoted names are lowercased (ASCII only), quoted ones are kept.
- One table in the whole file, counting unused CTEs. A name is a CTE only where that CTE is in scope: in `with orders as (select * from orders)`, the inner one is the table. sqlparser reads `from only orders` as a table `only` with an alias: refuse an unquoted `only`.
- Every `SELECT`'s output needs names, and no two alike. `*` and `t.*` are left to Task 2.

Messages. `{X}` stands for `{X} is not supported in a model`:

| Construct | Message |
|---|---|
| join, comma, or second table | `a model reads one table; joins are not supported yet` |
| the rest of the spec's list | `{GROUP BY}`, `{HAVING}`, `{DISTINCT}`, `{WINDOW}`, `{ORDER BY}`, `{LIMIT}`, `{OFFSET}`, `{FETCH}`, `{UNION}`, `{INTERSECT}`, `{EXCEPT}`, `{FOR UPDATE}`, `{TABLESAMPLE}`, `{a subquery in an expression}`, ``{the query parameter `$1`}`` |
| functions | ``{the aggregate `count`}``, ``{the window function `row_number`}`` (any call with `OVER`), ``{the function `now`}`` |
| other syntax | `{WITH RECURSIVE}`, `{VALUES}`, `{LATERAL}`, `{ONLY}`, `{a function in FROM}`, `{SELECT INTO}`, ``{the operator `\|\|`}``, ``{a cast to `NUMERIC(3,1)`}``, ``{the literal `E'x'`}``, `{NULL as a value}`, ``{the expression `a[1]`}`` |
| no `FROM` | `a model needs a table: add FROM` |
| second statement | `a model is one SELECT; a second statement starts here` |
| other statement | ``a model is a SELECT, not `INSERT` `` (the first keyword) |
| `{{` or `{%` anywhere in the file | `` `{{` is templating, and slip-stream reads compiled SQL: for dbt, the files in target/compiled `` |
| syntax error | `syntax error: {sqlparser's message without its position}` |
| no name | `` `quantity * 2` needs a name: write `quantity * 2 AS <name>` `` |
| same name twice | ``two output columns are named `status` `` |
| long name | ``the name `{name}` is longer than 63 bytes, where Postgres cuts names`` |
| number other than plain digits, or past `bigint` | `` `1.5` is numeric, which a model cannot compute with until slice 1.7 `` |

The accepted casts are to `smallint`, `integer`, `bigint`, `boolean`, `text`, and their aliases (`int2`, `int4`, `int`, `int8`, `bool`). `abs`, `coalesce`, and `nullif` are accepted unquoted, unqualified, with plain arguments (1, 1 or more, and 2).

- [ ] **Step 1: Record the numbers before.** With no code changed, in a new target folder under your scratch space: the time of `cargo build --release`, the size of the binary, and the suite's duration on pg18. Task 12 reports them.
- [ ] **Step 2: Write the failing tests** in `src/model/parse.rs`:
  - `the_spec_example_is_read`: the spec's CTE example gives `table` `public.orders` and `database` `Some("app")`.
  - `a_table_is_named_as_postgres_names_it`: `Orders` → `public.orders`, `"Orders"` → `public.Orders`, `billing.orders` → `billing.orders`.
  - `every_refused_construct_has_its_message_and_line`: one row per message above, each with its construct on line 2, such as `("select id from orders\norder by id", 2, "ORDER BY is not supported in a model")`.
  - `a_construct_in_an_unused_cte_is_refused`: `with x as (select count(*) as n from orders) select id from orders`.
  - `every_problem_of_a_file_is_reported_in_line_order`: `limit 1` and `distinct` in one file give two problems.
  - `comments_and_one_semicolon_are_fine`: `-- c\nselect id /* a /* b */ */ from orders; -- end`.
  - `text_literals_are_read_as_postgres_reads_them`: `'it''s'` is `it's`, `'a\nb'` with a backslash keeps the backslash, `$$x'y$$` is `x'y`, and `E'x'`, `U&'x'`, `B'1'`, `X'1F'`, `N'x'` are refused.
  - `a_long_and_chain_is_read`: 2000 conditions joined by `and`.
- [ ] **Step 3: Write the failing tests** of the config:
  - `cases.rs` gains "model with a join": `expect` is `{dir}/models/orders.sql line 2: a model reads one table; joins are not supported yet`.
  - `summary.rs`'s and `cli.rs`'s expected output ends as below, names padded to the longest plus two:

```
  models       2 in {dir}/models
    customers  from public.customers
    orders     from public.orders
```

- [ ] **Step 4:** Run `cargo test --lib model:: config:: summary::`. Expected: FAIL.
- [ ] **Step 5: Implement** `parse`, then `read_model` in `config/models.rs`, which reports each `ModelProblem` through `ctx.report_general`. Its unit tests' `select 1` bodies become `select id from t`.
- [ ] **Step 6:** Run the tests (expected: PASS), then fmt, clippy, and the suite.
- [ ] **Step 7: Commit** with "Read models and refuse the constructs they cannot have".

---

### Task 2: Check models against the source's tables

**Files:**
- Create: `src/model/expr.rs`, `src/model/check.rs`, `src/model/plan.rs`

**Interfaces:**
- Consumes: `Model`, `Parsed`, `ModelProblem` (Task 1); `ColumnSpec`, `ValueKind`, `TableShape`.
- Produces (`plan.rs`):

```rust
pub struct Collation { pub id: u32, pub is_default: bool, pub deterministic: bool }
/// What a model may do with a column besides selecting it.
pub enum Uses { All, Text(Collation), NullTest, Nothing }   // Nothing: composite types
pub struct SourceColumn {
    pub spec: ColumnSpec,               // its declared type is spec.source_type
    pub uses: Uses,
    /// Why no model can read it: the rest of a sentence that starts with its name.
    pub unreadable: Option<String>,
}
pub struct SourceTable { pub name: TableName, pub columns: Vec<SourceColumn>, pub key: Vec<String> }
pub struct MissingTable { pub name: TableName, pub near: Option<String> }
pub struct Catalog { pub database: String, pub tables: Vec<SourceTable>, pub missing: Vec<MissingTable> }

pub struct Output { pub spec: ColumnSpec, pub expr: Expr, pub line: usize }
pub struct CheckedModel {
    pub name: String, pub path: PathBuf, pub sql: String, pub table: TableName,
    pub outputs: Vec<Output>, pub conditions: Vec<Expr>,
    pub key: Vec<usize>,                // indices into outputs, in key order
}
impl CheckedModel {
    /// Same table, output names and expressions, and conditions.
    pub fn same_meaning(&self, other: &CheckedModel) -> bool;
}
/// Models in name order. Tables in name order, each with the columns its models read
/// and its key, in table order.
pub struct Plan { pub models: Vec<CheckedModel>, pub tables: Vec<TableShape>, /* catalog */ }
impl Plan {
    pub fn new(models: Vec<CheckedModel>, catalog: Catalog) -> Plan;
    pub fn table_of(&self, model: usize) -> usize;
    pub fn models_of(&self, table: usize) -> Vec<usize>;
    pub fn recorded_models(&self) -> Vec<RecordedModel>;
    pub fn recorded_tables(&self) -> Vec<RecordedTable>;
    pub fn compare_models(&self, recorded: &[RecordedModel]) -> Result<(), ModelsChanged>;
    pub fn compare_tables(&self, recorded: &[RecordedTable]) -> Result<(), TableChanged>;
}
pub struct RecordedModel { pub name: String, pub table: String, pub sql: String }
/// `columns` holds each column's name and declared type, in table order.
pub struct RecordedTable { pub table: String, pub key: Vec<String>, pub columns: Vec<(String, String)> }
pub struct ModelsChanged { pub edited: Vec<String>, pub added: Vec<String>, pub removed: Vec<String> }
pub struct TableChanged { pub table: String, pub difference: String }
```

- Produces (`check.rs`): `pub fn check_models(models: &[Model], catalog: &Catalog) -> (Vec<CheckedModel>, Vec<ModelProblem>)`. A model whose table is in neither list of the catalog is skipped: the source reports that table itself.
- Produces (`expr.rs`):

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Expr {
    Column(String),                                     // a column of the source table
    Int(i64, ValueKind), Bool(bool), Text(String), Null(ValueKind),
    Cast(Box<Expr>, ValueKind),
    Arith(Arith, Box<Expr>, Box<Expr>),                 // both sides of the result's kind
    Compare(Compare, Box<Expr>, Box<Expr>),             // both sides of one kind
    And(Vec<Expr>), Or(Vec<Expr>), Not(Box<Expr>), IsNull(Box<Expr>),
    Case(Vec<(Expr, Expr)>, Option<Box<Expr>>),         // every result of one kind
}
pub enum Arith { Add, Subtract, Multiply, Divide, Remainder }
pub enum Compare { Eq, Ne, Lt, Le, Gt, Ge, Distinct, NotDistinct }
```

Type rules (from trials on 14, 18, and 19):
- A literal, with its minus signs and through parentheses, is `integer` if it fits, else `bigint`: `-(2147483648)` is `integer`. `-32768::smallint` negates a cast.
- Arithmetic, comparisons, and the results of `CASE` and `COALESCE` take the wider integer type. Unary minus and `abs` keep theirs. `NULLIF` keeps its first argument's.
- Text is one kind: `text` and `varchar` mix freely.
- Lowering, so that `Expr` stays small: `-x` is `0 - x`; `abs(x)` is `CASE WHEN x < 0 THEN 0 - x ELSE x END`; `BETWEEN` is two comparisons under `AND`; simple `CASE` compares with `=`; `COALESCE` and `NULLIF` are `CASE`; `IS TRUE` is `IS NOT DISTINCT FROM true`; `IS UNKNOWN` is `IS NULL`. `x IN (a, b)` is `x = a OR x = b`, and `NOT IN` is `<>` under `AND`. Items without a column go first when there are at least two of them, otherwise the order is as written: Postgres does the same, and it decides whether `n in (10 / n, 0)` fails.

Scope rules: a CTE or nested select passes its columns up as expressions, with its conditions, so a used model flattens to one table. An alias hides the table's name. Alias column lists (`o(a, b)`, `x(a, b) as`) rename from the left. A column is *read* when it reaches an output or a condition.

Messages, on the line of the smallest part they name:

- ``public.customers has no column `emial` (did you mean `email`?)``, or for a CTE or alias `` `source` has no column `x` ``
- ``no table or alias `o` in FROM``
- `table public.ordrs does not exist in database app (did you mean public.orders?)`
- `` `paid_orders` is a model; one model cannot read another yet `` (a missing table named like a model)
- `public.orders is in database other, but the source reads database app`
- `` `total` is numeric(10,2); until slice 1.7 a model can only select it, rename it, or test it for NULL ``
- `` `pos` is point_pair, a composite type; a model can only select it or rename it, because its text does not show whether every field is NULL ``
- `` `status` is text; until slice 1.7 a model can only compare text with =, <>, IN, and IS [NOT] DISTINCT FROM ``
- `` `name` has a nondeterministic collation, where Postgres may call different texts equal; a model can only select it, rename it, or test it for NULL ``
- `` `a = b` compares two collations, which Postgres refuses ``
- `` `status = 5` compares text with integer ``; `` `flag + 1` needs integers, not boolean ``; `` `quantity` is integer, where a boolean is needed ``; `` `CASE` gives both integer and text `` (or `COALESCE`)
- `a cast from text to integer is not supported in a model`
- ``the output lacks key column `id` of public.orders: select it as a plain column`` (`key columns` and a list for several)
- ``two output columns are named `id` `` once `*` is expanded; `` `total` {unreadable} `` for a read column with a reason

`ModelsChanged` displays one line per non-empty list: `\n  edited: a, b`, `\n  added: c`, `\n  removed: d`. A recorded model is unchanged when its text is equal, or when it still parses, checks against today's catalog, and has the `same_meaning`. `TableChanged` displays as `{table} changed on the source since the copies were made: {difference}`, where the first difference is one of:
- `its key was (id) and is now (id, region)`
- ``column `quantity` was integer and is now bigint``
- ``column `note` is gone``
- ``the models now read column `extra`, which is new``

- [ ] **Step 1: Write the failing tests.** All share one catalog in database `app`: `public.orders (id bigint key, status text, total numeric(10,2), quantity integer, small smallint, big bigint, flag boolean, code varchar(10), pos point_pair, ci text nondeterministic, c1 text collation 1, c2 text collation 2, "Mixed Case" integer)` and `public.customers (id bigint key, email text)`.
  - `check.rs`:
    - `outputs_have_postgres_types`: each expression and its kind: `small + small` Int16, `small + 1` Int32, `quantity + big` Int64, `small % quantity` Int32, `-small` Int16, `abs(small)` Int16, `nullif(small, quantity)` Int16, `coalesce(small, quantity)` Int32, `coalesce(small, 1)` Int32, `-(2147483648)` Int32, `2147483648` Int64, `case when flag then code else 'x' end` Text, `code::text` Text, `quantity::boolean` Boolean, `flag < true` Boolean.
    - `every_type_problem_has_its_message_and_line`: one row per message above.
    - `the_type_table_is_followed`: every cell of the spec's type table, accepted or refused, for one column of each row.
    - `quoted_names_keep_their_case`: `select id, "Mixed Case" as "Out Put" from orders` works; `select id, Mixed Case` and `select id, mixed` do not.
    - `ctes_and_nested_selects_flatten`: a two-level model `same_meaning` as its flat form, conditions of both levels included.
    - `an_unused_cte_is_checked_too`: `with x as (select total + 1 as y from orders) select id from orders`.
    - `the_key_must_be_a_plain_column`: missing, `id + 0 as id`, renamed (fine), and selected twice (`key` is the first).
    - `every_models_problems_are_reported`.
  - `plan.rs`:
    - `a_plan_carries_only_the_columns_read`: `with s as (select * from orders) select id from s where quantity > 0` reads `id, quantity`; two models on one table read the union.
    - `comments_spacing_and_case_are_not_an_edit`, `a_changed_filter_is_an_edit`, `added_and_removed_models_are_named`, and `a_star_over_a_new_column_changes_the_table_not_the_model`.
    - `each_table_difference_is_told`: the four differences.
- [ ] **Step 2:** Run `cargo test --lib model::`. Expected: FAIL.
- [ ] **Step 3: Implement** `expr.rs`, `check.rs`, and `plan.rs`, in that order.
- [ ] **Step 4:** Run the tests (expected: PASS), then fmt, clippy, and the suite.
- [ ] **Step 5: Commit** with "Check models against the source's tables with Postgres's types".

---

### Task 3: Compute rows as Postgres does

**Files:**
- Create: `src/model/eval.rs`, `tests/expressions.rs`
- Modify: `Cargo.toml` (the DataFusion crates and `arrow-select`), `src/change.rs`, `src/model/check.rs`, `src/dest/postgres/apply.rs`, `src/dest/jsonl/lines.rs`

**Interfaces:**
- Consumes: `Expr`, `CheckedModel`, `TableShape`, `ChangeBatch`.
- Produces (`change.rs`): `Op::Insert = 2`, "a row that was not there before". `Op::Upsert` stays "the row now has these values". Both destinations write an `Insert` as they write an `Upsert`.
- Produces (`eval.rs`):

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureKind { DivisionByZero, OutOfRange, Other }
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Place { Where, Column(String) }
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failure { pub place: Place, pub kind: FailureKind }

/// Simplifies as Postgres's planner does. The error is a constant part that fails.
pub fn fold(expr: Expr) -> Result<Expr, (Expr, FailureKind)>;
/// A folded filter as the conditions a row must all pass.
pub fn conditions(filter: Expr) -> Vec<Expr>;

pub struct Evaluator { /* physical expressions over a TableShape's columns */ }
impl Evaluator {
    pub fn new(model: &CheckedModel, table: &TableShape) -> Evaluator;
    /// What the model writes for a batch of `table`'s rows, in the batch's order.
    pub fn apply(&self, batch: &ChangeBatch) -> Applied;
}
pub struct Applied {
    /// Upserts and deletes in the model's columns; may hold no rows.
    pub writes: ChangeBatch,
    /// The batch's rows that could not be computed, in order.
    pub failures: Vec<(usize, Failure)>,
}
```

`fold`, from the leaves up:
- A part without columns is computed on one row and becomes its value. If that fails, it is the error. A failing part is an error wherever it stands, also in a branch never taken.
- `Arith`, `Cast`, and every `Compare` except `Distinct` and `NotDistinct` give NULL when a side is the constant NULL.
- `AND` drops `true` and is `false` with a `false`; `OR` drops `false` and is `true` with a `true`. `CASE` drops arms whose condition is `false` or NULL, and ends at one that is `true`.

`conditions`: move `NOT` inward over `AND`, `OR`, and `NOT`; flatten nested `AND`s and `OR`s; from the leaves up, take what every arm of an `OR` has in common out in front (`(a AND b) OR (a AND c)` is `a AND (b OR c)`, and `a OR (a AND b)` is `a`); split the top `AND`.

`apply`:
1. For the rows that are not deletes, compute the conditions in order, each only on rows no earlier one dropped. Computing on several rows can fail for a row that is guarded, so on an error compute that condition again one row at a time. A row is dropped when a condition is false or NULL, also if an earlier one failed for it. It fails when one failed and none dropped it.
2. Compute the outputs on the rows that passed, again row by row on an error.
3. Write by the spec's table: `Insert` or `Upsert` that passes → `Upsert`; `Insert` that does not → nothing; `Upsert` that does not → `Delete` of its key; `Delete` → `Delete`. A failed row writes nothing.

DataFusion, from the trials:
- `BinaryExpr` wraps on overflow unless built `.with_fail_on_overflow(true)`. `NegativeExpr` always wraps, so it is not used.
- A constant gives a scalar: use `into_array(num_rows)`. A batch without columns needs `RecordBatchOptions::with_row_count(Some(1))`.
- The kind is in `error.find_root()`: `ArrowError::DivideByZero`, and `ArithmeticOverflow` or `CastError` for out of range.
- On one row, `AND` goes on after a NULL and stops at a false, as Postgres does inside an expression.

- [ ] **Step 1: Write the failing unit tests** in `eval.rs`. The table is `t (id bigint key, n integer, b bigint, flag boolean, s text)`. A helper builds the model from SQL with `Model::parse` and `check_models`.
  - `each_kind_of_change_writes_what_the_spec_says`: the spec's table, in one batch, for `select id, n * 2 as doubled from t where n > 0`: `Insert (1, 5)`, `Insert (2, -5)`, `Upsert (3, 5)`, `Upsert (4, -5)`, `Delete 5` give `upsert 1 10`, `upsert 3 10`, `delete 4`, `delete 5`.
  - `a_guard_holds_in_any_order`: with `n` 0, 5, and NULL in one batch, `n <> 0 and 10 / n > 1` and `10 / n > 1 and n <> 0` both keep only 5, without a failure.
  - `a_null_condition_drops_a_row_another_fails_for`: `flag and 10 / n > 1` with `flag` NULL and `n` 0.
  - `what_or_arms_share_is_a_condition_of_its_own`: the filter in Decision 6, and `flag or (flag and 10 / n > 1)`.
  - `an_unguarded_failure_names_its_place_and_kind`: `10 / n > 1` gives `Where`, `DivisionByZero`; `b::integer as x` with 3000000000 gives `Column("x")`, `OutOfRange`; so do `-b` and `abs(b)` for the least bigint, while `b % -1` is 0.
  - `outputs_are_not_computed_for_rows_that_do_not_pass`: `select id, 10 / n as x from t where n <> 0`.
  - `constants_fold`: `where (10 / n > 1 and false) or flag` never fails.
- [ ] **Step 2: Write the failing check test** `a_constant_part_that_fails_is_refused` in `check.rs`: `1 / 0`, `2147483647 + 1`, and `case when quantity = 5 then 1 / 0 end` give `` `1 / 0` always fails: division by zero `` (or `integer out of range`), also in an unused CTE.
- [ ] **Step 3: Write the comparison** `tests/expressions.rs`, `random_expressions_match_postgres`, seeded with `Rng::from_env`:
  - Table `edge`: `id bigint primary key`, and two nullable columns each of `smallint`, `integer`, `bigint`, `boolean`, `text`, and `varchar(10)`. 300 rows of random edge values: NULL, 0, 1, -1, 5, the type's least and greatest; `''`, `a`, `A`, `it's \ é`, and one with a newline.
  - 400 expressions, then 400 filters, up to 4 levels deep, over everything on the spec's list. Half are written without the parentheses they could do without. No arithmetic, cast, or division has only constants under it, and `id` is left out: newer versions of Postgres use its `NOT NULL` (18 does, 14 does not).
  - Skip a text that Postgres refuses to prepare. Fail if slip-stream refuses one Postgres takes, or if more than a third are skipped.
  - An expression runs as `select id, (E)::text from edge`. When that fails, a plpgsql function runs it per `id` and catches the error. Slip-stream must give the same text for the same rows, fail for the same rows, and have the kind of the type Postgres's `prepare` gives.
  - A filter runs as `select id from edge where F`. When Postgres does not fail, slip-stream keeps the same rows and has no failure.
  - `every_listed_construct_matches_postgres` does the same for each entry of the list alone, so that a failure there is easy to read.
  - A failure prints the seed and the SQL. Keep the file under a minute in all.
- [ ] **Step 4:** Run `cargo test --lib model::` and `docker compose run --rm pg18 cargo test --locked --test expressions`. Expected: FAIL.
- [ ] **Step 5: Implement** `Op::Insert`, `eval.rs`, and `check.rs`'s calls to `fold` (every expression, also in unused CTEs) and `conditions`.
- [ ] **Step 6:** Run them again on pg18, then the comparison on pg14 and pg19 too, with three seeds each. Expected: PASS. Then fmt, clippy, and the suite.
- [ ] **Step 7: Commit** with "Compute models' rows with DataFusion and Postgres's meaning".

---

### Task 4: The stream carries only the columns it is asked for

**Files:**
- Modify: `src/source/postgres/{mapper,error,fill,mod}.rs`, `src/dest/postgres/{mod,checks}.rs`, `tests/stream.rs`, `tests/source.rs`, `tests/dest_checks.rs`, `tests/dest_apply.rs`

**Interfaces:**
- Consumes: `Op::Insert` (Task 3).
- Produces: `ChangeMapper::new(tables: Vec<(TableInfo, TableShape)>, slot: String)`, for any number of tables. Until Task 8 the source passes its one table. `StreamError::ColumnChanged { table, column, slot }` (R6).

Rules:
- A batch always has exactly its `TableShape`'s columns. An insert, and the new row of an update that changes the key (after the `Delete` of the old key), is `Op::Insert`; any other update is `Op::Upsert`. The reader's rows are `Op::Insert`.
- The mapper finds a table by its relation id. At each Relation message it finds the shape's columns by name. A key column that changed is R4 as now. Another column of the shape that is gone, or whose type or modifier is not the catalog's, is R6, before any row in the new form goes out. Columns outside the shape are ignored, also when Postgres left their value out.
- Batches are kept per table and go out at 1024 rows, before a truncate of that table, and at the commit. A truncate of several tables gives an event for each.
- R6: `{table}: column {column}, which a model reads, was dropped, renamed, or given another type while slip-stream was running. slip-stream follows column changes from slice 4.7.{start_over_steps(slot)}`. It replaces D18, whose `ColumnsChanged`, `batch_difference`, and `startup_hints` go, with their tests.

- [ ] **Step 1: Write the failing tests.**
  - `mapper.rs`: two tables interleaved in one transaction, 1500 rows each, keep each table's order between one `Begin` and one `Commit`; a truncate of both; a column outside the shape that is added, retyped, dropped, or left unchanged without `FULL` does nothing; R6 exactly for a column retyped, dropped, and renamed; `insert` where the expected lines said `upsert` for an insert or a key change's new row.
  - `a_new_column_is_followed` and `a_column_added_while_running_is_d18` become `a_new_column_is_ignored_while_running`, for each destination: the later rows arrive without it, and the run goes on.
  - `a_column_retyped_while_running_is_d18_...` expects R6 and keeps its check that none of the transaction lands.
  - `a_large_column_added_without_full_is_r2` starts with the large column and `FULL`, and sets `REPLICA IDENTITY DEFAULT` while running.
- [ ] **Step 2:** Run `cargo test --lib source::` and `docker compose run --rm pg18 cargo test --locked --test stream --test dest_checks`. Expected: FAIL.
- [ ] **Step 3: Implement** the mapper and R6, then remove D18.
- [ ] **Step 4:** Run them (expected: PASS), then fmt, clippy, and the suite.
- [ ] **Step 5: Commit** with "Stream only the columns asked for, and mark inserts".

---

### Task 5: The engine runs models

**Files:**
- Create: `src/engine/models.rs`
- Modify: `src/engine.rs`, `src/engine/fill.rs`, `src/engine/fake.rs`, `src/fill.rs`, `src/source/mod.rs`, `src/dest/mod.rs`, `src/run.rs`, `src/source/postgres/{mod,fill,slot,error}.rs`, both destinations' `mod.rs`

**Interfaces:**
- Consumes: `Plan`, `Evaluator`, `Applied`, `Failure`, `Op::Insert`.
- Produces (`src/fill.rs`):

```rust
pub enum Opened {
    /// `done` tables are filled, in plan order; the next one resumes after `after`.
    /// `rows_read` counts the rows of every table so far.
    Filling { done: usize, after: Option<RowKey>, rows_read: u64 },
    CatchingUp { fill_end: Position, position: Option<Position> },
    Current { position: Option<Position> },
}
/// One read of a source table, as its models see it. `writes` holds each model's index
/// and rows, and may be empty.
pub struct FillRows<'a> {
    pub table: usize, pub after: &'a RowKey, pub rows_read: u64,
    pub writes: &'a [(usize, ChangeBatch)],
}
```

  `FillStage::Copying` and every `rows_copied` around it become `rows_read`. `KeyValue` and `RowKey` derive `Hash`.
- Produces (`Source`): `plan(&self) -> &Arc<Plan>` replaces `shape`; `estimated_rows(&self, table: usize) -> Option<u64>`; `read_rows(&mut self, table: usize, after: Option<&RowKey>)`. A batch carries the plan's columns for its table, with its operations as Task 4 marks them.
- Produces (`Destination`), where `model` is an index into the plan's models:

```rust
fn open(&mut self, identity: &StreamIdentity, plan: &Arc<Plan>) -> ... Result<Opened, Self::Error>;
fn fill_rows(&mut self, rows: &FillRows<'_>) -> ...;
/// Every row of the table is read. Durable when it returns, with what `fill_rows` sent.
fn table_filled(&mut self, table: usize) -> ...;
fn changes(&mut self, model: usize, batch: &ChangeBatch) -> ...;
fn truncate(&mut self, model: usize) -> ...;
/// How to start over, for the end of a message, with the space or line break before it.
fn start_over(&self) -> String;
```

- Produces (`engine/models.rs`), and `EngineError::Model(ModelError)`, `RunError::Model { error: ModelError, start_over: String }`:

```rust
pub enum RowAt { Commit(Position), Filling }
pub struct ModelError { pub model: String, pub table: TableName, pub failure: Failure, pub at: RowAt }
pub(super) struct Models { /* plan, evaluators, failures held per model by RowKey */ }
impl Models {
    pub fn new(plan: Arc<Plan>) -> Models;
    /// Each model's writes, without empty ones. Holds and clears failures.
    pub fn changes(&mut self, batch: &ChangeBatch) -> Vec<(usize, ChangeBatch)>;
    /// The models that read `table`, whose failures are cleared.
    pub fn truncate(&mut self, table: &TableName) -> Vec<usize>;
    /// The first failure still held, if any.
    pub fn commit(&mut self, end: Position) -> Result<(), ModelError>;
    pub fn fill(&self, table: usize, batch: &ChangeBatch) -> Result<Vec<(usize, ChangeBatch)>, ModelError>;
}
```

Rules:
- Any later row for a key clears that key's held failure, a `Delete` too, and may then hold its own. Look at keys only while a failure is held or a batch has one.
- `stream` calls `commit` before `dest.commit`. On an error nothing more is written or confirmed. A skipped transaction never reaches the models.
- `fill` takes the tables from `done` on, in plan order: `read_rows` until there are none, then `table_filled`. After the last, the source's `fill_end`, then the destination's. Flushes, checks, and stops work as they do now.
- `ModelError`, with `start_over` after it:

```
model paid_orders cannot compute `doubled` for a row of public.orders: integer out of range, in the transaction that ends at 0/16B3748. A restart meets the same row again. Make the model guard against it, for example with a / nullif(b, 0), or fix the row on the source. Then start over.
```

  `its WHERE` stands in for the column, `division by zero` or `a value it cannot compute` for the kind, and `while copying the table` for the position.
- Log lines: `info: copying the rows of public.orders, table 2 of 3: about 2000 rows` (or `: its row count is unknown until it is analyzed`); `info: copied 1500 of about 2000 rows of public.orders, table 2 of 3, 80 rows a second; {status}`, counting this table's rows. `resuming the fill after {n} rows`, the stop line, and the end line stay.
- The slot's estimate is the sum over the tables, or none if one is unknown. Its texts say `the tables` where they said `the table`.

In this task the real edges still handle one table and one model. `PostgresSource` builds the plan from the configured table with the model `select * from {table.sql()}`, named after the table, through `Model::parse` and `check_models`; until Task 8 its text columns get `Uses::NullTest`, which `select *` never looks at. Both destinations use `plan.models[0]` and `plan.tables[0]`, and their `table_filled` is `flush(false)`. Formats, messages, and the change file's lines stay as they are.

- [ ] **Step 1: Extend the fakes.** `FakeSource` gets a plan and reads per table. `Call::Read`, `FillRows`, and `Changes` also carry the table's or model's index, `Truncate` the model's, and `TableFilled(usize)` is new. Existing tests use one table and the model `select id from orders`.
- [ ] **Step 2: Write the failing tests.**
  - `engine/models.rs`, on `t (id bigint key, n integer)` and the model `select id, 10 / n as x from t`:
    - `a_failure_is_reported_only_at_the_commit`, with its exact text.
    - `a_later_change_to_the_key_clears_it`: an insert with 0, then an update to 5, then the commit passes and the last write is `upsert 1 2`. The same for a delete, a truncate, and an update that moves the key away.
    - `a_failed_update_that_moves_a_key_still_deletes_the_old_one`: the delete is written, the failure is held for the new key.
    - `a_failure_after_the_fix_counts`: 0, then 5, then 0 fails.
    - `a_failure_in_one_model_leaves_the_others_writes`: two models; the commit names the failing one.
    - `rows_go_to_every_model_of_their_table_and_no_other`.
  - `engine/fill.rs`, with two tables and three models:
    - `tables_fill_in_order_and_each_is_read_once`: `Read(0, None)`, `FillRows(0, 2)`, `Read(0, Some(2))`, `TableFilled(0)`, `Read(1, None)`, ..., `TableFilled(1)`, `FillEnd`.
    - `a_finished_table_is_not_read_again`: from `done: 1`, no `Read(0, _)`.
    - `a_read_no_model_keeps_still_moves_the_fill`: `writes` is empty and `fill_rows` is called with the key.
    - `a_row_the_fill_cannot_compute_stops_it`, with its exact text and no `FillEnd`.
  - `engine.rs`: `a_row_that_cannot_be_computed_stops_the_stream_at_its_commit`: no `Commit`, `Flush`, or `Confirm` follows. `every_line_reads_as_specified` pins the log lines.
- [ ] **Step 3:** Run `cargo test --lib`. Expected: FAIL.
- [ ] **Step 4: Implement** the contracts, `Models`, `stream`, `fill`, `run_with`, and the edges as above.
- [ ] **Step 5:** Run the tests (expected: PASS), then fmt, clippy, and the suite. Outside the unit tests, only changed log lines may need new expectations.
- [ ] **Step 6: Commit** with "Run models in the engine, and hold a failed row until its commit".

---

### Task 6: The Postgres destination keeps a copy per model

**Files:**
- Modify: `src/dest/postgres/{mod,sql,progress,checks}.rs`, `src/run.rs`, `tests/support/copy.rs`, `tests/dest_apply.rs`, `tests/dest_checks.rs`

**Interfaces:**
- Consumes: Task 5's `Destination`; `Plan`'s recording and comparing (Task 2).
- Produces:
  - `PostgresDest::connect(config: &PostgresDestConfig, models: &[String])`. D8 covers every model's table under both names, and the four own tables. `run_pipeline` passes the table's name until Task 8.
  - `sql.rs`: `pub fn pkey_name(model: &str, models: &[String]) -> String`: `{model}_pkey`, unless that is over 63 bytes or a model's name; then `format!("_slip_stream_pkey_{}_{:08x}", clip(model, 36), fnv1a(model))`, which no model can be called.
  - `StartOver { schema: String, models: Vec<String>, slot: Option<String> }`: the `DROP TABLE` lists each model's table and its hidden one, then the four own tables.
  - `checks.rs`: `DestError::ModelsChanged { changed: ModelsChanged, start_over }` (D20), `TableChanged { changed: TableChanged, start_over }` (D21), and `FromEarlierSlice { version: i32, start_over }` (D19).
  - `tests/support/copy.rs`: `Progress` loses `rows_copied`, and `pub fn model_status(server, schema) -> Vec<(String, String, i64)>` gives each model, its phase, and its rows read, by name.

Own tables, format 3:

```sql
CREATE TABLE {s}._slip_stream_progress (version integer NOT NULL, source jsonb NOT NULL, source_timeline bigint NOT NULL, slot_start pg_lsn NOT NULL, position pg_lsn, last_commit_at timestamptz, phase text NOT NULL, fill_end pg_lsn)
CREATE TABLE {s}._slip_stream_tables (source_table text PRIMARY KEY, key jsonb NOT NULL, columns jsonb NOT NULL, rows_read bigint NOT NULL, fill_after jsonb, filled boolean NOT NULL)
CREATE TABLE {s}._slip_stream_models (model text PRIMARY KEY, source_table text NOT NULL, sql text NOT NULL, phase text NOT NULL, rows_read bigint NOT NULL)
```

`key` is `["id"]` and `columns` is `[{"name": "id", "type": "bigint"}, ...]`. `_slip_stream_confirmed` stays.

Rules:
- A model's phase is `waiting`, `filling`, `catching up`, or `current`. Creating the copies makes the first table's models `filling` and the rest `waiting`. `table_filled(i)` makes table `i`'s models `catching up` and table `i + 1`'s `filling`, in the commit that sets `filled`.
- A fill flush records `fill_after` and `rows_read` on the table's row, and `rows_read` on its models' rows. `Opened::Filling` comes from the tables' rows, in plan order.
- `open` checks in this order: version (D19), names (D11), timeline (D12), models (D20), tables (D21), then for each model that its table exists (D16) and has the model's columns and key (D17), then the slot (D13 to D15). Start-over steps name the *recorded* models. For formats 1 and 2 that is the table in `source ->> 'table'`, without its schema.
- At the first flush at or past the fill's end, every hidden copy is renamed and every phase becomes `current` in one commit.

Messages:
- D19 for format 2: `{schema}._slip_stream_progress was written by an earlier slip-stream (format version 2), which copied one table and recorded no models, so slip-stream cannot tell what its copy should hold.{start_over}`. Format 1 keeps its text.
- D20: `the models are not the ones the copies in schema {schema} were made from:{changed}\n  Put the model files back as they were, or start over.{start_over}`
- D21: `{changed}. The copies may hold rows that no longer match.{start_over}`
- D17: `{copy} does not match model {model}: {difference}.{start_over}`, with `in the model` where the text said `in the source`.

- [ ] **Step 1: Write the failing tests.**
  - `sql.rs`: the DDL for two models over two tables. `every_model_gets_its_own_key_name`: `orders` gives `orders_pkey`; beside a model `orders_pkey` it gives `_slip_stream_pkey_orders_325e96ec`; a 63-byte name gives 63 bytes; the names of two long models that begin alike differ.
  - `checks.rs`: `StartOver` with two models, and D17, D19, D20, and D21, exactly.
  - `tests/dest_apply.rs`: a helper opens a plan built from SQL. Three models over tables `a` and `b`:
    - `each_model_has_its_copy_and_status_row`: names, columns, keys, and at first `filling`, `filling`, `waiting`.
    - `the_fill_moves_table_by_table_and_resumes`: after `table_filled(0)`, reopening gives `Filling { done: 1, after: None, rows_read }`; after rows of the second table, its key.
    - `all_copies_go_live_in_one_commit`: a second connection, polling, sees no copy or all three.
    - `one_transaction_reaches_every_copy_at_once`, and a truncate empties only the models it is sent for.
    - `edited_added_and_removed_models_are_d20`, `a_changed_table_is_d21` with a column only a filter reads, and `a_format_2_schema_is_d19` made by hand with 1.4's DDL.
  - `tests/dest_checks.rs`: D16 and D17 name the model; D8 names a missing privilege on `_slip_stream_models`.
- [ ] **Step 2:** Run them. Expected: FAIL.
- [ ] **Step 3: Implement** `sql.rs` and `checks.rs`, then `progress.rs`, then `mod.rs` with one set of statements per model.
- [ ] **Step 4:** Run them (expected: PASS), then fmt, clippy, and the suite.
- [ ] **Step 5: Commit** with "Keep a copy and a status row per model in Postgres".

---

### Task 7: The change file names its models

**Files:**
- Modify: `src/dest/jsonl/{lines,recover,mod}.rs`, `tests/support/stream.rs`, `tests/stream.rs`, `tests/kill.rs`

**Interfaces:**
- Produces, format 3:

```
{"slip_stream":"changes","version":3,"system_id":"...",...,"slot_start":"0/16B0000","tables":[{"table":"public.orders","key":["id"],"columns":[{"name":"id","type":"bigint"}]}],"models":[{"model":"paid_orders","table":"public.orders","sql":"select ..."}]}
{"model":"paid_orders","op":"upsert","key":{"order_id":42},"row":{"order_id":42,"doubled":4}}
{"model":"paid_orders","op":"truncate"}
{"fill":"rows","table":"public.orders","after":{"id":3072},"rows_read":3072}
{"fill":"table","table":"public.orders","rows_read":4000}
{"fill":"done","end":"0/16C4000"}
```

  `rows_read` counts every table so far. `after` holds the source key's names.
- `write_change(model: &str, batch, row, out)`, `write_truncate(model: &str, out)`, `write_header(identity, plan, out)`. `Header` gains `tables: Vec<RecordedTable>` and `models: Vec<RecordedModel>`, empty for versions 1 and 2. `Line` and `FillMark` gain the table's name and a `Table` variant.
- `FileError::ModelsChanged { path, changed, slot }` (F9), `TableChanged { path, changed, slot }` (F10), and `FromEarlierSlice { path, version, slot }` (F8). `FillKeyChanged` goes: F10 covers it, and a marker that still does not decode is F1.
- `replay(path: &Path, model: &str)` in `tests/support/stream.rs`.

Rules: `open` checks the version, names, timeline, models, then tables. `table_filled` writes its marker and syncs. In recovery a `table` marker is a fill marker like the others. The last fill marker says which table is next, because tables fill in plan order.

Messages, each followed by the existing `Start over with a new slot and a new change file: ...`:
- F8 for version 2: `{path} was written by an earlier slip-stream (format version 2), which followed one table and recorded no models.`
- F9: `the models are not the ones {path} was made from:{changed}\n  Put the model files back as they were, or start over.`
- F10: `{changed}. {path} may hold rows that no longer match.`

- [ ] **Step 1: Write the failing tests.** `lines.rs`: every line above is written and read back, and a model's SQL with quotes and newlines stays on the header's one line. `recover.rs`: `a_finished_table_is_a_cut_point`, and a cut in the second table's rows goes back to the first's `table` marker. `mod.rs`: `a_new_file_fills_two_tables_resumes_and_streams`, and F8 for version 2, F9, and F10, exactly, each leaving the file unchanged.
- [ ] **Step 2:** Run `cargo test --lib dest::jsonl`. Expected: FAIL.
- [ ] **Step 3: Implement**, then change the expected lines in `tests/stream.rs` and `tests/kill.rs`: `"table":"public.x"` becomes `"model":"x"`, except in fill markers.
- [ ] **Step 4:** Run `cargo test --lib` and the suite. Expected: PASS. Then fmt and clippy.
- [ ] **Step 5: Commit** with "Name the model on each line of the change file, and record the models".

---

### Task 8: Follow the tables the models read

**Files:**
- Modify: `src/config/{mod,names}.rs`, `src/summary.rs`, `src/run.rs`, `src/source/postgres/{mod,checks,fill}.rs`, `example/pipeline.toml`, `tests/support/{mod,stream,cases}.rs`, and the tests that name the `table` setting
- Create: `tests/models.rs`

**Interfaces:**
- Consumes: everything above.
- Produces:
  - `PostgresSourceConfig` loses `table`. Using it gives ``line 11: `table` in [source.app] is no longer a setting: each model names its table in FROM``. The check for tables named `_slip_stream...` goes: a copy is named after its model.
  - `PostgresSource::connect(config: &PostgresSourceConfig, models: &[Model])`, and `PostgresDest::connect` gets the models' names.
  - `checks.rs`: `CatalogColumn` gains `large: bool`, `base_type_oid: u32` (through domains), `composite: bool` (of the base type), and `collation: Option<Collation>`. `TableInfo` gains `children: Vec<String>` and loses `shape()`. `CheckError::Inherited { table, children }` (S23), and `CheckError::Problems { models: Vec<ModelProblem>, tables: Vec<CheckError> }`.
  - `StreamFixture::new` and `postgres` keep their signatures and write one model `select * from {table}`, named after the table, or `changes` when that is no model name. `with_models(&mut self, models: &[(&str, &str)])` replaces the model files.

Checks, in order:
1. The server (S3 to S5), as now.
2. Every table the models name, from the catalog: missing ones go to the models' problems, and S7, S8, and S23 to the tables'.
3. The publication: S10 and S11 once, S12 and S13 for each table.
4. `check_models`, then S9 for each table, over the columns its models read.
5. If 2 to 4 found anything, stop with all of it: S10 and S11 alone, the rest as `Problems`.
6. The slot (S14 to S17), then S18 and S19 for each table, reported together, then the reader.

`Problems` displays as `2 models have problems\n  {problem}...` and then, on its own line, `2 tables have problems\n  {error}...`, with the lines of an error indented by two more. One table's problem alone displays as that error, as today.

Other rules:
- A generated column the publication leaves out has `unreadable`: `is a generated column that publication {p} does not publish; leave it out`, and for a stored one on 18 and later `, or publish it: ALTER PUBLICATION {p} SET (publish_generated_columns = stored)`.
- S10's `CREATE PUBLICATION` lists every table. S9 names only columns that are read.
- S23: `{table} has tables that inherit from it ({children}). In Postgres a model over it includes their rows, and slip-stream follows only the table itself\n  ALTER TABLE {child} NO INHERIT {table};`, one line per child, from `pg_inherits`.
- The stream identity's names lose `table`. The startup line reads `info: source checks passed for {tables, comma-separated}, publication {p}, slot {s}`. The summary's `table` line becomes `  stream       publication slip_stream  slot slip_stream_app`.

- [ ] **Step 1: Convert the suite.** Give the fixtures models. These existing tests change meaning:
  - `a_new_column_is_ignored_while_running` restarts at its end: with `select *`, that is D21 or F10.
  - `rows_of_inheriting_tables_...` in both files become one S23 test. `generated_columns_are_left_out_...` and `a_generated_column_is_left_out_of_the_copy` name their columns.
- [ ] **Step 2: Write the failing tests.** `tests/checks.rs`: S23; S9 only for a read column; `problems_of_every_model_and_table_are_reported_together`, exactly, with two bad models and two bad tables. `tests/models.rs`, end to end:
  - `rows_move_into_and_out_of_a_filter`, on a change file, for `select id, n * 2 as doubled from t where n > 0`: insert `(1, -5)`; set `n` to 5, to -1, to -2; insert `(2, 3)`; change id 2 to 3; delete 3. The lines between the commit markers are none; `upsert 1` with 10; `delete 1`; `delete 1`; `upsert 2`; `delete 2`, `upsert 3`; `delete 3`.
  - `several_models_over_two_tables_reach_postgres`.
  - `tables_of_one_name_in_two_schemas_stay_apart`: `public.o` and `m2.o`, both with rows before the start and changes after.
  - `a_filter_that_keeps_nothing_still_fills_resumes_and_goes_live`: 5000 rows; stopped during the fill, which has `rows_read` > 0; after the restart, `current` and empty.
  - `a_generated_column_nothing_publishes_is_refused`, by name and through `*`, and not when a CTE's `*` has it and nothing uses it.
  - `a_restart_with_other_models_is_refused_and_names_them`: edited, added, and removed at once, for both destinations; then only comments and spacing changed: it resumes.
  - `a_filter_column_retyped_while_stopped_is_refused`: `select id from t where n > 0`, `alter column n type bigint using -n`, for both destinations.
  - `a_guarded_division_keeps_running` and `an_unguarded_one_stops_without_the_value`: the row is `(77123, 0)`; stderr has no `77123`, gives the destination's steps, and a second start stops the same way.
  - `a_row_fixed_in_its_transaction_keeps_running`: inserted with 0 and updated to 5, for `10 / n`.
- [ ] **Step 3:** Run `docker compose run --rm pg18 cargo test --locked --test models --test checks`. Expected: FAIL.
- [ ] **Step 4: Implement** the config, the checks, the reader and the mapper's tables for the whole plan, and `run.rs`.
- [ ] **Step 5:** Run them (expected: PASS), then fmt, clippy, and the suite.
- [ ] **Step 6: Commit** with "Follow the tables the models read, and drop the table setting".

---

### Task 9: Ask Postgres what each model means

**Files:**
- Create: `src/source/postgres/describe.rs`
- Modify: `src/source/postgres/{mod,fill}.rs`, `tests/models.rs`

**Interfaces:**
- Consumes: `CheckedModel`, `TableInfo.columns[].base_type_oid`, `CheckError::Problems`.
- Produces (`describe.rs`):

```rust
/// An output column as the server describes it.
pub struct Described { pub name: String, pub type_oid: u32, pub declared: String }
/// How the server's reading differs from ours, by output line.
pub fn difference(model: &CheckedModel, table: &TableInfo, described: &[Described]) -> Option<(usize, String)>;
/// Prepares every model, and gives computed columns the types the server reports.
pub async fn describe(client: &Client, models: &mut [CheckedModel], tables: &[TableInfo]) -> Result<(), CheckError>;
```

Rules:
- It runs once every other check has passed, on the reader's session, before `Plan::new`. `READER_OPTIONS` gains `-c search_path=public -c standard_conforming_strings=on`.
- `Client::prepare` gives names, type oids, and modifiers. `declared` is `format_type(oid, modifier)`.
- A plain column must have its column's `base_type_oid`. A computed one must have its kind's type: 21, 23, 20, 16, or for text 25 or 1043. Its `source_type` then becomes `declared`.
- An SQLSTATE of class 42 is the model's problem, on the line of `ErrorPosition::Original` (counted in characters): `Postgres refuses it: {message}`. Any other error is `CheckError::Query { purpose: "the models", .. }`.
- Differences: ``Postgres gives column `x` the type bigint, but slip-stream reads it as integer, so it will not run the model``; ``Postgres names column 3 `a`, but slip-stream reads it as `b`, so it will not run the model``; the same for the number of columns.

- [ ] **Step 1: Write the failing tests.** `describe.rs`: each difference exactly, from a forged `Described`; `varchar` for a text kind is no difference; a domain over `integer` described as `integer` is none. `tests/models.rs`:
  - `what_only_postgres_refuses_is_reported_with_its_line`: `select id,\n n = 1 = true as x from t` names line 2.
  - `computed_columns_get_the_types_postgres_reports`: `n + 1`, `case when flag then code end` over `varchar(10)`, and `coalesce(s, 1)` are `integer`, `character varying(10)`, and `integer` in the copy, and a restart resumes.
  - `a_domain_column_passes_through`: selected and tested for NULL, it fills and streams.
  - `the_roles_own_search_path_does_not_matter`: `alter role ... set search_path = other` with another `other.t`.
- [ ] **Step 2:** Run them. Expected: FAIL. **Step 3: Implement.** **Step 4:** Run them on pg18, pg14, and pg19. Expected: PASS. Then fmt, clippy, and the suite.
- [ ] **Step 5: Commit** with "Ask Postgres what each model means before running it".

---

### Task 10: The harness checks several models

**Files:**
- Modify: `tests/support/{workload,harness}.rs`, `tests/harness.rs`, `tests/kill.rs` (call sites), `tests/models.rs`

**Interfaces:**
- Produces:
  - `Workload::half_full(rng, tables: &[&str], ids)` and `full(tables: &[&str], rows, ids)`. Each table has the same columns and its own ids; each statement picks a table at random. `Batch::changes` holds `(usize, Change)`, with `changed_once(table, kind)` and `ids(table)`. `setup_sql` makes one publication, named after the first table. The marker is on the first table: one position covers them all.
  - `pub struct Side { pub model: String, pub sql: String, pub key: Vec<String> }`, `Sides::new(server, schema: &str, models: Vec<Side>)`. `compare` runs each model's own SQL on the source. `Failure::Differs { model, differences }` prints `model {model}: ` first.

The models, for tables `{t}` and `{t}_b`:

```sql
-- {t}: a whole table
select * from {t}
-- {t}_kept: a filter, beside it on the same table
select id, n, flag from {t} where flag and n > 0
-- {t}_shaped: reshaped
select n * 2 as doubled, id as order_id, coalesce(n, 0) % 7 as bucket, case when flag then s else 'none' end as label, amount from {t}_b
-- {t}_dbt: as dbt compiles it
with source as (select * from "slip"."public"."{t}_b"), renamed as (select id as key, s as note, flag from source where n is not null) select * from renamed where note is distinct from 'x'
```

- [ ] **Step 1: Write the failing tests.**
  - `tests/harness.rs`: the three whole-copy runs and the harness's own tests use these four models. Each run also counts moves: a trigger on `{t}` (after insert, update, and delete, for each row) writes to `{t}_moves` when `flag and n > 0` was not true and is now, or was and is not. The run fails if either count is 0.
  - `a_dropped_delete_of_a_row_leaving_a_filter_is_caught`: after two checkpoints, pick an id that `{t}_kept` holds; make its copy skip the first delete of it; end the next batch with `update {t} set flag = false where id = {id}`. The checkpoint fails with `{t}_kept`, that one row in the copy, and none in the source.
  - `tests/models.rs`:
    - `an_amount_moved_between_tables_never_goes_missing`: `a` and `b` hold 100 integer amounts each. A writer runs 2000 transactions that take from one and add to the other, some of them during the fill. From the moment both copies exist, `select (select sum(amount) from s.a) + (select sum(amount) from s.b)` never changes.
    - `all_models_go_live_in_one_commit`: a watcher polling `to_regclass` of each copy sees none or all.
    - `a_kill_in_the_second_tables_fill_does_not_read_the_first_again`: `HeldReads` on the second table, wait, kill, release. The next run logs `table 2 of 2` and not `table 1 of 2`, and every copy equals its SQL.
- [ ] **Step 2:** Run them. Expected: FAIL to compile, then the new ones fail until the support code is done.
- [ ] **Step 3: Implement** the support code, keeping one call per table choice so that a seed still repeats a run (`a_seed_repeats_the_workload`).
- [ ] **Step 4:** Run `--test harness --test models` on pg18 five times, each with a new seed. Expected: PASS. Then fmt, clippy, and the suite.
- [ ] **Step 5: Commit** with "Compare several models over two tables at every checkpoint".

---

### Task 11: Kill runs with several models

**Files:**
- Modify: `tests/kill.rs`, `tests/support/stream.rs`

Rules:
- Both kinds of kill test run Task 10's four models over two tables, `SEED_ROWS` rows in each. `Phase::Filling` counts the rows of both.
- After the runs that end in the first table's fill comes `Kill::InSecondTable(delay)`: it waits for `, table 2 of 2`, then kills. The next run must not log `, table 1 of 2`.
- For the change file, every model's `replay` equals its SQL on the source, and the rows its fill copied are in key order, each once. The exact list of transactions is checked for the whole-table model, against the writer's changes to its table; transactions that change only the other table must still have their commit marker.

- [ ] **Step 1:** Make the changes. Raise `SEED_ROWS`, not the waits, if a fill ends before its kill.
- [ ] **Step 2:** Run `docker compose run --rm pg18 cargo test --locked --test kill` three times. Expected: PASS, and each run prints at least one kill in each table's fill.
- [ ] **Step 3:** Run fmt, clippy, and the suite. Report its duration and its five slowest tests.
- [ ] **Step 4: Commit** with "Kill runs that fill and follow several models".

---

### Task 12: The guides, and the final check

**Files:**
- Modify: `docs/postgres-source-setup.md`, `docs/postgres-destination-setup.md`, `example/models/*.sql` and `example/pipeline.toml` if they need it
- Check: `docs/first-release.md` and `docs/roadmap.md`, already updated with the design. Change them only where the build differs.

- **Source guide:** a new part on writing models: what they may contain, the type table, the key, compiled dbt models, and how to guard a division. Then: `SELECT` on every table, one publication for all of them, `REPLICA IDENTITY FULL` only when a model reads a column with large values, no parent tables, generated columns, and the slot holding WAL for all the fills together. The config loses `table`.
- **Destination guide:** one table per model, named after its file; all appear at once. Step 7 shows `SELECT model, phase, rows_read FROM search._slip_stream_models;` with the four phases. "Starting over" drops every model's tables and the four own tables. When a restart is refused (a model edited, added, or removed; a table changed), and the two ways on.
- **Change files:** the header and lines of format 3, that a delete can name a row the file never had, and that replaying is per model.

- [ ] **Step 1:** Edit the guides. Check every Postgres fact in them against its current documentation, not from memory.
- [ ] **Step 2:** Follow both guides in a container on a fresh Postgres with two tables that hold rows and the example's two models. Expected: both models `current` and equal to their SQL.
- [ ] **Step 3:** Run `cargo fmt --check` and `cargo clippy --all-targets -- -D warnings`. Then the suite on pg14, pg15, pg16, pg17, pg18, and pg19, building once first and then running two versions at a time. Expected: all pass. Say so if one could not be run.
- [ ] **Step 4:** Repeat Task 1's measurements in a new target folder. Report before and after: the release build's time, the binary's size, the suite's duration, and the number of packages in `Cargo.lock` (228 before).
- [ ] **Step 5: Commit** with "Document models in both setup guides".
