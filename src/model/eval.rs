//! Computing a model's rows: DataFusion's expressions over Arrow batches, and
//! what Postgres's planner and executor decide about which parts are computed.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, BooleanArray, RecordBatch, RecordBatchOptions, UInt8Array, UInt32Array,
    new_empty_array, new_null_array,
};
use arrow_schema::{ArrowError, DataType, Schema};
use arrow_select::concat::concat;
use arrow_select::filter::filter_record_batch;
use arrow_select::take::take;
use datafusion_common::{DataFusionError, ScalarValue};
use datafusion_expr::{ColumnarValue, Operator};
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::{
    BinaryExpr, CaseExpr, CastExpr, Column, IsNullExpr, LikeExpr, Literal, NotExpr,
};

use super::compute::{Computed, Step, from_library, library, native};
use super::expr::{Arith, Compare, Expr, Function};
use super::plan::CheckedModel;
use crate::change::{self, ChangeBatch, ColumnSpec, Op, ValueKind, ValueRef};
use crate::source::TableShape;
use crate::value::ValueError;
use crate::written;

/// Why a value could not be computed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureKind {
    DivisionByZero,
    /// A value that its type cannot hold.
    OutOfRange,
    Other,
}

/// The part of a model that could not be computed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Place {
    Where,
    /// The output column of this name.
    Column(String),
}

/// Why a row could not be computed. It holds no value of the row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Failure {
    pub place: Place,
    pub kind: FailureKind,
}

/// Simplifies as Postgres's planner does, because that decides what can fail:
/// `(10 / n > 1 AND false) OR flag` never does. Where its versions differ, this
/// is Postgres 19, which computes the least. The error is a constant part that
/// fails, wherever it stands.
pub fn fold(expr: Expr) -> Result<Expr, (Expr, FailureKind)> {
    match expr {
        Expr::Column(_)
        | Expr::Int(..)
        | Expr::Bool(_)
        | Expr::Text(_)
        | Expr::Literal(..)
        | Expr::Null(_) => Ok(expr),
        Expr::Call(function, arguments) => {
            let arguments = fold_each(arguments)?;
            let is_null = |argument: &Expr| matches!(argument, Expr::Null(_));
            if function != Function::Concat && arguments.iter().any(is_null) {
                // The kind of its first argument decides its own, and a NULL has one.
                let first = arguments.first().map_or(ValueKind::Text, null_kind);
                return Ok(Expr::Null(function.kind(first)));
            }
            compute_constant(Expr::Call(function, arguments))
        }
        Expr::Cast(value, kind) => match fold(*value)? {
            Expr::Null(_) => Ok(Expr::Null(kind)),
            value => compute_constant(Expr::cast(value, kind)),
        },
        Expr::Arith(op, left, right) => match (fold(*left)?, fold(*right)?) {
            (null @ Expr::Null(_), _) | (_, null @ Expr::Null(_)) => Ok(null),
            (left, right) => compute_constant(Expr::arith(op, left, right)),
        },
        Expr::Compare(op, left, right) => fold_comparison(op, fold(*left)?, fold(*right)?),
        Expr::And(parts) => Ok(join(fold_each(parts)?, false)),
        Expr::Or(parts) => Ok(join(fold_each(parts)?, true)),
        Expr::Not(value) => Ok(match fold(*value)? {
            Expr::Bool(value) => Expr::Bool(!value),
            null @ Expr::Null(_) => null,
            value => Expr::negated(value),
        }),
        Expr::IsNull(value) => fold(*value).map(null_test),
        Expr::Case(arms, otherwise) => fold_case(arms, otherwise),
    }
}

/// The kind of `first`, the first argument of a function that has a NULL among them.
/// If it is no constant, the function has another argument, and then gives the kind
/// of its first only when that is a numeric.
fn null_kind(first: &Expr) -> ValueKind {
    match first {
        Expr::Null(kind) | Expr::Literal(_, kind) | Expr::Int(_, kind) => *kind,
        _ => ValueKind::Numeric,
    }
}

fn fold_each(parts: Vec<Expr>) -> Result<Vec<Expr>, (Expr, FailureKind)> {
    parts.into_iter().map(fold).collect()
}

fn fold_comparison(op: Compare, left: Expr, right: Expr) -> Result<Expr, (Expr, FailureKind)> {
    use Compare::{Distinct, Eq, Ne, NotDistinct};
    match (op, left, right) {
        (NotDistinct, Expr::Null(_), value) | (NotDistinct, value, Expr::Null(_)) => {
            Ok(null_test(value))
        }
        (Distinct, Expr::Null(_), value) | (Distinct, value, Expr::Null(_)) => {
            Ok(match null_test(value) {
                Expr::Bool(is_null) => Expr::Bool(!is_null),
                test => Expr::negated(test),
            })
        }
        (_, Expr::Null(_), _) | (_, _, Expr::Null(_)) => Ok(Expr::Null(ValueKind::Boolean)),
        (Eq | Ne, Expr::Bool(truth), value) | (Eq | Ne, value, Expr::Bool(truth))
            if !is_constant(&value) =>
        {
            Ok(if truth == (op == Eq) {
                value
            } else {
                Expr::negated(value)
            })
        }
        (op, left, right) => compute_constant(Expr::compare(op, left, right)),
    }
}

/// Whether a folded `value` is NULL.
fn null_test(value: Expr) -> Expr {
    match value {
        Expr::Null(_) => Expr::Bool(true),
        value if never_null(&value) => Expr::Bool(false),
        value => Expr::is_null(value),
    }
}

/// Whether Postgres 19 sees that a folded `expr` always has a value, and tests it
/// for NULL without computing it: `COALESCE(10 / n, 0) IS NULL` never fails there.
fn never_null(expr: &Expr) -> bool {
    match expr {
        Expr::Case(arms, Some(otherwise)) => {
            let mut arms = arms.iter();
            never_null(otherwise)
                && arms.all(|(when, then)| never_null(then) || is_not_null_test(when, then))
        }
        expr => (is_constant(expr) && !matches!(expr, Expr::Null(_))) || is_test(expr),
    }
}

/// Whether `expr` is an `IS [NOT] NULL`, `TRUE`, `FALSE`, or `UNKNOWN`, and not
/// `IS [NOT] DISTINCT FROM true`, which has no cast around it.
fn is_test(expr: &Expr) -> bool {
    match expr {
        Expr::IsNull(_) => true,
        Expr::Cast(test, ValueKind::Boolean) => {
            matches!(&**test, Expr::Compare(Compare::NotDistinct, _, truth)
                if matches!(**truth, Expr::Bool(_)))
        }
        Expr::Not(value) => is_test(value),
        _ => false,
    }
}

/// Whether `test` and `value` are an arm of a `COALESCE`: `WHEN value IS NOT NULL
/// THEN value`. An arm that a model writes so itself has no cast around the test.
fn is_not_null_test(test: &Expr, value: &Expr) -> bool {
    let Expr::Cast(test, ValueKind::Boolean) = test else {
        return false;
    };
    let Expr::Not(test) = &**test else {
        return false;
    };
    matches!(&**test, Expr::IsNull(tested) if **tested == *value)
}

/// Every part is folded for its errors, also behind an arm that is always taken.
fn fold_case(
    arms: Vec<(Expr, Expr)>,
    otherwise: Option<Box<Expr>>,
) -> Result<Expr, (Expr, FailureKind)> {
    let mut kept = Vec::with_capacity(arms.len());
    let mut always = None;
    let mut dropped = None;
    for (when, then) in arms {
        match (fold(when)?, fold(then)?) {
            _ if always.is_some() => {}
            (Expr::Bool(true), then) => always = Some(then),
            (Expr::Bool(false) | Expr::Null(_), then) => dropped = Some(then),
            arm => kept.push(arm),
        }
    }
    let otherwise = otherwise.map(|value| fold(*value)).transpose()?;
    let mut otherwise = always.or(otherwise);
    // `COALESCE(a)`, or `COALESCE(a, NULL)`, is `a`.
    if matches!(otherwise, Some(Expr::Null(_)))
        && let Some((_, then)) = kept.pop_if(|(when, then)| is_not_null_test(when, then))
    {
        otherwise = Some(then);
    }
    Ok(match (otherwise, dropped) {
        (Some(value), _) if kept.is_empty() => value,
        // A NULL, of a kind that only its arms tell.
        (None, Some(then)) if kept.is_empty() => Expr::Case(vec![(Expr::Bool(false), then)], None),
        (otherwise, _) => Expr::Case(kept, otherwise.map(Box::new)),
    })
}

/// The `AND` or `OR` of simplified parts, without the constants that cannot
/// change it. `settles` is the constant that decides it alone: false for `AND`.
fn join(parts: Vec<Expr>, settles: bool) -> Expr {
    let join = if settles { Expr::any } else { Expr::all };
    let mut unknown = false;
    let mut kept = Vec::with_capacity(parts.len());
    for part in parts {
        match part {
            Expr::Bool(value) if value == settles => return Expr::Bool(settles),
            Expr::Bool(_) => {}
            Expr::Null(_) => unknown = true,
            part => kept.push(part),
        }
    }
    if unknown {
        kept.push(Expr::Null(ValueKind::Boolean));
    }
    if kept.is_empty() {
        Expr::Bool(!settles)
    } else {
        join(kept)
    }
}

fn is_constant(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Int(..) | Expr::Bool(_) | Expr::Text(_) | Expr::Literal(..) | Expr::Null(_)
    )
}

/// The value of `expr` if its operands are constants, and else itself.
fn compute_constant(expr: Expr) -> Result<Expr, (Expr, FailureKind)> {
    let constant = match &expr {
        Expr::Cast(value, _) => is_constant(value),
        Expr::Arith(_, left, right) | Expr::Compare(_, left, right) => {
            is_constant(left) && is_constant(right)
        }
        // A date past all timestamps has none to be written as.
        Expr::Call(Function::AmongTimestamps, _) => false,
        Expr::Call(_, arguments) => arguments.iter().all(is_constant),
        _ => false,
    };
    if !constant {
        return Ok(expr);
    }
    let one_row = RecordBatchOptions::new().with_row_count(Some(1));
    let one_row = RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &one_row)
        .expect("a batch may have rows and no columns");
    let kind = expr.kind(&[]);
    let value = physical(&expr, &[])
        .evaluate(&one_row)
        .and_then(|value| value.into_array(1));
    let value = match value {
        Ok(value) => value,
        Err(error) => return Err((expr, failure_kind(&error))),
    };
    Ok(match change::value_at(&value, 0) {
        ValueRef::Null => Expr::Null(kind),
        ValueRef::Int(value) => Expr::Int(value, kind),
        ValueRef::Bool(value) => Expr::Bool(value),
        ValueRef::Text(value) if kind == ValueKind::Text => Expr::Text(value.to_string()),
        value => {
            let text = written::write(&value).expect("it is not NULL");
            Expr::Literal(text.into_owned(), kind)
        }
    })
}

/// A folded filter as the conditions a row must all pass, as Postgres's planner
/// makes them: `NOT` is moved inward, and what every arm of an `OR` has in
/// common is taken out in front.
pub fn conditions(filter: Expr) -> Vec<Expr> {
    let mut conditions = match canonical(filter, false) {
        Expr::Bool(true) => Vec::new(),
        Expr::And(parts) => parts,
        condition => vec![condition],
    };
    // A condition that something equals itself keeps every row where it is not
    // NULL. If it never is, Postgres 19 does not compute it.
    conditions.retain(|condition| match condition {
        Expr::Compare(Compare::Eq | Compare::NotDistinct, left, right) => {
            left != right || !never_null(left)
        }
        _ => true,
    });
    conditions
}

/// `filter`, or `NOT filter`, in the form that `conditions` splits. A NULL is as
/// good as false in it, since neither keeps a row.
fn canonical(filter: Expr, negate: bool) -> Expr {
    let each = |parts: Vec<Expr>| parts.into_iter().map(|p| canonical(p, negate)).collect();
    match filter {
        Expr::Not(value) => canonical(*value, !negate),
        Expr::And(parts) if negate => any_of(each(parts)),
        Expr::Or(parts) if !negate => any_of(each(parts)),
        Expr::And(parts) | Expr::Or(parts) => join(each(parts), false),
        Expr::Bool(value) => Expr::Bool(value != negate),
        Expr::Null(_) => Expr::Bool(false),
        Expr::Compare(op, left, right) => {
            let op = if negate { op.negated() } else { op };
            Expr::Compare(op, left, right)
        }
        filter if negate => Expr::negated(filter),
        filter => filter,
    }
}

/// The `OR` of canonical arms: `(a AND b) OR (a AND c)` is `a AND (b OR c)`, and
/// `a OR (a AND b)` is `a`.
fn any_of(arms: Vec<Expr>) -> Expr {
    let arms = match join(arms, true) {
        Expr::Or(arms) => arms,
        other => return other,
    };
    let arms: Vec<Vec<Expr>> = arms
        .into_iter()
        .map(|arm| match arm {
            Expr::And(parts) => parts,
            part => vec![part],
        })
        .collect();
    let mut shared: Vec<Expr> = Vec::new();
    for part in arms
        .iter()
        .min_by_key(|arm| arm.len())
        .into_iter()
        .flatten()
    {
        if !shared.contains(part) && arms.iter().all(|arm| arm.contains(part)) {
            shared.push(part.clone());
        }
    }
    let mut rest = Vec::with_capacity(arms.len());
    for mut arm in arms {
        arm.retain(|part| !shared.contains(part));
        if arm.is_empty() {
            return Expr::all(shared);
        }
        rest.push(Expr::all(arm));
    }
    shared.push(Expr::any(rest));
    Expr::all(shared)
}

/// Computes one model's rows from its table's.
pub struct Evaluator {
    /// The columns the model reads, as places in a batch of the table. The
    /// expressions count in these.
    reads: Vec<usize>,
    conditions: Vec<Arc<dyn PhysicalExpr>>,
    outputs: Vec<OutputColumn>,
    schema: Arc<Schema>,
}

struct OutputColumn {
    name: String,
    expr: Arc<dyn PhysicalExpr>,
    /// Where it is in a batch of the table, for a part of the key: a delete has
    /// it too.
    key: Option<usize>,
}

/// What a model's `WHERE` says of the rows of a batch.
pub struct Filtered {
    /// Those that pass.
    passing: Rows,
    /// Those that it could not be computed for.
    failures: BTreeMap<usize, Failure>,
    asks: Vec<usize>,
}

impl Filtered {
    /// The rows of the batch whose delete depends on the row before them, in order: the
    /// deletes, and the updates that do not pass. None for a model without a `WHERE`.
    pub fn asks(&self) -> &[usize] {
        &self.asks
    }
}

/// What a model makes of a batch.
#[derive(Debug, Clone)]
pub struct Applied {
    /// Upserts and deletes in the model's columns; may hold no rows.
    pub writes: ChangeBatch,
    /// The batch's rows that could not be computed, in order.
    pub failures: Vec<(usize, Failure)>,
}

impl Evaluator {
    pub fn new(model: &CheckedModel, table: &TableShape) -> Evaluator {
        let place = |name: &str| {
            let column = table.columns.iter().position(|c| c.name == name);
            // After the operation.
            1 + column.expect("a table has the columns its models read")
        };
        let names = model.columns().into_iter();
        let columns: Vec<(&str, ValueKind)> = names
            .map(|name| (name, table.columns[place(name) - 1].kind))
            .collect();
        let outputs = model.outputs.iter().enumerate();
        let outputs = outputs.map(|(index, output)| OutputColumn {
            name: output.spec.name.clone(),
            expr: match (&output.expr, output.spec.size) {
                // A column is not even read.
                (Expr::Column(name), _) => column(name, &columns),
                (expr, Some(size)) => computed(Step::Sized(size), vec![physical(expr, &columns)]),
                (expr, None) => physical(expr, &columns),
            },
            key: match &output.expr {
                Expr::Column(name) if model.key.contains(&index) => Some(place(name)),
                _ => None,
            },
        });
        let specs: Vec<ColumnSpec> = model.outputs.iter().map(|o| o.spec.clone()).collect();
        Evaluator {
            outputs: outputs.collect(),
            conditions: model
                .conditions
                .iter()
                .map(|condition| physical(condition, &columns))
                .collect(),
            schema: Arc::new(change::schema(&specs, &model.key)),
            reads: columns.iter().map(|(name, _)| place(name)).collect(),
        }
    }

    /// Runs the model's `WHERE` over a batch of its table's rows.
    pub fn filter(&self, batch: &ChangeBatch) -> Filtered {
        let mut failures = BTreeMap::new();
        let passing = self.passing(batch, &mut failures);
        let depends = |row: &usize| match batch.op(*row) {
            Op::Insert => false,
            Op::Upsert => passing.at.binary_search(row).is_err() && !failures.contains_key(row),
            Op::Delete => true,
        };
        let asks = match self.conditions.is_empty() {
            true => Vec::new(),
            false => (0..batch.num_rows()).filter(depends).collect(),
        };
        Filtered {
            passing,
            failures,
            asks,
        }
    }

    /// Whether each of `rows`, which are inserts, may be in the copy: it passes the `WHERE`,
    /// or that cannot be computed for it.
    pub fn may_have(&self, rows: &ChangeBatch) -> Vec<bool> {
        let Filtered {
            passing, failures, ..
        } = self.filter(rows);
        let mut may_have = vec![false; rows.num_rows()];
        for &row in passing.at.iter().chain(failures.keys()) {
            may_have[row] = true;
        }
        may_have
    }

    /// What the model writes for a batch of its table's rows, in the batch's order, once they
    /// are `filtered`. Without deletes for the rows of the batch in `absent`: the copy does not
    /// have what they replace or delete.
    pub fn write(
        &self,
        batch: &ChangeBatch,
        filtered: Filtered,
        absent: &BTreeSet<usize>,
    ) -> Applied {
        let Filtered {
            passing,
            mut failures,
            ..
        } = filtered;
        let values = self.compute(&passing, &mut failures);

        let mut places = vec![None; batch.num_rows()];
        for (place, &row) in (0u32..).zip(&passing.at) {
            places[row] = Some(place);
        }
        // Each written row: its operation, its row in the batch, and its place
        // among the rows that passed.
        let (mut ops, mut rows, mut computed) = (Vec::new(), Vec::new(), Vec::new());
        for (row, place) in (0u32..).zip(places) {
            let index = row as usize;
            let op = match (batch.op(index), place) {
                _ if failures.contains_key(&index) => continue,
                (Op::Insert | Op::Upsert, Some(_)) => Op::Upsert,
                (Op::Insert, None) => continue,
                (Op::Upsert, None) | (Op::Delete, _) if absent.contains(&index) => continue,
                (Op::Upsert, None) | (Op::Delete, _) => Op::Delete,
            };
            ops.push(op as u8);
            rows.push(row);
            computed.push(place);
        }
        let (rows, computed) = (UInt32Array::from(rows), UInt32Array::from(computed));
        let mut columns: Vec<ArrayRef> = vec![Arc::new(UInt8Array::from(ops))];
        for (output, values) in self.outputs.iter().zip(&values) {
            let taken = match output.key {
                Some(place) => take(batch.batch.column(place), &rows, None),
                None => take(values, &computed, None),
            };
            columns.push(taken.expect("each row written is in the batch"));
        }
        let writes = RecordBatch::try_new(self.schema.clone(), columns)
            .expect("each output column has its kind");
        Applied {
            writes: ChangeBatch {
                table: batch.table.clone(),
                batch: writes,
            },
            failures: failures.into_iter().collect(),
        }
    }

    /// The rows that are not deletes and pass every condition. Those that fail
    /// one, and that no other drops, go to `failures`.
    fn passing(&self, batch: &ChangeBatch, failures: &mut BTreeMap<usize, Failure>) -> Rows {
        let columns = batch.batch.project(&self.reads);
        let mut rows = Rows {
            at: (0..batch.num_rows()).collect(),
            columns: columns.expect("a batch has its table's columns"),
        };
        rows = rows.keep(|row, _| batch.op(row) != Op::Delete);
        for condition in &self.conditions {
            let (passes, failed) = rows.compute(condition);
            let passes = passes.as_boolean();
            // A row that fails stays, for a later condition to drop.
            rows = rows.keep(|row, place| {
                failed.contains_key(&row) || (passes.is_valid(place) && passes.value(place))
            });
            for (row, kind) in failed {
                let place = Place::Where;
                failures.entry(row).or_insert(Failure { place, kind });
            }
        }
        failures.retain(|row, _| rows.at.binary_search(row).is_ok());
        rows.keep(|row, _| !failures.contains_key(&row))
    }

    /// Each output for `rows`. A row with a value that cannot be computed goes to
    /// `failures`, with the first such column.
    fn compute(&self, rows: &Rows, failures: &mut BTreeMap<usize, Failure>) -> Vec<ArrayRef> {
        let outputs = self.outputs.iter().map(|output| {
            let (values, failed) = rows.compute(&output.expr);
            for (row, kind) in failed {
                let place = Place::Column(output.name.clone());
                failures.entry(row).or_insert(Failure { place, kind });
            }
            values
        });
        outputs.collect()
    }
}

/// Some rows of a batch.
struct Rows {
    /// Their places in the batch, in order.
    at: Vec<usize>,
    /// The columns the model reads.
    columns: RecordBatch,
}

impl Rows {
    /// The rows for which `keep` is true, given each one's place in the batch
    /// and among these.
    fn keep(self, keep: impl Fn(usize, usize) -> bool) -> Rows {
        let kept = self.at.iter().enumerate();
        let kept: Vec<bool> = kept.map(|(place, &row)| keep(row, place)).collect();
        if kept.iter().all(|kept| *kept) {
            return self;
        }
        let at = self.at.iter().zip(&kept).filter(|(_, kept)| **kept);
        Rows {
            at: at.map(|(row, _)| *row).collect(),
            columns: filter_record_batch(&self.columns, &BooleanArray::from(kept))
                .expect("each row has an answer"),
        }
    }

    /// `expr` for each row, and why it fails for some, by their places in the
    /// batch. Those have a NULL.
    fn compute(&self, expr: &Arc<dyn PhysicalExpr>) -> (ArrayRef, BTreeMap<usize, FailureKind>) {
        let on = |rows: &RecordBatch| {
            let values = expr.evaluate(rows)?;
            values.into_array(rows.num_rows())
        };
        let data_type = expr
            .data_type(self.columns.schema_ref())
            .expect("a checked expression has a type");
        if self.at.is_empty() {
            return (new_empty_array(&data_type), BTreeMap::new());
        }
        // On several rows, the parts of an `AND` or `OR` are computed for rows
        // that an earlier part has decided. A failure there says nothing about
        // a row alone.
        if let Ok(values) = on(&self.columns) {
            return (values, BTreeMap::new());
        }
        let mut failed = BTreeMap::new();
        let mut values = Vec::with_capacity(self.at.len());
        for (place, &row) in self.at.iter().enumerate() {
            values.push(match on(&self.columns.slice(place, 1)) {
                Ok(value) => value,
                Err(error) => {
                    failed.insert(row, failure_kind(&error));
                    new_null_array(&data_type, 1)
                }
            });
        }
        let values: Vec<&dyn Array> = values.iter().map(|value| &**value).collect();
        let values = concat(&values).expect("an expression has one type");
        (values, failed)
    }
}

/// The kind alone: the error's text quotes the row's values.
fn failure_kind(error: &DataFusionError) -> FailureKind {
    let error = match error.find_root() {
        DataFusionError::ArrowError(error, _) => error,
        DataFusionError::External(error) => {
            return match error.downcast_ref::<ValueError>() {
                Some(ValueError::DivisionByZero) => FailureKind::DivisionByZero,
                Some(ValueError::OutOfRange) => FailureKind::OutOfRange,
                Some(ValueError::Other) | None => FailureKind::Other,
            };
        }
        _ => return FailureKind::Other,
    };
    match **error {
        ArrowError::DivideByZero => FailureKind::DivisionByZero,
        ArrowError::ArithmeticOverflow(_) | ArrowError::CastError(_) => FailureKind::OutOfRange,
        _ => FailureKind::Other,
    }
}

/// A column as a batch has it.
fn column(name: &str, columns: &[(&str, ValueKind)]) -> Arc<dyn PhysicalExpr> {
    let place = columns.iter().position(|(column, _)| *column == name);
    let place = place.expect("the columns it reads are there");
    Arc::new(Column::new(name, place))
}

fn computed(step: Step, arguments: Vec<Arc<dyn PhysicalExpr>>) -> Arc<dyn PhysicalExpr> {
    Arc::new(Computed { step, arguments })
}

/// `expr` over a batch of `columns`, in its kind's `native` form.
fn physical(expr: &Expr, columns: &[(&str, ValueKind)]) -> Arc<dyn PhysicalExpr> {
    let part = |expr: &Expr| physical(expr, columns);
    // Our own steps read a batch's decimals too.
    let operand = |expr: &Expr| match expr {
        Expr::Column(name) => column(name, columns),
        expr => part(expr),
    };
    let literal = |value: ScalarValue| Arc::new(Literal::new(value));
    match expr {
        Expr::Column(name) => match expr.kind(columns) {
            ValueKind::Numeric => computed(Step::Unsized, vec![column(name, columns)]),
            _ => column(name, columns),
        },
        Expr::Int(value, kind) => {
            let value = ScalarValue::Int64(Some(*value)).cast_to(&native(*kind));
            literal(value.expect("an integer is in its kind's range"))
        }
        Expr::Bool(value) => literal(ScalarValue::Boolean(Some(*value))),
        Expr::Text(value) => literal(ScalarValue::Utf8(Some(value.clone()))),
        Expr::Literal(text, kind) => {
            let value = written::read(text, *kind, None).expect("the checks wrote it");
            let value = ScalarValue::try_from_array(&change::array_of(*kind, &value), 0);
            literal(value.expect("each kind has a scalar"))
        }
        Expr::Null(kind) => {
            let null = ScalarValue::try_new_null(&native(*kind));
            literal(null.expect("each kind has a NULL"))
        }
        Expr::Cast(value, kind) => match (value.kind(columns), *kind) {
            (from, to) if from == to => part(value),
            (from, to) if is_plain(from) && is_plain(to) => {
                Arc::new(CastExpr::new(part(value), native(to), None))
            }
            (from, to) => computed(Step::Cast(from, to), vec![operand(value)]),
        },
        Expr::Arith(op, left, right) => {
            let kind = left.kind(columns);
            if !is_plain(kind) {
                return computed(Step::Arith(*op, kind), vec![operand(left), operand(right)]);
            }
            let op = match op {
                Arith::Add => Operator::Plus,
                Arith::Subtract => Operator::Minus,
                Arith::Multiply => Operator::Multiply,
                Arith::Divide => Operator::Divide,
                Arith::Remainder => Operator::Modulo,
            };
            binary(part(left), op, part(right))
        }
        Expr::Compare(op, left, right) => {
            let kind = left.kind(columns);
            // The others compare as their Arrow types do, infinite dates among them.
            if matches!(
                kind,
                ValueKind::Numeric | ValueKind::Float32 | ValueKind::Float64 | ValueKind::Char
            ) {
                return computed(
                    Step::Compare(*op, kind),
                    vec![operand(left), operand(right)],
                );
            }
            let op = match op {
                Compare::Eq => Operator::Eq,
                Compare::Ne => Operator::NotEq,
                Compare::Lt => Operator::Lt,
                Compare::Le => Operator::LtEq,
                Compare::Gt => Operator::Gt,
                Compare::Ge => Operator::GtEq,
                Compare::Distinct => Operator::IsDistinctFrom,
                Compare::NotDistinct => Operator::IsNotDistinctFrom,
            };
            binary(part(left), op, part(right))
        }
        Expr::Call(function, arguments) => match (function, &arguments[..]) {
            (Function::Join, [left, right]) => {
                binary(part(left), Operator::StringConcat, part(right))
            }
            (Function::Like, [value, pattern]) => {
                Arc::new(LikeExpr::new(false, false, part(value), part(pattern)))
            }
            (function, arguments) => {
                let first = arguments.first().expect("each function takes an argument");
                let first = first.kind(columns);
                match library(function) {
                    Some(library) => {
                        let arguments = arguments.iter().map(|a| (a.kind(columns), part(a)));
                        from_library(library, arguments.collect(), function.kind(first))
                    }
                    None => {
                        let step = Step::Call(function.clone(), first);
                        computed(step, arguments.iter().map(operand).collect())
                    }
                }
            }
        },
        Expr::And(parts) => chain(parts, Operator::And, columns),
        Expr::Or(parts) => chain(parts, Operator::Or, columns),
        Expr::Not(value) => Arc::new(NotExpr::new(part(value))),
        Expr::IsNull(value) => Arc::new(IsNullExpr::new(match &**value {
            // Its text need not be read for that.
            Expr::Column(name) => column(name, columns),
            value => part(value),
        })),
        Expr::Case(arms, otherwise) => {
            let arms = arms.iter().map(|(when, then)| (part(when), part(then)));
            let case = CaseExpr::try_new(None, arms.collect(), otherwise.as_deref().map(part));
            Arc::new(Case(case.expect("a CASE has an arm")))
        }
    }
}

/// Whether DataFusion casts and computes with the kind as Postgres does.
fn is_plain(kind: ValueKind) -> bool {
    matches!(
        kind,
        ValueKind::Int16
            | ValueKind::Int32
            | ValueKind::Int64
            | ValueKind::Boolean
            | ValueKind::Text
    )
}

fn binary(
    left: Arc<dyn PhysicalExpr>,
    op: Operator,
    right: Arc<dyn PhysicalExpr>,
) -> Arc<dyn PhysicalExpr> {
    // Postgres reports an overflow; by default DataFusion wraps around.
    Arc::new(BinaryExpr::new(left, op, right).with_fail_on_overflow(true))
}

/// An `AND` or `OR` of `parts`, as a tree of pairs that is as deep as a long
/// chain allows and no deeper. For one row it computes them in order until one
/// settles it, as the chain does.
fn chain(parts: &[Expr], op: Operator, columns: &[(&str, ValueKind)]) -> Arc<dyn PhysicalExpr> {
    match parts {
        [part] => physical(part, columns),
        _ => {
            let (left, right) = parts.split_at(parts.len() / 2);
            binary(chain(left, op, columns), op, chain(right, op, columns))
        }
    }
}

/// A `CASE` that hides its parts from a `CASE` around it. That one would write
/// each of them anew for the columns it reads, and so would every `CASE` in
/// between: twenty in one another took four seconds to build, and each further
/// one twice as long.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Case(CaseExpr);

impl fmt::Display for Case {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl PhysicalExpr for Case {
    fn data_type(&self, input: &Schema) -> datafusion_common::Result<DataType> {
        self.0.data_type(input)
    }

    fn nullable(&self, _input: &Schema) -> datafusion_common::Result<bool> {
        Ok(true)
    }

    fn evaluate(&self, batch: &RecordBatch) -> datafusion_common::Result<ColumnarValue> {
        self.0.evaluate(batch)
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> datafusion_common::Result<Arc<dyn PhysicalExpr>> {
        Ok(self)
    }

    fn fmt_sql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt_sql(f)
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::super::Model;
    use super::super::check::check_models;
    use super::super::check::tests::{column, source_table, table_name};
    use super::super::expr::MAX_DEPTH;
    use super::super::plan::{Catalog, Collation, Uses};
    use super::*;
    use crate::change::{ChangeBatchBuilder, ColumnSpec, ValueRef};
    use ValueRef::{Bool, Int, Null, Text};

    /// `t (id bigint key, n integer, b bigint, flag boolean, s text)`.
    fn catalog() -> Catalog {
        let text = Uses::Text(Collation {
            id: 100,
            is_default: true,
            deterministic: true,
        });
        Catalog {
            database: "app".into(),
            tables: vec![source_table(
                1,
                "t",
                vec![
                    column("id", ValueKind::Int64, "bigint", Uses::All),
                    column("n", ValueKind::Int32, "integer", Uses::All),
                    column("b", ValueKind::Int64, "bigint", Uses::All),
                    column("flag", ValueKind::Boolean, "boolean", Uses::All),
                    column("s", ValueKind::Text, "text", text),
                ],
            )],
            missing: Vec::new(),
            collations: Vec::new(),
            encoding: "UTF8".into(),
        }
    }

    fn model(sql: &str) -> CheckedModel {
        let model = Model::parse("m", Path::new("m.sql"), sql)
            .unwrap_or_else(|problems| panic!("{sql}: {problems:?}"));
        let (mut models, problems) = check_models(&[model], &catalog());
        models
            .pop()
            .unwrap_or_else(|| panic!("{sql}: {problems:?}"))
    }

    type Row = (
        Op,
        i64,
        ValueRef<'static>,
        ValueRef<'static>,
        ValueRef<'static>,
    );

    /// What `model` makes of rows of `t`, each an operation and its `id`, `n`,
    /// `b`, and `flag`.
    fn applied(model: &CheckedModel, rows: &[Row]) -> Applied {
        let rows = batch(rows);
        applied_to(&Evaluator::new(model, &shape()), &rows, &[])
    }

    /// What it makes of `batch`, whose rows in `absent` replace or delete none of the copy.
    fn applied_to(evaluator: &Evaluator, batch: &ChangeBatch, absent: &[usize]) -> Applied {
        let filtered = evaluator.filter(batch);
        evaluator.write(batch, filtered, &absent.iter().copied().collect())
    }

    /// The table `t`.
    fn shape() -> TableShape {
        let columns = catalog().tables.remove(0).columns.into_iter();
        TableShape {
            table: table_name("t"),
            columns: columns.map(|column| column.spec).collect(),
            key: vec![0],
        }
    }

    fn batch(rows: &[Row]) -> ChangeBatch {
        let shape = shape();
        let mut builder = ChangeBatchBuilder::new(&shape.columns, &shape.key);
        for (op, id, n, b, flag) in rows {
            let (n, b, flag) = (n.clone(), b.clone(), flag.clone());
            builder.push(*op, &[Int(*id), n, b, flag, Text("it's")]);
        }
        builder.finish(&shape.table)
    }

    /// The same for `sql`. The writes come back as `upsert 1 10` or `delete 4`,
    /// where a delete shows its key.
    fn apply(sql: &str, rows: &[Row]) -> (Vec<String>, Vec<(usize, Failure)>) {
        let applied = applied(&model(sql), rows);
        (show(&applied.writes), applied.failures)
    }

    fn show(writes: &ChangeBatch) -> Vec<String> {
        let value = |column, row| match writes.value(column, row) {
            Text(value) => format!("{value:?}"),
            value => written::write(&value).map_or("null".into(), |text| text.into_owned()),
        };
        let rows = (0..writes.num_rows()).map(|row| {
            let (op, columns) = match writes.op(row) {
                Op::Upsert => ("upsert", (0..writes.columns().len()).collect()),
                Op::Delete => ("delete", writes.key()),
                Op::Insert => panic!("a model writes upserts and deletes"),
            };
            let values: Vec<String> = columns.iter().map(|&column| value(column, row)).collect();
            format!("{op} {}", values.join(" "))
        });
        rows.collect()
    }

    /// The ids that `filter` keeps of rows with these values, numbered from 1,
    /// and what fails.
    fn kept(
        filter: &str,
        rows: &[(ValueRef<'static>, ValueRef<'static>)],
    ) -> (Vec<String>, Vec<(usize, Failure)>) {
        let rows: Vec<Row> = (1..)
            .zip(rows)
            .map(|(id, (n, flag))| (Op::Insert, id, n.clone(), Null, flag.clone()))
            .collect();
        apply(&format!("select id from t where {filter}"), &rows)
    }

    fn at_where(kind: FailureKind) -> Failure {
        Failure {
            place: Place::Where,
            kind,
        }
    }

    fn at(column: &str, kind: FailureKind) -> Failure {
        Failure {
            place: Place::Column(column.into()),
            kind,
        }
    }

    #[test]
    fn each_kind_of_change_writes_what_the_spec_says() {
        let rows = [
            (Op::Insert, 1, Int(5), Null, Null),
            (Op::Insert, 2, Int(-5), Null, Null),
            (Op::Upsert, 3, Int(5), Null, Null),
            (Op::Upsert, 4, Int(-5), Null, Null),
            (Op::Delete, 5, Null, Null, Null),
        ];
        let (writes, failures) = apply("select id, n * 2 as doubled from t where n > 0", &rows);
        assert_eq!(
            writes,
            ["upsert 1 10", "upsert 3 10", "delete 4", "delete 5"]
        );
        assert_eq!(failures, []);
        // Nothing passes, and nothing is written for the inserts.
        let (writes, _) = apply("select id, n * 2 as doubled from t where n > 5", &rows);
        assert_eq!(writes, ["delete 3", "delete 4", "delete 5"]);
        let (writes, _) = apply("select id from t where n > 5", &rows[..2]);
        assert_eq!(writes, Vec::<String>::new());
    }

    /// Every kind of change, once for each answer of the `WHERE` below.
    fn every_change() -> Vec<Row> {
        let mut rows = Vec::new();
        for op in [Op::Insert, Op::Upsert] {
            // passes, does not, and cannot be computed
            for n in [2, 20, 0] {
                rows.push((op, rows.len() as i64, Int(n), Null, Null));
            }
        }
        rows.push((Op::Delete, 6, Null, Null, Null));
        rows
    }

    const TENTHS: &str = "select id from t where 10 / n > 1";

    #[test]
    fn deletes_and_updates_that_do_not_pass_ask_for_the_row_before() {
        let asks = |sql: &str| {
            let evaluator = Evaluator::new(&model(sql), &shape());
            evaluator.filter(&batch(&every_change())).asks().to_vec()
        };
        assert_eq!(asks(TENTHS), [4, 6]);
        assert_eq!(asks("select id from t where false"), [3, 4, 5, 6]);
        // Without a `WHERE`, or with one that keeps every row, the copy has them all.
        assert_eq!(asks("select id, 10 / n as x from t"), [0; 0]);
        assert_eq!(asks("select id from t where true"), [0; 0]);
    }

    #[test]
    fn a_copy_may_have_what_passes_and_what_cannot_be_computed() {
        let rows = [2, 20, 0, 3].map(|n| (Op::Insert, 1, Int(n), Null, Null));
        let may_have = |sql: &str, rows: &[Row]| {
            let evaluator = Evaluator::new(&model(sql), &shape());
            evaluator.may_have(&batch(rows))
        };
        assert_eq!(may_have(TENTHS, &rows), [true, false, true, true]);
        assert_eq!(may_have(TENTHS, &[]), [true; 0]);
        // Whether an output can be computed does not count: an earlier version may be there.
        let sql = "select id, 10 / n as x from t where n < 20";
        assert_eq!(may_have(sql, &rows), [true, false, true, true]);
    }

    #[test]
    fn a_row_that_the_copy_does_not_have_is_not_deleted() {
        let evaluator = Evaluator::new(&model(TENTHS), &shape());
        let rows = batch(&every_change());
        let writes = |absent: &[usize]| {
            let applied = applied_to(&evaluator, &rows, absent);
            let failed: Vec<usize> = applied.failures.iter().map(|(row, _)| *row).collect();
            // These write nothing, whatever was there.
            assert_eq!(failed, [2, 5]);
            show(&applied.writes)
        };
        assert_eq!(
            writes(&[]),
            ["upsert 0", "upsert 3", "delete 4", "delete 6"]
        );
        assert_eq!(writes(&[4]), ["upsert 0", "upsert 3", "delete 6"]);
        assert_eq!(writes(&[6]), ["upsert 0", "upsert 3", "delete 4"]);
        assert_eq!(writes(&[4, 6]), ["upsert 0", "upsert 3"]);
        // An upsert is no delete.
        assert_eq!(writes(&[0, 3, 4, 6]), ["upsert 0", "upsert 3"]);
    }

    #[test]
    fn writes_have_the_models_columns_and_key() {
        let rows = [
            (Op::Insert, 1, Int(5), Int(7), Bool(true)),
            (Op::Upsert, 2, Int(-5), Null, Null),
        ];
        let model = model("select s, n + 1 as \"Next\", id as k, id from t where n > 0");
        let applied = applied(&model, &rows);
        let specs: Vec<ColumnSpec> = model.outputs.iter().map(|o| o.spec.clone()).collect();
        assert_eq!(applied.writes.table, table_name("t"));
        assert_eq!(applied.writes.column_specs(), specs);
        assert_eq!(applied.writes.key(), [2]);
        let values = |row| {
            (0..4)
                .map(|c| applied.writes.value(c, row))
                .collect::<Vec<_>>()
        };
        assert_eq!(values(0), [Text("it's"), Int(6), Int(1), Int(1)]);
        // Of a delete, only the key is known.
        assert_eq!(values(1), [Null, Null, Int(2), Null]);
    }

    #[test]
    fn a_guard_holds_in_any_order() {
        let rows = [(Int(0), Null), (Int(5), Null), (Null, Null)];
        for filter in ["n <> 0 and 10 / n > 1", "10 / n > 1 and n <> 0"] {
            assert_eq!(
                kept(filter, &rows),
                (vec!["upsert 2".into()], vec![]),
                "{filter}"
            );
        }
    }

    #[test]
    fn a_null_condition_drops_a_row_another_fails_for() {
        for filter in ["flag and 10 / n > 1", "10 / n > 1 and flag"] {
            for flag in [Null, Bool(false)] {
                assert_eq!(
                    kept(filter, &[(Int(0), flag)]),
                    (vec![], vec![]),
                    "{filter}"
                );
            }
            let failed = vec![(0, at_where(FailureKind::DivisionByZero))];
            assert_eq!(
                kept(filter, &[(Int(0), Bool(true))]),
                (vec![], failed),
                "{filter}"
            );
        }
    }

    #[test]
    fn what_or_arms_share_is_a_condition_of_its_own() {
        for filter in [
            "(flag and 10 / n > 1) or (flag and n = 3)",
            "flag or (flag and 10 / n > 1)",
            "(10 / n > 1 and flag) or flag",
            "not (not flag or (not (flag and 10 / n > 1) and n <> 3))",
            "(not n = 1 and 10 / n > 1 and flag) or (n <> 1 and n = 3 and flag is true and flag)",
        ] {
            assert_eq!(
                kept(filter, &[(Int(0), Null)]),
                (vec![], vec![]),
                "{filter}"
            );
        }
    }

    #[test]
    fn an_unguarded_failure_names_its_place_and_kind() {
        use FailureKind::{DivisionByZero, OutOfRange};
        let (writes, failures) = kept("10 / n > 1", &[(Int(5), Null), (Int(0), Null)]);
        assert_eq!(writes, ["upsert 1"]);
        assert_eq!(failures, [(1, at_where(DivisionByZero))]);
        for (written, b, expected) in [
            ("b::integer", 3_000_000_000, Err(OutOfRange)),
            ("b::integer", -5, Ok("-5")),
            ("-b", i64::MIN, Err(OutOfRange)),
            ("abs(b)", i64::MIN, Err(OutOfRange)),
            ("abs(b)", -5, Ok("5")),
            ("b / -1", i64::MIN, Err(OutOfRange)),
            ("b % -1", i64::MIN, Ok("0")),
            ("b + 1", i64::MAX, Err(OutOfRange)),
            ("b * b", 5_000_000_000, Err(OutOfRange)),
            ("b % 0::bigint", 1, Err(DivisionByZero)),
        ] {
            let sql = format!("select id, {written} as x from t");
            // With another row before it, which is written all the same.
            let rows = [
                (Op::Upsert, 1, Null, Null, Null),
                (Op::Upsert, 2, Null, Int(b), Null),
            ];
            let (mut writes, mut failures) = (vec!["upsert 1 null".to_string()], vec![]);
            match expected {
                Ok(value) => writes.push(format!("upsert 2 {value}")),
                Err(kind) => failures.push((1, at("x", kind))),
            }
            assert_eq!(apply(&sql, &rows), (writes, failures), "{written} of {b}");
        }
    }

    #[test]
    fn a_row_fails_once_and_for_the_first_reason() {
        let sql = "select id, 1 / n as x, b::integer as y from t where 10 / n < 5 or true = flag";
        let rows = [
            (Op::Insert, 1, Int(0), Int(1 << 40), Bool(true)),
            (Op::Insert, 2, Int(5), Int(1 << 40), Null),
            (Op::Upsert, 3, Int(5), Int(1), Null),
            (Op::Insert, 4, Int(1), Null, Null),
        ];
        let failures = vec![
            (0, at_where(FailureKind::DivisionByZero)),
            (1, at("y", FailureKind::OutOfRange)),
        ];
        assert_eq!(apply(sql, &rows), (vec!["upsert 3 0 1".into()], failures));
    }

    #[test]
    fn outputs_are_not_computed_for_rows_that_do_not_pass() {
        let sql = "select id, 10 / n as x from t where n <> 0";
        let rows = [
            (Op::Upsert, 1, Int(0), Null, Null),
            (Op::Upsert, 2, Int(5), Null, Null),
        ];
        assert_eq!(
            apply(sql, &rows),
            (vec!["delete 1".into(), "upsert 2 2".into()], vec![])
        );
        assert_eq!(apply(sql, &rows[..1]), (vec!["delete 1".into()], vec![]));
    }

    #[test]
    fn constants_fold() {
        let rows = [(Int(0), Bool(true)), (Int(0), Null)];
        assert_eq!(
            kept("(10 / n > 1 and false) or flag", &rows),
            (vec!["upsert 1".into()], vec![])
        );
        assert_eq!(kept("10 / n > nullif(1, 1)", &rows), (vec![], vec![]));
        assert_eq!(kept("10 / n > 1 or true", &rows).0.len(), 2);

        let n = || Expr::Column("n".into());
        let flag = || Expr::Column("flag".into());
        let int = |value| Expr::Int(value, ValueKind::Int32);
        let null = || Expr::Null(ValueKind::Int32);
        let unknown = || Expr::Null(ValueKind::Boolean);
        let plus_one = || Expr::arith(Arith::Add, n(), int(1));
        for (written, folded) in [
            ("1 + 2 * 3", int(7)),
            ("(-32768)::smallint::integer", int(-32768)),
            ("5::text", Expr::Text("5".into())),
            ("true::text", Expr::Text("true".into())),
            ("'a' = 'a'", Expr::Bool(true)),
            ("5 is distinct from nullif(1, 1)", Expr::Bool(true)),
            ("n + nullif(1, 1)", null()),
            ("nullif(1, 1)::text", Expr::Null(ValueKind::Text)),
            ("n = nullif(1, 1)", unknown()),
            ("flag and true", flag()),
            ("flag and 1 = 2", Expr::Bool(false)),
            ("flag or 1 = 1", Expr::Bool(true)),
            ("flag or 1 = 2", flag()),
            ("true and 1 = 1", Expr::Bool(true)),
            ("1 = 2 or nullif(1, 1) = 1", unknown()),
            ("not 1 = 1", Expr::Bool(false)),
            ("nullif(1, 1) is null", Expr::Bool(true)),
            ("flag = true", flag()),
            ("false <> flag", flag()),
            ("flag = false", Expr::negated(flag())),
            ("case when false then 1 else n end", n()),
            ("case when 1 = 1 then n else 5 end", n()),
            ("case when nullif(1, 1) = 1 then n end", null()),
            (
                "case when flag then 1 when true then n when flag then 5 else 6 end",
                Expr::Case(vec![(flag(), int(1))], Some(Box::new(n()))),
            ),
            (
                "case when 1 = 2 then 1 when flag then n end",
                Expr::Case(vec![(flag(), n())], Some(Box::new(null()))),
            ),
            ("coalesce(nullif(1, 1), n)", n()),
            ("coalesce(n)", n()),
            ("coalesce(n, nullif(1, 1))", n()),
            ("nullif(n, nullif(1, 1))", n()),
            ("n is not distinct from nullif(1, 1)", Expr::is_null(n())),
            // What always has a value is not computed for a NULL test.
            ("(10 / n is null) is null", Expr::Bool(false)),
            ("(flag is not true) is unknown", Expr::Bool(false)),
            ("coalesce(10 / n, 0) is null", Expr::Bool(false)),
            (
                "case when flag then 1 else 2 end is not null",
                Expr::Bool(true),
            ),
            (
                "nullif(true, true) is distinct from (n is null)",
                Expr::Bool(true),
            ),
            ("(n + 1)::integer is null", Expr::is_null(plus_one())),
            // These look like the tests and the `COALESCE` above, and to Postgres
            // they are not.
            (
                "(flag is distinct from true) is null",
                Expr::is_null(Expr::compare(Compare::Distinct, flag(), Expr::Bool(true))),
            ),
            (
                "case when n is not null then n else 5 end is null",
                Expr::is_null(Expr::Case(
                    vec![(Expr::negated(Expr::is_null(n())), n())],
                    Some(Box::new(int(5))),
                )),
            ),
            (
                "case n is null when false then n else 5 end is null",
                Expr::is_null(Expr::Case(
                    vec![(Expr::negated(Expr::is_null(n())), n())],
                    Some(Box::new(int(5))),
                )),
            ),
        ] {
            let model = model(&format!("select id, {written} as x from t"));
            assert_eq!(model.outputs[1].expr, folded, "{written}");
        }
    }

    #[test]
    fn a_filter_splits_into_conditions() {
        let split = |filter: &str| model(&format!("select id from t where {filter}")).conditions;
        for (filter, parts) in [
            ("n = 1 and (flag and b = 2)", vec!["n = 1", "flag", "b = 2"]),
            ("not (n = 1 or not flag)", vec!["n <> 1", "flag"]),
            (
                "not (n < 1 or b >= 2 or flag)",
                vec!["n >= 1", "b < 2", "not flag"],
            ),
            (
                "not (n is distinct from 1)",
                vec!["n is not distinct from 1"],
            ),
            ("not (n is null)", vec!["n is not null"]),
            ("not (flag and n = 1)", vec!["not flag or n <> 1"]),
            (
                "(flag and n = 1) or (flag and b = 2)",
                vec!["flag", "n = 1 or b = 2"],
            ),
            ("flag or (flag and n = 1)", vec!["flag"]),
            (
                "(n = 1 and flag and b = 2) or (b = 2 and n = 1)",
                vec!["b = 2", "n = 1"],
            ),
            (
                "(n = 1 and (b = 1 or b = 2)) or (n = 1 and b = 3)",
                vec!["n = 1", "b = 1 or b = 2 or b = 3"],
            ),
            (
                "(n = 1 and ((flag and b = 1) or (flag and b = 2))) or (flag and n = 1)",
                vec!["flag", "n = 1"],
            ),
            ("n = 1 or b = 2", vec!["n = 1 or b = 2"]),
            // NULL is as good as false here.
            ("(n = 1 and nullif(1, 1) = 1) or flag", vec!["flag"]),
            ("flag and nullif(1, 1) = 1", vec!["1 = 2"]),
            ("not (flag or nullif(1, 1) = 1)", vec!["1 = 2"]),
            ("1 = 1", vec![]),
            ("1 = 2", vec!["1 = 2"]),
            // What hides an `AND` from Postgres, and what does not.
            ("(flag and n = 1)::boolean", vec!["flag", "n = 1"]),
            ("coalesce(flag and n = 1)", vec!["flag", "n = 1"]),
            ("(flag and n = 1) = true", vec!["flag", "n = 1"]),
            ("(flag and n = 1) is true", vec!["(flag and n = 1) is true"]),
            // An `IN` is one part, and an `OR` is not.
            (
                "n in (1, 2) or (b = 1 and n in (1, 2))",
                vec!["n in (1, 2)"],
            ),
            (
                "(not n in (1, 2) and flag) or n not in (1, 2)",
                vec!["n not in (1, 2)"],
            ),
            (
                "n = 1 or n = 2 or (b = 1 and (n = 1 or n = 2))",
                vec!["n = 1 or n = 2 or (b = 1 and (n = 1 or n = 2))"],
            ),
            (
                "(n in (1, 2) and b = 1) or n in (1, 2) or flag",
                vec!["(n in (1, 2) and b = 1) or n in (1, 2) or flag"],
            ),
            // Two conditions to Postgres, though they mean the same.
            (
                "(flag is distinct from true and n = 1) or true is distinct from flag",
                vec!["(flag is distinct from true and n = 1) or true is distinct from flag"],
            ),
            (
                "(flag is distinct from true and n = 1) or flag is not true",
                vec!["(flag is distinct from true and n = 1) or flag is not true"],
            ),
            (
                "(not flag is true and n = 1) or flag is not true",
                vec!["flag is not true"],
            ),
            ("(n is null) = (n is null) and flag", vec!["flag"]),
            ("(n is null) is not distinct from (n is null)", vec![]),
            // Postgres computes these, and may fail.
            (
                "10 / n is not distinct from 10 / n",
                vec!["10 / n is not distinct from 10 / n"],
            ),
            (
                "flag or (n is null) = (n is null)",
                vec!["flag or (n is null) = (n is null)"],
            ),
        ] {
            let parts: Vec<Expr> = parts
                .iter()
                .map(|part| {
                    let sql = format!("select id, {part} as x from t");
                    model(&sql).outputs[1].expr.clone()
                })
                .collect();
            assert_eq!(split(filter), parts, "{filter}");
        }
    }

    /// `x`, which is `first` and then `step` as often as `count` says, each in a
    /// CTE of its own.
    fn steps(first: &str, step: &str, count: usize) -> String {
        let mut sql = format!("with c0 as (select *, {first} as x from t)");
        for n in 1..=count {
            sql += &format!(
                ", c{n} as (select id, n, flag, {step} as x from c{})",
                n - 1
            );
        }
        format!("{sql} select id, x from c{count}")
    }

    #[test]
    fn the_deepest_models_leave_stack_to_spare() {
        let sum = |terms: usize| vec!["n"; terms].join(" + ");
        let shapes = [
            format!("select id, {} as x from t", sum(MAX_DEPTH + 1)),
            format!(
                "select id, n{} as x from t",
                "::bigint::integer".repeat(MAX_DEPTH / 2)
            ),
            steps("n", "case when flag then x end", MAX_DEPTH),
            steps("n", "case when flag then 1 else x end", MAX_DEPTH),
            steps(
                "n",
                "case when flag then x when n > 1 then 5 else 6 end",
                MAX_DEPTH - 1,
            ),
            steps("flag", "case when x then flag end", MAX_DEPTH),
            steps("flag", "not (x = flag)", MAX_DEPTH / 2) + " where x",
            steps("flag", "flag and (n > 1 or x)", MAX_DEPTH / 2 - 1) + " where x",
            steps("n::numeric", "round(x + 1.5, 2)", MAX_DEPTH / 2 - 1),
            steps("s", "lower(x || 'a' collate \"C\")", MAX_DEPTH / 3 - 1),
            steps("s", "coalesce(substring(x from 2), 'a')", 12),
            steps("s", "case when x like 'a%' then 'b' end", MAX_DEPTH / 2 - 1),
        ];
        let rows = [
            (Op::Insert, 1, Int(5), Null, Bool(true)),
            (Op::Insert, 2, Int(i32::MAX.into()), Null, Bool(false)),
            (Op::Insert, 3, Null, Null, Null),
        ];
        for sql in shapes {
            let rows = rows.clone();
            with_stack_to_spare(move || {
                apply(&sql, &rows);
            });
        }
        // The deepest that is checked, though it is refused: as many operations
        // as the parser takes parentheses around.
        let sql = format!(
            "select id from t where {}{} > 0{}",
            "(flag or (flag and ".repeat(11),
            sum(MAX_DEPTH),
            "))".repeat(11)
        );
        with_stack_to_spare(move || {
            let model = Model::parse("m", Path::new("m.sql"), &sql).unwrap();
            assert_eq!(check_models(&[model], &catalog()).1.len(), 1);
        });
    }

    /// Runs `work` on three quarters of the stack a thread has.
    fn with_stack_to_spare(work: impl FnOnce() + Send + 'static) {
        let thread = std::thread::Builder::new().stack_size(1536 * 1024);
        thread.spawn(work).unwrap().join().unwrap();
    }

    #[test]
    fn a_case_in_many_others_is_built_once() {
        let names: Vec<String> = (0..60).map(|n| format!("c{n}")).collect();
        let nested = names.iter().fold(Expr::Bool(true), |inner, name| {
            let column = || Expr::Column(name.clone());
            Expr::Case(vec![(column(), column())], Some(Box::new(inner)))
        });
        // DataFusion's own `CASE` takes twice as long for each further one.
        let columns: Vec<_> = names
            .iter()
            .map(|name| (name.as_str(), ValueKind::Boolean))
            .collect();
        physical(&nested, &columns);
    }

    #[test]
    fn casts_and_literals_compute_as_in_postgres() {
        let row = [(Op::Insert, 1, Int(-7), Int(1 << 40), Bool(true))];
        for (written, value) in [
            ("s::text", "\"it's\""),
            ("s::text = 'it''s'", "true"),
            ("n::integer", "-7"),
            ("n::bigint", "-7"),
            ("n::boolean", "true"),
            ("n::text", "\"-7\""),
            ("b::text", "\"1099511627776\""),
            ("flag::boolean", "true"),
            ("flag::integer", "1"),
            ("flag::text", "\"true\""),
            ("n / 2", "-3"),
            ("n % 2", "-1"),
            ("1", "1"),
            ("'a'", "\"a\""),
            ("nullif(1, 1)", "null"),
        ] {
            let writes = apply(&format!("select id, {written} as x from t"), &row);
            assert_eq!(
                writes,
                (vec![format!("upsert 1 {value}")], vec![]),
                "{written}"
            );
        }
    }

    /// What `written` gives for a row, over a column that is not NULL and constants.
    fn gives(written: &str) -> String {
        let row = (Op::Insert, 1, Int(1), Null, Bool(true));
        let (writes, failures) = apply(&format!("select id, {written} as x from t"), &[row]);
        match (writes.first(), failures.first()) {
            (Some(row), None) => row.trim_start_matches("upsert 1 ").to_string(),
            (_, Some((_, failure))) => format!("{:?}", failure.kind),
            (None, None) => panic!("the row is gone"),
        }
    }

    /// Where DataFusion's functions could count, search, or fail in another way. `s`
    /// is `it's`, and `coalesce` keeps the other texts from being computed at once.
    #[test]
    fn the_functions_of_the_library_give_what_postgres_gives() {
        let hello = "coalesce(nullif(s, 'x'), '') || 'é'";
        for (written, gives_it) in [
            (format!("substring({hello}, 3, 3)"), "\"'sé\""),
            (format!("substring({hello}, -1, 4)"), "\"it\""),
            (format!("substring({hello}, 5)"), "\"é\""),
            (format!("substring({hello}, 9, 2)"), "\"\""),
            (
                format!("substring({hello}, 2147483647, 2147483647)"),
                "\"\"",
            ),
            (format!("substring({hello}, 1, -1)"), "Other"),
            (format!("left({hello}, -2)"), "\"it'\""),
            (format!("left({hello}, -9)"), "\"\""),
            (format!("right({hello}, 2)"), "\"sé\""),
            (format!("right({hello}, -4)"), "\"é\""),
            (format!("length({hello})"), "5"),
            (format!("strpos({hello}, 'é')"), "5"),
            (format!("strpos({hello}, '')"), "1"),
            (format!("strpos({hello}, 'z')"), "0"),
            (format!("btrim({hello}, 'ié')"), "\"t's\""),
            (format!("rtrim({hello}, '')"), "\"it'sé\""),
            (format!("replace({hello}, '', 'b')"), "\"it'sé\""),
            ("replace(s || 'aaa', 'aa', 'b')".into(), "\"it'sba\""),
            ("starts_with(s, 'i%')".into(), "false"),
            ("starts_with(s, '')".into(), "true"),
            ("concat(s, nullif(s, s), 'x')".into(), "\"it'sx\""),
            ("s || nullif(s, s)".into(), "null"),
            // Ours, and here to be told from the library's.
            ("split_part(s || 'aaa', 'aa', -1)".into(), "\"a\""),
        ] {
            assert_eq!(gives(&written), gives_it, "{written}");
        }
    }

    #[test]
    fn like_follows_postgres() {
        for (text, pattern, matches) in [
            ("abc", "abc", true),
            ("abc", "a%", true),
            ("abc", "a_", false),
            ("abc", "%b%", true),
            ("abc", "", false),
            ("", "", true),
            ("", "%", true),
            ("", "_", false),
            ("a%c", "a\\%c", true),
            ("abc", "a\\%c", false),
            ("a\nb", "a_b", true),
            ("a\nb", "a%b", true),
            ("é", "_", true),
            ("a.c", "a.c", true),
            ("abc", "a.c", false),
            ("ab", "%_%_%", true),
            ("a", "%_%_%", false),
            ("aabaab", "%aab", true),
            ("abcab", "%ab%c", false),
        ] {
            // From a row, and as a constant, which DataFusion reads in another way.
            for pattern in [
                format!("coalesce(nullif(s, s), '{pattern}')"),
                format!("'{pattern}'"),
            ] {
                let written = format!("coalesce(nullif(s, s), '{text}') like {pattern}");
                assert_eq!(gives(&written), matches.to_string(), "{written}");
            }
        }
        for (written, matches) in [
            ("s || '%' like '%!%' escape '!'", "true"),
            ("s like '%!%' escape '!'", "false"),
            ("s || '%' like 'it''s%%' escape '%'", "true"),
            ("s like 'IT''S'", "false"),
            ("s ilike 'IT''S' collate \"C\"", "true"),
        ] {
            assert_eq!(gives(written), matches, "{written}");
        }
    }

    /// A pattern may come from a row, so its length must not cost stack.
    #[test]
    fn a_pattern_may_be_long() {
        let (text, pattern) = ("ab".repeat(20_000), "%a%b".repeat(20_000));
        let written = format!("coalesce(nullif(s, s), '{text}') like '{pattern}'");
        assert_eq!(gives(&written), "true");
    }

    #[test]
    fn a_numeric_with_a_size_is_an_arrow_decimal() {
        let row = (Op::Insert, 1, Int(5), Null, Null);
        let sql = "select id, (n / 2.0)::numeric(6,2) as x, n / 2.0 as y, nullif(n, 5)::numeric(50,1) as z from t";
        let applied = applied(&model(sql), &[row]);
        let schema = applied.writes.batch.schema();
        let types: Vec<_> = (2..5)
            .map(|at| schema.field(at).data_type().clone())
            .collect();
        assert_eq!(
            types,
            [
                DataType::Decimal128(6, 2),
                DataType::Utf8,
                DataType::Decimal256(50, 1)
            ]
        );
        assert_eq!(
            show(&applied.writes),
            ["upsert 1 2.50 \"2.5000000000000000\" null"]
        );
    }

    /// Simplifying can leave a column alone, or a constant, and each output still has
    /// the Arrow type that its schema says.
    #[test]
    fn what_simplifying_leaves_has_the_type_of_its_output() {
        let mut catalog = catalog();
        catalog.tables[0] = source_table(
            1,
            "t",
            vec![
                column("id", ValueKind::Int64, "bigint", Uses::All),
                column("p", ValueKind::Numeric, "numeric(10,2)", Uses::All),
            ],
        );
        let columns = catalog.tables[0].columns.iter();
        let shape = TableShape {
            table: table_name("t"),
            columns: columns.map(|column| column.spec.clone()).collect(),
            key: vec![0],
        };
        let mut rows = ChangeBatchBuilder::new(&shape.columns, &shape.key);
        let price = written::read("19.99", ValueKind::Numeric, shape.columns[1].size);
        rows.push(Op::Insert, &[Int(1), price.unwrap()]);
        let rows = rows.finish(&shape.table);
        let sized = DataType::Decimal128(10, 2);
        for (written, data_type, value) in [
            ("p", &sized, "19.99"),
            ("coalesce(p)", &sized, "19.99"),
            ("coalesce(p, nullif(1, 1))", &sized, "19.99"),
            ("case when true then p else 0 end", &sized, "19.99"),
            ("coalesce(p, 0)", &DataType::Utf8, "19.99"),
            ("p + 0", &DataType::Utf8, "19.99"),
            ("(p / 3)::numeric(10,2)", &sized, "6.66"),
            ("1.5::numeric(10,2)", &sized, "1.50"),
            ("nullif(1, 1)::numeric(10,2)", &sized, "null"),
            ("p::numeric(10,2) + 1", &DataType::Utf8, "20.99"),
        ] {
            let sql = format!("select id, {written} as x from t");
            let model = Model::parse("m", Path::new("m.sql"), &sql).unwrap();
            let (models, problems) = check_models(&[model], &catalog);
            assert_eq!(problems, [], "{written}");
            let writes = applied_to(&Evaluator::new(&models[0], &shape), &rows, &[]).writes;
            assert_eq!(
                writes.batch.schema().field(2).data_type(),
                data_type,
                "{written}"
            );
            let text = written::write(&writes.value(1, 0));
            assert_eq!(text.as_deref().unwrap_or("null"), value, "{written}");
        }
    }
}
