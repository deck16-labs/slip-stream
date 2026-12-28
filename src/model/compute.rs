//! The parts of an expression that DataFusion does not compute as Postgres does, one
//! row at a time with `value`'s functions, and those of its functions that do.

use std::cmp::Ordering;
use std::fmt;
use std::sync::{Arc, OnceLock};

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type, TimestampMicrosecondType,
};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Decimal128Array, Decimal256Array, Float32Array, Float64Array,
    Int16Array, Int32Array, Int64Array, RecordBatch, StringArray,
};
use arrow_schema::{DataType, Field, Schema};
use datafusion_common::config::ConfigOptions;
use datafusion_common::{DataFusionError, ScalarValue};
use datafusion_expr::type_coercion::functions::fields_with_udf;
use datafusion_expr::{ColumnarValue, ReturnFieldArgs, ScalarUDF};
use datafusion_functions::{string, unicode};
use datafusion_physical_expr::expressions::CastExpr;
use datafusion_physical_expr::{PhysicalExpr, ScalarFunctionExpr};

use super::expr::{Arith, Compare, Function};
use crate::change::{self, DecimalSize, ValueKind, ValueRef};
use crate::value::ValueError;
use crate::value::float::{self, Float};
use crate::value::numeric::Numeric;
use crate::value::text::{self, Ends};
use crate::value::time;
use crate::written;

/// The Arrow type a kind's values have between two parts of an expression. It is that
/// of a batch, but every numeric is a text: a decimal has one scale for all its values,
/// and the numerics of an expression have each their own.
pub(super) fn native(kind: ValueKind) -> DataType {
    change::data_type(kind, None)
}

/// DataFusion's own function, for those that give what Postgres gives. `tests` in
/// `eval` pin where that is not plain.
pub(super) fn library(function: &Function) -> Option<Arc<ScalarUDF>> {
    Some(match function {
        Function::Concat => string::concat(),
        Function::Length => unicode::character_length(),
        Function::Trim(Ends::Both) => string::btrim(),
        Function::Trim(Ends::Left) => string::ltrim(),
        Function::Trim(Ends::Right) => string::rtrim(),
        Function::Substring => unicode::substr(),
        Function::Left => unicode::left(),
        Function::Right => unicode::right(),
        Function::Replace => string::replace(),
        Function::Position => unicode::strpos(),
        Function::StartsWith => string::starts_with(),
        _ => return None,
    })
}

/// `function` over `arguments`, each with its kind, as a value of the kind `result`.
pub(super) fn from_library(
    function: Arc<ScalarUDF>,
    arguments: Vec<(ValueKind, Arc<dyn PhysicalExpr>)>,
    result: ValueKind,
) -> Arc<dyn PhysicalExpr> {
    static CONFIG: OnceLock<Arc<ConfigOptions>> = OnceLock::new();
    let cast = |value, from: &DataType, to: &DataType| -> Arc<dyn PhysicalExpr> {
        match from == to {
            true => value,
            false => Arc::new(CastExpr::new(value, to.clone(), None)),
        }
    };
    let fields: Vec<_> = arguments
        .iter()
        .map(|(kind, _)| Arc::new(Field::new("argument", native(*kind), true)))
        .collect();
    let wanted = fields_with_udf(&fields, &*function).expect("it takes the kinds that it gets");
    let arguments = arguments
        .into_iter()
        .zip(fields.iter().zip(&wanted))
        .map(|((_, value), (has, wants))| cast(value, has.data_type(), wants.data_type()));
    let arguments: Vec<_> = arguments.collect();
    let field = function
        .return_field_from_args(ReturnFieldArgs {
            arg_fields: &wanted,
            scalar_arguments: &vec![None; wanted.len()],
        })
        .expect("it takes the kinds that it gets");
    let gives = field.data_type().clone();
    let name = function.name().to_string();
    let config = CONFIG.get_or_init(Arc::default).clone();
    let call = ScalarFunctionExpr::new(&name, function, arguments, field, config);
    cast(Arc::new(call), &gives, &native(result))
}

/// One step that is computed here. A numeric it takes may also be a decimal.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) enum Step {
    /// A batch's numerics as texts, and texts as a batch's numerics of a size.
    Unsized,
    Sized(DecimalSize),
    /// Both sides are of the kind.
    Compare(Compare, ValueKind),
    Arith(Arith, ValueKind),
    Cast(ValueKind, ValueKind),
    /// The function, and the kind of its first argument.
    Call(Function, ValueKind),
}

impl Step {
    fn data_type(&self) -> DataType {
        match self {
            Step::Unsized => native(ValueKind::Numeric),
            Step::Sized(size) => change::data_type(ValueKind::Numeric, Some(*size)),
            Step::Arith(_, kind) | Step::Cast(_, kind) => native(*kind),
            Step::Compare(..) => DataType::Boolean,
            Step::Call(function, first) => native(function.kind(*first)),
        }
    }
}

/// `step` over what its arguments give.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct Computed {
    pub(super) step: Step,
    pub(super) arguments: Vec<Arc<dyn PhysicalExpr>>,
}

impl fmt::Display for Computed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}", self.step)
    }
}

impl PhysicalExpr for Computed {
    fn data_type(&self, _input: &Schema) -> datafusion_common::Result<DataType> {
        Ok(self.step.data_type())
    }

    fn nullable(&self, _input: &Schema) -> datafusion_common::Result<bool> {
        Ok(true)
    }

    fn evaluate(&self, batch: &RecordBatch) -> datafusion_common::Result<ColumnarValue> {
        let arguments = self.arguments.iter().map(|argument| {
            let value = argument.evaluate(batch)?;
            let is_constant = matches!(value, ColumnarValue::Scalar(_));
            let rows = if is_constant { 1 } else { batch.num_rows() };
            let values = value.into_array(rows)?;
            Ok(Argument {
                counts: counted(&values),
                values,
                is_constant,
            })
        });
        let arguments = arguments.collect::<datafusion_common::Result<Vec<_>>>()?;
        let failed = |error: ValueError| DataFusionError::External(Box::new(error));
        if arguments.iter().all(|argument| argument.is_constant) {
            // One value stands for every row.
            let value = compute(&self.step, &arguments, 1)
                .map(|value| typed(value, &self.step.data_type()))
                .map_err(failed)?;
            return Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &value, 0,
            )?));
        }
        let values = compute(&self.step, &arguments, batch.num_rows()).map_err(failed)?;
        Ok(ColumnarValue::Array(typed(values, &self.step.data_type())))
    }

    /// None, as for `eval::Case`, so that nothing takes them apart.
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
        fmt::Display::fmt(self, f)
    }
}

/// The values of an argument: one for each row, or one for all.
struct Argument {
    values: ArrayRef,
    /// The same, with days and microseconds as plain integers.
    counts: ArrayRef,
    is_constant: bool,
}

/// `values` as `value::time` counts them, for dates and timestamps.
fn counted(values: &ArrayRef) -> ArrayRef {
    match values.data_type() {
        DataType::Date32 => {
            let days = values.as_primitive::<Date32Type>();
            Arc::new(days.reinterpret_cast::<Int32Type>())
        }
        DataType::Timestamp(..) => {
            let micros = values.as_primitive::<TimestampMicrosecondType>();
            Arc::new(micros.reinterpret_cast::<Int64Type>())
        }
        _ => values.clone(),
    }
}

/// `counted`'s opposite, for a result of the type `data_type`.
fn typed(values: ArrayRef, data_type: &DataType) -> ArrayRef {
    match data_type {
        DataType::Date32 => {
            let days = values.as_primitive::<Int32Type>();
            Arc::new(days.reinterpret_cast::<Date32Type>())
        }
        DataType::Timestamp(_, zone) => {
            let micros = values.as_primitive::<Int64Type>();
            let micros = micros.reinterpret_cast::<TimestampMicrosecondType>();
            Arc::new(micros.with_timezone_opt(zone.clone()))
        }
        _ => values,
    }
}

/// A value type and how to take it from an array.
trait Native<'a>: Sized {
    fn at(array: &'a dyn Array, row: usize) -> Self;
}

macro_rules! native {
    ($native:ty, $arrow:ty) => {
        impl Native<'_> for $native {
            fn at(array: &dyn Array, row: usize) -> Self {
                array.as_primitive::<$arrow>().value(row)
            }
        }
    };
}

native!(i16, Int16Type);
native!(i32, Int32Type);
native!(i64, Int64Type);
native!(f32, Float32Type);
native!(f64, Float64Type);

impl<'a> Native<'a> for &'a str {
    fn at(array: &'a dyn Array, row: usize) -> Self {
        array.as_string::<i32>().value(row)
    }
}

/// Any of the integers.
struct Whole(i64);

impl Native<'_> for Whole {
    fn at(array: &dyn Array, row: usize) -> Self {
        Whole(match array.data_type() {
            DataType::Int16 => i16::at(array, row).into(),
            DataType::Int32 => i32::at(array, row).into(),
            _ => i64::at(array, row),
        })
    }
}

impl Argument {
    fn get<'a, T: Native<'a>>(&'a self, row: usize) -> Option<T> {
        let row = if self.is_constant { 0 } else { row };
        let values = &*self.counts;
        values.is_valid(row).then(|| T::at(values, row))
    }

    /// The text of each value, as Postgres writes it.
    fn written(&self) -> ArrayRef {
        if *self.values.data_type() == DataType::Utf8 {
            return self.values.clone();
        }
        let texts = (0..self.values.len()).map(|row| {
            let value = change::value_at(&self.values, row);
            written::write(&value).map(|text| text.into_owned())
        });
        Arc::new(texts.collect::<StringArray>())
    }
}

/// The numerics of an argument, each read once.
struct Numerics {
    values: Vec<Option<Numeric>>,
    is_constant: bool,
}

impl Numerics {
    fn of(argument: &Argument) -> Result<Numerics, ValueError> {
        let read = |row| match change::value_at(&argument.values, row) {
            ValueRef::Null => Ok(None),
            ValueRef::Decimal(digits, scale) => Ok(Some(Numeric::from_decimal(digits, scale))),
            ValueRef::Text(text) => text.parse().map(Some),
            _ => unreachable!("a numeric is a decimal or a text"),
        };
        let values = (0..argument.values.len()).map(read);
        let values = values.collect::<Result<_, _>>()?;
        Ok(Numerics {
            values,
            is_constant: argument.is_constant,
        })
    }

    fn get(&self, row: usize) -> Option<&Numeric> {
        let row = if self.is_constant { 0 } else { row };
        self.values[row].as_ref()
    }
}

/// Collects one result a row into the array that holds their type.
trait Collect: Sized {
    fn collect(
        values: impl Iterator<Item = Result<Option<Self>, ValueError>>,
    ) -> Result<ArrayRef, ValueError>;
}

macro_rules! collect {
    ($native:ty, $array:ty) => {
        impl Collect for $native {
            fn collect(
                values: impl Iterator<Item = Result<Option<Self>, ValueError>>,
            ) -> Result<ArrayRef, ValueError> {
                Ok(Arc::new(values.collect::<Result<$array, _>>()?))
            }
        }
    };
}

collect!(bool, BooleanArray);
collect!(i16, Int16Array);
collect!(i32, Int32Array);
collect!(i64, Int64Array);
collect!(f32, Float32Array);
collect!(f64, Float64Array);
collect!(String, StringArray);

impl Collect for Numeric {
    fn collect(
        values: impl Iterator<Item = Result<Option<Self>, ValueError>>,
    ) -> Result<ArrayRef, ValueError> {
        String::collect(values.map(|value| Ok(value?.map(|value| value.to_string()))))
    }
}

/// `compute` for each row in which no argument is NULL, and a NULL for the others.
fn unary<'a, A: Native<'a>, R: Collect>(
    argument: &'a Argument,
    rows: usize,
    compute: impl Fn(A) -> Result<R, ValueError>,
) -> Result<ArrayRef, ValueError> {
    R::collect((0..rows).map(|row| argument.get(row).map(&compute).transpose()))
}

fn binary<'a, A: Native<'a>, B: Native<'a>, R: Collect>(
    (left, right): (&'a Argument, &'a Argument),
    rows: usize,
    compute: impl Fn(A, B) -> Result<R, ValueError>,
) -> Result<ArrayRef, ValueError> {
    R::collect((0..rows).map(|row| {
        let both = left.get(row).zip(right.get(row));
        both.map(|(a, b)| compute(a, b)).transpose()
    }))
}

fn on_numeric<R: Collect>(
    argument: &Argument,
    rows: usize,
    compute: impl Fn(&Numeric) -> Result<R, ValueError>,
) -> Result<ArrayRef, ValueError> {
    let values = Numerics::of(argument)?;
    R::collect((0..rows).map(|row| values.get(row).map(&compute).transpose()))
}

fn compute(step: &Step, arguments: &[Argument], rows: usize) -> Result<ArrayRef, ValueError> {
    match (step, arguments) {
        (Step::Unsized, [argument]) => Ok(argument.written()),
        (Step::Sized(size), [argument]) => sized(*size, argument),
        (Step::Compare(op, kind), [left, right]) => compare(*op, *kind, (left, right), rows),
        (Step::Arith(op, kind), [left, right]) => match kind {
            ValueKind::Numeric => {
                let (left, right) = (Numerics::of(left)?, Numerics::of(right)?);
                let compute = match op {
                    Arith::Add => Numeric::add,
                    Arith::Subtract => Numeric::subtract,
                    Arith::Multiply => Numeric::multiply,
                    Arith::Divide => Numeric::divide,
                    Arith::Remainder => Numeric::remainder,
                };
                Numeric::collect((0..rows).map(|row| {
                    let both = left.get(row).zip(right.get(row));
                    both.map(|(a, b)| compute(a, b)).transpose()
                }))
            }
            ValueKind::Float32 => binary((left, right), rows, |a, b| arith::<f32>(*op, a, b)),
            _ => binary((left, right), rows, |a, b| arith::<f64>(*op, a, b)),
        },
        (Step::Cast(from, to), [argument]) => cast(*from, *to, argument, rows),
        (Step::Call(function, first), arguments) => call(function, *first, arguments, rows),
        _ => unreachable!("each step has its arguments"),
    }
}

fn arith<F: Float>(op: Arith, a: F, b: F) -> Result<F, ValueError> {
    match op {
        Arith::Add => a.add(b),
        Arith::Subtract => a.subtract(b),
        Arith::Multiply => a.multiply(b),
        Arith::Divide => a.divide(b),
        Arith::Remainder => unreachable!("floats have no remainder"),
    }
}

/// Numerics as the decimals of a column of that size.
fn sized(size: DecimalSize, argument: &Argument) -> Result<ArrayRef, ValueError> {
    let values = Numerics::of(argument)?.values.into_iter();
    let digits = values.map(|value| value.map(|value| value.to_decimal(size.scale)).transpose());
    let digits = digits.collect::<Result<Vec<_>, _>>()?;
    let fit = "each has been fitted to the size";
    Ok(match change::data_type(ValueKind::Numeric, Some(size)) {
        DataType::Decimal128(precision, scale) => {
            let digits = digits.into_iter();
            let digits = digits.map(|digits| digits.map(|digits| digits.to_i128().expect(fit)));
            let decimals = digits.collect::<Decimal128Array>();
            Arc::new(
                decimals
                    .with_precision_and_scale(precision, scale)
                    .expect(fit),
            )
        }
        DataType::Decimal256(precision, scale) => {
            let decimals = digits.into_iter().collect::<Decimal256Array>();
            Arc::new(
                decimals
                    .with_precision_and_scale(precision, scale)
                    .expect(fit),
            )
        }
        _ => unreachable!("a size is that of a decimal"),
    })
}

fn compare(
    op: Compare,
    kind: ValueKind,
    (left, right): (&Argument, &Argument),
    rows: usize,
) -> Result<ArrayRef, ValueError> {
    let floats = |a: f64, b: f64| a.comparable().total_cmp(&b.comparable());
    match kind {
        ValueKind::Numeric => {
            let (left, right) = (Numerics::of(left)?, Numerics::of(right)?);
            compared(
                op,
                rows,
                |row| (left.get(row), right.get(row)),
                |a, b| a.compare(b),
            )
        }
        ValueKind::Float32 => compared(
            op,
            rows,
            |row| (left.get::<f32>(row), right.get::<f32>(row)),
            |a, b| floats((*a).into(), (*b).into()),
        ),
        ValueKind::Float64 => compared(
            op,
            rows,
            |row| (left.get::<f64>(row), right.get::<f64>(row)),
            |a, b| floats(*a, *b),
        ),
        _ => compared(
            op,
            rows,
            |row| (left.get::<&str>(row), right.get::<&str>(row)),
            |a, b| text::unpadded(a).cmp(text::unpadded(b)),
        ),
    }
}

fn compared<T>(
    op: Compare,
    rows: usize,
    values: impl Fn(usize) -> (Option<T>, Option<T>),
    order: impl Fn(&T, &T) -> Ordering,
) -> Result<ArrayRef, ValueError> {
    bool::collect((0..rows).map(|row| {
        let (left, right) = values(row);
        let order = left.as_ref().zip(right.as_ref()).map(|(a, b)| order(a, b));
        let is_same = order.map_or(left.is_none() && right.is_none(), Ordering::is_eq);
        Ok(match op {
            Compare::NotDistinct => Some(is_same),
            Compare::Distinct => Some(!is_same),
            Compare::Eq => order.map(Ordering::is_eq),
            Compare::Ne => order.map(Ordering::is_ne),
            Compare::Lt => order.map(Ordering::is_lt),
            Compare::Le => order.map(Ordering::is_le),
            Compare::Gt => order.map(Ordering::is_gt),
            Compare::Ge => order.map(Ordering::is_ge),
        })
    }))
}

/// The casts that `eval::physical` leaves to this.
fn cast(
    from: ValueKind,
    to: ValueKind,
    argument: &Argument,
    rows: usize,
) -> Result<ArrayRef, ValueError> {
    use ValueKind::{
        Char, Date, Float32, Float64, Int16, Int32, Int64, Numeric as Num, Text, Timestamp,
    };
    match (from, to) {
        (Int16 | Int32 | Int64, Num) => {
            unary(argument, rows, |Whole(value)| Ok(Numeric::from(value)))
        }
        (Int16 | Int32 | Int64, Float32) => unary(argument, rows, |Whole(v)| Ok(v as f32)),
        (Int16 | Int32 | Int64, Float64) => unary(argument, rows, |Whole(v)| Ok(v as f64)),
        (Num, Int16) => on_numeric(argument, rows, |value| {
            i16::try_from(value.to_i64()?).map_err(|_| ValueError::OutOfRange)
        }),
        (Num, Int32) => on_numeric(argument, rows, |value| {
            i32::try_from(value.to_i64()?).map_err(|_| ValueError::OutOfRange)
        }),
        (Num, Int64) => on_numeric(argument, rows, Numeric::to_i64),
        (Num, Float32) => on_numeric(argument, rows, |value| f32::read(&value.to_string())),
        (Num, Float64) => on_numeric(argument, rows, |value| f64::read(&value.to_string())),
        (Float32, Float64) => unary(argument, rows, |value: f32| Ok(f64::from(value))),
        (Float64, Float32) => unary(argument, rows, float::narrowed),
        (Float32, Num) => unary(argument, rows, f32::to_numeric),
        (Float64, Num) => unary(argument, rows, f64::to_numeric),
        (Float32, Int16 | Int32 | Int64) => {
            unary(argument, rows, |value: f32| Ok(f64::from(value)))
                .map(|values| Argument {
                    counts: values.clone(),
                    values,
                    is_constant: false,
                })
                .and_then(|argument| cast(Float64, to, &argument, rows))
        }
        (Float64, Int16) => unary(argument, rows, |value| {
            let whole = float::to_integer(value, i16::MIN.into(), i16::MAX.into())?;
            i16::try_from(whole).map_err(|_| ValueError::OutOfRange)
        }),
        (Float64, Int32) => unary(argument, rows, |value| {
            let whole = float::to_integer(value, i32::MIN.into(), i32::MAX.into())?;
            i32::try_from(whole).map_err(|_| ValueError::OutOfRange)
        }),
        (Float64, Int64) => unary(argument, rows, |value| {
            float::to_integer(value, i64::MIN, i64::MAX)
        }),
        (Date, Timestamp) => unary(argument, rows, time::date_to_timestamp),
        (Timestamp, Date) => unary(argument, rows, |value| Ok(time::timestamp_to_date(value))),
        (Char, Text) => unary(argument, rows, |value: &str| {
            Ok(text::unpadded(value).to_string())
        }),
        (_, Text) => Ok(argument.written()),
        _ => unreachable!("the checks allow no such cast"),
    }
}

fn call(
    function: &Function,
    first: ValueKind,
    arguments: &[Argument],
    rows: usize,
) -> Result<ArrayRef, ValueError> {
    if first == ValueKind::Numeric
        && let Some(values) = call_on_numeric(function, arguments, rows)
    {
        return values;
    }
    let text = |compute: &dyn Fn(&str) -> String| {
        unary(&arguments[0], rows, |value: &str| Ok(compute(value)))
    };
    match (function, arguments) {
        (Function::Negate | Function::Abs, [value]) => {
            let negates = *function == Function::Negate;
            match first {
                ValueKind::Float32 => unary(value, rows, |value: f32| {
                    Ok(if negates { -value } else { value.abs() })
                }),
                _ => unary(value, rows, |value: f64| {
                    Ok(if negates { -value } else { value.abs() })
                }),
            }
        }
        (Function::Sign, [value]) => unary(value, rows, |value: f64| {
            Ok(match value {
                value if value > 0.0 => 1.0,
                value if value < 0.0 => -1.0,
                // Also of a NaN, unlike that of a numeric.
                _ => 0.0,
            })
        }),
        (Function::Round, [value]) => unary(value, rows, |value: f64| Ok(value.round_ties_even())),
        (Function::Trunc, [value]) => unary(value, rows, |value: f64| Ok(value.trunc())),
        (Function::Ceil, [value]) => unary(value, rows, |value: f64| Ok(value.ceil())),
        (Function::Floor, [value]) => unary(value, rows, |value: f64| Ok(value.floor())),
        (Function::AddDays, [date, days]) => binary((date, days), rows, |date, days: i32| {
            time::add_days(date, days.into())
        }),
        (Function::SubtractDays, [date, days]) => binary((date, days), rows, |date, days: i32| {
            time::add_days(date, -i64::from(days))
        }),
        (Function::DaysBetween, [date, earlier]) => {
            binary((date, earlier), rows, time::days_between)
        }
        (Function::AddInterval(interval), [value]) => {
            unary(value, rows, |value| time::add_interval(value, *interval))
        }
        (Function::AmongTimestamps, [value]) => {
            unary(value, rows, |value| Ok(time::date_among_timestamps(value)))
        }
        (Function::AtUtc { .. }, [value]) => unary(value, rows, Ok::<i64, _>),
        (Function::DateTrunc(field), [value]) => {
            unary(value, rows, |value| time::truncate(*field, value))
        }
        (Function::Extract(field), [value]) => Numeric::collect((0..rows).map(|row| {
            Ok(match first {
                ValueKind::Date => value
                    .get(row)
                    .and_then(|value| time::extract_from_date(*field, value)),
                _ => value
                    .get(row)
                    .and_then(|value| time::extract(*field, value)),
            })
        })),
        (Function::DatePart(field), [value]) => f64::collect((0..rows).map(|row| {
            let value = value.get(row);
            Ok(value.and_then(|value| time::date_part(*field, value)))
        })),
        (Function::Lower(map), [_]) => text(&|value| map.lower(value)),
        (Function::Upper(map), [_]) => text(&|value| map.upper(value)),
        (Function::SplitPart, [value, separator, number]) => {
            String::collect((0..rows).map(|row| {
                let fields = (value.get(row), separator.get(row), number.get(row));
                let (Some(value), Some(separator), Some(number)) = fields else {
                    return Ok(None);
                };
                Ok(Some(
                    text::split_part(value, separator, number)?.to_string(),
                ))
            }))
        }
        (Function::EscapedBy(escape), [_]) => text(&|value| text::escaped_by(value, *escape)),
        _ => unreachable!("each function has its arguments, or is DataFusion's"),
    }
}

/// The functions that take a numeric; `None` for any other.
fn call_on_numeric(
    function: &Function,
    arguments: &[Argument],
    rows: usize,
) -> Option<Result<ArrayRef, ValueError>> {
    let value = arguments.first()?;
    let to_scale = |rescaled: fn(&Numeric, i64) -> Result<Numeric, ValueError>| {
        let values = Numerics::of(value)?;
        Numeric::collect((0..rows).map(|row| {
            let scale = match arguments.get(1) {
                Some(scale) => scale.get::<i32>(row),
                None => Some(0),
            };
            let both = values.get(row).zip(scale);
            both.map(|(value, scale)| rescaled(value, scale.into()))
                .transpose()
        }))
    };
    Some(match function {
        Function::Fit { precision, scale } => {
            on_numeric(value, rows, |value| value.fitted(*precision, *scale))
        }
        Function::Negate => on_numeric(value, rows, |value| Ok(value.negated())),
        Function::Abs => on_numeric(value, rows, |value| Ok(value.abs())),
        Function::Sign => on_numeric(value, rows, |value| Ok(value.sign())),
        Function::Round => to_scale(Numeric::round),
        Function::Trunc => to_scale(Numeric::trunc),
        Function::Ceil => on_numeric(value, rows, Numeric::ceil),
        Function::Floor => on_numeric(value, rows, Numeric::floor),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use arrow_array::RecordBatchOptions;
    use datafusion_physical_expr::expressions::Literal;

    use super::*;

    /// What `step` gives of constants for a batch of three rows.
    fn of_constants(step: Step, constants: &[&str]) -> ArrayRef {
        let arguments = constants.iter().map(|text| {
            let text = ScalarValue::Utf8(Some(text.to_string()));
            Arc::new(Literal::new(text)) as Arc<dyn PhysicalExpr>
        });
        let step = Computed {
            step,
            arguments: arguments.collect(),
        };
        let rows = RecordBatchOptions::new().with_row_count(Some(3));
        let rows = RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &rows);
        step.evaluate(&rows.unwrap())
            .unwrap()
            .into_array(3)
            .unwrap()
    }

    #[test]
    fn constants_give_a_value_for_each_row() {
        for step in [
            Step::Cast(ValueKind::Enum, ValueKind::Text),
            Step::Unsized,
            Step::Call(Function::EscapedBy(None), ValueKind::Text),
        ] {
            let values = of_constants(step.clone(), &["1"]);
            let values: Vec<_> = values.as_string::<i32>().iter().collect();
            assert_eq!(values, [Some("1"); 3], "{step:?}");
        }
        let sum = of_constants(Step::Arith(Arith::Add, ValueKind::Numeric), &["1", "2.50"]);
        let sum: Vec<_> = sum.as_string::<i32>().iter().collect();
        assert_eq!(sum, [Some("3.50"); 3]);
        let size = DecimalSize::of(5, 3).unwrap();
        let sized = of_constants(Step::Sized(size), &["2.50"]);
        assert_eq!(*sized.data_type(), DataType::Decimal128(5, 3));
        let last = change::value_at(&sized, 2);
        assert_eq!(written::write(&last).as_deref(), Some("2.500"));
    }
}
