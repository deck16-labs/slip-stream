//! The Arrow change batch: how changes travel inside the engine. Columns are
//! an operation column followed by the table's columns in table order. Key
//! columns carry their place in key order as field metadata.
//!
//! Values have Arrow's own types, so that no source or destination has to know how
//! another writes them. What a date or a timestamp cannot be in Arrow, `infinity`, is
//! the greatest value of its type, and `-infinity` the least. Only `value` may
//! compute with those; comparing them is safe. `24:00:00` is the number of
//! microseconds in a day.

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::builder::{
    ArrayBuilder, BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder,
    Decimal256Builder, FixedSizeBinaryBuilder, Float32Builder, Float64Builder, Int16Builder,
    Int32Builder, Int64Builder, StringBuilder, Time64MicrosecondBuilder,
    TimestampMicrosecondBuilder, UInt8Builder,
};
use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Decimal256Type, Float32Type, Float64Type, Int16Type, Int32Type,
    Int64Type, Time64MicrosecondType, TimestampMicrosecondType, UInt8Type,
};
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_buffer::i256;
use arrow_schema::extension::{Json, Opaque, Uuid};
use arrow_schema::{DataType, Field, Schema, TimeUnit};

use crate::config::TableName;

pub const OP_COLUMN: &str = "_slip_stream_op";
pub const KEY_METADATA: &str = "slip_stream.key";
/// A column's declared type in its source, as field metadata. Only a
/// destination that understands the `system` reads it.
pub const SOURCE_SYSTEM_METADATA: &str = "slip_stream.source_system";
pub const SOURCE_TYPE_METADATA: &str = "slip_stream.source_type";
pub const SOURCE_BUILTIN_METADATA: &str = "slip_stream.source_builtin";
/// What a column's texts are, as field metadata, for a kind that its Arrow type does
/// not tell.
pub const KIND_METADATA: &str = "slip_stream.kind";
/// Most rows a batch holds.
pub const BATCH_ROWS: usize = 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Op {
    /// The row now has these values.
    Upsert = 0,
    Delete = 1,
    /// A row that was not there before.
    Insert = 2,
}

/// What a column's values are.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ValueKind {
    Int16,
    Int32,
    Int64,
    Boolean,
    Text,
    /// `char(n)`, with the blanks that fill it.
    Char,
    /// The label of an enum.
    Enum,
    Uuid,
    /// An Arrow decimal if its column has a size: see `ColumnSpec::size`. Else the text
    /// that writes it, because an Arrow decimal has one scale for a whole column.
    Numeric,
    Float32,
    Float64,
    Date,
    Time,
    Timestamp,
    /// A `timestamptz`, in UTC.
    TimestampTz,
    Bytes,
    /// The text of a `json` or a `jsonb`.
    Json,
    /// The text of a value whose type slip-stream only carries.
    Other,
}

impl ValueKind {
    /// Its name in `KIND_METADATA`, for the kinds that need one.
    fn tag(self) -> Option<&'static str> {
        Some(match self {
            ValueKind::Char => "char",
            ValueKind::Enum => "enum",
            ValueKind::Numeric => "numeric",
            ValueKind::Json => "json",
            ValueKind::Other => "other",
            _ => return None,
        })
    }

    /// The kind of a column of texts.
    fn tagged(tag: Option<&String>) -> ValueKind {
        use ValueKind::{Char, Enum, Json, Numeric, Other, Text};
        let mut kinds = [Char, Enum, Numeric, Json, Other].into_iter();
        let tagged = tag.and_then(|tag| kinds.find(|kind| kind.tag() == Some(tag)));
        tagged.unwrap_or(Text)
    }
}

/// How many digits the numerics of a column may have, and how many of them stand
/// after the point.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DecimalSize {
    pub precision: u8,
    pub scale: u8,
}

impl DecimalSize {
    /// The most digits of an Arrow decimal, and of the smaller one.
    const MOST: u32 = 76;
    const MOST_OF_128: u8 = 38;

    /// The Arrow decimal that holds a `numeric(precision, scale)`. Postgres allows a
    /// scale below zero, and one past the precision, and Arrow neither. `None` when
    /// none has so many digits.
    pub fn of(precision: u32, scale: i32) -> Option<DecimalSize> {
        let zeros = scale.min(0).unsigned_abs();
        let scale = scale.max(0).unsigned_abs();
        let precision = precision.checked_add(zeros)?.max(scale);
        (precision <= DecimalSize::MOST).then(|| DecimalSize {
            precision: u8::try_from(precision).expect("it is at most 76"),
            scale: u8::try_from(scale).expect("it is at most the precision"),
        })
    }

    fn data_type(self) -> DataType {
        let scale = i8::try_from(self.scale).expect("it is at most 76");
        match self.precision <= DecimalSize::MOST_OF_128 {
            true => DataType::Decimal128(self.precision, scale),
            false => DataType::Decimal256(self.precision, scale),
        }
    }

    fn of_type(data_type: &DataType) -> Option<DecimalSize> {
        match data_type {
            DataType::Decimal128(precision, scale) | DataType::Decimal256(precision, scale) => {
                DecimalSize::of((*precision).into(), (*scale).into())
            }
            _ => None,
        }
    }
}

/// The type a column has in its source. `system` names the kind of source,
/// `name` is the type as that source writes it, and `builtin` says whether the
/// type is one the source system ships with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceType {
    pub system: String,
    pub name: String,
    pub builtin: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnSpec {
    pub name: String,
    pub kind: ValueKind,
    /// Of a numeric that travels as an Arrow decimal; `None` for all else.
    pub size: Option<DecimalSize>,
    pub source_type: Option<SourceType>,
}

/// One value. Those of the kinds that travel as text are a `Text`.
#[derive(Debug, Clone, PartialEq)]
pub enum ValueRef<'a> {
    Null,
    Int(i64),
    Bool(bool),
    Float32(f32),
    Float64(f64),
    /// Its digits, and how many of them stand after the point.
    Decimal(i256, u8),
    Text(&'a str),
    Bytes(Cow<'a, [u8]>),
    Uuid([u8; 16]),
    /// Days since 1970-01-01.
    Date(i32),
    /// Microseconds since midnight.
    Time(i64),
    /// Microseconds since 1970-01-01.
    Timestamp(i64),
    /// The same, in UTC.
    TimestampTz(i64),
}

enum ColumnBuilder {
    Int16(Int16Builder),
    Int32(Int32Builder),
    Int64(Int64Builder),
    Boolean(BooleanBuilder),
    Float32(Float32Builder),
    Float64(Float64Builder),
    Decimal128(Decimal128Builder),
    Decimal256(Decimal256Builder),
    Text(StringBuilder),
    Bytes(BinaryBuilder),
    Uuid(FixedSizeBinaryBuilder),
    Date(Date32Builder),
    Time(Time64MicrosecondBuilder),
    Timestamp(TimestampMicrosecondBuilder),
    TimestampTz(TimestampMicrosecondBuilder),
}

/// The same for each builder: they share no trait that appends a NULL.
macro_rules! each_builder {
    ($column:expr, $builder:ident => $what:expr) => {
        match $column {
            ColumnBuilder::Int16($builder) => $what,
            ColumnBuilder::Int32($builder) => $what,
            ColumnBuilder::Int64($builder) => $what,
            ColumnBuilder::Boolean($builder) => $what,
            ColumnBuilder::Float32($builder) => $what,
            ColumnBuilder::Float64($builder) => $what,
            ColumnBuilder::Decimal128($builder) => $what,
            ColumnBuilder::Decimal256($builder) => $what,
            ColumnBuilder::Text($builder) => $what,
            ColumnBuilder::Bytes($builder) => $what,
            ColumnBuilder::Uuid($builder) => $what,
            ColumnBuilder::Date($builder) => $what,
            ColumnBuilder::Time($builder) => $what,
            ColumnBuilder::Timestamp($builder) => $what,
            ColumnBuilder::TimestampTz($builder) => $what,
        }
    };
}

impl ColumnBuilder {
    fn new(column: &ColumnSpec) -> Self {
        let data_type = data_type(column.kind, column.size);
        match column.kind {
            ValueKind::Int16 => Self::Int16(Int16Builder::new()),
            ValueKind::Int32 => Self::Int32(Int32Builder::new()),
            ValueKind::Int64 => Self::Int64(Int64Builder::new()),
            ValueKind::Boolean => Self::Boolean(BooleanBuilder::new()),
            ValueKind::Float32 => Self::Float32(Float32Builder::new()),
            ValueKind::Float64 => Self::Float64(Float64Builder::new()),
            ValueKind::Numeric => match data_type {
                DataType::Decimal128(..) => {
                    Self::Decimal128(Decimal128Builder::new().with_data_type(data_type))
                }
                DataType::Decimal256(..) => {
                    Self::Decimal256(Decimal256Builder::new().with_data_type(data_type))
                }
                _ => Self::Text(StringBuilder::new()),
            },
            ValueKind::Text
            | ValueKind::Char
            | ValueKind::Enum
            | ValueKind::Json
            | ValueKind::Other => Self::Text(StringBuilder::new()),
            ValueKind::Bytes => Self::Bytes(BinaryBuilder::new()),
            ValueKind::Uuid => Self::Uuid(FixedSizeBinaryBuilder::new(16)),
            ValueKind::Date => Self::Date(Date32Builder::new()),
            ValueKind::Time => Self::Time(Time64MicrosecondBuilder::new()),
            ValueKind::Timestamp => Self::Timestamp(TimestampMicrosecondBuilder::new()),
            ValueKind::TimestampTz => {
                Self::TimestampTz(TimestampMicrosecondBuilder::new().with_data_type(data_type))
            }
        }
    }

    fn push(&mut self, value: &ValueRef<'_>) {
        fn int<T: TryFrom<i64>>(v: i64) -> T {
            // a panic's text reaches the log, and values are customer data
            T::try_from(v).unwrap_or_else(|_| panic!("an integer is out of range for its column"))
        }
        if *value == ValueRef::Null {
            return each_builder!(self, builder => builder.append_null());
        }
        match (self, value) {
            (Self::Int16(b), ValueRef::Int(v)) => b.append_value(int(*v)),
            (Self::Int32(b), ValueRef::Int(v)) => b.append_value(int(*v)),
            (Self::Int64(b), ValueRef::Int(v)) => b.append_value(*v),
            (Self::Boolean(b), ValueRef::Bool(v)) => b.append_value(*v),
            (Self::Float32(b), ValueRef::Float32(v)) => b.append_value(*v),
            (Self::Float64(b), ValueRef::Float64(v)) => b.append_value(*v),
            (Self::Decimal128(b), ValueRef::Decimal(digits, _)) => {
                b.append_value(digits.to_i128().expect("a decimal fits its column"));
            }
            (Self::Decimal256(b), ValueRef::Decimal(digits, _)) => b.append_value(*digits),
            (Self::Text(b), ValueRef::Text(v)) => b.append_value(v),
            (Self::Bytes(b), ValueRef::Bytes(v)) => b.append_value(v),
            (Self::Uuid(b), ValueRef::Uuid(v)) => b.append_value(v).expect("a uuid has 16 bytes"),
            (Self::Date(b), ValueRef::Date(v)) => b.append_value(*v),
            (Self::Time(b), ValueRef::Time(v)) => b.append_value(*v),
            (Self::Timestamp(b), ValueRef::Timestamp(v)) => b.append_value(*v),
            (Self::TimestampTz(b), ValueRef::TimestampTz(v)) => b.append_value(*v),
            _ => panic!("a value does not match its column's kind"),
        }
    }

    fn finish(&mut self) -> ArrayRef {
        each_builder!(self, builder => Arc::new(builder.finish()))
    }
}

pub struct ChangeBatchBuilder {
    schema: Arc<Schema>,
    ops: UInt8Builder,
    columns: Vec<ColumnBuilder>,
}

/// The Arrow type that values of a kind have in a batch.
pub(crate) fn data_type(kind: ValueKind, size: Option<DecimalSize>) -> DataType {
    match kind {
        ValueKind::Int16 => DataType::Int16,
        ValueKind::Int32 => DataType::Int32,
        ValueKind::Int64 => DataType::Int64,
        ValueKind::Boolean => DataType::Boolean,
        ValueKind::Float32 => DataType::Float32,
        ValueKind::Float64 => DataType::Float64,
        ValueKind::Numeric => size.map_or(DataType::Utf8, DecimalSize::data_type),
        ValueKind::Text
        | ValueKind::Char
        | ValueKind::Enum
        | ValueKind::Json
        | ValueKind::Other => DataType::Utf8,
        ValueKind::Bytes => DataType::Binary,
        ValueKind::Uuid => DataType::FixedSizeBinary(16),
        ValueKind::Date => DataType::Date32,
        ValueKind::Time => DataType::Time64(TimeUnit::Microsecond),
        ValueKind::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, None),
        ValueKind::TimestampTz => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
    }
}

/// Marks a column with the extension type that Arrow has for its values, so that other
/// tools know them too.
fn extended(field: Field, column: &ColumnSpec) -> Field {
    let source = column.source_type.as_ref();
    match (column.kind, source) {
        (ValueKind::Uuid, _) => field.with_extension_type(Uuid),
        (ValueKind::Json, _) => field.with_extension_type(Json::default()),
        (ValueKind::Other, Some(source)) => {
            field.with_extension_type(Opaque::new(&source.name, &source.system))
        }
        _ => field,
    }
}

/// The schema of a batch of `columns`: the operation column, then each of them.
/// `key` holds column indices in key order.
pub(crate) fn schema(columns: &[ColumnSpec], key: &[usize]) -> Schema {
    let mut fields = vec![Field::new(OP_COLUMN, DataType::UInt8, false)];
    for (index, column) in columns.iter().enumerate() {
        let mut metadata = HashMap::new();
        if let Some(place) = key.iter().position(|&k| k == index) {
            metadata.insert(KEY_METADATA.to_string(), place.to_string());
        }
        if let Some(source) = &column.source_type {
            metadata.insert(SOURCE_SYSTEM_METADATA.to_string(), source.system.clone());
            metadata.insert(SOURCE_TYPE_METADATA.to_string(), source.name.clone());
            metadata.insert(
                SOURCE_BUILTIN_METADATA.to_string(),
                source.builtin.to_string(),
            );
        }
        let data_type = data_type(column.kind, column.size);
        if let Some(tag) = column.kind.tag().filter(|_| data_type == DataType::Utf8) {
            metadata.insert(KIND_METADATA.to_string(), tag.to_string());
        }
        let field = Field::new(&column.name, data_type, true).with_metadata(metadata);
        fields.push(extended(field, column));
    }
    Schema::new(fields)
}

impl ChangeBatchBuilder {
    /// `key` holds column indices in key order.
    pub fn new(columns: &[ColumnSpec], key: &[usize]) -> Self {
        ChangeBatchBuilder {
            schema: Arc::new(schema(columns, key)),
            ops: UInt8Builder::new(),
            columns: columns.iter().map(ColumnBuilder::new).collect(),
        }
    }

    /// One value per column. Panics when a value does not fit its column.
    pub fn push(&mut self, op: Op, values: &[ValueRef<'_>]) {
        assert_eq!(values.len(), self.columns.len(), "one value per column");
        self.ops.append_value(op as u8);
        for (column, value) in self.columns.iter_mut().zip(values) {
            column.push(value);
        }
    }

    pub fn len(&self) -> usize {
        self.ops.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Takes the rows so far and starts over.
    pub fn finish(&mut self, table: &TableName) -> ChangeBatch {
        let mut arrays: Vec<ArrayRef> = vec![Arc::new(self.ops.finish())];
        arrays.extend(self.columns.iter_mut().map(ColumnBuilder::finish));
        let batch = RecordBatch::try_new(self.schema.clone(), arrays)
            .expect("arrays are built to match the schema");
        ChangeBatch {
            table: table.clone(),
            batch,
        }
    }
}

/// Changes to one table, as a source sends them.
#[derive(Debug, Clone)]
pub struct SourceChanges {
    /// An omitted value is a NULL here.
    pub batch: ChangeBatch,
    /// The values that the source left out because they did not change, each by its row and
    /// its column, as `ChangeBatch::value` counts them, in that order. Never one of the key.
    /// An `Insert` has some only when its row had another key before: the `Delete` right
    /// before it, in this batch, names that.
    pub omitted: Vec<(usize, usize)>,
}

#[derive(Debug, Clone)]
pub struct ChangeBatch {
    pub table: TableName,
    pub batch: RecordBatch,
}

impl ChangeBatch {
    pub fn num_rows(&self) -> usize {
        self.batch.num_rows()
    }

    pub fn op(&self, row: usize) -> Op {
        match self.batch.column(0).as_primitive::<UInt8Type>().value(row) {
            0 => Op::Upsert,
            1 => Op::Delete,
            2 => Op::Insert,
            other => panic!("unknown operation code {other}"),
        }
    }

    /// The table's column names, without the operation column.
    pub fn columns(&self) -> Vec<&str> {
        self.batch
            .schema_ref()
            .fields()
            .iter()
            .skip(1)
            .map(|f| f.name().as_str())
            .collect()
    }

    /// Table-column indices in key order.
    pub fn key(&self) -> Vec<usize> {
        let mut keyed: Vec<(usize, usize)> = self
            .batch
            .schema_ref()
            .fields()
            .iter()
            .skip(1)
            .enumerate()
            .filter_map(|(index, f)| {
                let place = f.metadata().get(KEY_METADATA)?.parse().ok()?;
                Some((place, index))
            })
            .collect();
        keyed.sort_unstable();
        keyed.into_iter().map(|(_, index)| index).collect()
    }

    /// The table's columns, rebuilt from the schema. A source type comes back
    /// only when all three of its metadata keys are present and valid.
    pub fn column_specs(&self) -> Vec<ColumnSpec> {
        self.batch
            .schema_ref()
            .fields()
            .iter()
            .skip(1)
            .map(|f| {
                let kind = match f.data_type() {
                    DataType::Int16 => ValueKind::Int16,
                    DataType::Int32 => ValueKind::Int32,
                    DataType::Int64 => ValueKind::Int64,
                    DataType::Boolean => ValueKind::Boolean,
                    DataType::Float32 => ValueKind::Float32,
                    DataType::Float64 => ValueKind::Float64,
                    DataType::Decimal128(..) | DataType::Decimal256(..) => ValueKind::Numeric,
                    DataType::Utf8 => ValueKind::tagged(f.metadata().get(KIND_METADATA)),
                    DataType::Binary => ValueKind::Bytes,
                    DataType::FixedSizeBinary(16) => ValueKind::Uuid,
                    DataType::Date32 => ValueKind::Date,
                    DataType::Time64(_) => ValueKind::Time,
                    DataType::Timestamp(_, None) => ValueKind::Timestamp,
                    DataType::Timestamp(_, Some(_)) => ValueKind::TimestampTz,
                    other => panic!("unsupported column type {other}"),
                };
                let meta = f.metadata();
                let source_type = (|| {
                    let builtin = match meta.get(SOURCE_BUILTIN_METADATA)?.as_str() {
                        "true" => true,
                        "false" => false,
                        _ => return None,
                    };
                    Some(SourceType {
                        system: meta.get(SOURCE_SYSTEM_METADATA)?.clone(),
                        name: meta.get(SOURCE_TYPE_METADATA)?.clone(),
                        builtin,
                    })
                })();
                ColumnSpec {
                    name: f.name().clone(),
                    kind,
                    size: DecimalSize::of_type(f.data_type()),
                    source_type,
                }
            })
            .collect()
    }

    /// `column` indexes the table's columns.
    pub fn value(&self, column: usize, row: usize) -> ValueRef<'_> {
        value_at(self.batch.column(column + 1), row)
    }
}

/// An array of one value of a kind, as `data_type` has it without a size.
pub(crate) fn array_of(kind: ValueKind, value: &ValueRef<'_>) -> ArrayRef {
    let mut column = ColumnBuilder::new(&ColumnSpec {
        name: String::new(),
        kind,
        size: None,
        source_type: None,
    });
    column.push(value);
    column.finish()
}

/// The value at `row` of an array of a type that `data_type` gives.
pub(crate) fn value_at(array: &dyn Array, row: usize) -> ValueRef<'_> {
    if array.is_null(row) {
        return ValueRef::Null;
    }
    match array.data_type() {
        DataType::Int16 => ValueRef::Int(array.as_primitive::<Int16Type>().value(row).into()),
        DataType::Int32 => ValueRef::Int(array.as_primitive::<Int32Type>().value(row).into()),
        DataType::Int64 => ValueRef::Int(array.as_primitive::<Int64Type>().value(row)),
        DataType::Boolean => ValueRef::Bool(array.as_boolean().value(row)),
        DataType::Float32 => ValueRef::Float32(array.as_primitive::<Float32Type>().value(row)),
        DataType::Float64 => ValueRef::Float64(array.as_primitive::<Float64Type>().value(row)),
        DataType::Decimal128(_, scale) => ValueRef::Decimal(
            i256::from_i128(array.as_primitive::<Decimal128Type>().value(row)),
            scale.unsigned_abs(),
        ),
        DataType::Decimal256(_, scale) => ValueRef::Decimal(
            array.as_primitive::<Decimal256Type>().value(row),
            scale.unsigned_abs(),
        ),
        DataType::Utf8 => ValueRef::Text(array.as_string::<i32>().value(row)),
        DataType::Binary => ValueRef::Bytes(array.as_binary::<i32>().value(row).into()),
        DataType::FixedSizeBinary(16) => {
            let bytes = array.as_fixed_size_binary().value(row);
            ValueRef::Uuid(bytes.try_into().expect("it has 16 bytes"))
        }
        DataType::Date32 => ValueRef::Date(array.as_primitive::<Date32Type>().value(row)),
        DataType::Time64(_) => {
            ValueRef::Time(array.as_primitive::<Time64MicrosecondType>().value(row))
        }
        DataType::Timestamp(_, zone) => {
            let value = array.as_primitive::<TimestampMicrosecondType>().value(row);
            match zone {
                None => ValueRef::Timestamp(value),
                Some(_) => ValueRef::TimestampTz(value),
            }
        }
        other => panic!("unsupported column type {other}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::TableName;

    fn spec(name: &str, kind: ValueKind) -> ColumnSpec {
        ColumnSpec {
            name: name.to_string(),
            kind,
            size: None,
            source_type: None,
        }
    }

    /// A panic's text reaches the log, and a row's values must not.
    #[test]
    fn a_value_of_another_kind_panics_without_the_value() {
        let columns = [spec("id", ValueKind::Int64)];
        let push = || {
            let mut builder = ChangeBatchBuilder::new(&columns, &[0]);
            builder.push(Op::Insert, &[ValueRef::Text("s3cret")]);
        };
        let panic = std::panic::catch_unwind(push).unwrap_err();
        let text = panic.downcast_ref::<&str>().map(|text| text.to_string());
        let text = text.or_else(|| panic.downcast_ref::<String>().cloned());
        assert_eq!(
            text.as_deref(),
            Some("a value does not match its column's kind")
        );
    }

    #[test]
    fn a_batch_holds_ops_typed_columns_and_its_key() {
        let cols = [
            spec("id", ValueKind::Int64),
            spec("flag", ValueKind::Boolean),
            spec("name", ValueKind::Text),
            spec("n", ValueKind::Int16),
        ];
        let mut b = ChangeBatchBuilder::new(&cols, &[0]);
        b.push(
            Op::Upsert,
            &[
                ValueRef::Int(42),
                ValueRef::Bool(true),
                ValueRef::Text("Ada"),
                ValueRef::Null,
            ],
        );
        b.push(
            Op::Delete,
            &[
                ValueRef::Int(17),
                ValueRef::Null,
                ValueRef::Null,
                ValueRef::Null,
            ],
        );
        b.push(Op::Insert, &[const { ValueRef::Null }; 4]);
        let batch = b.finish(&TableName::parse("public.t").unwrap());
        assert!(b.is_empty());
        assert_eq!(batch.num_rows(), 3);
        assert_eq!(
            [batch.op(0), batch.op(1), batch.op(2)],
            [Op::Upsert, Op::Delete, Op::Insert]
        );
        assert_eq!(batch.columns(), ["id", "flag", "name", "n"]);
        assert_eq!(batch.key(), [0]);
        assert_eq!(batch.value(2, 0), ValueRef::Text("Ada"));
        assert_eq!(batch.value(3, 0), ValueRef::Null);
        assert_eq!(batch.batch.schema().field(0).name(), OP_COLUMN);
        assert_eq!(
            batch.batch.schema().field(4).data_type(),
            &arrow_schema::DataType::Int16
        );
    }

    #[test]
    fn a_compound_key_keeps_its_order() {
        let cols = [
            spec("a", ValueKind::Int32),
            spec("b", ValueKind::Text),
            spec("c", ValueKind::Int64),
        ];
        let mut b = ChangeBatchBuilder::new(&cols, &[2, 0]);
        b.push(
            Op::Upsert,
            &[ValueRef::Int(1), ValueRef::Text("x"), ValueRef::Int(3)],
        );
        let batch = b.finish(&TableName::parse("public.t").unwrap());
        assert_eq!(batch.key(), [2, 0]);
        let schema = batch.batch.schema();
        // Field 0 is the op column; table column i is field i + 1.
        assert_eq!(
            schema
                .field(1)
                .metadata()
                .get(KEY_METADATA)
                .map(String::as_str),
            Some("1")
        );
        assert_eq!(schema.field(2).metadata().get(KEY_METADATA), None);
        assert_eq!(
            schema
                .field(3)
                .metadata()
                .get(KEY_METADATA)
                .map(String::as_str),
            Some("0")
        );
        assert_eq!(batch.value(0, 0), ValueRef::Int(1));
        assert_eq!(batch.value(2, 0), ValueRef::Int(3));
    }

    #[test]
    fn a_source_type_travels_as_field_metadata() {
        let numeric = SourceType {
            system: "postgres".into(),
            name: "numeric(10,2)".into(),
            builtin: true,
        };
        let cols = [
            ColumnSpec {
                name: "id".into(),
                kind: ValueKind::Int64,
                size: None,
                source_type: None,
            },
            ColumnSpec {
                name: "amount".into(),
                kind: ValueKind::Text,
                size: None,
                source_type: Some(numeric.clone()),
            },
        ];
        let batch =
            ChangeBatchBuilder::new(&cols, &[0]).finish(&TableName::parse("public.t").unwrap());
        let field = batch.batch.schema().field(2).clone();
        assert_eq!(
            field
                .metadata()
                .get(SOURCE_SYSTEM_METADATA)
                .map(String::as_str),
            Some("postgres")
        );
        assert_eq!(
            field
                .metadata()
                .get(SOURCE_TYPE_METADATA)
                .map(String::as_str),
            Some("numeric(10,2)")
        );
        assert_eq!(
            field
                .metadata()
                .get(SOURCE_BUILTIN_METADATA)
                .map(String::as_str),
            Some("true")
        );
        assert_eq!(batch.column_specs(), cols);
        assert_eq!(batch.key(), [0]);
    }

    /// One value of each kind, in the Arrow type that other tools know it by.
    #[test]
    fn each_kind_has_an_arrow_type_and_comes_back() {
        use DataType::*;
        let size = |precision, scale| Some(DecimalSize::of(precision, scale).unwrap());
        let digits = i256::from_i128;
        let micros = TimeUnit::Microsecond;
        let columns = [
            (ValueKind::Int16, None, Int16, ValueRef::Int(-1), None),
            (
                ValueKind::Float32,
                None,
                Float32,
                ValueRef::Float32(0.5),
                None,
            ),
            (
                ValueKind::Float64,
                None,
                Float64,
                ValueRef::Float64(-0.5),
                None,
            ),
            (
                ValueKind::Numeric,
                size(10, 2),
                Decimal128(10, 2),
                ValueRef::Decimal(digits(-1999), 2),
                None,
            ),
            (
                ValueKind::Numeric,
                size(39, 1),
                Decimal256(39, 1),
                ValueRef::Decimal(digits(5), 1),
                None,
            ),
            (ValueKind::Numeric, None, Utf8, ValueRef::Text("NaN"), None),
            (ValueKind::Char, None, Utf8, ValueRef::Text("a "), None),
            (ValueKind::Enum, None, Utf8, ValueRef::Text("new"), None),
            (
                ValueKind::Date,
                None,
                Date32,
                ValueRef::Date(i32::MAX),
                None,
            ),
            (
                ValueKind::Time,
                None,
                Time64(micros),
                ValueRef::Time(1),
                None,
            ),
            (
                ValueKind::Timestamp,
                None,
                Timestamp(micros, None),
                ValueRef::Timestamp(-1),
                None,
            ),
            (
                ValueKind::TimestampTz,
                None,
                Timestamp(micros, Some("UTC".into())),
                ValueRef::TimestampTz(i64::MIN),
                None,
            ),
            (
                ValueKind::Bytes,
                None,
                Binary,
                ValueRef::Bytes(vec![0, 255].into()),
                None,
            ),
            (
                ValueKind::Uuid,
                None,
                FixedSizeBinary(16),
                ValueRef::Uuid([7; 16]),
                Some("arrow.uuid"),
            ),
            (
                ValueKind::Json,
                None,
                Utf8,
                ValueRef::Text("{}"),
                Some("arrow.json"),
            ),
            (
                ValueKind::Other,
                None,
                Utf8,
                ValueRef::Text("[1,2)"),
                Some("arrow.opaque"),
            ),
        ];
        let declared = SourceType {
            system: "postgres".into(),
            name: "int4range".into(),
            builtin: true,
        };
        let specs: Vec<ColumnSpec> = columns
            .iter()
            .map(|(kind, size, ..)| ColumnSpec {
                name: format!("{kind:?}"),
                kind: *kind,
                size: *size,
                source_type: Some(declared.clone()),
            })
            .collect();
        let mut builder = ChangeBatchBuilder::new(&specs, &[0]);
        let values: Vec<ValueRef> = columns.iter().map(|column| column.3.clone()).collect();
        builder.push(Op::Insert, &values);
        builder.push(Op::Delete, &vec![ValueRef::Null; columns.len()]);
        let batch = builder.finish(&TableName::parse("public.t").unwrap());
        for (index, (kind, _, data_type, value, extension)) in columns.iter().enumerate() {
            let field = batch.batch.schema().field(index + 1).clone();
            assert_eq!(field.data_type(), data_type, "{kind:?}");
            assert_eq!(field.extension_type_name(), *extension, "{kind:?}");
            assert_eq!(batch.value(index, 0), *value, "{kind:?}");
            assert_eq!(batch.value(index, 1), ValueRef::Null, "{kind:?}");
        }
        assert_eq!(batch.column_specs(), specs);
        let opaque = batch.batch.schema().field(columns.len()).clone();
        let opaque = opaque.extension_type::<Opaque>();
        assert_eq!(
            (opaque.type_name(), opaque.vendor_name()),
            ("int4range", "postgres")
        );
    }
}
