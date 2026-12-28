//! The Arrow change batch: how changes travel inside the engine. Columns are
//! an operation column followed by the table's columns in table order. Key
//! columns carry their place in key order as field metadata.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::builder::{
    ArrayBuilder, BooleanBuilder, Int16Builder, Int32Builder, Int64Builder, StringBuilder,
    UInt8Builder,
};
use arrow_array::cast::AsArray;
use arrow_array::types::{Int16Type, Int32Type, Int64Type, UInt8Type};
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema};

use crate::config::TableName;

pub const OP_COLUMN: &str = "_slip_stream_op";
pub const KEY_METADATA: &str = "slip_stream.key";
/// A column's declared type in its source, as field metadata. Only a
/// destination that understands the `system` reads it.
pub const SOURCE_SYSTEM_METADATA: &str = "slip_stream.source_system";
pub const SOURCE_TYPE_METADATA: &str = "slip_stream.source_type";
pub const SOURCE_BUILTIN_METADATA: &str = "slip_stream.source_builtin";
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueKind {
    Int16,
    Int32,
    Int64,
    Boolean,
    Text,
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
    pub source_type: Option<SourceType>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ValueRef<'a> {
    Null,
    Int(i64),
    Bool(bool),
    Text(&'a str),
}

enum ColumnBuilder {
    Int16(Int16Builder),
    Int32(Int32Builder),
    Int64(Int64Builder),
    Boolean(BooleanBuilder),
    Text(StringBuilder),
}

impl ColumnBuilder {
    fn new(kind: ValueKind) -> Self {
        match kind {
            ValueKind::Int16 => Self::Int16(Int16Builder::new()),
            ValueKind::Int32 => Self::Int32(Int32Builder::new()),
            ValueKind::Int64 => Self::Int64(Int64Builder::new()),
            ValueKind::Boolean => Self::Boolean(BooleanBuilder::new()),
            ValueKind::Text => Self::Text(StringBuilder::new()),
        }
    }

    fn push(&mut self, value: ValueRef<'_>) {
        fn int<T: TryFrom<i64>>(v: i64) -> T {
            T::try_from(v).unwrap_or_else(|_| panic!("integer {v} out of range for its column"))
        }
        match (self, value) {
            (Self::Int16(b), ValueRef::Null) => b.append_null(),
            (Self::Int32(b), ValueRef::Null) => b.append_null(),
            (Self::Int64(b), ValueRef::Null) => b.append_null(),
            (Self::Boolean(b), ValueRef::Null) => b.append_null(),
            (Self::Text(b), ValueRef::Null) => b.append_null(),
            (Self::Int16(b), ValueRef::Int(v)) => b.append_value(int(v)),
            (Self::Int32(b), ValueRef::Int(v)) => b.append_value(int(v)),
            (Self::Int64(b), ValueRef::Int(v)) => b.append_value(v),
            (Self::Boolean(b), ValueRef::Bool(v)) => b.append_value(v),
            (Self::Text(b), ValueRef::Text(v)) => b.append_value(v),
            // a panic's text reaches the log, and values are customer data
            _ => panic!("a value does not match its column's kind"),
        }
    }

    fn finish(&mut self) -> ArrayRef {
        match self {
            Self::Int16(b) => Arc::new(b.finish()),
            Self::Int32(b) => Arc::new(b.finish()),
            Self::Int64(b) => Arc::new(b.finish()),
            Self::Boolean(b) => Arc::new(b.finish()),
            Self::Text(b) => Arc::new(b.finish()),
        }
    }
}

pub struct ChangeBatchBuilder {
    schema: Arc<Schema>,
    ops: UInt8Builder,
    columns: Vec<ColumnBuilder>,
}

/// The Arrow type a kind's values have in a batch.
pub(crate) fn data_type(kind: ValueKind) -> DataType {
    match kind {
        ValueKind::Int16 => DataType::Int16,
        ValueKind::Int32 => DataType::Int32,
        ValueKind::Int64 => DataType::Int64,
        ValueKind::Boolean => DataType::Boolean,
        ValueKind::Text => DataType::Utf8,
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
        let field = Field::new(&column.name, data_type(column.kind), true);
        fields.push(field.with_metadata(metadata));
    }
    Schema::new(fields)
}

impl ChangeBatchBuilder {
    /// `key` holds column indices in key order.
    pub fn new(columns: &[ColumnSpec], key: &[usize]) -> Self {
        ChangeBatchBuilder {
            schema: Arc::new(schema(columns, key)),
            ops: UInt8Builder::new(),
            columns: columns.iter().map(|c| ColumnBuilder::new(c.kind)).collect(),
        }
    }

    /// One value per column. Panics when a value does not fit its column.
    pub fn push(&mut self, op: Op, values: &[ValueRef<'_>]) {
        assert_eq!(values.len(), self.columns.len(), "one value per column");
        self.ops.append_value(op as u8);
        for (column, value) in self.columns.iter_mut().zip(values) {
            column.push(*value);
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
                    DataType::Utf8 => ValueKind::Text,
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
                    source_type,
                }
            })
            .collect()
    }

    /// `column` indexes the table's columns.
    pub fn value(&self, column: usize, row: usize) -> ValueRef<'_> {
        let array = self.batch.column(column + 1);
        if array.is_null(row) {
            return ValueRef::Null;
        }
        match array.data_type() {
            DataType::Int16 => ValueRef::Int(array.as_primitive::<Int16Type>().value(row).into()),
            DataType::Int32 => ValueRef::Int(array.as_primitive::<Int32Type>().value(row).into()),
            DataType::Int64 => ValueRef::Int(array.as_primitive::<Int64Type>().value(row)),
            DataType::Boolean => ValueRef::Bool(array.as_boolean().value(row)),
            DataType::Utf8 => ValueRef::Text(array.as_string::<i32>().value(row)),
            other => panic!("unsupported column type {other}"),
        }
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
        b.push(Op::Insert, &[ValueRef::Null; 4]);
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
                source_type: None,
            },
            ColumnSpec {
                name: "amount".into(),
                kind: ValueKind::Text,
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
}
