//! A table's rows as bytes, as the state file's mirrors hold them.
//!
//! A row is one bit for each column, set for NULL, the first column in the lowest bit
//! of the first byte. Then each value that is not NULL, little-endian: integers in 2,
//! 4, or 8 bytes, a boolean in 1, floats by their bits, a decimal in 16 or 32 bytes by
//! its Arrow type, a date in 4, times and timestamps in 8, a uuid in 16. Texts and
//! bytes have their length in 4 bytes before them.

use arrow_buffer::i256;
use arrow_schema::DataType;

use crate::change::{ColumnSpec, ValueRef, data_type};

/// How the rows of a table with these columns are written as bytes.
pub struct RowForm {
    /// The Arrow type of each column, which says how its values are written.
    types: Vec<DataType>,
}

impl RowForm {
    pub fn new(columns: &[ColumnSpec]) -> RowForm {
        let types = columns.iter().map(|c| data_type(c.kind, c.size));
        RowForm {
            types: types.collect(),
        }
    }

    /// One value for each column. Panics when a value does not fit its column. The list has
    /// no room to spare, because many rows wait in memory and are counted by their length.
    /// To make it as long as the row from the start is also the quickest.
    pub fn write(&self, values: &[ValueRef<'_>]) -> Vec<u8> {
        assert_eq!(values.len(), self.types.len(), "one value per column");
        let nulls = self.types.len().div_ceil(8);
        let lengths = self.types.iter().zip(values);
        let length: usize = lengths.map(|(of, value)| length(of, value)).sum();
        let mut row = Vec::with_capacity(nulls + length);
        row.resize(nulls, 0);
        for (column, (data_type, value)) in self.types.iter().zip(values).enumerate() {
            match value {
                ValueRef::Null => row[column / 8] |= 1 << (column % 8),
                value => write_value(data_type, value, &mut row),
            }
        }
        row
    }

    /// `None` for anything that `write` does not give.
    pub fn read<'a>(&self, row: &'a [u8]) -> Option<Vec<ValueRef<'a>>> {
        let columns = self.types.len();
        let (nulls, mut rest) = row.split_at_checked(columns.div_ceil(8))?;
        // The last byte may have bits that stand for no column.
        if !columns.is_multiple_of(8) && nulls.last()? >> (columns % 8) != 0 {
            return None;
        }
        let values = self
            .types
            .iter()
            .enumerate()
            .map(
                |(column, data_type)| match nulls[column / 8] >> (column % 8) & 1 {
                    0 => read_value(data_type, &mut rest),
                    _ => Some(ValueRef::Null),
                },
            )
            .collect::<Option<Vec<_>>>()?;
        rest.is_empty().then_some(values)
    }
}

/// How many bytes `write_value` appends for a value, and none for NULL.
fn length(data_type: &DataType, value: &ValueRef<'_>) -> usize {
    match (value, data_type) {
        (ValueRef::Null, _) => 0,
        (ValueRef::Text(text), _) => size_of::<u32>() + text.len(),
        (ValueRef::Bytes(bytes), _) => size_of::<u32>() + bytes.len(),
        (_, DataType::Boolean) => 1,
        (_, DataType::FixedSizeBinary(16)) => 16,
        (_, other) => other.primitive_width().unwrap_or(0),
    }
}

/// Appends a value that is not NULL.
fn write_value(data_type: &DataType, value: &ValueRef<'_>, row: &mut Vec<u8>) {
    // a panic's text reaches the log, and values are customer data
    fn int<T: TryFrom<i64>>(value: i64) -> T {
        T::try_from(value).unwrap_or_else(|_| panic!("an integer is out of range for its column"))
    }
    fn with_length(bytes: &[u8], row: &mut Vec<u8>) {
        let length = u32::try_from(bytes.len()).expect("Arrow holds no longer value");
        row.extend(length.to_le_bytes());
        row.extend_from_slice(bytes);
    }
    match (data_type, value) {
        (DataType::Int16, ValueRef::Int(v)) => row.extend(int::<i16>(*v).to_le_bytes()),
        (DataType::Int32, ValueRef::Int(v)) => row.extend(int::<i32>(*v).to_le_bytes()),
        (DataType::Int64, ValueRef::Int(v)) => row.extend(v.to_le_bytes()),
        (DataType::Boolean, ValueRef::Bool(v)) => row.push((*v).into()),
        (DataType::Float32, ValueRef::Float32(v)) => row.extend(v.to_le_bytes()),
        (DataType::Float64, ValueRef::Float64(v)) => row.extend(v.to_le_bytes()),
        (DataType::Decimal128(..), ValueRef::Decimal(digits, _)) => {
            let digits = digits.to_i128().expect("a decimal fits its column");
            row.extend(digits.to_le_bytes());
        }
        (DataType::Decimal256(..), ValueRef::Decimal(digits, _)) => {
            row.extend(digits.to_le_bytes());
        }
        (DataType::Utf8, ValueRef::Text(v)) => with_length(v.as_bytes(), row),
        (DataType::Binary, ValueRef::Bytes(v)) => with_length(v, row),
        (DataType::FixedSizeBinary(16), ValueRef::Uuid(v)) => row.extend(v),
        (DataType::Date32, ValueRef::Date(v)) => row.extend(v.to_le_bytes()),
        (DataType::Time64(_), ValueRef::Time(v))
        | (DataType::Timestamp(_, None), ValueRef::Timestamp(v))
        | (DataType::Timestamp(_, Some(_)), ValueRef::TimestampTz(v)) => {
            row.extend(v.to_le_bytes());
        }
        _ => panic!("a value does not match its column's kind"),
    }
}

/// Takes one value that is not NULL off the front of `rest`.
fn read_value<'a>(data_type: &DataType, rest: &mut &'a [u8]) -> Option<ValueRef<'a>> {
    fn array<const N: usize>(rest: &mut &[u8]) -> Option<[u8; N]> {
        let (head, tail) = rest.split_first_chunk()?;
        *rest = tail;
        Some(*head)
    }
    fn with_length<'a>(rest: &mut &'a [u8]) -> Option<&'a [u8]> {
        let length = usize::try_from(u32::from_le_bytes(array(rest)?)).ok()?;
        let (bytes, tail) = rest.split_at_checked(length)?;
        *rest = tail;
        Some(bytes)
    }
    Some(match data_type {
        DataType::Int16 => ValueRef::Int(i16::from_le_bytes(array(rest)?).into()),
        DataType::Int32 => ValueRef::Int(i32::from_le_bytes(array(rest)?).into()),
        DataType::Int64 => ValueRef::Int(i64::from_le_bytes(array(rest)?)),
        DataType::Boolean => match array(rest)? {
            [0] => ValueRef::Bool(false),
            [1] => ValueRef::Bool(true),
            _ => return None,
        },
        DataType::Float32 => ValueRef::Float32(f32::from_le_bytes(array(rest)?)),
        DataType::Float64 => ValueRef::Float64(f64::from_le_bytes(array(rest)?)),
        DataType::Decimal128(_, scale) => ValueRef::Decimal(
            i256::from_i128(i128::from_le_bytes(array(rest)?)),
            scale.unsigned_abs(),
        ),
        DataType::Decimal256(_, scale) => {
            ValueRef::Decimal(i256::from_le_bytes(array(rest)?), scale.unsigned_abs())
        }
        DataType::Utf8 => ValueRef::Text(std::str::from_utf8(with_length(rest)?).ok()?),
        DataType::Binary => ValueRef::Bytes(with_length(rest)?.into()),
        DataType::FixedSizeBinary(16) => ValueRef::Uuid(array(rest)?),
        DataType::Date32 => ValueRef::Date(i32::from_le_bytes(array(rest)?)),
        DataType::Time64(_) => ValueRef::Time(i64::from_le_bytes(array(rest)?)),
        DataType::Timestamp(_, None) => ValueRef::Timestamp(i64::from_le_bytes(array(rest)?)),
        DataType::Timestamp(_, Some(_)) => ValueRef::TimestampTz(i64::from_le_bytes(array(rest)?)),
        other => unreachable!("no column has the type {other}"),
    })
}

#[cfg(test)]
mod tests {
    use arrow_buffer::i256;

    use super::*;
    use crate::change::{DecimalSize, ValueKind};

    fn spec(kind: ValueKind, size: Option<DecimalSize>) -> ColumnSpec {
        ColumnSpec {
            name: "c".to_string(),
            kind,
            size,
            source_type: None,
        }
    }

    /// Floats by their bits, so that `NaN` equals itself and `-0.0` differs from `0.0`.
    fn exact(values: &[ValueRef<'_>]) -> Vec<String> {
        values
            .iter()
            .map(|value| match value {
                ValueRef::Float32(f) => format!("f32 {:08x}", f.to_bits()),
                ValueRef::Float64(f) => format!("f64 {:016x}", f.to_bits()),
                other => format!("{other:?}"),
            })
            .collect()
    }

    fn assert_comes_back(columns: &[ColumnSpec], values: &[ValueRef<'_>]) {
        let form = RowForm::new(columns);
        let row = form.write(values);
        // Millions of them wait for a save, counted by their length.
        assert_eq!(row.capacity(), row.len(), "{columns:?}");
        let read = form.read(&row).expect("what was written is a row");
        // not `assert_eq!`: a text of 5 MB would fill the screen
        assert!(exact(&read) == exact(values), "{columns:?}");
    }

    /// `10^digits - 1`.
    fn nines(digits: usize) -> i256 {
        i256::from_string(&"9".repeat(digits)).unwrap()
    }

    #[test]
    fn every_kind_of_value_comes_back() {
        use ValueKind::*;
        use ValueRef as V;
        let long = "é".repeat(5 * 1024 * 1024 / 2);
        let ints = |least: i64, greatest: i64| vec![V::Int(least), V::Int(greatest)];
        let texts = || vec![V::Text(""), V::Text("a\0é"), V::Text(&long)];
        let decimals = |digits, scale| {
            vec![
                V::Decimal(-nines(digits), scale),
                V::Decimal(nines(digits), scale),
            ]
        };
        let kinds: Vec<(ValueKind, Option<DecimalSize>, Vec<ValueRef<'_>>)> = vec![
            (Int16, None, ints(i16::MIN.into(), i16::MAX.into())),
            (Int32, None, ints(i32::MIN.into(), i32::MAX.into())),
            (Int64, None, ints(i64::MIN, i64::MAX)),
            (Boolean, None, vec![V::Bool(false), V::Bool(true)]),
            (Text, None, texts()),
            (Char, None, vec![V::Text("ab  ")]),
            (Enum, None, vec![V::Text("red")]),
            (Uuid, None, vec![V::Uuid([0; 16]), V::Uuid([255; 16])]),
            (Numeric, None, vec![V::Text("-1.10"), V::Text("NaN")]),
            (Numeric, DecimalSize::of(38, 10), decimals(38, 10)),
            (Numeric, DecimalSize::of(76, 76), decimals(76, 76)),
            (
                Float32,
                None,
                [
                    f32::MIN,
                    f32::MAX,
                    -0.0,
                    f32::NAN,
                    f32::INFINITY,
                    f32::NEG_INFINITY,
                ]
                .map(V::Float32)
                .to_vec(),
            ),
            (
                Float64,
                None,
                [
                    f64::MIN,
                    f64::MAX,
                    -0.0,
                    f64::NAN,
                    f64::INFINITY,
                    f64::NEG_INFINITY,
                ]
                .map(V::Float64)
                .to_vec(),
            ),
            (Date, None, vec![V::Date(i32::MIN), V::Date(i32::MAX)]),
            (Time, None, vec![V::Time(0), V::Time(86_400_000_000)]),
            (
                Timestamp,
                None,
                vec![V::Timestamp(i64::MIN), V::Timestamp(i64::MAX)],
            ),
            (
                TimestampTz,
                None,
                vec![V::TimestampTz(i64::MIN), V::TimestampTz(i64::MAX)],
            ),
            (
                Bytes,
                None,
                vec![V::Bytes(Vec::new().into()), V::Bytes(vec![0, 255].into())],
            ),
            (Json, None, vec![V::Text("{\"a\": 1}")]),
            (Other, None, vec![V::Text("(1,2)")]),
        ];

        for (kind, size, values) in &kinds {
            let columns = [spec(*kind, *size)];
            for value in values.iter().chain([&V::Null]) {
                assert_comes_back(&columns, std::slice::from_ref(value));
            }
        }
        // All side by side, so that each ends where the next begins.
        let columns: Vec<ColumnSpec> = kinds.iter().map(|(k, s, _)| spec(*k, *s)).collect();
        for pick in [0, 1] {
            let values: Vec<ValueRef<'_>> = kinds
                .iter()
                .map(|(_, _, values)| values[pick.min(values.len() - 1)].clone())
                .collect();
            assert_comes_back(&columns, &values);
        }
        assert_comes_back(
            &[spec(Text, None), spec(Text, None), spec(Text, None)],
            &[V::Text(""), V::Null, V::Text("")],
        );
    }

    #[test]
    fn more_than_eight_columns_keep_their_nulls() {
        let columns = vec![spec(ValueKind::Int32, None); 19];
        for null in 0..columns.len() {
            let values: Vec<ValueRef<'_>> = (0..columns.len())
                .map(|column| match column == null {
                    true => ValueRef::Null,
                    false => ValueRef::Int(column as i64),
                })
                .collect();
            assert_comes_back(&columns, &values);
        }
        assert_comes_back(&columns, &vec![ValueRef::Null; columns.len()]);

        // The first column is in the lowest bit of the first byte.
        let mut values = vec![ValueRef::Null; 9];
        values[0] = ValueRef::Int(1);
        let form = RowForm::new(&columns[..9]);
        assert_eq!(form.write(&values), [0b1111_1110, 1, 1, 0, 0, 0]);
    }

    #[test]
    fn what_is_no_row_is_refused() {
        use ValueKind::*;
        let columns: Vec<ColumnSpec> = [Int64, Boolean, Text, Bytes]
            .map(|kind| spec(kind, None))
            .to_vec();
        let form = RowForm::new(&columns);
        let row = form.write(&[
            ValueRef::Int(7),
            ValueRef::Bool(true),
            ValueRef::Text("aé"),
            ValueRef::Bytes(vec![1, 2].into()),
        ]);
        for end in 0..row.len() {
            assert_eq!(form.read(&row[..end]), None, "{end}");
        }
        assert_eq!(form.read(&[&row[..], &[0]].concat()), None);

        let with = |at: usize, byte: u8| {
            let mut row = row.clone();
            row[at] = byte;
            row
        };
        // A NULL bit past the last column, and a boolean that is neither.
        assert_eq!(form.read(&with(0, 0b1_0000)), None);
        assert_eq!(form.read(&with(9, 2)), None);
        // The first byte of the text.
        assert_eq!(form.read(&with(14, 0xff)), None);
    }

    #[test]
    #[should_panic(expected = "a value does not match its column's kind")]
    fn a_value_of_the_wrong_kind_panics_without_it() {
        RowForm::new(&[spec(ValueKind::Int16, None)]).write(&[ValueRef::Text("secret")]);
    }

    #[test]
    #[should_panic(expected = "an integer is out of range for its column")]
    fn an_integer_too_large_for_its_column_panics_without_it() {
        RowForm::new(&[spec(ValueKind::Int16, None)]).write(&[ValueRef::Int(1 << 40)]);
    }
}
