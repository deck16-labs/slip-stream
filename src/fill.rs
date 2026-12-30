//! The initial fill's vocabulary, neutral between sources.

use crate::change::{ChangeBatch, ValueKind, ValueRef};
use crate::written;

/// One value of a row's key. A `Text` is the text that Postgres writes it as.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum KeyValue {
    Int(i64),
    Bool(bool),
    Text(String),
}

/// A row's key: its values in key order. Keys are never null.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RowKey(pub Vec<KeyValue>);

impl RowKey {
    /// The key of one row of the batch. `key` holds the key's columns, in key
    /// order. Panics on a null key value.
    pub fn of(batch: &ChangeBatch, key: &[usize], row: usize) -> RowKey {
        let values = key.iter().map(|&column| match batch.value(column, row) {
            ValueRef::Int(n) => KeyValue::Int(n),
            ValueRef::Bool(b) => KeyValue::Bool(b),
            value => {
                let text = written::write(&value).expect("a key value is never null");
                KeyValue::Text(text.into_owned())
            }
        });
        RowKey(values.collect())
    }

    /// The key of the batch's last row, from the batch's key metadata; `None`
    /// for an empty batch. Panics on a null key value.
    pub fn last_of(batch: &ChangeBatch) -> Option<RowKey> {
        let row = batch.num_rows().checked_sub(1)?;
        Some(RowKey::of(batch, &batch.key(), row))
    }

    /// Two keys have the same bytes exactly when the source writes them the same.
    /// The bytes of integers, booleans and texts sort as the values do.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        for value in &self.0 {
            match value {
                // With its sign bit turned, the negative ones come first.
                KeyValue::Int(n) => bytes.extend((n ^ i64::MIN).to_be_bytes()),
                KeyValue::Bool(b) => bytes.push((*b).into()),
                // `00 00` ends it, so a `00` of its own is written `00 FF`.
                KeyValue::Text(text) => {
                    for &byte in text.as_bytes() {
                        bytes.push(byte);
                        if byte == 0 {
                            bytes.push(0xff);
                        }
                    }
                    bytes.extend([0, 0]);
                }
            }
        }
        bytes
    }

    /// `kinds` are those of the key's columns, in key order. `None` for anything that
    /// `to_bytes` does not give for such columns.
    pub fn from_bytes(bytes: &[u8], kinds: &[ValueKind]) -> Option<RowKey> {
        let mut rest = bytes;
        let int = |least: i64, greatest: i64, rest: &mut &[u8]| {
            let (head, tail) = rest.split_first_chunk()?;
            *rest = tail;
            let n = i64::from_be_bytes(*head) ^ i64::MIN;
            (least..=greatest).contains(&n).then_some(KeyValue::Int(n))
        };
        let values = kinds
            .iter()
            .map(|kind| match kind {
                ValueKind::Int16 => int(i16::MIN.into(), i16::MAX.into(), &mut rest),
                ValueKind::Int32 => int(i32::MIN.into(), i32::MAX.into(), &mut rest),
                ValueKind::Int64 => int(i64::MIN, i64::MAX, &mut rest),
                ValueKind::Boolean => {
                    let (&byte, tail) = rest.split_first()?;
                    rest = tail;
                    match byte {
                        0 => Some(KeyValue::Bool(false)),
                        1 => Some(KeyValue::Bool(true)),
                        _ => None,
                    }
                }
                _ => text_from(&mut rest).map(KeyValue::Text),
            })
            .collect::<Option<Vec<_>>>()?;
        rest.is_empty().then_some(RowKey(values))
    }

    /// A JSON object with one member per key column: numbers, booleans, strings.
    pub fn to_json(&self, names: &[String]) -> serde_json::Value {
        let members = names.iter().zip(&self.0).map(|(name, value)| {
            let value = match value {
                KeyValue::Int(n) => serde_json::Value::from(*n),
                KeyValue::Bool(b) => serde_json::Value::from(*b),
                KeyValue::Text(t) => serde_json::Value::from(t.as_str()),
            };
            (name.clone(), value)
        });
        serde_json::Value::Object(members.collect())
    }

    /// Reads `to_json`'s form by name, so member order does not matter
    /// (serde_json and jsonb both reorder). `None` when a name is missing, the
    /// object has other members, or a value is not an i64, a boolean, or a string.
    pub fn from_json(value: &serde_json::Value, names: &[String]) -> Option<RowKey> {
        let object = value.as_object()?;
        if object.len() != names.len() {
            return None;
        }
        let values = names
            .iter()
            .map(|name| match object.get(name)? {
                serde_json::Value::Bool(b) => Some(KeyValue::Bool(*b)),
                serde_json::Value::String(t) => Some(KeyValue::Text(t.clone())),
                serde_json::Value::Number(n) => n.as_i64().map(KeyValue::Int),
                _ => None,
            })
            .collect::<Option<Vec<_>>>()?;
        Some(RowKey(values))
    }
}

/// Takes one text of `RowKey::to_bytes` off the front of `rest`.
fn text_from(rest: &mut &[u8]) -> Option<String> {
    let mut text = Vec::new();
    loop {
        let end = rest.iter().position(|&byte| byte == 0)?;
        text.extend_from_slice(&rest[..end]);
        let after = *rest.get(end + 1)?;
        *rest = &rest[end + 2..];
        match after {
            0 => return String::from_utf8(text).ok(),
            0xff => text.push(0),
            _ => return None,
        }
    }
}

/// What a source says at the start of a fill and at each progress line,
/// already worded. `status` may be empty.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FillReport {
    pub status: String,
    pub warnings: Vec<String>,
}

/// Where a fill stands, for a progress line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FillStage {
    /// `rows_read` counts the rows of every table.
    Copying {
        rows_read: u64,
    },
    CatchingUp,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::change::{ChangeBatchBuilder, ColumnSpec, DecimalSize, Op, ValueKind};
    use crate::config::TableName;
    use serde_json::json;

    fn spec(name: &str, kind: ValueKind) -> ColumnSpec {
        ColumnSpec {
            name: name.to_string(),
            kind,
            size: None,
            source_type: None,
        }
    }

    #[test]
    fn the_last_rows_key_is_taken_in_key_order() {
        let cols = [
            spec("region", ValueKind::Text),
            spec("id", ValueKind::Int64),
            spec("note", ValueKind::Text),
        ];
        let table = TableName::parse("public.t").unwrap();
        let mut b = ChangeBatchBuilder::new(&cols, &[1, 0]);
        assert_eq!(RowKey::last_of(&b.finish(&table)), None);
        b.push(
            Op::Upsert,
            &[ValueRef::Text("eu"), ValueRef::Int(1), ValueRef::Text("a")],
        );
        b.push(
            Op::Upsert,
            &[ValueRef::Text("us"), ValueRef::Int(2), ValueRef::Text("b")],
        );
        assert_eq!(
            RowKey::last_of(&b.finish(&table)),
            Some(RowKey(vec![KeyValue::Int(2), KeyValue::Text("us".into())]))
        );
    }

    #[test]
    fn a_rows_key_is_told_from_the_columns_that_have_it() {
        let cols = [
            spec("name", ValueKind::Text),
            spec("flag", ValueKind::Boolean),
        ];
        let mut b = ChangeBatchBuilder::new(&cols, &[1, 0]);
        b.push(Op::Delete, &[ValueRef::Text("a"), ValueRef::Bool(true)]);
        b.push(Op::Insert, &[ValueRef::Text("b"), ValueRef::Bool(false)]);
        let batch = b.finish(&TableName::parse("public.t").unwrap());
        for (row, flag, name) in [(0, true, "a"), (1, false, "b")] {
            assert_eq!(
                RowKey::of(&batch, &[1, 0], row),
                RowKey(vec![KeyValue::Bool(flag), KeyValue::Text(name.into())])
            );
        }
    }

    #[test]
    fn a_key_round_trips_through_json_whatever_the_member_order() {
        let names: Vec<String> = ["id", "name", "flag"].map(String::from).to_vec();
        let key = RowKey(vec![
            KeyValue::Int(i64::MAX),
            KeyValue::Text("O'Brien \\ é".into()),
            KeyValue::Bool(true),
        ]);
        let value = key.to_json(&names);
        assert_eq!(RowKey::from_json(&value, &names), Some(key.clone()));

        let reordered = json!({"flag": true, "name": "O'Brien \\ é", "id": i64::MAX});
        assert_eq!(RowKey::from_json(&reordered, &names), Some(key));

        let one = ["id".to_string()];
        assert_eq!(RowKey::from_json(&json!({"id": 1}), &names), None);
        assert_eq!(RowKey::from_json(&json!({"id": 1, "extra": 2}), &one), None);
        assert_eq!(RowKey::from_json(&json!({"id": 1.5}), &one), None);
        assert_eq!(RowKey::from_json(&json!({"id": null}), &one), None);
        assert_eq!(RowKey::from_json(&json!([1]), &one), None);
    }

    /// The key of a row that has `values` in key columns of these kinds.
    fn key_of(columns: &[ColumnSpec], values: &[ValueRef<'_>]) -> RowKey {
        let key: Vec<usize> = (0..columns.len()).collect();
        let mut b = ChangeBatchBuilder::new(columns, &key);
        b.push(Op::Insert, values);
        let batch = b.finish(&TableName::parse("public.t").unwrap());
        RowKey::of(&batch, &key, 0)
    }

    fn texts(texts: &[&str]) -> RowKey {
        RowKey(texts.iter().map(|t| KeyValue::Text((*t).into())).collect())
    }

    #[test]
    fn a_key_of_every_kind_round_trips_through_bytes() {
        use ValueKind::*;
        let sized = |kind, precision, scale| ColumnSpec {
            size: DecimalSize::of(precision, scale),
            ..spec("k", kind)
        };
        for (column, value) in [
            (spec("k", Int16), ValueRef::Int(i16::MIN.into())),
            (spec("k", Int32), ValueRef::Int(i32::MAX.into())),
            (spec("k", Int64), ValueRef::Int(i64::MAX)),
            (spec("k", Boolean), ValueRef::Bool(false)),
            (spec("k", Text), ValueRef::Text("")),
            (spec("k", Char), ValueRef::Text("ab  ")),
            (spec("k", Enum), ValueRef::Text("red")),
            (spec("k", Uuid), ValueRef::Uuid([0; 16])),
            (spec("k", Numeric), ValueRef::Text("1.10")),
            (sized(Numeric, 10, 2), ValueRef::Decimal((-5).into(), 2)),
            (spec("k", Float32), ValueRef::Float32(-0.0)),
            (spec("k", Float64), ValueRef::Float64(f64::NAN)),
            (spec("k", Date), ValueRef::Date(i32::MIN)),
            (spec("k", Time), ValueRef::Time(0)),
            (spec("k", Timestamp), ValueRef::Timestamp(i64::MAX)),
            (spec("k", TimestampTz), ValueRef::TimestampTz(0)),
            (spec("k", Bytes), ValueRef::Bytes(vec![0, 255].into())),
            (spec("k", Json), ValueRef::Text("{}")),
            (spec("k", Other), ValueRef::Text("(1,2)")),
        ] {
            let kind = column.kind;
            let key = key_of(&[column], &[value]);
            assert_eq!(
                RowKey::from_bytes(&key.to_bytes(), &[kind]),
                Some(key),
                "{kind:?}"
            );
        }

        let columns = [spec("a", Int64), spec("b", Boolean), spec("c", Text)];
        let values = [
            ValueRef::Int(i64::MIN),
            ValueRef::Bool(true),
            ValueRef::Text("a\0é"),
        ];
        let key = key_of(&columns, &values);
        assert_eq!(
            RowKey::from_bytes(&key.to_bytes(), &[Int64, Boolean, Text]),
            Some(key)
        );
    }

    #[test]
    fn keys_have_the_same_bytes_only_when_written_the_same() {
        assert_ne!(texts(&["1.0"]).to_bytes(), texts(&["1.00"]).to_bytes());
        assert_ne!(
            texts(&["a\0", "b"]).to_bytes(),
            texts(&["a", "\0b"]).to_bytes()
        );
        assert_eq!(texts(&["a", "b"]).to_bytes(), texts(&["a", "b"]).to_bytes());
    }

    #[test]
    fn integer_keys_sort_by_value() {
        let bytes: Vec<Vec<u8>> = [i64::MIN, -1, 0, 1, i64::MAX]
            .into_iter()
            .map(|n| RowKey(vec![KeyValue::Int(n)]).to_bytes())
            .collect();
        assert!(bytes.is_sorted_by(|a, b| a < b), "{bytes:?}");
    }

    #[test]
    fn what_is_no_key_is_refused() {
        use ValueKind::*;
        let key = RowKey(vec![
            KeyValue::Int(7),
            KeyValue::Bool(true),
            KeyValue::Text("a\0é".into()),
        ]);
        let kinds = [Int64, Boolean, Text];
        let bytes = key.to_bytes();
        for end in 0..bytes.len() {
            assert_eq!(RowKey::from_bytes(&bytes[..end], &kinds), None, "{end}");
        }
        let longer = [&bytes[..], &[0]].concat();
        assert_eq!(RowKey::from_bytes(&longer, &kinds), None);

        // Too large for its column.
        for (n, kind) in [
            (i64::from(i16::MAX) + 1, Int16),
            (i64::from(i32::MIN) - 1, Int32),
        ] {
            let bytes = RowKey(vec![KeyValue::Int(n)]).to_bytes();
            assert_eq!(RowKey::from_bytes(&bytes, &[kind]), None);
        }
        assert_eq!(RowKey::from_bytes(&[2], &[Boolean]), None);
        // An escape that is none, and a text that is not UTF-8.
        assert_eq!(RowKey::from_bytes(&[0, 1, 0, 0], &[Text]), None);
        assert_eq!(RowKey::from_bytes(&[0xff, 0, 0], &[Text]), None);
    }
}
