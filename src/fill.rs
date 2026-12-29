//! The initial fill's vocabulary, neutral between sources and destinations.

use crate::change::{ChangeBatch, ValueRef};
use crate::position::Position;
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

/// Where a destination stands, as `Destination::check` finds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Opened {
    /// `done` tables are filled, in plan order; the next one resumes after
    /// `after`.
    Filling {
        done: usize,
        after: Option<RowKey>,
        /// The rows read so far, of every table.
        rows_read: u64,
        /// Of those, the rows of the table in progress: none when the next one
        /// has not begun.
        table_rows: u64,
    },
    CatchingUp {
        fill_end: Position,
        position: Option<Position>,
    },
    Current {
        position: Option<Position>,
    },
}

impl Opened {
    /// A fill that has read no row.
    pub const NOTHING_FILLED: Opened = Opened::Filling {
        done: 0,
        after: None,
        rows_read: 0,
        table_rows: 0,
    };

    /// The destination's position; `None` while filling.
    pub fn position(&self) -> Option<Position> {
        match self {
            Opened::Filling { .. } => None,
            Opened::CatchingUp { position, .. } | Opened::Current { position } => *position,
        }
    }
}

/// One read of a source table, as its models see it.
#[derive(Debug, Clone, Copy)]
pub struct FillRows<'a> {
    /// The table's index in the plan.
    pub table: usize,
    /// The key of the last row read.
    pub after: &'a RowKey,
    /// The rows read so far, of every table, with this read's.
    pub rows_read: u64,
    /// Of those, the rows of this table.
    pub table_rows: u64,
    /// Each model's index in the plan and its rows. It is empty when no model
    /// keeps any, and the read counts all the same.
    pub writes: &'a [(usize, ChangeBatch)],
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
    use crate::change::{ChangeBatchBuilder, ColumnSpec, Op, ValueKind};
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

    #[test]
    fn only_a_filling_copy_has_no_position() {
        let filling = Opened::Filling {
            done: 1,
            after: None,
            rows_read: 5,
            table_rows: 0,
        };
        assert_eq!(filling.position(), None);
        let catching_up = Opened::CatchingUp {
            fill_end: Position(0x200),
            position: Some(Position(0x150)),
        };
        assert_eq!(catching_up.position(), Some(Position(0x150)));
        let current = Opened::Current {
            position: Some(Position(0x300)),
        };
        assert_eq!(current.position(), Some(Position(0x300)));
    }
}
