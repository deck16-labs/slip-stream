//! Reducing a change batch to what the destination must write: the last
//! change per key, as text arrays ready to bind.

use std::collections::HashMap;

use crate::change::{ChangeBatch, Op, ValueRef};

type TextColumn = Vec<Option<String>>;

/// Both fields are column-major. `upserts[c][r]` holds every column of each
/// upserted row; `deletes[k][r]` holds the key columns of each deleted row, in
/// key order.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Reduced {
    pub upserts: Vec<TextColumn>,
    pub deletes: Vec<TextColumn>,
}

fn text(value: ValueRef<'_>) -> Option<String> {
    match value {
        ValueRef::Null => None,
        ValueRef::Int(v) => Some(v.to_string()),
        ValueRef::Bool(v) => Some(v.to_string()),
        ValueRef::Text(v) => Some(v.to_string()),
    }
}

/// Keeps the last change per key, ordered by the row index of that change.
pub fn reduce(batch: &ChangeBatch) -> Reduced {
    let key = batch.key();
    let width = batch.columns().len();
    let mut last: HashMap<Vec<Option<String>>, usize> = HashMap::new();
    for row in 0..batch.num_rows() {
        let k = key.iter().map(|&c| text(batch.value(c, row))).collect();
        last.insert(k, row);
    }
    let mut rows: Vec<usize> = last.into_values().collect();
    rows.sort_unstable();

    let mut reduced = Reduced {
        upserts: vec![Vec::new(); width],
        deletes: vec![Vec::new(); key.len()],
    };
    for row in rows {
        match batch.op(row) {
            Op::Upsert | Op::Insert => {
                for (c, column) in reduced.upserts.iter_mut().enumerate() {
                    column.push(text(batch.value(c, row)));
                }
            }
            Op::Delete => {
                for (column, &c) in reduced.deletes.iter_mut().zip(&key) {
                    column.push(text(batch.value(c, row)));
                }
            }
        }
    }
    reduced
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::change::{ChangeBatchBuilder, ColumnSpec, ValueKind};
    use crate::config::TableName;

    fn spec(name: &str, kind: ValueKind) -> ColumnSpec {
        ColumnSpec {
            name: name.into(),
            kind,
            source_type: None,
        }
    }

    fn table() -> TableName {
        TableName::parse("public.t").unwrap()
    }

    fn s(v: &str) -> Option<String> {
        Some(v.to_string())
    }

    #[test]
    fn only_the_last_change_per_key_is_kept() {
        let cols = [spec("id", ValueKind::Int64), spec("v", ValueKind::Text)];
        let mut b = ChangeBatchBuilder::new(&cols, &[0]);
        let up = |id, v| [ValueRef::Int(id), ValueRef::Text(v)];
        let del = |id| [ValueRef::Int(id), ValueRef::Null];
        b.push(Op::Upsert, &up(1, "a"));
        b.push(Op::Upsert, &up(2, "b"));
        b.push(Op::Delete, &del(1));
        b.push(Op::Insert, &up(3, "c"));
        b.push(Op::Upsert, &up(2, "d"));
        b.push(Op::Delete, &del(4));
        let r = reduce(&b.finish(&table()));
        assert_eq!(r.upserts, [vec![s("3"), s("2")], vec![s("c"), s("d")]]);
        assert_eq!(r.deletes, [vec![s("1"), s("4")]]);
    }

    #[test]
    fn values_become_their_text() {
        let cols = [
            spec("i", ValueKind::Int64),
            spec("b", ValueKind::Boolean),
            spec("t", ValueKind::Text),
            spec("n", ValueKind::Text),
        ];
        let mut b = ChangeBatchBuilder::new(&cols, &[0]);
        b.push(
            Op::Upsert,
            &[
                ValueRef::Int(-5),
                ValueRef::Bool(false),
                ValueRef::Text("x\n'\"\\é"),
                ValueRef::Null,
            ],
        );
        let r = reduce(&b.finish(&table()));
        assert_eq!(
            r.upserts,
            [
                vec![s("-5")],
                vec![s("false")],
                vec![s("x\n'\"\\é")],
                vec![None]
            ]
        );
        assert_eq!(r.deletes, [Vec::<Option<String>>::new()]);
    }

    #[test]
    fn a_compound_key_collapses_on_all_its_columns() {
        let cols = [spec("a", ValueKind::Int32), spec("b", ValueKind::Text)];
        let mut b = ChangeBatchBuilder::new(&cols, &[1, 0]);
        let row = |a, t| [ValueRef::Int(a), ValueRef::Text(t)];
        b.push(Op::Upsert, &row(1, "x"));
        b.push(Op::Upsert, &row(1, "y"));
        b.push(Op::Delete, &row(1, "x"));
        b.push(Op::Upsert, &row(2, "x"));
        let r = reduce(&b.finish(&table()));
        assert_eq!(r.upserts, [vec![s("1"), s("2")], vec![s("y"), s("x")]]);
        // deletes are in key order: b then a
        assert_eq!(r.deletes, [vec![s("x")], vec![s("1")]]);
    }
}
