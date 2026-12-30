//! The rows of a source's changes, made complete before a model has them.

use std::fmt;

use crate::change::{ChangeBatch, SourceChanges};
use crate::config::TableName;
use crate::start_over::StartsOver;

/// R2: a change leaves a value out, and the state has no such row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowUnknown {
    pub table: TableName,
    /// Where, as the source shows it.
    pub at: String,
}

impl fmt::Display for RowUnknown {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}: a change in the transaction at {} leaves out a value that did not change, and the state has no such row. So the state does not match the source, for example because the publication left out the table's inserts for a while. See that it sends every change of the table, then start over.",
            self.table, self.at
        )
    }
}

impl std::error::Error for RowUnknown {}

impl StartsOver for RowUnknown {
    fn starts_over(&self) -> bool {
        true
    }
}

/// The batch of `changes`, once it has every value. The models get their rows from here
/// alone, because an omitted value looks like a NULL in the batch. The state has no rows
/// yet that one could be taken from, so any is refused. `at` is asked only for the error.
pub(super) fn complete(
    changes: SourceChanges,
    at: impl FnOnce() -> String,
) -> Result<ChangeBatch, RowUnknown> {
    let SourceChanges { batch, omitted } = changes;
    if omitted.is_empty() {
        return Ok(batch);
    }
    Err(RowUnknown {
        table: batch.table,
        at: at(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::change::{ChangeBatchBuilder, ColumnSpec, Op, ValueKind, ValueRef};

    /// Two rows of `public.orders (id, n)`, the second with this `n`.
    fn changes(n: ValueRef, omitted: Vec<(usize, usize)>) -> SourceChanges {
        let column = |name: &str| ColumnSpec {
            name: name.to_string(),
            kind: ValueKind::Int64,
            size: None,
            source_type: None,
        };
        let mut batch = ChangeBatchBuilder::new(&[column("id"), column("n")], &[0]);
        batch.push(Op::Insert, &[ValueRef::Int(1), ValueRef::Int(10)]);
        batch.push(Op::Upsert, &[ValueRef::Int(2), n]);
        SourceChanges {
            batch: batch.finish(&TableName::parse("public.orders").unwrap()),
            omitted,
        }
    }

    #[test]
    fn only_a_batch_with_every_value_is_let_through() {
        // a real NULL is a value
        for n in [ValueRef::Int(20), ValueRef::Null] {
            let at = || panic!("only the error asks where it is");
            let batch = complete(changes(n.clone(), Vec::new()), at).unwrap();
            assert_eq!(batch.num_rows(), 2);
            assert_eq!(batch.value(1, 1), n);
        }
        let left_out = changes(ValueRef::Null, vec![(1, 1)]);
        let error = complete(left_out, || "0/16B3748".to_string()).unwrap_err();
        assert_eq!(
            error,
            RowUnknown {
                table: TableName::parse("public.orders").unwrap(),
                at: "0/16B3748".to_string(),
            }
        );
    }

    #[test]
    fn r2_for_an_unknown_row_reads_as_specified() {
        let error = RowUnknown {
            table: TableName::parse("public.orders").unwrap(),
            at: "0/16B3748".to_string(),
        };
        assert!(error.starts_over());
        assert_eq!(
            error.to_string(),
            "public.orders: a change in the transaction at 0/16B3748 leaves out a value that did not change, and the state has no such row. So the state does not match the source, for example because the publication left out the table's inserts for a while. See that it sends every change of the table, then start over."
        );
    }
}
