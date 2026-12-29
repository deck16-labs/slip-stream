//! The models at work: what each writes for a batch of its table's rows, and
//! the rows it could not compute.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use crate::change::ChangeBatch;
use crate::config::TableName;
use crate::fill::RowKey;
use crate::model::{Evaluator, Failure, FailureKind, Place, Plan};
use crate::start_over::StartsOver;

/// Where a run met a row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RowAt {
    /// In the source transaction that ends here, as the source shows it.
    Commit(String),
    Filling,
}

/// A model could not compute a row of its table. It holds no value of the row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelError {
    pub model: String,
    pub table: TableName,
    pub failure: Failure,
    pub at: RowAt,
}

impl fmt::Display for ModelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "model {} cannot compute ", self.model)?;
        match &self.failure.place {
            Place::Where => write!(f, "its WHERE")?,
            Place::Column(name) => write!(f, "`{name}`")?,
        }
        let kind = match self.failure.kind {
            FailureKind::DivisionByZero => "division by zero",
            FailureKind::OutOfRange => "a value out of its type's range",
            FailureKind::Other => "a value it cannot compute",
        };
        write!(f, " for a row of {}: {kind}, ", self.table)?;
        match &self.at {
            RowAt::Commit(end) => write!(f, "in the transaction that ends at {end}")?,
            RowAt::Filling => write!(f, "while copying the table")?,
        }
        write!(
            f,
            ". A restart meets the same row again. Make the model guard against it, for example with a / nullif(b, 0), or fix the row on the source. Then start over."
        )
    }
}

impl std::error::Error for ModelError {}

impl StartsOver for ModelError {
    fn starts_over(&self) -> bool {
        true
    }
}

/// A plan's models, and the rows of the open transaction they could not
/// compute.
pub(super) struct Models {
    plan: Arc<Plan>,
    /// One for each of the plan's models.
    evaluators: Vec<Evaluator>,
    /// For each model, the keys of its table whose last change in the
    /// transaction failed. Nobody could read a version that a later change in
    /// the same transaction replaced, so only the last one counts.
    held: Vec<HashMap<RowKey, Held>>,
    /// How many failures have been held so far.
    failures: u64,
}

struct Held {
    /// Its place among the failures, to tell the first.
    nth: u64,
    failure: Failure,
}

impl Models {
    pub fn new(plan: Arc<Plan>) -> Models {
        let evaluators = plan.models.iter().enumerate();
        let evaluators = evaluators
            .map(|(index, model)| Evaluator::new(model, &plan.tables[plan.table_of(index)]))
            .collect();
        Models {
            evaluators,
            held: plan.models.iter().map(|_| HashMap::new()).collect(),
            failures: 0,
            plan,
        }
    }

    /// What each model that reads the batch's table writes for it, without the
    /// models that write nothing. A row that cannot be computed is held until
    /// the commit.
    pub fn changes(&mut self, batch: &ChangeBatch) -> Vec<(usize, ChangeBatch)> {
        let table = self.table(&batch.table);
        let mut writes = Vec::new();
        for model in self.plan.models_of(table) {
            let applied = self.evaluators[model].apply(batch);
            self.hold(model, table, batch, applied.failures);
            if applied.writes.num_rows() > 0 {
                writes.push((model, applied.writes));
            }
        }
        writes
    }

    /// Goes through a model's batch in order: each row clears what is held for
    /// its key, and a row in `failures`, which has them in order, is held.
    fn hold(
        &mut self,
        model: usize,
        table: usize,
        batch: &ChangeBatch,
        failures: Vec<(usize, Failure)>,
    ) {
        let key = &self.plan.tables[table].key;
        let held = &mut self.held[model];
        let mut failures = failures.into_iter().peekable();
        for row in 0..batch.num_rows() {
            let failure = failures.next_if(|(failed, _)| *failed == row);
            // The common case: there is nothing to clear, so its key is not read.
            if failure.is_none() && held.is_empty() {
                continue;
            }
            let key = RowKey::of(batch, key, row);
            match failure {
                Some((_, failure)) => {
                    self.failures += 1;
                    let nth = self.failures;
                    held.insert(key, Held { nth, failure });
                }
                None => {
                    held.remove(&key);
                }
            }
        }
    }

    /// The models that read `table`, which was emptied, and with it what is held
    /// of its rows.
    pub fn truncate(&mut self, table: &TableName) -> Vec<usize> {
        let models = self.plan.models_of(self.table(table));
        for &model in &models {
            self.held[model].clear();
        }
        models
    }

    /// The transaction ends where `end` says, which is asked only for the error. That is
    /// the first failure that is still held.
    pub fn commit(&self, end: impl FnOnce() -> String) -> Result<(), ModelError> {
        let held = self.held.iter().enumerate();
        let held = held.flat_map(|(model, rows)| rows.values().map(move |held| (model, held)));
        match held.min_by_key(|(_, held)| held.nth) {
            Some((model, held)) => {
                Err(self.error(model, held.failure.clone(), RowAt::Commit(end())))
            }
            None => Ok(()),
        }
    }

    /// `changes` for a read of the fill. There a failure counts at once: the row
    /// is committed on the source.
    pub fn fill(
        &self,
        table: usize,
        batch: &ChangeBatch,
    ) -> Result<Vec<(usize, ChangeBatch)>, ModelError> {
        let mut writes = Vec::new();
        for model in self.plan.models_of(table) {
            let applied = self.evaluators[model].apply(batch);
            if let Some((_, failure)) = applied.failures.into_iter().next() {
                return Err(self.error(model, failure, RowAt::Filling));
            }
            if applied.writes.num_rows() > 0 {
                writes.push((model, applied.writes));
            }
        }
        Ok(writes)
    }

    fn table(&self, name: &TableName) -> usize {
        let mut tables = self.plan.tables.iter();
        tables
            .position(|shape| shape.table == *name)
            .expect("a source sends changes to the plan's tables only")
    }

    fn error(&self, model: usize, failure: Failure, at: RowAt) -> ModelError {
        let model = &self.plan.models[model];
        ModelError {
            model: model.name.clone(),
            table: model.table.clone(),
            failure,
            at,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::change::{ChangeBatchBuilder, ColumnSpec, Op, ValueKind, ValueRef};
    use crate::model::plan_over;
    use crate::source::TableShape;
    use Op::{Delete, Insert, Upsert};

    /// `t (id bigint, n integer)`, whose key is `id`, or `n` and `id`.
    fn shape(key: &[usize]) -> TableShape {
        let column = |name: &str, kind| ColumnSpec {
            name: name.into(),
            kind,
            size: None,
            source_type: None,
        };
        TableShape {
            table: TableName::parse("t").unwrap(),
            columns: vec![
                column("id", ValueKind::Int64),
                column("n", ValueKind::Int32),
            ],
            key: key.to_vec(),
        }
    }

    const TENTH: (&str, &str) = ("m", "select id, 10 / n as x from t");

    fn models(models: &[(&str, &str)]) -> Models {
        Models::new(plan_over(vec![shape(&[0])], models))
    }

    /// Changes to `t`, each an operation, an `id`, and an `n`.
    fn batch(rows: &[(Op, i64, i64)]) -> ChangeBatch {
        rows_of(&shape(&[0]), rows)
    }

    fn rows_of(shape: &TableShape, rows: &[(Op, i64, i64)]) -> ChangeBatch {
        let mut builder = ChangeBatchBuilder::new(&shape.columns, &shape.key);
        for &(op, id, n) in rows {
            let n = match op {
                Delete if shape.key == [0] => ValueRef::Null,
                _ => ValueRef::Int(n),
            };
            builder.push(op, &[ValueRef::Int(id), n]);
        }
        builder.finish(&shape.table)
    }

    /// Each model's writes, as `upsert 1 2` or `delete 1`.
    fn show(writes: &[(usize, ChangeBatch)]) -> Vec<(usize, Vec<String>)> {
        let row = |batch: &ChangeBatch, row| {
            let (op, columns) = match batch.op(row) {
                Upsert | Insert => ("upsert", (0..batch.columns().len()).collect()),
                Delete => ("delete", batch.key()),
            };
            columns
                .iter()
                .fold(op.to_string(), |text, &c| match batch.value(c, row) {
                    ValueRef::Int(value) => format!("{text} {value}"),
                    other => format!("{text} {other:?}"),
                })
        };
        let rows = |batch: &ChangeBatch| (0..batch.num_rows()).map(|r| row(batch, r)).collect();
        writes
            .iter()
            .map(|(model, batch)| (*model, rows(batch)))
            .collect()
    }

    /// The writes of the one model there is.
    fn wrote(models: &mut Models, rows: &[(Op, i64, i64)]) -> Vec<String> {
        let mut writes = show(&models.changes(&batch(rows)));
        assert!(writes.len() <= 1, "{writes:?}");
        writes.pop().map(|(_, rows)| rows).unwrap_or_default()
    }

    /// Where the transactions of these tests end.
    fn end() -> String {
        "0/16B3748".to_string()
    }

    #[test]
    fn a_failure_is_reported_only_at_the_commit() {
        let mut models = models(&[TENTH]);
        assert_eq!(
            wrote(&mut models, &[(Insert, 1, 5), (Insert, 2, 0)]),
            ["upsert 1 2"]
        );
        assert_eq!(wrote(&mut models, &[(Upsert, 3, 10)]), ["upsert 3 1"]);
        let error = models.commit(end).unwrap_err();
        assert_eq!(
            error,
            ModelError {
                model: "m".into(),
                table: TableName::parse("t").unwrap(),
                failure: Failure {
                    place: Place::Column("x".into()),
                    kind: FailureKind::DivisionByZero,
                },
                at: RowAt::Commit(end()),
            }
        );
        assert_eq!(
            error.to_string(),
            "model m cannot compute `x` for a row of public.t: division by zero, in the transaction that ends at 0/16B3748. A restart meets the same row again. Make the model guard against it, for example with a / nullif(b, 0), or fix the row on the source. Then start over."
        );
        assert!(error.starts_over());
    }

    #[test]
    fn a_later_change_to_the_key_clears_it() {
        // In a batch of its own, and in the one that failed.
        for (fix, written) in [
            (vec![(Upsert, 1, 5)], vec!["upsert 1 2"]),
            (vec![(Delete, 1, 0)], vec!["delete 1"]),
            // An update that moves the key away.
            (
                vec![(Delete, 1, 0), (Insert, 2, 5)],
                vec!["delete 1", "upsert 2 2"],
            ),
        ] {
            let mut models = models(&[TENTH]);
            assert_eq!(wrote(&mut models, &[(Insert, 1, 0)]), Vec::<String>::new());
            assert_eq!(wrote(&mut models, &fix), written);
            assert_eq!(models.commit(end), Ok(()), "{fix:?}");

            let mut together = vec![(Insert, 1, 0)];
            together.extend(&fix);
            assert_eq!(wrote(&mut models, &together), written);
            assert_eq!(models.commit(end), Ok(()), "{fix:?}");
        }

        let mut models = models(&[TENTH]);
        wrote(&mut models, &[(Insert, 1, 0)]);
        assert_eq!(models.truncate(&TableName::parse("t").unwrap()), [0]);
        assert_eq!(models.commit(end), Ok(()));
    }

    #[test]
    fn a_failed_update_that_moves_a_key_still_deletes_the_old_one() {
        let mut models = models(&[TENTH]);
        let moved = [(Delete, 1, 0), (Insert, 2, 0)];
        assert_eq!(wrote(&mut models, &moved), ["delete 1"]);
        // It is the new key's: another change to the old one leaves it.
        wrote(&mut models, &[(Insert, 1, 5)]);
        assert!(models.commit(end).is_err());
        assert_eq!(wrote(&mut models, &[(Upsert, 2, 5)]), ["upsert 2 2"]);
        assert_eq!(models.commit(end), Ok(()));
    }

    #[test]
    fn a_failure_after_the_fix_counts() {
        let failing = [(Insert, 1, 0), (Upsert, 1, 5), (Upsert, 1, 0)];
        // In three batches, and in one.
        let mut models = models(&[TENTH]);
        for row in failing {
            wrote(&mut models, &[row]);
        }
        assert!(models.commit(end).is_err());

        let mut models = self::models(&[TENTH]);
        assert_eq!(wrote(&mut models, &failing), ["upsert 1 2"]);
        assert!(models.commit(end).is_err());
    }

    #[test]
    fn a_failure_is_held_for_every_column_of_the_key() {
        let shape = shape(&[1, 0]);
        let plan = plan_over(
            vec![shape.clone()],
            &[("m", "select id, n, 10 / (id - n) as x from t")],
        );
        let mut models = Models::new(plan);
        let mut change = |rows: &[(Op, i64, i64)]| {
            models.changes(&rows_of(&shape, rows));
            models.commit(end).is_ok()
        };
        assert!(!change(&[(Insert, 3, 3)]));
        assert!(!change(&[(Upsert, 3, 4), (Upsert, 4, 3), (Delete, 4, 4)]));
        assert!(change(&[(Delete, 3, 3)]));
    }

    #[test]
    fn a_failure_in_one_model_leaves_the_others_writes() {
        let mut models = models(&[
            ("a", "select id, n from t"),
            ("b", "select id, 10 / n as x from t"),
        ]);
        let writes = models.changes(&batch(&[(Insert, 1, 0), (Insert, 2, 5)]));
        assert_eq!(
            show(&writes),
            [
                (0, vec!["upsert 1 0".into(), "upsert 2 5".into()]),
                (1, vec!["upsert 2 2".into()]),
            ]
        );
        assert_eq!(models.commit(end).unwrap_err().model, "b");
    }

    #[test]
    fn the_first_failure_still_held_is_the_one_reported() {
        let place = |models: &mut Models| match models.commit(end).unwrap_err().failure.place {
            Place::Column(name) => name,
            Place::Where => "WHERE".into(),
        };
        let mut models = models(&[(
            "m",
            "select id, 10 / n as x, 10 / (n - 1) as y, 10 / (n - 2) as z from t",
        )]);
        // Many, so that a map does not give the first of them all by chance.
        let rest: Vec<(Op, i64, i64)> = (3..40).map(|id| (Insert, id, 2)).collect();
        wrote(&mut models, &[(Insert, 1, 0), (Insert, 2, 1)]);
        wrote(&mut models, &rest);
        assert_eq!(place(&mut models), "x");
        wrote(&mut models, &[(Delete, 1, 0)]);
        assert_eq!(place(&mut models), "y");
        wrote(&mut models, &[(Upsert, 2, 2)]);
        assert_eq!(place(&mut models), "z");
    }

    #[test]
    fn rows_go_to_every_model_of_their_table_and_no_other() {
        let other = TableShape {
            table: TableName::parse("app.t").unwrap(),
            ..shape(&[0])
        };
        let mut models = Models::new(plan_over(
            vec![shape(&[0]), other.clone()],
            &[
                ("a", "select id from t"),
                ("b", "select id, 10 / n as x from app.t"),
                ("c", "select id from t where n > 5"),
            ],
        ));
        // In name order, app.t comes first.
        let rows = [(Insert, 1, 0), (Insert, 2, 10)];
        let to_t = [
            (0, vec!["upsert 1".to_string(), "upsert 2".into()]),
            (2, vec!["upsert 2".into()]),
        ];
        assert_eq!(show(&models.changes(&batch(&rows))), to_t);
        assert_eq!(show(&models.fill(1, &batch(&rows)).unwrap()), to_t);
        // What a model writes nothing for is left out.
        assert_eq!(
            show(&models.changes(&batch(&rows[..1]))),
            [(0, vec!["upsert 1".into()])]
        );
        assert_eq!(models.commit(end), Ok(()));

        let to_app = rows_of(&other, &rows);
        assert_eq!(
            show(&models.changes(&to_app)),
            [(1, vec!["upsert 2 1".into()])]
        );
        assert_eq!(models.truncate(&shape(&[0]).table), [0, 2]);
        assert_eq!(models.commit(end).unwrap_err().table, other.table);
        assert_eq!(models.fill(0, &to_app).unwrap_err().table, other.table);
        assert_eq!(models.truncate(&other.table), [1]);
        assert_eq!(models.commit(end), Ok(()));
    }

    #[test]
    fn every_failure_reads_as_specified() {
        let text = |place, kind, at| {
            ModelError {
                model: "paid_orders".into(),
                table: TableName::parse("orders").unwrap(),
                failure: Failure { place, kind },
                at,
            }
            .to_string()
        };
        const REST: &str = " A restart meets the same row again. Make the model guard against it, for example with a / nullif(b, 0), or fix the row on the source. Then start over.";
        let doubled = || Place::Column("doubled".into());
        assert_eq!(
            text(doubled(), FailureKind::OutOfRange, RowAt::Commit(end())),
            format!(
                "model paid_orders cannot compute `doubled` for a row of public.orders: a value out of its type's range, in the transaction that ends at 0/16B3748.{REST}"
            )
        );
        assert_eq!(
            text(Place::Where, FailureKind::DivisionByZero, RowAt::Filling),
            format!(
                "model paid_orders cannot compute its WHERE for a row of public.orders: division by zero, while copying the table.{REST}"
            )
        );
        assert_eq!(
            text(doubled(), FailureKind::Other, RowAt::Filling),
            format!(
                "model paid_orders cannot compute `doubled` for a row of public.orders: a value it cannot compute, while copying the table.{REST}"
            )
        );
    }
}
