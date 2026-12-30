//! The models at work: what each writes for a batch of its table's rows, and
//! the rows it could not compute.

use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::sync::Arc;

use crate::change::ChangeBatch;
use crate::config::TableName;
use crate::fill::RowKey;
use crate::model::{Evaluator, Failure, FailureKind, Filtered, Place, Plan};
use crate::start_over::StartsOver;
use crate::state::StateError;
use crate::state::mirrors::Mirrors;

use super::rows::Placed;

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
    /// the commit. `mirrors` do not have the batch yet: a model with a `WHERE` deletes a row
    /// only if its copy may have the one before. Must be awaited to its end, as
    /// `Mirrors::rows`.
    pub async fn changes(
        &mut self,
        placed: &Placed<'_>,
        mirrors: &Mirrors,
    ) -> Result<Vec<(usize, ChangeBatch)>, StateError> {
        let batch = placed.batch();
        let table = self.table(&batch.table);
        let models = self.plan.models_of(table).into_iter();
        let filtered: Vec<(usize, Filtered)> = models
            .map(|model| (model, self.evaluators[model].filter(batch)))
            .collect();
        // One lookup for all of them, and none for most batches.
        let asked = filtered.iter().flat_map(|(_, filtered)| filtered.asks());
        let asked: BTreeSet<usize> = asked.copied().collect();
        let before = match asked.is_empty() {
            true => None,
            false => Some(placed.before(&asked, mirrors).await?),
        };
        let mut writes = Vec::new();
        for (model, filtered) in filtered {
            let evaluator = &self.evaluators[model];
            let mut absent: BTreeSet<usize> = filtered.asks().iter().copied().collect();
            if let Some((before, of)) = before.as_ref().filter(|_| !absent.is_empty()) {
                for (row, may_have) in of.iter().zip(evaluator.may_have(before)) {
                    if may_have {
                        absent.remove(row);
                    }
                }
            }
            let applied = evaluator.write(batch, filtered, &absent);
            self.hold(model, table, batch, applied.failures);
            if applied.writes.num_rows() > 0 {
                writes.push((model, applied.writes));
            }
        }
        Ok(writes)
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

    /// The same for rows of a mirror, which are all inserts and need no lookup. There a
    /// failure counts at once: the row is committed on the source.
    pub fn fill(
        &self,
        table: usize,
        batch: &ChangeBatch,
    ) -> Result<Vec<(usize, ChangeBatch)>, ModelError> {
        let mut writes = Vec::new();
        for model in self.plan.models_of(table) {
            let evaluator = &self.evaluators[model];
            let filtered = evaluator.filter(batch);
            let applied = evaluator.write(batch, filtered, &BTreeSet::new());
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
    use super::super::fake::{FakeSource, Recorder, save_all, state_at};
    use super::super::rows::{Filling, Mirrored, mirrored, table_of};
    use super::*;
    use crate::change::{ChangeBatchBuilder, ColumnSpec, Op, SourceChanges, ValueKind, ValueRef};
    use crate::model::plan_over;
    use crate::source::TableShape;
    use crate::state::State;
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

    /// The models of a plan at work, and the mirrors of its tables.
    struct Work {
        models: Models,
        tables: Vec<Mirrored>,
        state: State,
        recorder: Recorder,
    }

    impl Work {
        async fn on(tables: Vec<TableShape>, models: &[(&str, &str)]) -> Work {
            let recorder = Recorder::new();
            let mut source = FakeSource::new(&recorder, 0x10);
            source.plan = plan_over(tables, models);
            let state = state_at(&source, 0x10, None).await;
            Work {
                models: Models::new(source.plan.clone()),
                tables: mirrored(&source.plan, state.saved()),
                state,
                recorder,
            }
        }

        /// What the models write for a batch, which then goes into its mirror.
        async fn changes(&mut self, changes: SourceChanges) -> Vec<(usize, ChangeBatch)> {
            let table = table_of(&self.tables, &changes.batch.table);
            let mirrors = self.state.mirrors();
            let placed = Placed::of(table, changes, Filling::Current, mirrors).await;
            let placed = placed.unwrap();
            let writes = self.models.changes(&placed, mirrors).await.unwrap();
            placed.apply(self.state.mirrors_mut());
            writes
        }

        fn truncate(&mut self, table: &TableName) -> Vec<usize> {
            let place = table_of(&self.tables, table).place;
            self.state.mirrors_mut().truncate(place);
            self.models.truncate(table)
        }

        fn commit(&self) -> Result<(), ModelError> {
            self.models.commit(end)
        }
    }

    async fn models(models: &[(&str, &str)]) -> Work {
        Work::on(vec![shape(&[0])], models).await
    }

    /// An `n` that the source left out.
    const OMITTED: i64 = i64::MIN;

    /// Changes to `t`, each an operation, an `id`, and an `n`.
    fn batch(rows: &[(Op, i64, i64)]) -> SourceChanges {
        rows_of(&shape(&[0]), rows)
    }

    fn rows_of(shape: &TableShape, rows: &[(Op, i64, i64)]) -> SourceChanges {
        let mut builder = ChangeBatchBuilder::new(&shape.columns, &shape.key);
        let mut omitted = Vec::new();
        for (row, &(op, id, n)) in rows.iter().enumerate() {
            let n = match (op, n) {
                (Delete, _) if shape.key == [0] => ValueRef::Null,
                (_, OMITTED) => {
                    omitted.push((row, 1));
                    ValueRef::Null
                }
                _ => ValueRef::Int(n),
            };
            builder.push(op, &[ValueRef::Int(id), n]);
        }
        SourceChanges {
            batch: builder.finish(&shape.table),
            omitted,
        }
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
    async fn wrote(models: &mut Work, rows: &[(Op, i64, i64)]) -> Vec<String> {
        let mut writes = show(&models.changes(batch(rows)).await);
        assert!(writes.len() <= 1, "{writes:?}");
        writes.pop().map(|(_, rows)| rows).unwrap_or_default()
    }

    /// Where the transactions of these tests end.
    fn end() -> String {
        "0/16B3748".to_string()
    }

    #[tokio::test]
    async fn a_failure_is_reported_only_at_the_commit() {
        let mut models = models(&[TENTH]).await;
        assert_eq!(
            wrote(&mut models, &[(Insert, 1, 5), (Insert, 2, 0)]).await,
            ["upsert 1 2"]
        );
        assert_eq!(wrote(&mut models, &[(Upsert, 3, 10)]).await, ["upsert 3 1"]);
        let error = models.commit().unwrap_err();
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

    #[tokio::test]
    async fn a_later_change_to_the_key_clears_it() {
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
            let mut models = models(&[TENTH]).await;
            assert_eq!(
                wrote(&mut models, &[(Insert, 1, 0)]).await,
                Vec::<String>::new()
            );
            assert_eq!(wrote(&mut models, &fix).await, written);
            assert_eq!(models.commit(), Ok(()), "{fix:?}");

            let mut together = vec![(Insert, 1, 0)];
            together.extend(&fix);
            assert_eq!(wrote(&mut models, &together).await, written);
            assert_eq!(models.commit(), Ok(()), "{fix:?}");
        }

        let mut models = models(&[TENTH]).await;
        wrote(&mut models, &[(Insert, 1, 0)]).await;
        assert_eq!(models.truncate(&TableName::parse("t").unwrap()), [0]);
        assert_eq!(models.commit(), Ok(()));
    }

    #[tokio::test]
    async fn a_failed_update_that_moves_a_key_still_deletes_the_old_one() {
        let mut models = models(&[TENTH]).await;
        let moved = [(Delete, 1, 0), (Insert, 2, 0)];
        assert_eq!(wrote(&mut models, &moved).await, ["delete 1"]);
        // It is the new key's: another change to the old one leaves it.
        wrote(&mut models, &[(Insert, 1, 5)]).await;
        assert!(models.commit().is_err());
        assert_eq!(wrote(&mut models, &[(Upsert, 2, 5)]).await, ["upsert 2 2"]);
        assert_eq!(models.commit(), Ok(()));
    }

    #[tokio::test]
    async fn a_failure_after_the_fix_counts() {
        let failing = [(Insert, 1, 0), (Upsert, 1, 5), (Upsert, 1, 0)];
        // In three batches, and in one.
        let mut models = models(&[TENTH]).await;
        for row in failing {
            wrote(&mut models, &[row]).await;
        }
        assert!(models.commit().is_err());

        let mut models = self::models(&[TENTH]).await;
        assert_eq!(wrote(&mut models, &failing).await, ["upsert 1 2"]);
        assert!(models.commit().is_err());
    }

    #[tokio::test]
    async fn a_failure_is_held_for_every_column_of_the_key() {
        let shape = shape(&[1, 0]);
        let model = ("m", "select id, n, 10 / (id - n) as x from t");
        let mut models = Work::on(vec![shape.clone()], &[model]).await;
        for (rows, is_ok) in [
            (&[(Insert, 3, 3)][..], false),
            (&[(Upsert, 3, 4), (Upsert, 4, 3), (Delete, 4, 4)], false),
            (&[(Delete, 3, 3)], true),
        ] {
            models.changes(rows_of(&shape, rows)).await;
            assert_eq!(models.commit().is_ok(), is_ok, "{rows:?}");
        }
    }

    #[tokio::test]
    async fn a_failure_in_one_model_leaves_the_others_writes() {
        let mut models = models(&[
            ("a", "select id, n from t"),
            ("b", "select id, 10 / n as x from t"),
        ])
        .await;
        let writes = models.changes(batch(&[(Insert, 1, 0), (Insert, 2, 5)]));
        let writes = writes.await;
        assert_eq!(
            show(&writes),
            [
                (0, vec!["upsert 1 0".into(), "upsert 2 5".into()]),
                (1, vec!["upsert 2 2".into()]),
            ]
        );
        assert_eq!(models.commit().unwrap_err().model, "b");
    }

    #[tokio::test]
    async fn the_first_failure_still_held_is_the_one_reported() {
        let place = |models: &mut Work| match models.commit().unwrap_err().failure.place {
            Place::Column(name) => name,
            Place::Where => "WHERE".into(),
        };
        let mut models = models(&[(
            "m",
            "select id, 10 / n as x, 10 / (n - 1) as y, 10 / (n - 2) as z from t",
        )])
        .await;
        // Many, so that a map does not give the first of them all by chance.
        let rest: Vec<(Op, i64, i64)> = (3..40).map(|id| (Insert, id, 2)).collect();
        wrote(&mut models, &[(Insert, 1, 0), (Insert, 2, 1)]).await;
        wrote(&mut models, &rest).await;
        assert_eq!(place(&mut models), "x");
        wrote(&mut models, &[(Delete, 1, 0)]).await;
        assert_eq!(place(&mut models), "y");
        wrote(&mut models, &[(Upsert, 2, 2)]).await;
        assert_eq!(place(&mut models), "z");
    }

    #[tokio::test]
    async fn rows_go_to_every_model_of_their_table_and_no_other() {
        let other = TableShape {
            table: TableName::parse("app.t").unwrap(),
            ..shape(&[0])
        };
        let models = [
            ("a", "select id from t"),
            ("b", "select id, 10 / n as x from app.t"),
            ("c", "select id from t where n > 5"),
        ];
        let mut models = Work::on(vec![shape(&[0]), other.clone()], &models).await;
        // In name order, app.t comes first.
        let rows = [(Insert, 1, 0), (Insert, 2, 10)];
        let to_t = [
            (0, vec!["upsert 1".to_string(), "upsert 2".into()]),
            (2, vec!["upsert 2".into()]),
        ];
        assert_eq!(show(&models.changes(batch(&rows)).await), to_t);
        let filled = models.models.fill(1, &batch(&rows).batch);
        assert_eq!(show(&filled.unwrap()), to_t);
        // What a model writes nothing for is left out.
        assert_eq!(
            show(&models.changes(batch(&rows[..1])).await),
            [(0, vec!["upsert 1".into()])]
        );
        assert_eq!(models.commit(), Ok(()));

        let to_app = rows_of(&other, &rows);
        assert_eq!(
            show(&models.changes(to_app.clone()).await),
            [(1, vec!["upsert 2 1".into()])]
        );
        assert_eq!(models.truncate(&shape(&[0]).table), [0, 2]);
        assert_eq!(models.commit().unwrap_err().table, other.table);
        let filled = models.models.fill(0, &to_app.batch);
        assert_eq!(filled.unwrap_err().table, other.table);
        assert_eq!(models.truncate(&other.table), [1]);
        assert_eq!(models.commit(), Ok(()));
    }

    const ALL: (&str, &str) = ("all", "select id, n from t");
    const LARGE: (&str, &str) = ("large", "select id, n from t where n > 25");

    /// What each batch asks the file for, after the rows 1 to 3 are in it, with an `n` of 10,
    /// 30, and 40.
    async fn lookups(models: &[(&str, &str)], batches: &[&[(Op, i64, i64)]]) -> Vec<Vec<i64>> {
        let mut models = self::models(models).await;
        let rows = [(Insert, 1, 10), (Insert, 2, 30), (Insert, 3, 40)];
        models.changes(batch(&rows)).await;
        save_all(&mut models.state).await;
        assert_eq!(models.recorder.lookups(), [[0; 0]; 0]);
        for rows in batches {
            models.changes(batch(rows)).await;
        }
        models.recorder.lookups()
    }

    /// Each lookup keeps everything else waiting, and goes to another thread. So there is one
    /// for a batch, for every value left out, every filter, and every model.
    #[tokio::test]
    async fn only_these_changes_look_up_a_row() {
        type Rows = &'static [(Op, i64, i64)];
        // What the file is asked for with a `WHERE` beside a model without one, and with that
        // one alone.
        type Asked = &'static [&'static [i64]];
        let cases: &[(Rows, Asked, Asked)] = &[
            // inserts, whether or not they pass
            (&[(Insert, 8, 30), (Insert, 9, 5)], &[], &[]),
            // updates that omit nothing, keep the key, and pass
            (&[(Upsert, 1, 30), (Upsert, 2, 31)], &[], &[]),
            // that omit a value, and then pass or not
            (&[(Upsert, 2, OMITTED)], &[&[2]], &[&[2]]),
            (&[(Upsert, 1, OMITTED)], &[&[1]], &[&[1]]),
            // that do not pass
            (&[(Upsert, 2, 5), (Upsert, 1, 5)], &[&[2, 1]], &[]),
            // deletes, and rows that move
            (&[(Delete, 2, 0), (Delete, 1, 0)], &[&[2, 1]], &[]),
            (&[(Delete, 2, 0), (Insert, 9, 30)], &[&[2]], &[]),
            // where a value is left out too
            (&[(Delete, 2, 0), (Insert, 9, OMITTED)], &[&[2]], &[&[2]]),
            (&[(Upsert, 1, OMITTED), (Delete, 3, 0)], &[&[1, 3]], &[&[1]]),
            // Whether a complete row passes is asked only after the values left out are there.
            (
                &[(Upsert, 1, OMITTED), (Delete, 3, 0), (Upsert, 2, 5)],
                &[&[1, 3], &[2]],
                &[&[1]],
            ),
            // The batch itself has the row before.
            (
                &[
                    (Insert, 9, 30),
                    (Upsert, 9, 5),
                    (Upsert, 9, OMITTED),
                    (Delete, 9, 0),
                ],
                &[],
                &[],
            ),
        ];
        for (rows, with_a_filter, without) in cases {
            let found = lookups(&[ALL, LARGE], &[rows]).await;
            assert_eq!(found, *with_a_filter, "{rows:?}");
            let found = lookups(&[ALL], &[rows]).await;
            assert_eq!(found, *without, "{rows:?}, without a WHERE");
        }

        // Two of them ask for the same row at once.
        let small = ("small", "select id from t where n < 15");
        let found = lookups(&[LARGE, small], &[&[(Upsert, 2, 20)]]).await;
        assert_eq!(found, [[2]]);
        // What changed since the save is in memory.
        let batches: [&[(Op, i64, i64)]; 3] = [
            &[(Upsert, 2, 31), (Insert, 9, 30)],
            &[(Upsert, 2, 5), (Upsert, 9, OMITTED)],
            &[(Delete, 2, 0), (Delete, 9, 0)],
        ];
        assert_eq!(lookups(&[ALL, LARGE], &batches).await, [[0; 0]; 0]);
    }

    #[tokio::test]
    async fn a_delete_is_written_only_for_a_row_the_copy_has() {
        // 5 passes, 20 does not, and for 0 that cannot be computed.
        let model = ("m", "select id, n from t where 10 / n > 1");
        // The rows of one key as a transaction leaves them one after the other, and what the
        // last change writes: an update that does not pass, a delete, and a move to a row that
        // passes.
        type Last = (&'static [(Op, i64, i64)], &'static [&'static str]);
        let last: [Last; 3] = [
            (&[(Upsert, 1, 30)], &[]),
            (&[(Delete, 1, 0)], &[]),
            (&[(Delete, 1, 0), (Insert, 2, 5)], &["upsert 2 5"]),
        ];
        for (before, has) in [
            // It did not pass, or did, or an earlier version did.
            (&[20][..], false),
            (&[5], true),
            (&[20, 5], true),
            (&[5, 20], false),
            // Nobody can say, so a delete is written, which does no harm.
            (&[0], true),
            (&[20, 0], true),
            (&[5, 0], true),
            // There was no such row.
            (&[], false),
        ] {
            for (changes, without) in last {
                let mut expected = Vec::from_iter(has.then_some("delete 1"));
                expected.extend(without);
                let versions = before.iter().map(|n| (Upsert, 1, *n));
                let versions: Vec<(Op, i64, i64)> = versions.collect();

                let mut models = models(&[model]).await;
                for version in &versions {
                    wrote(&mut models, &[*version]).await;
                }
                assert_eq!(wrote(&mut models, changes).await, expected, "{versions:?}");
                assert_eq!(models.commit(), Ok(()));

                // in one batch
                let mut models = self::models(&[model]).await;
                let earlier = wrote(&mut models, &versions).await;
                let mut models = self::models(&[model]).await;
                let all = [&versions, changes].concat();
                let written = wrote(&mut models, &all).await;
                assert_eq!(written[..earlier.len()], earlier);
                assert_eq!(written[earlier.len()..], expected, "{all:?}");
            }
        }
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
