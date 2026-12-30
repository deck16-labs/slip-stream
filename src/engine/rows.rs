//! The rows of a source's changes, made complete before a mirror or a model has them, and the
//! way of a row into its mirror and out of it.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;

use bytes::Bytes;

use super::EngineError;
use crate::change::{ChangeBatch, ChangeBatchBuilder, Op, SourceChanges, ValueKind, ValueRef};
use crate::config::TableName;
use crate::fill::RowKey;
use crate::model::Plan;
use crate::row::RowForm;
use crate::source::{TableShape, TransactionId};
use crate::start_over::StartsOver;
use crate::state::mirrors::{Mark, Mirrors};
use crate::state::store::Entry;
use crate::state::{Saved, StateError};

/// R2: the state does not match the source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowUnknown {
    pub table: TableName,
    pub why: Mismatch,
    /// Where, as the source shows it.
    pub at: String,
}

/// How that shows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mismatch {
    /// A change in the transaction at `at` leaves a value out, and the state has no such row.
    NotInTheState,
    /// A row whose missing values were to be read again is not there, and no change up to `at`
    /// was about it.
    NotAtTheSource,
}

impl fmt::Display for RowUnknown {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let RowUnknown { table, why, at } = self;
        let (what, left_out) = match why {
            Mismatch::NotInTheState => (
                format!(
                    "a change in the transaction at {at} leaves out a value that did not change, and the state has no such row"
                ),
                "inserts",
            ),
            Mismatch::NotAtTheSource => (
                format!(
                    "the state has a row that the source no longer has, and no change up to {at} says why"
                ),
                "updates or deletes",
            ),
        };
        write!(
            f,
            "{table}: {what}. So the state does not match the source, for example because the publication left out the table's {left_out} for a while. See that it sends every change of the table, then start over."
        )
    }
}

impl std::error::Error for RowUnknown {}

impl StartsOver for RowUnknown {
    fn starts_over(&self) -> bool {
        true
    }
}

/// One of the plan's tables in the state.
pub(super) struct Mirrored {
    /// Its index in `Saved::tables`.
    pub place: usize,
    /// How its rows are written in the mirror.
    pub form: RowForm,
    pub shape: TableShape,
    /// Whether a model with a `WHERE` reads it. That one asks for the row before each delete.
    pub is_filtered: bool,
}

/// The plan's tables in its order. The state has them in the order of their recorded names,
/// in which `public."a b"` comes before `public.a`.
pub(super) fn mirrored(plan: &Plan, saved: &Saved) -> Vec<Mirrored> {
    let table = |(index, shape): (usize, &TableShape)| {
        let name = shape.table.recorded();
        let place = saved.tables.iter().position(|table| table.table == name);
        let mut models = plan.models_of(index).into_iter();
        Mirrored {
            place: place.expect("the state's tables were compared with the plan's"),
            form: RowForm::new(&shape.columns),
            shape: shape.clone(),
            is_filtered: models.any(|model| !plan.models[model].conditions.is_empty()),
        }
    };
    plan.tables.iter().enumerate().map(table).collect()
}

/// The one of `tables` that a source's event names.
pub(super) fn table_of<'a>(tables: &'a [Mirrored], name: &TableName) -> &'a Mirrored {
    let mut tables = tables.iter();
    tables
        .find(|table| table.shape.table == *name)
        .expect("a source sends changes to the plan's tables only")
}

impl Mirrored {
    /// The key that `RowKey::to_bytes` gave. `None` for what is no key of this table.
    pub fn key(&self, bytes: &[u8]) -> Option<RowKey> {
        let columns = self.shape.key.iter();
        let kinds: Vec<ValueKind> = columns.map(|&i| self.shape.columns[i].kind).collect();
        RowKey::from_bytes(bytes, &kinds)
    }

    /// Rows of its mirror, as inserts. `None` when one is not a row of this table, or has
    /// another key than its own.
    pub fn rows(&self, page: &[Entry]) -> Option<ChangeBatch> {
        let TableShape {
            table,
            columns,
            key,
        } = &self.shape;
        let mut batch = ChangeBatchBuilder::new(columns, key);
        for (_, row) in page {
            let values = self.form.read(row)?;
            if key.iter().any(|&column| values[column] == ValueRef::Null) {
                return None;
            }
            batch.push(Op::Insert, &values);
        }
        let batch = batch.finish(table);
        let mut names = page.iter().map(|(name, _)| name).enumerate();
        let own = |(row, name): (usize, &Bytes)| {
            RowKey::of(&batch, key, row).to_bytes() == Mirrors::row_key(name)
        };
        names.all(own).then_some(batch)
    }

    /// The rows of its mirror that are in `found`, by their names, each with its missing
    /// values from there and everything else as it is. `found` has them as the source has
    /// them now, and none that has no mark. Must be awaited to its end, as `Mirrors::rows`.
    pub async fn completed(
        &self,
        found: &ChangeBatch,
        mirrors: &Mirrors,
    ) -> Result<Vec<(Bytes, Bytes)>, StateError> {
        let names = (0..found.num_rows()).map(|row| self.name(found, row, mirrors));
        let names: Vec<Bytes> = names.collect();
        let before = mirrors.rows(&names).await?;
        let mut completed = Vec::with_capacity(names.len());
        for (row, (name, before)) in names.into_iter().zip(before).enumerate() {
            let mark = mirrors.marks().get(&name);
            let mark = mark.expect("a source gives only the rows that it was asked for");
            let values = before.as_ref().and_then(|before| self.form.read(before));
            let mut values = values.ok_or_else(|| mirrors.unreadable())?;
            for &column in &mark.columns {
                values[column] = found.value(column, row);
            }
            completed.push((name, self.form.write(&values).into()));
        }
        Ok(completed)
    }

    /// What a row of a batch is called in the mirror.
    fn name(&self, batch: &ChangeBatch, row: usize, mirrors: &Mirrors) -> Bytes {
        mirrors.key(self.place, &RowKey::of(batch, &self.shape.key, row))
    }

    fn values<'a>(&self, batch: &'a ChangeBatch, row: usize) -> Vec<ValueRef<'a>> {
        let columns = 0..self.shape.columns.len();
        columns.map(|column| batch.value(column, row)).collect()
    }
}

/// A source's batch with every value that is known, and what it does to the mirror.
pub(super) struct Placed<'a> {
    table: &'a Mirrored,
    batch: ChangeBatch,
    /// Each row's name in the mirror, and the row: `None` for a delete. In the batch's order.
    rows: Vec<(Bytes, Option<Version>)>,
    /// The rows that were looked up for it, by their names, as they were before the batch.
    found: HashMap<Bytes, Option<Bytes>>,
}

/// A row as one change made it.
#[derive(Clone)]
struct Version {
    /// As the mirror has it. A missing value is a NULL here.
    row: Bytes,
    mark: Option<Mark>,
}

impl Version {
    /// Its value in each column, and `None` for a missing one. `None` outside when it is not
    /// a row of this form.
    fn known(&self, form: &RowForm) -> Option<Vec<Option<ValueRef<'_>>>> {
        let is_missing = |column| {
            let mark = self.mark.as_ref();
            mark.is_some_and(|mark| mark.columns.contains(&column))
        };
        let values = form.read(&self.row)?.into_iter().enumerate();
        let known = values.map(|(column, value)| (!is_missing(column)).then_some(value));
        Some(known.collect())
    }
}

/// Where `Placed::of` takes omitted values from.
pub(super) enum Filling<'a> {
    /// The mirrors are current: from the row before, and else R2.
    Current,
    /// Step 2: what cannot be known is marked. `by` is the transaction of the changes.
    CatchingUp { round: u32, by: &'a TransactionId },
}

impl Filling<'_> {
    /// Whether a row that moves takes values from the one that its old key, `from`, has in the
    /// mirror. In the first round that can be another row, which got the key since and which
    /// a read found. In a later one it is the same row. But if it was read again in this
    /// round, it can have a value that is newer than the change, or another row's.
    fn lends(&self, from: &Bytes, mirrors: &Mirrors) -> bool {
        match self {
            Filling::Current => true,
            Filling::CatchingUp { round, .. } => *round > 1 && !mirrors.was_read_again(from),
        }
    }

    /// The mark for a row that a change leaves without the values in `columns`.
    fn mark(&self, columns: BTreeSet<usize>) -> Result<Option<Mark>, NotPlaced> {
        match self {
            _ if columns.is_empty() => Ok(None),
            Filling::Current => Err(NotPlaced::Unknown),
            Filling::CatchingUp { by, .. } => Ok(Some(Mark {
                columns,
                changed_by: (*by).clone(),
            })),
        }
    }
}

/// Why a batch has no place in the mirror.
#[derive(Debug)]
pub(super) enum NotPlaced {
    /// It leaves out a value that nobody knows. It becomes a `RowUnknown`, by whoever knows
    /// the table and the position.
    Unknown,
    State(StateError),
}

impl NotPlaced {
    /// What ends the run for it. `at` says where the transaction of the batch is, and is asked
    /// only for an R2.
    pub fn error<S, D>(self, table: &Mirrored, at: impl FnOnce() -> String) -> EngineError<S, D> {
        match self {
            NotPlaced::Unknown => EngineError::Row(RowUnknown {
                table: table.shape.table.clone(),
                why: Mismatch::NotInTheState,
                at: at(),
            }),
            NotPlaced::State(error) => EngineError::State(error),
        }
    }
}

impl<'a> Placed<'a> {
    /// `changes` with the omitted values that `filling` finds. They are those of the row just
    /// before, which an earlier change of the batch may have made, or else is in the mirror.
    /// For a row whose key changed, that is the one under its old key. Must be awaited to its
    /// end, as `Mirrors::rows`.
    pub async fn of(
        table: &'a Mirrored,
        changes: SourceChanges,
        filling: Filling<'_>,
        mirrors: &Mirrors,
    ) -> Result<Placed<'a>, NotPlaced> {
        let SourceChanges { batch, omitted } = changes;
        if omitted.is_empty() {
            return Ok(Placed::whole(table, batch, mirrors));
        }
        let names: Vec<Bytes> = (0..batch.num_rows())
            .map(|row| table.name(&batch, row, mirrors))
            .collect();
        let mut lacking: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
        for (row, column) in omitted {
            lacking.entry(row).or_default().push(column);
        }
        // An insert lacks values only when its row had another key. The delete right before it
        // names that.
        let moved = |row| lacking.contains_key(&row) && batch.op(row) == Op::Insert;
        let stayed = |row| lacking.contains_key(&row) && batch.op(row) != Op::Insert;
        let lends = |row: usize| {
            let leaves = batch.op(row) == Op::Delete && moved(row + 1);
            leaves && filling.lends(&names[row], mirrors)
        };
        // A model with a `WHERE` asks for these next, so they come with the same lookup.
        let is_current = matches!(filling, Filling::Current);
        let deleted = |row| is_current && table.is_filtered && batch.op(row) == Op::Delete;
        let needs = |row| stayed(row) || lends(row) || deleted(row);
        // An earlier change of the batch may have made or deleted the row.
        let mut seen = HashSet::new();
        let asked = names.iter().enumerate();
        let asked = asked.filter(|(row, name)| seen.insert(*name) && needs(*row));
        let asked: Vec<Bytes> = asked.map(|(_, name)| name.clone()).collect();
        let found = mirrors.rows(&asked).await.map_err(NotPlaced::State)?;
        let found: HashMap<Bytes, Option<Bytes>> = asked.into_iter().zip(found).collect();
        // The newest version of each row, as the changes of the batch come.
        let version = |(name, row): (&Bytes, &Option<Bytes>)| {
            let mark = mirrors.marks().get(name).cloned();
            let row = row.clone();
            (name.clone(), row.map(|row| Version { row, mark }))
        };
        let mut newest: HashMap<Bytes, Option<Version>> = found.iter().map(version).collect();

        let mut whole = ChangeBatchBuilder::new(&table.shape.columns, &table.shape.key);
        let mut rows = Vec::with_capacity(names.len());
        // The row that the last change deleted, if the next one takes values from it.
        let mut lent: Option<Version> = None;
        for (row, name) in names.iter().enumerate() {
            let op = batch.op(row);
            let mut values = table.values(&batch, row);
            let mut missing = BTreeSet::new();
            let before;
            if let Some(columns) = lacking.get(&row) {
                before = match op {
                    Op::Insert => lent.take(),
                    _ => newest.get(name).cloned().flatten(),
                };
                let mut known = match &before {
                    Some(before) => before
                        .known(&table.form)
                        .ok_or_else(|| NotPlaced::State(mirrors.unreadable()))?,
                    None => vec![None; values.len()],
                };
                for &column in columns {
                    match known[column].take() {
                        Some(value) => values[column] = value,
                        None => _ = missing.insert(column),
                    }
                }
            }
            if lends(row) {
                lent = newest.get(name).cloned().flatten();
            }
            let mark = filling.mark(missing)?;
            whole.push(op, &values);
            let written = (op != Op::Delete).then(|| Version {
                row: table.form.write(&values).into(),
                mark,
            });
            newest.insert(name.clone(), written.clone());
            rows.push((name.clone(), written));
        }
        Ok(Placed {
            table,
            batch: whole.finish(&table.shape.table),
            rows,
            found,
        })
    }

    /// The same for a batch that has every value already.
    pub fn whole(table: &'a Mirrored, batch: ChangeBatch, mirrors: &Mirrors) -> Placed<'a> {
        let row = |row| {
            let written = || Version {
                row: table.form.write(&table.values(&batch, row)).into(),
                mark: None,
            };
            let written = (batch.op(row) != Op::Delete).then(written);
            (table.name(&batch, row, mirrors), written)
        };
        Placed {
            table,
            rows: (0..batch.num_rows()).map(row).collect(),
            batch,
            found: HashMap::new(),
        }
    }

    /// The batch, which has every value. Panics when one is marked missing: a model would take
    /// the NULL in its place for the value.
    pub fn batch(&self) -> &ChangeBatch {
        let mut versions = self.rows.iter().filter_map(|(_, version)| version.as_ref());
        assert!(
            versions.all(|version| version.mark.is_none()),
            "a row of the batch has a missing value"
        );
        &self.batch
    }

    /// The rows that those at `rows` replaced or deleted, as inserts, and the row of the
    /// batch that each belongs to. One without a row before it is left out. Only before the
    /// batch is applied. Must be awaited to its end, as `Mirrors::rows`.
    pub async fn before(
        &self,
        rows: &BTreeSet<usize>,
        mirrors: &Mirrors,
    ) -> Result<(ChangeBatch, Vec<usize>), StateError> {
        // Each of `rows` with its name, and the last change of the batch before it that was
        // about the same row.
        let mut last = HashMap::new();
        let mut wanted = Vec::with_capacity(rows.len());
        for (row, (name, _)) in self.rows.iter().enumerate() {
            let earlier = last.insert(name, row);
            if rows.contains(&row) {
                wanted.push((row, name, earlier));
            }
        }
        let is_unknown = |name: &Bytes, earlier: Option<usize>| {
            earlier.is_none() && !self.found.contains_key(name)
        };
        let asked = wanted.iter();
        let asked = asked.filter(|(_, name, earlier)| is_unknown(name, *earlier));
        let asked: Vec<Bytes> = asked.map(|(_, name, _)| (*name).clone()).collect();
        let found = mirrors.rows(&asked).await?;
        let found: HashMap<Bytes, Option<Bytes>> = asked.into_iter().zip(found).collect();
        let (mut before, mut of) = (Vec::new(), Vec::new());
        for (row, name, earlier) in wanted {
            let version = match earlier {
                Some(earlier) => self.rows[earlier].1.as_ref().map(|version| &version.row),
                None => self
                    .found
                    .get(name)
                    .or(found.get(name))
                    .and_then(Option::as_ref),
            };
            if let Some(version) = version {
                before.push((name.clone(), version.clone()));
                of.push(row);
            }
        }
        let before = self.table.rows(&before);
        Ok((before.ok_or_else(|| mirrors.unreadable())?, of))
    }

    pub fn apply(self, mirrors: &mut Mirrors) {
        for (name, version) in self.rows {
            match version {
                Some(Version { row, mark }) => {
                    // This takes the mark of the version before away.
                    mirrors.put(name.clone(), row);
                    if mark.is_some() {
                        mirrors.mark(name, mark);
                    }
                }
                None => mirrors.delete(name),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::super::fake::{
        FakeError, FakeSource, Gate, Recorder, held_state_at, mirror_of, plan, save_all, state_at,
    };
    use super::*;
    use crate::change::ColumnSpec;
    use crate::fill::KeyValue;
    use crate::model::plan_over;
    use crate::position::at;
    use crate::state::State;

    #[test]
    fn r2_for_an_unknown_row_reads_as_specified() {
        let error = |why| RowUnknown {
            table: TableName::parse("public.orders").unwrap(),
            why,
            at: "0/16B3748".to_string(),
        };
        let gone = error(Mismatch::NotAtTheSource);
        assert!(gone.starts_over());
        assert_eq!(
            gone.to_string(),
            "public.orders: the state has a row that the source no longer has, and no change up to 0/16B3748 says why. So the state does not match the source, for example because the publication left out the table's updates or deletes for a while. See that it sends every change of the table, then start over."
        );
        let error = error(Mismatch::NotInTheState);
        assert!(error.starts_over());
        assert_eq!(
            error.to_string(),
            "public.orders: a change in the transaction at 0/16B3748 leaves out a value that did not change, and the state has no such row. So the state does not match the source, for example because the publication left out the table's inserts for a while. See that it sends every change of the table, then start over."
        );
    }

    /// The state of a pipeline of `public.notes (note text, id bigint, n bigint)`, whose key
    /// is `id`, and that table.
    async fn notes() -> (State, Mirrored) {
        let source = source_of_notes();
        let state = state_at(&source, 0x10, None).await;
        let table = mirrored(&source.plan, state.saved()).pop().unwrap();
        (state, table)
    }

    fn source_of_notes() -> FakeSource {
        let column = |name: &str, kind| ColumnSpec {
            name: name.to_string(),
            kind,
            size: None,
            source_type: None,
        };
        let shape = TableShape {
            table: TableName::parse("public.notes").unwrap(),
            columns: vec![
                column("note", ValueKind::Text),
                column("id", ValueKind::Int64),
                column("n", ValueKind::Int64),
            ],
            key: vec![1],
        };
        let mut source = FakeSource::new(&Recorder::new(), 0x10);
        source.plan = plan_over(vec![shape], &[("notes", "select * from notes")]);
        source
    }

    /// What a value of a change is.
    #[derive(Debug, Clone, Copy)]
    enum Sent {
        Is(&'static str),
        Null,
        LeftOut,
    }
    use Sent::{Is, LeftOut, Null};

    /// An `n` that the source left out.
    const OMITTED: i64 = i64::MIN;

    /// Changes to such a table, each an operation, an id, a note, and an n.
    fn changes_of(table: &Mirrored, rows: &[(Op, i64, Sent, i64)]) -> SourceChanges {
        let mut batch = ChangeBatchBuilder::new(&table.shape.columns, &table.shape.key);
        let mut omitted = Vec::new();
        for (row, (op, id, note, n)) in rows.iter().enumerate() {
            let note = match note {
                Is(text) => ValueRef::Text(text),
                Null => ValueRef::Null,
                LeftOut => {
                    omitted.push((row, 0));
                    ValueRef::Null
                }
            };
            let n = match (op, *n) {
                (Op::Delete, _) => ValueRef::Null,
                (_, OMITTED) => {
                    omitted.push((row, 2));
                    ValueRef::Null
                }
                (_, n) => ValueRef::Int(n),
            };
            batch.push(*op, &[note, ValueRef::Int(*id), n]);
        }
        SourceChanges {
            batch: batch.finish(&table.shape.table),
            omitted,
        }
    }

    /// The rows of a batch, each as `insert 1 one 10`.
    fn show(batch: &ChangeBatch) -> Vec<String> {
        let row = |row| {
            let op = match batch.op(row) {
                Op::Insert => "insert",
                Op::Upsert => "upsert",
                Op::Delete => return format!("delete {:?}", batch.value(1, row)),
            };
            let note = batch.value(0, row);
            format!(
                "{op} {:?} {note:?} {:?}",
                batch.value(1, row),
                batch.value(2, row)
            )
        };
        (0..batch.num_rows()).map(row).collect()
    }

    /// Every row in the mirror, once everything is saved.
    async fn mirror(state: &mut State, table: &Mirrored) -> Vec<String> {
        save_all(state).await;
        show(&mirror_of(state, table).await)
    }

    use Op::{Delete, Insert, Upsert};

    type Row = (Op, i64, Sent, i64);

    /// Puts these rows, which have every value, into the mirror.
    fn put(state: &mut State, table: &Mirrored, rows: &[Row]) {
        let rows = changes_of(table, rows).batch;
        Placed::whole(table, rows, state.mirrors()).apply(state.mirrors_mut());
    }

    #[tokio::test]
    async fn a_batch_changes_its_mirror_row_by_row() {
        let (mut state, table) = notes().await;
        let rows = [
            (Insert, 1, Is("one"), 10),
            (Upsert, -2, Null, 20),
            (Insert, 3, Is(""), 30),
            (Delete, 3, Null, 0),
            // where there is none
            (Delete, 4, Null, 0),
            (Upsert, 1, Is("two"), 11),
        ];
        let changes = changes_of(&table, &rows);
        let sent = show(&changes.batch);
        let placed = Placed::of(&table, changes, Filling::Current, state.mirrors());
        let placed = placed.await.unwrap();
        assert_eq!(show(placed.batch()), sent);
        // Until it is applied, nothing has changed.
        assert_eq!(state.mirrors().waiting(), 0);
        placed.apply(state.mirrors_mut());
        assert_eq!(
            mirror(&mut state, &table).await,
            [
                "insert Int(-2) Null Int(20)",
                "insert Int(1) Text(\"two\") Int(11)"
            ]
        );
    }

    #[tokio::test]
    async fn an_omitted_value_is_the_one_of_the_row_just_before() {
        let (mut state, table) = notes().await;
        let before = [(Insert, 1, Is("one"), 10), (Insert, 2, Null, 20)];
        put(&mut state, &table, &before);
        // In the file, and then in memory.
        mirror(&mut state, &table).await;
        let rows = [
            (Upsert, 1, LeftOut, 11),
            // a NULL that did not change is one
            (Upsert, 2, LeftOut, 21),
            (Upsert, 3, Is("three"), 30),
            // The row before is of this batch, more than once.
            (Upsert, 3, LeftOut, 31),
            (Upsert, 3, LeftOut, 32),
            (Upsert, 1, Is("uno"), 12),
            (Upsert, 1, LeftOut, 13),
            (Delete, 2, Null, 0),
            (Insert, 2, Is("two"), 22),
            (Upsert, 2, LeftOut, 23),
            // under its old key
            (Delete, 1, Null, 0),
            (Insert, 4, LeftOut, 14),
        ];
        let changes = changes_of(&table, &rows);
        let placed = Placed::of(&table, changes, Filling::Current, state.mirrors());
        let placed = placed.await.unwrap();
        assert_eq!(
            show(placed.batch()),
            [
                "upsert Int(1) Text(\"one\") Int(11)",
                "upsert Int(2) Null Int(21)",
                "upsert Int(3) Text(\"three\") Int(30)",
                "upsert Int(3) Text(\"three\") Int(31)",
                "upsert Int(3) Text(\"three\") Int(32)",
                "upsert Int(1) Text(\"uno\") Int(12)",
                "upsert Int(1) Text(\"uno\") Int(13)",
                "delete Int(2)",
                "insert Int(2) Text(\"two\") Int(22)",
                "upsert Int(2) Text(\"two\") Int(23)",
                "delete Int(1)",
                "insert Int(4) Text(\"uno\") Int(14)",
            ]
        );
        placed.apply(state.mirrors_mut());
        let later = changes_of(&table, &[(Upsert, 3, LeftOut, 33)]);
        let later = Placed::of(&table, later, Filling::Current, state.mirrors());
        let later = later.await.unwrap();
        assert_eq!(
            show(later.batch()),
            ["upsert Int(3) Text(\"three\") Int(33)"]
        );
        later.apply(state.mirrors_mut());
        assert_eq!(
            mirror(&mut state, &table).await,
            [
                "insert Int(2) Text(\"two\") Int(23)",
                "insert Int(3) Text(\"three\") Int(33)",
                "insert Int(4) Text(\"uno\") Int(14)",
            ]
        );
    }

    /// The four places where a row can be, with rows that nobody else has: the ids 1 to 5 are
    /// in the file, 2 to 5 in the save that runs, 3 to 5 in what came since, and 4 and 5 will
    /// be in the batch.
    async fn everywhere() -> (State, Mirrored, Gate) {
        let source = source_of_notes();
        let (mut state, gate) = held_state_at(&source, 0x10).await;
        let table = mirrored(&source.plan, state.saved()).pop().unwrap();
        let rows = |note, ids: std::ops::RangeInclusive<i64>| -> Vec<Row> {
            ids.map(|id| (Insert, id, Is(note), id)).collect()
        };
        put(&mut state, &table, &rows("in the file", 1..=5));
        gate.open();
        save_all(&mut state).await;
        put(&mut state, &table, &rows("in the save", 2..=5));
        state.begin_save(at(0x100), Vec::new());
        put(&mut state, &table, &rows("since", 3..=5));
        (state, table, gate)
    }

    /// Lets the save of `everywhere` end, and it fails: nobody looks at the file any more.
    async fn end(mut state: State, gate: Gate) {
        gate.fail();
        state.save_done().await.unwrap_err();
    }

    #[tokio::test]
    async fn values_come_from_the_row_just_before() {
        let (state, table, gate) = everywhere().await;
        let rows = [
            (Upsert, 4, Is("in the batch"), 4),
            (Upsert, 5, Is("not this one"), 5),
            (Upsert, 5, Is("in the batch"), 5),
            (Upsert, 1, LeftOut, 10),
            (Upsert, 2, LeftOut, 20),
            (Upsert, 3, LeftOut, 30),
            (Upsert, 4, LeftOut, 40),
            // under its old key
            (Delete, 5, Null, 0),
            (Insert, 6, LeftOut, 50),
        ];
        let changes = changes_of(&table, &rows);
        let placed = Placed::of(&table, changes, Filling::Current, state.mirrors());
        let placed = placed.await.unwrap();
        assert_eq!(
            show(placed.batch())[3..],
            [
                "upsert Int(1) Text(\"in the file\") Int(10)",
                "upsert Int(2) Text(\"in the save\") Int(20)",
                "upsert Int(3) Text(\"since\") Int(30)",
                "upsert Int(4) Text(\"in the batch\") Int(40)",
                "delete Int(5)",
                "insert Int(6) Text(\"in the batch\") Int(50)",
            ]
        );
        end(state, gate).await;
    }

    /// The rows before those at `rows`, and to which row of the batch each belongs.
    async fn before(
        placed: &Placed<'_>,
        rows: impl IntoIterator<Item = usize>,
        state: &State,
    ) -> Vec<(usize, String)> {
        let rows = rows.into_iter().collect();
        let (before, of) = placed.before(&rows, state.mirrors()).await.unwrap();
        assert_eq!(before.num_rows(), of.len());
        of.into_iter().zip(show(&before)).collect()
    }

    #[tokio::test]
    async fn the_row_before_is_the_one_just_before() {
        let (state, table, gate) = everywhere().await;
        let rows = [
            (Upsert, 1, Null, 10),
            (Upsert, 2, Null, 20),
            (Delete, 3, Null, 0),
            // moved, and then changed under its new key
            (Delete, 4, Null, 0),
            (Insert, 6, Is("in the batch"), 60),
            (Upsert, 6, Null, 61),
            // where there is none, never was, or none is left
            (Upsert, 9, Null, 90),
            (Delete, 8, Null, 0),
            (Delete, 3, Null, 0),
        ];
        let placed = Placed::whole(&table, changes_of(&table, &rows).batch, state.mirrors());
        let expected = [
            (0, "insert Int(1) Text(\"in the file\") Int(1)"),
            (1, "insert Int(2) Text(\"in the save\") Int(2)"),
            (2, "insert Int(3) Text(\"since\") Int(3)"),
            (3, "insert Int(4) Text(\"since\") Int(4)"),
            (5, "insert Int(6) Text(\"in the batch\") Int(60)"),
        ];
        let expected = expected.map(|(row, text)| (row, text.to_string()));
        assert_eq!(before(&placed, 0..rows.len(), &state).await, expected);
        // Only what is asked for comes back.
        assert_eq!(
            before(&placed, [1, 5, 8], &state).await,
            [expected[1].clone(), expected[4].clone()]
        );
        assert_eq!(before(&placed, [], &state).await, []);
        end(state, gate).await;
    }

    #[tokio::test]
    async fn a_chain_of_moved_rows_keeps_each_rows_value() {
        let (mut state, table) = notes().await;
        let rows = [
            (Insert, 1, Is("one"), 10),
            (Insert, 2, Is("two"), 20),
            (Insert, 3, Is("three"), 30),
        ];
        put(&mut state, &table, &rows);
        let rows = [
            (Delete, 3, Null, 0),
            (Insert, 4, LeftOut, 31),
            (Delete, 2, Null, 0),
            (Insert, 3, LeftOut, 21),
            (Delete, 1, Null, 0),
            (Insert, 2, LeftOut, 11),
        ];
        let changes = changes_of(&table, &rows);
        let placed = Placed::of(&table, changes, Filling::Current, state.mirrors());
        let placed = placed.await.unwrap();
        // Each delete has the row that was moved, not the one that comes to its key.
        let moved = [
            (0, "insert Int(3) Text(\"three\") Int(30)".to_string()),
            (2, "insert Int(2) Text(\"two\") Int(20)".to_string()),
            (4, "insert Int(1) Text(\"one\") Int(10)".to_string()),
        ];
        assert_eq!(before(&placed, [0, 2, 4], &state).await, moved);
        placed.apply(state.mirrors_mut());
        assert_eq!(
            mirror(&mut state, &table).await,
            [
                "insert Int(2) Text(\"one\") Int(11)",
                "insert Int(3) Text(\"two\") Int(21)",
                "insert Int(4) Text(\"three\") Int(31)",
            ]
        );
    }

    #[tokio::test]
    async fn a_row_before_that_is_none_of_the_tables_is_damage() {
        let (mut state, table) = notes().await;
        let name = state.mirrors().key(0, &RowKey(vec![KeyValue::Int(5)]));
        state.mirrors_mut().put(name, "s3cret".into());
        let changes = changes_of(&table, &[(Delete, 5, Null, 0)]);
        let placed = Placed::whole(&table, changes.batch, state.mirrors());
        let before = placed.before(&BTreeSet::from([0]), state.mirrors()).await;
        assert_eq!(before.unwrap_err(), state.mirrors().unreadable());
    }

    /// Nothing of the batch is applied then.
    #[tokio::test]
    async fn a_value_left_out_of_an_unknown_row_is_r2() {
        let (mut state, table) = notes().await;
        put(&mut state, &table, &[(Insert, 1, Is("one"), 10)]);
        for rows in [
            // no such row, none any more, and none under the old key
            &[(Upsert, 2, LeftOut, 20)][..],
            &[(Delete, 1, Null, 0), (Upsert, 1, LeftOut, 11)],
            &[(Delete, 3, Null, 0), (Insert, 2, LeftOut, 10)],
        ] {
            let changes = changes_of(&table, rows);
            let placed = Placed::of(&table, changes, Filling::Current, state.mirrors()).await;
            let Err(error) = placed else {
                panic!("a value was made up: {rows:?}");
            };
            let error = error.error(&table, || "0/16B3748".to_string());
            let EngineError::<FakeError, FakeError>::Row(error) = error else {
                panic!("{error:?}");
            };
            let expected = RowUnknown {
                table: TableName::parse("public.notes").unwrap(),
                why: Mismatch::NotInTheState,
                at: "0/16B3748".to_string(),
            };
            assert_eq!(error, expected);
        }

        // A row in the mirror that is none of the table's.
        let name = state.mirrors().key(0, &RowKey(vec![KeyValue::Int(5)]));
        state.mirrors_mut().put(name, "s3cret".into());
        let changes = changes_of(&table, &[(Upsert, 5, LeftOut, 50)]);
        let placed = Placed::of(&table, changes, Filling::Current, state.mirrors()).await;
        let Err(error) = placed else {
            panic!("a row that cannot be read was taken");
        };
        let at = || panic!("only an R2 says where it is");
        let EngineError::<FakeError, FakeError>::State(error) = error.error(&table, at) else {
            panic!("the file is damaged");
        };
        assert_eq!(error, state.mirrors().unreadable());
    }

    /// Step 2 marks what it does not know, and the batch has a NULL in its place.
    #[tokio::test]
    #[should_panic(expected = "a row of the batch has a missing value")]
    async fn no_model_gets_a_batch_with_a_missing_value() {
        let (state, table) = notes().await;
        let changes = changes_of(&table, &[(Upsert, 1, LeftOut, 10)]);
        let by = &transaction("t1");
        let filling = Filling::CatchingUp { round: 1, by };
        let placed = Placed::of(&table, changes, filling, state.mirrors()).await;
        placed.unwrap().batch();
    }

    fn transaction(name: &str) -> TransactionId {
        TransactionId(name.into())
    }

    /// The row with this id in the mirror as it is now, as `one 10`, and what its mark says.
    async fn row_of(state: &State, table: &Mirrored, id: i64) -> String {
        let name = state
            .mirrors()
            .key(table.place, &RowKey(vec![KeyValue::Int(id)]));
        let row = state.mirrors().rows(std::slice::from_ref(&name)).await;
        let mut shown = match row.unwrap().remove(0) {
            None => "none".to_string(),
            Some(row) => {
                let values = table.form.read(&row).unwrap();
                assert_eq!(values[1], ValueRef::Int(id));
                let value = |column: usize| match &values[column] {
                    ValueRef::Text(text) => text.to_string(),
                    ValueRef::Int(n) => n.to_string(),
                    _ => "-".to_string(),
                };
                format!("{} {}", value(0), value(2))
            }
        };
        if let Some(Mark {
            columns,
            changed_by: TransactionId(by),
        }) = state.mirrors().marks().get(&name)
        {
            let by = String::from_utf8(by.clone()).unwrap();
            shown += &format!(", {columns:?} missing since {by}");
        }
        shown
    }

    /// The state in this round of step 2. The mirror has the row 1 whole. In 2 the note is
    /// missing, and in 3 the n too, since `t0`. After the first round, 4 is whole and was read
    /// again in this one.
    async fn catching_up(round: u32) -> (State, Mirrored) {
        let (mut state, table) = notes().await;
        state.read_ended(at(0x20)).await.unwrap();
        let rows = [
            (Insert, 1, Is("one"), 10),
            (Insert, 2, Null, 20),
            (Insert, 3, Null, OMITTED),
            (Insert, 4, Is("four"), 40),
        ];
        put(&mut state, &table, &rows);
        let name = |id| {
            state
                .mirrors()
                .key(table.place, &RowKey(vec![KeyValue::Int(id)]))
        };
        let names = [2, 3, 4].map(name);
        for (name, columns) in names.iter().zip([&[0][..], &[0, 2]]) {
            let mark = Mark {
                columns: columns.iter().copied().collect(),
                changed_by: transaction("t0"),
            };
            state.mirrors_mut().mark(name.clone(), Some(mark));
        }
        for this in 2..=round {
            let read = match this == round {
                true => BTreeSet::from([names[2].clone()]),
                false => BTreeSet::new(),
            };
            state.read_again(read, at(0x20)).await.unwrap();
        }
        (state, table)
    }

    #[tokio::test]
    async fn in_step_2_what_cannot_be_known_is_marked() {
        let gone = |id| (Delete, id, Null, 0);
        let every_round = &[1, 2, 3][..];
        let later = &every_round[1..];
        for (rounds, rows, id, expected) in [
            // the same key: in the mirror, marked there, and not there
            (every_round, &[(Upsert, 1, LeftOut, 11)][..], 1, "one 11"),
            (every_round, &[(Upsert, 4, LeftOut, 41)], 4, "four 41"),
            (
                every_round,
                &[(Upsert, 2, LeftOut, 21)],
                2,
                "- 21, {0} missing since t1",
            ),
            (
                every_round,
                &[(Upsert, 9, LeftOut, 90)],
                9,
                "- 90, {0} missing since t1",
            ),
            // Each value is by itself.
            (every_round, &[(Upsert, 1, LeftOut, OMITTED)], 1, "one 10"),
            (
                every_round,
                &[(Upsert, 3, LeftOut, 31)],
                3,
                "- 31, {0} missing since t1",
            ),
            (
                every_round,
                &[(Upsert, 3, Is("three"), OMITTED)],
                3,
                "three -, {2} missing since t1",
            ),
            (every_round, &[(Upsert, 3, Null, 32)], 3, "- 32"),
            // a row that an earlier change of the batch made, marked, or deleted
            (
                every_round,
                &[(Upsert, 2, Is("two"), 21), (Upsert, 2, LeftOut, 22)],
                2,
                "two 22",
            ),
            (
                every_round,
                &[(Upsert, 9, LeftOut, 90), (Upsert, 9, LeftOut, 91)],
                9,
                "- 91, {0} missing since t1",
            ),
            (
                every_round,
                &[gone(1), (Upsert, 1, LeftOut, 11)],
                1,
                "- 11, {0} missing since t1",
            ),
            (every_round, &[(Upsert, 9, LeftOut, 90), gone(9)], 9, "none"),
            // The first round never takes a value from the old key's row.
            (
                &[1],
                &[gone(1), (Insert, 5, LeftOut, 11)],
                5,
                "- 11, {0} missing since t1",
            ),
            (
                &[1],
                &[
                    (Upsert, 1, Is("uno"), 11),
                    gone(1),
                    (Insert, 5, LeftOut, 12),
                ],
                5,
                "- 12, {0} missing since t1",
            ),
            // A later one does,
            (later, &[gone(1), (Insert, 5, LeftOut, 11)], 5, "one 11"),
            (
                later,
                &[
                    (Upsert, 1, Is("uno"), 11),
                    gone(1),
                    (Insert, 5, LeftOut, 12),
                ],
                5,
                "uno 12",
            ),
            (
                later,
                &[
                    gone(1),
                    (Insert, 5, LeftOut, 11),
                    (Insert, 1, Is("new"), 12),
                    gone(5),
                    (Insert, 6, LeftOut, OMITTED),
                ],
                6,
                "one 11",
            ),
            // unless there is none,
            (
                later,
                &[gone(9), (Insert, 5, LeftOut, 90)],
                5,
                "- 90, {0} missing since t1",
            ),
            (
                later,
                &[(Upsert, 6, Is("six"), 60), (Insert, 5, LeftOut, 50)],
                5,
                "- 50, {0} missing since t1",
            ),
            // it was read again in this round, whatever happened to that key since,
            (
                later,
                &[gone(4), (Insert, 5, LeftOut, OMITTED)],
                5,
                "- -, {0, 2} missing since t1",
            ),
            (
                later,
                &[
                    gone(4),
                    (Insert, 4, Is("new"), 41),
                    gone(4),
                    (Insert, 5, LeftOut, 42),
                ],
                5,
                "- 42, {0} missing since t1",
            ),
            // or it lacks this value.
            (
                later,
                &[gone(2), (Insert, 5, LeftOut, OMITTED)],
                5,
                "- 20, {0} missing since t1",
            ),
        ] {
            for &round in rounds {
                let (mut state, table) = catching_up(round).await;
                let by = &transaction("t1");
                let filling = Filling::CatchingUp { round, by };
                let changes = changes_of(&table, rows);
                let placed = Placed::of(&table, changes, filling, state.mirrors()).await;
                placed.unwrap().apply(state.mirrors_mut());
                let found = row_of(&state, &table, id).await;
                assert_eq!(found, expected, "round {round}: {rows:?}");
                // what no change was about
                if !rows.iter().any(|row| row.1 == 3) {
                    let other = row_of(&state, &table, 3).await;
                    assert_eq!(other, "- -, {0, 2} missing since t0");
                }
            }
        }
    }

    #[tokio::test]
    async fn only_rows_under_their_own_keys_are_taken_from_a_mirror() {
        let (state, table) = notes().await;
        let name = |id: i64| state.mirrors().key(0, &RowKey(vec![KeyValue::Int(id)]));
        let row = |note, id: ValueRef| {
            let values = [ValueRef::Text(note), id, ValueRef::Null];
            Bytes::from(table.form.write(&values))
        };
        let good = [
            (name(1), row("one", ValueRef::Int(1))),
            (name(2), row("two", ValueRef::Int(2))),
        ];
        let rows = table.rows(&good).unwrap();
        assert_eq!(
            show(&rows),
            [
                "insert Int(1) Text(\"one\") Null",
                "insert Int(2) Text(\"two\") Null"
            ]
        );
        for bad in [
            (name(3), Bytes::from_static(b"s3cret")),
            // of another row, no key of the table, and a key without its value
            (name(3), row("four", ValueRef::Int(4))),
            (
                Bytes::from_static(b"\0\0\0\0s3cret"),
                row("one", ValueRef::Int(1)),
            ),
            (name(3), row("three", ValueRef::Null)),
        ] {
            let page = [good[0].clone(), bad];
            assert!(table.rows(&page).is_none(), "{:?}", page[1]);
        }

        let key = RowKey(vec![KeyValue::Int(7)]);
        assert_eq!(table.key(&key.to_bytes()), Some(key));
        assert_eq!(table.key(b"s3cret"), None);
    }

    #[tokio::test]
    async fn tables_are_in_the_plans_order_and_know_their_places() {
        let mut source = FakeSource::new(&Recorder::new(), 0x10);
        source.plan = plan(
            &["a", "a b"],
            &[
                ("one", "select id from a"),
                ("two", "select id from \"a b\""),
            ],
        );
        let state = state_at(&source, 0x10, None).await;
        let names = state.saved().tables.iter().map(|table| &table.table[..]);
        assert!(names.eq(["public.\"a b\"", "public.a"]));
        let tables = mirrored(&source.plan, state.saved());
        let found = tables
            .iter()
            .map(|table| (table.shape.table.recorded(), table.place));
        let found: Vec<_> = found.collect();
        let expected = [("public.a", 1), ("public.\"a b\"", 0)];
        assert_eq!(
            found,
            expected.map(|(name, place)| (name.to_string(), place))
        );
    }
}
