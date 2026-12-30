//! The rows of a source's changes, made complete before a mirror or a model has them, and the
//! way of a row into its mirror and out of it.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;

use bytes::Bytes;

use crate::change::{ChangeBatch, ChangeBatchBuilder, Op, SourceChanges, ValueKind, ValueRef};
use crate::config::TableName;
use crate::fill::RowKey;
use crate::model::Plan;
use crate::row::RowForm;
use crate::source::TableShape;
use crate::start_over::StartsOver;
use crate::state::mirrors::Mirrors;
use crate::state::store::Entry;
use crate::state::{Saved, StateError};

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
/// alone, because an omitted value looks like a NULL in the batch. The mirrors are not kept
/// once the copies are written, so there is no row to take one from, and any is refused. `at`
/// is asked only for the error.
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

/// One of the plan's tables in the state.
pub(super) struct Mirrored {
    /// Its index in `Saved::tables`.
    pub place: usize,
    /// How its rows are written in the mirror.
    pub form: RowForm,
    pub shape: TableShape,
}

/// The plan's tables in its order. The state has them in the order of their recorded names,
/// in which `public."a b"` comes before `public.a`.
pub(super) fn mirrored(plan: &Plan, saved: &Saved) -> Vec<Mirrored> {
    let table = |shape: &TableShape| {
        let name = shape.table.recorded();
        let place = saved.tables.iter().position(|table| table.table == name);
        Mirrored {
            place: place.expect("the state's tables were compared with the plan's"),
            form: RowForm::new(&shape.columns),
            shape: shape.clone(),
        }
    };
    plan.tables.iter().map(table).collect()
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

    /// What a row of a batch is called in the mirror.
    fn name(&self, batch: &ChangeBatch, row: usize, mirrors: &Mirrors) -> Bytes {
        mirrors.key(self.place, &RowKey::of(batch, &self.shape.key, row))
    }

    fn values<'a>(&self, batch: &'a ChangeBatch, row: usize) -> Vec<ValueRef<'a>> {
        let columns = 0..self.shape.columns.len();
        columns.map(|column| batch.value(column, row)).collect()
    }
}

/// A source's batch with every value, and what it does to the mirror.
pub(super) struct Placed {
    pub batch: ChangeBatch,
    /// Each row's name in the mirror, and the row: `None` for a delete. In the batch's order.
    rows: Vec<(Bytes, Option<Bytes>)>,
}

/// Why a batch has no place in the mirror.
#[derive(Debug)]
pub(super) enum NotPlaced {
    /// It leaves out a value that nobody knows. It becomes a `RowUnknown`, by whoever knows
    /// the table and the position.
    Unknown,
    State(StateError),
}

impl Placed {
    /// `changes` with every value: an omitted one is the one of the row just before, which an
    /// earlier change of the batch may have made, or else is in the mirror. Must be awaited to
    /// its end, as `Mirrors::rows`.
    pub async fn of(
        table: &Mirrored,
        changes: SourceChanges,
        mirrors: &Mirrors,
    ) -> Result<Placed, NotPlaced> {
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
        // An insert lacks values only when its row had another key before.
        if lacking.keys().any(|&row| batch.op(row) == Op::Insert) {
            return Err(NotPlaced::Unknown);
        }
        // The rows that no earlier change of the batch made or deleted.
        let mut seen = HashSet::new();
        let asked = names.iter().enumerate();
        let asked = asked.filter(|(row, name)| seen.insert(*name) && lacking.contains_key(row));
        let asked: Vec<Bytes> = asked.map(|(_, name)| name.clone()).collect();
        let found = mirrors.rows(&asked).await.map_err(NotPlaced::State)?;
        // The newest version of each row, as the changes of the batch come.
        let mut newest: HashMap<Bytes, Option<Bytes>> = asked.into_iter().zip(found).collect();

        let mut whole = ChangeBatchBuilder::new(&table.shape.columns, &table.shape.key);
        let mut rows = Vec::with_capacity(names.len());
        for (row, name) in names.into_iter().enumerate() {
            let before;
            let mut values = table.values(&batch, row);
            if let Some(columns) = lacking.get(&row) {
                before = newest.get(&name).cloned().flatten();
                let before = before.as_ref().ok_or(NotPlaced::Unknown)?;
                let before = table.form.read(before);
                let before = before.ok_or_else(|| NotPlaced::State(mirrors.unreadable()))?;
                for &column in columns {
                    values[column] = before[column].clone();
                }
            }
            let op = batch.op(row);
            whole.push(op, &values);
            let written = (op != Op::Delete).then(|| Bytes::from(table.form.write(&values)));
            newest.insert(name.clone(), written.clone());
            rows.push((name, written));
        }
        Ok(Placed {
            batch: whole.finish(&table.shape.table),
            rows,
        })
    }

    /// The same for a batch that has every value already.
    pub fn whole(table: &Mirrored, batch: ChangeBatch, mirrors: &Mirrors) -> Placed {
        let row = |row| {
            let written = || Bytes::from(table.form.write(&table.values(&batch, row)));
            let written = (batch.op(row) != Op::Delete).then(written);
            (table.name(&batch, row, mirrors), written)
        };
        Placed {
            rows: (0..batch.num_rows()).map(row).collect(),
            batch,
        }
    }

    pub fn apply(self, mirrors: &mut Mirrors) {
        for (name, row) in self.rows {
            match row {
                Some(row) => mirrors.put(name, row),
                None => mirrors.delete(name),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::fake::{FakeSource, Recorder, plan, state_at};
    use super::*;
    use crate::change::ColumnSpec;
    use crate::fill::KeyValue;
    use crate::model::plan_over;
    use crate::position::at;
    use crate::state::State;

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

    /// The state of a pipeline of `public.notes (note text, id bigint, n bigint)`, whose key
    /// is `id`, and that table.
    async fn notes() -> (State, Mirrored) {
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
        let state = state_at(&source, 0x10, None).await;
        let table = mirrored(&source.plan, state.saved()).pop().unwrap();
        (state, table)
    }

    /// What a value of a change is.
    #[derive(Clone, Copy)]
    enum Sent {
        Is(&'static str),
        Null,
        LeftOut,
    }
    use Sent::{Is, LeftOut, Null};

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
            let n = match op {
                Op::Delete => ValueRef::Null,
                _ => ValueRef::Int(*n),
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
        let position = at(super::super::fake::number_of(state.saved().position) + 1);
        // Only the fake source remembers something.
        let remembered = crate::source::RecordChange::Put {
            key: b"saved".to_vec(),
            value: position.to_bytes().to_vec(),
        };
        state.save(position, vec![remembered]).await.unwrap();
        show(&super::super::fake::mirror_of(state, table).await)
    }

    use Op::{Delete, Insert, Upsert};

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
        let placed = Placed::of(&table, changes, state.mirrors()).await.unwrap();
        assert_eq!(show(&placed.batch), sent);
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
        let before = Placed::of(&table, changes_of(&table, &before), state.mirrors()).await;
        before.unwrap().apply(state.mirrors_mut());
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
        ];
        let placed = Placed::of(&table, changes_of(&table, &rows), state.mirrors());
        let placed = placed.await.unwrap();
        assert_eq!(
            show(&placed.batch),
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
            ]
        );
        placed.apply(state.mirrors_mut());
        let later = changes_of(&table, &[(Upsert, 3, LeftOut, 33)]);
        let later = Placed::of(&table, later, state.mirrors()).await.unwrap();
        assert_eq!(
            show(&later.batch),
            ["upsert Int(3) Text(\"three\") Int(33)"]
        );
        later.apply(state.mirrors_mut());
        assert_eq!(
            mirror(&mut state, &table).await,
            [
                "insert Int(1) Text(\"uno\") Int(13)",
                "insert Int(2) Text(\"two\") Int(23)",
                "insert Int(3) Text(\"three\") Int(33)",
            ]
        );
    }

    /// Nothing of the batch is applied then.
    #[tokio::test]
    async fn an_omitted_value_that_nobody_knows_has_no_place() {
        let (mut state, table) = notes().await;
        let before = [(Insert, 1, Is("one"), 10)];
        let before = Placed::of(&table, changes_of(&table, &before), state.mirrors()).await;
        before.unwrap().apply(state.mirrors_mut());
        for rows in [
            // no such row, none any more, and one whose key changed
            &[(Upsert, 2, LeftOut, 20)][..],
            &[(Delete, 1, Null, 0), (Upsert, 1, LeftOut, 11)],
            &[(Delete, 1, Null, 0), (Insert, 2, LeftOut, 10)],
        ] {
            let placed = Placed::of(&table, changes_of(&table, rows), state.mirrors()).await;
            assert!(matches!(placed, Err(NotPlaced::Unknown)));
        }

        // A row in the mirror that is none of the table's.
        let name = state.mirrors().key(0, &RowKey(vec![KeyValue::Int(5)]));
        state.mirrors_mut().put(name, "s3cret".into());
        let changes = changes_of(&table, &[(Upsert, 5, LeftOut, 50)]);
        let placed = Placed::of(&table, changes, state.mirrors()).await;
        let Err(NotPlaced::State(error)) = placed else {
            panic!("a row that cannot be read was taken");
        };
        assert_eq!(error, state.mirrors().unreadable());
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
