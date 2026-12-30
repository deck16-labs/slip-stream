//! The mirrors: the rows of each source table by their keys, and which of them have missing
//! values. A change waits in memory until a save takes it into the file.

use std::collections::{BTreeMap, BTreeSet};
use std::iter;
use std::mem;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;

use super::checksum::{with_checksum, without_checksum};
use super::store::{Entry, Store, Table, Write};
use super::{Reader, StateError, blocking, following, problem, unreadable};
use crate::fill::RowKey;
use crate::model::RecordedTable;
use crate::source::TransactionId;

/// Every row, under the number of its mirror and then its key: the row's bytes, as
/// `crate::row` has them, and then the checksum that `checksum` adds. Only the file has that.
pub(super) const MIRRORS: Table = "mirrors";
/// The marks, each under the same as its row.
pub(super) const MISSING: Table = "missing";
/// The rows that were read again in this round, under the same. They have no value here.
pub(super) const AGAIN: Table = "again";

/// What `Mirrors::waiting` counts for each changed row beside its key and the row itself: the
/// map's entry and what the allocations round up to. Measured with 500,000 rows, that was 106
/// bytes a row for keys at random, and 130 for keys in order.
const BOOKKEEPING: usize = 128;

/// The mirrors as they are now: what the file has, over it the rows of the save that runs,
/// and over those the changes since. `place` is an index into `Saved::tables`.
pub struct Mirrors {
    path: PathBuf,
    store: Arc<dyn Store>,
    /// The number of each mirror, by its place.
    numbers: Vec<u32>,
    /// The changes since the last save began.
    since: Layer,
    /// Those that the save writes which runs. Until it is done, nobody knows whether the file
    /// has them.
    saving: Option<Arc<Layer>>,
    /// The marks as they are now.
    marks: BTreeMap<Bytes, Mark>,
    /// The rows that were read again in this round.
    read_again: BTreeSet<Bytes>,
}

/// A row whose values in `columns` are missing: they are NULL in the mirror.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mark {
    /// Indices into the table's columns.
    pub columns: BTreeSet<usize>,
    pub changed_by: TransactionId,
}

impl Mirrors {
    /// Those of a file that has no rows yet.
    pub(super) fn empty(path: &Path, store: &Arc<dyn Store>, numbers: Vec<u32>) -> Mirrors {
        Mirrors {
            path: path.to_path_buf(),
            store: store.clone(),
            numbers,
            since: Layer::default(),
            saving: None,
            marks: BTreeMap::new(),
            read_again: BTreeSet::new(),
        }
    }

    /// Those of a file with these tables. Reads the marks, but no row: there can be
    /// gigabytes of them.
    pub(super) fn open(
        path: &Path,
        store: &Arc<dyn Store>,
        numbers: Vec<u32>,
        tables: &[RecordedTable],
    ) -> Result<Mirrors, StateError> {
        let reader = Reader {
            path,
            store: &**store,
        };
        // How many columns the row with this key has. `None` for a key of no mirror.
        let columns_of = |key: &[u8]| {
            let number = number_of(key)?;
            let place = numbers.iter().position(|n| *n == number)?;
            Some(tables[place].columns.len())
        };
        let marks = reader.entries(MISSING, |key, value| {
            let columns = columns_of(&key)?;
            let mark = Mark::from_bytes(value)?;
            let fits = mark.columns.iter().all(|column| *column < columns);
            fits.then_some((key, mark))
        })?;
        let read_again = reader.entries(AGAIN, |key, value| {
            columns_of(&key)?;
            value.is_empty().then_some(key)
        })?;
        Ok(Mirrors {
            marks: marks.into_iter().collect(),
            read_again: read_again.into_iter().collect(),
            ..Mirrors::empty(path, store, numbers)
        })
    }

    /// What `key` is called in the file: the mirror's number, then the key.
    pub fn key(&self, place: usize, key: &RowKey) -> Bytes {
        let number = self.numbers[place].to_be_bytes();
        [&number[..], &key.to_bytes()].concat().into()
    }

    /// The key in such a name, as `RowKey::to_bytes` gave it.
    pub fn row_key(key: &Bytes) -> &[u8] {
        &key[size_of::<u32>()..]
    }

    /// The newest version of each row, `None` where there is none. Reads the file, on a
    /// thread of its own, only for those that are not in memory. When one of them is damaged,
    /// that is `unreadable`, and none comes. Must be awaited to its end: that thread keeps the
    /// file locked.
    pub async fn rows(&self, keys: &[Bytes]) -> Result<Vec<Option<Bytes>>, StateError> {
        let mut rows = Vec::with_capacity(keys.len());
        // The keys that only the file knows, and where they are in `keys`.
        let (mut asked, mut at) = (Vec::new(), Vec::new());
        for (index, key) in keys.iter().enumerate() {
            let in_memory = self.layers().find_map(|layer| layer.version(key));
            if in_memory.is_none() {
                asked.push(key.clone());
                at.push(index);
            }
            rows.push(in_memory.flatten().cloned());
        }
        if !asked.is_empty() {
            let store = self.store.clone();
            let found = blocking(move || {
                let found = asked.iter().zip(store.get(MIRRORS, &asked)?);
                let row = |(name, value): (&Bytes, Option<Bytes>)| match value {
                    Some(value) => without_checksum(name, &value).map(Some),
                    None => Some(None),
                };
                Ok(found.map(row).collect::<Option<Vec<_>>>())
            });
            let found = found.await.map_err(problem(&self.path, "read"))?;
            let found = found.ok_or_else(|| self.unreadable())?;
            for (index, row) in at.into_iter().zip(found) {
                rows[index] = row;
            }
        }
        Ok(rows)
    }

    /// At most `limit` rows of the file after `after`, in the order of their keys. `after` is
    /// what `key` gave for this mirror: with another one's, the rows would be over too early,
    /// or not this mirror's. Only while nothing waits to be saved. Must be awaited to its end,
    /// as `rows`, and is refused as that is when a row is damaged.
    pub async fn page(
        &self,
        place: usize,
        after: Option<&Bytes>,
        limit: usize,
    ) -> Result<Vec<Entry>, StateError> {
        self.assert_saved();
        let number = self.numbers[place].to_be_bytes();
        assert!(
            after.is_none_or(|after| after.starts_with(&number)),
            "a page goes on after a row of another mirror"
        );
        let from = after.map_or(number.to_vec(), |after| following(after));
        let store = self.store.clone();
        let page = blocking(move || {
            let page = store.page(MIRRORS, &from, limit)?;
            // Those of the next mirror too: a damaged number can have put one of this one's there.
            let row = |(name, value): Entry| {
                let row = without_checksum(&name, &value)?;
                Some((name, row))
            };
            Ok(page.into_iter().map(row).collect::<Option<Vec<_>>>())
        });
        let page = page.await.map_err(problem(&self.path, "read"))?;
        let mut page = page.ok_or_else(|| self.unreadable())?;
        if page.iter().any(|(key, _)| number_of(key).is_none()) {
            return Err(self.unreadable());
        }
        // After its last row come those of the next mirror.
        let end = page.partition_point(|(key, _)| key.starts_with(&number));
        page.truncate(end);
        Ok(page)
    }

    /// The error for a row that is damaged or not one of its table, or whose key is not.
    pub fn unreadable(&self) -> StateError {
        unreadable(&self.path, MIRRORS)
    }

    /// Asserts that no row has a missing value.
    pub(super) fn assert_whole(&self) {
        assert!(
            self.marks.is_empty(),
            "a row of the mirrors has a missing value"
        );
    }

    /// Asserts that the file has every change.
    pub(super) fn assert_saved(&self) {
        assert!(
            self.layers().all(|layer| layer.0.is_empty()),
            "changes of the mirrors wait to be saved"
        );
    }

    pub fn put(&mut self, key: Bytes, row: Bytes) {
        self.change(key, Some(row));
    }

    pub fn delete(&mut self, key: Bytes) {
        self.change(key, None);
    }

    fn change(&mut self, key: Bytes, row: Option<Bytes>) {
        if self.marks.contains_key(&key) {
            self.mark(key.clone(), None);
        }
        self.since.of(&key).set(key, row);
    }

    /// Takes no time for the rows in the file: the next save deletes them.
    pub fn truncate(&mut self, place: usize) {
        let number = self.numbers[place];
        self.marks.retain(|key, _| number_of(key) != Some(number));
        let emptied = Changes {
            emptied: true,
            ..Changes::default()
        };
        self.since.0.insert(number, emptied);
    }

    /// About how many bytes of memory the changed rows take that are not known to be in the
    /// file: each its key, its newest version, and `BOOKKEEPING`. Those of the save that runs
    /// count until it is done, also when their mirror was emptied meanwhile.
    pub fn waiting(&self) -> usize {
        let changes = self.layers().flat_map(|layer| layer.0.values());
        changes.map(|changes| changes.bytes).sum()
    }

    /// What `waiting` counts for one changed row, `None` for a deleted one.
    pub fn size_of(key: &Bytes, row: Option<&Bytes>) -> usize {
        key.len() + BOOKKEEPING + row.map_or(0, Bytes::len)
    }

    /// The rows with missing values. Few, so they are all in memory.
    pub fn marks(&self) -> &BTreeMap<Bytes, Mark> {
        &self.marks
    }

    /// Those of one mirror, by the names of their rows, in order.
    pub fn marks_of(&self, place: usize) -> impl Iterator<Item = (&Bytes, &Mark)> {
        let number = self.numbers[place].to_be_bytes();
        let from = self.marks.range(Bytes::copy_from_slice(&number)..);
        from.take_while(move |(key, _)| key.starts_with(&number))
    }

    /// Says what is missing in a row from now on, until the row changes. `None` for nothing.
    pub fn mark(&mut self, key: Bytes, mark: Option<Mark>) {
        match &mark {
            Some(mark) => self.marks.insert(key.clone(), mark.clone()),
            None => self.marks.remove(&key),
        };
        self.since.of(&key).marks.insert(key, mark);
    }

    /// Whether the row was read again in this round.
    pub fn was_read_again(&self, key: &Bytes) -> bool {
        self.read_again.contains(key)
    }

    /// The file has these as the rows of this round, and no others.
    pub(super) fn set_read_again(&mut self, rows: BTreeSet<Bytes>) {
        self.read_again = rows;
    }

    /// What is in memory only, the newest first.
    fn layers(&self) -> impl Iterator<Item = &Layer> {
        iter::once(&self.since).chain(self.saving.as_deref())
    }

    /// Every change that waits, for a save that begins. Lookups go on finding them here
    /// until `save_done`. After a save that failed they stay, and no other may begin: it
    /// would leave them out.
    pub(super) fn begin_save(&mut self) -> Arc<Layer> {
        assert!(self.saving.is_none(), "the last save of the state failed");
        let layer = Arc::new(mem::take(&mut self.since));
        self.saving = Some(layer.clone());
        layer
    }

    /// The file has the changes that the last save took.
    pub(super) fn save_done(&mut self) {
        self.saving = None;
    }
}

/// The number of the mirror whose row has this key in the file.
fn number_of(key: &[u8]) -> Option<u32> {
    key.first_chunk().map(|number| u32::from_be_bytes(*number))
}

/// The changes between the beginnings of two saves, for each mirror that has any, by its
/// number.
#[derive(Default)]
pub(super) struct Layer(BTreeMap<u32, Changes>);

/// The changes of one mirror.
#[derive(Default)]
struct Changes {
    /// Whether the mirror was emptied. Then the changes here came after that, and nothing
    /// that the layers below have of the mirror counts.
    emptied: bool,
    /// The newest version of each row that changed. `None` for one that was deleted.
    rows: BTreeMap<Bytes, Option<Bytes>>,
    /// The same for the marks.
    marks: BTreeMap<Bytes, Option<Mark>>,
    /// About how much memory `rows` takes.
    bytes: usize,
}

impl Layer {
    /// The changes of the mirror that has this key.
    fn of(&mut self, key: &[u8]) -> &mut Changes {
        let number = number_of(key).expect("a key begins with its mirror's number");
        self.0.entry(number).or_default()
    }

    /// The newest version of a row here, which is `None` when there is no such row any more.
    /// `None` outside when only the layers below know.
    fn version(&self, key: &Bytes) -> Option<Option<&Bytes>> {
        let changes = self.0.get(&number_of(key)?)?;
        match changes.rows.get(key) {
            Some(row) => Some(row.as_ref()),
            None => changes.emptied.then_some(None),
        }
    }

    /// Adds what to write for these changes. The rows are in key order, in which redb is much
    /// quicker. Each is copied, with its checksum behind it, so the rows of a save are in
    /// memory twice until it is done.
    pub(super) fn add_to(&self, writes: &mut Vec<Write>) {
        // There can be millions, and a list that grows by itself can take twice the memory.
        let most = |changes: &Changes| changes.rows.len() + changes.marks.len() + 2;
        writes.reserve_exact(self.0.values().map(most).sum());
        for (number, changes) in &self.0 {
            writes.extend(changes.emptied.then(|| delete_mirror(MIRRORS, *number)));
            let rows = changes.rows.iter();
            writes.extend(rows.map(|(key, row)| {
                let value = row.as_ref().map(|row| with_checksum(key, row));
                write(MIRRORS, key, value)
            }));
        }
        for (number, changes) in &self.0 {
            writes.extend(changes.emptied.then(|| delete_mirror(MISSING, *number)));
            let marks = changes.marks.iter();
            writes.extend(marks.map(|(key, mark)| {
                let mark = mark.as_ref().map(|mark| mark.to_bytes().into());
                write(MISSING, key, mark)
            }));
        }
    }
}

impl Changes {
    fn set(&mut self, key: Bytes, row: Option<Bytes>) {
        if let Some(before) = self.rows.get(&key) {
            self.bytes -= Mirrors::size_of(&key, before.as_ref());
        }
        self.bytes += Mirrors::size_of(&key, row.as_ref());
        self.rows.insert(key, row);
    }
}

/// Puts `value`, or deletes what is there.
fn write(table: Table, key: &Bytes, value: Option<Bytes>) -> Write {
    let key = key.clone();
    match value {
        Some(value) => Write::Put { table, key, value },
        None => Write::Delete { table, key },
    }
}

/// Deletes everything that `table` has of a mirror.
fn delete_mirror(table: Table, number: u32) -> Write {
    let bytes = |number: u32| Bytes::copy_from_slice(&number.to_be_bytes());
    Write::DeleteRange {
        table,
        from: bytes(number),
        to: number.checked_add(1).map(bytes),
    }
}

impl Mark {
    /// The transaction's id after its length, and then each column. Every number has two
    /// bytes, big-endian.
    fn to_bytes(&self) -> Vec<u8> {
        let number = |n: usize| {
            u16::try_from(n)
                .expect("two bytes are enough")
                .to_be_bytes()
        };
        let TransactionId(id) = &self.changed_by;
        let mut bytes = [&number(id.len())[..], id].concat();
        bytes.extend(self.columns.iter().flat_map(|column| number(*column)));
        bytes
    }

    /// `None` for anything that `to_bytes` does not give.
    fn from_bytes(bytes: &[u8]) -> Option<Mark> {
        let (length, rest) = bytes.split_first_chunk()?;
        let (id, columns) = rest.split_at_checked(u16::from_be_bytes(*length).into())?;
        let (columns, []) = columns.as_chunks() else {
            return None;
        };
        let columns = columns.iter().map(|n| u16::from_be_bytes(*n).into());
        let mark = Mark {
            columns: columns.collect(),
            changed_by: TransactionId(id.to_vec()),
        };
        // Its columns may be out of order, or there twice.
        (mark.to_bytes() == bytes).then_some(mark)
    }
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::Mutex;
    use std::sync::mpsc::{Receiver, Sender, channel};
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::super::store::{StoreError, Stores};
    use super::super::tests::{alter, open, other_pipeline, table};
    use super::super::{NewPipeline, RedbStores, State, StateDir, TABLES, put, table_to_json};
    use super::*;
    use crate::change::{ColumnSpec, ValueKind, ValueRef};
    use crate::engine::fake::{Entries, FakeSource, LIMIT, Recorder};
    use crate::engine::fake::{plan, save_all, state_at, state_from};
    use crate::fill::KeyValue;
    use crate::position::at;
    use crate::row::RowForm;

    /// Redb files that note how many keys each lookup asks them for. Each save waits twice
    /// for the test: before it writes, and once it is durable, before it returns.
    struct HeldStores {
        go: Arc<Mutex<Receiver<()>>>,
        durable: Sender<()>,
        lookups: Arc<Mutex<Vec<usize>>>,
    }

    struct HeldStore {
        store: Arc<dyn Store>,
        go: Arc<Mutex<Receiver<()>>>,
        durable: Sender<()>,
        lookups: Arc<Mutex<Vec<usize>>>,
    }

    impl HeldStores {
        fn hold(&self, store: Arc<dyn Store>) -> Arc<dyn Store> {
            Arc::new(HeldStore {
                store,
                go: self.go.clone(),
                durable: self.durable.clone(),
                lookups: self.lookups.clone(),
            })
        }
    }

    impl Stores for HeldStores {
        fn open(&self, path: &Path) -> Result<Option<Arc<dyn Store>>, StoreError> {
            Ok(RedbStores.open(path)?.map(|store| self.hold(store)))
        }

        fn make(&self, path: &Path, first: &[Write]) -> Result<Arc<dyn Store>, StoreError> {
            Ok(self.hold(RedbStores.make(path, first)?))
        }
    }

    impl HeldStore {
        /// Fails once the test is over, so that no thread outlasts it.
        fn wait(&self) -> Result<(), StoreError> {
            let go = self.go.lock().unwrap().recv();
            go.map_err(|_| StoreError::Io(io::Error::other("the test is over")))
        }
    }

    impl Store for HeldStore {
        fn get(&self, table: Table, keys: &[Bytes]) -> Result<Vec<Option<Bytes>>, StoreError> {
            self.lookups.lock().unwrap().push(keys.len());
            self.store.get(table, keys)
        }

        fn page(&self, table: Table, from: &[u8], limit: usize) -> Result<Vec<Entry>, StoreError> {
            self.store.page(table, from, limit)
        }

        fn save(&self, writes: &[Write]) -> Result<(), StoreError> {
            self.wait()?;
            self.store.save(writes)?;
            let _ = self.durable.send(());
            self.wait()
        }
    }

    const A: usize = 0;
    const B: usize = 1;
    const C: usize = 2;

    /// A state with the tables a, b, and c, whose key is `id`, in a real file.
    struct Kept {
        go: Sender<()>,
        durable: Receiver<()>,
        lookups: Arc<Mutex<Vec<usize>>>,
        /// `None` only while it is opened again.
        state: Option<State>,
        dir: StateDir,
        saves: u64,
        _folder: tempfile::TempDir,
    }

    impl Kept {
        /// The mirrors get these numbers, and not the ones of a new file.
        async fn with_numbers(numbers: [u32; 3]) -> Kept {
            let folder = tempfile::tempdir().unwrap();
            let tables = ["a", "b", "c"].map(|name| table(name, 1, &["id"]));
            let new = NewPipeline {
                tables: tables.to_vec(),
                ..other_pipeline()
            };
            let plain = StateDir::new(folder.path());
            drop(State::make(&plain, new).await.unwrap());
            let entries = tables.iter().zip(numbers);
            let entries = entries.map(|(t, n)| put(TABLES, &t.table, table_to_json(t, n)));
            alter(&plain, &entries.collect::<Vec<_>>());

            let ((go, wait), (durable, told)) = (channel(), channel());
            let lookups = Arc::default();
            let stores = HeldStores {
                go: Arc::new(Mutex::new(wait)),
                durable,
                lookups: Arc::clone(&lookups),
            };
            let dir = StateDir::kept_by(folder.path(), Arc::new(stores));
            Kept {
                go,
                durable: told,
                lookups,
                state: Some(open(&dir)),
                dir,
                saves: 0,
                _folder: folder,
            }
        }

        async fn new() -> Kept {
            Kept::with_numbers([0, 1, 2]).await
        }

        fn state(&mut self) -> &mut State {
            self.state.as_mut().unwrap()
        }

        fn mirrors(&self) -> &Mirrors {
            self.state.as_ref().unwrap().mirrors()
        }

        /// What the file calls the row of a mirror with this id.
        fn key(&self, place: usize, id: i64) -> Bytes {
            self.mirrors().key(place, &RowKey(vec![KeyValue::Int(id)]))
        }

        fn put(&mut self, place: usize, id: i64, row: &str) {
            let key = self.key(place, id);
            let row = Bytes::copy_from_slice(row.as_bytes());
            self.state().mirrors_mut().put(key, row);
        }

        fn delete(&mut self, place: usize, id: i64) {
            let key = self.key(place, id);
            self.state().mirrors_mut().delete(key);
        }

        fn truncate(&mut self, place: usize) {
            self.state().mirrors_mut().truncate(place);
        }

        fn mark(&mut self, place: usize, id: i64, mark: Option<Mark>) {
            let key = self.key(place, id);
            self.state().mirrors_mut().mark(key, mark);
        }

        /// The rows of a mirror with these ids, `-` for one that is not there.
        async fn rows(&self, place: usize, ids: &[i64]) -> Vec<String> {
            let keys: Vec<Bytes> = ids.iter().map(|id| self.key(place, *id)).collect();
            let rows = self.mirrors().rows(&keys).await.unwrap();
            let text = |row: Bytes| String::from_utf8(row.into()).unwrap();
            let rows = rows.into_iter();
            rows.map(|row| row.map_or("-".to_string(), text)).collect()
        }

        /// Begins a save, which waits before it writes.
        fn begin_save(&mut self) {
            self.saves += 1;
            let position = at(0x1000 + self.saves);
            self.state().begin_save(position, Vec::new());
        }

        /// The save that runs is durable then, and does not return yet.
        fn make_durable(&self) {
            self.go.send(()).unwrap();
            self.durable.recv_timeout(LIMIT).unwrap();
        }

        async fn end_save(&mut self) {
            self.go.send(()).unwrap();
            let position = at(0x1000 + self.saves);
            assert_eq!(self.state().save_done().await, Ok(Some(position)));
        }

        async fn save(&mut self) {
            self.begin_save();
            self.make_durable();
            self.end_save().await;
        }

        /// What was not saved is lost.
        fn reopen(&mut self) {
            assert!(!self.state().is_saving(), "its file is locked still");
            drop(self.state.take());
            self.state = Some(open(&self.dir));
        }

        /// How many keys each lookup since the last call asked the file for.
        fn lookups(&self) -> Vec<usize> {
            mem::take(&mut self.lookups.lock().unwrap())
        }
    }

    fn mark(columns: &[usize], changed_by: &[u8]) -> Mark {
        Mark {
            columns: columns.iter().copied().collect(),
            changed_by: TransactionId(changed_by.to_vec()),
        }
    }

    #[tokio::test]
    async fn a_row_is_called_by_its_mirrors_number_and_its_key() {
        let kept = Kept::with_numbers([7, 0, u32::MAX]).await;
        for (place, number) in [
            (A, [0, 0, 0, 7]),
            (B, [0, 0, 0, 0]),
            (C, [0xff, 0xff, 0xff, 0xff]),
        ] {
            let row_key = RowKey(vec![KeyValue::Int(1), KeyValue::Text("x".into())]);
            let key = kept.mirrors().key(place, &row_key);
            assert_eq!(key[..4], number);
            assert_eq!(key[4..], row_key.to_bytes());
            assert_eq!(Mirrors::row_key(&key), row_key.to_bytes());
        }
    }

    #[tokio::test]
    async fn a_lookup_finds_the_newest_version() {
        let mut kept = Kept::new().await;
        for id in 1..=6 {
            kept.put(A, id, "old");
            kept.put(B, id, "other");
        }
        kept.save().await;

        for id in [2, 4, 5, 7] {
            kept.put(A, id, "saving");
        }
        kept.delete(A, 3);
        kept.delete(A, 6);
        kept.begin_save();
        kept.put(A, 4, "first");
        kept.put(A, 4, "new");
        kept.delete(A, 5);
        kept.put(A, 6, "new");
        // that nobody has
        kept.delete(A, 9);
        // in the order they are asked for, also twice
        let ids = [7, 6, 1, 2, 3, 4, 5, 8, 9, 1, 4];
        let rows = [
            "saving", "new", "old", "saving", "-", "new", "-", "-", "-", "old", "new",
        ];
        assert_eq!(kept.rows(A, &ids).await, rows, "the save has not written");
        kept.make_durable();
        assert_eq!(kept.rows(A, &ids).await, rows, "the save is durable");
        kept.end_save().await;
        assert_eq!(kept.rows(A, &ids).await, rows, "the save is done");
        kept.begin_save();
        assert_eq!(kept.rows(A, &ids).await, rows, "the next save runs");
        kept.make_durable();
        kept.end_save().await;
        assert_eq!(kept.rows(A, &ids).await, rows, "all is in the file");
        kept.reopen();
        assert_eq!(kept.rows(A, &ids).await, rows, "after reopening");
        assert_eq!(
            kept.rows(B, &[1, 2, 3, 7]).await,
            ["other", "other", "other", "-"]
        );
    }

    #[tokio::test]
    async fn a_lookup_after_a_truncate_finds_only_what_came_after() {
        let mut kept = Kept::new().await;
        for id in 1..=5 {
            kept.put(A, id, "old");
            kept.put(B, id, "other");
        }
        kept.save().await;

        // over the file
        kept.put(A, 1, "gone");
        kept.truncate(A);
        kept.put(A, 2, "saving");
        kept.put(A, 3, "saving");
        let ids = [1, 2, 3, 4, 5];
        assert_eq!(
            kept.rows(A, &ids).await,
            ["-", "saving", "saving", "-", "-"]
        );
        kept.begin_save();
        assert_eq!(
            kept.rows(A, &ids).await,
            ["-", "saving", "saving", "-", "-"]
        );

        // over the save that runs, and twice
        kept.truncate(A);
        assert_eq!(kept.rows(A, &ids).await, ["-"; 5]);
        kept.put(A, 2, "gone");
        kept.truncate(A);
        kept.delete(A, 3);
        kept.delete(A, 4);
        kept.put(A, 4, "new");
        kept.put(A, 5, "gone");
        kept.delete(A, 5);
        let rows = ["-", "-", "-", "new", "-"];
        assert_eq!(kept.rows(A, &ids).await, rows, "the save has not written");
        kept.make_durable();
        assert_eq!(kept.rows(A, &ids).await, rows, "the save is durable");
        kept.end_save().await;
        assert_eq!(kept.rows(A, &ids).await, rows, "the save is done");
        kept.save().await;
        assert_eq!(kept.rows(A, &ids).await, rows, "all is in the file");
        kept.reopen();
        assert_eq!(kept.rows(A, &ids).await, rows, "after reopening");
        assert_eq!(kept.rows(B, &ids).await, ["other"; 5]);
    }

    /// The names of the rows in a mirror's file, by their ids, and the rows.
    async fn file(kept: &Kept, place: usize) -> Vec<(i64, String)> {
        let rows = kept.mirrors().page(place, None, 1000).await.unwrap();
        let row = |(key, row): Entry| {
            let id = i64::from_be_bytes(Mirrors::row_key(&key).try_into().unwrap()) ^ i64::MIN;
            assert_eq!(key, kept.key(place, id));
            (id, String::from_utf8(row.into()).unwrap())
        };
        rows.into_iter().map(row).collect()
    }

    fn rows<const N: usize>(rows: [(i64, &str); N]) -> Vec<(i64, String)> {
        rows.map(|(id, row)| (id, row.to_string())).to_vec()
    }

    /// The last number has no next one, up to which a mirror could be emptied.
    #[tokio::test]
    async fn a_truncate_and_new_rows_are_saved_in_that_order() {
        for numbers in [[0, 1, 2], [2, 1, 0], [u32::MAX, u32::MAX - 1, 0]] {
            let mut kept = Kept::with_numbers(numbers).await;
            for place in [A, B, C] {
                for id in 1..=3 {
                    kept.put(place, id, "old");
                }
            }
            kept.save().await;
            for place in [A, B, C] {
                kept.put(place, 2, "saving");
                kept.put(place, 4, "saving");
            }
            kept.begin_save();
            // one before the file has the save, and one after
            for place in [A, B] {
                kept.truncate(place);
                kept.put(place, 1, "gone");
                kept.truncate(place);
                kept.put(place, 4, "new");
                kept.put(place, 2, "new");
                if place == A {
                    kept.make_durable();
                }
            }
            kept.end_save().await;
            kept.save().await;
            kept.reopen();
            for place in [A, B] {
                assert_eq!(file(&kept, place).await, rows([(2, "new"), (4, "new")]));
            }
            let others = [(1, "old"), (2, "saving"), (3, "old"), (4, "saving")];
            assert_eq!(file(&kept, C).await, rows(others));
        }
    }

    #[tokio::test]
    async fn what_waits_is_counted_until_it_is_saved() {
        let mut kept = Kept::new().await;
        // the mirror's number, an id, and what keeping a row takes
        const KEY: usize = 4 + 8 + 128;
        let waiting = |kept: &Kept| kept.mirrors().waiting();
        assert_eq!(waiting(&kept), 0);
        kept.put(A, 1, "12345");
        kept.put(B, 1, "123");
        assert_eq!(waiting(&kept), 2 * KEY + 8);
        // Only the newest version waits.
        kept.put(A, 1, "1234567");
        assert_eq!(waiting(&kept), 2 * KEY + 10);
        kept.put(A, 1, "");
        assert_eq!(waiting(&kept), 2 * KEY + 3);
        kept.delete(B, 1);
        assert_eq!(waiting(&kept), 2 * KEY);
        kept.put(B, 1, "123");
        kept.delete(B, 2);
        assert_eq!(waiting(&kept), 3 * KEY + 3);

        kept.begin_save();
        assert_eq!(waiting(&kept), 3 * KEY + 3, "the save runs");
        kept.put(A, 1, "1");
        kept.put(B, 1, "1");
        assert_eq!(waiting(&kept), 5 * KEY + 5);
        // What the save writes is in memory all the same.
        kept.truncate(B);
        assert_eq!(waiting(&kept), 4 * KEY + 4);
        kept.put(B, 5, "12");
        assert_eq!(waiting(&kept), 5 * KEY + 6);
        kept.make_durable();
        assert_eq!(waiting(&kept), 5 * KEY + 6);
        kept.end_save().await;
        assert_eq!(waiting(&kept), 2 * KEY + 3, "the save is done");
        kept.save().await;
        assert_eq!(waiting(&kept), 0);
    }

    #[tokio::test]
    async fn a_page_has_the_next_rows_of_its_mirror() {
        for numbers in [[0, 1, 2], [u32::MAX, u32::MAX - 1, 0]] {
            let mut kept = Kept::with_numbers(numbers).await;
            for id in [3, -1, 2, 1, i64::MAX] {
                for place in [A, B] {
                    kept.put(place, id, &format!("{place} {id}"));
                }
            }
            kept.save().await;
            for place in [A, B] {
                let expected: Vec<Entry> = [-1, 1, 2, 3, i64::MAX]
                    .map(|id| (kept.key(place, id), format!("{place} {id}").into()))
                    .to_vec();
                for limit in [1, 2, 4, 5, 6, 100] {
                    let mut found: Vec<Entry> = Vec::new();
                    loop {
                        let after = found.last().map(|(key, _)| key);
                        let page = kept.mirrors().page(place, after, limit).await.unwrap();
                        assert!(page.len() <= limit);
                        if page.is_empty() {
                            break;
                        }
                        found.extend(page);
                    }
                    assert_eq!(found, expected, "{numbers:?}, {place}, {limit} at once");
                }
            }
            assert_eq!(kept.mirrors().page(C, None, 100).await, Ok(Vec::new()));
        }
    }

    #[tokio::test]
    async fn no_page_is_read_while_a_change_waits() {
        for call in 0..3 {
            let mut kept = Kept::new().await;
            match call {
                0 => kept.put(A, 1, "row"),
                1 => kept.truncate(A),
                _ => {
                    kept.put(A, 1, "row");
                    kept.begin_save();
                }
            }
            let page = tokio::spawn(async move { kept.mirrors().page(A, None, 1).await });
            let panic = page.await.unwrap_err().into_panic();
            let why = "changes of the mirrors wait to be saved";
            assert_eq!(panic.downcast_ref(), Some(&why), "{call}");
        }
    }

    /// Such an `after` would leave the mirror's own rows out, or bring others, and nobody
    /// would notice. The panic does not quote the key.
    #[tokio::test]
    async fn no_page_goes_on_after_a_row_of_another_mirror() {
        for (place, other) in [(A, B), (B, A)] {
            let kept = Kept::new().await;
            let after = kept.key(other, 1);
            let page = tokio::spawn(async move {
                let page = kept.mirrors().page(place, Some(&after), 1);
                page.await
            });
            let panic = page.await.unwrap_err().into_panic();
            let why = "a page goes on after a row of another mirror";
            assert_eq!(panic.downcast_ref(), Some(&why));
        }
    }

    #[tokio::test]
    async fn a_row_comes_back_from_the_file_as_it_went_in() {
        let column = ColumnSpec {
            name: "c".to_string(),
            kind: ValueKind::Text,
            size: None,
            source_type: None,
        };
        let form = RowForm::new(&[column.clone(), column]);
        let long = "é".repeat(2 * 1024 * 1024);
        let row = |values: [ValueRef<'_>; 2]| Bytes::from(form.write(&values));
        let rows = [
            row([ValueRef::Text(""), ValueRef::Text("")]),
            row([ValueRef::Null, ValueRef::Null]),
            row([ValueRef::Text(&long), ValueRef::Null]),
            row([ValueRef::Null, ValueRef::Text("last")]),
        ];
        let mut kept = Kept::new().await;
        let names = [1, 2, 3, 4].map(|id| kept.key(A, id));
        for (name, row) in names.iter().zip(&rows) {
            kept.state().mirrors_mut().put(name.clone(), row.clone());
        }
        let expected = rows.clone().map(Some);
        // not `assert_eq!`: the long one would fill the screen
        let in_memory = kept.mirrors().rows(&names).await.unwrap();
        assert!(in_memory == expected, "before the save");
        kept.save().await;
        kept.reopen();
        assert!(kept.mirrors().rows(&names).await.unwrap() == expected);
        let page = kept.mirrors().page(A, None, 9).await.unwrap();
        assert!(page.into_iter().eq(names.into_iter().zip(rows)));
    }

    /// The entries of a file in which mirrors 0 and 1 have these rows, each after its id.
    async fn file_with(mirrors: [&[(i64, &[u8])]; 2]) -> Entries {
        let mut source = FakeSource::new(&Recorder::new(), 0x10);
        let models = [("a_all", "select id from a"), ("b_all", "select id from b")];
        source.plan = plan(&["a", "b"], &models);
        let mut state = state_at(&source, 0x10, None).await;
        for (number, rows) in (0..).zip(mirrors) {
            for (id, row) in rows {
                let row = Bytes::copy_from_slice(row);
                state.mirrors_mut().put(name(number, *id), row);
            }
        }
        save_all(&mut state).await;
        source.recorder.files().pop().unwrap()
    }

    /// What the file calls the row of mirror `number` with this id.
    fn name(number: u32, id: i64) -> Bytes {
        let key = RowKey(vec![KeyValue::Int(id)]).to_bytes();
        [&number.to_be_bytes()[..], &key].concat().into()
    }

    /// Asserts that a file with these entries does not give row 1 of mirror 0, nor the one that
    /// is asked for with it. The error is the one for a row that is none of its table's.
    async fn assert_refused(file: Entries, what: &str) {
        let state = state_from(&Recorder::new(), file, None);
        let mirrors = state.mirrors();
        let rows = mirrors.rows(&[name(0, 2), name(0, 1)]).await;
        assert_eq!(rows, Err(mirrors.unreadable()), "{what}, by its key");
        for limit in [1, 9] {
            let page = mirrors.page(0, None, limit).await;
            assert_eq!(page, Err(mirrors.unreadable()), "{what}, in a page");
        }
    }

    #[tokio::test]
    async fn no_row_with_an_altered_byte_comes_back() {
        let long: Vec<u8> = (0..300).map(|n| n as u8).collect();
        // Of a short row each byte becomes every other one, so that each bit is altered alone.
        for (row, differences) in [
            (&b""[..], 1..=u8::MAX),
            (b"a row", 1..=u8::MAX),
            (&long, 0x5A..=0x5A),
        ] {
            let file = file_with([&[(1, row), (2, b"right")], &[]]).await;
            let value = &file[&(MIRRORS, name(0, 1))];
            assert_eq!(value.len(), row.len() + 4);
            let with = |value: Vec<u8>| {
                let mut file = file.clone();
                file.insert((MIRRORS, name(0, 1)), value.into());
                file
            };
            for at in 0..value.len() {
                for difference in differences.clone() {
                    let mut altered = value.to_vec();
                    altered[at] ^= difference;
                    let what = format!("byte {at} of {}, by {difference:#x}", value.len());
                    assert_refused(with(altered), &what).await;
                }
                let what = format!("the first {at} bytes of {}", value.len());
                assert_refused(with(value[..at].to_vec()), &what).await;
            }
        }
    }

    #[tokio::test]
    async fn no_row_comes_back_under_another_name() {
        let whole = file_with([&[(1, b"one"), (2, b"two")], &[(1, b"uno"), (2, b"two")]]).await;
        let value = |number: u32, id: i64| whole[&(MIRRORS, name(number, id))].clone();

        let mut exchanged = whole.clone();
        exchanged.insert((MIRRORS, name(0, 1)), value(0, 2));
        exchanged.insert((MIRRORS, name(0, 2)), value(0, 1));
        assert_refused(exchanged, "two rows with their values exchanged").await;

        let mut others = whole.clone();
        others.insert((MIRRORS, name(0, 1)), value(1, 1));
        assert_refused(others, "the row of the same key in another mirror").await;

        // The border between a row's name and its bytes, further on by up to the whole row, and
        // further back by up to its key.
        let whole_entry = [&name(0, 1)[..], &value(0, 1)].concat();
        let right = name(0, 1).len();
        for border in (4..=right + b"one".len()).filter(|border| *border != right) {
            let (moved_name, moved_value) = whole_entry.split_at(border);
            let [moved_name, moved_value] = [moved_name, moved_value].map(Bytes::copy_from_slice);
            let mut moved = whole.clone();
            moved.remove(&(MIRRORS, name(0, 1)));
            moved.insert((MIRRORS, moved_name), moved_value);
            let state = state_from(&Recorder::new(), moved, None);
            let page = state.mirrors().page(0, None, 9).await;
            assert_eq!(page, Err(state.mirrors().unreadable()), "{border}");
        }

        // The mirror's last row, and its number is another one now. Its page would only be
        // shorter.
        let mut moved = whole.clone();
        moved.remove(&(MIRRORS, name(0, 2)));
        moved.insert((MIRRORS, name(1, -2)), value(0, 2));
        let state = state_from(&Recorder::new(), moved, None);
        let page = state.mirrors().page(0, None, 9).await;
        assert_eq!(page, Err(state.mirrors().unreadable()));
    }

    #[tokio::test]
    async fn marks_come_back_after_reopening() {
        let mut kept = Kept::with_numbers([7, 6, 5]).await;
        let (first, second) = (mark(&[0], b"\0\x01"), mark(&[0], b""));
        kept.put(A, 1, "row");
        kept.mark(A, 1, Some(second.clone()));
        kept.mark(A, 1, Some(first.clone()));
        kept.put(B, 2, "row");
        kept.mark(B, 2, Some(second.clone()));
        let expected = |kept: &Kept| {
            let marks = [
                (kept.key(A, 1), first.clone()),
                (kept.key(B, 2), second.clone()),
            ];
            BTreeMap::from(marks)
        };
        assert_eq!(*kept.mirrors().marks(), expected(&kept));
        kept.save().await;
        assert_eq!(*kept.mirrors().marks(), expected(&kept));
        // This one is never saved.
        kept.mark(B, 2, None);
        assert_eq!(kept.mirrors().marks().len(), 1);
        kept.reopen();
        assert_eq!(*kept.mirrors().marks(), expected(&kept));

        kept.mark(B, 2, None);
        kept.save().await;
        kept.reopen();
        let left = BTreeMap::from([(kept.key(A, 1), first.clone())]);
        assert_eq!(*kept.mirrors().marks(), left);
        assert_eq!(kept.rows(B, &[2]).await, ["row"]);
    }

    #[tokio::test]
    async fn the_marks_of_a_mirror_are_its_own() {
        for numbers in [[0, 1, 2], [u32::MAX, u32::MAX - 1, 0]] {
            let mut kept = Kept::with_numbers(numbers).await;
            for (place, id) in [(A, 2), (A, -1), (B, 1)] {
                kept.put(place, id, "row");
                kept.mark(place, id, Some(mark(&[0], b"7")));
            }
            for (place, ids) in [(A, &[-1, 2][..]), (B, &[1]), (C, &[])] {
                let marks = kept.mirrors().marks_of(place);
                let keys = ids.iter().map(|id| kept.key(place, *id));
                assert!(marks.map(|(key, _)| key.clone()).eq(keys), "{numbers:?}");
            }
        }
    }

    /// Whether the mark is in the file, in the save that runs, or in neither yet.
    #[tokio::test]
    async fn a_change_takes_the_rows_mark_away() {
        for marked in ["in the file", "in the save", "since"] {
            let mut kept = Kept::new().await;
            let every = [(A, 1), (A, 2), (A, 3), (B, 1), (B, 2), (C, 1)];
            for (place, id) in every {
                kept.put(place, id, "row");
                kept.mark(place, id, Some(mark(&[0], b"7")));
            }
            match marked {
                "in the file" => kept.save().await,
                "in the save" => kept.begin_save(),
                _ => {}
            }
            kept.put(A, 1, "new");
            kept.delete(A, 2);
            kept.truncate(B);
            // A row of an emptied mirror can get one again.
            kept.put(B, 2, "new");
            kept.mark(B, 2, Some(mark(&[0], b"8")));
            let left = [((A, 3), b"7"), ((B, 2), b"8"), ((C, 1), b"7")];
            let left: BTreeMap<Bytes, Mark> = left
                .map(|((place, id), by)| (kept.key(place, id), mark(&[0], by)))
                .into();
            assert_eq!(*kept.mirrors().marks(), left, "{marked}");
            if kept.state().is_saving() {
                kept.make_durable();
                kept.end_save().await;
            }
            kept.save().await;
            kept.reopen();
            assert_eq!(*kept.mirrors().marks(), left, "{marked}, reopened");
        }
    }

    #[tokio::test]
    async fn rows_that_were_read_again_are_known_after_opening() {
        let mut kept = Kept::new().await;
        assert!(!kept.mirrors().was_read_again(&kept.key(A, 1)));
        let read_again = Write::Put {
            table: AGAIN,
            key: kept.key(A, 1),
            value: Bytes::new(),
        };
        drop(kept.state.take());
        alter(&StateDir::new(kept.dir.path()), &[read_again]);
        kept.state = Some(open(&kept.dir));
        assert!(kept.mirrors().was_read_again(&kept.key(A, 1)));
        assert!(!kept.mirrors().was_read_again(&kept.key(B, 1)));
        assert!(!kept.mirrors().was_read_again(&kept.key(A, 2)));
    }

    #[tokio::test]
    async fn lookups_in_memory_do_not_read_the_file() {
        let mut kept = Kept::new().await;
        for id in 1..=4 {
            kept.put(A, id, "file");
        }
        assert_eq!(kept.rows(A, &[1, 2, 3, 4]).await, ["file"; 4]);
        kept.save().await;
        kept.lookups();

        kept.put(A, 1, "saving");
        kept.delete(A, 2);
        kept.truncate(B);
        kept.begin_save();
        kept.put(A, 3, "new");
        kept.truncate(C);
        for durable in [false, true] {
            if durable {
                kept.make_durable();
            }
            assert_eq!(kept.rows(A, &[]).await, [""; 0]);
            assert_eq!(kept.rows(A, &[1, 2, 3]).await, ["saving", "-", "new"]);
            // These have been emptied, so no key is in the file.
            assert_eq!(kept.rows(B, &[1, 2]).await, ["-", "-"]);
            assert_eq!(kept.rows(C, &[1, 2]).await, ["-", "-"]);
            assert_eq!(kept.lookups(), [0; 0]);
            // The file is asked once, for what is not in memory.
            let rows = kept.rows(A, &[4, 1, 5, 3, 4]).await;
            assert_eq!(rows, ["file", "saving", "-", "new", "file"]);
            assert_eq!(kept.lookups(), [3]);
        }
        kept.end_save().await;
        assert_eq!(kept.rows(A, &[1, 2, 3]).await, ["saving", "-", "new"]);
        assert_eq!(kept.lookups(), [2]);
    }

    /// SplitMix64
    struct Random(u64);

    impl Random {
        /// A number below `n`.
        fn below(&mut self, n: usize) -> usize {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut random = self.0;
            random = (random ^ (random >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            random = (random ^ (random >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            (random ^ (random >> 31)) as usize % n
        }

        fn one_in(&mut self, n: usize) -> bool {
            self.below(n) == 0
        }
    }

    /// What the mirrors should hold: each row and each mark by its mirror and its key.
    #[derive(Clone, Default)]
    struct Expected {
        rows: BTreeMap<(usize, Bytes), Bytes>,
        marks: BTreeMap<(usize, Bytes), Mark>,
    }

    impl Expected {
        fn rows(&self, keys: &[(usize, Bytes)]) -> Vec<Option<Bytes>> {
            keys.iter().map(|key| self.rows.get(key).cloned()).collect()
        }

        fn marks(&self) -> BTreeMap<Bytes, Mark> {
            let marks = self.marks.iter();
            marks
                .map(|((_, key), mark)| (key.clone(), mark.clone()))
                .collect()
        }
    }

    /// Where a save is.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Save {
        None,
        /// The file does not have it yet.
        Begun,
        /// The file has it, and nobody was told.
        Durable,
    }

    async fn assert_rows(kept: &Kept, expected: &Expected, keys: &[(usize, Bytes)], when: &str) {
        let asked: Vec<Bytes> = keys.iter().map(|(_, key)| key.clone()).collect();
        let found = kept.mirrors().rows(&asked).await.unwrap();
        for ((key, found), expected) in keys.iter().zip(found).zip(expected.rows(keys)) {
            assert_eq!(found, expected, "{key:?}, {when}");
        }
    }

    #[tokio::test]
    async fn mirrors_match_a_map_after_random_changes() {
        let seed = match std::env::var("SLIP_STREAM_TEST_SEED") {
            Ok(seed) => seed.parse().unwrap(),
            Err(_) => SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos() as u64,
        };
        eprintln!("seed {seed}: set SLIP_STREAM_TEST_SEED={seed} to repeat this run");
        let mut random = Random(seed);

        // Next to each other, and in another order than the places.
        let mut kept = Kept::with_numbers([u32::MAX, 0, u32::MAX - 1]).await;
        let keys: Vec<(usize, Bytes)> = (0..50)
            .flat_map(|id| [A, B, C].map(|place| (place, id)))
            .map(|(place, id)| {
                let key = match place {
                    A => vec![KeyValue::Int(id - 25)],
                    B => vec![KeyValue::Text("\0".repeat(id as usize))],
                    _ => vec![KeyValue::Bool(id % 2 == 0), KeyValue::Int(id)],
                };
                (place, kept.mirrors().key(place, &RowKey(key)))
            })
            .collect();
        let mut now = Expected::default();
        // As of the save that runs, and of the last one that was done.
        let (mut begun, mut saved) = (now.clone(), now.clone());
        let mut save = Save::None;
        let mut lookups = Vec::new();
        let mut truncates = Vec::new();
        let mut reopened = 0;

        for change in 1..=20_000 {
            let when = format!("change {change}, {save:?}");
            let at = keys[random.below(keys.len())].clone();
            let mirrors = kept.state().mirrors_mut();
            match random.below(1000) {
                0..4 => {
                    truncates.push(save);
                    mirrors.truncate(at.0);
                    now.rows.retain(|(place, _), _| *place != at.0);
                    now.marks.retain(|(place, _), _| *place != at.0);
                }
                4..350 => {
                    mirrors.delete(at.1.clone());
                    now.rows.remove(&at);
                    now.marks.remove(&at);
                }
                350..380 => {
                    mirrors.mark(at.1.clone(), None);
                    now.marks.remove(&at);
                }
                380..450 => {
                    let mark = mark(&[0], &change.to_string().into_bytes());
                    mirrors.mark(at.1.clone(), Some(mark.clone()));
                    now.marks.insert(at, mark);
                }
                _ => {
                    // No two versions are the same.
                    let row = Bytes::from(change.to_string().repeat(random.below(9) + 1));
                    mirrors.put(at.1.clone(), row.clone());
                    now.marks.remove(&at);
                    now.rows.insert(at, row);
                }
            }

            save = match save {
                Save::None if random.one_in(100) => {
                    begun = now.clone();
                    kept.begin_save();
                    Save::Begun
                }
                Save::Begun if random.one_in(50) => {
                    kept.make_durable();
                    Save::Durable
                }
                Save::Durable if random.one_in(50) => {
                    kept.end_save().await;
                    saved = begun.clone();
                    Save::None
                }
                same => same,
            };

            if random.one_in(5) {
                lookups.push(save);
                let some = (0..=random.below(5)).map(|_| keys[random.below(keys.len())].clone());
                let some: Vec<_> = some.collect();
                assert_rows(&kept, &now, &some, &when).await;
            }
            if change % 500 != 0 {
                continue;
            }
            assert_rows(&kept, &now, &keys, &when).await;
            assert_eq!(*kept.mirrors().marks(), now.marks(), "{when}");

            if random.one_in(2) {
                if save == Save::Begun {
                    kept.make_durable();
                }
                if save != Save::None {
                    kept.end_save().await;
                    saved = begun.clone();
                    save = Save::None;
                }
                assert_rows(&kept, &now, &keys, &when).await;
                kept.reopen();
                reopened += 1;
                now = saved.clone();
                assert_eq!(kept.mirrors().waiting(), 0);
                assert_rows(&kept, &now, &keys, &format!("reopened after {when}")).await;
                assert_eq!(
                    *kept.mirrors().marks(),
                    now.marks(),
                    "reopened after {when}"
                );
                for place in [A, B, C] {
                    let rows = now.rows.iter().filter(|((of, _), _)| *of == place);
                    let rows: Vec<Entry> = rows
                        .map(|((_, key), row)| (key.clone(), row.clone()))
                        .collect();
                    let page = kept.mirrors().page(place, None, 1000).await;
                    assert_eq!(page, Ok(rows), "reopened after {when}");
                }
            }
        }
        // It would show little if these never met.
        let count = |of: &[Save]| {
            [Save::None, Save::Begun, Save::Durable]
                .map(|save| of.iter().filter(|at| **at == save).count())
        };
        let (lookups, truncates) = (count(&lookups), count(&truncates));
        eprintln!(
            "without a save, with one begun, and with one durable: {lookups:?} lookups, {truncates:?} truncates; {} saves, reopened {reopened} times",
            kept.saves
        );
        assert!(lookups.iter().chain(&truncates).all(|count| *count > 0));
        assert!(reopened > 0);
    }
}
