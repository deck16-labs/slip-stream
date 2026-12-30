//! The state as one redb file. Only this module knows redb.

use std::cell::Cell;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write as _};
use std::ops::Bound;
use std::os::unix::fs::OpenOptionsExt;
use std::panic::{self, AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use redb::backends::FileBackend;
use redb::{
    Builder, Database, DatabaseError, Error, ReadOnlyTable, ReadableDatabase, ReadableTable,
    StorageBackend, StorageError, TableDefinition, TableError,
};

use super::store::{Entry, Store, StoreError, Stores, Table, Write};
use crate::pairing::random_bytes;

/// How much of the file redb may keep in memory. Its default is 1 GiB.
const CACHE: usize = 64 * 1024 * 1024;

/// What the name of a file that is still being made has after the file's own.
const NEW: &str = ".new-";

/// Keeps each state in a redb file of its own.
pub struct RedbStores;

impl Stores for RedbStores {
    fn open(&self, path: &Path) -> Result<Option<Arc<dyn Store>>, StoreError> {
        let database = match caught(|| builder().open(path))? {
            Err(DatabaseError::Storage(StorageError::Io(error)))
                if error.kind() == io::ErrorKind::NotFound =>
            {
                return Ok(None);
            }
            opened => opened.map_err(told)?,
        };
        remove_leftovers(path);
        Ok(Some(Arc::new(RedbStore::of(database))))
    }

    fn make(&self, path: &Path, first: &[Write]) -> Result<Arc<dyn Store>, StoreError> {
        let working = working_name(path)?;
        let made = new_file(&working)
            .and_then(|file| store_in(file, first))
            .and_then(|store| give_name(&working, path).map(|()| store));
        if made.is_err() {
            // A start that goes on failing would leave one each time.
            let _ = fs::remove_file(&working);
        }
        Ok(Arc::new(made?))
    }
}

fn builder() -> Builder {
    let mut builder = Builder::new();
    builder.set_cache_size(CACHE);
    builder
}

/// A name beside `path` that nobody else has.
fn working_name(path: &Path) -> Result<PathBuf, StoreError> {
    let random = u64::from_be_bytes(random_bytes().map_err(StoreError::Io)?);
    let mut name = path.as_os_str().to_owned();
    name.push(format!("{NEW}{random:016x}"));
    Ok(PathBuf::from(name))
}

/// A new file that only its user can read. It will hold key values of the customer's
/// rows.
fn new_file(path: &Path) -> Result<FileBackend, StoreError> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .map(FileBackend::new)
        .map_err(StoreError::Io)
}

/// Makes a store in `file`, which is empty, with `first` in it, durably.
fn store_in(file: impl StorageBackend, first: &[Write]) -> Result<RedbStore, StoreError> {
    let database = caught(|| builder().create_with_backend(file))?;
    let store = RedbStore::of(database.map_err(told)?);
    store.save(first)?;
    Ok(store)
}

/// Gives `working` the name `path`, unless there is a file of that name. A rename would
/// replace that one.
fn give_name(working: &Path, path: &Path) -> Result<(), StoreError> {
    if let Err(error) = fs::hard_link(working, path) {
        return Err(match path.exists() {
            true => StoreError::InUse,
            false => StoreError::Io(error),
        });
    }
    // If it stays, the next `open` removes it.
    let _ = fs::remove_file(working);
    // The file's entry in its folder must last too.
    File::open(folder(path))
        .and_then(|folder| folder.sync_all())
        .map_err(StoreError::Io)
}

/// Removes the files whose making was cut short. Only for who holds the lock of `path`.
/// One that another process is making right now can go too: it comes too late.
fn remove_leftovers(path: &Path) {
    let mut start = path.file_name().unwrap_or_default().to_owned();
    start.push(NEW);
    // One that cannot be removed is in nobody's way.
    let Ok(entries) = fs::read_dir(folder(path)) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        if name
            .as_encoded_bytes()
            .starts_with(start.as_encoded_bytes())
        {
            let _ = fs::remove_file(entry.path());
        }
    }
}

/// The folder holding `path`.
fn folder(path: &Path) -> &Path {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    }
}

thread_local! {
    /// Whether this thread is in `caught`.
    static IN_REDB: Cell<bool> = const { Cell::new(false) };
}

/// Keeps the text of redb's panics off stderr, for the rest of the process: on a damaged
/// file it can have a part of a row. One line says where redb panicked instead. Every other
/// panic goes to the hook that is there now.
pub fn install_panic_hook() {
    let before = panic::take_hook();
    panic::set_hook(Box::new(move |panic| {
        if !IN_REDB.get() {
            return before(panic);
        }
        let place = panic.location().map(|at| (at.file(), at.line()));
        let (file, line) = place.unwrap_or(("an unknown place", 0));
        // `eprintln` would panic if nobody reads it, and that ends the process here.
        let _ = writeln!(
            io::stderr(),
            "redb, which keeps the state file, stopped with an internal error at {file}:{line}"
        );
    }));
}

/// Does `work`, which calls redb, and gives an error if that panicked. redb trusts what it
/// reads, so on a damaged file nearly every call of it can panic, also the drop that closes
/// the file.
///
/// Rust lets nobody catch a panic that comes while another one unwinds. redb has a few of
/// those, in a commit on a damaged file, and they end the process.
fn caught<T>(work: impl FnOnce() -> T) -> Result<T, StoreError> {
    let before = IN_REDB.replace(true);
    let done = catch_unwind(AssertUnwindSafe(work));
    IN_REDB.set(before);
    done.map_err(|_| panicked())
}

/// What a panic of redb means here.
fn panicked() -> StoreError {
    StoreError::Damaged("redb stopped with an internal error".to_string())
}

/// What a redb error means here. No text with something that redb read from the file goes
/// on: after damage, that can be a part of a row.
fn told(error: impl Into<Error>) -> StoreError {
    let damaged = |reason: &str| StoreError::Damaged(reason.to_string());
    match error.into() {
        Error::DatabaseAlreadyOpen | Error::LockProtocolMismatch => StoreError::InUse,
        Error::Corrupted(_) => damaged("redb found it corrupted"),
        // By a panic in a call on another thread.
        Error::LockPoisoned(_) => panicked(),
        // It is empty, or no redb file.
        Error::Io(error) if error.kind() == io::ErrorKind::InvalidData => {
            StoreError::Damaged(error.to_string())
        }
        // The error's own text speaks of a buffer.
        Error::Io(error) if error.kind() == io::ErrorKind::UnexpectedEof => {
            damaged("it ends too early")
        }
        Error::Io(error) => StoreError::Io(error),
        // redb files, but none that a slip-stream wrote.
        Error::TableTypeMismatch(_) | Error::TypeDefinitionChanged(_) => {
            damaged("one of its tables has other types")
        }
        // Their texts have the format's number, and the name that was asked for.
        error @ (Error::UpgradeRequired(_) | Error::TableIsMultimap(_)) => {
            StoreError::Damaged(error.to_string())
        }
        // Fixed texts, or with the length of a value that was to be written.
        error => StoreError::Io(io::Error::other(error.to_string())),
    }
}

/// An open redb file. redb keeps it locked as long as this lives.
pub struct RedbStore {
    /// `None` only while this is dropped.
    database: Option<Database>,
    /// Whether redb panicked. Nobody knows what it left behind, so it is not called again.
    has_panicked: AtomicBool,
}

type Slice = &'static [u8];

fn definition(table: Table) -> TableDefinition<'static, Slice, Slice> {
    TableDefinition::new(table)
}

/// A table as of the last save, which stays that way. `None` when nothing was ever put in it.
fn open_table(
    database: &Database,
    table: Table,
) -> Result<Option<ReadOnlyTable<Slice, Slice>>, StoreError> {
    let read = database.begin_read().map_err(told)?;
    match read.open_table(definition(table)) {
        Err(TableError::TableDoesNotExist(_)) => Ok(None),
        opened => opened.map(Some).map_err(told),
    }
}

impl RedbStore {
    fn of(database: Database) -> RedbStore {
        RedbStore {
            database: Some(database),
            has_panicked: AtomicBool::new(false),
        }
    }

    /// Does `work`, unless redb has panicked before. Nothing of redb may leave it, because a
    /// drop can panic too.
    fn call<T>(
        &self,
        work: impl FnOnce(&Database) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        if self.has_panicked.load(Ordering::Relaxed) {
            return Err(panicked());
        }
        let database = self.database.as_ref().expect("only the drop takes it");
        let done = caught(|| work(database));
        if done.is_err() {
            self.has_panicked.store(true, Ordering::Relaxed);
        }
        done?
    }
}

impl Drop for RedbStore {
    fn drop(&mut self) {
        let database = self.database.take();
        // redb closes the file, and nobody is left to tell of an error.
        let _ = caught(|| drop(database));
    }
}

impl Store for RedbStore {
    fn get(&self, table: Table, keys: &[Bytes]) -> Result<Vec<Option<Bytes>>, StoreError> {
        self.call(|database| {
            let Some(table) = open_table(database, table)? else {
                return Ok(vec![None; keys.len()]);
            };
            let get = |key: &Bytes| {
                let value = table.get(&key[..]).map_err(told)?;
                Ok(value.map(|value| Bytes::copy_from_slice(value.value())))
            };
            keys.iter().map(get).collect()
        })
    }

    fn page(&self, table: Table, from: &[u8], limit: usize) -> Result<Vec<Entry>, StoreError> {
        self.call(|database| {
            let Some(table) = open_table(database, table)? else {
                return Ok(Vec::new());
            };
            let mut page: Vec<Entry> = Vec::new();
            for entry in table.range(from..).map_err(told)?.take(limit) {
                let (key, value) = entry.map_err(told)?;
                let key = Bytes::copy_from_slice(key.value());
                // Whoever goes on from a damaged last key could go round for ever.
                if page.last().map_or(key < from, |(last, _)| key <= last) {
                    let reason = "its keys are out of order".to_string();
                    return Err(StoreError::Damaged(reason));
                }
                page.push((key, Bytes::copy_from_slice(value.value())));
            }
            Ok(page)
        })
    }

    fn save(&self, writes: &[Write]) -> Result<(), StoreError> {
        self.call(|database| {
            // One that is dropped before its commit changes nothing.
            let mut transaction = database.begin_write().map_err(told)?;
            // After a kill, redb would otherwise read the whole file to open it.
            transaction.set_quick_repair(true);
            for writes in writes.chunk_by(|one, next| one.table() == next.table()) {
                let table = definition(writes[0].table());
                let mut table = transaction.open_table(table).map_err(told)?;
                for write in writes {
                    apply(write, &mut table).map_err(told)?;
                }
            }
            // redb's default is a commit that is durable when it returns.
            transaction.commit().map_err(told)
        })
    }
}

/// Makes a change in its table.
fn apply(write: &Write, table: &mut redb::Table<Slice, Slice>) -> Result<(), StorageError> {
    match write {
        Write::Put { key, value, .. } => {
            table.insert(&key[..], &value[..])?;
        }
        Write::Delete { key, .. } => {
            table.remove(&key[..])?;
        }
        Write::DeleteRange { from, to, .. } => {
            let to = to.as_deref().map_or(Bound::Unbounded, Bound::Excluded);
            table.retain_in((Bound::Included(&from[..]), to), |_, _| false)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::os::unix::fs::PermissionsExt;
    use std::process::Command;
    use std::sync::Barrier;
    use std::sync::atomic::AtomicUsize;
    use std::thread;

    use redb::BackendError;

    use super::super::mirrors::Mirrors;
    use super::super::{StateError, problem, unreadable};
    use super::*;

    const A: Table = "a";
    const B: Table = "b";

    fn bytes(text: &str) -> Bytes {
        Bytes::copy_from_slice(text.as_bytes())
    }

    fn put(table: Table, key: &str, value: &str) -> Write {
        Write::Put {
            table,
            key: bytes(key),
            value: bytes(value),
        }
    }

    fn delete(table: Table, key: &str) -> Write {
        Write::Delete {
            table,
            key: bytes(key),
        }
    }

    fn delete_range(table: Table, from: &str, to: Option<&str>) -> Write {
        Write::DeleteRange {
            table,
            from: bytes(from),
            to: to.map(bytes),
        }
    }

    fn entry(key: &str, value: &str) -> Entry {
        (bytes(key), bytes(value))
    }

    /// What a new file holds: more than one page of it.
    fn first() -> Vec<Write> {
        let entry = |n: usize| put(A, &format!("key {n:03}"), &format!("{n:03}").repeat(50));
        let mut writes: Vec<Write> = (0..100).map(entry).collect();
        writes.push(put(B, "one", "1"));
        writes
    }

    /// Every entry of a table, in the order that its pages of at most `limit` give them.
    fn paged(store: &dyn Store, table: Table, limit: usize) -> Result<Vec<Entry>, StoreError> {
        let mut entries = Vec::new();
        let mut from = Vec::new();
        loop {
            let page = store.page(table, &from, limit)?;
            let Some((last, _)) = page.last() else {
                return Ok(entries);
            };
            from = [&last[..], &[0]].concat();
            entries.extend(page);
            assert!(entries.len() < 100_000, "the pages do not end");
        }
    }

    fn entries(store: &dyn Store, table: Table) -> Result<Vec<Entry>, StoreError> {
        paged(store, table, 64)
    }

    /// Whether the store holds `writes`, which only put, and nothing else in their tables.
    fn holds(store: &dyn Store, writes: &[Write]) -> Result<bool, StoreError> {
        for table in [A, B] {
            let mut expected = Vec::new();
            for write in writes.iter().filter(|write| write.table() == table) {
                let Write::Put { key, value, .. } = write else {
                    panic!("only puts");
                };
                expected.push((key.clone(), value.clone()));
            }
            if entries(store, table)? != expected {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn open(path: &Path) -> Arc<dyn Store> {
        RedbStores.open(path).unwrap().expect("there is a file")
    }

    /// The names in a folder, in order.
    fn names(dir: &Path) -> Vec<String> {
        let entries = fs::read_dir(dir).unwrap();
        let mut names: Vec<String> = entries
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn a_store_keeps_what_it_saved() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.redb");
        assert!(RedbStores.open(&path).unwrap().is_none());
        assert!(names(dir.path()).is_empty(), "opening made a file");

        let made = RedbStores.make(&path, &first()).unwrap();
        assert!(holds(&*made, &first()).unwrap());
        drop(made);
        let store = open(&path);
        assert!(holds(&*store, &first()).unwrap());

        // In the order they are given, over what is there.
        store
            .save(&[
                delete_range(A, "", None),
                put(A, "a", "old"),
                put(A, "c", "3"),
                put(A, "b", "2"),
                put(A, "ab", "12"),
                put(A, "a", "1"),
                put(B, "two", "2"),
            ])
            .unwrap();
        drop(store);
        let store = open(&path);
        assert_eq!(
            entries(&*store, A).unwrap(),
            [
                entry("a", "1"),
                entry("ab", "12"),
                entry("b", "2"),
                entry("c", "3")
            ]
        );
        // Each key's own, in the order they are asked for.
        let keys = ["c", "aa", "ab", "c"].map(bytes);
        let three = Some(bytes("3"));
        assert_eq!(
            store.get(A, &keys).unwrap(),
            [three.clone(), None, Some(bytes("12")), three]
        );
        assert!(store.get(A, &[]).unwrap().is_empty());
        assert_eq!(store.get("none", &keys).unwrap(), [None, None, None, None]);

        // Up to `to` and without it, and nothing when that is not past `from`.
        store
            .save(&[
                delete_range(A, "ab", Some("c")),
                delete_range(B, "two", Some("one")),
                delete_range("none", "", None),
            ])
            .unwrap();
        drop(store);
        let store = open(&path);
        assert_eq!(
            entries(&*store, A).unwrap(),
            [entry("a", "1"), entry("c", "3")]
        );
        assert_eq!(
            entries(&*store, B).unwrap(),
            [entry("one", "1"), entry("two", "2")]
        );
        store.save(&[delete_range(A, "b", None)]).unwrap();
        drop(store);
        assert_eq!(entries(&*open(&path), A).unwrap(), [entry("a", "1")]);
    }

    #[test]
    fn a_deleted_key_is_gone_and_its_neighbours_stay() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.redb");
        let store = RedbStores
            .make(
                &path,
                &[
                    put(A, "a", "1"),
                    put(A, "b", "2"),
                    put(A, "b\0", "3"),
                    put(A, "c", "4"),
                    put(B, "b", "5"),
                ],
            )
            .unwrap();
        store
            .save(&[delete(A, "b"), delete(A, "bb"), delete("none", "b")])
            .unwrap();
        let left = [entry("a", "1"), entry("b\0", "3"), entry("c", "4")];
        assert_eq!(entries(&*store, A).unwrap(), left);
        assert_eq!(entries(&*store, B).unwrap(), [entry("b", "5")]);
        assert_eq!(
            store.get(A, &["a", "b", "b\0"].map(bytes)).unwrap(),
            [Some(bytes("1")), None, Some(bytes("3"))]
        );

        // Beside other writes of its key, in the order they are given.
        store
            .save(&[
                delete(A, "a"),
                put(A, "a", "6"),
                put(A, "c", "7"),
                delete(A, "c"),
            ])
            .unwrap();
        drop(store);
        let left = [entry("a", "6"), entry("b\0", "3")];
        assert_eq!(entries(&*open(&path), A).unwrap(), left);
    }

    #[test]
    fn pages_go_on_where_the_last_one_ended() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.redb");
        let store = RedbStores.make(&path, &first()).unwrap();
        let whole = store.page(A, b"", 1000).unwrap();
        assert_eq!(whole.len(), 100);
        assert!(whole.is_sorted_by(|(one, _), (next, _)| one < next));

        // 14 pages of 7 rows and one of 2, and nothing after them.
        let (mut pages, mut from) = (Vec::new(), Vec::new());
        loop {
            let page = store.page(A, &from, 7).unwrap();
            let Some((last, _)) = page.last() else {
                break;
            };
            from = [&last[..], &[0]].concat();
            pages.push(page);
        }
        let sizes: Vec<usize> = pages.iter().map(Vec::len).collect();
        assert_eq!(sizes, [vec![7; 14], vec![2]].concat());
        assert_eq!(pages.concat(), whole);

        // From a key that is there it begins with that, and otherwise with the one after.
        assert_eq!(store.page(A, b"key 098", 1).unwrap(), whole[98..99]);
        assert_eq!(store.page(A, b"key 0975", 7).unwrap(), whole[98..]);
        assert!(store.page(A, b"key 1", 7).unwrap().is_empty());
        assert!(store.page(A, b"", 0).unwrap().is_empty());
        assert!(store.page("none", b"", 7).unwrap().is_empty());
    }

    #[test]
    fn a_store_can_be_read_while_it_saves() {
        const ROWS: u32 = 20_000;
        const SAVES: usize = 4;
        let key = |row: u32| Bytes::copy_from_slice(&row.to_be_bytes());
        let all_with = |value: usize| -> Vec<Write> {
            let put = |row| Write::Put {
                table: A,
                key: key(row),
                value: Bytes::copy_from_slice(&value.to_be_bytes()),
            };
            (0..ROWS).map(put).collect()
        };
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.redb");
        let store = RedbStores.make(&path, &all_with(0)).unwrap();

        // How often a save began or ended: odd while one runs.
        let moments = AtomicUsize::new(0);
        let mut during = 0;
        thread::scope(|scope| {
            let saver = scope.spawn(|| {
                for value in 1..=SAVES {
                    let writes = all_with(value);
                    moments.fetch_add(1, Ordering::SeqCst);
                    store.save(&writes).unwrap();
                    moments.fetch_add(1, Ordering::SeqCst);
                }
            });
            // Many, so that a save often ends in the middle of a read.
            let far: Vec<Bytes> = (0..ROWS).step_by(10).map(key).collect();
            for by_page in [false, true].into_iter().cycle() {
                if saver.is_finished() {
                    break;
                }
                let before = moments.load(Ordering::SeqCst);
                let found: Vec<Bytes> = if by_page {
                    let page = store.page(A, b"", far.len()).unwrap();
                    page.into_iter().map(|(_, value)| value).collect()
                } else {
                    let found = store.get(A, &far).unwrap();
                    found.into_iter().map(|value| value.unwrap()).collect()
                };
                let after = moments.load(Ordering::SeqCst);
                assert_eq!(found.len(), far.len());
                assert!(
                    found.iter().all(|value| *value == found[0]),
                    "half of a save was seen"
                );
                let value = usize::from_be_bytes(found[0][..].try_into().unwrap());
                let saved = before / 2..=after.div_ceil(2);
                assert!(saved.contains(&value), "{value} is not in {saved:?}");
                during += usize::from(before % 2 == 1 && before == after);
            }
        });
        assert!(during > 0, "every read waited for a save");
        assert!(holds(&*store, &all_with(SAVES)).unwrap());
    }

    #[test]
    fn a_second_opener_is_in_use() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.redb");
        let is_in_use = || matches!(RedbStores.open(&path), Err(StoreError::InUse));
        let made = RedbStores.make(&path, &first()).unwrap();
        assert!(is_in_use(), "after it was made");
        drop(made);
        let opened = open(&path);
        assert!(is_in_use(), "after it was opened");
        drop(opened);
        open(&path);
    }

    #[test]
    fn two_makers_leave_one_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.redb");
        let both_are_ready = Barrier::new(2);
        let make = |name: &str| {
            let first = [put(A, "maker", name)];
            let working = working_name(&path).unwrap();
            let store = store_in(new_file(&working).unwrap(), &first).unwrap();
            both_are_ready.wait();
            give_name(&working, &path).map(|()| store)
        };
        let (one, two) = thread::scope(|scope| {
            let one = scope.spawn(|| make("one"));
            let two = scope.spawn(|| make("two"));
            (one.join().unwrap(), two.join().unwrap())
        });
        let (winner, store) = match (one, two) {
            (Ok(store), Err(StoreError::InUse)) => ("one", store),
            (Err(StoreError::InUse), Ok(store)) => ("two", store),
            (one, two) => panic!("{:?}, {:?}", one.err(), two.err()),
        };
        // The lock came with the name.
        assert!(matches!(RedbStores.open(&path), Err(StoreError::InUse)));
        drop(store);
        assert!(holds(&*open(&path), &[put(A, "maker", winner)]).unwrap());
        assert_eq!(names(dir.path()), ["state.redb"]);
    }

    #[test]
    fn a_maker_that_is_late_changes_nothing_and_leaves_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.redb");
        drop(RedbStores.make(&path, &first()).unwrap());
        let late = RedbStores.make(&path, &[put(A, "maker", "late")]);
        assert!(matches!(late, Err(StoreError::InUse)));
        assert_eq!(names(dir.path()), ["state.redb"]);
        assert!(holds(&*open(&path), &first()).unwrap());

        let nowhere = dir.path().join("none").join("state.redb");
        let error = RedbStores.make(&nowhere, &first()).err().unwrap();
        assert!(matches!(error, StoreError::Io(_)), "{error:?}");
    }

    #[test]
    fn only_its_user_can_read_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.redb");
        let mode = |path: &Path| fs::metadata(path).unwrap().permissions().mode() & 0o777;
        let working = working_name(&path).unwrap();
        let store = store_in(new_file(&working).unwrap(), &first()).unwrap();
        assert_eq!(mode(&working), 0o600);
        give_name(&working, &path).unwrap();
        drop(store);
        drop(open(&path));
        assert_eq!(mode(&path), 0o600);
    }

    #[test]
    fn leftovers_are_removed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.redb");
        let working = working_name(&path).unwrap();
        let name = working.file_name().unwrap().to_str().unwrap();
        let digits = name.strip_prefix("state.redb.new-").unwrap();
        assert!(
            digits.len() == 16 && digits.bytes().all(|b| b.is_ascii_hexdigit()),
            "{name}"
        );
        assert_ne!(working, working_name(&path).unwrap());

        fs::write(&working, "cut short").unwrap();
        for other in ["state.redb.old", "other.redb.new-0123456789abcdef"] {
            fs::write(dir.path().join(other), "").unwrap();
        }
        assert!(RedbStores.open(&path).unwrap().is_none());
        let made = RedbStores.make(&path, &first()).unwrap();
        // Whoever does not get the lock removes nothing.
        assert!(RedbStores.open(&path).is_err());
        assert!(working.exists());
        drop(made);
        drop(open(&path));
        assert_eq!(
            names(dir.path()),
            [
                "other.redb.new-0123456789abcdef",
                "state.redb",
                "state.redb.old"
            ]
        );
    }

    /// Copies of a file, damaged in ways that are the same in every run.
    ///
    /// If one ever ends the tests with "panic in a destructor during cleanup", it is one of
    /// the panics that `caught` cannot catch. Begin with another `random` then.
    struct Damaged<'a> {
        whole: &'a [u8],
        random: u64,
    }

    impl Damaged<'_> {
        /// SplitMix64
        fn random(&mut self) -> usize {
            self.random = self.random.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut random = self.random;
            random = (random ^ (random >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            random = (random ^ (random >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            (random ^ (random >> 31)) as usize
        }
    }

    impl Iterator for Damaged<'_> {
        type Item = Vec<u8>;

        /// One with up to 64 other bytes in a row.
        fn next(&mut self) -> Option<Vec<u8>> {
            let mut copy = self.whole.to_vec();
            let at = self.random() % copy.len();
            let end = copy.len().min(at + 1 + self.random() % 64);
            for byte in &mut copy[at..end] {
                *byte = self.random() as u8;
            }
            Some(copy)
        }
    }

    /// Opens the file at `path` without ever waiting for the disk.
    fn open_quickly(path: &Path) -> Result<RedbStore, StoreError> {
        let file = OpenOptions::new().read(true).write(true).open(path);
        let file = Watched::over(FileBackend::new(file.unwrap()));
        let database = caught(|| builder().create_with_backend(file))?;
        Ok(RedbStore::of(database.map_err(told)?))
    }

    /// The same, after redb has checked all of the file.
    fn open_checked(path: &Path) -> Result<RedbStore, StoreError> {
        let database = builder().set_check_integrity_on_open(true).open(path);
        Ok(RedbStore::of(database.map_err(told)?))
    }

    /// The bytes of a file that holds `first()`: as a kill leaves it, before redb has put it
    /// in order and made it shorter, and as it is after it was closed.
    fn killed_and_closed(path: &Path) -> [Vec<u8>; 2] {
        let store = RedbStores.make(path, &first()).unwrap();
        for _ in 0..5 {
            store.save(&first()).unwrap();
        }
        let killed = fs::read(path).unwrap();
        drop(store);
        [killed, fs::read(path).unwrap()]
    }

    #[test]
    fn damage_is_told_or_counted() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.redb");
        let [killed, closed] = killed_and_closed(&path);
        let empty = "Database file is empty and creating a new database was not requested";
        assert_eq!(told_for(&path, b""), empty);
        let foreign = "Not a redb database: magic number mismatch";
        assert_eq!(told_for(&path, b"hello\n"), foreign);
        for (name, bytes) in [("killed", &killed), ("closed", &closed)] {
            fs::write(&path, bytes).unwrap();
            assert!(holds(&*open(&path), &first()).unwrap(), "{name}");
            assert_eq!(told_for(&path, &bytes[..1]), foreign, "{name}");
            // Also in the header, and to whole pages.
            let mut cuts = vec![14, 100, 315, 320, 8192, 65536, bytes.len() - 1];
            cuts.extend([10, 50, 99].map(|percent| bytes.len() * percent / 100));
            for cut in cuts {
                let reason = told_for(&path, &bytes[..cut]);
                assert!(
                    ["it ends too early", "redb found it corrupted"].contains(&&reason[..]),
                    "{name}, cut to {cut}: {reason}"
                );
            }
        }

        let mut counts = BTreeMap::new();
        let altered = Damaged {
            whole: &killed,
            random: 1,
        };
        for (copy, bytes) in altered.take(100).enumerate() {
            fs::write(&path, &bytes).unwrap();
            let read = open_quickly(&path).and_then(|store| holds(&store, &first()));
            let found = match read {
                Ok(true) => "right",
                Ok(false) => {
                    fs::write(&path, &bytes).unwrap();
                    let checked = open_checked(&path).and_then(|store| holds(&store, &first()));
                    assert!(
                        matches!(checked, Ok(true) | Err(StoreError::Damaged(_))),
                        "copy {copy}: {checked:?}"
                    );
                    "wrong"
                }
                Err(StoreError::Damaged(reason)) if !reason.is_empty() => "told as damaged",
                Err(error) => panic!("copy {copy}: {error:?}"),
            };
            *counts.entry(found).or_insert(0) += 1;
        }
        eprintln!("100 altered copies: {counts:?}");
        // Otherwise the copies no longer show what this is about.
        for found in ["wrong", "told as damaged"] {
            assert!(counts.contains_key(found), "none was {found}: {counts:?}");
        }
    }

    /// The names of 40 rows in each of two mirrors, and what each row is after each of three
    /// saves.
    fn saved_rows() -> BTreeMap<Bytes, [Bytes; 3]> {
        let name = |n: u32| [(n / 40).to_be_bytes(), n.to_be_bytes()].concat();
        let row = |n: u32, save: u32| {
            // Of every length up to 300, and one that takes more than a page.
            let length = if n == 50 { 20_000 } else { n * 67 % 301 };
            let text = format!("row {n} of save {save}, ").into_bytes();
            text.into_iter().cycle().take(length as usize).collect()
        };
        let rows = (0..80).map(|n| (name(n).into(), [0, 1, 2].map(|save| row(n, save))));
        rows.collect()
    }

    /// The bytes of a file with those mirrors, as a kill after the last save leaves it.
    fn killed_with_mirrors(path: &Path, rows: &BTreeMap<Bytes, [Bytes; 3]>) -> Vec<u8> {
        let store: Arc<dyn Store> = RedbStores.make(path, &[]).unwrap();
        let mut mirrors = Mirrors::empty(path, &store, vec![0, 1]);
        for save in 0..3 {
            for (name, versions) in rows {
                mirrors.put(name.clone(), versions[save].clone());
            }
            let mut writes = Vec::new();
            mirrors.begin_save().add_to(&mut writes);
            store.save(&writes).unwrap();
            mirrors.save_done();
        }
        fs::read(path).unwrap()
    }

    /// Reads every row of those mirrors, in pages or each by its name. Gives the ones that came,
    /// what was told of the others, and how many are missing without a word. After an error of
    /// redb it stops, as a run does.
    async fn read_mirrors(
        path: &Path,
        names: &[Bytes],
        in_pages: bool,
    ) -> (Vec<Entry>, Vec<StateError>, usize) {
        let store: Arc<dyn Store> = match open_quickly(path) {
            Ok(store) => Arc::new(store),
            Err(error) => return (Vec::new(), vec![problem(path, "open")(error)], 0),
        };
        let mirrors = Mirrors::empty(path, &store, vec![0, 1]);
        let (mut rows, mut told, mut missing) = (Vec::new(), Vec::new(), 0);
        // One name at a time, so that a damaged row keeps no other one back.
        let parts = names.chunks(if in_pages { 40 } else { 1 });
        for (index, part) in parts.enumerate() {
            let (found, error) = match in_pages {
                true => whole_mirror(&mirrors, index).await,
                false => match mirrors.rows(part).await {
                    Ok(found) => {
                        let named = part.iter().cloned().zip(found);
                        let found = named.filter_map(|(name, row)| Some((name, row?)));
                        (found.collect(), None)
                    }
                    Err(error) => (Vec::new(), Some(error)),
                },
            };
            if error.is_none() {
                missing += part.len().saturating_sub(found.len());
            }
            rows.extend(found);
            let is_over = error.as_ref().is_some_and(|e| *e != mirrors.unreadable());
            told.extend(error);
            if is_over {
                break;
            }
        }
        (rows, told, missing)
    }

    /// Every row of a mirror, in pages of 7, up to one that is refused: step 3 has written the
    /// pages before that by then.
    async fn whole_mirror(mirrors: &Mirrors, place: usize) -> (Vec<Entry>, Option<StateError>) {
        let mut rows: Vec<Entry> = Vec::new();
        loop {
            let after = rows.last().map(|(name, _)| name.clone());
            match mirrors.page(place, after.as_ref(), 7).await {
                Ok(page) if page.is_empty() => return (rows, None),
                Ok(page) => rows.extend(page),
                Err(error) => return (rows, Some(error)),
            }
        }
    }

    /// Below the checksums, damage stays unnoticed as in `damage_is_told_or_counted`. A row can
    /// then be missing, or be as it was before an earlier save, but never be a wrong one.
    #[tokio::test]
    async fn no_damaged_file_gives_a_wrong_row() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.redb");
        let saved = saved_rows();
        let names: Vec<Bytes> = saved.keys().cloned().collect();
        let killed = killed_with_mirrors(&path, &saved);

        let refused = unreadable(&path, "mirrors");
        let mut counts = BTreeMap::new();
        let altered = Damaged {
            whole: &killed,
            random: 1,
        };
        for (copy, bytes) in altered.take(100).enumerate() {
            let mut found = BTreeSet::new();
            for in_pages in [true, false] {
                fs::write(&path, &bytes).unwrap();
                let (rows, told, missing) = read_mirrors(&path, &names, in_pages).await;
                for (name, row) in rows {
                    let versions = saved.get(&name);
                    let versions = versions.unwrap_or_else(|| panic!("copy {copy}: a wrong name"));
                    if row != versions[2] {
                        assert!(versions.contains(&row), "copy {copy}: a wrong row");
                        found.insert("an older row");
                    }
                }
                for error in told {
                    match error {
                        StateError::Damaged { .. } if error == refused => {
                            found.insert("a row refused")
                        }
                        StateError::Damaged { .. } => found.insert("told by redb"),
                        error => panic!("copy {copy}: {error:?}"),
                    };
                }
                if missing > 0 {
                    found.insert("a row missing");
                }
            }
            if found.is_empty() {
                found.insert("all right");
            }
            for found in found {
                *counts.entry(found).or_insert(0) += 1;
            }
        }
        eprintln!("100 altered copies with mirrors: {counts:?}");
        // Otherwise the copies no longer show what this is about.
        assert!(counts.contains_key("a row refused"), "{counts:?}");
    }

    /// How a file with these bytes is told to be damaged, when it is opened or read.
    fn told_for(path: &Path, bytes: &[u8]) -> String {
        fs::write(path, bytes).unwrap();
        let opened = RedbStores.open(path);
        match opened.and_then(|store| holds(&*store.expect("there is a file"), &first())) {
            Err(StoreError::Damaged(reason)) => reason,
            read => panic!("with {} bytes: {read:?}", bytes.len()),
        }
    }

    /// redb's own texts can have an offset that it read out of a row, or the name of a type.
    #[test]
    fn what_redb_read_is_not_told() {
        let offset = "Leaf page r0.0/3 corrupted. Last offset 1847604025 beyond end of data 4096";
        let StoreError::Damaged(reason) = told(Error::Corrupted(offset.to_string())) else {
            panic!("it is damaged");
        };
        assert_eq!(reason, "redb found it corrupted");

        // Files of redb with tables that no slip-stream makes.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.redb");
        let database = Database::create(&path).unwrap();
        let transaction = database.begin_write().unwrap();
        let texts = TableDefinition::<&str, &str>::new(A);
        transaction.open_table(texts).unwrap();
        let many = redb::MultimapTableDefinition::<Slice, Slice>::new(B);
        transaction.open_multimap_table(many).unwrap();
        transaction.commit().unwrap();
        drop(database);
        let store = open(&path);
        for (table, expected) in [
            (A, "one of its tables has other types"),
            (B, "b is a multimap table"),
        ] {
            let Err(StoreError::Damaged(reason)) = store.get(table, &[]) else {
                panic!("{table} was opened");
            };
            assert_eq!(reason, expected);
        }
    }

    /// Whoever pages through a table must get to its end, or be told.
    #[test]
    fn keys_out_of_order_are_damage() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.redb");
        // With gaps, redb goes to the page before a page's first key to look for it.
        let keys: Vec<String> = (1..100).map(|n| format!("key {n:03}0")).collect();
        let value = "value".repeat(30);
        let rows: Vec<Write> = keys.iter().map(|key| put(A, key, &value)).collect();
        drop(RedbStores.make(&path, &rows).unwrap());
        let whole = fs::read(&path).unwrap();

        // Each but the first becomes the lowest, wherever the file has it.
        for key in &keys[1..] {
            let mut altered = whole.clone();
            for at in 0..whole.len() {
                if whole[at..].starts_with(key.as_bytes()) {
                    altered[at..at + key.len()].copy_from_slice(b"key 0000");
                }
            }
            fs::write(&path, &altered).unwrap();
            let store = open_quickly(&path).unwrap();
            for limit in [1, 7, 1000] {
                match paged(&store, A, limit) {
                    // It was passed over, as another key would be.
                    Ok(entries) => assert!(limit < 1000 && entries.len() < rows.len()),
                    Err(StoreError::Damaged(reason)) => {
                        assert_eq!(reason, "its keys are out of order");
                    }
                    Err(error) => panic!("{key}, {limit} at once: {error:?}"),
                }
            }
        }
    }

    fn is_panic<T>(result: &Result<T, StoreError>) -> bool {
        matches!(result, Err(StoreError::Damaged(reason)) if reason == "redb stopped with an internal error")
    }

    /// The first call for which redb panics, of those that open a file, read it, and save.
    fn call_that_panics(path: &Path) -> Option<&'static str> {
        let opened = open_quickly(path);
        if is_panic(&opened) {
            return Some("open");
        }
        let store = opened.ok()?;
        let read = holds(&store, &first());
        if is_panic(&read) {
            return Some("read");
        }
        is_panic(&store.save(&first())).then_some("save")
    }

    /// Runs itself again, because a hook is the whole process's.
    #[test]
    fn a_panic_of_redb_is_printed_without_its_text() {
        const AGAIN: &str = "SLIP_STREAM_TEST_PANICS";
        if std::env::var_os(AGAIN).is_some() {
            return panic_in_every_way();
        }
        let again = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "--nocapture"])
            .arg("state::redb::tests::a_panic_of_redb_is_printed_without_its_text")
            .env(AGAIN, "1")
            .output()
            .unwrap();
        let stderr = String::from_utf8(again.stderr).unwrap();
        assert!(!stderr.contains("secret"), "{stderr}");
        // Only the file of a place, because the lines of this one move.
        let printed = stderr.lines().map(|line| {
            let start = "redb, which keeps the state file, stopped with an internal error at ";
            let place = line.strip_prefix(start).and_then(|at| at.rsplit_once(':'));
            match place {
                Some((file, number)) if number.parse::<u32>().is_ok() => format!("redb at {file}"),
                _ => line.to_string(),
            }
        });
        let printed: Vec<String> = printed.collect();
        // In the order of `panic_in_every_way`.
        let expected = [
            "redb at src/state/redb.rs",
            "the hook before: on another thread",
            "redb at src/state/redb.rs",
            "the hook before: after it",
            "redb at src/state/redb.rs",
            "redb at src/state/redb.rs",
        ];
        assert_eq!(printed, expected, "{stderr}");
        assert!(again.status.success(), "{stderr}");
    }

    fn panic_in_every_way() {
        std::panic::set_hook(Box::new(|panic| {
            let text = panic.payload_as_str().unwrap_or_default();
            eprintln!("the hook before: {text}");
        }));
        install_panic_hook();

        assert!(caught(|| panic!("secret {}", 1)).is_err());
        // One within another.
        let done = caught(|| {
            assert!(caught(|| ()).is_ok());
            thread::scope(|scope| {
                let other = scope.spawn(|| panic!("on another thread"));
                let _ = other.join();
            });
            panic!("secret {}", 2)
        });
        assert!(done.is_err());
        assert!(catch_unwind(|| panic!("after it")).is_err());

        // One while another unwinds. redb's would end the process here.
        struct PanicsToo;
        impl Drop for PanicsToo {
            fn drop(&mut self) {
                let _ = catch_unwind(|| panic!("secret {}", 4));
            }
        }
        let done = caught(|| {
            let _panics_too = PanicsToo;
            panic!("secret {}", 3)
        });
        assert!(done.is_err());
    }

    #[test]
    fn a_panic_of_redb_is_damage() {
        // For a call that runs while another one panics.
        let poisoned = told(Error::LockPoisoned(std::panic::Location::caller()));
        assert!(is_panic(&Err::<(), _>(poisoned)));

        // At the time of writing, one in 100 makes it panic in a read or a save, and one in
        // 300 when the file is opened.
        const COPIES: usize = 4000;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.redb");
        let [_, closed] = killed_and_closed(&path);
        let copies = Damaged {
            whole: &closed,
            random: 1,
        };
        let mut missing = BTreeSet::from(["open", "read", "save"]);
        for bytes in copies.take(COPIES) {
            fs::write(&path, &bytes).unwrap();
            let Some(call) = call_that_panics(&path).filter(|call| missing.remove(call)) else {
                continue;
            };
            fs::write(&path, &bytes).unwrap();
            let opened = RedbStores.open(&path);
            if call == "open" {
                assert!(is_panic(&opened));
            } else {
                let store = opened.unwrap().unwrap();
                let read = holds(&*store, &first());
                assert!(is_panic(&read) || is_panic(&store.save(&first())), "{call}");
                // Now it refuses everything, also what redb could still do.
                assert!(is_panic(&store.get(A, &[])));
                assert!(is_panic(&store.page("none", b"", 1)));
                assert!(is_panic(&store.save(&[])));
                drop(store);
                let reopened = RedbStores.open(&path);
                assert!(!matches!(reopened, Err(StoreError::InUse)), "{call}");
            }
            if missing.is_empty() {
                return;
            }
        }
        panic!("of {COPIES} altered copies, none made redb panic in these calls: {missing:?}");
    }

    #[test]
    fn opening_after_a_kill_reads_little_of_the_file() {
        const MB: usize = 1 << 20;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.redb");
        let row = |row: u32| Write::Put {
            table: A,
            key: Bytes::copy_from_slice(&row.to_be_bytes()),
            value: vec![row as u8; 3000].into(),
        };
        let rows: Vec<Write> = (0..8000).map(row).collect();
        let store = RedbStores.make(&path, &rows).unwrap();
        store.save(&rows[..10]).unwrap();
        let killed = dir.path().join("killed.redb");
        fs::copy(&path, &killed).unwrap();
        drop(store);
        assert!(fs::metadata(&killed).unwrap().len() as usize > 30 * MB);

        let file = OpenOptions::new().read(true).write(true).open(&killed);
        let file = Watched::over(FileBackend::new(file.unwrap()));
        let read = file.read.clone();
        let store = RedbStore::of(builder().create_with_backend(file).unwrap());
        let read = read.load(Ordering::Relaxed);
        assert!(read < MB, "opening it read {read} bytes");
        assert!(holds(&store, &rows).unwrap());
    }

    /// A file that counts the bytes that are read, and takes only so many writes and syncs,
    /// as if the process died there. It never waits for the disk: what a process wrote stays
    /// when it dies.
    #[derive(Debug)]
    struct Watched {
        file: FileBackend,
        left: Arc<AtomicUsize>,
        read: Arc<AtomicUsize>,
    }

    impl Watched {
        fn over(file: FileBackend) -> Watched {
            Watched {
                file,
                left: Arc::new(AtomicUsize::new(usize::MAX)),
                read: Arc::default(),
            }
        }

        fn step(&self) -> Result<(), BackendError> {
            let take = |left: usize| left.checked_sub(1);
            match self
                .left
                .try_update(Ordering::Relaxed, Ordering::Relaxed, take)
            {
                Ok(_) => Ok(()),
                Err(_) => Err(io::Error::other("cut short").into()),
            }
        }
    }

    impl StorageBackend for Watched {
        fn len(&self) -> Result<u64, BackendError> {
            self.file.len()
        }
        fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), BackendError> {
            self.read.fetch_add(out.len(), Ordering::Relaxed);
            self.file.read(offset, out)
        }
        fn set_len(&self, len: u64) -> Result<(), BackendError> {
            self.step()?;
            self.file.set_len(len)
        }
        fn sync_data(&self) -> Result<(), BackendError> {
            self.step()
        }
        fn write(&self, offset: u64, data: &[u8]) -> Result<(), BackendError> {
            self.step()?;
            self.file.write(offset, data)
        }
        fn close(&self) -> Result<(), BackendError> {
            self.file.close()
        }
        fn try_lock_range(&self, from: Bound<u64>, to: Bound<u64>) -> Result<bool, BackendError> {
            self.file.try_lock_range(from, to)
        }
    }

    #[test]
    fn a_file_cut_short_while_it_is_made_stops_nobody() {
        let (mut cut_before, mut cut_after) = (0, 0);
        for steps in 0.. {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("state.redb");
            let left = Arc::new(AtomicUsize::new(steps));
            let working = working_name(&path).unwrap();
            let file = Watched {
                left: left.clone(),
                ..Watched::over(new_file(&working).unwrap())
            };
            let made = store_in(file, &first())
                .and_then(|store| give_name(&working, &path).map(|()| store));
            let was_made = made.is_ok();
            // Closing the file writes to it too.
            drop(made);

            let opened = RedbStores.open(&path).unwrap();
            assert_eq!(opened.is_some(), was_made, "{steps} steps");
            let store = match opened {
                Some(store) => store,
                None => RedbStores.make(&path, &first()).unwrap(),
            };
            assert!(holds(&*store, &first()).unwrap(), "{steps} steps");
            drop(store);
            drop(open(&path));
            assert_eq!(names(dir.path()), ["state.redb"], "{steps} steps");

            if left.load(Ordering::Relaxed) > 0 {
                break;
            }
            match was_made {
                false => cut_before += 1,
                true => cut_after += 1,
            }
        }
        assert!(
            cut_before > 0 && cut_after > 0,
            "cut {cut_before} times before it had its name, and {cut_after} after"
        );
    }
}
