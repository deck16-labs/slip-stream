//! The state as one redb file. Only this module knows redb.

use std::fs::{self, File, OpenOptions};
use std::io;
use std::ops::Bound;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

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
    fn open(&self, path: &Path) -> Result<Option<Box<dyn Store>>, StoreError> {
        let database = match builder().open(path) {
            Err(DatabaseError::Storage(StorageError::Io(error)))
                if error.kind() == io::ErrorKind::NotFound =>
            {
                return Ok(None);
            }
            opened => opened.map_err(told)?,
        };
        remove_leftovers(path);
        Ok(Some(Box::new(RedbStore { database })))
    }

    fn make(&self, path: &Path, first: &[Write]) -> Result<Box<dyn Store>, StoreError> {
        let working = working_name(path)?;
        let made = new_file(&working)
            .and_then(|file| store_in(file, first))
            .and_then(|store| give_name(&working, path).map(|()| store));
        if made.is_err() {
            // A start that goes on failing would leave one each time.
            let _ = fs::remove_file(&working);
        }
        Ok(Box::new(made?))
    }
}

fn builder() -> Builder {
    let mut builder = Builder::new();
    builder
        .set_cache_size(CACHE)
        // Without it, redb may panic on a damaged file. It reads the whole file.
        .set_check_integrity_on_open(true);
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
    let database = builder().create_with_backend(file).map_err(told)?;
    let mut store = RedbStore { database };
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

/// What a redb error means here.
fn told(error: impl Into<Error>) -> StoreError {
    match error.into() {
        Error::DatabaseAlreadyOpen | Error::LockProtocolMismatch => StoreError::InUse,
        Error::Corrupted(reason) => StoreError::Damaged(reason),
        Error::Io(error) if error.kind() == io::ErrorKind::InvalidData => {
            StoreError::Damaged(error.to_string())
        }
        // The error's own text speaks of a buffer.
        Error::Io(error) if error.kind() == io::ErrorKind::UnexpectedEof => {
            StoreError::Damaged("it ends too early".to_string())
        }
        Error::Io(error) => StoreError::Io(error),
        // redb files, but none that a slip-stream wrote.
        error @ (Error::UpgradeRequired(_)
        | Error::TableTypeMismatch(_)
        | Error::TableIsMultimap(_)
        | Error::TypeDefinitionChanged(_)) => StoreError::Damaged(error.to_string()),
        error => StoreError::Io(io::Error::other(error.to_string())),
    }
}

/// An open redb file. redb keeps it locked as long as this lives.
pub struct RedbStore {
    database: Database,
}

type Bytes = &'static [u8];

fn definition(table: Table) -> TableDefinition<'static, Bytes, Bytes> {
    TableDefinition::new(table)
}

impl RedbStore {
    /// `None` when nothing was ever put in the table.
    fn table(&self, table: Table) -> Result<Option<ReadOnlyTable<Bytes, Bytes>>, StoreError> {
        let read = self.database.begin_read().map_err(told)?;
        match read.open_table(definition(table)) {
            Err(TableError::TableDoesNotExist(_)) => Ok(None),
            opened => opened.map(Some).map_err(told),
        }
    }
}

impl Store for RedbStore {
    fn get(&self, table: Table, key: &[u8]) -> Result<Option<Vec<u8>>, StoreError> {
        let Some(table) = self.table(table)? else {
            return Ok(None);
        };
        let value = table.get(key).map_err(told)?;
        Ok(value.map(|value| value.value().to_vec()))
    }

    fn next(&self, table: Table, from: &[u8]) -> Result<Option<Entry>, StoreError> {
        let Some(table) = self.table(table)? else {
            return Ok(None);
        };
        let first = table.range(from..).map_err(told)?.next();
        let first = first.transpose().map_err(told)?;
        Ok(first.map(|(key, value)| (key.value().to_vec(), value.value().to_vec())))
    }

    fn save(&mut self, writes: &[Write]) -> Result<(), StoreError> {
        // One that is dropped before its commit changes nothing.
        let transaction = self.database.begin_write().map_err(told)?;
        for write in writes {
            let (Write::Put { table, .. } | Write::DeleteRange { table, .. }) = write;
            let mut table = transaction.open_table(definition(table)).map_err(told)?;
            match write {
                Write::Put { key, value, .. } => {
                    table.insert(&key[..], &value[..]).map_err(told)?;
                }
                Write::DeleteRange { from, to, .. } => {
                    let to = to.as_deref().map_or(Bound::Unbounded, Bound::Excluded);
                    table
                        .retain_in((Bound::Included(&from[..]), to), |_, _| false)
                        .map_err(told)?;
                }
            }
        }
        // redb's default is a commit that is durable when it returns.
        transaction.commit().map_err(told)
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Barrier};
    use std::thread;

    use redb::BackendError;

    use super::*;

    const A: Table = "a";
    const B: Table = "b";

    fn put(table: Table, key: &str, value: &str) -> Write {
        Write::Put {
            table,
            key: key.into(),
            value: value.into(),
        }
    }

    fn delete(table: Table, from: &str, to: Option<&str>) -> Write {
        Write::DeleteRange {
            table,
            from: from.into(),
            to: to.map(Into::into),
        }
    }

    /// What a new file holds: more than one page of it.
    fn first() -> Vec<Write> {
        let entry = |n: usize| put(A, &format!("key {n:03}"), &format!("{n:03}").repeat(50));
        let mut writes: Vec<Write> = (0..100).map(entry).collect();
        writes.push(put(B, "one", "1"));
        writes
    }

    /// Every entry of a table, in the order `next` gives them.
    fn entries(store: &dyn Store, table: Table) -> Result<Vec<(String, String)>, StoreError> {
        let text = |bytes: &[u8]| String::from_utf8(bytes.to_vec()).unwrap();
        let mut entries = Vec::new();
        let mut from = Vec::new();
        while let Some((key, value)) = store.next(table, &from)? {
            entries.push((text(&key), text(&value)));
            from = key;
            from.push(0);
        }
        Ok(entries)
    }

    /// Whether the store holds `writes`, which only put, and nothing else in their tables.
    fn holds(store: &dyn Store, writes: &[Write]) -> Result<bool, StoreError> {
        for table in [A, B] {
            let mut expected: Vec<(String, String)> = Vec::new();
            for write in writes {
                match write {
                    Write::Put {
                        table: of,
                        key,
                        value,
                    } if *of == table => expected.push((
                        String::from_utf8(key.clone()).unwrap(),
                        String::from_utf8(value.clone()).unwrap(),
                    )),
                    Write::Put { .. } => {}
                    Write::DeleteRange { .. } => panic!("only puts"),
                }
            }
            if entries(store, table)? != expected {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn open(path: &Path) -> Box<dyn Store> {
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
        let mut store = open(&path);
        assert!(holds(&*store, &first()).unwrap());

        // In the order they are given, over what is there.
        store
            .save(&[
                delete(A, "", None),
                put(A, "a", "old"),
                put(A, "c", "3"),
                put(A, "b", "2"),
                put(A, "ab", "12"),
                put(A, "a", "1"),
                put(B, "two", "2"),
            ])
            .unwrap();
        drop(store);
        let mut store = open(&path);
        let pair = |key: &str, value: &str| (key.to_string(), value.to_string());
        assert_eq!(
            entries(&*store, A).unwrap(),
            [
                pair("a", "1"),
                pair("ab", "12"),
                pair("b", "2"),
                pair("c", "3")
            ]
        );
        assert_eq!(store.get(A, b"ab").unwrap().as_deref(), Some(&b"12"[..]));
        assert_eq!(store.get(A, b"aa").unwrap(), None);
        assert_eq!(store.get("none", b"a").unwrap(), None);
        assert_eq!(store.next(A, b"d").unwrap(), None);
        assert_eq!(store.next("none", b"").unwrap(), None);

        // Up to `to` and without it, and nothing when that is not past `from`.
        store
            .save(&[
                delete(A, "ab", Some("c")),
                delete(B, "two", Some("one")),
                delete("none", "", None),
            ])
            .unwrap();
        drop(store);
        let mut store = open(&path);
        assert_eq!(
            entries(&*store, A).unwrap(),
            [pair("a", "1"), pair("c", "3")]
        );
        assert_eq!(
            entries(&*store, B).unwrap(),
            [pair("one", "1"), pair("two", "2")]
        );
        store.save(&[delete(A, "b", None)]).unwrap();
        drop(store);
        assert_eq!(entries(&*open(&path), A).unwrap(), [pair("a", "1")]);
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

    #[test]
    fn damage_is_told_and_never_panics() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.redb");
        let mut store = RedbStores.make(&path, &first()).unwrap();
        for _ in 0..5 {
            store.save(&first()).unwrap();
        }
        // As a kill leaves it: redb has not put it in order, nor made it shorter.
        let killed = fs::read(&path).unwrap();
        drop(store);
        let whole = fs::read(&path).unwrap();

        // Whether it is told. What is not told must read whole.
        let is_told = |name: &str, bytes: &[u8]| {
            let path = dir.path().join(name);
            fs::write(&path, bytes).unwrap();
            let read = match RedbStores.open(&path) {
                Ok(store) => holds(&*store.expect("there is a file"), &first()),
                Err(error) => Err(error),
            };
            match read {
                Ok(true) => false,
                Ok(false) => panic!("{name} reads as something else"),
                Err(StoreError::Damaged(reason)) => {
                    assert!(!reason.is_empty(), "{name}");
                    true
                }
                Err(error) => panic!("{name}: {error:?}"),
            }
        };
        assert!(is_told("foreign", b"hello\n"));
        assert!(!is_told("whole", &whole) && !is_told("killed", &killed));
        // redb finds these in different ways: by the header, by the length, or by a read
        // past the end, as it does at whole pages of a file that was not closed.
        for (name, bytes) in [("whole", &whole), ("killed", &killed)] {
            let len = bytes.len();
            for cut in [0, 1, 14, 100, 315, 320, 8192, 65536, len / 2, len - 1] {
                assert!(
                    is_told(&format!("{name}-{cut}"), &bytes[..cut]),
                    "{name} {cut}"
                );
            }
        }

        // Each has 16 other bytes somewhere, from a generator that gives the same ones
        // in every run.
        let mut random = 1_u64;
        let mut next = || {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            random
        };
        let mut told = 0;
        for copy in 0..100 {
            let mut altered = whole.clone();
            let at = next() as usize % (whole.len() - 16);
            altered[at..at + 8].copy_from_slice(&next().to_le_bytes());
            altered[at + 8..at + 16].copy_from_slice(&next().to_le_bytes());
            told += usize::from(is_told(&format!("altered-{copy}"), &altered));
        }
        assert!(told > 0, "no copy was found damaged");
    }

    /// A file that takes only so many writes and syncs, as if the process died there.
    #[derive(Debug)]
    struct CutShort {
        file: FileBackend,
        left: Arc<AtomicUsize>,
    }

    impl CutShort {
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

    impl StorageBackend for CutShort {
        fn len(&self) -> Result<u64, BackendError> {
            self.file.len()
        }
        fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), BackendError> {
            self.file.read(offset, out)
        }
        fn set_len(&self, len: u64) -> Result<(), BackendError> {
            self.step()?;
            self.file.set_len(len)
        }
        fn sync_data(&self) -> Result<(), BackendError> {
            self.step()?;
            self.file.sync_data()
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
            let file = CutShort {
                file: new_file(&working).unwrap(),
                left: left.clone(),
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
