//! The state file: everything the engine needs to resume, in one file of `state_dir`.
//! What belongs together is saved together, so that slip-stream can be killed at any
//! point.

pub(crate) mod checksum;
pub mod mirrors;
pub mod redb;
pub mod store;

use std::collections::BTreeSet;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;
use serde_json::Value;
use tokio::task::{JoinError, JoinHandle, spawn_blocking};

use self::mirrors::{AGAIN, MIRRORS, MISSING, Mirrors};
use self::redb::RedbStores;
pub use self::redb::install_panic_hook;
use crate::model::{
    RecordedModel, RecordedTable, columns_from_json, columns_to_json, key_from_json,
};
use crate::pairing::PairingId;
use crate::position::Position;
use crate::source::{Record, RecordChange, Records, StreamNames};
use store::{Store, StoreError, Stores, Table, Write};

/// The format this slip-stream writes, and the only one it goes on from. Format 1 had no
/// mirrors.
pub const FORMAT: u32 = 2;

const META: Table = "meta";
const MODELS: Table = "models";
const TABLES: Table = "tables";
/// How far the reads of the first copy are with each source table.
const READ: Table = "read";
/// The same for the copies' rows of it.
const WRITTEN: Table = "written";
const SOURCE: Table = "source";

/// The steps of the first copy, as `meta` has them.
const READING: u8 = 1;
const CATCHING_UP: u8 = 2;
const WRITING: u8 = 3;
const COPIES_WRITTEN: u8 = 4;

/// Every table of a state file.
const EVERY_TABLE: [Table; 9] = [
    META, MODELS, TABLES, READ, WRITTEN, SOURCE, MIRRORS, MISSING, AGAIN,
];

/// How many entries a loop over a table reads at once.
const PAGE: usize = 256;

/// The state file of a `state_dir`.
pub fn file_in(dir: &Path) -> PathBuf {
    dir.join("state.redb")
}

/// A `state_dir`, and what keeps the state in it.
#[derive(Clone)]
pub struct StateDir {
    dir: PathBuf,
    stores: Arc<dyn Stores>,
}

impl StateDir {
    pub fn new(dir: &Path) -> StateDir {
        StateDir::kept_by(dir, Arc::new(RedbStores))
    }

    pub fn kept_by(dir: &Path, stores: Arc<dyn Stores>) -> StateDir {
        StateDir {
            dir: dir.to_path_buf(),
            stores,
        }
    }

    /// The folder.
    pub fn path(&self) -> &Path {
        &self.dir
    }
}

/// What a pipeline begins with.
#[derive(Debug, Clone)]
pub struct NewPipeline {
    pub pairing: PairingId,
    pub names: StreamNames,
    pub models: Vec<RecordedModel>,
    pub tables: Vec<RecordedTable>,
    pub position: Position,
    pub records: Vec<RecordChange>,
}

/// Which step the first copy is in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FirstCopy {
    /// The source's tables are read into the mirrors.
    Read,
    /// The mirrors are right once they reach `end`, but for the rows that are marked then.
    /// `round` is 1 until rows are read again, and one more each time.
    CatchUp { end: Position, round: u32 },
    /// From here on the mirrors are the tables as of `Saved::position`.
    Write,
    /// The copies were written at `at`. They go live at the first flush at or past `end`.
    Written { at: Position, end: Position },
}

/// How far a step is with one table.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Progress {
    /// The last row's key, as `RowKey::to_bytes` gives it.
    pub after: Option<Bytes>,
    pub rows: u64,
    pub done: bool,
}

/// All but the source's records.
#[derive(Debug, Clone, PartialEq)]
pub struct Saved {
    pub pairing: PairingId,
    /// Whether the destination has its copies, as far as is known.
    pub destination_made: bool,
    pub names: StreamNames,
    /// In the order of their names.
    pub models: Vec<RecordedModel>,
    /// In the order of their recorded names, which is not always the plan's.
    pub tables: Vec<RecordedTable>,
    pub first_copy: FirstCopy,
    /// What was read into the mirror of each of `tables`.
    pub read: Vec<Progress>,
    /// Every change that those reads could have seen is before this, as the source said.
    /// `None` before the first of them is saved, and for a source that never shows less than
    /// it did before.
    pub seen: Option<Position>,
    /// What was written from it to the copies.
    pub written: Vec<Progress>,
    /// The number of the last flush of the copies' first rows.
    pub flush: u64,
    /// The saved position. The mirrors have everything up to it from step 2 of the first
    /// copy on, and the destination from step 4 on.
    pub position: Position,
}

/// What `State::open` found.
// There is one of it at a time, so its size costs nothing.
#[expect(clippy::large_enum_variant)]
pub enum Opened {
    State(State),
    Older(Older),
}

impl Opened {
    /// The names of the stream that it is of, and the pairing of its copies.
    pub fn whose(&self) -> (&StreamNames, PairingId) {
        match self {
            Opened::State(state) => (&state.saved.names, state.saved.pairing),
            Opened::Older(older) => (&older.names, older.pairing),
        }
    }
}

/// A file of an earlier slip-stream, which stays locked as long as this lives.
pub struct Older {
    pub format: u32,
    pub names: StreamNames,
    pub pairing: PairingId,
    /// Never read: it keeps the lock.
    _store: Arc<dyn Store>,
}

/// An open state file.
///
/// It makes one save at a time, on a thread that keeps the file locked until the save is
/// done. So whoever lets go of a state while `is_saving` asks for `save_done` first, or the
/// next one to open the file finds it in use. The other calls that save wait for that
/// themselves, and must be awaited to their end, never dropped, as `select!` drops the
/// branches that lose. None of them may be called while `is_saving`. The reads of `Mirrors`
/// keep the file locked in the same way.
pub struct State {
    path: PathBuf,
    /// Shared with a save, which runs on a thread of its own.
    store: Arc<dyn Store>,
    saved: Saved,
    /// The save that `begin_save` began, until `save_done` has given its result.
    running: Option<Running>,
    mirrors: Mirrors,
}

struct Running {
    position: Position,
    done: JoinHandle<Result<(), StoreError>>,
}

impl State {
    /// `None` when there is no file.
    pub fn open(dir: &StateDir) -> Result<Option<Opened>, StateError> {
        let path = file_in(&dir.dir);
        let Some(store) = dir.stores.open(&path).map_err(problem(&path, "open"))? else {
            return Ok(None);
        };
        let reader = Reader {
            path: &path,
            store: &*store,
        };
        // First, because another format may have anything in the other entries.
        let format = reader.format()?;
        if format > FORMAT {
            return Err(StateError::Format {
                path,
                found: format,
            });
        }
        if format < FORMAT {
            let (names, pairing) = (reader.names()?, reader.pairing()?);
            return Ok(Some(Opened::Older(Older {
                format,
                names,
                pairing,
                _store: store,
            })));
        }
        let (saved, numbers) = reader.saved()?;
        let mirrors = Mirrors::open(&path, &store, numbers, &saved.tables)?;
        Ok(Some(Opened::State(State {
            path,
            store,
            saved,
            running: None,
            mirrors,
        })))
    }

    /// Makes the file. When there is one by now, that is `InUse`.
    pub async fn make(dir: &StateDir, new: NewPipeline) -> Result<State, StateError> {
        let path = file_in(&dir.dir);
        let (saved, numbers, writes) = begin(new);
        let (stores, at) = (dir.stores.clone(), path.clone());
        let store = blocking(move || stores.make(&at, &writes))
            .await
            .map_err(problem(&path, "write"))?;
        Ok(State {
            mirrors: Mirrors::empty(&path, &store, numbers),
            path,
            store,
            saved,
            running: None,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn saved(&self) -> &Saved {
        &self.saved
    }

    /// The source's own records.
    pub fn records(&self) -> impl Records + '_ {
        SourceRecords(self)
    }

    pub fn mirrors(&self) -> &Mirrors {
        &self.mirrors
    }

    /// Changes to them wait in memory for the next `begin_save`.
    pub fn mirrors_mut(&mut self) -> &mut Mirrors {
        &mut self.mirrors
    }

    /// Puts a new pipeline in place of one whose destination was never made.
    pub async fn make_again(&mut self, new: NewPipeline) -> Result<(), StateError> {
        let (saved, numbers, first) = begin(new);
        let mut writes: Vec<Write> = EVERY_TABLE.map(delete_all).into();
        writes.extend(first);
        self.write(writes).await?;
        self.saved = saved;
        self.mirrors = Mirrors::empty(&self.path, &self.store, numbers);
        Ok(())
    }

    /// The destination has made its copies.
    pub async fn destination_made(&mut self) -> Result<(), StateError> {
        self.write(vec![put(META, "made", [1])]).await?;
        self.saved.destination_made = true;
        Ok(())
    }

    /// Step 1: the mirror of the table at `place` has the rows that `progress` counts, and
    /// the source had shown nothing past `seen` when they were read. Saves all of it together.
    /// The source can be behind what it showed an earlier run, whose rows are still here: so
    /// `Saved::seen` never goes back. `place` is an index into `Saved::tables`, here and below.
    pub async fn rows_read(
        &mut self,
        place: usize,
        progress: Progress,
        seen: Option<Position>,
    ) -> Result<(), StateError> {
        let seen = seen.max(self.saved.seen);
        let name = &self.saved.tables[place].table;
        let mut writes = vec![put(READ, name, progress.to_bytes())];
        writes.extend(seen.map(|seen| put(META, "seen", seen.to_bytes())));
        self.write_with_mirrors(writes).await?;
        self.saved.read[place] = progress;
        self.saved.seen = seen;
        Ok(())
    }

    /// Step 1 is over. The mirrors are right once they reach `end`.
    pub async fn read_ended(&mut self, end: Position) -> Result<(), StateError> {
        let round = 1;
        self.write_with_mirrors(vec![
            put(META, "step", [CATCHING_UP]),
            put(META, "mirror_end", end.to_bytes()),
            put(META, "round", u32::to_be_bytes(round)),
        ])
        .await?;
        self.saved.first_copy = FirstCopy::CatchUp { end, round };
        Ok(())
    }

    /// Step 2: saves the rows that were read again, which wait in the mirrors, with their
    /// marks gone, `rows` as the ones of this round, and the new end of the step. All
    /// together: until the mirrors reach that end, such a row can have a value that is newer
    /// than the rest of it. `rows` are the names that `Mirrors::key` gave. Nothing else may
    /// wait in the mirrors, because the position stays.
    pub async fn read_again(
        &mut self,
        rows: BTreeSet<Bytes>,
        end: Position,
    ) -> Result<(), StateError> {
        let FirstCopy::CatchUp { round, .. } = self.saved.first_copy else {
            panic!("rows are read again in step 2 only");
        };
        let round = round + 1;
        let mut writes = vec![
            put(META, "mirror_end", end.to_bytes()),
            put(META, "round", round.to_be_bytes()),
            delete_all(AGAIN),
        ];
        writes.extend(rows.iter().map(|row| Write::Put {
            table: AGAIN,
            key: row.clone(),
            value: Bytes::new(),
        }));
        self.write_with_mirrors(writes).await?;
        self.mirrors.set_read_again(rows);
        self.saved.first_copy = FirstCopy::CatchUp { end, round };
        Ok(())
    }

    /// Step 2 is over: the mirrors are the tables as of the saved position. Only once
    /// everything in them is saved, and no row has a missing value.
    pub async fn caught_up(&mut self) -> Result<(), StateError> {
        self.assert_idle();
        self.mirrors.assert_saved();
        self.mirrors.assert_whole();
        self.write(vec![put(META, "step", [WRITING]), delete_all(AGAIN)])
            .await?;
        self.mirrors.set_read_again(BTreeSet::new());
        self.saved.first_copy = FirstCopy::Write;
        Ok(())
    }

    /// Step 3: the destination has flush `flush`, and with it what the models give for every
    /// row of the table at `place` that `progress` counts.
    pub async fn rows_written(
        &mut self,
        flush: u64,
        place: usize,
        progress: Progress,
    ) -> Result<(), StateError> {
        let name = &self.saved.tables[place].table;
        self.write(vec![
            put(META, "flush", flush.to_be_bytes()),
            put(WRITTEN, name, progress.to_bytes()),
        ])
        .await?;
        self.saved.flush = flush;
        self.saved.written[place] = progress;
        Ok(())
    }

    /// Step 3 is over: the destination has flush `flush`, its last. The copies were written at
    /// the saved position, and are whole once the stream reaches `end`.
    pub async fn copies_written(&mut self, flush: u64, end: Position) -> Result<(), StateError> {
        let at = self.saved.position;
        self.write(vec![
            put(META, "step", [COPIES_WRITTEN]),
            put(META, "flush", flush.to_be_bytes()),
            put(META, "written_at", at.to_bytes()),
            put(META, "fill_end", end.to_bytes()),
        ])
        .await?;
        self.saved.flush = flush;
        self.saved.first_copy = FirstCopy::Written { at, end };
        Ok(())
    }

    /// The engine has gone through everything up to `position`, and from step 4 of the first
    /// copy on the destination has it all. `records` is what the source wants to remember with
    /// it. Begins to save both, with every change of the mirrors that waits, on a thread of its
    /// own. Only when no save runs. Panics after a save that failed: the file does not have
    /// that one's changes, and this one would leave them out.
    pub fn begin_save(&mut self, position: Position, records: Vec<RecordChange>) {
        self.assert_idle();
        let mut writes = vec![put(META, "position", position.to_bytes())];
        writes.extend(records.into_iter().map(record));
        let changes = self.mirrors.begin_save();
        let store = self.store.clone();
        self.running = Some(Running {
            position,
            done: spawn_blocking(move || {
                changes.add_to(&mut writes);
                store.save(&writes)
            }),
        });
    }

    /// Whether a save runs, or is done and `save_done` has not said so yet.
    pub fn is_saving(&self) -> bool {
        self.running.is_some()
    }

    /// Waits for the save that runs, and gives its position, which is the saved one from
    /// then on. `None` when none runs. Whoever drops this may ask again.
    pub async fn save_done(&mut self) -> Result<Option<Position>, StateError> {
        let Some(running) = &mut self.running else {
            return Ok(None);
        };
        // The only wait. Until it is over, everything stays where the next call finds it.
        let done = (&mut running.done).await;
        let position = running.position;
        self.running = None;
        done.unwrap_or_else(panic_on)
            .map_err(problem(&self.path, "write"))?;
        self.mirrors.save_done();
        self.saved.position = position;
        Ok(Some(position))
    }

    /// `begin_save` and `save_done`, for whoever waits for the save.
    pub async fn save(
        &mut self,
        position: Position,
        records: Vec<RecordChange>,
    ) -> Result<(), StateError> {
        self.begin_save(position, records);
        self.save_done().await.map(|_| ())
    }

    /// The error for a last key in `Saved::read` that is not one of its table.
    pub fn read_unreadable(&self) -> StateError {
        unreadable(&self.path, READ)
    }

    /// The same for `Saved::written`.
    pub fn written_unreadable(&self) -> StateError {
        unreadable(&self.path, WRITTEN)
    }

    fn assert_idle(&self) {
        assert!(!self.is_saving(), "a save of the state runs already");
    }

    /// `write`, with every change of the mirrors that waits.
    async fn write_with_mirrors(&mut self, mut writes: Vec<Write>) -> Result<(), StateError> {
        self.assert_idle();
        let changes = self.mirrors.begin_save();
        let store = self.store.clone();
        let done = blocking(move || {
            changes.add_to(&mut writes);
            store.save(&writes)
        });
        done.await.map_err(problem(&self.path, "write"))?;
        self.mirrors.save_done();
        Ok(())
    }

    async fn write(&self, writes: Vec<Write>) -> Result<(), StateError> {
        self.assert_idle();
        let store = self.store.clone();
        blocking(move || store.save(&writes))
            .await
            .map_err(problem(&self.path, "write"))
    }
}

/// Runs `work`, which waits for the disk, on a thread where that holds nobody up.
async fn blocking<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    spawn_blocking(work).await.unwrap_or_else(panic_on)
}

/// Goes on with a panic of another thread on this one.
fn panic_on<T>(error: JoinError) -> T {
    std::panic::resume_unwind(error.into_panic())
}

struct SourceRecords<'a>(&'a State);

impl Records for SourceRecords<'_> {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StateError> {
        let State { path, store, .. } = self.0;
        let value = value_of(&**store, SOURCE, key);
        let value = value.map_err(problem(path, "read"))?;
        Ok(value.map(Vec::from))
    }

    fn next(&self, from: &[u8]) -> Result<Option<Record>, StateError> {
        let State { path, store, .. } = self.0;
        let page = store.page(SOURCE, from, 1);
        let mut page = page.map_err(problem(path, "read"))?;
        Ok(page.pop().map(|(key, value)| (key.into(), value.into())))
    }

    fn unreadable(&self) -> StateError {
        unreadable(&self.0.path, SOURCE)
    }
}

/// What one key has.
fn value_of(store: &dyn Store, table: Table, key: &[u8]) -> Result<Option<Bytes>, StoreError> {
    let mut values = store.get(table, &[Bytes::copy_from_slice(key)])?;
    Ok(values.pop().flatten())
}

/// What the file of a new pipeline says, the number of each table's mirror, and what to
/// write for them.
fn begin(new: NewPipeline) -> (Saved, Vec<u32>, Vec<Write>) {
    let NewPipeline {
        pairing,
        names,
        mut models,
        mut tables,
        position,
        records,
    } = new;
    // As they come out of the file.
    models.sort_by(|a, b| a.name.cmp(&b.name));
    tables.sort_by(|a, b| a.table.cmp(&b.table));
    let progress = vec![Progress::default(); tables.len()];
    let numbers: Vec<u32> = (0..).take(tables.len()).collect();

    let mut writes = vec![
        put(META, "version", FORMAT.to_be_bytes()),
        put(META, "pairing", pairing.to_bytes()),
        put(META, "made", [0]),
        put(META, "names", names_to_json(&names)),
        put(META, "step", [READING]),
        put(META, "flush", 0_u64.to_be_bytes()),
        put(META, "position", position.to_bytes()),
    ];
    for model in &models {
        writes.push(put(MODELS, &model.name, model_to_json(model)));
    }
    for ((table, number), progress) in tables.iter().zip(&numbers).zip(&progress) {
        let name = &table.table;
        writes.push(put(TABLES, name, table_to_json(table, *number)));
        writes.push(put(READ, name, progress.to_bytes()));
        writes.push(put(WRITTEN, name, progress.to_bytes()));
    }
    writes.extend(records.into_iter().map(record));

    let saved = Saved {
        pairing,
        destination_made: false,
        names,
        models,
        tables,
        first_copy: FirstCopy::Read,
        read: progress.clone(),
        seen: None,
        written: progress,
        flush: 0,
        position,
    };
    (saved, numbers, writes)
}

/// Deletes every entry of `table`.
fn delete_all(table: Table) -> Write {
    Write::DeleteRange {
        table,
        from: Bytes::new(),
        to: None,
    }
}

fn put(table: Table, key: &str, value: impl Into<Vec<u8>>) -> Write {
    Write::Put {
        table,
        key: Bytes::copy_from_slice(key.as_bytes()),
        value: value.into().into(),
    }
}

fn record(change: RecordChange) -> Write {
    match change {
        RecordChange::Put { key, value } => Write::Put {
            table: SOURCE,
            key: key.into(),
            value: value.into(),
        },
        RecordChange::DeleteRange { from, to } => Write::DeleteRange {
            table: SOURCE,
            from: from.into(),
            to: Some(to.into()),
        },
    }
}

/// Reads the file's entries.
struct Reader<'a> {
    path: &'a Path,
    store: &'a dyn Store,
}

impl Reader<'_> {
    // These three are the same in every format.

    fn format(&self) -> Result<u32, StateError> {
        self.meta("version", |value| {
            Some(u32::from_be_bytes(value.try_into().ok()?)).filter(|format| *format > 0)
        })
    }

    fn names(&self) -> Result<StreamNames, StateError> {
        self.meta("names", names_from_json)
    }

    fn pairing(&self) -> Result<PairingId, StateError> {
        self.meta("pairing", |value| {
            Some(PairingId::from_bytes(value.try_into().ok()?))
        })
    }

    /// All of it, and the number of each table's mirror.
    fn saved(&self) -> Result<(Saved, Vec<u32>), StateError> {
        let models = self.named(MODELS, model_from_json)?;
        let tables = self.named(TABLES, table_from_json)?;
        let (tables, numbers): (Vec<RecordedTable>, Vec<u32>) = tables.into_iter().unzip();
        // Two tables in one mirror would take each other's rows.
        if numbers.iter().collect::<BTreeSet<_>>().len() < numbers.len() {
            return Err(self.unreadable(TABLES));
        }
        let progress = |of: Table| {
            let progress = tables.iter().map(|table| {
                let progress = self.get(of, &table.table)?;
                progress
                    .and_then(|progress| Progress::from_bytes(&progress))
                    .ok_or_else(|| self.unreadable(of))
            });
            progress.collect::<Result<Vec<Progress>, StateError>>()
        };
        let (read, written) = (progress(READ)?, progress(WRITTEN)?);
        // Not every file has it.
        let seen = self.get(META, "seen")?;
        let seen = seen.map(|seen| position(&seen).ok_or_else(|| self.unreadable("seen")));
        let saved = Saved {
            pairing: self.pairing()?,
            destination_made: self.meta("made", |value| match value {
                [0] => Some(false),
                [1] => Some(true),
                _ => None,
            })?,
            names: self.names()?,
            models,
            tables,
            first_copy: self.first_copy()?,
            read,
            seen: seen.transpose()?,
            written,
            flush: self.meta("flush", |value| {
                Some(u64::from_be_bytes(value.try_into().ok()?))
            })?,
            position: self.meta("position", position)?,
        };
        Ok((saved, numbers))
    }

    /// The step, and what it needs to know. What an earlier step left is not read.
    fn first_copy(&self) -> Result<FirstCopy, StateError> {
        let step = self.meta("step", |step| match step {
            [step @ READING..=COPIES_WRITTEN] => Some(*step),
            _ => None,
        })?;
        Ok(match step {
            READING => FirstCopy::Read,
            CATCHING_UP => FirstCopy::CatchUp {
                end: self.meta("mirror_end", position)?,
                round: self.meta("round", |round| {
                    Some(u32::from_be_bytes(round.try_into().ok()?))
                })?,
            },
            WRITING => FirstCopy::Write,
            _ => FirstCopy::Written {
                at: self.meta("written_at", position)?,
                end: self.meta("fill_end", position)?,
            },
        })
    }

    fn get(&self, table: Table, key: &str) -> Result<Option<Bytes>, StateError> {
        let value = value_of(self.store, table, key.as_bytes());
        value.map_err(problem(self.path, "read"))
    }

    /// An entry of `meta` that every file has.
    fn meta<T>(&self, key: &str, read: impl FnOnce(&[u8]) -> Option<T>) -> Result<T, StateError> {
        let value = self.get(META, key)?;
        value
            .and_then(|value| read(&value))
            .ok_or_else(|| self.unreadable(key))
    }

    /// Every entry of a table whose keys are names, in their order.
    fn named<T>(
        &self,
        table: Table,
        read: impl Fn(String, &[u8]) -> Option<T>,
    ) -> Result<Vec<T>, StateError> {
        self.entries(table, |key, value| {
            read(String::from_utf8(key.into()).ok()?, value)
        })
    }

    /// Every entry of a table, in the order of their keys.
    fn entries<T>(
        &self,
        table: Table,
        read: impl Fn(Bytes, &[u8]) -> Option<T>,
    ) -> Result<Vec<T>, StateError> {
        let mut entries = Vec::new();
        let mut from = Vec::new();
        loop {
            let page = self.store.page(table, &from, PAGE);
            let page = page.map_err(problem(self.path, "read"))?;
            let Some((last, _)) = page.last() else {
                return Ok(entries);
            };
            from = following(last);
            for (key, value) in page {
                let entry = read(key, &value);
                entries.push(entry.ok_or_else(|| self.unreadable(table))?);
            }
        }
    }

    fn unreadable(&self, entry: &str) -> StateError {
        unreadable(self.path, entry)
    }
}

/// The first key that can follow `key`.
fn following(key: &[u8]) -> Vec<u8> {
    [key, &[0]].concat()
}

/// Names the entry, or its table. A value may be of the customer's, so it stays out.
fn unreadable(path: &Path, entry: &str) -> StateError {
    StateError::Damaged {
        path: path.to_path_buf(),
        reason: format!("its entry `{entry}` cannot be read"),
    }
}

fn position(value: &[u8]) -> Option<Position> {
    Some(Position::from_bytes(value.try_into().ok()?))
}

/// `[["system_id","7555"],["database","app"]]`
fn names_to_json(names: &StreamNames) -> String {
    let pair = |(name, value): &(String, String)| Value::from(vec![&name[..], &value[..]]);
    Value::Array(names.0.iter().map(pair).collect()).to_string()
}

fn names_from_json(value: &[u8]) -> Option<StreamNames> {
    serde_json::from_slice(value).ok().map(StreamNames)
}

// The objects are written by hand to keep their members in this order.

/// `{"table":"public.orders","sql":"select * from orders"}`
fn model_to_json(model: &RecordedModel) -> String {
    format!(
        "{{\"table\":{},\"sql\":{}}}",
        Value::from(&model.table[..]),
        Value::from(&model.sql[..])
    )
}

fn model_from_json(name: String, value: &[u8]) -> Option<RecordedModel> {
    let value: Value = serde_json::from_slice(value).ok()?;
    Some(RecordedModel {
        name,
        table: value.get("table")?.as_str()?.to_string(),
        sql: value.get("sql")?.as_str()?.to_string(),
    })
}

/// `{"id":16389,"mirror":0,"key":["id"],"columns":[{"name":"id","type":"bigint","id":1}]}`
/// `mirror` is the number that the table's rows have in the mirrors.
fn table_to_json(table: &RecordedTable, mirror: u32) -> String {
    format!(
        "{{\"id\":{},\"mirror\":{mirror},\"key\":{},\"columns\":{}}}",
        table.id,
        Value::from(&table.key[..]),
        columns_to_json(&table.columns)
    )
}

fn table_from_json(name: String, value: &[u8]) -> Option<(RecordedTable, u32)> {
    let value: Value = serde_json::from_slice(value).ok()?;
    let table = RecordedTable {
        table: name,
        id: value.get("id")?.as_i64()?,
        key: key_from_json(value.get("key")?)?,
        columns: columns_from_json(value.get("columns")?)?,
    };
    let mirror = value.get("mirror")?.as_u64()?;
    Some((table, mirror.try_into().ok()?))
}

impl Progress {
    /// One byte for `done`, the rows in eight, big-endian, and then the key. No key is empty.
    fn to_bytes(&self) -> Vec<u8> {
        let after = self.after.as_deref().unwrap_or_default();
        [&[self.done.into()], &self.rows.to_be_bytes()[..], after].concat()
    }

    /// `None` for anything that `to_bytes` does not give. Whether the key is one of its table
    /// only the table's columns say.
    fn from_bytes(bytes: &Bytes) -> Option<Progress> {
        let (done, rest) = bytes.split_first()?;
        let (rows, after) = rest.split_first_chunk()?;
        Some(Progress {
            after: (!after.is_empty()).then(|| bytes.slice_ref(after)),
            rows: u64::from_be_bytes(*rows),
            done: match done {
                0 => false,
                1 => true,
                _ => return None,
            },
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StateError {
    /// T1. `action` is `open`, `read`, or `write`.
    Io {
        path: PathBuf,
        action: &'static str,
        reason: String,
    },
    /// T1
    Damaged { path: PathBuf, reason: String },
    /// T2
    InUse { path: PathBuf },
    /// T3, for a format that a later slip-stream wrote
    Format { path: PathBuf, found: u32 },
}

/// What a store's error means, for the file at `path` and what was asked of it.
fn problem<'a>(path: &'a Path, action: &'static str) -> impl FnOnce(StoreError) -> StateError + 'a {
    move |error| {
        let path = path.to_path_buf();
        match error {
            StoreError::InUse => StateError::InUse { path },
            StoreError::Damaged(reason) => StateError::Damaged { path, reason },
            StoreError::Io(error) => StateError::Io {
                path,
                action,
                reason: error.to_string(),
            },
        }
    }
}

impl fmt::Display for StateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StateError::Io {
                path,
                action,
                reason,
            } => write!(
                f,
                "cannot {action} the state file {}: {reason}",
                path.display()
            ),
            StateError::Damaged { path, reason } => write!(
                f,
                "the state file {} is damaged: {reason}. Start slip-stream again. If it ends the same way and the file is this pipeline's, move the file aside and start once more: slip-stream then gives the steps to start over.",
                path.display()
            ),
            StateError::InUse { path } => write!(
                f,
                "the state file {} is in use by another slip-stream process. Each pipeline needs its own `state_dir`.",
                path.display()
            ),
            StateError::Format { path, found } => write!(
                f,
                "the state file {} has format {found}, and this slip-stream knows only format {FORMAT}. Run the slip-stream that wrote it.",
                path.display()
            ),
        }
    }
}

impl std::error::Error for StateError {}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::io;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use tokio::time::timeout;

    use super::*;
    use crate::engine::fake::{Call, Entries, FakeSource, Recorder};
    use crate::engine::fake::{apply, held_state_at, state_dir_with};
    use crate::fill::{KeyValue, RowKey};
    use crate::model::RecordedColumn;
    use crate::position::at;
    use crate::source::{Source, TransactionId};
    use checksum::with_checksum;
    use mirrors::Mark;
    use store::Entry;

    pub(super) fn table(name: &str, id: i64, key: &[&str]) -> RecordedTable {
        let column = |(at, name): (usize, &&str)| RecordedColumn {
            name: name.to_string(),
            source_type: "bigint".to_string(),
            id: at as i64 + 1,
        };
        RecordedTable {
            table: name.to_string(),
            id,
            key: key.iter().map(|name| name.to_string()).collect(),
            columns: key.iter().enumerate().map(column).collect(),
        }
    }

    fn model(name: &str, table: &str, sql: &str) -> RecordedModel {
        RecordedModel {
            name: name.to_string(),
            table: table.to_string(),
            sql: sql.to_string(),
        }
    }

    fn put(key: &str, value: &str) -> RecordChange {
        RecordChange::Put {
            key: key.into(),
            value: value.into(),
        }
    }

    fn delete(from: &str, to: &str) -> RecordChange {
        RecordChange::DeleteRange {
            from: from.into(),
            to: to.into(),
        }
    }

    /// Two models of two tables. The tables are in a plan's order, by schema and then by
    /// name, and the quotes put their recorded names in another.
    fn pipeline() -> NewPipeline {
        NewPipeline {
            pairing: PairingId::from_bytes([7; 16]),
            names: StreamNames(vec![
                ("system_id".to_string(), "7555".to_string()),
                ("database".to_string(), "app".to_string()),
            ]),
            models: vec![
                model(
                    "lines",
                    "public.\"order lines\"",
                    "select * from \"order lines\"",
                ),
                model(
                    "orders",
                    "public.order",
                    "select id\nfrom \"order\" -- \"é\"",
                ),
            ],
            tables: vec![
                table("public.order", 16389, &["id"]),
                table("public.\"order lines\"", 16402, &["order", "line"]),
            ],
            position: at(0x10),
            records: vec![put("t", "1"), put("s", "10")],
        }
    }

    /// Another, with less of everything.
    pub(super) fn other_pipeline() -> NewPipeline {
        NewPipeline {
            pairing: PairingId::from_bytes([8; 16]),
            names: StreamNames(vec![("system_id".to_string(), "7556".to_string())]),
            models: vec![model("users", "public.users", "select * from users")],
            tables: vec![table("public.users", 16500, &["id"])],
            position: at(0x50),
            records: vec![put("t", "2")],
        }
    }

    /// The state in `dir`, which has one of this format.
    pub(super) fn open(dir: &StateDir) -> State {
        match State::open(dir).unwrap() {
            Some(Opened::State(state)) => state,
            Some(Opened::Older(older)) => panic!("it has format {}", older.format),
            None => panic!("there is no file"),
        }
    }

    /// Gives each table of `pipeline` a row, with a mark. No key and no row looks like this.
    fn change_mirrors(state: &mut State) {
        let mark = |id: &[u8], columns: &[usize]| Mark {
            columns: columns.iter().copied().collect(),
            changed_by: TransactionId(id.to_vec()),
        };
        for (key, row, mark) in [
            ("\0\0\0\0line", "a line", mark(b"", &[1, 0])),
            ("\0\0\0\x01order", "an order", mark(b"tx", &[0])),
        ] {
            let mirrors = state.mirrors_mut();
            mirrors.put(key.into(), row.into());
            mirrors.mark(key.into(), Some(mark));
        }
    }

    /// Lets go of the file and opens it again, and finds the same in it.
    fn reopen(state: State, dir: &StateDir) -> State {
        let before = state.saved().clone();
        drop(state);
        let state = open(dir);
        assert_eq!(*state.saved(), before);
        state
    }

    /// Every entry of the file, whose store must be closed.
    fn contents(dir: &StateDir) -> Vec<(Table, Bytes, Bytes)> {
        let store = RedbStores.open(&file_in(dir.path())).unwrap().unwrap();
        let mut contents = Vec::new();
        for table in EVERY_TABLE {
            for (key, value) in store.page(table, b"", usize::MAX).unwrap() {
                contents.push((table, key, value));
            }
        }
        contents
    }

    /// Changes the file from outside. Its store must be closed.
    pub(super) fn alter(dir: &StateDir, writes: &[Write]) {
        let store = RedbStores.open(&file_in(dir.path())).unwrap().unwrap();
        store.save(writes).unwrap();
    }

    fn progress(after: Option<&RowKey>, rows: u64, done: bool) -> Progress {
        Progress {
            after: after.map(|key| key.to_bytes().into()),
            rows,
            done,
        }
    }

    /// A key of the table at place 0, whose columns are an integer and a text.
    fn line_key(line: &str) -> RowKey {
        RowKey(vec![KeyValue::Int(3), KeyValue::Text(line.into())])
    }

    #[tokio::test]
    async fn each_step_reads_back_what_it_saved() {
        let folder = tempfile::tempdir().unwrap();
        let dir = StateDir::new(folder.path());
        assert!(State::open(&dir).unwrap().is_none());

        let new = pipeline();
        let mut expected = Saved {
            pairing: new.pairing,
            destination_made: false,
            names: new.names.clone(),
            models: new.models.clone(),
            tables: vec![new.tables[1].clone(), new.tables[0].clone()],
            first_copy: FirstCopy::Read,
            read: vec![Progress::default(); 2],
            seen: None,
            written: vec![Progress::default(); 2],
            flush: 0,
            position: at(0x10),
        };
        let state = State::make(&dir, new).await.unwrap();
        assert_eq!(state.path(), folder.path().join("state.redb"));
        assert_eq!(*state.saved(), expected);
        let mut state = reopen(state, &dir);

        state.destination_made().await.unwrap();
        expected.destination_made = true;
        assert_eq!(*state.saved(), expected);
        let mut state = reopen(state, &dir);

        // Step 1, with the rows that wait: a table that has more, and one read to its end.
        let line = line_key("a \"\u{0}é\"");
        let line_row = state.mirrors().key(0, &line);
        state.mirrors_mut().put(line_row.clone(), "a line".into());
        let some = progress(Some(&line), 5, false);
        state.rows_read(0, some.clone(), None).await.unwrap();
        expected.read[0] = some.clone();
        assert_eq!(*state.saved(), expected);
        assert_eq!(state.mirrors().waiting(), 0);
        let mut state = reopen(state, &dir);
        let order = RowKey(vec![KeyValue::Int(i64::MIN)]);
        let order_row = state.mirrors().key(1, &order);
        state
            .mirrors_mut()
            .put(order_row.clone(), "an order".into());
        let all = progress(Some(&order), u64::MAX, true);
        let seen = Some(at(0x1f));
        state.rows_read(1, all.clone(), seen).await.unwrap();
        expected.read[1] = all.clone();
        expected.seen = seen;
        assert_eq!(*state.saved(), expected);
        let mut state = reopen(state, &dir);
        let found = state.mirrors().rows(&[line_row.clone(), order_row]).await;
        let rows = vec![Some("a line".into()), Some("an order".into())];
        assert_eq!(found.unwrap(), rows);

        // Step 2.
        state.read_ended(at(0x20)).await.unwrap();
        expected.first_copy = FirstCopy::CatchUp {
            end: at(0x20),
            round: 1,
        };
        assert_eq!(*state.saved(), expected);
        let mut state = reopen(state, &dir);

        let records = state.records();
        assert_eq!(records.get(b"t").unwrap().as_deref(), Some(&b"1"[..]));
        assert_eq!(records.get(b"u").unwrap(), None);
        drop(records);
        let changes = vec![put("c1", ""), put("c3", "x"), delete("s", "t")];
        state.mirrors_mut().delete(line_row.clone());
        state.save(at(0x30), changes).await.unwrap();
        expected.position = at(0x30);
        assert_eq!(*state.saved(), expected);
        let mut state = reopen(state, &dir);
        assert_eq!(state.mirrors().rows(&[line_row]).await, Ok(vec![None]));
        let records = state.records();
        let record = |key: &str, value: &str| Some((key.into(), value.into()));
        assert_eq!(records.next(b"").unwrap(), record("c1", ""));
        assert_eq!(records.next(b"c1").unwrap(), record("c1", ""));
        assert_eq!(records.next(b"c2").unwrap(), record("c3", "x"));
        assert_eq!(records.next(b"d").unwrap(), record("t", "1"));
        assert_eq!(records.next(b"u").unwrap(), None);
        drop(records);

        // Step 3.
        state.caught_up().await.unwrap();
        expected.first_copy = FirstCopy::Write;
        assert_eq!(*state.saved(), expected);
        let mut state = reopen(state, &dir);

        state.rows_written(1, 0, some.clone()).await.unwrap();
        (expected.flush, expected.written[0]) = (1, some);
        assert_eq!(*state.saved(), expected);
        let mut state = reopen(state, &dir);
        state.rows_written(2, 1, all.clone()).await.unwrap();
        (expected.flush, expected.written[1]) = (2, all);
        assert_eq!(*state.saved(), expected);
        let mut state = reopen(state, &dir);

        // Step 4. The saved position moves on, and the one of the writing stays.
        state.copies_written(3, at(0x40)).await.unwrap();
        expected.flush = 3;
        expected.first_copy = FirstCopy::Written {
            at: at(0x30),
            end: at(0x40),
        };
        assert_eq!(*state.saved(), expected);
        let mut state = reopen(state, &dir);
        state.save(at(0x50), Vec::new()).await.unwrap();
        expected.position = at(0x50);
        assert_eq!(*state.saved(), expected);
        reopen(state, &dir);
    }

    /// The next step takes the file's rows for the tables.
    #[tokio::test]
    async fn step_2_does_not_end_before_every_row_is_right() {
        for why in [
            "changes of the mirrors wait to be saved",
            "a row of the mirrors has a missing value",
        ] {
            let folder = tempfile::tempdir().unwrap();
            let dir = StateDir::new(folder.path());
            let mut state = State::make(&dir, pipeline()).await.unwrap();
            state.read_ended(at(0x10)).await.unwrap();
            if why.starts_with("changes") {
                // Nothing that counts as waiting: the rows are to be deleted.
                state.mirrors_mut().truncate(0);
                assert_eq!(state.mirrors().waiting(), 0);
            } else {
                change_mirrors(&mut state);
                state.save(at(0x20), Vec::new()).await.unwrap();
            }
            let ended = tokio::spawn(async move { state.caught_up().await });
            let panic = ended.await.unwrap_err().into_panic();
            assert_eq!(panic.downcast_ref(), Some(&why));
        }
    }

    /// What a run finds that goes on after one of these saves: the round, its end, whether
    /// each of the rows of `change_mirrors` was read again in it, and which are marked.
    #[tokio::test]
    async fn rows_read_again_are_saved_with_the_new_end() {
        let folder = tempfile::tempdir().unwrap();
        let dir = StateDir::new(folder.path());
        let mut state = State::make(&dir, pipeline()).await.unwrap();
        state.read_ended(at(0x20)).await.unwrap();
        change_mirrors(&mut state);
        state.save(at(0x30), Vec::new()).await.unwrap();
        let keys: [Bytes; 2] = ["\0\0\0\0line".into(), "\0\0\0\x01order".into()];
        let found = |state: &State| {
            let FirstCopy::CatchUp { end, round } = state.saved().first_copy else {
                panic!("the state is in step 2");
            };
            let mirrors = state.mirrors();
            let again = keys.each_ref().map(|key| mirrors.was_read_again(key));
            let marked = keys.each_ref().map(|key| mirrors.marks().contains_key(key));
            (round, end, again, marked)
        };
        let expected = (1, at(0x20), [false, false], [true, true]);
        assert_eq!(found(&state), expected);

        // One is found, and then the other one. Each round forgets the rows of the last.
        let mut rows = [Some("a line".into()), Some("an order".into())];
        for (round, end, row) in [(2, 0x40, 0), (3, 0x38, 1)] {
            let value = Bytes::from(format!("whole {row}"));
            rows[row] = Some(value.clone());
            state.mirrors_mut().put(keys[row].clone(), value);
            let read = BTreeSet::from([keys[row].clone()]);
            state.read_again(read, at(end)).await.unwrap();
            let again = [row == 0, row == 1];
            let expected = (round, at(end), again, [false, row == 0]);
            assert_eq!(found(&state), expected);
            state = reopen(state, &dir);
            assert_eq!(found(&state), expected);
            // The position is not moved by it.
            assert_eq!(state.saved().position, at(0x30));
            assert_eq!(state.mirrors().rows(&keys).await.unwrap(), rows);
        }

        // Also when none was there any more.
        state.read_again(BTreeSet::new(), at(0x50)).await.unwrap();
        let expected = (4, at(0x50), [false, false], [false, false]);
        assert_eq!(found(&state), expected);
        state = reopen(state, &dir);
        assert_eq!(found(&state), expected);

        let read = BTreeSet::from(keys.clone());
        state.read_again(read, at(0x60)).await.unwrap();
        state.caught_up().await.unwrap();
        assert!(!keys.iter().any(|key| state.mirrors().was_read_again(key)));
        let state = reopen(state, &dir);
        assert!(!keys.iter().any(|key| state.mirrors().was_read_again(key)));
    }

    /// More of them than are read at once.
    #[tokio::test]
    async fn many_models_and_tables_read_back() {
        let names: Vec<String> = (0..2 * PAGE + 1).map(|n| format!("t{n:04}")).collect();
        let new = NewPipeline {
            models: names
                .iter()
                .map(|name| model(name, name, "select"))
                .collect(),
            tables: (0..)
                .zip(&names)
                .map(|(n, t)| table(t, n, &["id"]))
                .collect(),
            ..pipeline()
        };
        let folder = tempfile::tempdir().unwrap();
        let dir = StateDir::new(folder.path());
        let state = State::make(&dir, new.clone()).await.unwrap();
        let state = reopen(state, &dir);
        assert_eq!(state.saved().models, new.models);
        assert_eq!(state.saved().tables, new.tables);
    }

    #[tokio::test]
    async fn entries_are_laid_out_as_specified() {
        let folder = tempfile::tempdir().unwrap();
        let dir = StateDir::new(folder.path());
        let bytes = Bytes::copy_from_slice;
        let entry =
            |table: Table, key: &str, value: &[u8]| (table, bytes(key.as_bytes()), bytes(value));
        let position = |n: u64| at(n).to_bytes();

        let mut state = State::make(&dir, pipeline()).await.unwrap();
        drop(state);
        /// What differs between the steps: the entries of `meta` that not every step has,
        /// then the others.
        struct Now {
            meta: Vec<(&'static str, Vec<u8>)>,
            made: u8,
            flush: u64,
            position: u64,
            step: u8,
            read: Vec<u8>,
            written: Vec<u8>,
        }
        let nothing = vec![0; 9];
        let contents_of = |now: Now| {
            let mut meta: Vec<(&str, Vec<u8>)> = now.meta;
            meta.extend([
                ("flush", now.flush.to_be_bytes().into()),
                ("made", vec![now.made]),
                (
                    "names",
                    br#"[["system_id","7555"],["database","app"]]"#.into(),
                ),
                ("pairing", vec![7; 16]),
                ("position", position(now.position).into()),
                ("step", vec![now.step]),
                ("version", vec![0, 0, 0, 2]),
            ]);
            meta.sort();
            let meta = meta.iter().map(|(key, value)| entry(META, key, value));
            let mut entries: Vec<_> = meta.collect();
            let (lines, order) = ("public.\"order lines\"", "public.order");
            entries.extend([
                entry(
                    MODELS,
                    "lines",
                    br#"{"table":"public.\"order lines\"","sql":"select * from \"order lines\""}"#,
                ),
                entry(
                    MODELS,
                    "orders",
                    r#"{"table":"public.order","sql":"select id\nfrom \"order\" -- \"é\""}"#
                        .as_bytes(),
                ),
                entry(
                    TABLES,
                    lines,
                    br#"{"id":16402,"mirror":0,"key":["order","line"],"columns":[{"name":"order","type":"bigint","id":1},{"name":"line","type":"bigint","id":2}]}"#,
                ),
                entry(
                    TABLES,
                    order,
                    br#"{"id":16389,"mirror":1,"key":["id"],"columns":[{"name":"id","type":"bigint","id":1}]}"#,
                ),
                entry(READ, lines, &nothing),
                entry(READ, order, &now.read),
                entry(WRITTEN, lines, &nothing),
                entry(WRITTEN, order, &now.written),
                entry(SOURCE, "s", b"10"),
                entry(SOURCE, "t", b"1"),
            ]);
            entries
        };
        let new = Now {
            meta: Vec::new(),
            made: 0,
            flush: 0,
            position: 0x10,
            step: 1,
            read: nothing.clone(),
            written: nothing.clone(),
        };
        assert_eq!(contents(&dir), contents_of(new));

        // Step 2, after some rows and changes.
        state = open(&dir);
        state.destination_made().await.unwrap();
        let three = RowKey(vec![KeyValue::Int(3)]);
        let read = progress(Some(&three), 0x105, true);
        state.rows_read(1, read, Some(at(0x28))).await.unwrap();
        state.read_ended(at(0x30)).await.unwrap();
        change_mirrors(&mut state);
        state.save(at(0x30), Vec::new()).await.unwrap();
        drop(state);
        // whether it is done, then the rows, then the key
        let read_so_far = b"\x01\0\0\0\0\0\0\x01\x05\x80\0\0\0\0\0\0\x03".to_vec();
        let end = ("mirror_end", position(0x30).to_vec());
        let round = ("round", vec![0, 0, 0, 1]);
        // the mirror's number, then the key; and a row, then its checksum
        let (line, order) = (b"\0\0\0\0line", b"\0\0\0\x01order");
        // the length of the transaction's id, then that, then the columns
        let (one, two) = (b"\0\x02tx\0\0", b"\0\0\0\0\0\x01");
        let mirrors = [
            (MIRRORS, bytes(line), bytes(b"a line\x1b\xc5W\xfa")),
            (MIRRORS, bytes(order), bytes(b"an order\x1e\xad\x08\x06")),
            (MISSING, bytes(line), bytes(two)),
            (MISSING, bytes(order), bytes(one)),
        ];
        let seen = ("seen", position(0x28).to_vec());
        let mut expected = contents_of(Now {
            meta: vec![end.clone(), round.clone(), seen.clone()],
            made: 1,
            flush: 0,
            position: 0x30,
            step: 2,
            read: read_so_far.clone(),
            written: nothing.clone(),
        });
        expected.extend(mirrors.clone());
        assert_eq!(contents(&dir), expected);

        // Both rows are read again.
        state = open(&dir);
        for (key, row) in [(&line[..], "a line"), (order, "an order")] {
            state.mirrors_mut().put(bytes(key), row.into());
        }
        let read = BTreeSet::from([bytes(line), bytes(order)]);
        state.read_again(read, at(0x38)).await.unwrap();
        drop(state);
        let end = ("mirror_end", position(0x38).to_vec());
        let round = ("round", vec![0, 0, 0, 2]);
        let mirrors = &mirrors[..2];
        let mut expected = contents_of(Now {
            meta: vec![end.clone(), round.clone(), seen.clone()],
            made: 1,
            flush: 0,
            position: 0x30,
            step: 2,
            read: read_so_far.clone(),
            written: nothing.clone(),
        });
        expected.extend(mirrors.to_vec());
        expected.extend([
            (AGAIN, bytes(line), Bytes::new()),
            (AGAIN, bytes(order), Bytes::new()),
        ]);
        assert_eq!(contents(&dir), expected);

        // Step 3, and then step 4.
        for (step, more) in [
            (3, Vec::new()),
            (
                4,
                vec![
                    ("fill_end", position(0x40).to_vec()),
                    ("written_at", position(0x30).to_vec()),
                ],
            ),
        ] {
            let mut state = open(&dir);
            if step == 3 {
                state.caught_up().await.unwrap();
                let written = progress(Some(&three), 2, false);
                state.rows_written(0x1234, 1, written).await.unwrap();
            } else {
                state.copies_written(0x1235, at(0x40)).await.unwrap();
            }
            drop(state);
            let mut expected = contents_of(Now {
                meta: [vec![end.clone(), round.clone(), seen.clone()], more].concat(),
                made: 1,
                flush: if step == 3 { 0x1234 } else { 0x1235 },
                position: 0x30,
                step,
                read: read_so_far.clone(),
                written: b"\0\0\0\0\0\0\0\0\x02\x80\0\0\0\0\0\0\x03".to_vec(),
            });
            expected.extend(mirrors.to_vec());
            assert_eq!(contents(&dir), expected);
        }
    }

    #[tokio::test]
    async fn making_again_leaves_nothing_of_the_first() {
        let folder = tempfile::tempdir().unwrap();
        let dir = StateDir::new(folder.path());
        let mut state = State::make(&dir, pipeline()).await.unwrap();
        // More than a start that was cut short leaves.
        state.read_ended(at(0x20)).await.unwrap();
        state.save(at(0x30), Vec::new()).await.unwrap();
        state.caught_up().await.unwrap();
        state.copies_written(1, at(0x40)).await.unwrap();
        change_mirrors(&mut state);
        state.save(at(0x40), Vec::new()).await.unwrap();
        drop(state);
        let read_again = Write::Put {
            table: AGAIN,
            key: "\0\0\0\0line".into(),
            value: Bytes::new(),
        };
        alter(&dir, &[read_again]);
        for table in EVERY_TABLE {
            let contents = contents(&dir);
            assert!(contents.iter().any(|(of, ..)| *of == table), "{table}");
        }
        let mut state = open(&dir);
        // and of what is in memory only
        state.mirrors_mut().put("\0\0\0\0more".into(), "row".into());
        state.make_again(other_pipeline()).await.unwrap();
        let mirrors = state.mirrors();
        assert_eq!((mirrors.waiting(), mirrors.marks().len()), (0, 0));
        assert!(!mirrors.was_read_again(&"\0\0\0\0line".into()));
        state.save(at(0x50), Vec::new()).await.unwrap();
        let state = reopen(state, &dir);

        let fresh_folder = tempfile::tempdir().unwrap();
        let fresh_dir = StateDir::new(fresh_folder.path());
        let fresh = State::make(&fresh_dir, other_pipeline()).await.unwrap();
        assert_eq!(state.saved(), fresh.saved());
        drop((state, fresh));
        assert_eq!(contents(&dir), contents(&fresh_dir));
    }

    /// A source that has fallen back shows less than an earlier run saw, whose rows are still
    /// here.
    #[tokio::test]
    async fn what_was_seen_never_goes_back() {
        let folder = tempfile::tempdir().unwrap();
        let dir = StateDir::new(folder.path());
        let mut state = State::make(&dir, pipeline()).await.unwrap();
        for (now, seen) in [
            // One that never falls back says nothing, and nothing is saved then.
            (None, None),
            (Some(0x30), Some(0x30)),
            (Some(0x20), Some(0x30)),
            (None, Some(0x30)),
            (Some(0x31), Some(0x31)),
        ] {
            let read = state.rows_read(0, Progress::default(), now.map(at));
            read.await.unwrap();
            assert_eq!(state.saved().seen, seen.map(at));
            state = reopen(state, &dir);
            assert_eq!(state.saved().seen, seen.map(at));
        }
    }

    /// Redb files whose reads or saves fail, or whose saves panic, while they are told to.
    #[derive(Clone, Default)]
    struct Failing {
        reads: Arc<AtomicBool>,
        saves: Arc<AtomicBool>,
        panics: Arc<AtomicBool>,
    }

    struct FailingStore {
        store: Arc<dyn Store>,
        fails: Failing,
    }

    fn fail(when: &AtomicBool) -> Result<(), StoreError> {
        match when.load(Ordering::Relaxed) {
            true => Err(StoreError::Io(io::Error::other("the disk is full"))),
            false => Ok(()),
        }
    }

    impl Stores for Failing {
        fn open(&self, path: &Path) -> Result<Option<Arc<dyn Store>>, StoreError> {
            let store = RedbStores.open(path)?;
            Ok(store.map(|store| -> Arc<dyn Store> {
                Arc::new(FailingStore {
                    store,
                    fails: self.clone(),
                })
            }))
        }

        fn make(&self, path: &Path, first: &[Write]) -> Result<Arc<dyn Store>, StoreError> {
            fail(&self.saves)?;
            Ok(Arc::new(FailingStore {
                store: RedbStores.make(path, first)?,
                fails: self.clone(),
            }))
        }
    }

    impl Store for FailingStore {
        fn get(&self, table: Table, keys: &[Bytes]) -> Result<Vec<Option<Bytes>>, StoreError> {
            fail(&self.fails.reads)?;
            self.store.get(table, keys)
        }

        fn page(&self, table: Table, from: &[u8], limit: usize) -> Result<Vec<Entry>, StoreError> {
            fail(&self.fails.reads)?;
            self.store.page(table, from, limit)
        }

        fn save(&self, writes: &[Write]) -> Result<(), StoreError> {
            assert!(!self.fails.panics.load(Ordering::Relaxed), "a store's bug");
            fail(&self.fails.saves)?;
            self.store.save(writes)
        }
    }

    #[tokio::test]
    async fn a_save_is_all_or_nothing() {
        let folder = tempfile::tempdir().unwrap();
        let stores = Failing::default();
        let dir = StateDir::kept_by(folder.path(), Arc::new(stores.clone()));
        let full = Err(StateError::Io {
            path: file_in(folder.path()),
            action: "write",
            reason: "the disk is full".to_string(),
        });

        stores.saves.store(true, Ordering::Relaxed);
        let made = State::make(&dir, pipeline()).await;
        assert_eq!(made.map(|_| ()), full);
        assert!(State::open(&dir).unwrap().is_none());

        stores.saves.store(false, Ordering::Relaxed);
        let mut state = State::make(&dir, pipeline()).await.unwrap();
        let before = state.saved().clone();
        stores.saves.store(true, Ordering::Relaxed);
        let some = progress(None, 1, false);
        assert_eq!(state.destination_made().await, full);
        assert_eq!(state.caught_up().await, full);
        assert_eq!(state.rows_written(1, 0, some.clone()).await, full);
        assert_eq!(state.copies_written(2, at(0x20)).await, full);
        assert_eq!(state.make_again(other_pipeline()).await, full);
        // These take the mirrors' changes along, so after one of them fails, none may follow.
        let key = state.mirrors().key(0, &line_key("a"));
        for call in 0..3 {
            state.mirrors_mut().put(key.clone(), "row".into());
            let failed = match call {
                0 => state.rows_read(0, some.clone(), Some(at(0x18))).await,
                1 => state.read_ended(at(0x20)).await,
                _ => state.save(at(0x30), vec![put("t", "2")]).await,
            };
            assert_eq!(failed, full);
            assert_eq!(*state.saved(), before);
            state = reopen(state, &dir);
            let rows = state.mirrors().rows(std::slice::from_ref(&key)).await;
            assert_eq!(rows, Ok(vec![None]));
        }
        let record = state.records().get(b"t").unwrap();
        assert_eq!(record.as_deref(), Some(&b"1"[..]));

        // The same in step 2. The new values must not be there with the old end.
        stores.saves.store(false, Ordering::Relaxed);
        state.read_ended(at(0x20)).await.unwrap();
        let before = state.saved().clone();
        stores.saves.store(true, Ordering::Relaxed);
        state.mirrors_mut().put(key.clone(), "row".into());
        let read = BTreeSet::from([key.clone()]);
        assert_eq!(state.read_again(read, at(0x40)).await, full);
        assert_eq!(*state.saved(), before);
        state = reopen(state, &dir);
        assert!(!state.mirrors().was_read_again(&key));
        let rows = state.mirrors().rows(&[key]).await;
        assert_eq!(rows, Ok(vec![None]));
    }

    /// The file lacks the changes of that one, and the next would not have them.
    #[tokio::test]
    async fn after_a_failed_save_no_other_begins() {
        let folder = tempfile::tempdir().unwrap();
        let stores = Failing::default();
        let dir = StateDir::kept_by(folder.path(), Arc::new(stores.clone()));
        let mut state = State::make(&dir, pipeline()).await.unwrap();
        let key = state.mirrors().key(0, &RowKey(vec![KeyValue::Int(1)]));
        state.mirrors_mut().put(key.clone(), "row".into());
        stores.saves.store(true, Ordering::Relaxed);
        assert!(state.save(at(0x20), Vec::new()).await.is_err());
        stores.saves.store(false, Ordering::Relaxed);
        let rows = state.mirrors().rows(&[key]).await;
        assert_eq!(rows, Ok(vec![Some("row".into())]));
        let second = tokio::spawn(async move { state.save(at(0x30), Vec::new()).await });
        let panic = second.await.unwrap_err().into_panic();
        let why = "the last save of the state failed";
        assert_eq!(panic.downcast_ref(), Some(&why));
    }

    /// As `select!` drops a branch that loses.
    #[tokio::test]
    async fn a_save_and_its_result_outlast_who_waits_for_them() {
        let recorder = Recorder::new();
        let mut source = FakeSource::new(&recorder, 0x10);
        let (mut state, gate) = held_state_at(&source, 0x10).await;
        assert_eq!(state.save_done().await, Ok(None));
        recorder.reached(at(0x20));

        state.begin_save(at(0x20), source.remember(at(0x20)));
        for _ in 0..3 {
            let wait = timeout(Duration::from_millis(5), state.save_done());
            assert!(wait.await.is_err(), "the save is held");
        }
        gate.open();
        recorder.comes(Call::Save(0x20)).await;
        // The file has it, and the state says so once it has been asked.
        assert!(state.is_saving());
        assert_eq!(state.saved().position, at(0x10));
        assert_eq!(state.save_done().await, Ok(Some(at(0x20))));
        assert!(!state.is_saving());
        assert_eq!(state.saved().position, at(0x20));
        assert_eq!(state.save_done().await, Ok(None));
    }

    #[tokio::test]
    async fn a_panic_in_a_save_reaches_who_waits_for_it() {
        let folder = tempfile::tempdir().unwrap();
        let stores = Failing::default();
        let dir = StateDir::kept_by(folder.path(), Arc::new(stores.clone()));
        let mut state = State::make(&dir, pipeline()).await.unwrap();
        stores.panics.store(true, Ordering::Relaxed);
        state.begin_save(at(0x30), Vec::new());
        let waits = tokio::spawn(async move { state.save_done().await });
        let panic = waits.await.unwrap_err().into_panic();
        assert_eq!(panic.downcast_ref(), Some(&"a store's bug"));
    }

    #[tokio::test]
    async fn nothing_else_is_saved_while_a_save_runs() {
        for call in 0..9 {
            let mut source = FakeSource::new(&Recorder::new(), 0x10);
            let (mut state, _gate) = held_state_at(&source, 0x10).await;
            state.read_ended(at(0x20)).await.unwrap();
            state.begin_save(at(0x20), source.remember(at(0x20)));
            let second = tokio::spawn(async move {
                match call {
                    0 => state.save(at(0x20), Vec::new()).await,
                    1 => state.destination_made().await,
                    2 => state.rows_read(0, Progress::default(), None).await,
                    3 => state.read_ended(at(0x20)).await,
                    4 => state.caught_up().await,
                    5 => state.rows_written(1, 0, Progress::default()).await,
                    6 => state.copies_written(1, at(0x20)).await,
                    7 => state.read_again(BTreeSet::new(), at(0x30)).await,
                    _ => state.make_again(pipeline()).await,
                }
            });
            let panic = second.await.unwrap_err().into_panic();
            let why = "a save of the state runs already";
            assert_eq!(panic.downcast_ref(), Some(&why), "{call}");
        }
    }

    #[tokio::test]
    async fn every_problem_reads_as_specified() {
        let folder = tempfile::tempdir().unwrap();
        let dir = StateDir::new(folder.path());
        let path = file_in(folder.path());
        let shown = path.display();
        let told = |dir: &StateDir| State::open(dir).err().unwrap().to_string();

        // T1: a folder where the file should be, and a folder that is not there.
        fs::create_dir(&path).unwrap();
        let start = format!("cannot open the state file {shown}: ");
        assert!(told(&dir).starts_with(&start), "{}", told(&dir));
        fs::remove_dir(&path).unwrap();
        let nowhere = StateDir::new(&folder.path().join("none"));
        let error = State::make(&nowhere, pipeline()).await.err().unwrap();
        let start = format!(
            "cannot write the state file {}: ",
            file_in(nowhere.path()).display()
        );
        assert!(error.to_string().starts_with(&start), "{error}");

        // T2
        let state = State::make(&dir, pipeline()).await.unwrap();
        let in_use = format!(
            "the state file {shown} is in use by another slip-stream process. Each pipeline needs its own `state_dir`."
        );
        assert_eq!(told(&dir), in_use);
        let made = State::make(&dir, pipeline()).await;
        assert_eq!(made.err().unwrap().to_string(), in_use);
        drop(state);

        // T1: reads that fail, while it is opened and after.
        let stores = Failing::default();
        let failing = StateDir::kept_by(folder.path(), Arc::new(stores.clone()));
        let state = open(&failing);
        stores.reads.store(true, Ordering::Relaxed);
        let cannot_read = format!("cannot read the state file {shown}: the disk is full");
        let keys = [state.mirrors().key(0, &RowKey(vec![KeyValue::Int(1)]))];
        for error in [
            state.mirrors().rows(&keys).await.unwrap_err(),
            state.mirrors().page(0, None, 1).await.unwrap_err(),
        ] {
            assert_eq!(error.to_string(), cannot_read);
        }
        for error in [
            state.records().get(b"t").unwrap_err(),
            state.records().next(b"t").unwrap_err(),
        ] {
            assert_eq!(error.to_string(), cannot_read);
        }
        drop(state);
        assert_eq!(told(&failing), cannot_read);

        // T3, which comes before anything else is read.
        let newer = [
            super::put(META, "version", [0, 0, 0, 3]),
            super::put(META, "names", []),
        ];
        alter(&dir, &newer);
        assert_eq!(
            told(&dir),
            format!(
                "the state file {shown} has format 3, and this slip-stream knows only format 2. Run the slip-stream that wrote it."
            )
        );

        // T1: a file that is no state file.
        fs::write(&path, "hello\n").unwrap();
        let Err(StateError::Damaged { reason, .. }) = State::open(&dir) else {
            panic!("a foreign file was opened");
        };
        assert_eq!(
            told(&dir),
            format!(
                "the state file {shown} is damaged: {reason}. Start slip-stream again. If it ends the same way and the file is this pipeline's, move the file aside and start once more: slip-stream then gives the steps to start over."
            )
        );
    }

    /// A file of another format may have anything else in it.
    #[tokio::test]
    async fn of_an_older_file_only_the_names_and_the_pairing_are_read() {
        let folder = tempfile::tempdir().unwrap();
        let dir = StateDir::new(folder.path());
        let path = file_in(folder.path());
        let new = pipeline();
        let entries = [
            super::put(META, "version", [0, 0, 0, 1]),
            super::put(META, "names", names_to_json(&new.names)),
            super::put(META, "pairing", new.pairing.to_bytes()),
            super::put(META, "position", "secret"),
            super::put(MODELS, "orders", "secret"),
            super::put(TABLES, "public.order", "secret"),
            super::put(MISSING, "secret", "secret"),
        ];
        drop(RedbStores.make(&path, &entries).unwrap());
        let before = contents(&dir);

        let opened = State::open(&dir).unwrap().unwrap();
        assert_eq!(opened.whose(), (&new.names, new.pairing));
        let Opened::Older(older) = opened else {
            panic!("format 1 is taken for this one");
        };
        assert_eq!(older.format, 1);
        // Nobody else may use the file until it is let go.
        assert_eq!(
            State::open(&dir).err(),
            Some(StateError::InUse { path: path.clone() })
        );
        drop(older);
        assert_eq!(contents(&dir), before);

        for key in ["names", "pairing"] {
            for value in [Some("secret"), None] {
                fs::remove_file(&path).unwrap();
                let mut entries = entries.to_vec();
                entries.push(match value {
                    Some(value) => super::put(META, key, value),
                    None => Write::Delete {
                        table: META,
                        key: key.into(),
                    },
                });
                drop(RedbStores.make(&path, &entries).unwrap());
                let damaged = StateError::Damaged {
                    path: path.clone(),
                    reason: format!("its entry `{key}` cannot be read"),
                };
                assert_eq!(State::open(&dir).err(), Some(damaged), "{value:?}");
            }
        }
    }

    #[tokio::test]
    async fn an_entry_that_cannot_be_read_is_told_without_its_value() {
        let folder = tempfile::tempdir().unwrap();
        let dir = StateDir::new(folder.path());
        drop(State::make(&dir, pipeline()).await.unwrap());
        let whole = contents(&dir).into_iter();
        let whole: Entries = whole.map(|(table, k, v)| ((table, k), v)).collect();
        let with = |change: Write| {
            let mut entries = whole.clone();
            apply(&[change], &mut entries);
            state_dir_with(entries)
        };
        let order = "public.order";
        let altered = |table: Table, key: &str, value: &str| {
            State::open(&with(super::put(table, key, value))).err()
        };
        let damaged = |name: &str| {
            Some(StateError::Damaged {
                path: "/srv/slip/state/state.redb".into(),
                reason: format!("its entry `{name}` cannot be read"),
            })
        };
        for key in [
            "version", "flush", "pairing", "position", "step", "made", "names", "seen",
        ] {
            assert_eq!(altered(META, key, "secret"), damaged(key));
        }
        assert_eq!(altered(META, "version", "\0\0\0\0"), damaged("version"));
        assert_eq!(altered(META, "made", "\u{2}"), damaged("made"));
        for step in ["\0", "\u{5}", "", "\u{1}\u{1}"] {
            assert_eq!(altered(META, "step", step), damaged("step"), "{step:?}");
        }
        // What only some steps need, each with the step that asks for it first. An earlier
        // step does not look at it.
        let (end, round) = ("0123456789abcdef", "\0\0\0\u{1}");
        for (step, needed) in [
            (1, &[][..]),
            (2, &[("mirror_end", end), ("round", round)]),
            (3, &[]),
            (4, &[("written_at", end), ("fill_end", end)]),
        ] {
            let opened = |entries: &[(&str, &str)]| {
                let mut writes = vec![super::put(META, "step", [step])];
                writes.extend(
                    entries
                        .iter()
                        .map(|(key, value)| super::put(META, key, *value)),
                );
                let mut all = whole.clone();
                apply(&writes, &mut all);
                State::open(&state_dir_with(all)).err()
            };
            assert_eq!(opened(needed), None, "step {step}");
            for (index, (key, _)) in needed.iter().enumerate() {
                let mut entries = needed.to_vec();
                entries[index].1 = "secret";
                assert_eq!(opened(&entries), damaged(key), "step {step}");
                entries.remove(index);
                assert_eq!(opened(&entries), damaged(key), "step {step}");
            }
        }
        assert_eq!(altered(META, "names", r#"[["secret"]]"#), damaged("names"));
        for value in ["secret", "{}", r#"{"table":"secret","sql":1}"#] {
            assert_eq!(
                altered(MODELS, "orders", value),
                damaged("models"),
                "{value}"
            );
        }
        for value in [
            "secret",
            r#"{"id":"secret","mirror":1,"key":[],"columns":[]}"#,
            r#"{"id":1,"mirror":1,"key":[1],"columns":[]}"#,
            r#"{"id":1,"mirror":1,"key":[],"columns":["secret"]}"#,
            r#"{"id":1,"key":[],"columns":[]}"#,
            r#"{"id":1,"mirror":"secret","key":[],"columns":[]}"#,
            r#"{"id":1,"mirror":-1,"key":[],"columns":[]}"#,
            r#"{"id":1,"mirror":4294967296,"key":[],"columns":[]}"#,
            // the other table's
            r#"{"id":1,"mirror":0,"key":[],"columns":[]}"#,
        ] {
            assert_eq!(altered(TABLES, order, value), damaged("tables"), "{value}");
        }
        for table in [READ, WRITTEN] {
            // Too short, and a byte for `done` that is neither.
            for value in ["", "\0\0\0\0\0\0\0\0", "\u{2}\0\0\0\0\0\0\0\0secret"] {
                assert_eq!(altered(table, order, value), damaged(table), "{value:?}");
            }
            // Whether the key is one of the table, only whoever goes on from it can say.
            assert_eq!(altered(table, order, "\0\0\0\0\0\0\0\0\0secret"), None);
        }

        // A key without a mirror's number, or with one that no table has. Mirror 1 has one
        // column, and mirror 0 two.
        let (whole_mark, no_mark) = ("\0\u{1}s\0\0", "");
        for (table, value) in [(MISSING, whole_mark), (AGAIN, no_mark)] {
            for key in ["", "\0\0\u{1}", "\0\0\0\u{2}secret"] {
                assert_eq!(altered(table, key, value), damaged(table), "{key:?}");
            }
            assert_eq!(altered(table, "\0\0\0\u{1}key", value), None);
        }
        for (mirror, mark, is_whole) in [
            (1, "", false),
            (1, "\0", false),
            (1, "\0\u{6}secre", false),
            (1, "\0\u{6}secret\0", false),
            (1, "\0\u{6}secret\0\u{1}", false),
            (0, "\0\u{6}secret\0\u{1}", true),
            (0, "\0\u{6}secret\0\0\0\u{2}", false),
            (0, "\0\u{6}secret\0\0\0\u{1}s", false),
            // out of order, and there twice
            (0, "\0\u{6}secret\0\u{1}\0\0", false),
            (0, "\0\u{6}secret\0\0\0\0", false),
        ] {
            let key = format!("\0\0\0{}key", char::from(mirror));
            let expected = damaged("missing").filter(|_| !is_whole);
            assert_eq!(altered(MISSING, &key, mark), expected, "{mark:?}");
        }
        assert_eq!(altered(AGAIN, "\0\0\0\0key", "secret"), damaged("again"));

        // A mirror's rows are not read at the start. A key that has no number is noticed when
        // the rows before it are.
        let row = with_checksum(b"\0\0\x01", b"secret");
        let state = open(&with(super::put(MIRRORS, "\0\0\u{1}", row)));
        let page = state.mirrors().page(0, None, 9).await;
        assert_eq!(page.err(), damaged("mirrors"));

        // What only the source can read, and what only a table's columns can.
        assert_eq!(Some(state.records().unreadable()), damaged("source"));
        assert_eq!(Some(state.read_unreadable()), damaged("read"));
        assert_eq!(Some(state.written_unreadable()), damaged("written"));
        assert_eq!(Some(state.mirrors().unreadable()), damaged("mirrors"));

        // Names that are no text.
        for table in [MODELS, TABLES] {
            let write = Write::Put {
                table,
                key: Bytes::from_static(&[0xFF]),
                value: Bytes::from_static(b"{}"),
            };
            assert_eq!(State::open(&with(write)).err(), damaged(table));
        }

        // Entries that are not there.
        let bytes = |text: &str| Bytes::copy_from_slice(text.as_bytes());
        let missing = |table: Table, key: &str, end: Option<&str>| {
            let write = Write::DeleteRange {
                table,
                from: bytes(key),
                to: end.map(bytes),
            };
            State::open(&with(write)).err()
        };
        assert_eq!(missing(READ, order, None), damaged("read"));
        assert_eq!(missing(WRITTEN, order, None), damaged("written"));
        assert_eq!(missing(META, "", None), damaged("version"));
        assert_eq!(missing(META, "flush", Some("made")), damaged("flush"));
    }
}
