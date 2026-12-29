//! The jsonl destination: one change file, locked while slip-stream writes to
//! it, checked and recovered at startup, then appended to.

pub mod lines;
pub mod recover;

use std::fmt;
use std::fs::{File, OpenOptions, TryLockError};
use std::io::{self, BufRead, BufReader, BufWriter, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;

use crate::change::ChangeBatch;
use crate::dest::{Destination, Found, Opening};
use crate::fill::{FillRows, Opened, RowKey};
use crate::model::{ModelsChanged, Plan, TableChanged};
use crate::position::Position;
use crate::start_over::{StartsOver, quoted};
use lines::{
    Header, Made, parse_header, write_change, write_commit, write_fill_done, write_fill_rows,
    write_fill_table, write_header, write_progress, write_truncate,
};
use recover::{FillMark, recover};

/// How every header starts, so also one cut short by a crash.
const HEADER_START: &[u8] = b"{\"slip_stream\":";

#[derive(Debug)]
pub enum FileError {
    /// F1
    NotOurs { path: PathBuf },
    /// F3
    Locked { path: PathBuf },
    /// F5. `action` is `open`, `read`, `write`, or `flush`.
    Io {
        path: PathBuf,
        action: &'static str,
        error: io::Error,
    },
    /// F8. `version` is 1, 2, or 3.
    FromEarlierSlice { path: PathBuf, version: u32 },
    /// F9
    ModelsChanged {
        path: PathBuf,
        changed: ModelsChanged,
    },
    /// F10
    TableChanged {
        path: PathBuf,
        changed: TableChanged,
    },
}

impl fmt::Display for FileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FileError::NotOurs { path } => write!(
                f,
                "{} is not a slip-stream change file; slip-stream will not write to it",
                path.display()
            ),
            FileError::Locked { path } => write!(
                f,
                "{} is in use by another slip-stream process",
                path.display()
            ),
            FileError::Io {
                path,
                action,
                error,
            } => write!(f, "cannot {action} {}: {error}", path.display()),
            FileError::FromEarlierSlice { path, version } => {
                let lacks = match version {
                    1 => {
                        "did not copy the rows the table already held, so the file is missing every row that has not changed since its slot was made"
                    }
                    2 => "followed one table and recorded no models",
                    _ => {
                        "kept no state file, so slip-stream does not know how to go on from the file"
                    }
                };
                write!(
                    f,
                    "{} was written by an earlier slip-stream (format version {version}), which {lacks}.",
                    path.display()
                )
            }
            FileError::ModelsChanged { path, changed } => write!(
                f,
                "the models are not the ones {} was made from:{changed}\n  Put the model files back as they were, or start over.",
                path.display()
            ),
            FileError::TableChanged { path, changed } => write!(
                f,
                "{changed}. {} may hold rows that no longer match.",
                path.display()
            ),
        }
    }
}

impl std::error::Error for FileError {}

impl StartsOver for FileError {
    fn starts_over(&self) -> bool {
        match self {
            FileError::FromEarlierSlice { .. }
            | FileError::ModelsChanged { .. }
            | FileError::TableChanged { .. } => true,
            FileError::NotOurs { .. } | FileError::Locked { .. } | FileError::Io { .. } => false,
        }
    }
}

fn io_error<'a>(path: &'a Path, action: &'static str) -> impl FnOnce(io::Error) -> FileError + 'a {
    move |error| FileError::Io {
        path: path.to_path_buf(),
        action,
        error,
    }
}

/// The header that `lock` found; `end` is the offset just past its `\n`.
struct Start {
    header: Header,
    end: u64,
}

/// What `check` found, for `open`.
struct Checked {
    /// Where to cut the file.
    cut: u64,
    len: u64,
    opened: Opened,
}

/// How far the fill of a table has come.
struct PendingFill {
    /// The table's index in the plan.
    table: usize,
    /// The key of the last row read.
    after: serde_json::Value,
    /// The rows of the table read so far, over all runs.
    table_rows: u64,
}

/// A change file, locked against other slip-stream processes for as long as
/// this value lives.
pub struct JsonlFile {
    path: PathBuf,
    out: BufWriter<File>,
    /// `None` for an empty file, or one whose header was cut short by a crash: there
    /// are no copies in it.
    start: Option<Start>,
    checked: Option<Checked>,
    /// The last commit or progress marker written or recovered.
    last: Option<Position>,
    /// What `open` was given.
    plan: Option<Arc<Plan>>,
    /// The rows the fill has read, of every table and over all runs.
    rows_read: u64,
    /// The last read, until a flush writes its marker.
    pending_fill: Option<PendingFill>,
    /// Lines being encoded; kept to reuse its memory.
    line: Vec<u8>,
}

impl JsonlFile {
    /// Opens or creates the file at `path`, locks it, and reads its header. A
    /// file that does not start with a header slip-stream wrote is left alone.
    pub fn lock(path: &Path) -> Result<JsonlFile, FileError> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
            .map_err(io_error(path, "open"))?;
        match file.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                return Err(FileError::Locked {
                    path: path.to_path_buf(),
                });
            }
            Err(TryLockError::Error(error)) => return Err(io_error(path, "open")(error)),
        }
        let not_ours = || FileError::NotOurs {
            path: path.to_path_buf(),
        };
        let mut first = Vec::new();
        BufReader::new(&file)
            .read_until(b'\n', &mut first)
            .map_err(io_error(path, "read"))?;
        let start = match first.strip_suffix(b"\n") {
            Some(line) => Some(Start {
                header: parse_header(line).ok_or_else(not_ours)?,
                end: first.len() as u64,
            }),
            None if first.is_empty() || first.starts_with(HEADER_START) => None,
            None => return Err(not_ours()),
        };
        Ok(JsonlFile {
            path: path.to_path_buf(),
            out: BufWriter::new(file),
            start,
            checked: None,
            last: None,
            plan: None,
            rows_read: 0,
            pending_fill: None,
            line: Vec::new(),
        })
    }

    /// Starts the file over with a header for `opening`, durably.
    fn create(&mut self, opening: &Opening<'_>) -> Result<(), FileError> {
        let path = &self.path;
        let file = self.out.get_mut();
        let mut header = Vec::new();
        write_header(opening.pairing, opening.names, opening.plan, &mut header);
        file.set_len(0).map_err(io_error(path, "write"))?;
        file.seek(SeekFrom::Start(0))
            .map_err(io_error(path, "write"))?;
        file.write_all(&header).map_err(io_error(path, "write"))?;
        file.sync_data().map_err(io_error(path, "flush"))?;
        // The file's entry in its folder must last too.
        File::open(folder(path))
            .and_then(|folder| folder.sync_all())
            .map_err(io_error(path, "flush"))
    }

    /// Cuts what a crash left behind the last whole marker, and makes the rest durable.
    fn take_up(&mut self, checked: Checked) -> Result<(), FileError> {
        let path = &self.path;
        let file = self.out.get_mut();
        if checked.cut < checked.len {
            file.set_len(checked.cut).map_err(io_error(path, "write"))?;
        }
        // Always, even with nothing cut: `check` read the file through the page
        // cache, and its position may be saved without another flush, so the markers up
        // to it must be on disk first. Syncing after the cut also makes the cut durable
        // before anything is appended.
        file.sync_data().map_err(io_error(path, "flush"))?;
        file.seek(SeekFrom::End(0))
            .map_err(io_error(path, "write"))?;
        self.last = checked.opened.position();
        if let Opened::Filling { rows_read, .. } = checked.opened {
            self.rows_read = rows_read;
        }
        Ok(())
    }

    fn plan(&self) -> &Plan {
        self.plan.as_ref().expect("lines follow open")
    }

    fn of_earlier_slice(&self, version: u32) -> FileError {
        FileError::FromEarlierSlice {
            path: self.path.clone(),
            version,
        }
    }

    fn append(&mut self) -> Result<(), FileError> {
        self.out
            .write_all(&self.line)
            .map_err(io_error(&self.path, "write"))
    }

    /// Makes every line written durable, and with them the marker of the fill
    /// rows among them. Nothing is written after a fill marker before this
    /// returns: recovery relies on it.
    fn sync(&mut self) -> Result<(), FileError> {
        if let Some(read) = self.pending_fill.take() {
            let table = self.plan().tables[read.table].table.recorded();
            self.line.clear();
            write_fill_rows(
                &table,
                &read.after,
                self.rows_read,
                read.table_rows,
                &mut self.line,
            );
            self.append()?;
        }
        self.out.flush().map_err(io_error(&self.path, "flush"))?;
        self.out
            .get_ref()
            .sync_data()
            .map_err(io_error(&self.path, "flush"))
    }
}

/// The folder holding `path`, to sync after creating the file.
fn folder(path: &Path) -> &Path {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    }
}

/// Where the fill stands after `mark`, a fill marker's, if it is one that was
/// written for `plan`'s tables. `mark` is not one of a fill that ended.
fn filling(mark: FillMark, plan: &Plan) -> Option<Opened> {
    let index = |name: &str| plan.tables.iter().position(|t| t.table.recorded() == name);
    Some(match mark {
        FillMark::Rows {
            table,
            after,
            rows_read,
            table_rows,
        } => {
            let done = index(&table)?;
            let after = RowKey::from_json(&after, &plan.tables[done].key_names())?;
            Opened::Filling {
                done,
                after: Some(after),
                rows_read,
                table_rows,
            }
        }
        FillMark::Table { table, rows_read } => Opened::Filling {
            done: index(&table)? + 1,
            after: None,
            rows_read,
            table_rows: 0,
        },
        FillMark::None => Opened::NOTHING_FILLED,
        FillMark::Done(_) | FillMark::Ended => unreachable!("`check` handles a fill that ended"),
    })
}

/// The name the file can be moved to: `{path}.old`, or the first of `.old2`,
/// `.old3`, and so on that nothing has.
fn aside(path: &Path) -> PathBuf {
    let named = |number: u32| {
        let mut name = path.as_os_str().to_owned();
        name.push(".old");
        if number > 1 {
            name.push(number.to_string());
        }
        PathBuf::from(name)
    };
    // A link to nothing has its name too.
    let taken = |name: &PathBuf| name.symlink_metadata().is_ok();
    let mut number = 1;
    while taken(&named(number)) {
        number += 1;
    }
    named(number)
}

impl Destination for JsonlFile {
    type Error = FileError;

    async fn look(&mut self) -> Result<Option<Found<FileError>>, FileError> {
        Ok(self.start.as_ref().map(|start| Found {
            names: start.header.names.clone(),
            pairing: match start.header.made {
                Made::Now { pairing, .. } => Ok(pairing),
                Made::Earlier(version) => Err(self.of_earlier_slice(version)),
            },
        }))
    }

    async fn check(&mut self, opening: &Opening<'_>) -> Result<Opened, FileError> {
        let Some(Start { header, end }) = &self.start else {
            return Ok(Opened::NOTHING_FILLED);
        };
        let (tables, models) = match &header.made {
            Made::Now { tables, models, .. } => (tables, models),
            Made::Earlier(version) => return Err(self.of_earlier_slice(*version)),
        };
        let (path, plan) = (&self.path, opening.plan);
        plan.compare_models(models)
            .map_err(|changed| FileError::ModelsChanged {
                path: path.clone(),
                changed,
            })?;
        plan.compare_tables(tables)
            .map_err(|changed| FileError::TableChanged {
                path: path.clone(),
                changed,
            })?;
        let file = self.out.get_mut();
        let len = file.metadata().map_err(io_error(path, "read"))?.len();
        let recovery = recover(file, len, *end, opening.saved).map_err(io_error(path, "read"))?;
        let position = recovery.position;
        let opened = match recovery.fill {
            FillMark::Done(fill_end) if position < Some(fill_end) => {
                Opened::CatchingUp { fill_end, position }
            }
            // Past the fill's end, or with changes after it that the state has too: a
            // file has nothing left to do for either.
            FillMark::Done(_) | FillMark::Ended => Opened::Current { position },
            // The tables are the recorded ones, so a marker that does not fit
            // them is not one slip-stream wrote.
            mark => filling(mark, plan).ok_or_else(|| FileError::NotOurs { path: path.clone() })?,
        };
        self.checked = Some(Checked {
            cut: recovery.cut,
            len,
            opened: opened.clone(),
        });
        Ok(opened)
    }

    async fn open(&mut self, opening: &Opening<'_>) -> Result<(), FileError> {
        self.plan = Some(opening.plan.clone());
        if opening.new {
            return self.create(opening);
        }
        let checked = self.checked.take().expect("open comes after check");
        self.take_up(checked)
    }

    async fn fill_rows(&mut self, rows: &FillRows<'_>) -> Result<(), FileError> {
        for (model, batch) in rows.writes {
            self.changes(*model, batch).await?;
        }
        self.rows_read = rows.rows_read;
        let key = self.plan().tables[rows.table].key_names();
        self.pending_fill = Some(PendingFill {
            table: rows.table,
            after: rows.after.to_json(&key),
            table_rows: rows.table_rows,
        });
        Ok(())
    }

    async fn table_filled(&mut self, table: usize) -> Result<(), FileError> {
        // the last read's marker first, durable before anything follows it
        if self.pending_fill.is_some() {
            self.sync()?;
        }
        let table = self.plan().tables[table].table.recorded();
        self.line.clear();
        write_fill_table(&table, self.rows_read, &mut self.line);
        self.append()?;
        self.sync()
    }

    async fn fill_end(&mut self, end: Position) -> Result<(), FileError> {
        if self.pending_fill.is_some() {
            self.sync()?;
        }
        self.line.clear();
        write_fill_done(end, &mut self.line);
        self.append()?;
        self.sync()
    }

    async fn changes(&mut self, model: usize, batch: &ChangeBatch) -> Result<(), FileError> {
        let plan = self.plan.as_ref().expect("changes arrive after open");
        self.line.clear();
        for row in 0..batch.num_rows() {
            write_change(&plan.models[model].name, batch, row, &mut self.line);
        }
        self.append()
    }

    async fn truncate(&mut self, model: usize) -> Result<(), FileError> {
        let plan = self.plan.as_ref().expect("changes arrive after open");
        self.line.clear();
        write_truncate(&plan.models[model].name, &mut self.line);
        self.append()
    }

    async fn commit(&mut self, end: Position, committed_at: SystemTime) -> Result<(), FileError> {
        self.line.clear();
        write_commit(end, committed_at, &mut self.line);
        self.append()?;
        self.last = Some(end);
        Ok(())
    }

    async fn progress(&mut self, position: Position) -> Result<(), FileError> {
        self.line.clear();
        write_progress(position, &mut self.line);
        self.append()?;
        self.last = Some(position);
        Ok(())
    }

    async fn flush(&mut self) -> Result<Option<Position>, FileError> {
        self.sync()?;
        Ok(self.last)
    }

    /// Nothing to do: the next start cuts a transaction left unfinished.
    async fn discard(&mut self) -> Result<(), FileError> {
        Ok(())
    }

    fn place(&self) -> String {
        self.path.display().to_string()
    }

    fn start_over(&self) -> String {
        format!(
            "move the change file aside:\n    mv {} {}",
            quoted(&self.path),
            quoted(&aside(&self.path))
        )
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::time::{Duration, UNIX_EPOCH};

    use super::*;
    use crate::change::{ChangeBatchBuilder, ColumnSpec, Op, ValueKind, ValueRef};
    use crate::config::TableName;
    use crate::fill::KeyValue;
    use crate::model::plan_over;
    use crate::pairing::PairingId;
    use crate::source::{StreamNames, TableShape};

    const PAIRING: PairingId = PairingId::from_bytes([7; 16]);

    fn names() -> StreamNames {
        let name = |name: &str, value: &str| (name.to_string(), value.to_string());
        StreamNames(vec![
            name("system_id", "7381234567890123456"),
            name("database", "app"),
            name("slot", "slip_stream_app"),
        ])
    }

    /// Opens the file as a start does, with the saved position at `saved`, and gives what
    /// `check` found. What `look` and `check` do changes nothing.
    async fn open(file: &mut JsonlFile, saved: u64, plan: &Arc<Plan>) -> Result<Opened, FileError> {
        let before = fs::read(&file.path).unwrap();
        let found = file.look().await.unwrap();
        let opening = Opening {
            pairing: PAIRING,
            names: &names(),
            plan,
            new: found.is_none(),
            saved: Position(saved),
        };
        if let Some(found) = found {
            assert_eq!(found.names, names());
            assert_eq!(found.pairing.unwrap(), PAIRING);
        }
        let checked = file.check(&opening).await;
        assert_eq!(fs::read(&file.path).unwrap(), before);
        let opened = checked?;
        file.open(&opening).await?;
        Ok(opened)
    }

    /// Locks the file at `path` and opens it as `open` does.
    async fn reopen(path: &Path, saved: u64) -> (JsonlFile, Opened) {
        let mut file = JsonlFile::lock(path).unwrap();
        let opened = open(&mut file, saved, &plan()).await.unwrap();
        (file, opened)
    }

    fn shape() -> TableShape {
        TableShape {
            table: orders(),
            columns: vec![ColumnSpec {
                name: "id".to_string(),
                kind: ValueKind::Int64,
                size: None,
                source_type: None,
            }],
            key: vec![0],
        }
    }

    /// One model of the whole table.
    fn plan() -> Arc<Plan> {
        plan_over(vec![shape()], &[("orders", "select * from orders")])
    }

    fn filling(after: Option<i64>, rows: u64) -> Opened {
        filling_at(0, after, rows, rows)
    }

    fn filling_at(done: usize, after: Option<i64>, rows_read: u64, table_rows: u64) -> Opened {
        Opened::Filling {
            done,
            after: after.map(key),
            rows_read,
            table_rows,
        }
    }

    /// The key of the row with this id.
    fn key(id: i64) -> RowKey {
        RowKey(vec![KeyValue::Int(id)])
    }

    /// Upserts of the rows with these ids.
    fn rows(ids: &[i64]) -> ChangeBatch {
        let mut b = ChangeBatchBuilder::new(&shape().columns, &[0]);
        for id in ids {
            b.push(Op::Upsert, &[ValueRef::Int(*id)]);
        }
        b.finish(&orders())
    }

    /// A read that gave the row with this id, as the `count`th of the fill.
    async fn fill_row(file: &mut JsonlFile, id: i64, count: u64) {
        let rows = FillRows {
            table: 0,
            after: &key(id),
            rows_read: count,
            table_rows: count,
            writes: &[(0, rows(&[id]))],
        };
        file.fill_rows(&rows).await.unwrap();
    }

    fn current(position: Option<u64>) -> Opened {
        Opened::Current {
            position: position.map(Position),
        }
    }

    fn orders() -> TableName {
        TableName::parse("public.orders").unwrap()
    }

    fn batch() -> ChangeBatch {
        let cols = [
            ColumnSpec {
                name: "id".to_string(),
                kind: ValueKind::Int64,
                size: None,
                source_type: None,
            },
            ColumnSpec {
                name: "total".to_string(),
                kind: ValueKind::Text,
                size: None,
                source_type: None,
            },
        ];
        let mut b = ChangeBatchBuilder::new(&cols, &[0]);
        b.push(Op::Upsert, &[ValueRef::Int(42), ValueRef::Text("129.50")]);
        b.push(Op::Delete, &[ValueRef::Int(17), ValueRef::Null]);
        b.finish(&orders())
    }

    fn at() -> SystemTime {
        UNIX_EPOCH + Duration::from_micros(1_796_824_991_204_517)
    }

    fn header() -> Vec<u8> {
        let mut out = Vec::new();
        write_header(PAIRING, &names(), &plan(), &mut out);
        out
    }

    fn commit(end: u64) -> Vec<u8> {
        let mut out = Vec::new();
        write_commit(Position(end), at(), &mut out);
        out
    }

    fn changes() -> Vec<u8> {
        let batch = batch();
        let mut out = Vec::new();
        for row in 0..batch.num_rows() {
            write_change("orders", &batch, row, &mut out);
        }
        out
    }

    fn dir() -> tempfile::TempDir {
        tempfile::tempdir().unwrap()
    }

    #[tokio::test]
    async fn a_new_file_gets_a_durable_header() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        let (mut file, opened) = reopen(&path, 0x5).await;
        assert_eq!(opened, filling(None, 0));
        assert_eq!(fs::read(&path).unwrap(), header());
        assert_eq!(file.flush().await.unwrap(), None);
        assert_eq!(file.place(), path.display().to_string());
    }

    #[tokio::test]
    async fn the_folder_synced_for_a_bare_file_name_is_the_current_one() {
        assert_eq!(folder(Path::new("changes.jsonl")), Path::new("."));
        assert_eq!(folder(Path::new("out/changes.jsonl")), Path::new("out"));
        assert_eq!(folder(Path::new("/var/changes.jsonl")), Path::new("/var"));
    }

    #[tokio::test]
    async fn a_file_that_is_not_ours_is_f1_and_untouched() {
        let dir = dir();
        let path = dir.path().join("notes.txt");
        for bytes in [
            &b"hello\n"[..],
            b"hello",
            b"{\"model\":\"orders\",\"op\":\"truncate\"}\n",
            b"{\"slip_stream\":\"changes\",\"version\":4,\"slot\":\"a\"}\n",
            b"{\"slip_stream\":\"changes\",\"version\":5,\"slot\":\"a\"}\n",
            b"\n{\"slip_stream\":",
        ] {
            fs::write(&path, bytes).unwrap();
            let error = JsonlFile::lock(&path).err().unwrap();
            assert!(matches!(error, FileError::NotOurs { .. }), "{error:?}");
            assert_eq!(
                error.to_string(),
                format!(
                    "{} is not a slip-stream change file; slip-stream will not write to it",
                    path.display()
                )
            );
            assert_eq!(fs::read(&path).unwrap(), bytes);
        }
    }

    #[tokio::test]
    async fn a_cut_short_header_counts_as_new() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        for cut in [HEADER_START.len(), 100, header().len() - 1] {
            fs::write(&path, &header()[..cut]).unwrap();
            let (_, opened) = reopen(&path, 0x5).await;
            assert_eq!(opened, filling(None, 0));
            assert_eq!(fs::read(&path).unwrap(), header());
        }
    }

    #[tokio::test]
    async fn a_second_lock_is_f3() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        let first = JsonlFile::lock(&path).unwrap();
        let error = JsonlFile::lock(&path).err().unwrap();
        assert!(matches!(error, FileError::Locked { .. }), "{error:?}");
        assert_eq!(
            error.to_string(),
            format!(
                "{} is in use by another slip-stream process",
                path.display()
            )
        );
        drop(first);
        JsonlFile::lock(&path).unwrap();
    }

    #[tokio::test]
    async fn a_file_that_cannot_be_opened_is_f5() {
        let dir = dir();
        let path = dir.path().join("missing").join("changes.jsonl");
        let error = JsonlFile::lock(&path).err().unwrap();
        let FileError::Io { action, .. } = &error else {
            panic!("{error:?}");
        };
        assert_eq!(*action, "open");
        assert!(
            error
                .to_string()
                .starts_with(&format!("cannot open {}: ", path.display())),
            "{error}"
        );
    }

    #[tokio::test]
    async fn writes_are_appended_and_flush_returns_the_last_marker() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        let (mut file, opened) = reopen(&path, 0x5).await;
        assert_eq!(opened, filling(None, 0));
        file.changes(0, &batch()).await.unwrap();
        assert_eq!(file.flush().await.unwrap(), None);
        file.truncate(0).await.unwrap();
        file.commit(Position(0x10), at()).await.unwrap();
        file.progress(Position(0x20)).await.unwrap();
        assert_eq!(file.flush().await.unwrap(), Some(Position(0x20)));
        // Nothing new since: still the last marker.
        assert_eq!(file.flush().await.unwrap(), Some(Position(0x20)));

        let mut expected = header();
        expected.extend(changes());
        write_truncate("orders", &mut expected);
        expected.extend(commit(0x10));
        write_progress(Position(0x20), &mut expected);
        assert_eq!(fs::read(&path).unwrap(), expected);
        drop(file);

        // 0/10 was saved before the stop: the file is ahead of it.
        let (mut file, opened) = reopen(&path, 0x10).await;
        assert_eq!(opened, current(Some(0x20)));
        assert_eq!(file.flush().await.unwrap(), Some(Position(0x20)));
        file.commit(Position(0x30), at()).await.unwrap();
        assert_eq!(file.flush().await.unwrap(), Some(Position(0x30)));
        expected.extend(commit(0x30));
        assert_eq!(fs::read(&path).unwrap(), expected);
    }

    #[tokio::test]
    async fn a_new_file_fills_resumes_and_streams() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        let open = async |saved: u64| reopen(&path, saved).await;
        let upsert = |id| {
            format!(
                "{{\"model\":\"orders\",\"op\":\"upsert\",\"key\":{{\"id\":{id}}},\"row\":{{\"id\":{id}}}}}\n"
            )
        };
        let mut expected = String::from_utf8(header()).unwrap();

        let (mut file, opened) = open(0x5).await;
        assert_eq!(opened, filling(None, 0));
        fill_row(&mut file, 1, 1).await;
        fill_row(&mut file, 2, 2).await;
        // one marker for all that the flush makes durable
        assert_eq!(file.flush().await.unwrap(), None);
        // and none when there is nothing new
        assert_eq!(file.flush().await.unwrap(), None);
        expected += &upsert(1);
        expected += &upsert(2);
        expected += "{\"fill\":\"rows\",\"table\":\"public.orders\",\"after\":{\"id\":2},\"rows_read\":2,\"table_rows\":2}\n";
        assert_eq!(fs::read_to_string(&path).unwrap(), expected);
        // rows without their marker are cut by the next start
        fill_row(&mut file, 3, 3).await;
        drop(file);

        let (mut file, opened) = open(0x5).await;
        assert_eq!(opened, filling(Some(2), 2));
        assert_eq!(fs::read_to_string(&path).unwrap(), expected);
        fill_row(&mut file, 4, 3).await;
        file.fill_end(Position(0x200)).await.unwrap();
        expected += &upsert(4);
        expected += "{\"fill\":\"rows\",\"table\":\"public.orders\",\"after\":{\"id\":4},\"rows_read\":3,\"table_rows\":3}\n";
        expected += "{\"fill\":\"done\",\"end\":\"00000000000000000000000000000200\"}\n";
        assert_eq!(fs::read_to_string(&path).unwrap(), expected);
        drop(file);

        let catching_up = |position: Option<u64>| Opened::CatchingUp {
            fill_end: Position(0x200),
            position: position.map(Position),
        };
        let (mut file, opened) = open(0x5).await;
        assert_eq!(opened, catching_up(None));
        file.commit(Position(0x150), at()).await.unwrap();
        assert_eq!(file.flush().await.unwrap(), Some(Position(0x150)));
        drop(file);

        // It is not saved, so the fill's end is still in reach.
        let (file, opened) = open(0x5).await;
        assert_eq!(opened, catching_up(Some(0x150)));
        drop(file);
        // It is: the file has changes after the fill, and nothing to wait for.
        let (mut file, opened) = open(0x150).await;
        assert_eq!(opened, current(Some(0x150)));
        file.commit(Position(0x250), at()).await.unwrap();
        assert_eq!(file.flush().await.unwrap(), Some(Position(0x250)));
        drop(file);
        // Past the fill's end, whether or not that is saved.
        for saved in [0x5, 0x150, 0x250] {
            assert_eq!(open(saved).await.1, current(Some(0x250)));
        }
        expected += &String::from_utf8(commit(0x150)).unwrap();
        expected += &String::from_utf8(commit(0x250)).unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), expected);
    }

    #[tokio::test]
    async fn a_read_without_writes_moves_the_fill() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        let (mut file, _) = reopen(&path, 0x5).await;
        let read = FillRows {
            table: 0,
            after: &key(7),
            rows_read: 5,
            table_rows: 5,
            writes: &[],
        };
        file.fill_rows(&read).await.unwrap();
        // Durable once the table is filled, without a flush: the read's
        // marker, then the table's.
        file.table_filled(0).await.unwrap();
        let markers = concat!(
            r#"{"fill":"rows","table":"public.orders","after":{"id":7},"rows_read":5,"table_rows":5}"#,
            "\n",
            r#"{"fill":"table","table":"public.orders","rows_read":5}"#,
            "\n",
        );
        let written = [header(), markers.into()].concat();
        assert_eq!(fs::read(&path).unwrap(), written);
        drop(file);

        let (_, opened) = reopen(&path, 0x5).await;
        assert_eq!(opened, filling_at(1, None, 5, 0));
    }

    /// Tables `a."b.c"` and `"a.b".c`, which share a name without their
    /// quotes, with two models on the first and one on the second.
    fn two_tables() -> Arc<Plan> {
        let table = |schema: &str, name: &str| TableShape {
            table: TableName {
                schema: schema.into(),
                name: name.into(),
            },
            ..shape()
        };
        plan_over(
            vec![table("a", "b.c"), table("a.b", "c")],
            &[
                ("first", "select id from a.\"b.c\""),
                ("first_too", "select id as k from a.\"b.c\""),
                ("second", "select id from \"a.b\".c"),
            ],
        )
    }

    /// A read of `table` that gave the row with this id to its models.
    async fn fill_table_row(file: &mut JsonlFile, table: usize, id: i64, read: (u64, u64)) {
        let plan = two_tables();
        let writes: Vec<(usize, ChangeBatch)> = plan
            .models_of(table)
            .into_iter()
            .map(|model| (model, rows(&[id])))
            .collect();
        let read = FillRows {
            table,
            after: &key(id),
            rows_read: read.0,
            table_rows: read.1,
            writes: &writes,
        };
        file.fill_rows(&read).await.unwrap();
    }

    #[tokio::test]
    async fn a_new_file_fills_two_tables_resumes_and_streams() {
        const FIRST: &str = r#""a.\"b.c\"""#;
        const SECOND: &str = r#""\"a.b\".c""#;
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        let open = async |saved: u64| {
            let mut file = JsonlFile::lock(&path).unwrap();
            let opened = open(&mut file, saved, &two_tables()).await.unwrap();
            (file, opened)
        };
        let upsert = |model: &str, key: &str, id: i64| {
            format!(
                "{{\"model\":\"{model}\",\"op\":\"upsert\",\"key\":{{\"{key}\":{id}}},\"row\":{{\"{key}\":{id}}}}}\n"
            )
        };
        let marker = |table: &str, id: i64, (rows, of_table): (u64, u64)| {
            format!(
                "{{\"fill\":\"rows\",\"table\":{table},\"after\":{{\"id\":{id}}},\"rows_read\":{rows},\"table_rows\":{of_table}}}\n"
            )
        };
        let table_done = |table: &str, rows: u64| {
            format!("{{\"fill\":\"table\",\"table\":{table},\"rows_read\":{rows}}}\n")
        };
        let read = || fs::read_to_string(&path).unwrap();

        let (mut file, opened) = open(0x5).await;
        assert_eq!(opened, filling(None, 0));
        let mut expected = read();
        assert!(
            expected.ends_with(
                r#""models":[{"model":"first","table":"a.\"b.c\"","sql":"select id from a.\"b.c\""},{"model":"first_too","table":"a.\"b.c\"","sql":"select id as k from a.\"b.c\""},{"model":"second","table":"\"a.b\".c","sql":"select id from \"a.b\".c"}]}
"#
            ),
            "{expected}"
        );
        // the batch's column is `id` for each model here
        fill_table_row(&mut file, 0, 1, (1, 1)).await;
        fill_table_row(&mut file, 0, 2, (2, 2)).await;
        file.flush().await.unwrap();
        for id in [1, 2] {
            expected += &upsert("first", "id", id);
            expected += &upsert("first_too", "id", id);
        }
        expected += &marker(FIRST, 2, (2, 2));
        assert_eq!(read(), expected);
        drop(file);

        let (mut file, opened) = open(0x5).await;
        assert_eq!(opened, filling(Some(2), 2));
        file.table_filled(0).await.unwrap();
        expected += &table_done(FIRST, 2);
        assert_eq!(read(), expected);
        // rows of the second table without their marker are cut
        fill_table_row(&mut file, 1, 7, (3, 1)).await;
        drop(file);

        let (mut file, opened) = open(0x5).await;
        assert_eq!(opened, filling_at(1, None, 2, 0));
        assert_eq!(read(), expected);
        fill_table_row(&mut file, 1, 7, (3, 1)).await;
        fill_table_row(&mut file, 1, 8, (4, 2)).await;
        file.flush().await.unwrap();
        expected += &upsert("second", "id", 7);
        expected += &upsert("second", "id", 8);
        expected += &marker(SECOND, 8, (4, 2));
        assert_eq!(read(), expected);
        drop(file);

        let (mut file, opened) = open(0x5).await;
        assert_eq!(opened, filling_at(1, Some(8), 4, 2));
        file.table_filled(1).await.unwrap();
        expected += &table_done(SECOND, 4);
        drop(file);

        // every table is filled, and the end is not recorded
        let (mut file, opened) = open(0x5).await;
        assert_eq!(opened, filling_at(2, None, 4, 0));
        file.fill_end(Position(0x200)).await.unwrap();
        expected += "{\"fill\":\"done\",\"end\":\"00000000000000000000000000000200\"}\n";
        assert_eq!(read(), expected);
        drop(file);

        let (mut file, opened) = open(0x5).await;
        assert_eq!(
            opened,
            Opened::CatchingUp {
                fill_end: Position(0x200),
                position: None
            }
        );
        file.changes(2, &rows(&[9])).await.unwrap();
        file.truncate(1).await.unwrap();
        file.commit(Position(0x250), at()).await.unwrap();
        assert_eq!(file.flush().await.unwrap(), Some(Position(0x250)));
        expected += &upsert("second", "id", 9);
        expected += "{\"model\":\"first_too\",\"op\":\"truncate\"}\n";
        expected += &String::from_utf8(commit(0x250)).unwrap();
        assert_eq!(read(), expected);
        drop(file);
        assert_eq!(open(0x250).await.1, current(Some(0x250)));
        assert_eq!(read(), expected);
    }

    #[tokio::test]
    async fn starting_over_moves_the_file_aside() {
        let dir = dir();
        let path = dir.path().join("my changes.jsonl");
        // For a new file, and one opened again.
        for _ in 0..2 {
            let (file, _) = reopen(&path, 0x5).await;
            assert_eq!(
                file.start_over(),
                format!(
                    "move the change file aside:\n    mv '{path}' '{path}.old'",
                    path = path.display()
                )
            );
        }
    }

    #[test]
    fn the_first_free_name_is_offered() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        let file = JsonlFile::lock(&path).unwrap();
        let offered = || {
            let steps = file.start_over();
            let name = steps.rsplit('/').next().unwrap();
            name.to_string()
        };
        assert_eq!(offered(), "changes.jsonl.old");
        for (taken, next) in [
            ("changes.jsonl.old", "changes.jsonl.old2"),
            ("changes.jsonl.old2", "changes.jsonl.old3"),
        ] {
            fs::write(dir.path().join(taken), "").unwrap();
            assert_eq!(offered(), next);
        }
        // A link to nothing has its name too.
        std::os::unix::fs::symlink("gone", dir.path().join("changes.jsonl.old3")).unwrap();
        assert_eq!(offered(), "changes.jsonl.old4");
    }

    /// Whose file it is can still be told, so that nobody is told to delete another
    /// pipeline's.
    #[tokio::test]
    async fn a_file_of_an_earlier_slip_stream_is_f8() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        let head = "{\"slip_stream\":\"changes\",\"version\":";
        let table = "\"timeline\":1,\"table\":\"public.other\",\"slot\":\"slip_stream_app\",\"slot_start\":\"0/5\"}";
        for (written, lacks) in [
            (
                format!("{head}1,{table}"),
                "1), which did not copy the rows the table already held, so the file is missing every row that has not changed since its slot was made.",
            ),
            (
                format!("{head}2,{table}"),
                "2), which followed one table and recorded no models.",
            ),
            (
                format!(
                    "{head}3,\"timeline\":1,\"slot\":\"slip_stream_app\",\"slot_start\":\"0/5\",\"tables\":[],\"models\":[]}}"
                ),
                "3), which kept no state file, so slip-stream does not know how to go on from the file.",
            ),
        ] {
            let written = format!("{written}\n{{\"progress\":\"0/10\"}}\n{{\"tab");
            fs::write(&path, &written).unwrap();
            let mut file = JsonlFile::lock(&path).unwrap();
            let found = file.look().await.unwrap().unwrap();
            let slot = ("slot".to_string(), "slip_stream_app".to_string());
            assert!(found.names.0.contains(&slot), "{:?}", found.names);
            let error = found.pairing.unwrap_err();
            assert_eq!(
                error.to_string(),
                format!(
                    "{} was written by an earlier slip-stream (format version {lacks}",
                    path.display()
                )
            );
            assert!(error.starts_over());
            drop(file);
            assert_eq!(fs::read_to_string(&path).unwrap(), written);
        }
    }

    /// The compared tables have the source's own names, so a marker that does
    /// not fit them is not one slip-stream wrote.
    #[tokio::test]
    async fn a_fill_marker_that_does_not_decode_is_f1() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        for marker in [
            r#"{"fill":"rows","table":"public.orders","after":{"code":"a7"},"rows_read":1,"table_rows":1}"#,
            r#"{"fill":"rows","table":"public.other","after":{"id":1},"rows_read":1,"table_rows":1}"#,
            r#"{"fill":"table","table":"public.other","rows_read":1}"#,
        ] {
            let mut written = header();
            written.extend(format!("{marker}\n").into_bytes());
            // what a crash left behind stays too
            written.extend(b"{\"tab");
            fs::write(&path, &written).unwrap();
            let mut file = JsonlFile::lock(&path).unwrap();
            let error = open(&mut file, 0x5, &plan()).await.unwrap_err();
            assert!(matches!(error, FileError::NotOurs { .. }), "{error:?}");
        }
    }

    /// Opens a file holding `written` for `plan`, and gives the refusal.
    async fn refused(written: &str, path: &Path, plan: &Arc<Plan>) -> String {
        fs::write(path, written).unwrap();
        let mut file = JsonlFile::lock(path).unwrap();
        let error = open(&mut file, 0x10, plan).await.unwrap_err();
        assert!(error.starts_over(), "{error:?}");
        error.to_string()
    }

    /// A file for `plan()` with a transaction and a torn line after it.
    fn written_for_plan() -> String {
        let lines = [header(), changes(), commit(0x10), b"{\"tab".to_vec()];
        String::from_utf8(lines.concat()).unwrap()
    }

    #[tokio::test]
    async fn other_models_are_f9() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        let changed = plan_over(
            vec![shape()],
            &[
                ("orders", "select id from orders where id > 0"),
                ("more", "select id from orders"),
            ],
        );
        assert_eq!(
            refused(&written_for_plan(), &path, &changed).await,
            format!(
                "the models are not the ones {} was made from:\n  edited: orders\n  added: more\n  Put the model files back as they were, or start over.",
                path.display()
            )
        );
    }

    #[tokio::test]
    async fn a_table_the_header_has_no_record_of_is_f10() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        let written = written_for_plan();
        let start = written.find("\"tables\":[").unwrap();
        let end = written.find(",\"models\":").unwrap();
        let written = format!("{}\"tables\":[]{}", &written[..start], &written[end..]);
        assert_eq!(
            refused(&written, &path, &plan()).await,
            format!(
                "public.orders changed on the source since the copies were made: the copies have no record of it. {} may hold rows that no longer match.",
                path.display()
            )
        );
    }

    #[tokio::test]
    async fn a_changed_table_is_f10() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        let mut retyped = shape();
        retyped.columns[0].kind = ValueKind::Int32;
        let changed = plan_over(vec![retyped], &[("orders", "select * from orders")]);
        assert_eq!(
            refused(&written_for_plan(), &path, &changed).await,
            format!(
                "public.orders changed on the source since the copies were made: column `id` was bigint and is now integer. {} may hold rows that no longer match.",
                path.display()
            )
        );
    }

    #[tokio::test]
    async fn the_unfinished_tail_is_cut_before_appending() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        let mut kept = header();
        kept.extend(changes());
        kept.extend(commit(0x10));
        let mut written = kept.clone();
        written.extend(changes());
        written.extend(b"{\"model\":\"ord");
        fs::write(&path, &written).unwrap();

        let (mut file, opened) = reopen(&path, 0x10).await;
        assert_eq!(opened, current(Some(0x10)));
        assert_eq!(fs::read(&path).unwrap(), kept);
        file.changes(0, &batch()).await.unwrap();
        file.commit(Position(0x20), at()).await.unwrap();
        assert_eq!(file.flush().await.unwrap(), Some(Position(0x20)));
        kept.extend(changes());
        kept.extend(commit(0x20));
        assert_eq!(fs::read(&path).unwrap(), kept);
    }

    #[tokio::test]
    async fn io_errors_name_the_action_and_the_path() {
        let error = FileError::Io {
            path: PathBuf::from("changes.jsonl"),
            action: "flush",
            error: io::Error::other("disk full"),
        };
        assert_eq!(error.to_string(), "cannot flush changes.jsonl: disk full");
        fn travels<E: std::error::Error + Send + Sync + 'static>(_: &E) {}
        travels(&error);
    }
}
