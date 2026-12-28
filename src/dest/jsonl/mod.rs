//! The jsonl destination: one change file, locked while slip-stream writes to
//! it, checked against the source and recovered at startup, then appended to.

pub mod lines;
pub mod recover;

use std::fmt;
use std::fs::{File, OpenOptions, TryLockError};
use std::io::{self, BufRead, BufReader, BufWriter, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;

use crate::change::ChangeBatch;
use crate::dest::Destination;
use crate::fill::{FillRows, Opened, RowKey};
use crate::model::{ModelsChanged, Plan, TableChanged};
use crate::position::Position;
use crate::source::StreamIdentity;
use lines::{
    Header, parse_header, write_change, write_commit, write_fill_done, write_fill_rows,
    write_fill_table, write_header, write_progress, write_truncate,
};
use recover::{Fault, FillMark, recover};

/// How every header starts, so also one cut short by a crash.
const HEADER_START: &[u8] = b"{\"slip_stream\":";

/// Stands for a name the file or the source does not have, in F2.
const NO_VALUE: &str = "(none)";

#[derive(Debug)]
pub enum FileError {
    /// F1
    NotOurs { path: PathBuf },
    /// F2
    OtherStream {
        path: PathBuf,
        field: String,
        file_value: String,
        source_value: String,
    },
    /// F3
    Locked { path: PathBuf },
    /// F4
    SlotPastFile {
        path: PathBuf,
        confirmed: Position,
        last: Position,
    },
    /// F5. `action` is `open`, `read`, `write`, or `flush`.
    Io {
        path: PathBuf,
        action: &'static str,
        error: io::Error,
    },
    /// F6
    SlotReplaced { path: PathBuf, confirmed: Position },
    /// F7
    Timeline {
        path: PathBuf,
        file: u32,
        source: u32,
    },
    /// F8. `version` is 1 or 2.
    FromEarlierSlice {
        path: PathBuf,
        version: u32,
        slot: Option<String>,
    },
    /// F9
    ModelsChanged {
        path: PathBuf,
        changed: ModelsChanged,
        slot: Option<String>,
    },
    /// F10
    TableChanged {
        path: PathBuf,
        changed: TableChanged,
        slot: Option<String>,
    },
}

/// How to start over with a new slot and a new file.
fn start_over(path: &Path, slot: Option<&str>) -> String {
    format!("Start over {}", with_new_ones(path, slot))
}

/// The rest of a sentence that says to start over.
fn with_new_ones(path: &Path, slot: Option<&str>) -> String {
    let slot = match slot {
        Some(slot) => format!("recreate slot {slot} on the source"),
        None => "recreate the source's replication slot".to_string(),
    };
    format!(
        "with a new slot and a new change file: {slot}, then move {} aside.",
        path.display()
    )
}

impl fmt::Display for FileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FileError::NotOurs { path } => write!(
                f,
                "{} is not a slip-stream change file; slip-stream will not write to it",
                path.display()
            ),
            FileError::OtherStream {
                path,
                field,
                file_value,
                source_value,
            } => write!(
                f,
                "{} was written for {field} {file_value}, but the source has {field} {source_value}",
                path.display()
            ),
            FileError::Locked { path } => write!(
                f,
                "{} is in use by another slip-stream process",
                path.display()
            ),
            FileError::SlotPastFile {
                path,
                confirmed,
                last,
            } => write!(
                f,
                "the source has confirmed position {confirmed}, past the end of {} at {last}; the changes in between are missing from the file",
                path.display()
            ),
            FileError::Io {
                path,
                action,
                error,
            } => write!(f, "cannot {action} {}: {error}", path.display()),
            FileError::SlotReplaced { path, confirmed } => write!(
                f,
                "the source's confirmed position {confirmed} is behind {} but is not a position the file recorded, so the slot was probably replaced, for example after a restore; continuing would skip changes. Start a new change file.",
                path.display()
            ),
            FileError::Timeline { path, file, source } => write!(
                f,
                "the source is on timeline {source}, but {} was written on timeline {file}: the source failed over or was restored, and the file may hold changes the source no longer has. Start over with a new slot and a new change file.",
                path.display()
            ),
            FileError::FromEarlierSlice {
                path,
                version,
                slot,
            } => {
                let lacks = match version {
                    1 => {
                        "did not copy the rows the table already held, so the file is missing every row that has not changed since its slot was made"
                    }
                    _ => "followed one table and recorded no models",
                };
                write!(
                    f,
                    "{} was written by an earlier slip-stream (format version {version}), which {lacks}. {}",
                    path.display(),
                    start_over(path, slot.as_deref())
                )
            }
            FileError::ModelsChanged {
                path,
                changed,
                slot,
            } => write!(
                f,
                "the models are not the ones {} was made from:{changed}\n  Put the model files back as they were, or start over. {}",
                path.display(),
                start_over(path, slot.as_deref())
            ),
            FileError::TableChanged {
                path,
                changed,
                slot,
            } => write!(
                f,
                "{changed}. {} may hold rows that no longer match. {}",
                path.display(),
                start_over(path, slot.as_deref())
            ),
        }
    }
}

impl std::error::Error for FileError {}

fn io_error<'a>(path: &'a Path, action: &'static str) -> impl FnOnce(io::Error) -> FileError + 'a {
    move |error| FileError::Io {
        path: path.to_path_buf(),
        action,
        error,
    }
}

/// What `lock` found at the start of the file.
enum Found {
    /// An empty file, or a header cut short by a crash.
    New,
    /// A header; `header_end` is the offset just past its `\n`.
    Existing { header: Header, header_end: u64 },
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
    found: Found,
    /// The last commit or progress marker written or recovered.
    last: Option<Position>,
    /// What `open` was given.
    plan: Option<Arc<Plan>>,
    /// The source's slot, for the start-over steps in messages.
    slot: Option<String>,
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
        let found = match first.strip_suffix(b"\n") {
            Some(line) => Found::Existing {
                header: parse_header(line).ok_or_else(not_ours)?,
                header_end: first.len() as u64,
            },
            None if first.is_empty() || first.starts_with(HEADER_START) => Found::New,
            None => return Err(not_ours()),
        };
        Ok(JsonlFile {
            path: path.to_path_buf(),
            out: BufWriter::new(file),
            found,
            last: None,
            plan: None,
            slot: None,
            rows_read: 0,
            pending_fill: None,
            line: Vec::new(),
        })
    }

    /// Starts the file over with `identity`'s header, durably.
    fn create(&mut self, identity: &StreamIdentity, plan: &Plan) -> Result<(), FileError> {
        let path = &self.path;
        let file = self.out.get_mut();
        let mut header = Vec::new();
        write_header(identity, plan, &mut header);
        file.set_len(0).map_err(io_error(path, "write"))?;
        file.seek(SeekFrom::Start(0))
            .map_err(io_error(path, "write"))?;
        file.write_all(&header).map_err(io_error(path, "write"))?;
        file.sync_data().map_err(io_error(path, "flush"))?;
        // The file's entry in its folder must last too.
        File::open(folder(path))
            .and_then(|folder| folder.sync_all())
            .map_err(io_error(path, "flush"))?;
        self.last = None;
        Ok(())
    }

    fn plan(&self) -> &Plan {
        self.plan.as_ref().expect("lines follow open")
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

/// A fill that has read no row.
const NOTHING_FILLED: Opened = Opened::Filling {
    done: 0,
    after: None,
    rows_read: 0,
    table_rows: 0,
};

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
        FillMark::None => NOTHING_FILLED,
        FillMark::Done(_) | FillMark::Ended => unreachable!("`open` handles a fill that ended"),
    })
}

/// The slot among a stream's names.
fn slot_name<N: AsRef<str>>(names: &[(N, String)]) -> Option<String> {
    let slot = names.iter().find(|(name, _)| name.as_ref() == "slot");
    slot.map(|(_, slot)| slot.clone())
}

/// The first name the file and the source disagree on: the name, the file's
/// value, and the source's.
fn other_name(
    file: &[(String, String)],
    source: &[(&'static str, String)],
) -> Option<(String, String, String)> {
    let in_file = |name: &str| file.iter().find(|(n, _)| n == name).map(|(_, v)| v);
    let in_source = |name: &str| source.iter().find(|(n, _)| *n == name).map(|(_, v)| v);
    let mut names = source
        .iter()
        .map(|(n, _)| *n)
        .chain(file.iter().map(|(n, _)| n.as_str()));
    names.find_map(|name| {
        let (file_value, source_value) = (in_file(name), in_source(name));
        (file_value != source_value).then(|| {
            let value = |v: Option<&String>| v.map_or(NO_VALUE, String::as_str).to_string();
            (name.to_string(), value(file_value), value(source_value))
        })
    })
}

impl Destination for JsonlFile {
    type Error = FileError;

    async fn open(
        &mut self,
        identity: &StreamIdentity,
        plan: &Arc<Plan>,
    ) -> Result<Opened, FileError> {
        self.plan = Some(plan.clone());
        self.slot = slot_name(&identity.names);
        let (header, header_end) = match &self.found {
            Found::New => {
                self.create(identity, plan)?;
                return Ok(NOTHING_FILLED);
            }
            Found::Existing { header, header_end } => (header, *header_end),
        };
        let path = &self.path;
        let slot = || slot_name(&header.names);
        if header.version < 3 {
            return Err(FileError::FromEarlierSlice {
                path: path.clone(),
                version: header.version,
                slot: slot(),
            });
        }
        if let Some((field, file_value, source_value)) = other_name(&header.names, &identity.names)
        {
            return Err(FileError::OtherStream {
                path: path.clone(),
                field,
                file_value,
                source_value,
            });
        }
        if header.timeline != identity.timeline {
            return Err(FileError::Timeline {
                path: path.clone(),
                file: header.timeline,
                source: identity.timeline,
            });
        }
        plan.compare_models(&header.models)
            .map_err(|changed| FileError::ModelsChanged {
                path: path.clone(),
                changed,
                slot: slot(),
            })?;
        plan.compare_tables(&header.tables)
            .map_err(|changed| FileError::TableChanged {
                path: path.clone(),
                changed,
                slot: slot(),
            })?;
        let confirmed = identity.confirmed;
        let file = self.out.get_mut();
        let len = file.metadata().map_err(io_error(path, "read"))?.len();
        let recovery = match recover(file, len, header_end, header, confirmed)
            .map_err(io_error(path, "read"))?
        {
            Ok(recovery) => recovery,
            Err(Fault::SlotPastFile { last }) => {
                return Err(FileError::SlotPastFile {
                    path: path.clone(),
                    confirmed,
                    last,
                });
            }
            Err(Fault::SlotReplaced) => {
                return Err(FileError::SlotReplaced {
                    path: path.clone(),
                    confirmed,
                });
            }
        };
        let position = recovery.position;
        let opened = match recovery.fill {
            FillMark::Done(fill_end) if position < Some(fill_end) => {
                Opened::CatchingUp { fill_end, position }
            }
            // Past the fill's end, or with changes after it whose replay the
            // slot has confirmed: a file has nothing left to do for either.
            FillMark::Done(_) | FillMark::Ended => Opened::Current { position },
            // The tables are the recorded ones, so a marker that does not fit
            // them is not one slip-stream wrote.
            mark => filling(mark, plan).ok_or_else(|| FileError::NotOurs { path: path.clone() })?,
        };
        if recovery.cut < len {
            file.set_len(recovery.cut)
                .map_err(io_error(path, "write"))?;
        }
        // Always, even with nothing cut: recovery read the file through the page
        // cache, and the position returned may be confirmed to the source at
        // once, so the markers up to it must be on disk first. Syncing after
        // the cut also makes the cut durable before anything is appended.
        file.sync_data().map_err(io_error(path, "flush"))?;
        file.seek(SeekFrom::End(0))
            .map_err(io_error(path, "write"))?;
        self.last = position;
        if let Opened::Filling { rows_read, .. } = opened {
            self.rows_read = rows_read;
        }
        Ok(opened)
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

    async fn flush(&mut self, _confirm: bool) -> Result<Option<Position>, FileError> {
        self.sync()?;
        Ok(self.last)
    }

    /// Nothing to do: the next `open` cuts a transaction left unfinished.
    async fn discard(&mut self) -> Result<(), FileError> {
        Ok(())
    }

    fn start_over(&self) -> String {
        let steps = with_new_ones(&self.path, self.slot.as_deref());
        format!(" Then start over {steps}")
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
    use crate::source::TableShape;

    fn identity(table: &str, timeline: u32, confirmed: u64) -> StreamIdentity {
        StreamIdentity {
            names: vec![
                ("system_id", "7381234567890123456".to_string()),
                ("database", "app".to_string()),
                ("table", table.to_string()),
                ("slot", "slip_stream_app".to_string()),
            ],
            timeline,
            confirmed: Position(confirmed),
            head: Position(confirmed),
        }
    }

    fn shape() -> TableShape {
        TableShape {
            table: orders(),
            columns: vec![ColumnSpec {
                name: "id".to_string(),
                kind: ValueKind::Int64,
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
                source_type: None,
            },
            ColumnSpec {
                name: "total".to_string(),
                kind: ValueKind::Text,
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

    fn header(identity: &StreamIdentity) -> Vec<u8> {
        let mut out = Vec::new();
        write_header(identity, &plan(), &mut out);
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
        let id = identity("public.orders", 1, 0x16B0000);
        let mut file = JsonlFile::lock(&path).unwrap();
        assert_eq!(file.open(&id, &plan()).await.unwrap(), filling(None, 0));
        assert_eq!(fs::read(&path).unwrap(), header(&id));
        assert_eq!(file.flush(true).await.unwrap(), None);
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
            b"{\"slip_stream\":\"changes\",\"version\":3,\"timeline\":1,\"slot_start\":\"0/5\"}\n",
            b"{\"slip_stream\":\"changes\",\"version\":4,\"timeline\":1,\"slot_start\":\"0/5\"}\n",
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
        fs::write(&path, b"{\"slip_stream\":\"cha").unwrap();
        let id = identity("public.orders", 1, 0x5);
        let mut file = JsonlFile::lock(&path).unwrap();
        assert_eq!(file.open(&id, &plan()).await.unwrap(), filling(None, 0));
        assert_eq!(fs::read(&path).unwrap(), header(&id));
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
    async fn another_table_or_slot_is_f2() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        let mut written = header(&identity("public.a", 1, 0x5));
        written.extend(commit(0x10));
        fs::write(&path, &written).unwrap();

        let error = JsonlFile::lock(&path)
            .unwrap()
            .open(&identity("public.b", 1, 0x10), &plan())
            .await
            .err()
            .unwrap();
        assert!(matches!(error, FileError::OtherStream { .. }), "{error:?}");
        assert_eq!(
            error.to_string(),
            format!(
                "{} was written for table public.a, but the source has table public.b",
                path.display()
            )
        );
        assert_eq!(fs::read(&path).unwrap(), written);

        let mut other_slot = identity("public.a", 1, 0x10);
        other_slot.names[3].1 = "other_slot".to_string();
        let error = JsonlFile::lock(&path)
            .unwrap()
            .open(&other_slot, &plan())
            .await
            .err()
            .unwrap();
        assert_eq!(
            error.to_string(),
            format!(
                "{} was written for slot slip_stream_app, but the source has slot other_slot",
                path.display()
            )
        );
        assert_eq!(fs::read(&path).unwrap(), written);
    }

    #[tokio::test]
    async fn another_timeline_is_f7() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        let mut written = header(&identity("public.orders", 1, 0x5));
        written.extend(commit(0x10));
        fs::write(&path, &written).unwrap();

        let error = JsonlFile::lock(&path)
            .unwrap()
            .open(&identity("public.orders", 2, 0x10), &plan())
            .await
            .err()
            .unwrap();
        assert!(
            matches!(
                error,
                FileError::Timeline {
                    file: 1,
                    source: 2,
                    ..
                }
            ),
            "{error:?}"
        );
        assert_eq!(
            error.to_string(),
            format!(
                "the source is on timeline 2, but {} was written on timeline 1: the source failed over or was restored, and the file may hold changes the source no longer has. Start over with a new slot and a new change file.",
                path.display()
            )
        );
        assert_eq!(fs::read(&path).unwrap(), written);
    }

    #[tokio::test]
    async fn writes_are_appended_and_flush_returns_the_last_marker() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        let id = identity("public.orders", 1, 0x5);
        let mut file = JsonlFile::lock(&path).unwrap();
        assert_eq!(file.open(&id, &plan()).await.unwrap(), filling(None, 0));
        file.changes(0, &batch()).await.unwrap();
        assert_eq!(file.flush(true).await.unwrap(), None);
        file.truncate(0).await.unwrap();
        file.commit(Position(0x10), at()).await.unwrap();
        file.progress(Position(0x20)).await.unwrap();
        assert_eq!(file.flush(true).await.unwrap(), Some(Position(0x20)));
        // Nothing new since: still the last marker.
        assert_eq!(file.flush(true).await.unwrap(), Some(Position(0x20)));

        let mut expected = header(&id);
        expected.extend(changes());
        write_truncate("orders", &mut expected);
        expected.extend(commit(0x10));
        write_progress(Position(0x20), &mut expected);
        assert_eq!(fs::read(&path).unwrap(), expected);
        drop(file);

        // The slot confirmed 0/10 before the stop: the file is ahead of it.
        let mut file = JsonlFile::lock(&path).unwrap();
        assert_eq!(
            file.open(&identity("public.orders", 1, 0x10), &plan())
                .await
                .unwrap(),
            current(Some(0x20))
        );
        assert_eq!(file.flush(true).await.unwrap(), Some(Position(0x20)));
        file.commit(Position(0x30), at()).await.unwrap();
        assert_eq!(file.flush(true).await.unwrap(), Some(Position(0x30)));
        expected.extend(commit(0x30));
        assert_eq!(fs::read(&path).unwrap(), expected);
    }

    #[tokio::test]
    async fn a_new_file_fills_resumes_and_streams() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        // Opens the file again, with the slot at `confirmed`.
        let open = async |confirmed: u64| {
            let mut file = JsonlFile::lock(&path).unwrap();
            let id = identity("public.orders", 1, confirmed);
            let opened = file.open(&id, &plan()).await.unwrap();
            (file, opened)
        };
        let upsert = |id| {
            format!(
                "{{\"model\":\"orders\",\"op\":\"upsert\",\"key\":{{\"id\":{id}}},\"row\":{{\"id\":{id}}}}}\n"
            )
        };
        let mut expected = String::from_utf8(header(&identity("public.orders", 1, 0x5))).unwrap();

        let (mut file, opened) = open(0x5).await;
        assert_eq!(opened, filling(None, 0));
        fill_row(&mut file, 1, 1).await;
        fill_row(&mut file, 2, 2).await;
        // one marker for all that the flush makes durable
        assert_eq!(file.flush(false).await.unwrap(), None);
        // and none when there is nothing new
        assert_eq!(file.flush(false).await.unwrap(), None);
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
        expected += "{\"fill\":\"done\",\"end\":\"0/200\"}\n";
        assert_eq!(fs::read_to_string(&path).unwrap(), expected);
        drop(file);

        let catching_up = |position: Option<u64>| Opened::CatchingUp {
            fill_end: Position(0x200),
            position: position.map(Position),
        };
        let (mut file, opened) = open(0x5).await;
        assert_eq!(opened, catching_up(None));
        file.commit(Position(0x150), at()).await.unwrap();
        assert_eq!(file.flush(true).await.unwrap(), Some(Position(0x150)));
        drop(file);

        // The slot has not confirmed it, so the fill's end is still in reach.
        let (file, opened) = open(0x5).await;
        assert_eq!(opened, catching_up(Some(0x150)));
        drop(file);
        // It has: the file has changes after the fill, and nothing to wait for.
        let (mut file, opened) = open(0x150).await;
        assert_eq!(opened, current(Some(0x150)));
        file.commit(Position(0x250), at()).await.unwrap();
        assert_eq!(file.flush(true).await.unwrap(), Some(Position(0x250)));
        drop(file);
        // Past the fill's end, whether or not the slot has confirmed it.
        for confirmed in [0x5, 0x150, 0x250] {
            assert_eq!(open(confirmed).await.1, current(Some(0x250)));
        }
        expected += &String::from_utf8(commit(0x150)).unwrap();
        expected += &String::from_utf8(commit(0x250)).unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), expected);
    }

    #[tokio::test]
    async fn a_read_without_writes_moves_the_fill() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        let id = identity("public.orders", 1, 0x5);
        let mut file = JsonlFile::lock(&path).unwrap();
        file.open(&id, &plan()).await.unwrap();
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
        let written = [header(&id), markers.into()].concat();
        assert_eq!(fs::read(&path).unwrap(), written);
        drop(file);

        let mut file = JsonlFile::lock(&path).unwrap();
        let opened = file.open(&id, &plan()).await.unwrap();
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
        let open = async |confirmed: u64| {
            let mut file = JsonlFile::lock(&path).unwrap();
            let id = identity("public.orders", 1, confirmed);
            let opened = file.open(&id, &two_tables()).await.unwrap();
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
        file.flush(false).await.unwrap();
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
        file.flush(false).await.unwrap();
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
        expected += "{\"fill\":\"done\",\"end\":\"0/200\"}\n";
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
        assert_eq!(file.flush(true).await.unwrap(), Some(Position(0x250)));
        expected += &upsert("second", "id", 9);
        expected += "{\"model\":\"first_too\",\"op\":\"truncate\"}\n";
        expected += &String::from_utf8(commit(0x250)).unwrap();
        assert_eq!(read(), expected);
        drop(file);
        assert_eq!(open(0x250).await.1, current(Some(0x250)));
        assert_eq!(read(), expected);
    }

    #[tokio::test]
    async fn starting_over_names_the_slot_and_the_file() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        // For a new file, and one opened again.
        for _ in 0..2 {
            let mut file = JsonlFile::lock(&path).unwrap();
            let id = identity("public.orders", 1, 0x5);
            file.open(&id, &plan()).await.unwrap();
            assert_eq!(
                file.start_over(),
                format!(
                    " Then start over with a new slot and a new change file: recreate slot slip_stream_app on the source, then move {} aside.",
                    path.display()
                )
            );
        }
    }

    #[tokio::test]
    async fn a_version_1_file_is_f8() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        for (slot, step) in [
            (
                ",\"slot\":\"slip_stream_app\"",
                "recreate slot slip_stream_app on the source",
            ),
            ("", "recreate the source's replication slot"),
        ] {
            // for another table too: F8 comes first
            let written = format!(
                "{{\"slip_stream\":\"changes\",\"version\":1,\"timeline\":1,\"table\":\"public.other\"{slot},\"slot_start\":\"0/5\"}}\n{{\"progress\":\"0/10\"}}\n{{\"tab"
            );
            fs::write(&path, &written).unwrap();
            let error = JsonlFile::lock(&path)
                .unwrap()
                .open(&identity("public.orders", 1, 0x10), &plan())
                .await
                .err()
                .unwrap();
            assert_eq!(
                error.to_string(),
                format!(
                    "{path} was written by an earlier slip-stream (format version 1), which did not copy the rows the table already held, so the file is missing every row that has not changed since its slot was made. Start over with a new slot and a new change file: {step}, then move {path} aside.",
                    path = path.display()
                )
            );
            assert_eq!(fs::read_to_string(&path).unwrap(), written);
        }
    }

    /// The compared tables have the source's own names, so a marker that does
    /// not fit them is not one slip-stream wrote.
    #[tokio::test]
    async fn a_fill_marker_that_does_not_decode_is_f1() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        let id = identity("public.orders", 1, 0x5);
        for marker in [
            r#"{"fill":"rows","table":"public.orders","after":{"code":"a7"},"rows_read":1,"table_rows":1}"#,
            r#"{"fill":"rows","table":"public.other","after":{"id":1},"rows_read":1,"table_rows":1}"#,
            r#"{"fill":"table","table":"public.other","rows_read":1}"#,
        ] {
            let mut written = header(&id);
            written.extend(format!("{marker}\n").into_bytes());
            // what a crash left behind stays too
            written.extend(b"{\"tab");
            fs::write(&path, &written).unwrap();
            let error = JsonlFile::lock(&path)
                .unwrap()
                .open(&id, &plan())
                .await
                .err()
                .unwrap();
            assert!(matches!(error, FileError::NotOurs { .. }), "{error:?}");
            assert_eq!(fs::read(&path).unwrap(), written);
        }
    }

    /// Opens a file holding `written` for `plan`, and gives the refusal. The
    /// file is left as it was.
    async fn refused(written: &str, path: &Path, plan: &Arc<Plan>) -> String {
        fs::write(path, written).unwrap();
        let error = JsonlFile::lock(path)
            .unwrap()
            .open(&identity("public.orders", 1, 0x10), plan)
            .await
            .err()
            .unwrap();
        assert_eq!(fs::read_to_string(path).unwrap(), written);
        error.to_string()
    }

    /// The steps the messages end with.
    fn steps(path: &Path) -> String {
        format!(
            "Start over with a new slot and a new change file: recreate slot slip_stream_app on the source, then move {} aside.",
            path.display()
        )
    }

    /// A file for `plan()` with a transaction and a torn line after it.
    fn written_for_plan() -> String {
        let id = identity("public.orders", 1, 0x5);
        let lines = [header(&id), changes(), commit(0x10), b"{\"tab".to_vec()];
        String::from_utf8(lines.concat()).unwrap()
    }

    #[tokio::test]
    async fn a_version_2_file_is_f8() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        // for another table too: F8 comes first
        let written = "{\"slip_stream\":\"changes\",\"version\":2,\"timeline\":1,\"table\":\"public.other\",\"slot\":\"slip_stream_app\",\"slot_start\":\"0/5\"}\n{\"progress\":\"0/10\"}\n{\"tab";
        assert_eq!(
            refused(written, &path, &plan()).await,
            format!(
                "{} was written by an earlier slip-stream (format version 2), which followed one table and recorded no models. {}",
                path.display(),
                steps(&path)
            )
        );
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
                "the models are not the ones {} was made from:\n  edited: orders\n  added: more\n  Put the model files back as they were, or start over. {}",
                path.display(),
                steps(&path)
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
                "public.orders changed on the source since the copies were made: the copies have no record of it. {} may hold rows that no longer match. {}",
                path.display(),
                steps(&path)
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
                "public.orders changed on the source since the copies were made: column `id` was bigint and is now integer. {} may hold rows that no longer match. {}",
                path.display(),
                steps(&path)
            )
        );
    }

    #[tokio::test]
    async fn the_unfinished_tail_is_cut_before_appending() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        let id = identity("public.orders", 1, 0x5);
        let mut kept = header(&id);
        kept.extend(changes());
        kept.extend(commit(0x10));
        let mut written = kept.clone();
        written.extend(changes());
        written.extend(b"{\"model\":\"ord");
        fs::write(&path, &written).unwrap();

        let mut file = JsonlFile::lock(&path).unwrap();
        assert_eq!(
            file.open(&identity("public.orders", 1, 0x10), &plan())
                .await
                .unwrap(),
            current(Some(0x10))
        );
        assert_eq!(fs::read(&path).unwrap(), kept);
        file.changes(0, &batch()).await.unwrap();
        file.commit(Position(0x20), at()).await.unwrap();
        assert_eq!(file.flush(true).await.unwrap(), Some(Position(0x20)));
        kept.extend(changes());
        kept.extend(commit(0x20));
        assert_eq!(fs::read(&path).unwrap(), kept);
    }

    #[tokio::test]
    async fn faults_leave_the_file_unchanged() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        let mut written = header(&identity("public.orders", 1, 0x5));
        written.extend(commit(0x10));
        written.extend(changes());
        written.extend(commit(0x30));
        written.extend(changes());
        written.extend(b"{\"tab");
        fs::write(&path, &written).unwrap();
        let open = async |confirmed| {
            JsonlFile::lock(&path)
                .unwrap()
                .open(&identity("public.orders", 1, confirmed), &plan())
                .await
                .err()
                .unwrap()
        };

        let error = open(0x40).await;
        assert!(
            matches!(
                error,
                FileError::SlotPastFile {
                    confirmed: Position(0x40),
                    last: Position(0x30),
                    ..
                }
            ),
            "{error:?}"
        );
        assert_eq!(
            error.to_string(),
            format!(
                "the source has confirmed position 0/40, past the end of {} at 0/30; the changes in between are missing from the file",
                path.display()
            )
        );
        assert_eq!(fs::read(&path).unwrap(), written);

        for confirmed in [0x20, 0x1] {
            let error = open(confirmed).await;
            assert!(matches!(error, FileError::SlotReplaced { .. }), "{error:?}");
            assert_eq!(
                error.to_string(),
                format!(
                    "the source's confirmed position {} is behind {} but is not a position the file recorded, so the slot was probably replaced, for example after a restore; continuing would skip changes. Start a new change file.",
                    Position(confirmed),
                    path.display()
                )
            );
            assert_eq!(fs::read(&path).unwrap(), written);
        }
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
