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
use crate::model::Plan;
use crate::position::Position;
use crate::source::StreamIdentity;
use lines::{
    Header, parse_header, write_change, write_commit, write_fill_done, write_fill_rows,
    write_header, write_progress, write_truncate,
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
    /// F8
    FromEarlierSlice { path: PathBuf, slot: Option<String> },
    /// The key the fill resumes after is not one of the table's key columns.
    FillKeyChanged { path: PathBuf, slot: Option<String> },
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
            FileError::FromEarlierSlice { path, slot } => write!(
                f,
                "{} was written by an earlier slip-stream (format version 1), which did not copy the rows the table already held, so the file is missing every row that has not changed since its slot was made. {}",
                path.display(),
                start_over(path, slot.as_deref())
            ),
            FileError::FillKeyChanged { path, slot } => write!(
                f,
                "{} was being filled in the order of a key the table no longer has: the table's key changed while slip-stream was stopped. {}",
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

/// A change file, locked against other slip-stream processes for as long as
/// this value lives.
pub struct JsonlFile {
    path: PathBuf,
    out: BufWriter<File>,
    found: Found,
    /// The last commit or progress marker written or recovered.
    last: Option<Position>,
    /// What `open` was given: one model of one table.
    plan: Option<Arc<Plan>>,
    /// The source's slot, for the start-over steps in messages.
    slot: Option<String>,
    /// The table's key columns, in key order.
    key: Vec<String>,
    /// The rows the fill has read, over all runs.
    rows_read: u64,
    /// The key of the last row the fill read, until a flush writes its marker.
    pending_fill: Option<serde_json::Value>,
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
            key: Vec::new(),
            rows_read: 0,
            pending_fill: None,
            line: Vec::new(),
        })
    }

    /// Starts the file over with `identity`'s header, durably.
    fn create(&mut self, identity: &StreamIdentity) -> Result<(), FileError> {
        let path = &self.path;
        let file = self.out.get_mut();
        let mut header = Vec::new();
        write_header(identity, &mut header);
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

    fn append(&mut self) -> Result<(), FileError> {
        self.out
            .write_all(&self.line)
            .map_err(io_error(&self.path, "write"))
    }

    /// Makes every line written durable, and with them the marker of the fill
    /// rows among them. Nothing is written after a fill marker before this
    /// returns: recovery relies on it.
    fn sync(&mut self) -> Result<(), FileError> {
        if let Some(after) = self.pending_fill.take() {
            self.line.clear();
            write_fill_rows(&after, self.rows_read, &mut self.line);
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

/// A fill of the one table that has read `rows` rows, up to `after`.
fn filling(after: Option<RowKey>, rows: u64) -> Opened {
    Opened::Filling {
        done: 0,
        after,
        rows_read: rows,
        table_rows: rows,
    }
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
        self.key = plan.tables[0].key_names();
        let (header, header_end) = match &self.found {
            Found::New => {
                self.create(identity)?;
                return Ok(filling(None, 0));
            }
            Found::Existing { header, header_end } => (header, *header_end),
        };
        let path = &self.path;
        let slot = || slot_name(&header.names);
        if header.version == 1 {
            return Err(FileError::FromEarlierSlice {
                path: path.clone(),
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
            FillMark::None => filling(None, 0),
            FillMark::Rows { after, rows_copied } => {
                let Some(after) = RowKey::from_json(&after, &self.key) else {
                    return Err(FileError::FillKeyChanged {
                        path: path.clone(),
                        slot: slot(),
                    });
                };
                filling(Some(after), rows_copied)
            }
            FillMark::Done(fill_end) if position < Some(fill_end) => {
                Opened::CatchingUp { fill_end, position }
            }
            // Past the fill's end, or with changes after it whose replay the
            // slot has confirmed: a file has nothing left to do for either.
            FillMark::Done(_) | FillMark::Ended => Opened::Current { position },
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
        self.pending_fill = Some(rows.after.to_json(&self.key));
        Ok(())
    }

    async fn table_filled(&mut self, _table: usize) -> Result<(), FileError> {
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

    async fn changes(&mut self, _model: usize, batch: &ChangeBatch) -> Result<(), FileError> {
        self.line.clear();
        for row in 0..batch.num_rows() {
            write_change(batch, row, &mut self.line);
        }
        self.append()
    }

    async fn truncate(&mut self, model: usize) -> Result<(), FileError> {
        let plan = self.plan.as_ref().expect("changes arrive after open");
        self.line.clear();
        write_truncate(&plan.models[model].table, &mut self.line);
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
        Opened::Filling {
            done: 0,
            after: after.map(key),
            rows_read: rows,
            table_rows: rows,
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
        write_header(identity, &mut out);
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
            write_change(&batch, row, &mut out);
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
            b"{\"table\":\"public.orders\",\"op\":\"truncate\"}\n",
            b"{\"slip_stream\":\"changes\",\"version\":3,\"timeline\":1,\"slot_start\":\"0/5\"}\n",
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
        write_truncate(&orders(), &mut expected);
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
                "{{\"table\":\"public.orders\",\"op\":\"upsert\",\"key\":{{\"id\":{id}}},\"row\":{{\"id\":{id}}}}}\n"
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
        expected += "{\"fill\":\"rows\",\"after\":{\"id\":2},\"rows_copied\":2}\n";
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
        expected += "{\"fill\":\"rows\",\"after\":{\"id\":4},\"rows_copied\":3}\n";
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
        // durable once the table is filled, without a flush
        file.table_filled(0).await.unwrap();
        let marker = b"{\"fill\":\"rows\",\"after\":{\"id\":7},\"rows_copied\":5}\n";
        let written = [header(&id), marker.to_vec()].concat();
        assert_eq!(fs::read(&path).unwrap(), written);
        drop(file);

        let mut file = JsonlFile::lock(&path).unwrap();
        assert_eq!(file.open(&id, &plan()).await.unwrap(), filling(Some(7), 5));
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

    #[tokio::test]
    async fn a_fill_marker_for_another_key_is_refused() {
        let dir = dir();
        let path = dir.path().join("changes.jsonl");
        let id = identity("public.orders", 1, 0x5);
        let mut written = header(&id);
        write_fill_rows(&serde_json::json!({"code": "a7"}), 1, &mut written);
        // what a crash left behind stays too
        written.extend(b"{\"tab");
        fs::write(&path, &written).unwrap();
        let error = JsonlFile::lock(&path)
            .unwrap()
            .open(&id, &plan())
            .await
            .err()
            .unwrap();
        assert_eq!(
            error.to_string(),
            format!(
                "{path} was being filled in the order of a key the table no longer has: the table's key changed while slip-stream was stopped. Start over with a new slot and a new change file: recreate slot slip_stream_app on the source, then move {path} aside.",
                path = path.display()
            )
        );
        assert_eq!(fs::read(&path).unwrap(), written);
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
        written.extend(b"{\"table\":\"public.ord");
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
