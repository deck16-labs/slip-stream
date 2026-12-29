//! The jsonl destination: one change file, locked while slip-stream writes to
//! it, checked and recovered at startup, then appended to.

pub mod lines;
pub mod recover;

use std::fmt;
use std::fs::{File, OpenOptions, TryLockError};
use std::io::{self, BufRead, BufReader, BufWriter, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use crate::change::ChangeBatch;
use crate::dest::{Destination, Found, OpenError, Opening, Reached, Standing};
use crate::position::Position;
use crate::start_over::{StartsOver, quoted};
use lines::{
    Header, Made, parse_header, write_change, write_commit, write_fill_done, write_fill_rows,
    write_header, write_progress, write_truncate,
};
use recover::{Recovery, recover};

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
        }
    }
}

impl std::error::Error for FileError {}

impl StartsOver for FileError {
    fn starts_over(&self) -> bool {
        match self {
            FileError::FromEarlierSlice { .. } => true,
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
    recovery: Recovery,
    len: u64,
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
    /// The names of the copies `open` was given.
    copies: Vec<String>,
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
            copies: Vec::new(),
            line: Vec::new(),
        })
    }

    /// Starts the file over with a header for `opening`, durably.
    fn create(&mut self, opening: &Opening<'_>) -> Result<(), FileError> {
        let path = &self.path;
        let file = self.out.get_mut();
        let mut header = Vec::new();
        write_header(opening.pairing, opening.names, opening.copies, &mut header);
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

    /// Cuts what does not count, and makes the rest durable.
    fn take_up(
        &mut self,
        Checked { recovery, len }: Checked,
        standing: Standing,
    ) -> Result<(), FileError> {
        let path = &self.path;
        let file = self.out.get_mut();
        let mut end = recovery.cut;
        if let (Standing::Filling { flush }, Some(last)) = (standing, recovery.flush)
            && last > flush
        {
            // The rows after the state's flush are cut, but the last number must stay: this
            // run may die before its first flush, and the next one would use it again. The
            // cut part is no shorter, as it has a marker with that number. Writing over its
            // start before the cut leaves one of the two whenever slip-stream dies.
            self.line.clear();
            write_fill_rows(last, &mut self.line);
            file.seek(SeekFrom::Start(end))
                .map_err(io_error(path, "write"))?;
            file.write_all(&self.line)
                .map_err(io_error(path, "write"))?;
            file.sync_data().map_err(io_error(path, "flush"))?;
            end += self.line.len() as u64;
        }
        if end < len {
            file.set_len(end).map_err(io_error(path, "write"))?;
        }
        // Always, even with nothing cut: `check` read the file through the page
        // cache, and its position may be saved without another flush, so the markers up
        // to it must be on disk first. Syncing after the cut also makes the cut durable
        // before anything is appended.
        file.sync_data().map_err(io_error(path, "flush"))?;
        file.seek(SeekFrom::End(0))
            .map_err(io_error(path, "write"))?;
        self.last = recovery.position;
        Ok(())
    }

    fn append(&mut self) -> Result<(), FileError> {
        self.out
            .write_all(&self.line)
            .map_err(io_error(&self.path, "write"))
    }

    /// Makes every line written durable.
    fn sync(&mut self) -> Result<(), FileError> {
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
                Made::Now(pairing) => Ok(pairing),
                Made::Earlier(version) => Err(FileError::FromEarlierSlice {
                    path: self.path.clone(),
                    version,
                }),
            },
        }))
    }

    async fn check(&mut self, opening: &Opening<'_>) -> Result<Reached, OpenError<FileError>> {
        let start = match (&self.start, opening.standing) {
            (Some(start), Standing::Filling { .. } | Standing::Filled { .. }) => start,
            // A file takes any new copies.
            _ => return Ok(Reached::default()),
        };
        let path = &self.path;
        let file = self.out.get_mut();
        let len = file.metadata().map_err(io_error(path, "read"))?.len();
        let recovery =
            recover(file, len, start.end, opening.standing).map_err(io_error(path, "read"))?;
        let reached = Reached {
            position: recovery.position,
            flush: recovery.flush,
        };
        self.checked = Some(Checked { recovery, len });
        Ok(reached)
    }

    async fn open(&mut self, opening: &Opening<'_>) -> Result<(), FileError> {
        self.copies = opening
            .copies
            .iter()
            .map(|copy| copy.name.clone())
            .collect();
        if opening.standing == Standing::New {
            return self.create(opening);
        }
        let checked = self.checked.take().expect("open comes after check");
        self.take_up(checked, opening.standing)
    }

    async fn fill_rows(&mut self, writes: &[(usize, ChangeBatch)]) -> Result<(), FileError> {
        for (copy, batch) in writes {
            self.changes(*copy, batch).await?;
        }
        Ok(())
    }

    async fn fill_flush(&mut self, number: u64) -> Result<(), FileError> {
        self.line.clear();
        write_fill_rows(number, &mut self.line);
        self.append()?;
        self.sync()
    }

    async fn fill_end(&mut self, number: u64, end: Position) -> Result<(), FileError> {
        self.line.clear();
        write_fill_done(number, end, &mut self.line);
        self.append()?;
        self.sync()
    }

    async fn changes(&mut self, copy: usize, batch: &ChangeBatch) -> Result<(), FileError> {
        self.line.clear();
        for row in 0..batch.num_rows() {
            write_change(&self.copies[copy], batch, row, &mut self.line);
        }
        self.append()
    }

    async fn truncate(&mut self, copy: usize) -> Result<(), FileError> {
        self.line.clear();
        write_truncate(&self.copies[copy], &mut self.line);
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
    use crate::dest::{CopyField, CopyShape};
    use crate::pairing::PairingId;
    use crate::source::StreamNames;

    const PAIRING: PairingId = PairingId::from_bytes([7; 16]);

    fn names() -> StreamNames {
        let name = |name: &str, value: &str| (name.to_string(), value.to_string());
        StreamNames(vec![
            name("system_id", "7381234567890123456"),
            name("database", "app"),
            name("slot", "slip_stream_app"),
        ])
    }

    /// Opens the file for `copies` as a start does, with the state at `standing`, and
    /// gives what `check` found. What `look` and `check` do changes nothing.
    async fn open(file: &mut JsonlFile, standing: Standing, copies: &[CopyShape]) -> Reached {
        let before = fs::read(&file.path).unwrap();
        let found = file.look().await.unwrap();
        assert_eq!(found.is_none(), standing == Standing::New);
        let opening = Opening {
            pairing: PAIRING,
            names: &names(),
            copies,
            standing,
        };
        if let Some(found) = found {
            assert_eq!(found.names, names());
            assert_eq!(found.pairing.unwrap(), PAIRING);
        }
        let reached = file.check(&opening).await.unwrap();
        assert_eq!(fs::read(&file.path).unwrap(), before);
        file.open(&opening).await.unwrap();
        reached
    }

    /// Locks the file at `path` and opens it as `open` does.
    async fn reopen(path: &Path, standing: Standing) -> (JsonlFile, Reached) {
        let mut file = JsonlFile::lock(path).unwrap();
        let reached = open(&mut file, standing, &copies()).await;
        (file, reached)
    }

    /// The fill has ended at 0/200 with flush `flush`, and `saved` is saved.
    fn filled(flush: u64, saved: u64) -> Standing {
        Standing::Filled {
            flush,
            fill_end: Position(0x200),
            saved: Position(saved),
        }
    }

    fn reached(position: Option<u64>, flush: Option<u64>) -> Reached {
        Reached {
            position: position.map(Position),
            flush,
        }
    }

    fn id() -> ColumnSpec {
        ColumnSpec {
            name: "id".to_string(),
            kind: ValueKind::Int64,
            size: None,
            source_type: None,
        }
    }

    /// A copy whose one column is its key.
    fn copy(name: &str) -> CopyShape {
        CopyShape {
            name: name.to_string(),
            columns: vec![CopyField {
                spec: id(),
                own_type: None,
                type_name: "bigint".to_string(),
            }],
            key: vec![0],
        }
    }

    fn copies() -> Vec<CopyShape> {
        vec![copy("orders")]
    }

    /// Upserts of the rows with these ids.
    fn rows(ids: &[i64]) -> ChangeBatch {
        let mut b = ChangeBatchBuilder::new(&[id()], &[0]);
        for id in ids {
            b.push(Op::Upsert, &[ValueRef::Int(*id)]);
        }
        b.finish(&orders())
    }

    /// The line of a row with this id.
    fn upsert(copy: &str, id: i64) -> String {
        format!(
            "{{\"model\":\"{copy}\",\"op\":\"upsert\",\"key\":{{\"id\":{id}}},\"row\":{{\"id\":{id}}}}}\n"
        )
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
        write_header(PAIRING, &names(), &copies(), &mut out);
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
        let (mut file, found) = reopen(&path, Standing::New).await;
        assert_eq!(found, Reached::default());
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
            let (_, found) = reopen(&path, Standing::New).await;
            assert_eq!(found, Reached::default());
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
        let (mut file, _) = reopen(&path, Standing::New).await;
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
        let (mut file, found) = reopen(&path, filled(1, 0x10)).await;
        assert_eq!(found, reached(Some(0x20), None));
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
        let read = || fs::read_to_string(&path).unwrap();
        let both = [copy("orders"), copy("more")];
        let open = async |standing| {
            let mut file = JsonlFile::lock(&path).unwrap();
            let reached = open(&mut file, standing, &both).await;
            (file, reached)
        };
        let marker = |flush: u64| format!("{{\"fill\":\"rows\",\"flush\":{flush}}}\n");

        let (mut file, found) = open(Standing::New).await;
        assert_eq!(found, Reached::default());
        let mut expected = read();
        // Two reads and one flush, which has one marker for them.
        let first = [(0, rows(&[1, 2])), (1, rows(&[2]))];
        file.fill_rows(&first).await.unwrap();
        file.fill_rows(&[(0, rows(&[3]))]).await.unwrap();
        file.fill_flush(1).await.unwrap();
        for (copy, id) in [("orders", 1), ("orders", 2), ("more", 2), ("orders", 3)] {
            expected += &upsert(copy, id);
        }
        expected += &marker(1);
        assert_eq!(read(), expected);
        // The state gets this flush, and not the next ones. One of them is of no rows.
        let at_1 = expected.clone();
        file.fill_rows(&[(0, rows(&[4]))]).await.unwrap();
        file.fill_flush(2).await.unwrap();
        file.fill_flush(3).await.unwrap();
        file.fill_rows(&[(0, rows(&[5]))]).await.unwrap();
        drop(file);
        let written = read();
        assert!(
            written.starts_with(&(at_1 + &upsert("orders", 4) + &marker(2) + &marker(3))),
            "{written}"
        );

        // Their rows go, and the last number stays. So it does when a start dies before it
        // has flushed anything.
        expected += &marker(3);
        for _ in 0..2 {
            let (file, found) = open(Standing::Filling { flush: 1 }).await;
            assert_eq!(found, reached(None, Some(3)));
            assert_eq!(read(), expected);
            drop(file);
        }
        let (mut file, _) = open(Standing::Filling { flush: 1 }).await;
        file.fill_rows(&[(0, rows(&[4]))]).await.unwrap();
        file.fill_flush(4).await.unwrap();
        file.fill_end(5, Position(0x200)).await.unwrap();
        expected += &upsert("orders", 4);
        expected += &marker(4);
        let done = |flush: u64| {
            format!(
                "{{\"fill\":\"done\",\"flush\":{flush},\"end\":\"00000000000000000000000000000200\"}}\n"
            )
        };
        assert_eq!(read(), expected.clone() + &done(5));
        drop(file);

        // The state did not get the fill's end either: it is ended again.
        let (mut file, found) = open(Standing::Filling { flush: 4 }).await;
        assert_eq!(found, reached(None, Some(5)));
        expected += &marker(5);
        assert_eq!(read(), expected);
        file.fill_end(6, Position(0x200)).await.unwrap();
        expected += &done(6);
        drop(file);

        let (mut file, found) = open(filled(6, 0x5)).await;
        assert_eq!(found, reached(None, Some(6)));
        file.changes(1, &rows(&[9])).await.unwrap();
        file.truncate(0).await.unwrap();
        file.commit(Position(0x150), at()).await.unwrap();
        assert_eq!(file.flush().await.unwrap(), Some(Position(0x150)));
        expected += &upsert("more", 9);
        expected += "{\"model\":\"orders\",\"op\":\"truncate\"}\n";
        expected += &String::from_utf8(commit(0x150)).unwrap();
        assert_eq!(read(), expected);
        drop(file);

        // Read back to the fill's end, until a position after it is saved.
        let (file, found) = open(filled(6, 0x5)).await;
        assert_eq!(found, reached(Some(0x150), Some(6)));
        drop(file);
        let (file, found) = open(filled(6, 0x150)).await;
        assert_eq!(found, reached(Some(0x150), None));
        drop(file);
        assert_eq!(read(), expected);
    }

    #[tokio::test]
    async fn starting_over_moves_the_file_aside() {
        let dir = dir();
        let path = dir.path().join("my changes.jsonl");
        // For a new file, and one opened again.
        for standing in [Standing::New, Standing::Filling { flush: 0 }] {
            let (file, _) = reopen(&path, standing).await;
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

        let (mut file, found) = reopen(&path, filled(1, 0x10)).await;
        assert_eq!(found, reached(Some(0x10), None));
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
