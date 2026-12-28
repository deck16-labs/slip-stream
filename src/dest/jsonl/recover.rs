//! Recovering the change file's tail at startup: where the slot's confirmed
//! position sits in the file, and where to cut what a crash left behind.

use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom};

use super::lines::{Header, Line, parse_line};
use crate::position::Position;

/// The backward scan gives up after this many markers above the slot's
/// confirmed position: a matching slot is never that far behind.
pub const MAX_MARKERS_ABOVE_CONFIRMED: usize = 1_000_000;

/// How much the backward scan reads at a time.
const CHUNK: usize = 64 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Recovery {
    /// Where the file ends once its unfinished tail is cut: just past its last
    /// marker kept, or the header's end when it keeps none.
    pub cut: u64,
    /// The last commit or progress marker kept, or `None` when the file keeps
    /// none.
    pub position: Option<Position>,
    pub fill: FillMark,
}

/// How far the markers kept say the fill came.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FillMark {
    /// There is no marker at all.
    None,
    /// The last fill marker is of rows of `table`, and the fill did not end.
    /// `rows_read` counts every table, `rows_before` those filled before this
    /// one.
    Rows {
        table: String,
        after: serde_json::Value,
        rows_read: u64,
        rows_before: u64,
    },
    /// The last fill marker says `table` is filled, after `rows_read` rows of
    /// every table, and the fill did not end. Tables fill in the plan's order,
    /// so the next one is to be filled.
    Table { table: String, rows_read: u64 },
    /// The fill ended at this position.
    Done(Position),
    /// The fill ended, since changes follow it. Where it ended is further
    /// back than the file was read.
    Ended,
}

impl Recovery {
    /// Keeps the file up to `end`, just past `line`, if `line` is a marker.
    fn keep(&mut self, line: Line, end: u64) {
        match line {
            Line::Change => return,
            Line::Commit(position) | Line::Progress(position) => {
                self.position = Some(position);
                if !matches!(self.fill, FillMark::Done(_)) {
                    self.fill = FillMark::Ended;
                }
            }
            Line::FillRows {
                table,
                after,
                rows_read,
            } => {
                // 0 also when this is the first marker read: `recover` then
                // looks further back.
                let rows_before = match &self.fill {
                    FillMark::Table { rows_read, .. } => *rows_read,
                    FillMark::Rows { rows_before, .. } => *rows_before,
                    _ => 0,
                };
                self.fill = FillMark::Rows {
                    table,
                    after,
                    rows_read,
                    rows_before,
                };
            }
            Line::Table { table, rows_read } => {
                self.fill = FillMark::Table { table, rows_read };
            }
            Line::FillDone(position) => self.fill = FillMark::Done(position),
        }
        self.cut = end;
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    /// F4: the slot is past `last`, the file's last marker (or its `slot_start`).
    SlotPastFile { last: Position },
    /// F6: the slot is at a position the file never recorded.
    SlotReplaced,
}

/// Finds where `confirmed`, the slot's position, sits in the file and where to
/// cut it. `len` is the file's length and `header_end` the offset just past
/// the header's `\n`. Reads from `header_end` on, never before.
pub fn recover(
    file: &mut (impl Read + Seek),
    len: u64,
    header_end: u64,
    header: &Header,
    confirmed: Position,
) -> Result<Result<Recovery, Fault>, io::Error> {
    recover_with(
        file,
        len,
        header_end,
        header,
        confirmed,
        MAX_MARKERS_ABOVE_CONFIRMED,
        CHUNK,
    )
}

fn recover_with(
    file: &mut (impl Read + Seek),
    len: u64,
    header_end: u64,
    header: &Header,
    confirmed: Position,
    max_markers: usize,
    chunk: usize,
) -> Result<Result<Recovery, Fault>, io::Error> {
    let mut recovery = Recovery {
        cut: header_end,
        position: None,
        fill: FillMark::None,
    };
    match scan_back(file, len, header_end, confirmed, max_markers, chunk)? {
        Back::Anchor { line, end } => recovery.keep(line, end),
        Back::NoAnchor => {}
        Back::TooMany => return Ok(Err(Fault::SlotReplaced)),
    }
    // During the fill nothing is confirmed, so a slot whose position is in no
    // marker must still be where it was when the file was made.
    let matched = confirmed == recovery.position.unwrap_or(header.slot_start);
    scan_forward(file, len, &mut recovery)?;
    // Only a table after the first has rows before it. Its marker may be
    // further back than the anchor, past the rows of the table being filled.
    if let FillMark::Rows {
        table, rows_before, ..
    } = &mut recovery.fill
        && *rows_before == 0
        && header
            .tables
            .first()
            .is_some_and(|first| first.table != *table)
    {
        *rows_before = last_table_rows(file, header_end, recovery.cut, chunk)?;
    }
    if matched {
        return Ok(Ok(recovery));
    }
    let last = recovery.position.unwrap_or(header.slot_start);
    Ok(Err(if confirmed > last {
        Fault::SlotPastFile { last }
    } else {
        Fault::SlotReplaced
    }))
}

enum Back {
    /// The last marker that is sure to be on disk with everything before it,
    /// and the offset just past its `\n`.
    Anchor {
        line: Line,
        end: u64,
    },
    NoAnchor,
    /// More than the cap of markers above the slot's position.
    TooMany,
}

/// Reads lines backward from `len` to `header_end` until a marker that is sure
/// to be on disk with everything before it:
///
/// - a commit or progress marker at or below `confirmed`, which was confirmed
///   only once it was on disk;
/// - a fill marker with anything after it, since each is made durable before
///   the next byte is written. One at the very end may have reached the disk
///   without the rows before it when the server crashed, so it is left to the
///   forward pass from the marker before it, which reads those rows.
///
/// Lines that are not markers, or do not parse, are passed over. A last line
/// without its `\n` was cut short before it was ever flushed, so it is passed
/// over too, as the forward pass would.
fn scan_back(
    file: &mut (impl Read + Seek),
    len: u64,
    header_end: u64,
    confirmed: Position,
    max_markers: usize,
    chunk: usize,
) -> io::Result<Back> {
    let mut above = 0;
    // What the line ending at `end` settles: the anchor, too many markers
    // above the slot, or nothing yet.
    let mut examine = |line: &[u8], end: u64| {
        let line = parse_line(line.strip_suffix(b"\n")?)?;
        match line {
            Line::Commit(position) | Line::Progress(position) if position > confirmed => {
                above += 1;
                (above > max_markers).then_some(Back::TooMany)
            }
            Line::Commit(_) | Line::Progress(_) => Some(Back::Anchor { line, end }),
            Line::FillRows { .. } | Line::Table { .. } | Line::FillDone(_) => {
                (end < len).then_some(Back::Anchor { line, end })
            }
            Line::Change => None,
        }
    };
    let found = lines_back(file, header_end, len, chunk, &mut examine)?;
    Ok(found.unwrap_or(Back::NoAnchor))
}

/// The rows every table had read when the last `table` marker before `end` was
/// written, or 0 when there is none. Everything before `end` is on disk.
fn last_table_rows(
    file: &mut (impl Read + Seek),
    header_end: u64,
    end: u64,
    chunk: usize,
) -> io::Result<u64> {
    let rows = lines_back(file, header_end, end, chunk, &mut |line, _| {
        // told by how it starts, which spares parsing the rows
        if !line.starts_with(br#"{"fill":"table""#) {
            return None;
        }
        match parse_line(line.strip_suffix(b"\n")?)? {
            Line::Table { rows_read, .. } => Some(rows_read),
            _ => None,
        }
    })?;
    Ok(rows.unwrap_or(0))
}

/// Gives `examine` each line between `header_end` and `len`, the last first,
/// with the offset just past it, until it finds something. Reads `chunk` bytes
/// at a time.
fn lines_back<T>(
    file: &mut (impl Read + Seek),
    header_end: u64,
    len: u64,
    chunk: usize,
    examine: &mut impl FnMut(&[u8], u64) -> Option<T>,
) -> io::Result<Option<T>> {
    let mut buf = vec![0; chunk];
    // Bytes from `read_from` on have been read; the line being put together
    // ends at `line_end`, and its bytes read so far are in `later`, the last
    // piece of the file first.
    let mut read_from = len;
    let mut line_end = len;
    let mut later: Vec<Vec<u8>> = Vec::new();
    let mut joined = Vec::new();
    while read_from > header_end {
        let start = read_from.saturating_sub(chunk as u64).max(header_end);
        let size = (read_from - start) as usize;
        file.seek(SeekFrom::Start(start))?;
        file.read_exact(&mut buf[..size])?;
        let data = &buf[..size];
        // `data[..unassigned]` is not yet part of a line; `data[..unsearched]`
        // has not been searched for a `\n`.
        let mut unassigned = data.len();
        let mut unsearched = data.len();
        while let Some(newline) = data[..unsearched].iter().rposition(|&b| b == b'\n') {
            let line_start = start + newline as u64 + 1;
            if line_start < line_end {
                let line = join(&data[newline + 1..unassigned], &mut later, &mut joined);
                if let Some(found) = examine(line, line_end) {
                    return Ok(Some(found));
                }
            }
            // The `\n` ends the line before.
            line_end = line_start;
            unassigned = newline + 1;
            unsearched = newline;
        }
        if unassigned > 0 {
            later.push(data[..unassigned].to_vec());
        }
        read_from = start;
    }
    if header_end < line_end
        && let Some(found) = examine(join(&[], &mut later, &mut joined), line_end)
    {
        return Ok(Some(found));
    }
    Ok(None)
}

/// `first` followed by the pieces in `later`, which hold the file's bytes last
/// first. Empties `later`.
fn join<'a>(first: &'a [u8], later: &mut Vec<Vec<u8>>, joined: &'a mut Vec<u8>) -> &'a [u8] {
    if later.is_empty() {
        return first;
    }
    joined.clear();
    joined.extend_from_slice(first);
    for piece in later.drain(..).rev() {
        joined.extend_from_slice(&piece);
    }
    joined
}

/// Keeps each marker among the lines after what `recovery` keeps already,
/// stopping at the first line that is not complete or does not parse.
fn scan_forward(
    file: &mut (impl Read + Seek),
    len: u64,
    recovery: &mut Recovery,
) -> io::Result<()> {
    let start = recovery.cut;
    file.seek(SeekFrom::Start(start))?;
    let mut lines = BufReader::with_capacity(CHUNK, (&mut *file).take(len - start));
    let mut line = Vec::new();
    let mut end = start;
    loop {
        line.clear();
        let n = lines.read_until(b'\n', &mut line)?;
        let Some(line) = line.strip_suffix(b"\n").and_then(parse_line) else {
            return Ok(());
        };
        end += n as u64;
        recovery.keep(line, end);
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;
    use std::time::{Duration, UNIX_EPOCH};

    use serde_json::json;

    use super::*;
    use crate::change::{ChangeBatch, ChangeBatchBuilder, ColumnSpec, Op, ValueKind, ValueRef};
    use crate::config::TableName;
    use crate::dest::jsonl::lines::{
        parse_header, write_change, write_commit, write_fill_done, write_fill_rows,
        write_fill_table, write_header, write_progress, write_truncate,
    };
    use crate::model::plan_over;
    use crate::source::{StreamIdentity, TableShape};

    fn batch(value: &str) -> ChangeBatch {
        let cols = [
            ColumnSpec {
                name: "id".to_string(),
                kind: ValueKind::Int64,
                source_type: None,
            },
            ColumnSpec {
                name: "note".to_string(),
                kind: ValueKind::Text,
                source_type: None,
            },
        ];
        let mut b = ChangeBatchBuilder::new(&cols, &[0]);
        b.push(Op::Upsert, &[ValueRef::Int(42), ValueRef::Text(value)]);
        b.finish(&TableName::parse("public.orders").unwrap())
    }

    /// A change file in memory, built line by line with the file's own writers.
    struct File {
        bytes: Vec<u8>,
        header: Header,
        header_end: u64,
    }

    fn file(slot_start: u64) -> File {
        let identity = StreamIdentity {
            names: vec![
                ("system_id", "7381234567890123456".to_string()),
                ("table", "public.orders".to_string()),
            ],
            timeline: 1,
            confirmed: Position(slot_start),
            head: Position(slot_start),
        };
        let mut bytes = Vec::new();
        let shape = |name: &str| TableShape {
            table: TableName::parse(name).unwrap(),
            columns: vec![ColumnSpec {
                name: "id".to_string(),
                kind: ValueKind::Int64,
                source_type: None,
            }],
            key: vec![0],
        };
        // filled in this order
        let plan = plan_over(
            vec![shape("a"), shape("b")],
            &[("a", "select id from a"), ("b", "select id from b")],
        );
        write_header(&identity, &plan, &mut bytes);
        let header = parse_header(&bytes[..bytes.len() - 1]).unwrap();
        let header_end = bytes.len() as u64;
        File {
            bytes,
            header,
            header_end,
        }
    }

    impl File {
        fn commit(&mut self, end: u64) -> &mut Self {
            let at = UNIX_EPOCH + Duration::from_micros(1_796_824_991_204_517);
            write_commit(Position(end), at, &mut self.bytes);
            self
        }

        fn progress(&mut self, position: u64) -> &mut Self {
            write_progress(Position(position), &mut self.bytes);
            self
        }

        /// The marker of a fill of the first table that has copied the rows
        /// up to `id`, as many.
        fn fill_rows(&mut self, id: u64) -> &mut Self {
            write_fill_rows("public.a", &json!({"id": id}), id, &mut self.bytes);
            self
        }

        /// The same in the second table, `total` rows into the fill.
        fn fill_rows_of_b(&mut self, id: u64, total: u64) -> &mut Self {
            write_fill_rows("public.b", &json!({"id": id}), total, &mut self.bytes);
            self
        }

        fn fill_table(&mut self, table: &str, total: u64) -> &mut Self {
            write_fill_table(table, total, &mut self.bytes);
            self
        }

        fn fill_done(&mut self, end: u64) -> &mut Self {
            write_fill_done(Position(end), &mut self.bytes);
            self
        }

        fn change(&mut self) -> &mut Self {
            write_change("orders", &batch("129.50"), 0, &mut self.bytes);
            self
        }

        fn raw(&mut self, bytes: &[u8]) -> &mut Self {
            self.bytes.extend_from_slice(bytes);
            self
        }

        fn len(&self) -> u64 {
            self.bytes.len() as u64
        }

        fn recover(&self, confirmed: u64) -> Result<Recovery, Fault> {
            let mut cursor = Cursor::new(self.bytes.as_slice());
            recover(
                &mut cursor,
                self.len(),
                self.header_end,
                &self.header,
                Position(confirmed),
            )
            .unwrap()
        }

        fn recover_with(
            &self,
            confirmed: u64,
            max_markers: usize,
            chunk: usize,
        ) -> Result<Recovery, Fault> {
            let mut cursor = Cursor::new(self.bytes.as_slice());
            recover_with(
                &mut cursor,
                self.len(),
                self.header_end,
                &self.header,
                Position(confirmed),
                max_markers,
                chunk,
            )
            .unwrap()
        }
    }

    fn kept(cut: u64, position: u64) -> Result<Recovery, Fault> {
        Ok(Recovery {
            cut,
            position: Some(Position(position)),
            fill: FillMark::Ended,
        })
    }

    /// A file kept up to a fill marker, or only its header.
    fn filling(cut: u64, fill: FillMark) -> Result<Recovery, Fault> {
        Ok(Recovery {
            cut,
            position: None,
            fill,
        })
    }

    /// What `File::fill_rows(id)` says.
    fn rows(id: u64) -> FillMark {
        FillMark::Rows {
            table: "public.a".into(),
            after: json!({"id": id}),
            rows_read: id,
            rows_before: 0,
        }
    }

    /// What `File::fill_rows_of_b(id, total)` says after `rows_before` rows.
    fn rows_of_b(id: u64, total: u64, rows_before: u64) -> FillMark {
        FillMark::Rows {
            table: "public.b".into(),
            after: json!({"id": id}),
            rows_read: total,
            rows_before,
        }
    }

    fn table_done(table: &str, rows_read: u64) -> FillMark {
        FillMark::Table {
            table: table.into(),
            rows_read,
        }
    }

    #[test]
    fn a_clean_file_whose_last_marker_is_confirmed_resumes_there() {
        let mut f = file(0x5);
        f.change().commit(0x10).change().commit(0x20).progress(0x30);
        assert_eq!(f.recover(0x30), kept(f.len(), 0x30));
    }

    #[test]
    fn a_file_ahead_of_the_slot_resumes_at_its_last_marker() {
        let mut f = file(0x5);
        f.change()
            .commit(0x10)
            .change()
            .commit(0x20)
            .change()
            .commit(0x30);
        assert_eq!(f.recover(0x20), kept(f.len(), 0x30));
    }

    #[test]
    fn a_partial_transaction_and_a_partial_line_are_cut() {
        let mut f = file(0x5);
        f.commit(0x10).change().commit(0x20).change().commit(0x30);
        let cut = f.len();
        f.change().change().raw(b"{\"tab");
        // The slot at the last marker, and behind it.
        assert_eq!(f.recover(0x30), kept(cut, 0x30));
        assert_eq!(f.recover(0x20), kept(cut, 0x30));
    }

    #[test]
    fn damage_after_the_last_flush_is_cut_back_to_a_marker() {
        let mut f = file(0x5);
        f.commit(0x10).change().commit(0x20).change().commit(0x30);
        let cut = f.len();
        f.change().raw(b"\0\0\0\n").commit(0x40);
        assert_eq!(f.recover(0x30), kept(cut, 0x30));
        // The marker after the damage is above the slot, so it does not anchor
        // the scan, and the forward pass stops at the damage.
        assert_eq!(f.recover(0x20), kept(cut, 0x30));
    }

    #[test]
    fn a_long_partial_transaction_is_cut_without_a_byte_cap() {
        let mut f = file(0x5);
        f.change().commit(0x10);
        let cut = f.len();
        // The cheapest change line to parse, 200,000 times: about 8 MB, far
        // past the 64 KiB chunks the backward scan reads.
        let mut line = Vec::new();
        write_truncate("t", &mut line);
        f.bytes.reserve(line.len() * 200_000);
        for _ in 0..200_000 {
            f.raw(&line);
        }
        assert_eq!(f.recover(0x10), kept(cut, 0x10));
    }

    #[test]
    fn a_never_confirmed_slot_matches_slot_start() {
        let mut f = file(0x5);
        f.change().commit(0x10).change().commit(0x20);
        let cut = f.len();
        f.change();
        assert_eq!(f.recover(0x5), kept(cut, 0x20));
    }

    #[test]
    fn a_header_only_file_resumes_with_no_position() {
        let f = file(0x5);
        let none = filling(f.header_end, FillMark::None);
        assert_eq!(f.recover(0x5), none);
        // A transaction cut short before its first marker is cut back to the header.
        let mut f = file(0x5);
        f.change().change().raw(b"{\"model\":\"ord");
        assert_eq!(f.recover(0x5), none);
    }

    #[test]
    fn a_slot_past_the_last_marker_is_f4() {
        let mut f = file(0x5);
        f.commit(0x10)
            .change()
            .commit(0x20)
            .change()
            .commit(0x30)
            .change();
        assert_eq!(
            f.recover(0x40),
            Err(Fault::SlotPastFile {
                last: Position(0x30)
            })
        );
    }

    #[test]
    fn a_slot_past_slot_start_with_no_markers_is_f4() {
        let past = Err(Fault::SlotPastFile {
            last: Position(0x5),
        });
        let mut f = file(0x5);
        assert_eq!(f.recover(0x10), past);
        f.change().change();
        assert_eq!(f.recover(0x10), past);
    }

    #[test]
    fn a_slot_between_markers_is_f6() {
        let mut f = file(0x5);
        f.change().commit(0x10).change().commit(0x30);
        assert_eq!(f.recover(0x20), Err(Fault::SlotReplaced));
    }

    #[test]
    fn a_slot_below_slot_start_is_f6() {
        let f = file(0x10);
        assert_eq!(f.recover(0x5), Err(Fault::SlotReplaced));
        let mut f = file(0x10);
        f.change().commit(0x20).change().commit(0x30);
        assert_eq!(f.recover(0x5), Err(Fault::SlotReplaced));
    }

    #[test]
    fn too_many_markers_above_the_slot_is_f6() {
        let mut f = file(0x5);
        f.commit(0x10).commit(0x20).commit(0x30).progress(0x40);
        // Three markers above 0/10 are within a cap of three; four above 0/5 are not.
        assert_eq!(f.recover_with(0x10, 3, CHUNK), kept(f.len(), 0x40));
        assert_eq!(f.recover_with(0x5, 3, CHUNK), Err(Fault::SlotReplaced));
        assert_eq!(f.recover_with(0x5, 4, CHUNK), kept(f.len(), 0x40));
        assert_eq!(MAX_MARKERS_ABOVE_CONFIRMED, 1_000_000);
    }

    #[test]
    fn lines_across_chunk_boundaries_are_read_whole() {
        let mut f = file(0x5);
        f.change().commit(0x10).change().progress(0x20).commit(0x30);
        let cut = f.len();
        f.change()
            .raw(b"\n\0\n")
            .commit(0x40)
            .raw(b"{\"commit\":\"0/50\"");
        for chunk in [1, 2, 3, 5, 8, 13, 64, 100, 1000, CHUNK] {
            assert_eq!(f.recover_with(0x10, 10, chunk), kept(cut, 0x30), "{chunk}");
            assert_eq!(f.recover_with(0x30, 10, chunk), kept(cut, 0x30), "{chunk}");
            assert_eq!(f.recover_with(0x5, 10, chunk), kept(cut, 0x30), "{chunk}");
            assert_eq!(
                f.recover_with(0x25, 10, chunk),
                Err(Fault::SlotReplaced),
                "{chunk}"
            );
            // 0/40 anchors the scan, and nothing after it is complete.
            assert_eq!(
                f.recover_with(0x50, 10, chunk),
                Err(Fault::SlotPastFile {
                    last: Position(0x40)
                }),
                "{chunk}"
            );
        }
    }

    #[test]
    fn lines_longer_than_a_chunk_are_read_whole() {
        let long = "x".repeat(3 * CHUNK / 2);
        let mut long_line = Vec::new();
        write_change("orders", &batch(&long), 0, &mut long_line);
        let mut f = file(0x5);
        f.raw(&long_line).commit(0x10).raw(&long_line).commit(0x20);
        let cut = f.len();
        f.raw(&long_line).raw(&long_line[..long_line.len() - 1]);
        assert_eq!(f.recover(0x10), kept(cut, 0x20));
        assert_eq!(f.recover(0x20), kept(cut, 0x20));
        assert_eq!(f.recover(0x5), kept(cut, 0x20));
        assert_eq!(f.recover(0x15), Err(Fault::SlotReplaced));
    }

    #[test]
    fn a_marker_cut_short_before_its_newline_is_not_kept() {
        let mut f = file(0x5);
        f.change().commit(0x10);
        let cut = f.len();
        f.change().commit(0x20);
        f.bytes.pop();
        assert_eq!(f.recover(0x10), kept(cut, 0x10));
        // The marker without its `\n` was never flushed, so a slot at it does
        // not match the file.
        assert_eq!(
            f.recover(0x20),
            Err(Fault::SlotPastFile {
                last: Position(0x10)
            })
        );
    }
    #[test]
    fn a_fill_cut_short_goes_back_to_its_last_fill_marker() {
        let mut f = file(0x5);
        f.change().fill_rows(1).change().fill_rows(2);
        let cut = f.len();
        // cleanly, as after a stop
        assert_eq!(f.recover(0x5), filling(cut, rows(2)));
        f.change().change();
        assert_eq!(f.recover(0x5), filling(cut, rows(2)));
        f.raw(b"{\"model\":\"ord");
        assert_eq!(f.recover(0x5), filling(cut, rows(2)));
        for chunk in [1, 2, 3, 5, 8, 13, 64, 100, 1000] {
            assert_eq!(f.recover_with(0x5, 0, chunk), filling(cut, rows(2)));
        }
        // the marker itself cut short
        let mut f = file(0x5);
        f.change().fill_rows(1);
        let cut = f.len();
        f.change().fill_rows(2);
        f.bytes.pop();
        assert_eq!(f.recover(0x5), filling(cut, rows(1)));
    }

    #[test]
    fn a_finished_table_is_a_cut_point() {
        let mut f = file(0x5);
        f.change().fill_rows(1).change().fill_table("public.a", 2);
        let cut = f.len();
        let done = filling(cut, table_done("public.a", 2));
        assert_eq!(f.recover(0x5), done);
        f.change().change().raw(b"{\"model\":\"ord");
        assert_eq!(f.recover(0x5), done);
        for chunk in [1, 7, 64, 1000, CHUNK] {
            assert_eq!(f.recover_with(0x5, 0, chunk), done, "{chunk}");
        }

        // cut short, or on disk without the rows before it, it is not one
        let mut f = file(0x5);
        f.change().fill_rows(1);
        let cut = f.len();
        f.change().fill_table("public.a", 2);
        f.bytes.pop();
        assert_eq!(f.recover(0x5), filling(cut, rows(1)));
        let mut f = file(0x5);
        f.change().fill_rows(1);
        let cut = f.len();
        f.raw(b"\0\0\0\n").fill_table("public.a", 2);
        assert_eq!(f.recover(0x5), filling(cut, rows(1)));

        // an empty table has nothing else
        let mut f = file(0x5);
        f.fill_table("public.a", 0).fill_table("public.b", 0);
        assert_eq!(f.recover(0x5), filling(f.len(), table_done("public.b", 0)));
    }

    #[test]
    fn a_cut_in_the_second_table_goes_back_to_the_firsts_marker() {
        let mut f = file(0x5);
        f.change().fill_rows(1).change().fill_table("public.a", 2);
        let cut = f.len();
        f.change().change();
        assert_eq!(f.recover(0x5), filling(cut, table_done("public.a", 2)));
    }

    /// The rows of the tables before are told by the last table's marker,
    /// which may be far back.
    #[test]
    fn a_fill_in_the_second_table_counts_from_the_firsts_marker() {
        let mut f = file(0x5);
        f.change().fill_rows(1).change().fill_table("public.a", 2);
        f.change().fill_rows_of_b(7, 3);
        // the marker at the end, found going forward
        assert_eq!(f.recover(0x5), filling(f.len(), rows_of_b(7, 3, 2)));
        f.change().change().fill_rows_of_b(8, 5);
        let cut = f.len();
        f.change();
        // the anchor is past the table's marker
        for chunk in [1, 2, 3, 13, 64, 100, 1000, CHUNK] {
            let found = f.recover_with(0x5, 0, chunk);
            assert_eq!(found, filling(cut, rows_of_b(8, 5, 2)), "{chunk}");
        }
    }

    #[test]
    fn a_fill_with_no_marker_yet_goes_back_to_the_header() {
        let mut f = file(0x5);
        f.change().change();
        assert_eq!(f.recover(0x5), filling(f.header_end, FillMark::None));
    }

    /// A crash of the server can keep a marker's page and lose the page with
    /// the rows before it.
    #[test]
    fn a_fill_marker_on_disk_without_its_rows_is_not_trusted() {
        for lost in [&b"\0\0\0\n"[..], b"\0\0\0"] {
            let mut f = file(0x5);
            f.raw(lost).fill_rows(1);
            assert_eq!(f.recover(0x5), filling(f.header_end, FillMark::None));

            let mut f = file(0x5);
            f.change().fill_rows(1);
            let cut = f.len();
            f.raw(lost).fill_rows(2);
            assert_eq!(f.recover(0x5), filling(cut, rows(1)));

            // the same for the fill's end
            let mut f = file(0x5);
            f.change().fill_rows(1);
            let cut = f.len();
            f.raw(lost).fill_done(0x100);
            assert_eq!(f.recover(0x5), filling(cut, rows(1)));
        }
    }

    #[test]
    fn a_finished_fill_keeps_its_end_and_what_streamed_after_it() {
        // Nothing streamed yet; an empty table's file has nothing else.
        let mut f = file(0x5);
        f.fill_done(0x100);
        let done = FillMark::Done(Position(0x100));
        assert_eq!(f.recover(0x5), filling(f.len(), done.clone()));

        let mut f = file(0x5);
        f.change().fill_rows(1).fill_done(0x100);
        assert_eq!(f.recover(0x5), filling(f.len(), done.clone()));
        let end = f.len();
        f.change();
        assert_eq!(f.recover(0x5), filling(end, done.clone()));
        f.commit(0x80);
        let cut = f.len();
        let streamed = Ok(Recovery {
            cut,
            position: Some(Position(0x80)),
            fill: done,
        });
        assert_eq!(f.recover(0x5), streamed);
        f.change();
        assert_eq!(f.recover(0x5), streamed);
    }

    #[test]
    fn a_position_marker_at_or_below_the_slot_means_the_fill_ended() {
        let mut f = file(0x5);
        f.change()
            .fill_rows(1)
            .fill_done(0x100)
            .change()
            .commit(0x80)
            .change()
            .commit(0x180);
        assert_eq!(f.recover(0x80), kept(f.len(), 0x180));
        assert_eq!(f.recover(0x180), kept(f.len(), 0x180));
    }

    #[test]
    fn a_slot_that_moved_during_the_fill_is_f4_or_f6() {
        let past = Err(Fault::SlotPastFile {
            last: Position(0x5),
        });
        let mut f = file(0x5);
        f.change().fill_rows(1).change();
        assert_eq!(f.recover(0x10), past);
        assert_eq!(f.recover(0x4), Err(Fault::SlotReplaced));
        f.fill_rows(2).fill_done(0x100);
        assert_eq!(f.recover(0x10), past);
        // between the slot's start and the first marker
        f.change().commit(0x180);
        assert_eq!(f.recover(0x10), Err(Fault::SlotReplaced));
    }

    /// Counts how far back a file is read.
    struct Reads<'a> {
        file: Cursor<&'a [u8]>,
        lowest: u64,
    }

    impl Read for Reads<'_> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.lowest = self.lowest.min(self.file.position());
            self.file.read(buf)
        }
    }

    impl Seek for Reads<'_> {
        fn seek(&mut self, to: SeekFrom) -> io::Result<u64> {
            self.file.seek(to)
        }
    }

    #[test]
    fn the_backward_scan_stops_at_the_last_fill_marker() {
        let mut f = file(0x5);
        for _ in 0..3000 {
            f.change();
        }
        f.fill_done(0x100);
        for end in 0..100 {
            f.commit(0x200 + end);
        }
        assert!(f.len() > 3 * CHUNK as u64);
        let mut reads = Reads {
            file: Cursor::new(f.bytes.as_slice()),
            lowest: f.len(),
        };
        let recovered = recover(&mut reads, f.len(), f.header_end, &f.header, Position(0x5));
        assert_eq!(
            recovered.unwrap(),
            Ok(Recovery {
                cut: f.len(),
                position: Some(Position(0x263)),
                fill: FillMark::Done(Position(0x100)),
            })
        );
        assert_eq!(reads.lowest, f.len() - CHUNK as u64);
    }
}
