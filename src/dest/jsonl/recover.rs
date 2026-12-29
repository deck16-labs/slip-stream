//! Recovering the change file's tail at startup: how far the file is, and where to cut
//! what the state does not have of the fill, or what a crash left behind.

use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom};

use super::lines::{Line, parse_line};
use crate::dest::Standing;
use crate::position::Position;

/// How much the backward scan reads at a time.
const CHUNK: usize = 64 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Recovery {
    /// Where the file ends once its tail is cut: just past the last marker kept, or the
    /// header's end when it keeps none.
    pub cut: u64,
    /// The last commit or progress marker kept, or `None` when the file keeps none.
    pub position: Option<Position>,
    /// The number of the last flush of the fill, 0 before the first. It can be one after
    /// the state's, whose rows are cut: its number is used all the same. `None` when the
    /// file was not read back to it: a position that is saved comes after the whole fill.
    pub flush: Option<u64>,
}

/// Finds how far the file is and where to cut it. `len` is the file's length, and
/// `header_end` the offset just past the header's `\n`. Reads from `header_end` on, never
/// before.
///
/// During the fill the file ends at the marker of the state's flush, or at the header for
/// 0: what follows is copied again. After it, the file ends at its last whole marker. A
/// file that has less than the state is no error: what it has reached says so.
pub fn recover(
    file: &mut (impl Read + Seek),
    len: u64,
    header_end: u64,
    standing: Standing,
) -> io::Result<Recovery> {
    recover_with(file, len, header_end, standing, CHUNK)
}

fn recover_with(
    file: &mut (impl Read + Seek),
    len: u64,
    header_end: u64,
    standing: Standing,
    chunk: usize,
) -> io::Result<Recovery> {
    let mut recovery = scan_back(file, len, header_end, standing, chunk)?;
    if let Standing::Filled { .. } = standing {
        scan_forward(file, len, &mut recovery)?;
    }
    Ok(recovery)
}

/// Reads lines backward from `len` to `header_end`, `chunk` bytes at a time, until a
/// marker that the state has too, and gives the file up to there. The state only has what
/// the file had on disk before, with everything that comes before it:
///
/// - During the fill, the marker of the state's flush, or for 0 the header. A lower number
///   means that the file has lost that one.
/// - After it, a commit or progress marker at or below the saved position, or else the
///   last marker of the fill.
///
/// Lines that are not markers, or do not parse, are passed over. A last line
/// without its `\n` was cut short before it was ever flushed, so it is passed
/// over too, as the forward pass would.
fn scan_back(
    file: &mut (impl Read + Seek),
    len: u64,
    header_end: u64,
    standing: Standing,
    chunk: usize,
) -> io::Result<Recovery> {
    // The highest number of a flush after the state's.
    let mut highest = 0;
    // The last flush of a file that is kept up to flush `number`. A file that has lost the
    // state's flush has only that one, whatever comes after it.
    let last_flush = |number: u64, highest: u64| match standing {
        Standing::Filling { flush } if number == flush => number.max(highest),
        _ => number,
    };
    // The file up to the line that ends at `cut`, if that is the marker.
    let mut examine = |line: &[u8], cut: u64| {
        let line = parse_line(line.strip_suffix(b"\n")?)?;
        let (position, flush) = match (standing, line) {
            (Standing::Filling { flush }, Line::Fill(number)) if number > flush => {
                highest = highest.max(number);
                return None;
            }
            (Standing::Filling { .. } | Standing::Filled { .. }, Line::Fill(number)) => {
                (None, Some(last_flush(number, highest)))
            }
            (Standing::Filled { saved, .. }, Line::Commit(position) | Line::Progress(position))
                if position <= saved =>
            {
                (Some(position), None)
            }
            _ => return None,
        };
        Some(Recovery {
            cut,
            position,
            flush,
        })
    };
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
                    return Ok(found);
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
        return Ok(found);
    }
    Ok(Recovery {
        cut: header_end,
        position: None,
        flush: Some(last_flush(0, highest)),
    })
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

/// Keeps each marker among the lines after what `recovery` keeps already, which are the
/// stream's, stopping at the first line that is not complete or does not parse.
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
        if let Line::Commit(position) | Line::Progress(position) = line {
            recovery.position = Some(position);
            recovery.cut = end;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;
    use std::time::{Duration, UNIX_EPOCH};

    use super::*;
    use crate::change::{ChangeBatch, ChangeBatchBuilder, ColumnSpec, Op, ValueKind, ValueRef};
    use crate::config::TableName;
    use crate::dest::jsonl::lines::{
        write_change, write_commit, write_fill_done, write_fill_rows, write_header, write_progress,
        write_truncate,
    };
    use crate::pairing::PairingId;
    use crate::source::StreamNames;

    fn batch(value: &str) -> ChangeBatch {
        let cols = [
            ColumnSpec {
                name: "id".to_string(),
                kind: ValueKind::Int64,
                size: None,
                source_type: None,
            },
            ColumnSpec {
                name: "note".to_string(),
                kind: ValueKind::Text,
                size: None,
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
        header_end: u64,
    }

    fn file() -> File {
        let names = StreamNames(vec![("slot".to_string(), "slip_stream_app".to_string())]);
        let mut bytes = Vec::new();
        write_header(PairingId::from_bytes([7; 16]), &names, &[], &mut bytes);
        let header_end = bytes.len() as u64;
        File { bytes, header_end }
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

        fn fill_rows(&mut self, number: u64) -> &mut Self {
            write_fill_rows(number, &mut self.bytes);
            self
        }

        fn fill_done(&mut self, number: u64) -> &mut Self {
            write_fill_done(number, Position(FILL_END), &mut self.bytes);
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

        /// With the fill ended, and this position saved.
        fn recover(&self, saved: u64) -> Recovery {
            self.recover_with(filled(saved), CHUNK)
        }

        /// With the state at this flush of the fill.
        fn recover_fill(&self, flush: u64) -> Recovery {
            self.recover_with(Standing::Filling { flush }, CHUNK)
        }

        fn recover_with(&self, standing: Standing, chunk: usize) -> Recovery {
            let mut cursor = Cursor::new(self.bytes.as_slice());
            recover_with(&mut cursor, self.len(), self.header_end, standing, chunk).unwrap()
        }
    }

    const FILL_END: u64 = 0x100;

    fn filled(saved: u64) -> Standing {
        Standing::Filled {
            flush: 2,
            fill_end: Position(FILL_END),
            saved: Position(saved),
        }
    }

    /// A file kept up to a marker of the stream, by one that is saved.
    fn kept(cut: u64, position: u64) -> Recovery {
        Recovery {
            cut,
            position: Some(Position(position)),
            flush: None,
        }
    }

    /// A file kept up to `cut` in the fill, whose last flush had this number, 0 for none.
    fn filling(cut: u64, flush: u64) -> Recovery {
        Recovery {
            cut,
            position: None,
            flush: Some(flush),
        }
    }

    #[test]
    fn a_clean_file_whose_last_marker_is_saved_is_kept_whole() {
        let mut f = file();
        f.change().commit(0x10).change().commit(0x20).progress(0x30);
        assert_eq!(f.recover(0x30), kept(f.len(), 0x30));
    }

    #[test]
    fn markers_after_the_saved_position_are_kept() {
        let mut f = file();
        f.change()
            .fill_done(2)
            .change()
            .commit(0x10)
            .change()
            .commit(0x20)
            .change()
            .commit(0x30);
        assert_eq!(f.recover(0x20), kept(f.len(), 0x30));
        // Between two of them.
        assert_eq!(f.recover(0x25), kept(f.len(), 0x30));
        // Before all, it is read back to the fill, and has all of that too.
        let from_the_fill = Recovery {
            flush: Some(2),
            ..kept(f.len(), 0x30)
        };
        assert_eq!(f.recover(0x5), from_the_fill);
    }

    #[test]
    fn a_file_that_ends_before_the_saved_position_says_where() {
        let mut f = file();
        f.commit(0x10).change().commit(0x20);
        let cut = f.len();
        f.change();
        assert_eq!(f.recover(0x40), kept(cut, 0x20));
        // Without a marker of the stream it has no position.
        let mut f = file();
        f.change().fill_rows(1).fill_done(2);
        let done = filling(f.len(), 2);
        f.change();
        assert_eq!(f.recover(0x40), done);
    }

    #[test]
    fn a_file_without_the_fills_end_says_so() {
        // The state has flush 2, which ended the fill.
        let mut f = file();
        assert_eq!(f.recover(0x5), filling(f.header_end, 0));
        f.change();
        assert_eq!(f.recover(0x5), filling(f.header_end, 0));
        f.fill_rows(1);
        let cut = f.len();
        assert_eq!(f.recover(0x5), filling(cut, 1));
        f.change();
        assert_eq!(f.recover(0x5), filling(cut, 1));
    }

    #[test]
    fn a_partial_transaction_and_a_partial_line_are_cut() {
        let mut f = file();
        f.commit(0x10).change().commit(0x20).change().commit(0x30);
        let cut = f.len();
        f.change().change().raw(b"{\"tab");
        // The saved position at the last marker, and behind it.
        assert_eq!(f.recover(0x30), kept(cut, 0x30));
        assert_eq!(f.recover(0x20), kept(cut, 0x30));
    }

    #[test]
    fn damage_after_the_last_flush_is_cut_back_to_a_marker() {
        let mut f = file();
        f.commit(0x10).change().commit(0x20).change().commit(0x30);
        let cut = f.len();
        f.change().raw(b"\0\0\0\n").commit(0x40);
        assert_eq!(f.recover(0x30), kept(cut, 0x30));
        // The marker after the damage is past the saved position, so it does not
        // anchor the scan, and the forward pass stops at the damage.
        assert_eq!(f.recover(0x20), kept(cut, 0x30));
    }

    #[test]
    fn a_long_partial_transaction_is_cut_without_a_byte_cap() {
        let mut f = file();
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
    fn lines_across_chunk_boundaries_are_read_whole() {
        let mut f = file();
        f.change().commit(0x10).change().progress(0x20).commit(0x30);
        let cut = f.len();
        f.change().raw(b"\n\0\n").commit(0x40);
        let past_damage = f.len();
        f.raw(b"{\"commit\":\"00000000000000000000000000000050\"");
        // 0/40 is after damage: that it was on disk with everything before it, only the
        // saved position can say.
        for chunk in [1, 2, 3, 5, 8, 13, 64, 100, 1000, CHUNK] {
            for saved in [0x10, 0x25, 0x30] {
                let recovered = f.recover_with(filled(saved), chunk);
                assert_eq!(recovered, kept(cut, 0x30), "{chunk}");
            }
            let kept = kept(past_damage, 0x40);
            assert_eq!(f.recover_with(filled(0x50), chunk), kept, "{chunk}");
        }
    }

    #[test]
    fn lines_longer_than_a_chunk_are_read_whole() {
        let long = "x".repeat(3 * CHUNK / 2);
        let mut long_line = Vec::new();
        write_change("orders", &batch(&long), 0, &mut long_line);
        let mut f = file();
        f.raw(&long_line).commit(0x10).raw(&long_line).commit(0x20);
        let cut = f.len();
        f.raw(&long_line).raw(&long_line[..long_line.len() - 1]);
        assert_eq!(f.recover(0x10), kept(cut, 0x20));
        assert_eq!(f.recover(0x20), kept(cut, 0x20));
        assert_eq!(f.recover(0x15), kept(cut, 0x20));
    }

    #[test]
    fn a_marker_cut_short_before_its_newline_is_not_kept() {
        let mut f = file();
        f.change().commit(0x10);
        let cut = f.len();
        f.change().commit(0x20);
        f.bytes.pop();
        assert_eq!(f.recover(0x10), kept(cut, 0x10));
        // Without its `\n` it was never flushed, so it is not one that was saved.
        assert_eq!(f.recover(0x20), kept(cut, 0x10));
    }

    /// The state has less than the file: a run died before it could save its last flush.
    #[test]
    fn a_fill_is_cut_back_to_the_states_marker() {
        let mut f = file();
        let mut ends = vec![f.header_end];
        for number in 1..=4 {
            f.change().change().fill_rows(number);
            ends.push(f.len());
        }
        // cleanly, as after a stop, and in the middle of a flush
        for tail in [&b""[..], b"{\"model\":\"ord"] {
            f.raw(tail);
            for (flush, &end) in (0..).zip(&ends) {
                // flush 4 is the last one all the same, and its number is used
                assert_eq!(f.recover_fill(flush), filling(end, 4));
            }
            if tail.is_empty() {
                f.change();
            }
        }
        for chunk in [1, 2, 3, 5, 8, 13, 64, 100, 1000] {
            let recovered = f.recover_with(Standing::Filling { flush: 2 }, chunk);
            assert_eq!(recovered, filling(ends[2], 4), "{chunk}");
        }
        // One that was cut short was never flushed.
        f.fill_rows(5);
        f.bytes.pop();
        assert_eq!(f.recover_fill(2), filling(ends[2], 4));

        // A crash of the server can keep a marker's page and lose the page with the rows
        // before it. The state does not have that flush.
        let mut f = file();
        f.change().fill_rows(1);
        let cut = f.len();
        f.raw(b"\0\0\0\n").fill_rows(2);
        assert_eq!(f.recover_fill(1), filling(cut, 2));

        // A start died after it wrote the last number over the part to cut, and before it cut.
        let mut f = file();
        f.change().fill_rows(1);
        let cut = f.len();
        f.fill_rows(3).raw(b"\"row\":{\"id\":42}}\n").change();
        assert_eq!(f.recover_fill(1), filling(cut, 3));

        // The file ended its fill, and the state does not know: it is ended again.
        let mut f = file();
        f.change().fill_rows(1);
        let cut = f.len();
        f.fill_done(2);
        assert_eq!(f.recover_fill(1), filling(cut, 2));
    }

    #[test]
    fn a_missing_marker_says_what_is_there() {
        // The state has flush 3: an older copy of the file, or a damaged one.
        let mut f = file();
        assert_eq!(f.recover_fill(3), filling(f.header_end, 0));
        f.change();
        assert_eq!(f.recover_fill(3), filling(f.header_end, 0));
        f.fill_rows(1).change().fill_rows(2);
        let cut = f.len();
        assert_eq!(f.recover_fill(3), filling(cut, 2));
        f.change().fill_rows(3);
        f.bytes.pop();
        assert_eq!(f.recover_fill(3), filling(cut, 2));
        // One without its number is damaged, whatever it was.
        let mut f = file();
        f.fill_rows(2);
        let cut = f.len();
        f.raw(b"{\"fill\":\"rows\"}\n");
        assert_eq!(f.recover_fill(3), filling(cut, 2));
        // A higher number does not stand for the one that is missing.
        f.change().fill_rows(5);
        assert_eq!(f.recover_fill(4), filling(cut, 2));
        assert_eq!(f.recover_fill(5), filling(f.len(), 5));
        let mut f = file();
        f.change().fill_rows(5);
        assert_eq!(f.recover_fill(4), filling(f.header_end, 0));
    }

    #[test]
    fn a_finished_fill_keeps_its_end_and_what_streamed_after_it() {
        // Nothing streamed yet.
        let mut f = file();
        f.change().fill_rows(1).fill_done(2);
        let end = f.len();
        assert_eq!(f.recover(0x5), filling(end, 2));
        f.change();
        assert_eq!(f.recover(0x5), filling(end, 2));
        f.commit(0x80);
        let streamed = Recovery {
            cut: f.len(),
            position: Some(Position(0x80)),
            flush: Some(2),
        };
        assert_eq!(f.recover(0x5), streamed);
        f.change();
        assert_eq!(f.recover(0x5), streamed);
        // Once a position after it is saved, the file is read back no further.
        assert_eq!(f.recover(0x80), kept(streamed.cut, 0x80));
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
        let mut f = file();
        for _ in 0..3000 {
            f.change();
        }
        f.fill_done(2);
        for end in 0..100 {
            f.commit(0x200 + end);
        }
        assert!(f.len() > 3 * CHUNK as u64);
        let mut reads = Reads {
            file: Cursor::new(f.bytes.as_slice()),
            lowest: f.len(),
        };
        let recovered = recover(&mut reads, f.len(), f.header_end, filled(0x5));
        assert_eq!(
            recovered.unwrap(),
            Recovery {
                cut: f.len(),
                position: Some(Position(0x263)),
                flush: Some(2),
            }
        );
        assert_eq!(reads.lowest, f.len() - CHUNK as u64);
    }
}
