//! Whether the stream can go on from the saved position (S27 to S30), and what the
//! source has to remember to tell.
//!
//! A slot is not always where it was last told to be. Postgres writes its position to
//! disk only now and then, so a crash of the source can put it back. The records keep
//! the positions of the last days, to tell that from a slot that was replaced.

use std::fmt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::position::Position;
use crate::source::postgres::lsn;
use crate::source::{RecordChange, Records, Resume};
use crate::state::StateError;

/// The slot and its server, as they are now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotNow {
    pub timeline: u32,
    /// The slot's `confirmed_flush_lsn`.
    pub confirmed: Position,
    /// Where the server's WAL ends, as `IDENTIFY_SYSTEM` gives it.
    pub head: Position,
}

/// Why the stream cannot go on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResumeFault {
    /// S27
    Timeline { recorded: u32, source: u32 },
    /// S28
    SourceBehind {
        head: Position,
        /// The destination's position, or the saved one when it has none yet. For a new
        /// pipeline that is where the slot is.
        position: Position,
        /// How long a standby was waited for. `None` for a primary.
        waited: Option<Duration>,
    },
    /// S29
    SlotPast {
        confirmed: Position,
        saved: Position,
    },
    /// S30
    SlotReplaced {
        confirmed: Position,
        saved: Position,
    },
}

impl fmt::Display for ResumeFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ResumeFault::Timeline { recorded, source } => write!(
                f,
                "the source is on timeline {source}, but the state was saved on timeline {recorded}: the source failed over or was restored, and the copies may hold changes the source no longer has."
            ),
            ResumeFault::SourceBehind {
                head,
                position,
                waited,
            } => {
                write!(
                    f,
                    "the source's WAL ends at {}, before this pipeline's position {}: the source has lost changes that it had, for example in a restore.",
                    lsn::show(*head),
                    lsn::show(*position)
                )?;
                match waited {
                    Some(waited) => write!(
                        f,
                        " This source is a standby, and may only be behind: it did not get there in {} s. If so, start slip-stream again once it has caught up. Otherwise start over.",
                        waited.as_secs()
                    ),
                    None => Ok(()),
                }
            }
            ResumeFault::SlotPast { confirmed, saved } => write!(
                f,
                "the source's slot has confirmed position {}, past the state's position {}: the changes in between are missing from the copies. Another program may have read from the slot, or the state folder is an older copy.",
                lsn::show(*confirmed),
                lsn::show(*saved)
            ),
            ResumeFault::SlotReplaced { confirmed, saved } => write!(
                f,
                "the source's slot has confirmed position {}, behind the state's position {}, at a position slip-stream never confirmed: the slot was most likely replaced, and continuing could skip changes.",
                lsn::show(*confirmed),
                lsn::show(*saved)
            ),
        }
    }
}

/// The record of the timeline.
const TIMELINE: &[u8] = b"t";
/// The record of the slot's first position.
const FIRST: &[u8] = b"s";
/// What the records of the slot's positions start with. The day and the position follow,
/// and they hold nothing.
const CONFIRMED: &[u8] = b"c";

/// How many days a position is kept after the slot was last there.
const DAYS_KEPT: u32 = 7;

/// What to remember of a new pipeline's slot.
pub fn begin(now: &SlotNow, at: SystemTime) -> Vec<RecordChange> {
    vec![
        put(TIMELINE, now.timeline.to_be_bytes()),
        put(FIRST, now.confirmed.to_bytes()),
        put(confirmed_on(day_of(at), now.confirmed), []),
    ]
}

/// What to remember when `saved` is saved, which the slot is told once that is done. `seen`
/// is where the slot was last seen and told to be. At a run's first save these can be two:
/// the slot was behind the saved position, and the start told it that one.
///
/// They count as of today, however long ago the slot got there: after a pipeline was
/// stopped for longer than positions are kept, they are still the slot's own.
pub fn remember(saved: Position, seen: &[Position], at: SystemTime) -> Vec<RecordChange> {
    let today = day_of(at);
    let positions = [saved].into_iter().chain(seen.iter().copied());
    let mut changes: Vec<RecordChange> = positions
        .map(|position| put(confirmed_on(today, position), []))
        .collect();
    changes.push(RecordChange::DeleteRange {
        from: confirmed_from(0),
        to: confirmed_from(today.saturating_sub(DAYS_KEPT)),
    });
    changes
}

/// Whether the stream can go on, from what the server says and what is remembered. The
/// first fault in the order of S27 to S30 is told.
pub fn judge(now: &SlotNow, resume: &Resume<'_>) -> Result<Result<(), ResumeFault>, StateError> {
    let &SlotNow {
        timeline: source,
        confirmed,
        head,
    } = now;
    let &Resume {
        saved,
        destination,
        records,
    } = resume;
    let recorded = u32::from_be_bytes(record(records, TIMELINE)?);
    if recorded != source {
        return Ok(Err(ResumeFault::Timeline { recorded, source }));
    }
    let position = destination.unwrap_or(saved);
    if head < position {
        return Ok(Err(ResumeFault::SourceBehind {
            head,
            position,
            waited: None,
        }));
    }
    if confirmed > saved {
        return Ok(Err(ResumeFault::SlotPast { confirmed, saved }));
    }
    if confirmed < saved && !may_come_back_to(confirmed, records)? {
        return Ok(Err(ResumeFault::SlotReplaced { confirmed, saved }));
    }
    Ok(Ok(()))
}

/// Whether a crash of the source may have put the slot back to `position`: it was there,
/// or that is before everything that is remembered of it.
fn may_come_back_to(position: Position, records: &dyn Records) -> Result<bool, StateError> {
    let first = Position::from_bytes(record(records, FIRST)?);
    let mut oldest = first;
    let mut from = confirmed_from(0);
    while let Some((key, _)) = records.next(&from)? {
        let Some(rest) = key.strip_prefix(CONFIRMED) else {
            break;
        };
        // A day's first record has its lowest position.
        let (day, lowest) = day_and_position(rest).ok_or_else(|| records.unreadable())?;
        if records.get(&confirmed_on(day, position))?.is_some() {
            return Ok(true);
        }
        oldest = oldest.min(lowest);
        let Some(next) = day.checked_add(1) else {
            break;
        };
        from = confirmed_from(next);
    }
    Ok(position == first || position < oldest)
}

/// The value of a record that every pipeline has.
fn record<const N: usize>(records: &dyn Records, key: &[u8]) -> Result<[u8; N], StateError> {
    let value = records.get(key)?;
    value
        .and_then(|value| value.try_into().ok())
        .ok_or_else(|| records.unreadable())
}

fn put(key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> RecordChange {
    RecordChange::Put {
        key: key.into(),
        value: value.into(),
    }
}

/// The first key that a position of `day` can have.
fn confirmed_from(day: u32) -> Vec<u8> {
    [CONFIRMED, &day.to_be_bytes()].concat()
}

fn confirmed_on(day: u32, position: Position) -> Vec<u8> {
    [&confirmed_from(day)[..], &position.to_bytes()].concat()
}

/// Reads what follows `CONFIRMED` in a key.
fn day_and_position(rest: &[u8]) -> Option<(u32, Position)> {
    let (day, position) = rest.split_first_chunk()?;
    let position = position.try_into().ok()?;
    Some((u32::from_be_bytes(*day), Position::from_bytes(position)))
}

/// The UTC day, counted from 1970.
fn day_of(at: SystemTime) -> u32 {
    let since = at.duration_since(UNIX_EPOCH).unwrap_or_default();
    u32::try_from(since.as_secs() / (24 * 60 * 60)).unwrap_or(u32::MAX)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;

    use super::*;
    use crate::source::Record;
    use crate::source::postgres::error::StreamError;
    use crate::start_over::StartsOver;

    type Entries = BTreeMap<Vec<u8>, Vec<u8>>;

    impl Records for Entries {
        fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StateError> {
            Ok(Entries::get(self, key).cloned())
        }

        fn next(&self, from: &[u8]) -> Result<Option<Record>, StateError> {
            let next = self.range(from.to_vec()..).next();
            Ok(next.map(|(key, value)| (key.clone(), value.clone())))
        }

        fn unreadable(&self) -> StateError {
            StateError::Damaged {
                path: PathBuf::from("state.redb"),
                reason: "a record".to_string(),
            }
        }
    }

    /// Late on a day, counted from 1970.
    fn day(day: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(day * 86_400 + 86_399)
    }

    /// What the state file and the source know of a pipeline whose slot is told every
    /// position that is saved.
    struct Pipeline {
        records: Entries,
        saved: Position,
        /// Where the slot was last seen and told to be.
        seen: Vec<Position>,
    }

    impl Pipeline {
        /// Made with its slot at `first`, on timeline 1.
        fn begun(first: u64, at: SystemTime) -> Pipeline {
            let first = lsn::position(first);
            let mut pipeline = Pipeline {
                records: Entries::new(),
                saved: first,
                seen: vec![first],
            };
            pipeline.write(begin(&slot(lsn::lsn(first)), at));
            pipeline
        }

        fn save(&mut self, saved: u64, at: SystemTime) {
            self.saved = lsn::position(saved);
            self.write(remember(self.saved, &self.seen, at));
            self.seen = vec![self.saved];
        }

        fn write(&mut self, changes: Vec<RecordChange>) {
            for change in changes {
                match change {
                    RecordChange::Put { key, value } => {
                        self.records.insert(key, value);
                    }
                    RecordChange::DeleteRange { from, to } => {
                        self.records.retain(|key, _| *key < from || *key >= to);
                    }
                }
            }
        }

        /// What `judge` says of a start that finds `now`.
        fn judge(&self, now: SlotNow, destination: Option<u64>) -> Result<(), ResumeFault> {
            let resume = Resume {
                saved: self.saved,
                destination: destination.map(lsn::position),
                records: &self.records,
            };
            judge(&now, &resume).unwrap()
        }

        /// The same for a slot that is found at `confirmed`, with nothing else wrong.
        fn found(&self, confirmed: u64) -> Result<(), ResumeFault> {
            self.judge(slot(confirmed), None)
        }

        fn replaced(&self, confirmed: u64) -> Result<(), ResumeFault> {
            Err(ResumeFault::SlotReplaced {
                confirmed: lsn::position(confirmed),
                saved: self.saved,
            })
        }
    }

    /// A slot at `confirmed`, on timeline 1 of a server that has all the WAL these tests
    /// speak of.
    fn slot(confirmed: u64) -> SlotNow {
        SlotNow {
            timeline: 1,
            confirmed: lsn::position(confirmed),
            head: lsn::position(0x10000),
        }
    }

    #[test]
    fn the_records_are_as_specified() {
        // 0x0102 days after 1970
        let at = day(0x0102);
        let position = |last: [u8; 2]| [&[0; 14][..], &last].concat();
        let on = |day: u8, last| [&[b'c', 0, 0, 1, day][..], &position(last)].concat();
        let put = |key: Vec<u8>, value: Vec<u8>| RecordChange::Put { key, value };
        let now = SlotNow {
            timeline: 3,
            ..slot(0x1234)
        };
        assert_eq!(
            begin(&now, at),
            [
                put(b"t".to_vec(), vec![0, 0, 0, 3]),
                put(b"s".to_vec(), position([0x12, 0x34])),
                put(on(2, [0x12, 0x34]), Vec::new()),
            ]
        );
        // seven days before is 0x00FB
        assert_eq!(
            remember(lsn::position(0x2000), &[lsn::position(0x1234)], at),
            [
                put(on(2, [0x20, 0x00]), Vec::new()),
                put(on(2, [0x12, 0x34]), Vec::new()),
                RecordChange::DeleteRange {
                    from: vec![b'c', 0, 0, 0, 0],
                    to: vec![b'c', 0, 0, 0, 0xFB],
                },
            ]
        );
    }

    #[test]
    fn a_slot_at_the_saved_position_goes_on() {
        let mut pipeline = Pipeline::begun(0x100, day(100));
        assert_eq!(pipeline.found(0x100), Ok(()));
        pipeline.save(0x200, day(100));
        assert_eq!(pipeline.found(0x200), Ok(()));
        assert_eq!(pipeline.found(0x1FF), pipeline.replaced(0x1FF));
        // The destination may be ahead, up to the WAL's end.
        assert_eq!(pipeline.judge(slot(0x200), Some(0x10000)), Ok(()));
    }

    #[test]
    fn each_fault_is_found_and_reads_as_specified() {
        let mut pipeline = Pipeline::begun(0x100, day(100));
        pipeline.save(0x500, day(100));
        let position = lsn::position;
        let behind = SlotNow {
            head: lsn::position(0x400),
            ..slot(0x500)
        };
        let ahead = "the source's WAL ends at 0/400, before this pipeline's position 0/600: the source has lost changes that it had, for example in a restore.";
        let cases = [
            (
                pipeline.judge(
                    SlotNow {
                        timeline: 3,
                        ..slot(0x500)
                    },
                    None,
                ),
                ResumeFault::Timeline {
                    recorded: 1,
                    source: 3,
                },
                "the source is on timeline 3, but the state was saved on timeline 1: the source failed over or was restored, and the copies may hold changes the source no longer has.".to_string(),
            ),
            (
                pipeline.judge(behind, Some(0x600)),
                ResumeFault::SourceBehind {
                    head: position(0x400),
                    position: position(0x600),
                    waited: None,
                },
                ahead.to_string(),
            ),
            (
                // The destination has no position while it is filled.
                pipeline.judge(behind, None),
                ResumeFault::SourceBehind {
                    head: position(0x400),
                    position: position(0x500),
                    waited: None,
                },
                ahead.replace("0/600", "0/500"),
            ),
            (
                pipeline.judge(slot(0x501), Some(0x600)),
                ResumeFault::SlotPast {
                    confirmed: position(0x501),
                    saved: position(0x500),
                },
                "the source's slot has confirmed position 0/501, past the state's position 0/500: the changes in between are missing from the copies. Another program may have read from the slot, or the state folder is an older copy.".to_string(),
            ),
            (
                pipeline.judge(slot(0x300), Some(0x600)),
                ResumeFault::SlotReplaced {
                    confirmed: position(0x300),
                    saved: position(0x500),
                },
                "the source's slot has confirmed position 0/300, behind the state's position 0/500, at a position slip-stream never confirmed: the slot was most likely replaced, and continuing could skip changes.".to_string(),
            ),
        ];
        let reads = |fault: ResumeFault, text: &str| {
            let error = StreamError::Resume(fault);
            assert_eq!(error.to_string(), text);
            assert!(error.starts_over(), "{error}");
        };
        for (judged, fault, text) in cases {
            assert_eq!(judged, Err(fault.clone()));
            reads(fault, &text);
        }
        reads(
            ResumeFault::SourceBehind {
                head: position(0x400),
                position: position(0x600),
                waited: Some(Duration::from_secs(30)),
            },
            &format!(
                "{ahead} This source is a standby, and may only be behind: it did not get there in 30 s. If so, start slip-stream again once it has caught up. Otherwise start over."
            ),
        );
    }

    /// Only a damaged destination gives one. It is past the WAL's end, wherever that is.
    #[test]
    fn a_destination_past_every_lsn_is_past_the_wal() {
        let pipeline = Pipeline::begun(0x100, day(100));
        let now = SlotNow {
            head: lsn::position(u64::MAX),
            ..slot(0x100)
        };
        let past = Position::from_hex("00000000000000010000000000000005").unwrap();
        let resume = Resume {
            saved: pipeline.saved,
            destination: Some(past),
            records: &pipeline.records,
        };
        let behind = ResumeFault::SourceBehind {
            head: now.head,
            position: past,
            waited: None,
        };
        assert_eq!(judge(&now, &resume), Ok(Err(behind)));
    }

    #[test]
    fn faults_come_in_order() {
        let mut pipeline = Pipeline::begun(0x100, day(100));
        pipeline.save(0x500, day(100));
        // S29 and S30 are never both there.
        for (confirmed, last) in [
            (
                0x501,
                ResumeFault::SlotPast {
                    confirmed: lsn::position(0x501),
                    saved: lsn::position(0x500),
                },
            ),
            (
                0x300,
                ResumeFault::SlotReplaced {
                    confirmed: lsn::position(0x300),
                    saved: lsn::position(0x500),
                },
            ),
        ] {
            let mut now = SlotNow {
                timeline: 2,
                confirmed: lsn::position(confirmed),
                head: lsn::position(0x400),
            };
            let timeline = ResumeFault::Timeline {
                recorded: 1,
                source: 2,
            };
            assert_eq!(pipeline.judge(now, None), Err(timeline));
            now.timeline = 1;
            let behind = ResumeFault::SourceBehind {
                head: lsn::position(0x400),
                position: lsn::position(0x500),
                waited: None,
            };
            assert_eq!(pipeline.judge(now, None), Err(behind));
            now.head = lsn::position(0x500);
            assert_eq!(pipeline.judge(now, None), Err(last));
        }
    }

    #[test]
    fn a_slot_that_a_crash_put_back_goes_on() {
        let mut pipeline = Pipeline::begun(0x100, day(100));
        for (position, on) in [(0x200, 100), (0x300, 102), (0x400, 105), (0x500, 105)] {
            pipeline.save(position, day(on));
        }
        // at one that it was told on any of the days
        for confirmed in [0x200, 0x300, 0x400] {
            assert_eq!(pipeline.found(confirmed), Ok(()), "{confirmed:x}");
        }
        for confirmed in [0x101, 0x250, 0x350, 0x4FF] {
            let replaced = pipeline.replaced(confirmed);
            assert_eq!(pipeline.found(confirmed), replaced, "{confirmed:x}");
        }

        // at its first one, however long ago that was
        pipeline.save(0x600, day(300));
        assert_eq!(pipeline.found(0x100), Ok(()));
        assert_eq!(pipeline.found(0x101), pipeline.replaced(0x101));

        // before all of them
        assert_eq!(pipeline.found(0x80), Ok(()));
        // and, once it was seen there, not between that one and the others
        pipeline.seen = vec![lsn::position(0x80)];
        pipeline.save(0x700, day(300));
        assert_eq!(pipeline.found(0x80), Ok(()));
        assert_eq!(pipeline.found(0x90), pipeline.replaced(0x90));
        assert_eq!(pipeline.found(0x7F), Ok(()));
    }

    #[test]
    fn a_pipeline_stopped_for_8_days_keeps_its_slots_position() {
        let mut pipeline = Pipeline::begun(0x100, day(100));
        // so that the slot is not at its first position, which is always known
        pipeline.save(0x200, day(100));
        pipeline.save(0x300, day(108));
        assert_eq!(pipeline.found(0x200), Ok(()));
        assert_eq!(pipeline.found(0x1FF), pipeline.replaced(0x1FF));
    }

    /// The run before died between its last save and the confirmation. The start tells
    /// the slot what was saved, and a crash can leave it at either.
    #[test]
    fn a_slot_behind_a_pipeline_stopped_for_8_days_keeps_both_positions() {
        let mut pipeline = Pipeline::begun(0x100, day(100));
        pipeline.save(0x200, day(100));
        pipeline.save(0x300, day(100));
        pipeline.seen = vec![lsn::position(0x200), lsn::position(0x300)];
        pipeline.save(0x400, day(108));
        assert_eq!(pipeline.found(0x200), Ok(()));
        assert_eq!(pipeline.found(0x300), Ok(()));
        assert_eq!(pipeline.found(0x2FF), pipeline.replaced(0x2FF));
    }

    #[test]
    fn positions_are_kept_for_7_days() {
        let mut pipeline = Pipeline::begun(0x100, day(100));
        // A day's last position is there again on the next day, where it was seen.
        for (position, on) in [
            (0x200, 101),
            (0x210, 101),
            (0x300, 102),
            (0x310, 102),
            (0x400, 109),
        ] {
            pipeline.save(position, day(on));
        }
        assert_eq!(pipeline.found(0x300), Ok(()));
        assert_eq!(pipeline.found(0x200), pipeline.replaced(0x200));
    }

    #[test]
    fn a_clock_that_jumps_never_drops_the_slots_position() {
        let mut pipeline = Pipeline::begun(0x100, day(100));
        pipeline.save(0x200, day(100));
        let days = [100 + 365, 100 + 365, 100, 101, 109, 109 + 365, 0, 110];
        for (n, on) in (0..).zip(days) {
            let told = lsn::lsn(pipeline.seen[0]);
            pipeline.save(0x300 + n * 0x100, day(on));
            // The slot may not have got the new one, or lose it in a crash.
            assert_eq!(pipeline.found(told), Ok(()), "{told:x} on day {on}");
            let saved = lsn::lsn(pipeline.saved);
            assert_eq!(pipeline.found(saved), Ok(()), "{saved:x} on day {on}");
            let between = told + 1;
            assert_eq!(pipeline.found(between), pipeline.replaced(between));
        }
    }

    #[test]
    fn records_that_cannot_be_read_are_told() {
        let mut pipeline = Pipeline::begun(0x100, day(100));
        pipeline.save(0x500, day(100));
        let judged = |key: &[u8], value: Option<&[u8]>| {
            let mut records = pipeline.records.clone();
            records.remove(key);
            if let Some(value) = value {
                records.insert(key.to_vec(), value.to_vec());
            }
            let resume = Resume {
                saved: pipeline.saved,
                destination: None,
                records: &records,
            };
            judge(&slot(0x300), &resume)
        };
        let unreadable = Err(pipeline.records.unreadable());
        assert_eq!(judged(b"t", None), unreadable);
        assert_eq!(judged(b"t", Some(b"1")), unreadable);
        assert_eq!(judged(b"s", None), unreadable);
        assert_eq!(judged(b"s", Some(b"0/100")), unreadable);
        assert_eq!(judged(b"c0", Some(b"")), unreadable);
        // One that this slip-stream does not know is no matter.
        assert_eq!(judged(b"d", Some(b"")), Ok(pipeline.replaced(0x300)));
    }
}
