//! A fake source, destination, and state store for the engine's tests: they play a
//! script and record every call, with the milliseconds since the test began. After
//! every call that moves one of the three positions, their order is asserted: the source's,
//! then the saved one, and once the copies are written the destination's. So is the order of
//! the first copy's flushes: the state never has one that the destination has not.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::io;
use std::path::Path;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use tokio::time::Instant;

use crate::change::{
    ChangeBatch, ChangeBatchBuilder, ColumnSpec, Op, SourceChanges, ValueKind, ValueRef,
};
use crate::config::TableName;
use crate::dest::{Destination, Found, OpenError, Opening, Reached, Standing};
use crate::fill::{FillReport, FillStage, KeyValue, RowKey};
use crate::model::{Plan, plan_over};
use crate::pairing::PairingId;
use crate::position::{Position, at};
use crate::source::{
    READ_AGAIN, RecordChange, Resume, ResumeError, Source, SourceEvent, StreamNames, TableShape,
    TransactionId,
};
use crate::start_over::StartsOver;
use crate::state::mirrors::Mirrors;
use crate::state::store::{Entry, Store, StoreError, Stores, Table, Write};
use crate::state::{FirstCopy, NewPipeline, Opened, Progress, State, StateDir};

use super::rows::{Mirrored, Placed, mirrored};

/// What the fakes were asked to do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Call {
    /// The destination was asked whose copies it has.
    Look,
    /// The destination was asked to check its copies, or whether it can have new ones,
    /// with the state here.
    CheckCopies(Standing),
    /// The source was asked where a new pipeline begins.
    Begin,
    /// The source was asked whether it can go on from this saved position, with the
    /// destination at the other.
    CheckResume(u64, Option<u64>),
    /// A state file was made.
    Make,
    /// A new pipeline was put in place of the one in the state file.
    MakeAgain,
    /// The destination was opened, with new copies when this is true.
    Open(bool),
    /// The state was told that the destination has its copies.
    Made,
    /// The source was started after this position.
    Start(u64),
    /// The source's stream was ended.
    Stop,
    /// The source was told that this step begins.
    BeginFill(FillStage),
    /// A read of this table's rows after this id, recorded when it starts.
    Read(usize, Option<i64>),
    /// The state was told that this many rows of a table are read.
    SaveRead(u64),
    /// The same, and that the table has no more.
    SaveTableRead(u64),
    /// The source was asked how far it has shown itself. Only one that can fall back records
    /// this.
    Shown,
    /// The state was told that every table is read, and where the mirrors are right.
    SaveReadEnd(u64),
    /// The source was asked for this many rows of a table again. Each of them comes next.
    ReadAgain(usize, usize),
    /// One of those: its id, and the transaction that last changed it, by its `commit`.
    Asked(i64, u64),
    /// The state was told that rows were read again, and where the mirrors are right now.
    SaveReadAgain(u64),
    /// The state was told that the mirrors are right.
    SaveCaughtUp,
    /// This copy was given its first rows, the last of which has this id.
    /// `FakeDest::filled` has them all.
    FillRows(usize, i64),
    /// The destination made those rows durable, with this number.
    FillFlush(u64),
    /// The state was told that the destination has that flush.
    SaveFill(u64),
    /// The destination was told that it has every row, with this number, and where the
    /// copies go live.
    FillEnd(u64, u64),
    /// The state was told the same.
    SaveFillEnd(u64, u64),
    /// The source was checked in this stage.
    Check(FillStage),
    /// A batch for this model, whose first row has this id.
    Changes(usize, i64),
    /// A truncate of this model.
    Truncate(usize),
    Commit(u64),
    Progress(u64),
    /// A flush, and the position it reported durable.
    Flush(Option<u64>),
    /// A stop inside a transaction.
    Discard,
    /// A save of this position began, and waits at the test's gate.
    BeginSave(u64),
    /// This position was saved.
    Save(u64),
    /// The source was told this position is durable.
    Confirm(u64),
    /// The source's script came to this mark.
    Note(u64),
    /// The source was shut down.
    Shutdown,
}

/// How long a test in real time waits for something before it fails.
pub(crate) const LIMIT: Duration = Duration::from_secs(20);

/// Every call, with the milliseconds since the test began, in order.
#[derive(Clone)]
pub(crate) struct Recorder {
    start: Instant,
    calls: Arc<Mutex<Vec<(u64, Call)>>>,
    positions: Arc<Mutex<Positions>>,
    files: Arc<Mutex<Vec<Entries>>>,
    /// What each lookup of a mirror asked the file for.
    lookups: Arc<Mutex<Vec<Vec<Bytes>>>>,
}

/// Where each of the three stands, once it has said so.
#[derive(Debug, Default)]
struct Positions {
    source: Option<Position>,
    saved: Option<Position>,
    /// Where the copies were written, once they are.
    written: Option<Position>,
    destination: Option<Position>,
    /// The last flush of the first copy that the state has, and that the destination has.
    saved_flush: u64,
    flush: u64,
}

impl Recorder {
    pub(crate) fn new() -> Recorder {
        Recorder {
            start: Instant::now(),
            calls: Arc::default(),
            positions: Arc::default(),
            files: Arc::default(),
            lookups: Arc::default(),
        }
    }

    pub(crate) fn record(&self, call: Call) {
        let ms = self.start.elapsed().as_millis() as u64;
        self.calls.lock().unwrap().push((ms, call));
    }

    pub(crate) fn calls(&self) -> Vec<(u64, Call)> {
        self.calls.lock().unwrap().clone()
    }

    /// The calls without their times.
    pub(crate) fn made(&self) -> Vec<Call> {
        self.calls().into_iter().map(|(_, call)| call).collect()
    }

    /// Waits until `call` was made, in real time.
    pub(crate) async fn comes(&self, call: Call) {
        let limit = Instant::now() + LIMIT;
        while !self.made().contains(&call) {
            assert!(Instant::now() < limit, "no {call:?}: {:?}", self.made());
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// Forgets the calls so far, which only set a test up.
    pub(crate) fn clear(&self) {
        self.calls.lock().unwrap().clear();
    }

    /// What the state file had after each save, so that a test can go on from any of them, as
    /// after a kill.
    pub(crate) fn files(&self) -> Vec<Entries> {
        self.files.lock().unwrap().clone()
    }

    /// The ids of the rows that each lookup asked the file for, since the last call. Such a
    /// lookup goes to another thread and back.
    pub(crate) fn lookups(&self) -> Vec<Vec<i64>> {
        let lookups = std::mem::take(&mut *self.lookups.lock().unwrap());
        let id = |name: &Bytes| {
            let key = RowKey::from_bytes(Mirrors::row_key(name), &[ValueKind::Int64]);
            id_of(&key.expect("the fake keys are one id"))
        };
        let ids = lookups.iter().map(|names| names.iter().map(id).collect());
        ids.collect()
    }

    /// The destination has this flush of the first copy.
    pub(crate) fn flushed(&self, number: u64) {
        self.moved(|at| at.flush = number);
    }

    /// The destination has everything up to `position`.
    pub(crate) fn reached(&self, position: Position) {
        self.moved(|at| at.destination = Some(position));
    }

    /// Moves one of the positions, and asserts that they are still in order.
    fn moved(&self, change: impl FnOnce(&mut Positions)) {
        let mut positions = self.positions.lock().unwrap();
        change(&mut positions);
        let Positions {
            source,
            saved,
            written,
            destination,
            saved_flush,
            flush,
        } = *positions;
        assert!(source <= saved, "{positions:?}");
        // Before it has a position of its own, a destination is where the copies were written.
        // Before that, there is nothing that it could miss.
        let destination = destination.or(written);
        assert!(
            destination.is_none() || saved <= destination,
            "{positions:?}"
        );
        assert!(saved_flush <= flush, "{positions:?}");
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FakeError {
    pub(crate) starts_over: bool,
}

/// An error that says nothing of starting over.
pub(crate) const FAILURE: FakeError = FakeError { starts_over: false };

impl fmt::Display for FakeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("fake failure")
    }
}

impl std::error::Error for FakeError {}

impl StartsOver for FakeError {
    fn starts_over(&self) -> bool {
        self.starts_over
    }
}

pub(crate) enum Step {
    Event(SourceEvent),
    /// Nothing arrives for this long.
    Wait(Duration),
    /// Nothing arrives until this call was made.
    After(Call),
    /// Notes that the script came here.
    Note(u64),
    /// Transactions from this position on, each ready at once, until a call `is_there` or
    /// `give_up` has come. Then one more, and the end of the stream.
    ReadyUntil {
        from: u64,
        is_there: fn(&Call) -> bool,
        give_up: Instant,
    },
    /// The stream ends for good.
    End,
}

pub(crate) enum ReadStep {
    /// A read returns the rows with these ids.
    Rows(Vec<i64>),
    /// The read that reaches this takes this much longer.
    Wait(Duration),
    /// A read fails.
    Fail,
}

/// The source as it is when rows are read again: the rows of each of the plan's tables, and
/// where it ends then.
#[derive(Clone)]
pub(crate) struct Moment {
    pub(crate) tables: Vec<ChangeBatch>,
    pub(crate) end: u64,
}

/// Plays its reads to a first copy, then a script of events, then waits forever.
pub(crate) struct FakeSource {
    pub(crate) names: StreamNames,
    /// The last position it was told. The real one's slot never goes back from there.
    pub(crate) confirmed: Position,
    /// What `check_resume` fails with, if it does.
    pub(crate) refuses: Option<FakeError>,
    /// How long `check_resume` takes.
    pub(crate) resume_takes: Duration,
    pub(crate) plan: Arc<Plan>,
    pub(crate) script: VecDeque<Step>,
    /// The script of the stream that is started after `stop`.
    pub(crate) second: VecDeque<Step>,
    /// What each `read_again` finds, and `fill_end` after it. The last one stays.
    pub(crate) moments: VecDeque<Moment>,
    /// How long `read_again` takes.
    pub(crate) again_takes: Duration,
    /// Whether it streams: from `start` until `stop`.
    streams: bool,
    /// The end of the last transaction it gave.
    given: Position,
    /// Whether it was stopped.
    stopped: bool,
    /// Kept across cancelled `next` calls, so a wait is never restarted.
    pub(crate) until: Option<Instant>,
    /// The call that the script waits for, kept in the same way.
    awaited: Option<Call>,
    /// Whether it gives nothing while a save runs, which is the default. The calls then
    /// come in the same order each time, as if a save took no time at all. But such a test
    /// never sees a save overlap the stream: one that is about that must turn it off.
    pub(crate) waits_for_saves: bool,
    /// Whether a save runs, as far as it was told.
    saving: bool,
    /// How long `begin_fill` takes.
    pub(crate) begin_takes: Duration,
    /// How long `start` takes.
    pub(crate) start_takes: Duration,
    /// How long `fill_end` takes.
    pub(crate) end_takes: Duration,
    /// How far it says it has shown itself, if it can fall back, and how long it takes to.
    pub(crate) shown: Option<Position>,
    pub(crate) shown_takes: Duration,
    /// Each table's reads. Once they are empty, a read finds no rows.
    pub(crate) reads: Vec<VecDeque<ReadStep>>,
    /// What each check gives, in order; once empty, an empty report.
    pub(crate) checks: VecDeque<Result<FillReport, FakeError>>,
    pub(crate) fill_end: Position,
    pub(crate) estimate: Option<u64>,
    pub(crate) recorder: Recorder,
}

impl FakeSource {
    /// A source of one table and one model, confirmed at `confirmed`, that has
    /// no rows and no events.
    pub(crate) fn new(recorder: &Recorder, confirmed: u64) -> FakeSource {
        FakeSource {
            names: names("slot_a"),
            confirmed: at(confirmed),
            refuses: None,
            resume_takes: Duration::ZERO,
            plan: plan(&["orders"], &[("orders", "select id from orders")]),
            script: VecDeque::new(),
            second: VecDeque::new(),
            moments: VecDeque::new(),
            again_takes: Duration::ZERO,
            streams: false,
            given: at(0),
            stopped: false,
            until: None,
            awaited: None,
            waits_for_saves: true,
            saving: false,
            begin_takes: Duration::ZERO,
            start_takes: Duration::ZERO,
            end_takes: Duration::ZERO,
            shown: None,
            shown_takes: Duration::ZERO,
            reads: Vec::new(),
            checks: VecDeque::new(),
            fill_end: at(0),
            estimate: None,
            recorder: recorder.clone(),
        }
    }

    /// Starts its stream where it is confirmed, without a call of `start`, for a test of the
    /// stream alone. The state has to be made by then.
    pub(crate) fn is_started(&mut self) {
        self.streams = true;
        self.recorder.moved(|at| at.source = Some(self.confirmed));
    }
}

impl Source for FakeSource {
    type Error = FakeError;

    fn start_over(&self) -> String {
        "on the source:\n    SELECT drop_the_slot('slot_a');".to_string()
    }

    fn names(&self) -> &StreamNames {
        &self.names
    }

    /// Its own way, so that a test can tell that the source was asked.
    fn show(&self, position: Position) -> String {
        format!("at 0x{:X}", number_of(position))
    }

    fn begin(&mut self) -> (Position, Vec<RecordChange>) {
        self.recorder.record(Call::Begin);
        (self.confirmed, remembered(self.confirmed))
    }

    fn remember(&mut self, saved: Position) -> Vec<RecordChange> {
        self.saving = true;
        remembered(saved)
    }

    async fn check_resume(&mut self, resume: &Resume<'_>) -> Result<(), ResumeError<FakeError>> {
        let destination = resume.destination.map(number_of);
        self.recorder
            .record(Call::CheckResume(number_of(resume.saved), destination));
        if !self.resume_takes.is_zero() {
            tokio::time::sleep(self.resume_takes).await;
        }
        self.refuses
            .map_or(Ok(()), |error| Err(ResumeError::Source(error)))
    }

    fn plan(&self) -> &Arc<Plan> {
        &self.plan
    }

    fn estimated_rows(&self, _table: usize) -> Option<u64> {
        self.estimate
    }

    async fn begin_fill(&mut self, stage: FillStage) -> Result<FillReport, FakeError> {
        self.recorder.record(Call::BeginFill(stage));
        if !self.begin_takes.is_zero() {
            tokio::time::sleep(self.begin_takes).await;
        }
        Ok(FillReport::default())
    }

    async fn read_rows(
        &mut self,
        table: usize,
        after: Option<&RowKey>,
    ) -> Result<Option<ChangeBatch>, FakeError> {
        self.recorder.record(Call::Read(table, after.map(id_of)));
        while let Some(step) = self.reads.get_mut(table).and_then(VecDeque::pop_front) {
            match step {
                ReadStep::Rows(ids) => {
                    let table = &self.plan.tables[table].table;
                    return Ok(Some(batch(table, Op::Insert, &ids)));
                }
                ReadStep::Wait(wait) => tokio::time::sleep(wait).await,
                ReadStep::Fail => return Err(FAILURE),
            }
        }
        Ok(None)
    }

    /// A transaction can wait until this source knows that slip-stream has it. So everything
    /// it gave must be confirmed by now.
    async fn read_again(
        &mut self,
        table: usize,
        rows: &[(RowKey, TransactionId)],
    ) -> Result<Option<ChangeBatch>, FakeError> {
        assert!(self.streams, "rows are read again while it streams");
        assert!(!self.saving, "a save runs");
        assert!(self.given <= self.confirmed, "not all is confirmed");
        let saved = self.recorder.positions.lock().unwrap().saved;
        assert_eq!(saved, Some(self.confirmed), "not all is confirmed");
        assert!((1..=READ_AGAIN).contains(&rows.len()), "{}", rows.len());
        self.recorder.record(Call::ReadAgain(table, rows.len()));
        for (key, TransactionId(id)) in rows {
            let id = u64::from_be_bytes(id[..].try_into().unwrap());
            self.recorder.record(Call::Asked(id_of(key), id));
        }
        if !self.again_takes.is_zero() {
            tokio::time::sleep(self.again_takes).await;
        }
        let now = match self.moments.len() {
            0 => panic!("the script has no rows to read again"),
            1 => self.moments[0].clone(),
            _ => self.moments.pop_front().unwrap(),
        };
        self.fill_end = at(now.end);
        let TableShape { columns, key, .. } = &self.plan.tables[table];
        let there = &now.tables[table];
        let mut found = ChangeBatchBuilder::new(columns, key);
        for row in 0..there.num_rows() {
            let own = RowKey::of(there, key, row);
            if rows.iter().any(|(asked, _)| *asked == own) {
                let values = (0..columns.len()).map(|column| there.value(column, row));
                found.push(Op::Insert, &values.collect::<Vec<_>>());
            }
        }
        Ok((!found.is_empty()).then(|| found.finish(&there.table)))
    }

    async fn shown(&mut self) -> Result<Option<Position>, FakeError> {
        if self.shown.is_some() {
            self.recorder.record(Call::Shown);
        }
        if !self.shown_takes.is_zero() {
            tokio::time::sleep(self.shown_takes).await;
        }
        Ok(self.shown)
    }

    async fn fill_end(&mut self) -> Result<Position, FakeError> {
        if !self.end_takes.is_zero() {
            tokio::time::sleep(self.end_takes).await;
        }
        Ok(self.fill_end)
    }

    async fn check_fill(&mut self, stage: FillStage) -> Result<FillReport, FakeError> {
        self.recorder.record(Call::Check(stage));
        self.checks
            .pop_front()
            .unwrap_or_else(|| Ok(FillReport::default()))
    }

    async fn start(&mut self, after: Position) -> Result<(), FakeError> {
        assert!(!self.streams, "it streams already");
        assert!(after >= self.confirmed, "the changes before that are gone");
        self.recorder.record(Call::Start(number_of(after)));
        self.recorder.moved(|at| at.source = Some(after));
        if !self.start_takes.is_zero() {
            tokio::time::sleep(self.start_takes).await;
        }
        if self.stopped {
            self.script = std::mem::take(&mut self.second);
        }
        self.confirmed = after;
        self.streams = true;
        Ok(())
    }

    async fn stop(&mut self) -> Result<(), FakeError> {
        assert!(self.streams, "there is nothing to stop");
        self.recorder.record(Call::Stop);
        self.script.clear();
        (self.until, self.awaited) = (None, None);
        (self.streams, self.stopped) = (false, true);
        Ok(())
    }

    async fn next(&mut self) -> Result<Option<SourceEvent>, FakeError> {
        assert!(self.streams, "only a stream has events");
        if self.saving && self.waits_for_saves {
            // `confirm` comes between this call and the next one.
            return std::future::pending().await;
        }
        loop {
            if let Some(call) = self.awaited {
                self.recorder.comes(call).await;
                self.awaited = None;
            }
            if let Some(until) = self.until {
                tokio::time::sleep_until(until).await;
                self.until = None;
            }
            match self.script.pop_front() {
                Some(Step::Event(event)) => {
                    if let SourceEvent::Commit { end, .. } = event {
                        self.given = end;
                    }
                    return Ok(Some(event));
                }
                Some(Step::Wait(wait)) => self.until = Some(Instant::now() + wait),
                Some(Step::After(call)) => self.awaited = Some(call),
                Some(Step::Note(note)) => self.recorder.record(Call::Note(note)),
                Some(Step::ReadyUntil {
                    from,
                    is_there,
                    give_up,
                }) => {
                    let end = from + 0x10;
                    let there = self.recorder.made().iter().any(is_there);
                    let then = match there || Instant::now() >= give_up {
                        true => Step::End,
                        false => Step::ReadyUntil {
                            from: end,
                            is_there,
                            give_up,
                        },
                    };
                    self.script.push_front(then);
                    for step in txn(from, 1, end).into_iter().rev() {
                        self.script.push_front(step);
                    }
                }
                Some(Step::End) => return Ok(None),
                None => std::future::pending().await,
            }
        }
    }

    fn confirm(&mut self, position: Position) {
        assert!(self.streams, "nothing sends it any more");
        assert!(position >= self.confirmed, "it goes back");
        self.confirmed = position;
        self.saving = false;
        self.recorder.record(Call::Confirm(number_of(position)));
        self.recorder.moved(|at| at.source = Some(position));
    }

    async fn shutdown(self) {
        self.recorder.record(Call::Shutdown);
    }
}

/// The number a test's position was made from.
pub(crate) fn number_of(position: Position) -> u64 {
    u128::from_be_bytes(position.to_bytes()) as u64
}

/// What the source remembers with a saved position: that position.
fn remembered(saved: Position) -> Vec<RecordChange> {
    vec![RecordChange::Put {
        key: b"saved".to_vec(),
        value: saved.to_bytes().to_vec(),
    }]
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Fail {
    Commit,
    Flush,
    /// Every save of a position, or of how far the first copy is.
    Save,
}

/// Records what it receives; `flush` reports the last marker, as the
/// change file does.
pub(crate) struct FakeDest {
    pub(crate) recorder: Recorder,
    pub(crate) last: Option<Position>,
    pub(crate) fail: Option<Fail>,
    /// What `look` gives, once.
    pub(crate) found: Result<Option<Found<FakeError>>, FakeError>,
    /// What `check` gives.
    pub(crate) checked: Result<Reached, OpenError<FakeError>>,
    /// What each `fill_rows` brought: each copy with the ids it was given.
    pub(crate) filled: Vec<Vec<(usize, Vec<i64>)>>,
    /// How long `fill_rows` takes.
    pub(crate) fill_takes: Duration,
}

impl FakeDest {
    /// A destination that holds everything up to `last`.
    pub(crate) fn new(recorder: &Recorder, last: Option<Position>) -> FakeDest {
        recorder.moved(|at| at.destination = last);
        FakeDest {
            recorder: recorder.clone(),
            last,
            fail: None,
            found: Ok(None),
            checked: Ok(Reached {
                position: last,
                flush: None,
                cuts_back: false,
            }),
            filled: Vec::new(),
            fill_takes: Duration::ZERO,
        }
    }
}

impl Destination for FakeDest {
    type Error = FakeError;

    async fn look(&mut self) -> Result<Option<Found<FakeError>>, FakeError> {
        self.recorder.record(Call::Look);
        std::mem::replace(&mut self.found, Ok(None))
    }

    async fn check(&mut self, opening: &Opening<'_>) -> Result<Reached, OpenError<FakeError>> {
        self.recorder.record(Call::CheckCopies(opening.standing));
        self.checked.clone()
    }

    async fn open(&mut self, opening: &Opening<'_>) -> Result<(), FakeError> {
        self.recorder
            .record(Call::Open(opening.standing == Standing::New));
        Ok(())
    }

    async fn fill_rows(&mut self, writes: &[(usize, ChangeBatch)]) -> Result<(), FakeError> {
        if !self.fill_takes.is_zero() {
            tokio::time::sleep(self.fill_takes).await;
        }
        let writes: Vec<(usize, Vec<i64>)> = writes
            .iter()
            .map(|(copy, batch)| (*copy, ids(batch)))
            .collect();
        for (copy, ids) in &writes {
            let last = ids.last().expect("no copy is given no rows");
            self.recorder.record(Call::FillRows(*copy, *last));
        }
        self.filled.push(writes);
        Ok(())
    }

    async fn fill_flush(&mut self, number: u64) -> Result<(), FakeError> {
        if self.fail == Some(Fail::Flush) {
            return Err(FAILURE);
        }
        self.recorder.record(Call::FillFlush(number));
        self.recorder.flushed(number);
        Ok(())
    }

    async fn fill_end(&mut self, number: u64, end: Position) -> Result<(), FakeError> {
        self.recorder.record(Call::FillEnd(number, number_of(end)));
        self.recorder.flushed(number);
        Ok(())
    }

    async fn changes(&mut self, copy: usize, batch: &ChangeBatch) -> Result<(), FakeError> {
        self.recorder.record(Call::Changes(copy, ids(batch)[0]));
        Ok(())
    }

    async fn truncate(&mut self, copy: usize) -> Result<(), FakeError> {
        self.recorder.record(Call::Truncate(copy));
        Ok(())
    }

    async fn commit(&mut self, end: Position, _committed_at: SystemTime) -> Result<(), FakeError> {
        if self.fail == Some(Fail::Commit) {
            return Err(FAILURE);
        }
        self.recorder.record(Call::Commit(number_of(end)));
        self.last = Some(end);
        Ok(())
    }

    async fn progress(&mut self, position: Position) -> Result<(), FakeError> {
        self.recorder.record(Call::Progress(number_of(position)));
        self.last = Some(position);
        Ok(())
    }

    async fn flush(&mut self) -> Result<Option<Position>, FakeError> {
        if self.fail == Some(Fail::Flush) {
            return Err(FAILURE);
        }
        self.recorder.record(Call::Flush(self.last.map(number_of)));
        self.recorder.moved(|at| at.destination = self.last);
        Ok(self.last)
    }

    async fn discard(&mut self) -> Result<(), FakeError> {
        self.recorder.record(Call::Discard);
        Ok(())
    }

    fn place(&self) -> String {
        "schema search".to_string()
    }

    fn start_over(&self) -> String {
        "in the destination:\n    DROP TABLE search.orders;".to_string()
    }
}

/// Why a save fails.
const DISK_FULL: &str = "disk full";

/// Keeps the state in memory, for one `State` at a time.
pub(crate) struct FakeStores {
    recorder: Recorder,
    fail: Option<Fail>,
    held: Option<Held>,
    /// What a file has that is there from the beginning.
    there: Option<Entries>,
}

struct FakeStore {
    recorder: Recorder,
    fail: Option<Fail>,
    held: Option<Held>,
    entries: Mutex<Entries>,
}

/// What each save of a position waits for, and what then comes of it.
type Held = Arc<Mutex<Receiver<Result<(), &'static str>>>>;

/// Holds back each save of a position until the test lets it go. Once this is dropped, as
/// by a test that fails, every save fails.
pub(crate) struct Gate(Sender<Result<(), &'static str>>);

impl Gate {
    /// Lets one save go, the running one or the next.
    pub(crate) fn open(&self) {
        self.0.send(Ok(())).unwrap();
    }

    /// The same, but the save fails.
    pub(crate) fn fail(&self) {
        self.0.send(Err(DISK_FULL)).unwrap();
    }
}

fn wait_at(held: &Held) -> Result<(), StoreError> {
    let let_go = held.lock().unwrap().recv_timeout(LIMIT);
    let let_go = let_go.unwrap_or(Err("the test did not let the save go"));
    let_go.map_err(|why| StoreError::Io(io::Error::other(why)))
}

/// What a store in memory holds, in the order of the tables and their keys.
pub(crate) type Entries = BTreeMap<(Table, Bytes), Bytes>;

/// Makes the changes of a save, in order.
pub(crate) fn apply(writes: &[Write], entries: &mut Entries) {
    for write in writes {
        match write {
            Write::Put { table, key, value } => {
                entries.insert((table, key.clone()), value.clone());
            }
            Write::Delete { table, key } => {
                entries.remove(&(*table, key.clone()));
            }
            Write::DeleteRange { table, from, to } => {
                entries.retain(|(of, key), _| {
                    of != table || key < from || to.as_ref().is_some_and(|to| key >= to)
                });
            }
        }
    }
}

/// What each of `keys` has in `table`.
pub(crate) fn values_of(entries: &Entries, table: Table, keys: &[Bytes]) -> Vec<Option<Bytes>> {
    let value = |key: &Bytes| entries.get(&(table, key.clone())).cloned();
    keys.iter().map(value).collect()
}

/// The first `limit` of `entries` in `table` from `from` on.
pub(crate) fn page_of(entries: &Entries, table: Table, from: &[u8], limit: usize) -> Vec<Entry> {
    let entries = entries.range((table, Bytes::copy_from_slice(from))..);
    entries
        .take_while(|((of, _), _)| *of == table)
        .take(limit)
        .map(|((_, key), value)| (key.clone(), value.clone()))
        .collect()
}

/// A `state_dir` kept by the fakes, `/srv/slip/state`.
pub(crate) fn state_dir(recorder: &Recorder, fail: Option<Fail>) -> StateDir {
    kept_by_fakes(recorder, fail, None)
}

fn kept_by_fakes(recorder: &Recorder, fail: Option<Fail>, held: Option<Held>) -> StateDir {
    let stores = FakeStores {
        recorder: recorder.clone(),
        fail,
        held,
        there: None,
    };
    StateDir::kept_by(Path::new("/srv/slip/state"), Arc::new(stores))
}

/// A state file of format 1, for a stream of this slot. It has only what is read of one.
pub(crate) fn older_state(slot: &str, pairing: [u8; 16]) -> Opened {
    let names = format!(r#"[["database","app"],["slot","{slot}"]]"#);
    let entries = [
        ("version", Bytes::from_static(&[0, 0, 0, 1])),
        ("names", names.into()),
        ("pairing", pairing.to_vec().into()),
    ];
    let entries = entries.map(|(key, value)| (("meta", key.into()), value));
    let opened = State::open(&state_dir_with(entries.into()));
    opened.unwrap().expect("the file is there")
}

/// Alters one bit in the second value of the row with this id, in the mirror with this number,
/// as a faulty disk can. The second column is an integer, and so the row is still one of its
/// table.
pub(crate) fn damage_row(file: &mut Entries, number: u32, id: i64) {
    let key = RowKey(vec![KeyValue::Int(id)]).to_bytes();
    let name = [&number.to_be_bytes()[..], &key].concat();
    let value = file.get_mut(&("mirrors", name.into()));
    let value = value.expect("the file has the row");
    let mut altered = value.to_vec();
    // The NULL bits, and the id.
    altered[1 + 8] ^= 1;
    *value = altered.into();
}

/// The text of T1 for an entry of the fakes' state file that cannot be read.
pub(crate) fn t1(entry: &str) -> String {
    format!(
        "the state file /srv/slip/state/state.redb is damaged: its entry `{entry}` cannot be read. Start slip-stream again. If it ends the same way and the file is this pipeline's, move the file aside and start once more: slip-stream then gives the steps to start over."
    )
}

/// A `state_dir` with a file that has these entries. Nobody else finds what is saved there.
pub(crate) fn state_dir_with(entries: Entries) -> StateDir {
    state_dir_from(&Recorder::new(), entries, None)
}

/// The same with these calls and failures.
fn state_dir_from(recorder: &Recorder, entries: Entries, fail: Option<Fail>) -> StateDir {
    let stores = FakeStores {
        recorder: recorder.clone(),
        fail,
        held: None,
        there: Some(entries),
    };
    StateDir::kept_by(Path::new("/srv/slip/state"), Arc::new(stores))
}

/// The state that a file with these entries holds. The destination has every flush that this
/// one has.
pub(crate) fn state_from(recorder: &Recorder, entries: Entries, fail: Option<Fail>) -> State {
    let opened = State::open(&state_dir_from(recorder, entries, fail)).unwrap();
    let Some(Opened::State(state)) = opened else {
        panic!("the file holds a state");
    };
    let saved = state.saved();
    recorder.moved(|at| {
        at.saved = Some(saved.position);
        if let FirstCopy::Written { at: written, .. } = saved.first_copy {
            at.written = Some(written);
        }
        at.saved_flush = saved.flush;
        at.flush = at.flush.max(saved.flush);
    });
    state
}

/// Brings a new pipeline's state to step 4: it has flush `flush`, and the copies, which were
/// written where it is, go live at `end`. The calls are not recorded.
pub(crate) async fn write_copies(state: &mut State, source: &FakeSource, flush: u64, end: u64) {
    let saved = state.saved().position;
    state.read_ended(saved).await.unwrap();
    state.caught_up().await.unwrap();
    source.recorder.flushed(flush);
    state.copies_written(flush, at(end)).await.unwrap();
    source.recorder.clear();
}

/// The state of a pipeline of `source` in step 3. It is saved at `saved`, and each of the
/// plan's tables has the rows with these ids in its mirror. The calls are not recorded.
pub(crate) async fn mirrored_state_at(source: &FakeSource, saved: u64, ids: &[&[i64]]) -> State {
    let mut state = read_state_at(source, saved, ids, saved).await;
    state.caught_up().await.unwrap();
    source.recorder.clear();
    state
}

/// The same in step 2, where the mirrors are right at `end`.
pub(crate) async fn read_state_at(
    source: &FakeSource,
    saved: u64,
    ids: &[&[i64]],
    end: u64,
) -> State {
    let mut state = state_at(source, saved, None).await;
    let tables = mirrored(&source.plan, state.saved());
    assert_eq!(ids.len(), tables.len(), "rows for each table");
    for (table, ids) in tables.iter().zip(ids) {
        read_rows(
            &mut state,
            table,
            batch(&table.shape.table, Op::Insert, ids),
        )
        .await;
    }
    state.read_ended(at(end)).await.unwrap();
    source.recorder.clear();
    state
}

/// Saves these rows of `table` as all that it has.
pub(super) async fn read_rows(state: &mut State, table: &Mirrored, rows: ChangeBatch) {
    let progress = Progress {
        after: RowKey::last_of(&rows).map(|key| key.to_bytes().into()),
        rows: rows.num_rows() as u64,
        done: true,
    };
    Placed::whole(table, rows, state.mirrors()).apply(state.mirrors_mut());
    state.rows_read(table.place, progress, None).await.unwrap();
}

/// Saves everything that waits, at the next position.
pub(crate) async fn save_all(state: &mut State) {
    let position = at(number_of(state.saved().position) + 1);
    state.save(position, remembered(position)).await.unwrap();
}

/// Every row in the mirror of `table`, once everything is saved.
pub(super) async fn mirror_of(state: &State, table: &Mirrored) -> ChangeBatch {
    let page = state.mirrors().page(table.place, None, usize::MAX).await;
    table.rows(&page.unwrap()).expect("they are its rows")
}

/// The state of a pipeline of `source` that is saved at `saved`, and whose destination
/// is made. The calls that make it are not recorded.
pub(crate) async fn state_at(source: &FakeSource, saved: u64, fail: Option<Fail>) -> State {
    made(unmade_state_at(source, saved, fail).await, source).await
}

/// `state_at`, with a gate that holds back each save of a position.
pub(crate) async fn held_state_at(source: &FakeSource, saved: u64) -> (State, Gate) {
    let (gate, held) = channel();
    let held = Arc::new(Mutex::new(held));
    let dir = kept_by_fakes(&source.recorder, None, Some(held));
    let state = made(new_state(source, saved, &dir).await, source).await;
    (state, Gate(gate))
}

/// Notes that the destination is made, without a record of the call.
async fn made(mut state: State, source: &FakeSource) -> State {
    state.destination_made().await.unwrap();
    source.recorder.clear();
    state
}

/// `state_at` before its destination is made.
pub(crate) async fn unmade_state_at(source: &FakeSource, saved: u64, fail: Option<Fail>) -> State {
    new_state(source, saved, &state_dir(&source.recorder, fail)).await
}

async fn new_state(source: &FakeSource, saved: u64, dir: &StateDir) -> State {
    let new = NewPipeline {
        pairing: PairingId::from_bytes([7; 16]),
        names: source.names.clone(),
        models: source.plan.recorded_models(),
        tables: source.plan.recorded_tables(),
        position: at(saved),
        records: remembered(at(saved)),
    };
    let state = State::make(dir, new).await.unwrap();
    source.recorder.clear();
    state
}

impl Stores for FakeStores {
    fn open(&self, _path: &Path) -> Result<Option<Arc<dyn Store>>, StoreError> {
        let there = self.there.clone();
        Ok(there.map(|entries| -> Arc<dyn Store> { Arc::new(self.store_of(entries)) }))
    }

    fn make(&self, _path: &Path, first: &[Write]) -> Result<Arc<dyn Store>, StoreError> {
        let store = self.store_of(Entries::new());
        self.recorder.record(Call::Make);
        store.write(first);
        Ok(Arc::new(store))
    }
}

impl FakeStores {
    fn store_of(&self, entries: Entries) -> FakeStore {
        FakeStore {
            recorder: self.recorder.clone(),
            fail: self.fail,
            held: self.held.clone(),
            entries: Mutex::new(entries),
        }
    }
}

impl FakeStore {
    fn write(&self, writes: &[Write]) {
        let mut entries = self.entries.lock().unwrap();
        apply(writes, &mut entries);
        self.recorder.files.lock().unwrap().push(entries.clone());
        let saved = put_in(writes, "meta", b"position").map(position);
        if saved.is_some() {
            // What the source remembers of it goes with it.
            assert_eq!(put_in(writes, "source", b"saved").map(position), saved);
            self.recorder.moved(|at| at.saved = saved);
        }
        let written = put_in(writes, "meta", b"written_at").map(position);
        if written.is_some() {
            self.recorder.moved(|at| at.written = written);
        }
        if let Some(flush) = put_in(writes, "meta", b"flush").map(number) {
            self.recorder.moved(|at| at.saved_flush = flush);
        }
    }
}

/// What `writes` puts under `key`.
pub(crate) fn put_in<'a>(writes: &'a [Write], table: Table, key: &[u8]) -> Option<&'a [u8]> {
    writes.iter().find_map(|write| match write {
        Write::Put {
            table: of,
            key: named,
            value,
        } if *of == table && named == key => Some(&value[..]),
        _ => None,
    })
}

/// The first value that `writes` puts into `table`.
pub(crate) fn put_into(writes: &[Write], table: Table) -> Option<&[u8]> {
    writes.iter().find_map(|write| match write {
        Write::Put {
            table: of, value, ..
        } if *of == table => Some(&value[..]),
        _ => None,
    })
}

fn position(bytes: &[u8]) -> Position {
    Position::from_bytes(bytes.try_into().unwrap())
}

fn number(bytes: &[u8]) -> u64 {
    u64::from_be_bytes(bytes.try_into().unwrap())
}

impl Store for FakeStore {
    fn get(&self, table: Table, keys: &[Bytes]) -> Result<Vec<Option<Bytes>>, StoreError> {
        if table == "mirrors" {
            self.recorder.lookups.lock().unwrap().push(keys.to_vec());
        }
        Ok(values_of(&self.entries.lock().unwrap(), table, keys))
    }

    fn page(&self, table: Table, from: &[u8], limit: usize) -> Result<Vec<Entry>, StoreError> {
        Ok(page_of(&self.entries.lock().unwrap(), table, from, limit))
    }

    fn save(&self, writes: &[Write]) -> Result<(), StoreError> {
        let meta = |key: &str| put_in(writes, "meta", key.as_bytes());
        let position = |key: &str| meta(key).map(|bytes| number_of(position(bytes)));
        let flush = meta("flush").map(number);
        if meta("pairing").is_some() {
            self.recorder.record(Call::MakeAgain);
            self.write(writes);
            return Ok(());
        }
        if let Some(made) = meta("made") {
            assert_eq!(made, [1]);
            self.recorder.record(Call::Made);
            self.write(writes);
            return Ok(());
        }
        if self.fail == Some(Fail::Save) {
            return Err(StoreError::Io(io::Error::other(DISK_FULL)));
        }
        let read = put_into(writes, "read");
        let call = match (position("position"), meta("step"), flush, read) {
            (Some(position), None, None, None) => {
                if let Some(held) = &self.held {
                    self.recorder.record(Call::BeginSave(position));
                    wait_at(held)?;
                }
                Call::Save(position)
            }
            // Whether the table is done comes first, and then its rows.
            (None, None, None, Some([0, rest @ ..])) => Call::SaveRead(number(&rest[..8])),
            (None, None, None, Some([1, rest @ ..])) => Call::SaveTableRead(number(&rest[..8])),
            (None, Some([2]), None, None) => Call::SaveReadEnd(position("mirror_end").unwrap()),
            (None, None, None, None) if meta("round").is_some() => {
                let made = self.recorder.made().into_iter();
                let rounds = made.filter(|call| matches!(call, Call::SaveReadAgain(_)));
                assert!(rounds.count() < 100, "it goes round for ever");
                Call::SaveReadAgain(position("mirror_end").unwrap())
            }
            (None, Some([3]), None, None) => Call::SaveCaughtUp,
            (None, None, Some(flush), None) => Call::SaveFill(flush),
            (None, Some([4]), Some(flush), None) => {
                Call::SaveFillEnd(flush, position("fill_end").unwrap())
            }
            other => panic!("no state saves these together: {other:?}"),
        };
        self.recorder.record(call);
        self.write(writes);
        Ok(())
    }
}

/// The names of a stream of this slot.
pub(crate) fn names(slot: &str) -> StreamNames {
    StreamNames(vec![
        ("database".to_string(), "app".to_string()),
        ("slot".to_string(), slot.to_string()),
    ])
}

/// The table the scripts change.
fn table() -> TableName {
    TableName::parse("public.orders").unwrap()
}

/// The plan of `models`, each a name and its SQL, over `tables` with one column
/// each.
pub(crate) fn plan(tables: &[&str], models: &[(&str, &str)]) -> Arc<Plan> {
    let tables = tables.iter().map(|name| TableShape {
        table: TableName::parse(name).unwrap(),
        columns: columns(),
        key: vec![0],
    });
    plan_over(tables.collect(), models)
}

/// A fake table's one column, which is its key.
fn columns() -> Vec<ColumnSpec> {
    vec![ColumnSpec {
        name: "id".to_string(),
        kind: ValueKind::Int64,
        size: None,
        source_type: None,
    }]
}

/// `op` for each row of `table` with one of these ids.
pub(crate) fn batch(table: &TableName, op: Op, ids: &[i64]) -> ChangeBatch {
    let mut builder = ChangeBatchBuilder::new(&columns(), &[0]);
    for id in ids {
        builder.push(op, &[ValueRef::Int(*id)]);
    }
    builder.finish(table)
}

/// The ids in a batch, whose first column has them.
pub(crate) fn ids(batch: &ChangeBatch) -> Vec<i64> {
    let id = |row| match batch.value(0, row) {
        ValueRef::Int(id) => id,
        other => panic!("the fake models give an id first, not {other:?}"),
    };
    (0..batch.num_rows()).map(id).collect()
}

fn id_of(key: &RowKey) -> i64 {
    match key.0[..] {
        [KeyValue::Int(id)] => id,
        _ => panic!("the fake keys are one id: {key:?}"),
    }
}

pub(crate) fn begin(commit: u64) -> Step {
    Step::Event(SourceEvent::Begin {
        commit: at(commit),
        committed_at: UNIX_EPOCH,
        id: TransactionId(commit.to_be_bytes().to_vec()),
    })
}

/// An update of the row with this id.
pub(crate) fn row(id: i64) -> Step {
    changed(Op::Upsert, id)
}

pub(crate) fn inserted(id: i64) -> Step {
    changed(Op::Insert, id)
}

fn changed(op: Op, id: i64) -> Step {
    Step::Event(SourceEvent::Changes(SourceChanges {
        batch: batch(&table(), op, &[id]),
        omitted: Vec::new(),
    }))
}

pub(crate) fn truncate() -> Step {
    Step::Event(SourceEvent::Truncate { table: table() })
}

pub(crate) fn commit(end: u64) -> Step {
    Step::Event(SourceEvent::Commit {
        end: at(end),
        committed_at: UNIX_EPOCH,
    })
}

pub(crate) fn progress(position: u64) -> Step {
    Step::Event(SourceEvent::Progress {
        position: at(position),
    })
}

pub(crate) fn after(call: Call) -> Step {
    Step::After(call)
}

pub(crate) fn wait(ms: u64) -> Step {
    Step::Wait(Duration::from_millis(ms))
}

/// A transaction of one row; `commit` is below `end`, as the source
/// contract requires.
pub(crate) fn txn(commit_at: u64, id: i64, end: u64) -> [Step; 3] {
    [begin(commit_at), row(id), commit(end)]
}
