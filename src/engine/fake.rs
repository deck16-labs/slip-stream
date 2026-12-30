//! A fake source, destination, and state store for the engine's tests: they play a
//! script and record every call, with the milliseconds since the test began. After
//! every call that moves one of the three positions, the order the slice is about is
//! asserted: the source's, then the saved one, then the destination's. So is the order of
//! the fill's flushes: the state never has one that the destination has not.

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
    RecordChange, Resume, ResumeError, Source, SourceEvent, StreamNames, TableShape, TransactionId,
};
use crate::start_over::StartsOver;
use crate::state::store::{Entry, Store, StoreError, Stores, Table, Write};
use crate::state::{NewPipeline, Opened, State, StateDir};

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
    /// The start of a fill, with the rows earlier runs read.
    BeginFill(u64),
    /// A read of this table's rows after this id, recorded when it starts.
    Read(usize, Option<i64>),
    /// This copy was given rows of the fill, the last of which has this id.
    /// `FakeDest::filled` has them all.
    FillRows(usize, i64),
    /// The destination made the fill's rows durable, with this number.
    FillFlush(u64),
    /// The state was told that the destination has that flush.
    SaveFill(u64),
    /// The destination was told that the fill ended, with this number, and where.
    FillEnd(u64, u64),
    /// The state was told the same.
    SaveFillEnd(u64, u64),
    /// The source was checked: the rows read while copying, `None` while
    /// catching up.
    Check(Option<u64>),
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
}

/// How long a test in real time waits for something before it fails.
pub(crate) const LIMIT: Duration = Duration::from_secs(20);

/// Every call, with the milliseconds since the test began, in order.
#[derive(Clone)]
pub(crate) struct Recorder {
    start: Instant,
    calls: Arc<Mutex<Vec<(u64, Call)>>>,
    positions: Arc<Mutex<Positions>>,
}

/// Where each of the three stands, once it has said so.
#[derive(Debug, Default)]
struct Positions {
    source: Option<Position>,
    /// Where the state began.
    first: Option<Position>,
    saved: Option<Position>,
    destination: Option<Position>,
    /// The last flush of the fill that the state has, and that the destination has.
    saved_flush: u64,
    flush: u64,
}

impl Recorder {
    pub(crate) fn new() -> Recorder {
        Recorder {
            start: Instant::now(),
            calls: Arc::default(),
            positions: Arc::default(),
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

    /// The destination has this flush of the fill.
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
            first,
            saved,
            destination,
            saved_flush,
            flush,
        } = *positions;
        // Before it has a position of its own, a destination is where the state began.
        let destination = destination.or(first);
        assert!(source <= saved && saved <= destination, "{positions:?}");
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
    /// Transactions from this position on, each ready at once, until a position was saved
    /// or `give_up` has come. Then one more, and the end of the stream.
    ReadyUntilSaved {
        from: u64,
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
}

/// Plays its reads to a fill, then a script of events, then waits forever.
pub(crate) struct FakeSource {
    pub(crate) names: StreamNames,
    /// The last position it was told.
    pub(crate) confirmed: Position,
    /// What `check_resume` fails with, if it does.
    pub(crate) refuses: Option<FakeError>,
    /// How long `check_resume` takes.
    pub(crate) resume_takes: Duration,
    pub(crate) plan: Arc<Plan>,
    pub(crate) script: VecDeque<Step>,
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
            until: None,
            awaited: None,
            waits_for_saves: true,
            saving: false,
            begin_takes: Duration::ZERO,
            reads: Vec::new(),
            checks: VecDeque::new(),
            fill_end: at(0),
            estimate: None,
            recorder: recorder.clone(),
        }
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

    async fn begin_fill(&mut self, rows_read: u64) -> Result<FillReport, FakeError> {
        self.recorder.record(Call::BeginFill(rows_read));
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
            }
        }
        Ok(None)
    }

    async fn read_again(
        &mut self,
        _table: usize,
        _rows: &[(RowKey, TransactionId)],
    ) -> Result<Option<ChangeBatch>, FakeError> {
        panic!("the script has no rows to read again");
    }

    async fn fill_end(&mut self) -> Result<Position, FakeError> {
        Ok(self.fill_end)
    }

    async fn check_fill(&mut self, stage: FillStage) -> Result<FillReport, FakeError> {
        self.recorder.record(Call::Check(match stage {
            FillStage::Copying { rows_read } => Some(rows_read),
            FillStage::CatchingUp => None,
        }));
        self.checks
            .pop_front()
            .unwrap_or_else(|| Ok(FillReport::default()))
    }

    async fn start(&mut self, after: Position) -> Result<(), FakeError> {
        self.recorder.record(Call::Start(number_of(after)));
        self.recorder.moved(|at| at.source = Some(after));
        Ok(())
    }

    async fn stop(&mut self) -> Result<(), FakeError> {
        panic!("the script is for one stream");
    }

    async fn next(&mut self) -> Result<Option<SourceEvent>, FakeError> {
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
                Some(Step::Event(event)) => return Ok(Some(event)),
                Some(Step::Wait(wait)) => self.until = Some(Instant::now() + wait),
                Some(Step::After(call)) => self.awaited = Some(call),
                Some(Step::ReadyUntilSaved { from, give_up }) => {
                    let mut calls = self.recorder.made().into_iter();
                    let saved = calls.any(|call| matches!(call, Call::Save(_)));
                    let end = from + 0x10;
                    let then = match saved || Instant::now() >= give_up {
                        true => Step::End,
                        false => Step::ReadyUntilSaved { from: end, give_up },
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
        self.saving = false;
        self.recorder.record(Call::Confirm(number_of(position)));
        self.recorder.moved(|at| at.source = Some(position));
    }

    async fn shutdown(self) {}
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
    /// Every save of a position, or of how far the fill is.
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
            }),
            filled: Vec::new(),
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

/// A `state_dir` with a file that has these entries. Nobody else finds what is saved there.
pub(crate) fn state_dir_with(entries: Entries) -> StateDir {
    let stores = FakeStores {
        recorder: Recorder::new(),
        fail: None,
        held: None,
        there: Some(entries),
    };
    StateDir::kept_by(Path::new("/srv/slip/state"), Arc::new(stores))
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
        apply(writes, &mut self.entries.lock().unwrap());
        let saved = put_in(writes, "meta", b"position").map(position);
        if saved.is_some() {
            // What the source remembers of it goes with it.
            assert_eq!(put_in(writes, "source", b"saved").map(position), saved);
            // Only the write that makes the state has this one.
            let first = put_in(writes, "meta", b"first").map(position);
            self.recorder.moved(|at| {
                at.first = first.or(at.first);
                at.saved = saved;
            });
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

fn position(bytes: &[u8]) -> Position {
    Position::from_bytes(bytes.try_into().unwrap())
}

fn number(bytes: &[u8]) -> u64 {
    u64::from_be_bytes(bytes.try_into().unwrap())
}

impl Store for FakeStore {
    fn get(&self, table: Table, keys: &[Bytes]) -> Result<Vec<Option<Bytes>>, StoreError> {
        Ok(values_of(&self.entries.lock().unwrap(), table, keys))
    }

    fn page(&self, table: Table, from: &[u8], limit: usize) -> Result<Vec<Entry>, StoreError> {
        Ok(page_of(&self.entries.lock().unwrap(), table, from, limit))
    }

    fn save(&self, writes: &[Write]) -> Result<(), StoreError> {
        let made_again = put_in(writes, "meta", b"pairing").is_some();
        let saved = put_in(writes, "meta", b"position").map(position);
        let flush = put_in(writes, "meta", b"flush").map(number);
        let fill_end = put_in(writes, "meta", b"fill_end").map(position);
        let call = match (saved, flush, fill_end) {
            _ if made_again => Call::MakeAgain,
            (None, None, None) => {
                assert_eq!(put_in(writes, "meta", b"made"), Some(&[1][..]));
                Call::Made
            }
            _ if self.fail == Some(Fail::Save) => {
                return Err(StoreError::Io(io::Error::other(DISK_FULL)));
            }
            (Some(position), None, None) => {
                let position = number_of(position);
                if let Some(held) = &self.held {
                    self.recorder.record(Call::BeginSave(position));
                    wait_at(held)?;
                }
                Call::Save(position)
            }
            (None, Some(flush), None) => Call::SaveFill(flush),
            (None, Some(flush), Some(end)) => Call::SaveFillEnd(flush, number_of(end)),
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
fn batch(table: &TableName, op: Op, ids: &[i64]) -> ChangeBatch {
    let mut builder = ChangeBatchBuilder::new(&columns(), &[0]);
    for id in ids {
        builder.push(op, &[ValueRef::Int(*id)]);
    }
    builder.finish(table)
}

/// The ids in a model's batch, whose first column has them.
fn ids(batch: &ChangeBatch) -> Vec<i64> {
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
