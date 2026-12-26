//! A fake source and destination for the engine's tests: they play a script
//! and record every call, with the milliseconds since the test began.

use std::collections::VecDeque;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::time::Instant;

use crate::change::{ChangeBatch, ChangeBatchBuilder, ColumnSpec, Op, ValueKind, ValueRef};
use crate::config::TableName;
use crate::dest::Destination;
use crate::fill::{FillReport, FillStage, KeyValue, Opened, RowKey};
use crate::position::Position;
use crate::source::{Source, SourceEvent, StreamIdentity, TableShape};

/// What the fake source and destination were asked to do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Call {
    /// The start of a fill, with the rows earlier runs copied.
    BeginFill(u64),
    /// A read of the rows after this id, recorded when it starts.
    Read(Option<i64>),
    /// A batch of the fill, whose last row has this id.
    FillRows(i64),
    /// The destination was told where the fill ended.
    FillEnd(u64),
    /// The source was checked: the rows copied while copying, `None` while
    /// catching up.
    Check(Option<u64>),
    /// A batch holding the row with this id.
    Changes(i64),
    Truncate,
    Commit(u64),
    Progress(u64),
    /// A flush, whether it was to be confirmed, and the position it reported durable.
    Flush(bool, Option<u64>),
    /// A stop inside a transaction.
    Discard,
    /// The source was told this position is durable.
    Confirm(u64),
}

/// Every call, with the milliseconds since the test began, in order.
#[derive(Clone)]
pub(super) struct Recorder {
    start: Instant,
    calls: Arc<Mutex<Vec<(u64, Call)>>>,
}

impl Recorder {
    pub(super) fn new() -> Recorder {
        Recorder {
            start: Instant::now(),
            calls: Arc::default(),
        }
    }

    pub(super) fn record(&self, call: Call) {
        let ms = self.start.elapsed().as_millis() as u64;
        self.calls.lock().unwrap().push((ms, call));
    }

    pub(super) fn calls(&self) -> Vec<(u64, Call)> {
        self.calls.lock().unwrap().clone()
    }
}

#[derive(Debug)]
pub(super) struct FakeError;

impl fmt::Display for FakeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("fake failure")
    }
}

impl std::error::Error for FakeError {}

pub(super) enum Step {
    Event(SourceEvent),
    /// Nothing arrives for this long.
    Wait(Duration),
}

pub(super) enum ReadStep {
    /// A read returns the rows with these ids.
    Rows(Vec<i64>),
    /// The read that reaches this takes this much longer.
    Wait(Duration),
}

/// Plays its reads to a fill, then a script of events, then waits forever.
pub(super) struct FakeSource {
    pub(super) identity: StreamIdentity,
    pub(super) shape: TableShape,
    pub(super) script: VecDeque<Step>,
    /// Kept across cancelled `next` calls, so a wait is never restarted.
    pub(super) until: Option<Instant>,
    /// How long `begin_fill` takes.
    pub(super) begin_takes: Duration,
    /// Once empty, a read finds no rows.
    pub(super) reads: VecDeque<ReadStep>,
    /// What each check gives, in order; once empty, an empty report.
    pub(super) checks: VecDeque<Result<FillReport, FakeError>>,
    pub(super) fill_end: Position,
    pub(super) estimate: Option<u64>,
    pub(super) recorder: Recorder,
}

impl FakeSource {
    /// A source confirmed at `confirmed` that has no rows and no events.
    pub(super) fn new(recorder: &Recorder, confirmed: u64) -> FakeSource {
        FakeSource {
            identity: StreamIdentity {
                names: vec![("table", table().to_string())],
                timeline: 1,
                confirmed: Position(confirmed),
                head: Position(confirmed),
            },
            shape: TableShape {
                table: table(),
                columns: columns(),
                key: vec![0],
            },
            script: VecDeque::new(),
            until: None,
            begin_takes: Duration::ZERO,
            reads: VecDeque::new(),
            checks: VecDeque::new(),
            fill_end: Position(0),
            estimate: None,
            recorder: recorder.clone(),
        }
    }
}

impl Source for FakeSource {
    type Error = FakeError;

    fn identity(&self) -> &StreamIdentity {
        &self.identity
    }

    fn shape(&self) -> &TableShape {
        &self.shape
    }

    fn estimated_rows(&self) -> Option<u64> {
        self.estimate
    }

    async fn begin_fill(&mut self, rows_copied: u64) -> Result<FillReport, FakeError> {
        self.recorder.record(Call::BeginFill(rows_copied));
        if !self.begin_takes.is_zero() {
            tokio::time::sleep(self.begin_takes).await;
        }
        Ok(FillReport::default())
    }

    async fn read_rows(
        &mut self,
        after: Option<&RowKey>,
    ) -> Result<Option<ChangeBatch>, FakeError> {
        self.recorder.record(Call::Read(after.map(id_of)));
        while let Some(step) = self.reads.pop_front() {
            match step {
                ReadStep::Rows(ids) => return Ok(Some(batch(&ids))),
                ReadStep::Wait(wait) => tokio::time::sleep(wait).await,
            }
        }
        Ok(None)
    }

    async fn fill_end(&mut self) -> Result<Position, FakeError> {
        Ok(self.fill_end)
    }

    async fn check_fill(&mut self, stage: FillStage) -> Result<FillReport, FakeError> {
        self.recorder.record(Call::Check(match stage {
            FillStage::Copying { rows_copied } => Some(rows_copied),
            FillStage::CatchingUp => None,
        }));
        self.checks
            .pop_front()
            .unwrap_or_else(|| Ok(FillReport::default()))
    }

    async fn start(&mut self, _after: Option<Position>) -> Result<(), FakeError> {
        Ok(())
    }

    async fn next(&mut self) -> Result<Option<SourceEvent>, FakeError> {
        loop {
            if let Some(until) = self.until {
                tokio::time::sleep_until(until).await;
                self.until = None;
            }
            match self.script.pop_front() {
                Some(Step::Event(event)) => return Ok(Some(event)),
                Some(Step::Wait(wait)) => self.until = Some(Instant::now() + wait),
                None => std::future::pending().await,
            }
        }
    }

    fn confirm(&mut self, position: Position) {
        self.recorder.record(Call::Confirm(position.0));
    }

    async fn shutdown(self) {}
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Fail {
    Commit,
    Flush,
}

/// Records what it receives; `flush` reports the last marker, as the
/// change file does.
pub(super) struct FakeDest {
    pub(super) recorder: Recorder,
    pub(super) last: Option<Position>,
    pub(super) fail: Option<Fail>,
}

impl Destination for FakeDest {
    type Error = FakeError;

    async fn open(
        &mut self,
        _identity: &StreamIdentity,
        _table: &TableShape,
    ) -> Result<Opened, FakeError> {
        Ok(Opened::Current {
            position: self.last,
        })
    }

    async fn fill_rows(&mut self, batch: &ChangeBatch, after: &RowKey) -> Result<(), FakeError> {
        assert_eq!(RowKey::last_of(batch).as_ref(), Some(after));
        self.recorder.record(Call::FillRows(id_of(after)));
        Ok(())
    }

    async fn fill_end(&mut self, end: Position) -> Result<(), FakeError> {
        self.recorder.record(Call::FillEnd(end.0));
        Ok(())
    }

    async fn changes(&mut self, batch: &ChangeBatch) -> Result<(), FakeError> {
        let ValueRef::Int(id) = batch.value(0, 0) else {
            panic!("the fake batches hold one id");
        };
        self.recorder.record(Call::Changes(id));
        Ok(())
    }

    async fn truncate(&mut self, _table: &TableName) -> Result<(), FakeError> {
        self.recorder.record(Call::Truncate);
        Ok(())
    }

    async fn commit(&mut self, end: Position, _committed_at: SystemTime) -> Result<(), FakeError> {
        if self.fail == Some(Fail::Commit) {
            return Err(FakeError);
        }
        self.recorder.record(Call::Commit(end.0));
        self.last = Some(end);
        Ok(())
    }

    async fn progress(&mut self, position: Position) -> Result<(), FakeError> {
        self.recorder.record(Call::Progress(position.0));
        self.last = Some(position);
        Ok(())
    }

    async fn flush(&mut self, confirm: bool) -> Result<Option<Position>, FakeError> {
        if self.fail == Some(Fail::Flush) {
            return Err(FakeError);
        }
        self.recorder
            .record(Call::Flush(confirm, self.last.map(|p| p.0)));
        Ok(self.last)
    }

    async fn discard(&mut self) -> Result<(), FakeError> {
        self.recorder.record(Call::Discard);
        Ok(())
    }
}

pub(super) fn table() -> TableName {
    TableName::parse("public.orders").unwrap()
}

/// The fake table's one column, which is its key.
fn columns() -> Vec<ColumnSpec> {
    vec![ColumnSpec {
        name: "id".to_string(),
        kind: ValueKind::Int64,
        source_type: None,
    }]
}

/// Upserts of the rows with these ids.
fn batch(ids: &[i64]) -> ChangeBatch {
    let mut builder = ChangeBatchBuilder::new(&columns(), &[0]);
    for id in ids {
        builder.push(Op::Upsert, &[ValueRef::Int(*id)]);
    }
    builder.finish(&table())
}

/// The key of the row with this id.
pub(super) fn key(id: i64) -> RowKey {
    RowKey(vec![KeyValue::Int(id)])
}

fn id_of(key: &RowKey) -> i64 {
    match key.0[..] {
        [KeyValue::Int(id)] => id,
        _ => panic!("the fake keys are one id: {key:?}"),
    }
}

pub(super) fn begin(commit: u64) -> Step {
    Step::Event(SourceEvent::Begin {
        commit: Position(commit),
        committed_at: UNIX_EPOCH,
    })
}

pub(super) fn row(id: i64) -> Step {
    Step::Event(SourceEvent::Changes(batch(&[id])))
}

pub(super) fn truncate() -> Step {
    Step::Event(SourceEvent::Truncate { table: table() })
}

pub(super) fn commit(end: u64) -> Step {
    Step::Event(SourceEvent::Commit {
        end: Position(end),
        committed_at: UNIX_EPOCH,
    })
}

pub(super) fn progress(position: u64) -> Step {
    Step::Event(SourceEvent::Progress {
        position: Position(position),
    })
}

pub(super) fn wait(ms: u64) -> Step {
    Step::Wait(Duration::from_millis(ms))
}

/// A transaction of one row; `commit` is below `end`, as the source
/// contract requires.
pub(super) fn txn(commit_at: u64, id: i64, end: u64) -> [Step; 3] {
    [begin(commit_at), row(id), commit(end)]
}
