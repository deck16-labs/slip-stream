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
use crate::fill::{FillReport, FillRows, FillStage, KeyValue, Opened, RowKey};
use crate::model::{Plan, plan_over};
use crate::position::Position;
use crate::source::{
    RecordChange, Resume, ResumeError, Source, SourceEvent, StreamIdentity, TableShape,
};
use crate::start_over::StartsOver;

/// What the fake source and destination were asked to do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Call {
    /// The start of a fill, with the rows earlier runs read.
    BeginFill(u64),
    /// A read of this table's rows after this id, recorded when it starts.
    Read(usize, Option<i64>),
    /// The destination was given a read of this table, whose last row has this
    /// id. `FakeDest::filled` has the rest of it.
    FillRows(usize, i64),
    /// The destination was told that every row of this table is read.
    TableFilled(usize),
    /// The destination was told where the fill ended.
    FillEnd(u64),
    /// The source was checked: the rows read while copying, `None` while
    /// catching up.
    Check(Option<u64>),
    /// A batch for this model, whose first row has this id.
    Changes(usize, i64),
    /// A truncate of this model.
    Truncate(usize),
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

impl StartsOver for FakeError {
    fn starts_over(&self) -> bool {
        false
    }
}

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
    pub(super) plan: Arc<Plan>,
    pub(super) script: VecDeque<Step>,
    /// Kept across cancelled `next` calls, so a wait is never restarted.
    pub(super) until: Option<Instant>,
    /// How long `begin_fill` takes.
    pub(super) begin_takes: Duration,
    /// Each table's reads. Once they are empty, a read finds no rows.
    pub(super) reads: Vec<VecDeque<ReadStep>>,
    /// What each check gives, in order; once empty, an empty report.
    pub(super) checks: VecDeque<Result<FillReport, FakeError>>,
    pub(super) fill_end: Position,
    pub(super) estimate: Option<u64>,
    pub(super) recorder: Recorder,
}

impl FakeSource {
    /// A source of one table and one model, confirmed at `confirmed`, that has
    /// no rows and no events.
    pub(super) fn new(recorder: &Recorder, confirmed: u64) -> FakeSource {
        FakeSource {
            identity: StreamIdentity {
                names: vec![("slot", "slot_a".to_string())],
                timeline: 1,
                confirmed: Position(confirmed),
                head: Position(confirmed),
            },
            plan: plan(&["orders"], &[("orders", "select id from orders")]),
            script: VecDeque::new(),
            until: None,
            begin_takes: Duration::ZERO,
            reads: Vec::new(),
            checks: VecDeque::new(),
            fill_end: Position(0),
            estimate: None,
            recorder: recorder.clone(),
        }
    }
}

impl Source for FakeSource {
    type Error = FakeError;

    fn start_over(&self) -> String {
        String::new()
    }

    fn identity(&self) -> &StreamIdentity {
        &self.identity
    }

    fn begin(&mut self) -> (Position, Vec<RecordChange>) {
        (self.identity.confirmed, Vec::new())
    }

    fn remember(&mut self, _saved: Position) -> Vec<RecordChange> {
        Vec::new()
    }

    async fn check_resume(&mut self, _resume: &Resume<'_>) -> Result<(), ResumeError<FakeError>> {
        Ok(())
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
    /// What each `fill_rows` brought.
    pub(super) filled: Vec<Filled>,
}

/// What a `fill_rows` brought besides its table and key.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Filled {
    pub(super) rows_read: u64,
    pub(super) table_rows: u64,
    /// Each model with the ids it was given.
    pub(super) writes: Vec<(usize, Vec<i64>)>,
}

impl FakeDest {
    /// A destination that holds everything up to `last`.
    pub(super) fn new(recorder: &Recorder, last: Option<Position>) -> FakeDest {
        FakeDest {
            recorder: recorder.clone(),
            last,
            fail: None,
            filled: Vec::new(),
        }
    }
}

impl Destination for FakeDest {
    type Error = FakeError;

    async fn open(
        &mut self,
        _identity: &StreamIdentity,
        _plan: &Arc<Plan>,
    ) -> Result<Opened, FakeError> {
        Ok(Opened::Current {
            position: self.last,
        })
    }

    async fn fill_rows(&mut self, rows: &FillRows<'_>) -> Result<(), FakeError> {
        self.recorder
            .record(Call::FillRows(rows.table, id_of(rows.after)));
        self.filled.push(Filled {
            rows_read: rows.rows_read,
            table_rows: rows.table_rows,
            writes: rows
                .writes
                .iter()
                .map(|(model, batch)| (*model, ids(batch)))
                .collect(),
        });
        Ok(())
    }

    async fn table_filled(&mut self, table: usize) -> Result<(), FakeError> {
        self.recorder.record(Call::TableFilled(table));
        Ok(())
    }

    async fn fill_end(&mut self, end: Position) -> Result<(), FakeError> {
        self.recorder.record(Call::FillEnd(end.0));
        Ok(())
    }

    async fn changes(&mut self, model: usize, batch: &ChangeBatch) -> Result<(), FakeError> {
        self.recorder.record(Call::Changes(model, ids(batch)[0]));
        Ok(())
    }

    async fn truncate(&mut self, model: usize) -> Result<(), FakeError> {
        self.recorder.record(Call::Truncate(model));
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

    fn start_over(&self) -> String {
        String::new()
    }
}

/// The table the scripts change.
fn table() -> TableName {
    TableName::parse("public.orders").unwrap()
}

/// The plan of `models`, each a name and its SQL, over `tables` with one column
/// each.
pub(super) fn plan(tables: &[&str], models: &[(&str, &str)]) -> Arc<Plan> {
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

/// An update of the row with this id.
pub(super) fn row(id: i64) -> Step {
    Step::Event(SourceEvent::Changes(batch(&table(), Op::Upsert, &[id])))
}

pub(super) fn inserted(id: i64) -> Step {
    Step::Event(SourceEvent::Changes(batch(&table(), Op::Insert, &[id])))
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
