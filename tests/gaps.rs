//! A run that dies in the gap between two steps that belong together: the destination has
//! something that the state file does not have yet, or the state file has a position that
//! the slot was not told. A kill at random rarely falls there. So the first run goes in this
//! process, with a source and a destination that fail on purpose right at the gap, and then
//! the binary has to go on from what it left. The files are closed as after any error:
//! `tests/kill.rs` kills the process itself.
//!
//! The same runs can keep an earlier state of the file, which is then put back: the next start
//! has to end right with it, or to refuse it.

mod support;

use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use serde_json::Value;
use slip_stream::change::{BATCH_ROWS, ChangeBatch};
use slip_stream::dest::jsonl::JsonlFile;
use slip_stream::dest::jsonl::lines::{Made, parse_header};
use slip_stream::dest::postgres::PostgresDest;
use slip_stream::dest::{Destination, Found, OpenError, Opening, Reached};
use slip_stream::engine::Timings;
use slip_stream::fill::{FillReport, FillStage, KeyValue, RowKey};
use slip_stream::model::Plan;
use slip_stream::position::Position;
use slip_stream::run::run_with;
use slip_stream::source::postgres::PostgresSource;
use slip_stream::source::{
    RecordChange, Resume, ResumeError, Source, SourceEvent, StreamNames, TransactionId,
};
use slip_stream::start_over::StartsOver;
use slip_stream::state::{FirstCopy, State, StateDir};
use support::copy::{Rows, copy_rows, hidden, progress, source_rows, wait_rows};
use support::pg::PgServer;
use support::stream::{
    Slot, StreamFixture, complete_lines, confirmed_flush_lsn, copied_before, filled_ids,
    follow_steps, open_state, position_in, replay, run_sql, transactions, wait_schema_unlocked,
    wait_slot_inactive, wal_position, written_at,
};
use support::{DestinationKind, Pipeline, SourceKind, assert_no_secrets};

/// The most any wait takes; a passing test is done long before.
const TIMEOUT: Duration = Duration::from_secs(30);

/// The rows each table holds before its slot is made, with the ids 1 to this.
const ROWS: i64 = 2500;
/// The pages of a table's mirror, before the one that has no more rows.
const PAGES: u64 = (ROWS as u64).div_ceil(BATCH_ROWS as u64);

/// Where a pipeline writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum To {
    File,
    Postgres,
}

/// Where the first run dies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Gap {
    /// The destination has its copies, and the state does not know.
    Open,
    /// The mirrors are at a position that the slot was not told.
    ConfirmMirrors,
    /// The destination has a flush of the first copy that the state has not: the very first,
    /// the one that ends the first table, and the one that ends them all.
    FillFlush,
    TableEnd,
    FillEnd,
    /// It is at a position before the fill's end, so its copies are not live yet.
    BeforeLive,
    /// It is at a position that the state is not at: with the flush that gives the copies
    /// their names, and with a later one, when the state has the fill's end.
    GoLive,
    Flush,
    /// The state is at a position that the slot was not told, but only earlier ones.
    Confirm,
}

/// When the state file is copied beside itself, to be put back once the run is dead.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Older {
    /// Nothing is read yet.
    Reading,
    /// The mirrors begin to catch up.
    CatchingUp,
    /// They are current, and none of the copies' rows is flushed.
    Writing,
    /// Every row is flushed, and the end of that is not.
    AllWritten,
}

/// A call that a run can die at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Call {
    Open,
    /// Only before the copies are written.
    ConfirmMirrors,
    FillFlush,
    FillEnd,
    /// The end of a transaction, which is flushed at once.
    BeforeLive,
    /// Only a flush at or past the fill's end counts.
    GoLive,
    /// Only a flush that begins when the state is at or past the fill's end counts. Saves
    /// run beside the stream, so there can be others between `GoLive` and this one.
    Flush,
    /// Only once the copies are written.
    Confirm,
}

impl Gap {
    /// The call that the run dies at, and which one of them it is.
    fn call(self) -> (Call, u64) {
        match self {
            Gap::Open => (Call::Open, 1),
            // `next` waits for it, or the mirrors could be current by then.
            Gap::ConfirmMirrors => (Call::ConfirmMirrors, 1),
            Gap::FillFlush => (Call::FillFlush, 1),
            // One after each page, and this one.
            Gap::TableEnd => (Call::FillFlush, PAGES + 1),
            Gap::FillEnd => (Call::FillEnd, 1),
            Gap::BeforeLive => (Call::BeforeLive, 1),
            Gap::GoLive => (Call::GoLive, 1),
            Gap::Flush => (Call::Flush, 1),
            // One comes with most flushes, so about every 100 ms, and slip-stream sends the
            // last one to the slot once a second.
            Gap::Confirm => (Call::Confirm, 20),
        }
    }
}

/// Why a call of a wrapped side fails.
#[derive(Debug)]
enum Broken<E> {
    /// The run dies here.
    Died,
    /// The side's own error.
    Real(E),
}

impl<E: fmt::Display> fmt::Display for Broken<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Broken::Died => f.write_str("the run has died"),
            Broken::Real(error) => error.fmt(f),
        }
    }
}

impl<E: std::error::Error> std::error::Error for Broken<E> {}

impl<E: StartsOver> StartsOver for Broken<E> {
    fn starts_over(&self) -> bool {
        match self {
            Broken::Died => false,
            Broken::Real(error) => error.starts_over(),
        }
    }
}

/// A source or a destination that passes every call on, until the run is to die.
struct Dying<T> {
    side: T,
    call: Call,
    /// How many of these calls are still to come, the one it dies at included.
    left: u64,
    /// The destination's: where the first copy ended, once it has.
    fill_end: Option<Position>,
    /// The source's: whether the mirrors are current, and whether they have a transaction.
    mirrored: bool,
    has_one: bool,
    shared: Shared,
}

/// Shared by the two sides of a run.
#[derive(Clone)]
struct Shared {
    /// The last position that the source was told, which the state then has.
    told: Arc<Mutex<Option<Position>>>,
    /// The state file, and when it is copied. The slot is told nothing by such a run, because
    /// it would be past the copy.
    keeps: Option<(Older, PathBuf)>,
    /// How many transactions the test has made.
    made: Arc<AtomicUsize>,
}

/// Where a copy of the state file at `path` is.
fn kept(path: &Path) -> PathBuf {
    path.with_extension("older")
}

impl<T> Dying<T> {
    fn at(gap: Gap, side: T, shared: &Shared) -> Dying<T> {
        let (call, left) = gap.call();
        Dying {
            side,
            call,
            left,
            fill_end: None,
            mirrored: false,
            has_one: false,
            shared: shared.clone(),
        }
    }

    /// Copies the state file, if that is to be done `now` for the first time.
    fn keep(&self, now: Older) {
        if let Some((older, path)) = &self.shared.keeps
            && *older == now
            && !kept(path).exists()
        {
            fs::copy(path, kept(path)).unwrap();
        }
    }

    /// Whether the run dies at this `call`, or is dead already.
    fn dies_at(&mut self, call: Call) -> bool {
        if self.call == call {
            self.left = self.left.saturating_sub(1);
        }
        self.left == 0
    }

    /// The end of a `call` that succeeded.
    fn after<E>(&mut self, call: Call) -> Result<(), Broken<E>> {
        match self.dies_at(call) {
            true => Err(Broken::Died),
            false => Ok(()),
        }
    }
}

impl<D: Destination + Send> Destination for Dying<D> {
    type Error = Broken<D::Error>;

    async fn look(&mut self) -> Result<Option<Found<Self::Error>>, Self::Error> {
        let found = self.side.look().await.map_err(Broken::Real)?;
        Ok(found.map(|Found { names, pairing }| Found {
            names,
            pairing: pairing.map_err(Broken::Real),
        }))
    }

    async fn check(&mut self, opening: &Opening<'_>) -> Result<Reached, OpenError<Self::Error>> {
        let checked = self.side.check(opening).await;
        checked.map_err(|error| match error {
            OpenError::Column(refused) => OpenError::Column(refused),
            OpenError::Other(error) => OpenError::Other(Broken::Real(error)),
        })
    }

    async fn open(&mut self, opening: &Opening<'_>) -> Result<(), Self::Error> {
        self.side.open(opening).await.map_err(Broken::Real)?;
        self.after(Call::Open)
    }

    async fn fill_rows(&mut self, writes: &[(usize, ChangeBatch)]) -> Result<(), Self::Error> {
        self.side.fill_rows(writes).await.map_err(Broken::Real)
    }

    async fn fill_flush(&mut self, number: u64) -> Result<(), Self::Error> {
        self.keep(Older::Writing);
        self.side.fill_flush(number).await.map_err(Broken::Real)?;
        self.after(Call::FillFlush)
    }

    async fn fill_end(&mut self, number: u64, end: Position) -> Result<(), Self::Error> {
        self.keep(Older::AllWritten);
        let ended = self.side.fill_end(number, end).await;
        ended.map_err(Broken::Real)?;
        self.fill_end = Some(end);
        self.after(Call::FillEnd)
    }

    async fn changes(&mut self, copy: usize, batch: &ChangeBatch) -> Result<(), Self::Error> {
        self.side.changes(copy, batch).await.map_err(Broken::Real)
    }

    async fn truncate(&mut self, copy: usize) -> Result<(), Self::Error> {
        self.side.truncate(copy).await.map_err(Broken::Real)
    }

    async fn commit(&mut self, end: Position, at: SystemTime) -> Result<(), Self::Error> {
        self.side.commit(end, at).await.map_err(Broken::Real)?;
        if self.call == Call::BeforeLive {
            self.side.flush().await.map_err(Broken::Real)?;
        }
        self.after(Call::BeforeLive)
    }

    async fn progress(&mut self, position: Position) -> Result<(), Self::Error> {
        self.side.progress(position).await.map_err(Broken::Real)
    }

    async fn flush(&mut self) -> Result<Option<Position>, Self::Error> {
        let told = *self.shared.told.lock().unwrap();
        let position = self.side.flush().await.map_err(Broken::Real)?;
        if self.fill_end.is_some() && position >= self.fill_end {
            self.after(Call::GoLive)?;
        }
        if self.fill_end.is_some() && told >= self.fill_end {
            self.after(Call::Flush)?;
        }
        Ok(position)
    }

    async fn discard(&mut self) -> Result<(), Self::Error> {
        self.side.discard().await.map_err(Broken::Real)
    }

    fn place(&self) -> String {
        self.side.place()
    }

    fn start_over(&self) -> String {
        self.side.start_over()
    }
}

impl<S: Source + Send> Source for Dying<S> {
    type Error = Broken<S::Error>;

    fn start_over(&self) -> String {
        self.side.start_over()
    }

    fn names(&self) -> &StreamNames {
        self.side.names()
    }

    fn show(&self, position: Position) -> String {
        self.side.show(position)
    }

    fn begin(&mut self) -> (Position, Vec<RecordChange>) {
        self.side.begin()
    }

    fn remember(&mut self, saved: Position) -> Vec<RecordChange> {
        self.side.remember(saved)
    }

    async fn check_resume(&mut self, resume: &Resume<'_>) -> Result<(), ResumeError<Self::Error>> {
        let checked = self.side.check_resume(resume).await;
        checked.map_err(|error| match error {
            ResumeError::Source(error) => ResumeError::Source(Broken::Real(error)),
            ResumeError::State(error) => ResumeError::State(error),
        })
    }

    fn plan(&self) -> &Arc<Plan> {
        self.side.plan()
    }

    fn estimated_rows(&self, table: usize) -> Option<u64> {
        Source::estimated_rows(&self.side, table)
    }

    async fn begin_fill(&mut self, stage: FillStage) -> Result<FillReport, Self::Error> {
        self.mirrored = matches!(stage, FillStage::Writing { .. });
        self.keep(Older::Reading);
        let begun = Source::begin_fill(&mut self.side, stage).await;
        begun.map_err(Broken::Real)
    }

    async fn read_rows(
        &mut self,
        table: usize,
        after: Option<&RowKey>,
    ) -> Result<Option<ChangeBatch>, Self::Error> {
        let rows = Source::read_rows(&mut self.side, table, after).await;
        rows.map_err(Broken::Real)
    }

    async fn read_again(
        &mut self,
        table: usize,
        rows: &[(RowKey, TransactionId)],
    ) -> Result<Option<ChangeBatch>, Self::Error> {
        let rows = self.side.read_again(table, rows).await;
        rows.map_err(Broken::Real)
    }

    async fn shown(&mut self) -> Result<Option<Position>, Self::Error> {
        self.side.shown().await.map_err(Broken::Real)
    }

    async fn fill_end(&mut self) -> Result<Position, Self::Error> {
        if self.call == Call::BeforeLive && self.mirrored {
            // The first of these may be in the mirrors. So two come after them, and the end of
            // the one before the last is before the fill's.
            let made = self.shared.made.load(Ordering::SeqCst);
            while self.shared.made.load(Ordering::SeqCst) < made + 3 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        let end = Source::fill_end(&mut self.side).await;
        end.map_err(Broken::Real)
    }

    async fn check_fill(&mut self, stage: FillStage) -> Result<FillReport, Self::Error> {
        let checked = Source::check_fill(&mut self.side, stage).await;
        checked.map_err(Broken::Real)
    }

    async fn start(&mut self, after: Position) -> Result<(), Self::Error> {
        self.keep(Older::CatchingUp);
        self.side.start(after).await.map_err(Broken::Real)
    }

    async fn stop(&mut self) -> Result<(), Self::Error> {
        self.side.stop().await.map_err(Broken::Real)
    }

    /// Dead once a confirmation was dropped.
    async fn next(&mut self) -> Result<Option<SourceEvent>, Self::Error> {
        if self.left == 0 {
            return Err(Broken::Died);
        }
        if self.call == Call::ConfirmMirrors && self.has_one {
            std::future::pending::<()>().await;
        }
        let event = self.side.next().await.map_err(Broken::Real)?;
        self.has_one |= matches!(event, Some(SourceEvent::Commit { .. }));
        Ok(event)
    }

    fn confirm(&mut self, position: Position) {
        *self.shared.told.lock().unwrap() = Some(position);
        let call = match self.mirrored {
            true => Call::Confirm,
            false => Call::ConfirmMirrors,
        };
        if !self.dies_at(call) && self.shared.keeps.is_none() {
            self.side.confirm(position);
        }
    }

    async fn shutdown(self) {
        self.side.shutdown().await;
    }
}

/// Runs `pipeline` in this process until it dies at `gap`, and gives the error it ends with.
async fn run_until(gap: Gap, pipeline: Pipeline, shared: Shared) -> String {
    let SourceKind::Postgres(config) = &pipeline.source.kind;
    let source = PostgresSource::connect(config, &pipeline.models).await;
    let source = Dying::at(gap, source.unwrap(), &shared);
    // Every page is a flush of its own, and a save is due with every flush and with every
    // transaction of the mirrors.
    let timings = Timings {
        fill_flush_every: Duration::ZERO,
        confirm_every: Duration::ZERO,
        ..Timings::default()
    };
    let dir = StateDir::new(&pipeline.state_dir);
    let state = State::open(&dir).unwrap();
    let stop = std::future::pending();
    let ended = match &pipeline.destination.kind {
        DestinationKind::Jsonl { path } => {
            let dest = Dying::at(gap, JsonlFile::lock(path).unwrap(), &shared);
            run_with(source, dest, &dir, state, timings, stop).await
        }
        DestinationKind::Postgres(config) => {
            let copies: Vec<String> = pipeline.models.iter().map(|m| m.name.clone()).collect();
            let dest = PostgresDest::connect(config, &copies).await.unwrap();
            let dest = Dying::at(gap, dest, &shared);
            run_with(source, dest, &dir, state, timings, stop).await
        }
    };
    ended.expect_err("the run dies").to_string()
}

/// A pipeline of two tables, `name` and `{name}_b`, each with a model of its name.
struct Pipe {
    server: &'static PgServer,
    to: To,
    name: String,
    f: StreamFixture,
    _slot: Slot,
    writer: postgres::Client,
    /// The source's position before and after each transaction that was made.
    made: Vec<(Position, Position)>,
    /// How many these are, for the run.
    count: Arc<AtomicUsize>,
}

impl Pipe {
    fn new(to: To, name: &str) -> Pipe {
        let server = PgServer::shared();
        let name = format!("{name}_{to:?}").to_lowercase();
        let mut writer = server.admin();
        for table in [name.clone(), format!("{name}_b")] {
            let make = format!(
                "create table {table} (id bigint primary key, note text);
                 insert into {table} select g, 'row ' || g from generate_series(1, {ROWS}) g;"
            );
            run_sql(&mut writer, &make).unwrap();
        }
        let publish = format!("create publication {name} for table {name}, {name}_b");
        run_sql(&mut writer, &publish).unwrap();
        let slot = Slot::logical(server, &name);
        let mut f = match to {
            To::File => StreamFixture::new(server, &name, &name, &name),
            To::Postgres => StreamFixture::postgres(server, &name, &name, &name, &name),
        };
        let [(a, a_sql), (b, b_sql)] = models(&name);
        f.with_models(&[(&a, &a_sql), (&b, &b_sql)]);
        Pipe {
            server,
            to,
            name,
            f,
            _slot: slot,
            writer,
            made: Vec::new(),
            count: Arc::default(),
        }
    }

    /// Makes `count` more transactions. Each adds a row to the first table and deletes one,
    /// and changes one of the second, and no two touch the same row. So each table has the
    /// same number of rows at any position.
    fn write(&mut self, count: usize) {
        let name = &self.name;
        for _ in 0..count {
            let old = self.made.len() as i64 + 1;
            let new = -old;
            let sql = format!(
                "begin;
                 insert into {name} values ({new}, 'new {new}');
                 delete from {name} where id = {old};
                 update {name}_b set note = 'changed {old}' where id = {old};
                 commit;"
            );
            let before = wal_position(&mut self.writer);
            self.writer.batch_execute(&sql).unwrap();
            self.made.push((before, wal_position(&mut self.writer)));
            self.count.store(self.made.len(), Ordering::SeqCst);
        }
    }

    /// The first run, which dies at `gap` while transactions are made. It keeps the state file
    /// as it is at `keeps`.
    fn die_at(&mut self, gap: Gap, keeps: Option<Older>) {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let shared = Shared {
            told: Arc::default(),
            keeps: keeps.map(|older| (older, self.f.state_path())),
            made: self.count.clone(),
        };
        let run = runtime.spawn(run_until(gap, self.f.load().unwrap(), shared));
        let deadline = Instant::now() + TIMEOUT;
        while !run.is_finished() {
            assert!(Instant::now() < deadline, "the run did not die");
            self.write(1);
            thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(runtime.block_on(run).unwrap(), "the run has died");
        // Ends its sessions.
        drop(runtime);
        self.wait_free();
    }

    /// Waits until nothing holds the slot and the schema.
    fn wait_free(&self) {
        wait_slot_inactive(self.server, &self.name);
        if self.to == To::Postgres {
            wait_schema_unlocked(self.server, &self.name);
        }
    }

    /// How far the destination is by itself, which must have its copies: its position and
    /// its last flush of the first copy.
    fn reached(&self) -> (Option<Position>, u64) {
        match self.to {
            To::File => {
                // A run makes the file first, and its copies with a whole first line.
                let file = fs::read_to_string(self.f.changes_path()).unwrap();
                let first = file.split_once('\n').map(|(first, _)| first);
                let made = first.and_then(|line| Some(parse_header(line.as_bytes())?.made));
                assert!(
                    matches!(made, Some(Made::Now(_))),
                    "there are no copies: {made:?}"
                );
                let (mut position, mut flush) = (None, 0);
                for line in complete_lines(&self.f.changes_path()) {
                    let line: Value = serde_json::from_str(&line).unwrap();
                    flush = line["flush"].as_u64().unwrap_or(flush);
                    let marker = position_in(&line, "commit");
                    position = marker.or(position_in(&line, "progress")).or(position);
                }
                (position, flush)
            }
            To::Postgres => {
                let progress = progress(self.server, &self.name).expect("there are no copies");
                (progress.position, progress.fill_flush as u64)
            }
        }
    }

    /// The first run died where it was to, and left what `gap` says.
    fn assert_left(&self, gap: Gap) {
        let state = open_state(&self.f.path("state"));
        let saved = state.expect("the run made its state file").saved().clone();
        let slot = confirmed_flush_lsn(self.server, &self.name);
        let (position, flush) = self.reached();
        let done: Vec<bool> = saved.written.iter().map(|table| table.done).collect();
        let left = format!("at {position:?} with flush {flush}, the slot at {slot:?}: {saved:?}");
        assert_eq!(saved.destination_made, gap != Gap::Open, "{left}");
        assert!(slot <= saved.position, "the slot is past the state: {left}");
        match gap {
            Gap::Open => assert_eq!(saved.first_copy, FirstCopy::Read, "{left}"),
            Gap::ConfirmMirrors => {
                let step = saved.first_copy;
                assert!(matches!(step, FirstCopy::CatchUp { .. }), "{left}");
                assert!(slot < saved.position, "the slot was told: {left}");
            }
            Gap::FillFlush | Gap::TableEnd | Gap::FillEnd => {
                assert_eq!(saved.first_copy, FirstCopy::Write, "{left}");
            }
            Gap::BeforeLive | Gap::GoLive | Gap::Flush | Gap::Confirm => {}
        }
        let before_the_end = match gap {
            Gap::Open | Gap::ConfirmMirrors => Some((0, 0, [false, false])),
            Gap::FillFlush => Some((0, 1, [false, false])),
            Gap::TableEnd => Some((PAGES, PAGES + 1, [false, false])),
            Gap::FillEnd => Some((2 * PAGES + 2, 2 * PAGES + 3, [true, true])),
            Gap::BeforeLive | Gap::GoLive | Gap::Flush | Gap::Confirm => None,
        };
        if let Some((in_state, in_destination, tables)) = before_the_end {
            assert_eq!((saved.flush, flush), (in_state, in_destination), "{left}");
            assert_eq!(done, tables, "{left}");
            assert_eq!(position, None, "{left}");
            if gap == Gap::TableEnd {
                // It was the table's last one: the state had every row before it.
                let last = RowKey(vec![KeyValue::Int(ROWS)]).to_bytes();
                let first = &saved.written[0];
                assert_eq!(first.after.as_deref(), Some(&last[..]), "{left}");
                assert_eq!(first.rows, ROWS as u64, "{left}");
            }
            return;
        }
        let (FirstCopy::Written { at, end }, Some(position)) = (saved.first_copy, position) else {
            panic!("{left}");
        };
        let is_there = match gap {
            Gap::BeforeLive => saved.position < position && position < end,
            Gap::GoLive => saved.position < end && end <= position,
            Gap::Flush => end <= saved.position && saved.position < position,
            _ => at < slot && slot < saved.position && saved.position <= position,
        };
        assert!(is_there, "{left}");
        // So the copies are live, or not yet. A change file has only its position to say that.
        if self.to == To::Postgres {
            let progress = progress(self.server, &self.name).unwrap();
            assert_eq!(progress.live, gap != Gap::BeforeLive, "{left}");
        }
    }

    /// Puts the state file back that the first run kept, which has to be `older`.
    fn put_back(&self, older: Older) {
        let path = self.f.state_path();
        fs::copy(kept(&path), &path).unwrap();
        let state = open_state(&self.f.path("state"));
        let saved = state.expect("the run kept it").saved().clone();
        let written: Vec<bool> = saved.written.iter().map(|table| table.done).collect();
        let is_there = match (older, saved.first_copy) {
            (Older::Reading, FirstCopy::Read) => saved.read.iter().all(|table| table.rows == 0),
            (Older::CatchingUp, FirstCopy::CatchUp { .. }) => saved.flush == 0,
            (Older::Writing, FirstCopy::Write) => saved.flush == 0,
            (Older::AllWritten, FirstCopy::Write) => written == [true, true],
            _ => false,
        };
        assert!(is_there, "{older:?}: {saved:?}");
    }

    /// The next start is refused, because the state is older than the copies, with steps that
    /// work.
    fn starts_over(&self) {
        let out = self.f.run_binary(TIMEOUT);
        assert_no_secrets(&out);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "it was not refused: {stderr}");
        let at = stderr.find("error: ").unwrap_or_else(|| panic!("{stderr}"));
        let name = &self.name;
        let copies = models(name).map(|(model, _)| {
            let hidden = hidden(name, &model);
            format!("{name}.{model}, {hidden}")
        });
        let drops = format!(
            "in the destination:\n    DROP TABLE IF EXISTS {}, {name}._slip_stream_progress, {name}._slip_stream_copies, {name}._slip_stream_types;",
            copies.join(", ")
        );
        assert_eq!(
            stderr[at..],
            format!(
                "error: the state in {} is older than the copies in schema {name}, for example after an older state file was put back. Rows that changed since then would go back to what they were. Start over.{}\n",
                self.f.path("state").display(),
                self.f.start_over(&drops, name)
            )
        );
        self.wait_free();
        follow_steps(self.server, "slip_dest", &stderr[at..]);
    }

    /// The binary goes on, as `resumes` says in its log, and ends right.
    fn goes_on(&mut self, resumes: &str) {
        let running = self.f.spawn();
        let resumes = format!("\ninfo: {resumes}");
        running.wait_stderr(|stderr| stderr.contains(&resumes), TIMEOUT);
        self.write(5);
        if self.to == To::File {
            self.wait_for_the_copies();
            // These the copies cannot have, whatever they have of the others.
            self.write(5);
        }
        for (model, sql) in models(&self.name) {
            let expected = source_rows(self.server, &format!("({sql}) q"), COLUMNS);
            wait_rows(|| self.rows(&model), &expected, TIMEOUT);
        }
        let out = running.stop();
        assert_no_secrets(&out);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(0), "stderr: {stderr}");
        assert!(!stderr.contains("error:"), "{stderr}");
        self.wait_free();
        if self.to == To::File {
            self.assert_whole_file();
        }
    }

    /// What the destination holds of `model`, one of its rows' columns after another.
    /// Nothing before its copy is live.
    fn rows(&self, model: &str) -> Rows {
        if self.to == To::File {
            return replay(&self.f.changes_path(), model).0;
        }
        match progress(self.server, &self.name) {
            Some(progress) if progress.live => {
                let copy = format!("{}.{model}", self.name);
                copy_rows(self.server, "slip_dest", &copy, COLUMNS)
            }
            _ => Rows::new(),
        }
    }

    /// What the change file has of the `n`th transaction, as `transactions` gives it.
    fn lines_of(&self, n: i64) -> Vec<(String, String)> {
        let [(a, _), (b, _)] = models(&self.name);
        vec![
            (a.clone(), format!("upsert -{n}")),
            (a, format!("delete {n}")),
            (b, format!("upsert {n}")),
        ]
    }

    /// Waits until the change file has every copied row. The lines of the last table may be
    /// there before the state knows that this was the end.
    fn wait_for_the_copies(&self) {
        let is_done = |line: &String| line.starts_with(r#"{"fill":"done""#);
        let deadline = Instant::now() + TIMEOUT;
        while !complete_lines(&self.f.changes_path()).iter().any(is_done) {
            assert!(Instant::now() < deadline, "the copies were not written");
            thread::sleep(Duration::from_millis(20));
        }
    }

    /// The change file has the rows of both tables as they were at one position, each once
    /// and in order, and then every transaction after it, each once and in order.
    fn assert_whole_file(&self) {
        let path = self.f.changes_path();
        let found = transactions(&path);
        let at = written_at(&self.f.path("state"));
        let copied = copied_before(&self.made, at, found.len()) as i64;
        let made = self.made.len() as i64;
        let expected: Vec<_> = (copied + 1..=made).map(|n| self.lines_of(n)).collect();
        assert!(!expected.is_empty(), "every transaction is in the copies");
        assert_eq!(found, expected);

        let [(a, _), (b, _)] = models(&self.name);
        let ids = (-copied..=-1).chain(copied + 1..=ROWS);
        assert_eq!(filled_ids(&path, &a, "id"), Vec::from_iter(ids));
        assert_eq!(filled_ids(&path, &b, "id"), Vec::from_iter(1..=ROWS));
    }
}

/// The columns that both models have, their key first.
const COLUMNS: &str = "id, note";

/// The models of the tables `name` and `{name}_b`: their names, and their SQL.
fn models(name: &str) -> [(String, String); 2] {
    [
        (name.to_string(), format!("select * from {name}")),
        (
            format!("{name}_b"),
            format!("select id, coalesce(note, 'none') as note from {name}_b"),
        ),
    ]
}

/// A run that dies at `gap`, and then the binary, which goes on.
fn dies_and_goes_on(to: To, gap: Gap) {
    let mut pipe = Pipe::new(to, &format!("gap_{gap:?}"));
    // The first copy reads what these did, and the slot brings them again.
    pipe.write(20);
    pipe.die_at(gap, None);
    pipe.assert_left(gap);

    pipe.write(5);
    pipe.goes_on(&match gap {
        Gap::Open => "starting at the source's confirmed position ".to_string(),
        Gap::ConfirmMirrors => "resuming the first copy at ".to_string(),
        Gap::FillFlush => "resuming the first copy after 0 rows written\n".to_string(),
        Gap::TableEnd => format!("resuming the first copy after {ROWS} rows written\n"),
        Gap::FillEnd => format!("resuming the first copy after {} rows written\n", 2 * ROWS),
        Gap::BeforeLive | Gap::GoLive | Gap::Flush | Gap::Confirm => "resuming after ".to_string(),
    });
}

/// A run that dies at `gap`, and then a start with the state file from before, as it was at
/// `older`. A change file is cut back to where that is. Tables keep what they have, which is
/// harmless as long as none of their first rows is written again.
fn an_older_file(to: To, gap: Gap, older: Older) {
    let mut pipe = Pipe::new(to, &format!("old_{gap:?}_{older:?}"));
    pipe.write(20);
    pipe.die_at(gap, Some(older));
    pipe.assert_left(gap);
    pipe.put_back(older);

    pipe.write(5);
    let goes_on = match older {
        Older::Reading => "starting at the source's confirmed position ".to_string(),
        Older::CatchingUp => "resuming the first copy at ".to_string(),
        Older::Writing => "resuming the first copy after 0 rows written\n".to_string(),
        Older::AllWritten => {
            format!("resuming the first copy after {} rows written\n", 2 * ROWS)
        }
    };
    if to == To::Postgres && older != Older::AllWritten {
        pipe.starts_over();
        pipe.goes_on("starting at the source's confirmed position ");
    } else {
        pipe.goes_on(&goes_on);
    }
}

/// A test for each case and each destination, so that they run side by side.
macro_rules! for_both {
    ($run:ident, $($name:ident($($of:expr),*),)*) => {
        mod to_a_file {
            use super::*;

            $(#[test]
            fn $name() {
                $run(To::File, $($of),*);
            })*
        }

        mod to_postgres {
            use super::*;

            $(#[test]
            fn $name() {
                $run(To::Postgres, $($of),*);
            })*
        }
    };
}

for_both! {
    dies_and_goes_on,
    after_the_copies_are_made(Gap::Open),
    before_a_confirmation_of_the_mirrors(Gap::ConfirmMirrors),
    after_the_first_flush_of_the_copies(Gap::FillFlush),
    after_a_tables_last_flush(Gap::TableEnd),
    after_the_copies_are_written(Gap::FillEnd),
    after_the_copies_go_live(Gap::GoLive),
    after_a_later_flush(Gap::Flush),
    before_a_confirmation(Gap::Confirm),
}

mod an_older_state_file {
    use super::*;

    for_both! {
        an_older_file,
        from_step_1_with_rows_in_the_copies(Gap::FillFlush, Older::Reading),
        from_step_2_with_rows_in_the_copies(Gap::FillFlush, Older::CatchingUp),
        from_before_the_copies_with_live_ones(Gap::GoLive, Older::Writing),
        from_the_end_of_step_3_with_hidden_copies(Gap::BeforeLive, Older::AllWritten),
        from_the_end_of_step_3_with_live_copies(Gap::GoLive, Older::AllWritten),
    }
}
