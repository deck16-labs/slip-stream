//! A run that dies in the gap between two steps that belong together: the destination has
//! something that the state file does not have yet, or the state file has a position that
//! the slot was not told. A kill at random rarely falls there. So the first run goes in this
//! process, with a source and a destination that fail on purpose right at the gap, and then
//! the binary has to go on from what it left. The files are closed as after any error:
//! `tests/kill.rs` kills the process itself.

mod support;

use std::fmt;
use std::fs;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use serde_json::{Value, json};
use slip_stream::change::{BATCH_ROWS, ChangeBatch};
use slip_stream::dest::jsonl::JsonlFile;
use slip_stream::dest::jsonl::lines::{Made, parse_header};
use slip_stream::dest::postgres::PostgresDest;
use slip_stream::dest::{Destination, Found, OpenError, Opening, Reached};
use slip_stream::engine::Timings;
use slip_stream::fill::{FillReport, FillStage, RowKey};
use slip_stream::model::Plan;
use slip_stream::position::Position;
use slip_stream::run::run_with;
use slip_stream::source::postgres::PostgresSource;
use slip_stream::source::{
    RecordChange, Resume, ResumeError, Source, SourceEvent, StreamNames, TransactionId,
};
use slip_stream::start_over::StartsOver;
use slip_stream::state::{State, StateDir};
use support::copy::{Rows, copy_rows, progress, source_rows, wait_rows};
use support::pg::PgServer;
use support::stream::{
    Slot, StreamFixture, complete_lines, confirmed_flush_lsn, filled_ids, one_at_a_time,
    position_in, replay, transactions, wait_schema_unlocked, wait_slot_inactive,
};
use support::{DestinationKind, Pipeline, SourceKind, assert_no_secrets};

/// The most any wait takes; a passing test is done long before.
const TIMEOUT: Duration = Duration::from_secs(30);

/// The rows each table holds before its slot is made, with the ids 1 to this.
const ROWS: i64 = 2500;
/// The reads that a table's fill takes, before the one that finds no more rows.
const READS: u64 = (ROWS as u64).div_ceil(BATCH_ROWS as u64);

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
    /// The destination has a flush of the fill that the state has not: the very first, the
    /// one that ends the first table, and the one that ends the fill.
    FillFlush,
    TableEnd,
    FillEnd,
    /// It is at a position that the state is not at: with the flush that gives the copies
    /// their names, and with a later one, when the state has the fill's end.
    GoLive,
    Flush,
    /// The state is at a position that the slot was not told, but only earlier ones.
    Confirm,
}

/// A call that a run can die at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Call {
    Open,
    FillFlush,
    FillEnd,
    /// Only a flush at or past the fill's end counts.
    GoLive,
    /// Only a flush that begins when the state is at or past the fill's end counts. Saves
    /// run beside the stream, so there can be others between `GoLive` and this one.
    Flush,
    Confirm,
}

impl Gap {
    /// The call that the run dies at, and which one of them it is.
    fn call(self) -> (Call, u64) {
        match self {
            Gap::Open => (Call::Open, 1),
            Gap::FillFlush => (Call::FillFlush, 1),
            // One after each read, and this one.
            Gap::TableEnd => (Call::FillFlush, READS + 1),
            Gap::FillEnd => (Call::FillEnd, 1),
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
    /// Where the fill ended, once it has.
    fill_end: Option<Position>,
    /// The last position that the source was told, which the state then has.
    told: Told,
}

/// Shared by the two sides of a run.
type Told = Arc<Mutex<Option<Position>>>;

impl<T> Dying<T> {
    fn at(gap: Gap, side: T, told: &Told) -> Dying<T> {
        let (call, left) = gap.call();
        Dying {
            side,
            call,
            left,
            fill_end: None,
            told: told.clone(),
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
        self.side.fill_flush(number).await.map_err(Broken::Real)?;
        self.after(Call::FillFlush)
    }

    async fn fill_end(&mut self, number: u64, end: Position) -> Result<(), Self::Error> {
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
        self.side.commit(end, at).await.map_err(Broken::Real)
    }

    async fn progress(&mut self, position: Position) -> Result<(), Self::Error> {
        self.side.progress(position).await.map_err(Broken::Real)
    }

    async fn flush(&mut self) -> Result<Option<Position>, Self::Error> {
        let told = *self.told.lock().unwrap();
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

    async fn begin_fill(&mut self, rows_read: u64) -> Result<FillReport, Self::Error> {
        let begun = Source::begin_fill(&mut self.side, rows_read).await;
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

    async fn fill_end(&mut self) -> Result<Position, Self::Error> {
        let end = Source::fill_end(&mut self.side).await;
        end.map_err(Broken::Real)
    }

    async fn check_fill(&mut self, stage: FillStage) -> Result<FillReport, Self::Error> {
        let checked = Source::check_fill(&mut self.side, stage).await;
        checked.map_err(Broken::Real)
    }

    async fn start(&mut self, after: Position) -> Result<(), Self::Error> {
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
        self.side.next().await.map_err(Broken::Real)
    }

    fn confirm(&mut self, position: Position) {
        *self.told.lock().unwrap() = Some(position);
        if !self.dies_at(Call::Confirm) {
            self.side.confirm(position);
        }
    }

    async fn shutdown(self) {
        self.side.shutdown().await;
    }
}

/// Runs `pipeline` in this process until it dies at `gap`, and gives the error it ends with.
async fn run_until(gap: Gap, pipeline: Pipeline) -> String {
    let SourceKind::Postgres(config) = &pipeline.source.kind;
    let source = PostgresSource::connect(config, &pipeline.models).await;
    let told = Told::default();
    let source = Dying::at(gap, source.unwrap(), &told);
    // Every read is a flush of its own, and a save is due with every flush.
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
            let dest = Dying::at(gap, JsonlFile::lock(path).unwrap(), &told);
            run_with(source, dest, &dir, state, timings, stop).await
        }
        DestinationKind::Postgres(config) => {
            let copies: Vec<String> = pipeline.models.iter().map(|m| m.name.clone()).collect();
            let dest = PostgresDest::connect(config, &copies).await.unwrap();
            let dest = Dying::at(gap, dest, &told);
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
    /// How many transactions were made.
    made: i64,
}

impl Pipe {
    fn new(to: To, gap: Gap) -> Pipe {
        let server = PgServer::shared();
        let name = format!("gap_{to:?}_{gap:?}").to_lowercase();
        let mut writer = server.admin();
        let alone = one_at_a_time();
        for table in [name.clone(), format!("{name}_b")] {
            writer
                .batch_execute(&format!(
                    "create table {table} (id bigint primary key, note text);
                     alter table {table} replica identity full;
                     insert into {table} select g, 'row ' || g from generate_series(1, {ROWS}) g;"
                ))
                .unwrap();
        }
        let publish = format!("create publication {name} for table {name}, {name}_b");
        writer.batch_execute(&publish).unwrap();
        let slot = Slot::logical(server, &name);
        drop(alone);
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
            made: 0,
        }
    }

    /// Makes `count` more transactions. Each adds a row to the first table and deletes one,
    /// and changes one of the second, and no two touch the same row. The new rows come
    /// before the others, so they give the fill no more to read.
    fn write(&mut self, count: usize) {
        let name = &self.name;
        for _ in 0..count {
            self.made += 1;
            let (new, old) = (-self.made, self.made);
            let sql = format!(
                "begin;
                 insert into {name} values ({new}, 'new {new}');
                 delete from {name} where id = {old};
                 update {name}_b set note = 'changed {old}' where id = {old};
                 commit;"
            );
            self.writer.batch_execute(&sql).unwrap();
        }
    }

    /// The first run, which dies at `gap` while transactions are made.
    fn die_at(&mut self, gap: Gap) {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let run = runtime.spawn(run_until(gap, self.f.load().unwrap()));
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
    /// its last flush of the fill.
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
        let state = State::open(&StateDir::new(&self.f.path("state"))).unwrap();
        let saved = state.expect("the run made its state file").saved().clone();
        let slot = confirmed_flush_lsn(self.server, &self.name);
        let (position, flush) = self.reached();
        let done: Vec<bool> = saved.fill.iter().map(|table| table.done).collect();
        let left = format!("at {position:?} with flush {flush}, the slot at {slot:?}: {saved:?}");
        assert_eq!(saved.destination_made, gap != Gap::Open, "{left}");
        assert!(slot <= saved.position, "the slot is past the state: {left}");
        let in_the_fill = match gap {
            Gap::Open => Some((0, 0, [false, false])),
            Gap::FillFlush => Some((0, 1, [false, false])),
            Gap::TableEnd => Some((READS, READS + 1, [false, false])),
            Gap::FillEnd => Some((2 * READS + 2, 2 * READS + 3, [true, true])),
            Gap::GoLive | Gap::Flush | Gap::Confirm => None,
        };
        if let Some((in_state, in_destination, tables)) = in_the_fill {
            assert_eq!((saved.flush, flush), (in_state, in_destination), "{left}");
            assert_eq!(done, tables, "{left}");
            assert_eq!((saved.fill_end, position), (None, None), "{left}");
            if gap == Gap::TableEnd {
                // It was the table's last one: the state had every row before it.
                assert_eq!(saved.fill[0].after, Some(json!({ "id": ROWS })), "{left}");
            }
            return;
        }
        let (Some(fill_end), Some(position)) = (saved.fill_end, position) else {
            panic!("{left}");
        };
        let is_there = match gap {
            Gap::GoLive => saved.position < fill_end && fill_end <= position,
            Gap::Flush => fill_end <= saved.position && saved.position < position,
            _ => saved.first < slot && slot < saved.position && saved.position <= position,
        };
        assert!(is_there, "{left}");
        // So the copies are live. A change file has only its position to say that.
        if self.to == To::Postgres {
            let progress = progress(self.server, &self.name).unwrap();
            assert!(progress.live, "the copies are not live: {left}");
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

    /// Waits until the change file has the last transaction. Its rows say too little: when
    /// the fill has read them all they are right, and the stream is still to come.
    fn wait_for_the_last_transaction(&self) {
        let last = self.lines_of(self.made);
        let deadline = Instant::now() + TIMEOUT;
        while transactions(&self.f.changes_path()).last() != Some(&last) {
            assert!(
                Instant::now() < deadline,
                "transaction {} did not come within {TIMEOUT:?}",
                self.made
            );
            thread::sleep(Duration::from_millis(20));
        }
    }

    /// The change file has every copied row and every transaction once, in order.
    fn assert_whole_file(&self) {
        let path = self.f.changes_path();
        let expected: Vec<_> = (1..=self.made).map(|n| self.lines_of(n)).collect();
        assert_eq!(transactions(&path), expected);

        // The fill has seen some of the first table's rows come and go.
        let [(a, _), (b, _)] = models(&self.name);
        let copied = filled_ids(&path, &a, "id");
        assert!(copied.is_sorted_by(|a, b| a < b), "{copied:?}");
        let stayed = |id: &i64| (self.made + 1..=ROWS).contains(id);
        let stayed: Vec<i64> = copied.into_iter().filter(stayed).collect();
        assert_eq!(stayed, Vec::from_iter(self.made + 1..=ROWS));
        let copied = filled_ids(&path, &b, "id");
        assert_eq!(copied, Vec::from_iter(1..=ROWS));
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

/// What every test does: a run that dies at `gap`, and then the binary, which goes on.
fn dies_and_goes_on(to: To, gap: Gap) {
    let mut pipe = Pipe::new(to, gap);
    // The fill sees what these did, and the stream brings them again.
    pipe.write(20);
    pipe.die_at(gap);
    pipe.assert_left(gap);

    pipe.write(5);
    let running = pipe.f.spawn();
    pipe.write(5);
    if to == To::File {
        pipe.wait_for_the_last_transaction();
    }
    for (model, sql) in models(&pipe.name) {
        let expected = source_rows(pipe.server, &format!("({sql}) q"), COLUMNS);
        wait_rows(|| pipe.rows(&model), &expected, TIMEOUT);
    }
    let out = running.stop();
    assert_no_secrets(&out);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(0), "stderr: {stderr}");
    assert!(!stderr.contains("error:"), "{stderr}");
    pipe.wait_free();
    if to == To::File {
        pipe.assert_whole_file();
    }
}

/// A test for each gap and each destination, so that they run side by side.
macro_rules! gaps {
    ($($name:ident: $gap:ident,)*) => {
        mod to_a_file {
            $(#[test]
            fn $name() {
                super::dies_and_goes_on(super::To::File, super::Gap::$gap);
            })*
        }

        mod to_postgres {
            $(#[test]
            fn $name() {
                super::dies_and_goes_on(super::To::Postgres, super::Gap::$gap);
            })*
        }
    };
}

gaps! {
    after_the_copies_are_made: Open,
    after_the_first_flush_of_the_fill: FillFlush,
    after_a_tables_last_flush: TableEnd,
    after_the_fill_ended: FillEnd,
    after_the_copies_go_live: GoLive,
    after_a_later_flush: Flush,
    before_a_confirmation: Confirm,
}
