//! Running a loaded pipeline.

// A run ends with one `RunError`, once, so its size costs nothing.
#![expect(clippy::result_large_err)]

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::time::{Duration, Instant};

use crate::config::{DestinationKind, Pipeline, PostgresDestConfig, SourceKind};
use crate::dest::Destination;
use crate::dest::jsonl::JsonlFile;
use crate::dest::postgres::PostgresDest;
use crate::dest::postgres::checks::{DestError, compare_servers};
use crate::engine::{self, EngineError, ModelError, RowUnknown, Timings};
use crate::position::Position;
use crate::source::postgres::PostgresSource;
use crate::source::postgres::checks::CheckError;
use crate::source::postgres::connect::ConnectError;
use crate::source::postgres::slot::recreate_steps;
use crate::source::{Source, StreamNames};
use crate::start::{StartError, Started, start, steps_if_ours};
use crate::start_over::{StartOver, StartsOver};
use crate::state::{self, FirstCopy, Opened, Progress, Saved, State, StateDir, StateError};

/// Why a run ended, and the steps to start over if nothing less will do.
#[derive(Debug)]
pub struct RunError {
    pub what: Failed,
    pub steps: Option<Box<StartOver>>,
}

/// What failed.
#[derive(Debug)]
pub enum Failed {
    /// Any source's error: its startup checks, or the stream failing.
    Source(Box<dyn std::error::Error + Send + Sync>),
    /// Any destination's error: opening it, or the stream failing.
    Destination(Box<dyn std::error::Error + Send + Sync>),
    /// A row that a model cannot compute.
    Model(ModelError),
    /// A row that the state should have, and does not.
    Row(RowUnknown),
    /// The state file.
    State(StateError),
    /// The state and the copies do not go on together.
    Start(StartError),
}

impl Failed {
    pub(crate) fn source(error: impl std::error::Error + Send + Sync + 'static) -> Failed {
        Failed::Source(Box::new(error))
    }

    pub(crate) fn destination(error: impl std::error::Error + Send + Sync + 'static) -> Failed {
        Failed::Destination(Box::new(error))
    }
}

impl fmt::Display for RunError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.what {
            Failed::Source(error) | Failed::Destination(error) => error.fmt(f)?,
            Failed::Model(error) => error.fmt(f)?,
            Failed::Row(error) => error.fmt(f)?,
            Failed::State(error) => error.fmt(f)?,
            Failed::Start(error) => error.fmt(f)?,
        }
        match &self.steps {
            Some(steps) => steps.fmt(f),
            None => Ok(()),
        }
    }
}

impl std::error::Error for RunError {}

impl RunError {
    /// The run ends with `error`, which `what` makes a failure of. `steps` follow it if
    /// it says so; they are `None` when they could be another pipeline's.
    pub(crate) fn new<E: StartsOver>(
        error: E,
        what: impl FnOnce(E) -> Failed,
        steps: Option<StartOver>,
    ) -> RunError {
        let steps = steps.filter(|_| error.starts_over()).map(Box::new);
        RunError {
            what: what(error),
            steps,
        }
    }
}

/// Its own message says what to do.
impl From<StateError> for RunError {
    fn from(error: StateError) -> RunError {
        RunError {
            what: Failed::State(error),
            steps: None,
        }
    }
}

/// How long a new connection may wait for the last one's sessions to end, which hold
/// the destination's schema and the source's slot.
const HANDOVER: Duration = Duration::from_secs(30);

/// Runs `pipeline` until `stop` resolves. Opens the state file first, which keeps
/// every other process off this pipeline. A jsonl destination: locks the change file,
/// connects to the source and checks it, then streams. A postgres destination: connects
/// to it and checks it first, then the source, then compares the two, then streams.
/// A stop while connecting ends the run at once.
pub async fn run_pipeline(
    pipeline: &Pipeline,
    timings: Timings,
    stop: impl Future<Output = ()>,
) -> Result<(), RunError> {
    tokio::pin!(stop);
    let dir = StateDir::new(&pipeline.state_dir);
    match &pipeline.destination.kind {
        DestinationKind::Jsonl { path } => {
            let state = State::open(&dir)?;
            // It reads only the header, and finds nothing to start over.
            let mut dest = JsonlFile::lock(path)
                .map_err(|error| RunError::new(error, Failed::destination, None))?;
            let source = connect_source(
                pipeline,
                &dir,
                state.as_ref(),
                &mut dest,
                timings,
                &mut stop,
            );
            let Some(source) = source.await? else {
                return Ok(());
            };
            run_with(source, dest, &dir, state, timings, stop).await
        }
        DestinationKind::Postgres(config) => {
            let mut last: Option<String> = None;
            loop {
                let since = last.as_ref().map(|_| Instant::now());
                let result = loop {
                    let run = run_to_postgres(pipeline, &dir, config, timings, stop.as_mut());
                    let run = run.await;
                    match (&run, since) {
                        (Err(error), Some(since))
                            if is_handover(error) && since.elapsed() < HANDOVER =>
                        {
                            tokio::time::sleep(Duration::from_millis(200)).await;
                        }
                        _ => break run,
                    }
                };
                // Most likely a new label of an enum on the source: opening the
                // destination again adds it. The same refusal twice in a row is
                // something else.
                match outdated_type(&result) {
                    Some(reason) if last.as_ref() != Some(&reason) => {
                        eprintln!(
                            "info: the destination does not know a value's type as the source has it now; connecting again to compare the types"
                        );
                        last = Some(reason);
                    }
                    _ => return result,
                }
            }
        }
    }
}

/// One run to a Postgres destination, from opening the state on. It lets go of the state
/// when it ends, so that the next one can open it.
async fn run_to_postgres(
    pipeline: &Pipeline,
    dir: &StateDir,
    config: &PostgresDestConfig,
    timings: Timings,
    mut stop: Pin<&mut impl Future<Output = ()>>,
) -> Result<(), RunError> {
    let state = State::open(dir)?;
    // Each model has a copy of its name.
    let copies: Vec<String> = pipeline.models.iter().map(|m| m.name.clone()).collect();
    let unusable = |error| RunError::new(error, Failed::destination, None);
    let mut dest = tokio::select! {
        biased;
        () = &mut stop => return stopped_before_streaming(),
        connected = PostgresDest::connect(config, &copies) => connected.map_err(unusable)?,
    }
    .answer_within(timings.answer_limit);
    eprintln!(
        "info: connected to the destination {} (Postgres {})",
        dest.endpoint(),
        dest.server_version()
    );
    eprintln!(
        "info: destination checks passed for schema {}",
        dest.schema()
    );
    let source = connect_source(pipeline, dir, state.as_ref(), &mut dest, timings, &mut stop);
    let Some(source) = source.await? else {
        return Ok(());
    };
    compare_servers(source.instance(), dest.instance(), dest.endpoint()).map_err(unusable)?;
    run_with(source, dest, dir, state, timings, stop).await
}

/// Why the destination refused a value, if a type that changed may be the reason.
fn outdated_type(result: &Result<(), RunError>) -> Option<String> {
    let Err(RunError {
        what: Failed::Destination(error),
        ..
    }) = result
    else {
        return None;
    };
    match error.downcast_ref::<DestError>()? {
        DestError::ValueRefused {
            reason,
            may_be_outdated: true,
            ..
        } => Some(reason.clone()),
        _ => None,
    }
}

/// Whether a session of the run before is still in the way.
fn is_handover(error: &RunError) -> bool {
    match &error.what {
        Failed::Destination(error) => matches!(
            error.downcast_ref::<DestError>(),
            Some(DestError::Locked { .. })
        ),
        Failed::Source(error) => matches!(
            error.downcast_ref::<CheckError>(),
            Some(CheckError::SlotInUse { .. })
        ),
        Failed::Model(_) | Failed::Row(_) | Failed::State(_) | Failed::Start(_) => false,
    }
}

/// Connects to the source, checks it, and says so. `None` means `stop` came first. An
/// error that starts over gets the steps when `state` and `dest` are this pipeline's.
/// The one place outside the source's own module that names a source kind; a new kind
/// adds an arm.
async fn connect_source(
    pipeline: &Pipeline,
    dir: &StateDir,
    state: Option<&Opened>,
    dest: &mut impl Destination,
    timings: Timings,
    stop: &mut (impl Future<Output = ()> + Unpin),
) -> Result<Option<PostgresSource>, RunError> {
    match &pipeline.source.kind {
        SourceKind::Postgres(config) => {
            let source = tokio::select! {
                biased;
                () = stop => {
                    stopped_before_streaming()?;
                    return Ok(None);
                }
                connected = PostgresSource::connect(config, &pipeline.models) => connected,
            };
            let source = match source {
                Ok(source) => source,
                Err(ConnectError { error, names }) => {
                    let steps = match names {
                        Some(names) if error.starts_over() => {
                            let source = recreate_steps(&config.slot);
                            steps_without_source(&names, source, dir, state, dest).await
                        }
                        _ => None,
                    };
                    return Err(RunError::new(*error, Failed::source, steps));
                }
            };
            eprintln!(
                "info: connected to {} (Postgres {})",
                source.endpoint(),
                source.server_version()
            );
            let tables = source.tables().iter().map(|info| info.table.to_string());
            eprintln!(
                "info: source checks passed for {}, publication {}, slot {}",
                tables.collect::<Vec<_>>().join(", "),
                config.publication,
                config.slot
            );
            Ok(Some(source.answer_within(timings.answer_limit)))
        }
    }
}

/// The steps to start over for a source that failed its checks. `names` is what its
/// stream is called, and `source` its part of the steps. `None` when the state and the
/// copies are not both that stream's, or cannot say whose they are.
async fn steps_without_source(
    names: &StreamNames,
    source: String,
    dir: &StateDir,
    state: Option<&Opened>,
    dest: &mut impl Destination,
) -> Option<StartOver> {
    let found = dest.look().await.ok()?;
    let steps = StartOver {
        state: state::file_in(dir.path()),
        destination: dest.start_over(),
        source,
    };
    steps_if_ours(names, state.map(Opened::whose), found.as_ref(), steps)
}

/// The run itself, for any source and destination: pairs `state`, the one in `dir`, with
/// the destination, goes on with the first copy if that is not over, starts the source after
/// the saved position, and streams until `stop` resolves. A stop during the first copy saves
/// what was done and ends the run; one while the source is asked or starts ends it at once.
pub async fn run_with<S: Source, D: Destination>(
    mut source: S,
    mut dest: D,
    dir: &StateDir,
    state: Option<Opened>,
    timings: Timings,
    stop: impl Future<Output = ()>,
) -> Result<(), RunError> {
    tokio::pin!(stop);
    let started = start(&mut source, &mut dest, dir, state, stop.as_mut()).await?;
    let Some(Started { mut state, reached }) = started else {
        return stopped_before_streaming();
    };
    let line = started_line(&source, state.saved(), reached.position);
    eprintln!("info: {line}");
    if !matches!(state.saved().first_copy, FirstCopy::Written { .. }) {
        // A run may have died before the state had the destination's last flush.
        let flush = state.saved().flush.max(reached.flush.unwrap_or(0));
        let stop = stop.as_mut();
        let copied = engine::first_copy(&mut source, &mut dest, &mut state, flush, timings, stop);
        let copied = copied.await;
        if !copied.map_err(|error| run_error(error, dir, &source, &dest))? {
            // The last confirmation may not have gone out yet.
            source.shutdown().await;
            return Ok(());
        }
    }
    let FirstCopy::Written { at, end } = state.saved().first_copy else {
        unreachable!("the first copy is over only once the copies are written");
    };
    let saved = state.saved().position;
    // Without a position of its own, the destination has the copies as they were written.
    let held = reached.position.unwrap_or(at);
    let fill_end = still_to_reach(end, reached.position);
    tokio::select! {
        biased;
        // Every confirmation of the first copy went out when that stopped the source. This
        // start did not finish, so there is nothing for `shutdown` to deliver.
        () = &mut stop => return stopped_before_streaming(),
        // The saved position and not the destination's: the source takes it as
        // confirmed, and the state does not have what is in between.
        started = source.start(saved) => {
            let failed = |error| run_error(EngineError::Source(error), dir, &source, &dest);
            started.map_err(failed)?;
        }
    }
    let streamed = engine::stream(
        &mut source,
        &mut dest,
        &mut state,
        held,
        fill_end,
        timings,
        stop,
    );
    let stopped = streamed
        .await
        .map_err(|error| run_error(error, dir, &source, &dest))?;
    eprintln!("info: stopped cleanly at {}", source.show(stopped));
    // Only after a clean stop. After an error the source is dropped with any
    // confirmation it has not sent: the state is then ahead of the source, which the
    // next start expects.
    source.shutdown().await;
    Ok(())
}

/// The end of the first copy, unless the destination is there: only then are its copies live.
fn still_to_reach(fill_end: Position, held: Option<Position>) -> Option<Position> {
    held.is_none_or(|held| held < fill_end).then_some(fill_end)
}

/// Where a run goes on, for the log. `held` is the destination's position.
fn started_line(source: &impl Source, state: &Saved, held: Option<Position>) -> String {
    let saved = source.show(state.position);
    let rows = |of: &[Progress]| of.iter().map(|table| table.rows).sum::<u64>();
    let nothing = Progress::default();
    let fill_end = match state.first_copy {
        FirstCopy::Read if state.read.iter().all(|table| *table == nothing) => {
            return format!("starting at the source's confirmed position {saved}");
        }
        FirstCopy::Read => {
            let rows = rows(&state.read);
            return format!("resuming the first copy after {rows} rows read");
        }
        FirstCopy::CatchUp { end, .. } => {
            let end = source.show(end);
            return format!("resuming the first copy at {saved}; catching up to {end}");
        }
        FirstCopy::Write => {
            let rows = rows(&state.written);
            return format!("resuming the first copy after {rows} rows written");
        }
        FirstCopy::Written { end, .. } => end,
    };
    let mut line = format!("resuming after {saved}");
    if let Some(held) = held.filter(|held| *held > state.position) {
        let held = source.show(held);
        line += &format!("; the destination already has everything up to {held}");
    }
    if let Some(end) = still_to_reach(fill_end, held) {
        line += &format!("; catching up to the fill end {}", source.show(end));
    }
    line
}

/// How a run that had started ends with `error`: the state and the copies are this
/// pipeline's, so the steps may follow it.
fn run_error<S: Source, D: Destination>(
    error: EngineError<S::Error, D::Error>,
    dir: &StateDir,
    source: &S,
    dest: &D,
) -> RunError {
    let steps = Some(StartOver::of(dir, source, dest));
    match error {
        EngineError::Source(error) => RunError::new(error, Failed::source, steps),
        EngineError::Destination(error) => RunError::new(error, Failed::destination, steps),
        EngineError::Model(error) => RunError::new(error, Failed::Model, steps),
        EngineError::Row(error) => RunError::new(error, Failed::Row, steps),
        EngineError::State(error) => RunError::from(error),
    }
}

/// A stop that came before streaming began: nothing to flush or confirm.
fn stopped_before_streaming() -> Result<(), RunError> {
    eprintln!("info: stopped before streaming started");
    Ok(())
}

#[cfg(test)]
mod world;

#[cfg(test)]
mod tests {
    use std::io;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::task::Poll;
    use std::time::Duration;

    use super::*;
    use crate::change::{ChangeBatch, ChangeBatchBuilder, ColumnSpec, Op, ValueKind, ValueRef};
    use crate::config::TableName;
    use crate::dest::Found;
    use crate::dest::{Reached, Standing};
    use crate::fill::{FillReport, FillStage, RowKey};
    use crate::model::{Plan, plan_over};
    use crate::position::at;
    use crate::source::{
        RecordChange, Resume, ResumeError, SourceEvent, TableShape, TransactionId,
    };
    use crate::state::redb::RedbStores;
    use crate::state::store::{Stores, Write};

    impl StartsOver for io::Error {
        fn starts_over(&self) -> bool {
            false
        }
    }

    /// A source of one table, whose `start` never finishes.
    struct NeverStarts {
        names: StreamNames,
        plan: Arc<Plan>,
        /// What the first read gives.
        rows: Option<ChangeBatch>,
        /// Where it was last.
        ends: u64,
    }

    impl NeverStarts {
        /// Table public.orders has the rows with these ids, and `sql` is its
        /// one model.
        fn new(sql: &str, ids: &[i64]) -> NeverStarts {
            let shape = TableShape {
                table: TableName::parse("public.orders").unwrap(),
                columns: vec![ColumnSpec {
                    name: "id".to_string(),
                    kind: ValueKind::Int64,
                    size: None,
                    source_type: None,
                }],
                key: vec![0],
            };
            let mut rows = ChangeBatchBuilder::new(&shape.columns, &shape.key);
            for id in ids {
                rows.push(Op::Insert, &[ValueRef::Int(*id)]);
            }
            NeverStarts {
                names: StreamNames(vec![("slot".to_string(), "slot_a".to_string())]),
                rows: Some(rows.finish(&shape.table)),
                ends: 0,
                plan: plan_over(vec![shape], &[("orders", sql)]),
            }
        }
    }

    impl Source for NeverStarts {
        type Error = io::Error;

        fn start_over(&self) -> String {
            "on the source:\n    SELECT drop_the_slot('slot_a');".to_string()
        }

        fn names(&self) -> &StreamNames {
            &self.names
        }

        fn show(&self, position: Position) -> String {
            format!("{position:?}")
        }

        fn begin(&mut self) -> (Position, Vec<RecordChange>) {
            (at(0x10), Vec::new())
        }

        fn remember(&mut self, _saved: Position) -> Vec<RecordChange> {
            Vec::new()
        }

        async fn check_resume(
            &mut self,
            _resume: &Resume<'_>,
        ) -> Result<(), ResumeError<io::Error>> {
            Ok(())
        }

        fn plan(&self) -> &Arc<Plan> {
            &self.plan
        }

        fn estimated_rows(&self, _table: usize) -> Option<u64> {
            None
        }

        async fn begin_fill(&mut self, _stage: FillStage) -> Result<FillReport, io::Error> {
            Ok(FillReport::default())
        }

        async fn read_rows(
            &mut self,
            _table: usize,
            _after: Option<&RowKey>,
        ) -> Result<Option<ChangeBatch>, io::Error> {
            Ok(self.rows.take())
        }

        async fn read_again(
            &mut self,
            _table: usize,
            _rows: &[(RowKey, TransactionId)],
        ) -> Result<Option<ChangeBatch>, io::Error> {
            panic!("read rows again before streaming");
        }

        async fn shown(&mut self) -> Result<Option<Position>, io::Error> {
            Ok(None)
        }

        /// Where the pipeline began, so that no stream is needed before the copies are
        /// written, and then past it.
        async fn fill_end(&mut self) -> Result<Position, io::Error> {
            self.ends += 0x10;
            Ok(at(self.ends))
        }

        async fn check_fill(&mut self, _stage: FillStage) -> Result<FillReport, io::Error> {
            std::future::pending().await
        }

        async fn start(&mut self, _after: Position) -> Result<(), io::Error> {
            std::future::pending().await
        }

        async fn stop(&mut self) -> Result<(), io::Error> {
            panic!("stopped before streaming");
        }

        async fn next(&mut self) -> Result<Option<SourceEvent>, io::Error> {
            std::future::pending().await
        }

        fn confirm(&mut self, position: Position) {
            panic!("confirmed {position:?} before streaming");
        }

        async fn shutdown(self) {}
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_while_the_source_starts_ends_the_run() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("changes.jsonl");
        let dest = JsonlFile::lock(&path).unwrap();
        let source = NeverStarts::new("select id from orders", &[]);
        // after the copies are written, which takes no time here
        let stop = tokio::time::sleep(Duration::from_secs(1));
        let state = StateDir::new(dir.path());
        let run = run_with(source, dest, &state, None, Timings::default(), stop);
        let result = tokio::time::timeout(Duration::from_secs(5), run)
            .await
            .expect("the run ended");
        assert!(result.is_ok(), "{result:?}");
        let written = std::fs::read_to_string(&path).unwrap();
        assert!(
            written
                .ends_with("\n{\"fill\":\"rows\",\"flush\":1}\n{\"fill\":\"done\",\"flush\":2,\"end\":\"00000000000000000000000000000020\"}\n"),
            "{written}"
        );
    }

    #[tokio::test]
    async fn a_row_a_model_cannot_compute_ends_with_all_three_steps() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("changes.jsonl");
        let dest = JsonlFile::lock(&path).unwrap();
        let source = NeverStarts::new("select id, 10 / id as x from orders", &[5, 0]);
        let state = StateDir::new(dir.path());
        let error = run_with(
            source,
            dest,
            &state,
            None,
            Timings::default(),
            std::future::pending(),
        )
        .await
        .unwrap_err();
        assert!(matches!(error.what, Failed::Model(_)), "{error:?}");
        assert_eq!(
            error.to_string(),
            format!(
                "model orders cannot compute `x` for a row of public.orders: division by zero, while copying the table. A restart meets the same row again. Make the model guard against it, for example with a / nullif(b, 0), or fix the row on the source. Then start over.\n  To start over, delete the state file, if it is there:\n    rm -f {state}\n  then move the change file aside:\n    mv {path} {path}.old\n  and on the source:\n    SELECT drop_the_slot('slot_a');",
                state = dir.path().join("state.redb").display(),
                path = path.display()
            )
        );
    }

    /// The destination is ahead: a run died before it could save what that had.
    #[tokio::test(start_paused = true)]
    async fn the_source_starts_after_the_saved_position() {
        use crate::engine::fake::write_copies;
        use crate::engine::fake::{Call, FakeDest, FakeSource, Recorder, names, state_at};

        let recorder = Recorder::new();
        let source = FakeSource::new(&recorder, 0x100);
        let mut state = state_at(&source, 0x100, None).await;
        // where the destination is: the copies are live, and nothing has to say so
        write_copies(&mut state, &source, 1, 0x300).await;
        let mut dest = FakeDest::new(&recorder, Some(at(0x300)));
        dest.found = Ok(Some(Found {
            names: names("slot_a"),
            pairing: Ok(state.saved().pairing),
        }));
        let dir = StateDir::new(Path::new("/srv/slip/state"));
        let stop = tokio::time::sleep(Duration::from_secs(1));
        let state = Some(Opened::State(state));
        let run = run_with(source, dest, &dir, state, Timings::default(), stop);
        assert!(run.await.is_ok());
        assert_eq!(
            recorder.made(),
            [
                Call::Look,
                Call::CheckCopies(Standing::Filled {
                    flush: 1,
                    fill_end: at(0x300),
                    saved: at(0x100),
                }),
                Call::CheckResume(0x100, Some(0x300)),
                Call::Open(false),
                Call::Start(0x100),
                Call::Flush(Some(0x300)),
                Call::Shutdown,
            ]
        );
    }

    /// A run died while it wrote the copies, after a flush of the destination that the state
    /// did not get any more.
    #[tokio::test(start_paused = true)]
    async fn the_writing_goes_on_after_the_destinations_last_flush() {
        use crate::engine::fake::{Call, FakeDest, FakeSource, Recorder, names};
        use crate::engine::fake::{mirrored_state_at, state_dir};

        // The first flush of all, the one that ended the writing, and none: a destination
        // that cannot tell its last one has the state's.
        for (state_has, destination_has, last) in [(0, Some(1), 1), (1, Some(2), 2), (1, None, 1)] {
            let recorder = Recorder::new();
            let mut source = FakeSource::new(&recorder, 0x100);
            source.fill_end = at(0x200);
            let mut state = mirrored_state_at(&source, 0x100, &[&[7]]).await;
            if state_has == 1 {
                recorder.flushed(1);
                let done = state.saved().read[0].clone();
                state.rows_written(1, 0, done).await.unwrap();
            }
            recorder.flushed(last);
            recorder.clear();
            let mut dest = FakeDest::new(&recorder, None);
            dest.found = Ok(Some(Found {
                names: names("slot_a"),
                pairing: Ok(state.saved().pairing),
            }));
            dest.checked = Ok(Reached {
                position: None,
                flush: destination_has,
                cuts_back: false,
            });
            let dir = state_dir(&recorder, None);
            let stop = tokio::time::sleep(Duration::from_secs(1));
            let state = Some(Opened::State(state));
            let run = run_with(source, dest, &dir, state, Timings::default(), stop);
            assert!(run.await.is_ok());
            let numbers: Vec<Call> = recorder
                .made()
                .into_iter()
                .filter(|call| {
                    use Call::*;
                    matches!(
                        call,
                        FillFlush(_) | SaveFill(_) | FillEnd(..) | SaveFillEnd(..)
                    )
                })
                .collect();
            let next = last + 1;
            let end = |n| [Call::FillEnd(n, 0x200), Call::SaveFillEnd(n, 0x200)];
            let expected = match state_has {
                0 => [
                    &[Call::FillFlush(next), Call::SaveFill(next)][..],
                    &end(next + 1),
                ]
                .concat(),
                _ => end(next).to_vec(),
            };
            assert_eq!(numbers, expected);
        }
    }

    /// The whole way of a new pipeline: the stream is started twice, each time at the saved
    /// position, and what comes after the copies were written goes to them.
    #[tokio::test(start_paused = true)]
    async fn the_stream_goes_on_where_the_copies_were_written() {
        use crate::engine::fake::{Call::*, FakeDest, FakeSource, ReadStep, Recorder};
        use crate::engine::fake::{begin, commit};
        use crate::engine::fake::{inserted, state_dir, txn, wait};

        let recorder = Recorder::new();
        let mut source = FakeSource::new(&recorder, 0x100);
        source.reads = vec![[ReadStep::Rows(vec![1, 2])].into()];
        source.fill_end = at(0x200);
        source.script = txn(0x100, 3, 0x200).into();
        // The source sends again what the slot was not told.
        source.second = [begin(0x100), inserted(3), commit(0x200)].into();
        source.second.extend(txn(0x200, 4, 0x300));
        source.second.push_back(wait(60_000));
        let mut dest = FakeDest::new(&recorder, None);
        dest.checked = Ok(Reached::default());
        let dir = state_dir(&recorder, None);
        let stop = tokio::time::sleep(Duration::from_secs(5));
        let run = run_with(source, dest, &dir, None, Timings::default(), stop);
        assert!(run.await.is_ok());
        let mut made = recorder.made();
        let caught_up = made.iter().position(|call| *call == SaveCaughtUp).unwrap();
        assert_eq!(
            made.drain(caught_up..).collect::<Vec<_>>(),
            [
                SaveCaughtUp,
                Stop,
                BeginFill(FillStage::Writing {
                    rows_written: 0,
                    of: 2,
                }),
                FillRows(0, 3),
                FillFlush(1),
                SaveFill(1),
                FillEnd(2, 0x200),
                SaveFillEnd(2, 0x200),
                Start(0x200),
                // The copies are at their end already.
                Progress(0x200),
                Flush(Some(0x200)),
                Changes(0, 4),
                Commit(0x300),
                Flush(Some(0x300)),
                Save(0x300),
                Confirm(0x300),
                Flush(Some(0x300)),
                Shutdown,
            ]
        );
    }

    /// The run ends with the last confirmation of the second step on its way.
    #[tokio::test(start_paused = true)]
    async fn a_stop_in_the_first_copy_shuts_the_source_down() {
        use crate::engine::fake::{Call, FakeDest, FakeSource, Recorder, state_dir, txn, wait};

        let recorder = Recorder::new();
        let mut source = FakeSource::new(&recorder, 0x100);
        source.fill_end = at(0x900);
        source.script = txn(0x100, 3, 0x200).into();
        source.script.push_back(wait(60_000));
        let mut dest = FakeDest::new(&recorder, None);
        dest.checked = Ok(Reached::default());
        let dir = state_dir(&recorder, None);
        let stop = tokio::time::sleep(Duration::from_secs(5));
        let run = run_with(source, dest, &dir, None, Timings::default(), stop);
        assert!(run.await.is_ok());
        let made = recorder.made();
        let end = [Call::Save(0x200), Call::Confirm(0x200), Call::Shutdown];
        assert!(made.ends_with(&end), "{made:?}");
    }

    /// How many rows are written at once.
    const PAGE: u64 = crate::change::BATCH_ROWS as u64;

    /// A pipeline with a real change file and a real state file, in a folder of its own.
    struct Files {
        folder: tempfile::TempDir,
    }

    impl Files {
        fn new() -> Files {
            let folder = tempfile::tempdir().unwrap();
            std::fs::create_dir(folder.path().join("state")).unwrap();
            Files { folder }
        }

        fn at(&self, name: &str) -> PathBuf {
            self.folder.path().join(name)
        }

        fn copy(&self, from: &str, to: &str) {
            std::fs::copy(self.at(from), self.at(to)).unwrap();
        }

        /// Writes so many more pages of a mirror, each with a flush of its own, and is stopped
        /// then. The first run reads the four pages that there are.
        async fn run(&self, pages: u64) -> Result<(), RunError> {
            use crate::engine::fake::{Call, FakeSource, ReadStep, Recorder};

            let recorder = Recorder::new();
            let mut source = FakeSource::new(&recorder, 0x100);
            source.reads = vec![[ReadStep::Rows((1..=4 * PAGE as i64).collect())].into()];
            // No stream is needed before the copies are written.
            source.fill_end = at(0x100);
            let dest = JsonlFile::lock(&self.at("changes.jsonl")).unwrap();
            let dir = StateDir::new(&self.at("state"));
            let state = State::open(&dir).unwrap();
            // Every page is flushed, and then the source is checked.
            let timings = Timings {
                fill_flush_every: Duration::ZERO,
                report_every: Duration::ZERO,
                ..Timings::default()
            };
            let stop = std::future::poll_fn(move |_| {
                let calls = recorder.made().into_iter();
                let written = calls.filter(|call| {
                    let (Call::BeginFill(stage) | Call::Check(stage)) = call else {
                        return false;
                    };
                    matches!(stage, FillStage::Writing { .. })
                });
                // It is asked again before each page, so nothing has to wake it.
                match written.count() as u64 > pages {
                    true => Poll::Ready(()),
                    false => Poll::Pending,
                }
            });
            run_with(source, dest, &dir, state, timings, stop).await
        }

        /// The state's last flush, and how many pages it has.
        fn saved(&self) -> (u64, u64) {
            let state = State::open(&StateDir::new(&self.at("state")));
            let Some(Opened::State(state)) = state.unwrap() else {
                panic!("the run left no state");
            };
            (state.saved().flush, state.saved().written[0].rows / PAGE)
        }

        /// The next start is refused with T7, for these flushes.
        async fn is_behind(&self, file: u64, state: u64) {
            let error = self.run(1).await.expect_err("T7").to_string();
            let expected = format!(
                "{} is behind the state in {}: it has flush {file} of the first copy, and the state flush {state}, for example after a restore of the destination. Rows are missing from it. Start over.",
                self.at("changes.jsonl").display(),
                self.at("state").display()
            );
            assert!(error.starts_with(&expected), "{error}");
        }
    }

    /// The file is kept as a kill left it, with a flush that the state did not get, and is
    /// put back after a later run. Were that flush's number used again, the state's could be
    /// taken for it, and the rows that the file does not have would stay missing.
    #[tokio::test(start_paused = true)]
    async fn a_file_put_back_from_between_a_kill_and_the_next_start_is_t7() {
        let files = Files::new();
        files.run(1).await.unwrap();
        files.copy("state/state.redb", "state.old");
        files.run(1).await.unwrap();
        // killed before the state had flush 2
        files.copy("state.old", "state/state.redb");
        assert_eq!(files.saved(), (1, 1));
        files.copy("changes.jsonl", "changes.old");

        files.run(2).await.unwrap();
        assert_eq!(files.saved(), (4, 3));
        files.copy("changes.old", "changes.jsonl");
        files.is_behind(2, 4).await;
    }

    /// An older state cuts the file back to its own flush. The newer one that is put back
    /// must not find anything there that stands for the rows that were cut.
    #[tokio::test(start_paused = true)]
    async fn a_state_put_back_after_an_older_one_cut_the_file_is_t7() {
        let files = Files::new();
        files.run(1).await.unwrap();
        files.copy("state/state.redb", "state.old");
        files.run(1).await.unwrap();
        assert_eq!(files.saved(), (2, 2));
        files.copy("state/state.redb", "state.new");

        files.copy("state.old", "state/state.redb");
        files.run(0).await.unwrap();
        assert_eq!(files.saved(), (1, 1));
        files.copy("state.new", "state/state.redb");
        files.is_behind(1, 2).await;
    }

    /// Whoever follows the steps finds nothing that still holds the file.
    #[tokio::test(start_paused = true)]
    async fn an_older_state_file_is_let_go_when_the_run_ends() {
        let files = Files::new();
        files.run(1).await.unwrap();
        let path = files.at("state/state.redb");
        {
            let store = RedbStores.open(&path).unwrap().unwrap();
            let version = Write::Put {
                table: "meta",
                key: "version".into(),
                value: vec![0, 0, 0, 1].into(),
            };
            store.save(&[version]).unwrap();
        }
        let error = files.run(1).await.expect_err("T3").to_string();
        let expected = format!(
            "the state file {path} was written by an earlier slip-stream (format 1), which kept no mirrors of the source's tables. Start over.\n  To start over, delete the state file, if it is there:\n    rm -f {path}\n",
            path = path.display()
        );
        assert!(error.starts_with(&expected), "{error}");
        let opened = State::open(&StateDir::new(&files.at("state"))).unwrap();
        assert!(matches!(opened, Some(Opened::Older(_))));
    }

    #[tokio::test]
    async fn what_a_start_logs_reads_as_specified() {
        use crate::engine::fake::{FakeSource, Recorder, state_at};

        let source = FakeSource::new(&Recorder::new(), 0x10);
        let state = state_at(&source, 0x10, None).await.saved().clone();
        let line = |state: Saved, held: Option<u64>| started_line(&source, &state, held.map(at));
        let done = |rows, done| Progress {
            after: Some("key".into()),
            rows,
            done,
        };
        let empty = Progress {
            done: true,
            ..Progress::default()
        };
        for (read, expected) in [
            (
                [Progress::default(), Progress::default()],
                "starting at the source's confirmed position at 0x10",
            ),
            // in a table, between two, and after them
            (
                [done(3072, false), Progress::default()],
                "resuming the first copy after 3072 rows read",
            ),
            (
                [done(3072, true), Progress::default()],
                "resuming the first copy after 3072 rows read",
            ),
            (
                [done(3072, true), done(5, true)],
                "resuming the first copy after 3077 rows read",
            ),
            (
                [empty, Progress::default()],
                "resuming the first copy after 0 rows read",
            ),
        ] {
            let state = Saved {
                read: read.to_vec(),
                ..state.clone()
            };
            assert_eq!(line(state, None), expected);
        }

        // Step 2, which another number of rounds does not change, and step 3.
        for round in [1, 2] {
            let state = Saved {
                first_copy: FirstCopy::CatchUp {
                    end: at(0x200),
                    round,
                },
                read: vec![done(3072, true)],
                ..state.clone()
            };
            assert_eq!(
                line(state, None),
                "resuming the first copy at at 0x10; catching up to at 0x200"
            );
        }
        for (written, rows) in [
            ([Progress::default(), Progress::default()], 0),
            ([done(3072, true), done(5, false)], 3077),
        ] {
            let state = Saved {
                first_copy: FirstCopy::Write,
                read: vec![done(4000, true), done(1000, true)],
                written: written.to_vec(),
                ..state.clone()
            };
            assert_eq!(
                line(state, None),
                format!("resuming the first copy after {rows} rows written")
            );
        }

        let written = |end: u64| Saved {
            first_copy: FirstCopy::Written {
                at: at(0x10),
                end: at(end),
            },
            ..state.clone()
        };
        for (held, expected) in [
            (
                Some(0x150),
                "resuming after at 0x10; the destination already has everything up to at 0x150; catching up to the fill end at 0x200",
            ),
            (
                None,
                "resuming after at 0x10; catching up to the fill end at 0x200",
            ),
            (
                Some(0x200),
                "resuming after at 0x10; the destination already has everything up to at 0x200",
            ),
            (
                Some(0x300),
                "resuming after at 0x10; the destination already has everything up to at 0x300",
            ),
        ] {
            assert_eq!(line(written(0x200), held), expected);
        }
        assert_eq!(line(written(0x10), Some(0x10)), "resuming after at 0x10");
    }
}
