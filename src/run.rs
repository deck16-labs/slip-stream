//! Running a loaded pipeline.

// A run ends with one `RunError`, once, so its size costs nothing.
#![expect(clippy::result_large_err)]

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::time::{Duration, Instant};

use crate::config::{
    DestinationKind, Pipeline, PostgresDestConfig, PostgresSourceConfig, SourceKind,
};
use crate::dest::Destination;
use crate::dest::jsonl::JsonlFile;
use crate::dest::postgres::PostgresDest;
use crate::dest::postgres::checks::{DestError, compare_servers};
use crate::engine::{self, EngineError, FillStart, ModelError, Timings};
use crate::fill::Opened;
use crate::position::Position;
use crate::source::postgres::PostgresSource;
use crate::source::postgres::checks::CheckError;
use crate::source::postgres::slot::recreate_steps;
use crate::source::{Source, StreamNames};
use crate::start::{StartError, Started, start, steps_if_ours};
use crate::start_over::{StartOver, StartsOver};
use crate::state::{self, State, StateDir, StateError};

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
    let models: Vec<String> = pipeline.models.iter().map(|m| m.name.clone()).collect();
    let unusable = |error| RunError::new(error, Failed::destination, None);
    let mut dest = tokio::select! {
        biased;
        () = &mut stop => return stopped_before_streaming(),
        connected = PostgresDest::connect(config, &models) => connected.map_err(unusable)?,
    };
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
        Failed::Model(_) | Failed::State(_) | Failed::Start(_) => false,
    }
}

/// Connects to the source, checks it, and says so. `None` means `stop` came first. An
/// error that starts over gets the steps when `state` and `dest` are this pipeline's.
/// The one place outside the source's own module that names a source kind; a new kind
/// adds an arm.
async fn connect_source(
    pipeline: &Pipeline,
    dir: &StateDir,
    state: Option<&State>,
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
                Err(error) => {
                    let steps = match error.starts_over() {
                        true => steps_without_source(config, dir, state, dest).await,
                        false => None,
                    };
                    return Err(RunError::new(error, Failed::source, steps));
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

/// The steps to start over for a source that could not be connected to. Only the config
/// says which stream it would have been. `None` when the state or the copies are of
/// another one, or cannot say of which.
async fn steps_without_source(
    config: &PostgresSourceConfig,
    dir: &StateDir,
    state: Option<&State>,
    dest: &mut impl Destination,
) -> Option<StartOver> {
    let found = dest.look().await.ok()?;
    let name = |name: &str, value: &str| (name.to_string(), value.to_string());
    let names = StreamNames(vec![
        name("database", &config.conn.database),
        name("slot", &config.slot),
    ]);
    let steps = StartOver {
        state: state::file_in(dir.path()),
        destination: dest.start_over(),
        source: recreate_steps(&config.slot),
    };
    steps_if_ours(
        &names,
        state.map(|state| &state.saved().names),
        found.as_ref().map(|found| &found.names),
        steps,
    )
}

/// The run itself, for any source and destination: pairs `state`, the one in `dir`, with
/// the destination, fills that with the source's rows if it is still to be filled,
/// starts the source after the saved position, and streams until `stop` resolves. A stop
/// during the fill commits what was copied and ends the run; one while the source is
/// asked or starts ends it at once.
pub async fn run_with<S: Source, D: Destination>(
    mut source: S,
    mut dest: D,
    dir: &StateDir,
    state: Option<State>,
    timings: Timings,
    stop: impl Future<Output = ()>,
) -> Result<(), RunError> {
    tokio::pin!(stop);
    let started = start(&mut source, &mut dest, dir, state, stop.as_mut()).await?;
    let Some(Started { mut state, opened }) = started else {
        return stopped_before_streaming();
    };
    let saved = state.saved().position;
    // Without a position of its own, the destination is where the state is.
    let held = opened.position().unwrap_or(saved);
    eprintln!("info: {}", opened_line(&opened, saved));
    let fill_end = match opened {
        Opened::Filling {
            done,
            after,
            rows_read,
            table_rows,
        } => {
            let start = FillStart {
                done,
                after,
                rows_read,
                table_rows,
            };
            let filled = engine::fill(&mut source, &mut dest, start, timings, stop.as_mut()).await;
            match filled.map_err(|error| run_error(error, dir, &source, &dest))? {
                Some(end) => Some(end),
                // Stopped: the next start resumes the fill. Nothing was
                // confirmed, so there is nothing for `shutdown` to deliver.
                None => return Ok(()),
            }
        }
        Opened::CatchingUp { fill_end, .. } => Some(fill_end),
        Opened::Current { .. } => None,
    };
    tokio::select! {
        biased;
        // Nothing was confirmed yet. The source is dropped: its start did
        // not finish, so there is nothing for `shutdown` to deliver.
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
    eprintln!("info: stopped cleanly at {stopped}");
    // Only after a clean stop. After an error the source is dropped with any
    // confirmation it has not sent: the state is then ahead of the source, which the
    // next start expects.
    source.shutdown().await;
    Ok(())
}

/// Where a run goes on, for the log. `saved` is the saved position.
fn opened_line(opened: &Opened, saved: Position) -> String {
    let resuming = match opened.position() {
        Some(held) if held > saved => {
            format!("resuming after {saved}; the destination already has everything up to {held}")
        }
        _ => format!("resuming after {saved}"),
    };
    match opened {
        Opened::Filling {
            done: 0,
            after: None,
            ..
        }
        | Opened::Current { position: None } => {
            format!("starting at the source's confirmed position {saved}")
        }
        Opened::Filling { rows_read, .. } => {
            format!("resuming the fill after {rows_read} rows")
        }
        Opened::CatchingUp { fill_end, .. } => {
            format!("{resuming}; catching up to the fill end {fill_end}")
        }
        Opened::Current { position: Some(_) } => resuming,
    }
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
        EngineError::State(error) => RunError::from(error),
    }
}

/// A stop that came before streaming began: nothing to flush or confirm.
fn stopped_before_streaming() -> Result<(), RunError> {
    eprintln!("info: stopped before streaming started");
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::path::Path;
    use std::sync::Arc;
    use std::time::Duration;

    use super::*;
    use crate::change::{ChangeBatch, ChangeBatchBuilder, ColumnSpec, Op, ValueKind, ValueRef};
    use crate::config::TableName;
    use crate::dest::Found;
    use crate::fill::{FillReport, FillStage, KeyValue, RowKey};
    use crate::model::{Plan, plan_over};
    use crate::source::{RecordChange, Resume, ResumeError, SourceEvent, TableShape};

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

        fn begin(&mut self) -> (Position, Vec<RecordChange>) {
            (Position(0x10), Vec::new())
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

        async fn begin_fill(&mut self, _rows_read: u64) -> Result<FillReport, io::Error> {
            Ok(FillReport::default())
        }

        async fn read_rows(
            &mut self,
            _table: usize,
            _after: Option<&RowKey>,
        ) -> Result<Option<ChangeBatch>, io::Error> {
            Ok(self.rows.take())
        }

        async fn fill_end(&mut self) -> Result<Position, io::Error> {
            Ok(Position(0x20))
        }

        async fn check_fill(&mut self, _stage: FillStage) -> Result<FillReport, io::Error> {
            std::future::pending().await
        }

        async fn start(&mut self, _after: Position) -> Result<(), io::Error> {
            std::future::pending().await
        }

        async fn next(&mut self) -> Result<Option<SourceEvent>, io::Error> {
            std::future::pending().await
        }

        fn confirm(&mut self, position: Position) {
            panic!("confirmed {position} before streaming");
        }

        async fn shutdown(self) {}
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_while_the_source_starts_ends_the_run() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("changes.jsonl");
        let dest = JsonlFile::lock(&path).unwrap();
        let source = NeverStarts::new("select id from orders", &[]);
        // after the fill, which takes no time here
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
                .ends_with("\n{\"fill\":\"done\",\"end\":\"00000000000000000000000000000020\"}\n"),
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
        use crate::engine::fake::{Call, FakeDest, FakeSource, Recorder, names, state_at};

        let recorder = Recorder::new();
        let source = FakeSource::new(&recorder, 0x100);
        let state = state_at(&source, 0x100, None).await;
        let mut dest = FakeDest::new(&recorder, Some(Position(0x300)));
        dest.found = Ok(Some(Found {
            names: names("slot_a"),
            pairing: Ok(state.saved().pairing),
        }));
        let dir = StateDir::new(Path::new("/srv/slip/state"));
        let stop = tokio::time::sleep(Duration::from_secs(1));
        let run = run_with(source, dest, &dir, Some(state), Timings::default(), stop);
        assert!(run.await.is_ok());
        assert_eq!(
            recorder.made(),
            [
                Call::Look,
                Call::CheckCopies(false),
                Call::CheckResume(0x100, Some(0x300)),
                Call::Open(false),
                Call::Start(0x100),
                Call::Flush(Some(0x300)),
            ]
        );
    }

    #[test]
    fn what_a_start_logs_reads_as_specified() {
        let line = |opened: Opened| opened_line(&opened, Position(0x10));
        let at = |position: u64| Some(Position(position));
        assert_eq!(
            line(Opened::Filling {
                done: 0,
                after: None,
                rows_read: 0,
                table_rows: 0,
            }),
            "starting at the source's confirmed position 0/10"
        );
        // In a table, and between two.
        for (done, after, table_rows) in [
            (0, Some(RowKey(vec![KeyValue::Int(7)])), 3072),
            (1, None, 0),
        ] {
            assert_eq!(
                line(Opened::Filling {
                    done,
                    after,
                    rows_read: 3072,
                    table_rows,
                }),
                "resuming the fill after 3072 rows"
            );
        }
        assert_eq!(
            line(Opened::CatchingUp {
                fill_end: Position(0x200),
                position: at(0x150)
            }),
            "resuming after 0/10; the destination already has everything up to 0/150; catching up to the fill end 0/200"
        );
        assert_eq!(
            line(Opened::CatchingUp {
                fill_end: Position(0x200),
                position: None
            }),
            "resuming after 0/10; catching up to the fill end 0/200"
        );
        assert_eq!(
            line(Opened::Current {
                position: at(0x300)
            }),
            "resuming after 0/10; the destination already has everything up to 0/300"
        );
        assert_eq!(
            line(Opened::Current { position: at(0x10) }),
            "resuming after 0/10"
        );
        assert_eq!(
            line(Opened::Current { position: None }),
            "starting at the source's confirmed position 0/10"
        );
    }
}
