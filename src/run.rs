//! Running a loaded pipeline.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::time::{Duration, Instant};

use crate::config::{DestinationKind, Pipeline, PostgresDestConfig, SourceKind};
use crate::dest::Destination;
use crate::dest::jsonl::JsonlFile;
use crate::dest::postgres::PostgresDest;
use crate::dest::postgres::checks::{DestError, compare_servers};
use crate::engine::{self, EngineError, FillStart, ModelError, Timings};
use crate::fill::Opened;
use crate::position::Position;
use crate::source::Source;
use crate::source::postgres::PostgresSource;
use crate::source::postgres::checks::CheckError;

#[derive(Debug)]
pub enum RunError {
    /// Any source's error: its startup checks, or the stream failing.
    Source(Box<dyn std::error::Error + Send + Sync>),
    /// Any destination's error: opening it, or the stream failing.
    Destination(Box<dyn std::error::Error + Send + Sync>),
    /// A row that a model cannot compute, and the destination's steps to start
    /// over.
    Model {
        error: Box<ModelError>,
        start_over: String,
    },
}

impl fmt::Display for RunError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RunError::Source(error) => error.fmt(f),
            RunError::Destination(error) => error.fmt(f),
            RunError::Model { error, start_over } => write!(f, "{error}{start_over}"),
        }
    }
}

impl std::error::Error for RunError {}

/// How long a new connection may wait for the last one's sessions to end, which hold
/// the destination's schema and the source's slot.
const HANDOVER: Duration = Duration::from_secs(30);

/// Runs `pipeline` until `stop` resolves. A jsonl destination: locks the
/// change file, connects to the source and checks it, then streams. A
/// postgres destination: connects to it and checks it first, then the source,
/// then compares the two, then streams.
/// A stop while connecting ends the run at once.
pub async fn run_pipeline(
    pipeline: &Pipeline,
    timings: Timings,
    stop: impl Future<Output = ()>,
) -> Result<(), RunError> {
    tokio::pin!(stop);
    match &pipeline.destination.kind {
        DestinationKind::Jsonl { path } => {
            let dest =
                JsonlFile::lock(path).map_err(|error| RunError::Destination(Box::new(error)))?;
            let Some(source) = connect_source(pipeline, timings, &mut stop).await? else {
                return Ok(());
            };
            run_with(source, dest, timings, stop).await
        }
        DestinationKind::Postgres(config) => {
            let mut last: Option<String> = None;
            loop {
                let since = last.as_ref().map(|_| Instant::now());
                let result = loop {
                    let run = run_to_postgres(pipeline, config, timings, stop.as_mut()).await;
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

/// One run to a Postgres destination, from connecting on.
async fn run_to_postgres(
    pipeline: &Pipeline,
    config: &PostgresDestConfig,
    timings: Timings,
    mut stop: Pin<&mut impl Future<Output = ()>>,
) -> Result<(), RunError> {
    let models: Vec<String> = pipeline.models.iter().map(|m| m.name.clone()).collect();
    let dest = tokio::select! {
        biased;
        () = &mut stop => return stopped_before_streaming(),
        connected = PostgresDest::connect(config, &models) => {
            connected.map_err(|error| RunError::Destination(Box::new(error)))?
        }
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
    let Some(source) = connect_source(pipeline, timings, &mut stop).await? else {
        return Ok(());
    };
    compare_servers(source.instance(), dest.instance(), dest.endpoint())
        .map_err(|error| RunError::Destination(Box::new(error)))?;
    run_with(source, dest, timings, stop).await
}

/// Why the destination refused a value, if a type that changed may be the reason.
fn outdated_type(result: &Result<(), RunError>) -> Option<String> {
    let Err(RunError::Destination(error)) = result else {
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
    match error {
        RunError::Destination(error) => matches!(
            error.downcast_ref::<DestError>(),
            Some(DestError::Locked { .. })
        ),
        RunError::Source(error) => matches!(
            error.downcast_ref::<CheckError>(),
            Some(CheckError::SlotInUse { .. })
        ),
        RunError::Model { .. } => false,
    }
}

/// Connects to the source, checks it, and says so. `None` means `stop` came
/// first. The one place outside the source's own module that names a source
/// kind; a new kind adds an arm.
async fn connect_source(
    pipeline: &Pipeline,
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
                connected = PostgresSource::connect(config, &pipeline.models) => {
                    connected.map_err(|error| RunError::Source(Box::new(error)))?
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

/// The run itself, for any source and destination: checks the destination
/// against the source's stream and recovers it, fills it with the source's rows
/// if it is still to be filled, starts the source after the destination's
/// position, and streams until `stop` resolves. A stop during the fill commits
/// what was copied and ends the run; one while the source starts ends it at once.
pub async fn run_with<S: Source, D: Destination>(
    mut source: S,
    mut dest: D,
    timings: Timings,
    stop: impl Future<Output = ()>,
) -> Result<(), RunError> {
    let confirmed = source.identity().confirmed;
    let opened = dest
        .open(source.identity(), source.plan())
        .await
        .map_err(|error| RunError::Destination(Box::new(error)))?;
    eprintln!("info: {}", opened_line(&opened, confirmed));
    tokio::pin!(stop);
    let position = opened.position();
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
            let filled = engine::fill(&mut source, &mut dest, start, timings, stop.as_mut())
                .await
                .map_err(|error| run_error(error, &dest))?;
            match filled {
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
        started = source.start(position) => {
            started.map_err(|error| RunError::Source(Box::new(error)))?;
        }
    }
    // A destination with no position yet starts at the source's confirmed
    // position, its `slot_start`, and so never records a position below it.
    let resume = position.unwrap_or(confirmed);
    let stopped = engine::stream(&mut source, &mut dest, resume, fill_end, timings, stop)
        .await
        .map_err(|error| run_error(error, &dest))?;
    eprintln!("info: stopped cleanly at {stopped}");
    // Only after a clean stop. After an error the source is dropped with any
    // confirmation it has not sent: the file is then ahead of the source,
    // which recovery expects.
    source.shutdown().await;
    Ok(())
}

/// What `open` found, for the log.
fn opened_line(opened: &Opened, confirmed: Position) -> String {
    match opened {
        Opened::Filling {
            done: 0,
            after: None,
            ..
        }
        | Opened::Current { position: None } => {
            format!("starting at the source's confirmed position {confirmed}")
        }
        Opened::Filling { rows_read, .. } => {
            format!("resuming the fill after {rows_read} rows")
        }
        Opened::CatchingUp { fill_end, position } => format!(
            "resuming after {}; catching up to the fill end {fill_end}",
            position.unwrap_or(confirmed)
        ),
        Opened::Current {
            position: Some(position),
        } => format!("resuming after {position}"),
    }
}

/// What an engine's error says to the user, with the steps `dest` gives.
fn run_error<S, D>(error: EngineError<S, D::Error>, dest: &D) -> RunError
where
    S: std::error::Error + Send + Sync + 'static,
    D: Destination,
{
    match error {
        EngineError::Source(error) => RunError::Source(Box::new(error)),
        EngineError::Destination(error) => RunError::Destination(Box::new(error)),
        EngineError::Model(error) => RunError::Model {
            error: Box::new(error),
            start_over: dest.start_over(),
        },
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
    use std::sync::Arc;
    use std::time::Duration;

    use super::*;
    use crate::change::{ChangeBatch, ChangeBatchBuilder, ColumnSpec, Op, ValueKind, ValueRef};
    use crate::config::TableName;
    use crate::fill::{FillReport, FillStage, KeyValue, RowKey};
    use crate::model::{Plan, plan_over};
    use crate::source::{SourceEvent, StreamIdentity, TableShape};

    /// A source of one table, whose `start` never finishes.
    struct NeverStarts {
        identity: StreamIdentity,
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
                identity: StreamIdentity {
                    names: vec![("slot", "slot_a".to_string())],
                    timeline: 1,
                    confirmed: Position(0x10),
                    head: Position(0x10),
                },
                rows: Some(rows.finish(&shape.table)),
                plan: plan_over(vec![shape], &[("orders", sql)]),
            }
        }
    }

    impl Source for NeverStarts {
        type Error = io::Error;

        fn identity(&self) -> &StreamIdentity {
            &self.identity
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

        async fn start(&mut self, _after: Option<Position>) -> Result<(), io::Error> {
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
        let run = run_with(source, dest, Timings::default(), stop);
        let result = tokio::time::timeout(Duration::from_secs(5), run)
            .await
            .expect("the run ended");
        assert!(result.is_ok(), "{result:?}");
        let written = std::fs::read_to_string(&path).unwrap();
        assert!(
            written.ends_with("\n{\"fill\":\"done\",\"end\":\"0/20\"}\n"),
            "{written}"
        );
    }

    #[tokio::test]
    async fn a_row_a_model_cannot_compute_ends_with_the_destinations_steps() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("changes.jsonl");
        let dest = JsonlFile::lock(&path).unwrap();
        let source = NeverStarts::new("select id, 10 / id as x from orders", &[5, 0]);
        let error = run_with(source, dest, Timings::default(), std::future::pending())
            .await
            .unwrap_err();
        assert!(matches!(error, RunError::Model { .. }), "{error:?}");
        assert_eq!(
            error.to_string(),
            format!(
                "model orders cannot compute `x` for a row of public.orders: division by zero, while copying the table. A restart meets the same row again. Make the model guard against it, for example with a / nullif(b, 0), or fix the row on the source. Then start over with a new slot and a new change file: recreate slot slot_a on the source, then move {} aside.",
                path.display()
            )
        );
    }

    #[test]
    fn what_open_found_reads_as_specified() {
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
            "resuming after 0/150; catching up to the fill end 0/200"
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
            "resuming after 0/300"
        );
        assert_eq!(
            line(Opened::Current { position: None }),
            "starting at the source's confirmed position 0/10"
        );
    }
}
