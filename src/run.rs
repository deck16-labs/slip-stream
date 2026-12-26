//! Running a loaded pipeline.

use std::fmt;
use std::future::Future;

use crate::config::{DestinationKind, Pipeline, SourceKind};
use crate::dest::Destination;
use crate::dest::jsonl::JsonlFile;
use crate::dest::postgres::PostgresDest;
use crate::dest::postgres::checks::compare_servers;
use crate::engine::{self, EngineError, Timings};
use crate::fill::Opened;
use crate::position::Position;
use crate::source::Source;
use crate::source::postgres::PostgresSource;

#[derive(Debug)]
pub enum RunError {
    /// Any source's error: its startup checks, or the stream failing.
    Source(Box<dyn std::error::Error + Send + Sync>),
    /// Any destination's error: opening it, or the stream failing.
    Destination(Box<dyn std::error::Error + Send + Sync>),
}

impl fmt::Display for RunError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RunError::Source(error) => error.fmt(f),
            RunError::Destination(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for RunError {}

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
            let Some(source) = connect_source(pipeline, &mut stop).await? else {
                return Ok(());
            };
            run_with(source, dest, timings, stop).await
        }
        DestinationKind::Postgres(config) => {
            // the copy is named for the source table, without its schema
            let copy = match &pipeline.source.kind {
                SourceKind::Postgres(source) => source.table.name.as_str(),
            };
            let dest = tokio::select! {
                biased;
                () = &mut stop => return stopped_before_streaming(),
                connected = PostgresDest::connect(config, copy) => {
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
            let Some(source) = connect_source(pipeline, &mut stop).await? else {
                return Ok(());
            };
            compare_servers(source.instance(), dest.instance(), dest.endpoint())
                .map_err(|error| RunError::Destination(Box::new(error)))?;
            run_with(source, dest, timings, stop).await
        }
    }
}

/// Connects to the source, checks it, and says so. `None` means `stop` came
/// first. The one place outside the source's own module that names a source
/// kind; a new kind adds an arm.
async fn connect_source(
    pipeline: &Pipeline,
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
                connected = PostgresSource::connect(config) => {
                    connected.map_err(|error| RunError::Source(Box::new(error)))?
                }
            };
            eprintln!(
                "info: connected to {} (Postgres {})",
                source.endpoint(),
                source.server_version()
            );
            eprintln!(
                "info: source checks passed for {}, publication {}, slot {}",
                config.table, config.publication, config.slot
            );
            Ok(Some(source))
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
        .open(source.identity(), source.shape())
        .await
        .map_err(|error| RunError::Destination(Box::new(error)))?;
    eprintln!("info: {}", opened_line(&opened, confirmed));
    tokio::pin!(stop);
    let position = opened.position();
    let fill_end = match opened {
        Opened::Filling { after, rows_copied } => {
            let filled = engine::fill(
                &mut source,
                &mut dest,
                after,
                rows_copied,
                timings,
                stop.as_mut(),
            )
            .await
            .map_err(run_error)?;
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
        .map_err(run_error)?;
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
            after: Some(_),
            rows_copied,
        } => format!("resuming the fill after {rows_copied} rows"),
        Opened::CatchingUp { fill_end, position } => format!(
            "resuming after {}; catching up to the fill end {fill_end}",
            position.unwrap_or(confirmed)
        ),
        Opened::Current {
            position: Some(position),
        } => format!("resuming after {position}"),
        Opened::Filling { after: None, .. } | Opened::Current { position: None } => {
            format!("starting at the source's confirmed position {confirmed}")
        }
    }
}

fn run_error<S, D>(error: EngineError<S, D>) -> RunError
where
    S: std::error::Error + Send + Sync + 'static,
    D: std::error::Error + Send + Sync + 'static,
{
    match error {
        EngineError::Source(error) => RunError::Source(Box::new(error)),
        EngineError::Destination(error) => RunError::Destination(Box::new(error)),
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
    use std::time::Duration;

    use super::*;
    use crate::change::{ChangeBatch, ColumnSpec, ValueKind};
    use crate::config::TableName;
    use crate::fill::{FillReport, FillStage, KeyValue, RowKey};
    use crate::source::{SourceEvent, StreamIdentity, TableShape};

    /// A source of an empty table, whose `start` never finishes.
    struct NeverStarts {
        identity: StreamIdentity,
        shape: TableShape,
    }

    impl Source for NeverStarts {
        type Error = io::Error;

        fn identity(&self) -> &StreamIdentity {
            &self.identity
        }

        fn shape(&self) -> &TableShape {
            &self.shape
        }

        fn estimated_rows(&self) -> Option<u64> {
            None
        }

        async fn begin_fill(&mut self, _rows_copied: u64) -> Result<FillReport, io::Error> {
            Ok(FillReport::default())
        }

        async fn read_rows(
            &mut self,
            _after: Option<&RowKey>,
        ) -> Result<Option<ChangeBatch>, io::Error> {
            Ok(None)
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
        let source = NeverStarts {
            identity: StreamIdentity {
                names: vec![("table", "public.orders".to_string())],
                timeline: 1,
                confirmed: Position(0x10),
                head: Position(0x10),
            },
            shape: TableShape {
                table: TableName::parse("public.orders").unwrap(),
                columns: vec![ColumnSpec {
                    name: "id".to_string(),
                    kind: ValueKind::Int64,
                    source_type: None,
                }],
                key: vec![0],
            },
        };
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
    #[test]
    fn what_open_found_reads_as_specified() {
        let line = |opened: Opened| opened_line(&opened, Position(0x10));
        let at = |position: u64| Some(Position(position));
        assert_eq!(
            line(Opened::Filling {
                after: None,
                rows_copied: 0
            }),
            "starting at the source's confirmed position 0/10"
        );
        assert_eq!(
            line(Opened::Filling {
                after: Some(RowKey(vec![KeyValue::Int(7)])),
                rows_copied: 3072
            }),
            "resuming the fill after 3072 rows"
        );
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
