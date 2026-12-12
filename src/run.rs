//! Running a loaded pipeline.

use std::fmt;
use std::future::Future;

use crate::config::{DestinationKind, Pipeline, SourceKind};
use crate::dest::Destination;
use crate::dest::jsonl::JsonlFile;
use crate::dest::postgres::PostgresDest;
use crate::dest::postgres::checks::compare_servers;
use crate::engine::{self, EngineError, Timings};
use crate::source::Source;
use crate::source::postgres::PostgresSource;

#[derive(Debug)]
pub enum RunError {
    DestinationNotSupported {
        name: String,
    },
    /// Any source's error: its startup checks, or the stream failing.
    Source(Box<dyn std::error::Error + Send + Sync>),
    /// Any destination's error: opening it, or the stream failing.
    Destination(Box<dyn std::error::Error + Send + Sync>),
}

impl fmt::Display for RunError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RunError::DestinationNotSupported { name } => write!(
                f,
                "[destination.{name}] is a postgres destination, which slip-stream cannot write to yet: use a jsonl destination"
            ),
            RunError::Source(error) => error.fmt(f),
            RunError::Destination(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for RunError {}

/// Runs `pipeline` until `stop` resolves. A jsonl destination: locks the
/// change file, connects to the source and checks it, then streams. A
/// postgres destination: connects to it and checks it first, then the source,
/// then compares the two; it cannot be written to yet, so the run ends there.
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
            Err(RunError::DestinationNotSupported {
                name: pipeline.destination.name.clone(),
            })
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
/// against the source's stream and recovers it, starts the source after the
/// destination's position, and streams until `stop` resolves. A stop while the
/// source starts ends the run at once.
pub async fn run_with<S: Source, D: Destination>(
    mut source: S,
    mut dest: D,
    timings: Timings,
    stop: impl Future<Output = ()>,
) -> Result<(), RunError> {
    let confirmed = source.identity().confirmed;
    let file_position = dest
        .open(source.identity(), source.shape())
        .await
        .map_err(|error| RunError::Destination(Box::new(error)))?;
    match file_position {
        Some(position) => eprintln!("info: resuming after {position}"),
        None => eprintln!("info: starting at the source's confirmed position {confirmed}"),
    }
    tokio::pin!(stop);
    tokio::select! {
        biased;
        // Nothing was written or confirmed yet. The source is dropped: its
        // start did not finish, so there is nothing for `shutdown` to deliver.
        () = &mut stop => return stopped_before_streaming(),
        started = source.start(file_position) => {
            started.map_err(|error| RunError::Source(Box::new(error)))?;
        }
    }
    // A new file starts at the source's confirmed position, its `slot_start`,
    // and so never records a position at or below it.
    let resume = file_position.unwrap_or(confirmed);
    let stopped = engine::stream(&mut source, &mut dest, resume, timings, stop)
        .await
        .map_err(|error| match error {
            EngineError::Source(error) => RunError::Source(Box::new(error)),
            EngineError::Destination(error) => RunError::Destination(Box::new(error)),
        })?;
    eprintln!("info: stopped cleanly at {stopped}");
    // Only after a clean stop. After an error the source is dropped with any
    // confirmation it has not sent: the file is then ahead of the source,
    // which recovery expects.
    source.shutdown().await;
    Ok(())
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
    use crate::change::{ColumnSpec, ValueKind};
    use crate::config::TableName;
    use crate::position::Position;
    use crate::source::{SourceEvent, StreamIdentity, TableShape};

    /// A source whose `start` never finishes.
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
        let dest = JsonlFile::lock(&dir.path().join("changes.jsonl")).unwrap();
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
        let run = run_with(source, dest, Timings::default(), async {});
        let result = tokio::time::timeout(Duration::from_secs(5), run)
            .await
            .expect("the run ended");
        assert!(result.is_ok(), "{result:?}");
    }
}
