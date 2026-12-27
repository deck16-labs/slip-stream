//! A Postgres source, read through a logical replication slot.

pub mod checks;
pub mod connect;
pub mod error;
pub mod fill;
pub mod mapper;
pub mod pgoutput;
pub mod slot;

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use pgwire_replication::{Lsn, PgWireError, ReplicationClient};

use checks::{
    CheckError, SERVER, TableInfo, check_publication, check_readable, check_slot, check_table,
    check_version, server_instance,
};
use connect::{Endpoint, classify_connect, replication_config, sqlstate};
use error::StreamError;
use fill::Reader;
use mapper::ChangeMapper;
use slot::{
    SlotState, fill_start_status, idle_timeout_warning, loss, low_room_warning, progress_text,
    room_level, share, status,
};

use super::{Source, SourceEvent, StreamIdentity, TableShape};
use crate::change::{BATCH_ROWS, ChangeBatch};
use crate::config::PostgresSourceConfig;
use crate::fill::{FillReport, FillStage, RowKey};
use crate::pg::{ServerInstance, no_answer};
use crate::position::Position;

/// How long `shutdown` waits for the last confirmation to reach the server,
/// and how often it looks.
const CONFIRM_WAIT: Duration = Duration::from_secs(2);
const CONFIRM_POLL: Duration = Duration::from_millis(50);

/// How long connecting and the startup checks may take together.
const CONNECT_LIMIT: Duration = Duration::from_secs(30);

/// A checked replication session on a Postgres source, and a second session
/// that reads the table. It holds the client, whose settings hold the
/// password, so it has no `Debug`.
pub struct PostgresSource {
    client: ReplicationClient,
    reader: Reader,
    identity: StreamIdentity,
    shape: TableShape,
    table: TableInfo,
    endpoint: Endpoint,
    server_version: String,
    /// `server_version_num`, which picks the catalog queries.
    version_num: u32,
    instance: ServerInstance,
    database: String,
    slot: String,
    publication: String,
    mapper: ChangeMapper,
    /// Events mapped but not yet returned by `next`.
    queue: VecDeque<SourceEvent>,
    /// The highest position passed to `confirm`.
    confirmed: Option<Position>,
    /// Whether `start` sent START_REPLICATION.
    started: bool,
    watch: Watch,
}

/// What the fill has seen of the slot's room.
#[derive(Default)]
struct Watch {
    /// The slot's room when the fill started, or when catching up after a
    /// restart first saw it; `None` without a limit.
    start_room: Option<i64>,
    /// The room level W1 last warned about: 0 for none, then 1, then 2.
    warned: u8,
    /// The WAL the slot held at the last check, for S21: a slot that has
    /// lost its WAL no longer says.
    last_held: u64,
}

impl PostgresSource {
    /// Connects and runs the startup checks over the replication session,
    /// in the order server, table, publication, slot, readable, then opens the reader.
    /// The replication session runs only `IDENTIFY_SYSTEM`, `SHOW`, `SET
    /// idle_session_timeout`, and `SELECT`s on the catalog. Gives up with S1
    /// if all of it takes longer than 30 s.
    pub async fn connect(config: &PostgresSourceConfig) -> Result<PostgresSource, CheckError> {
        connect_within(config, CONNECT_LIMIT).await
    }

    /// `connect` without its time limit.
    async fn connect_and_check(
        config: &PostgresSourceConfig,
    ) -> Result<PostgresSource, CheckError> {
        let at = Endpoint::from(&config.conn);
        let fail = |error| classify_connect(error, &at);
        let mut client = ReplicationClient::connect_gated(replication_config(config))
            .await
            .map_err(fail)?;
        // A gated client connects in the background; its first command
        // reports a failure to connect, log in, or open the session.
        let system = client.identify_system().await.map_err(fail)?;

        let version_num = show(&mut client, "server_version_num", "the server version").await?;
        let server_version = show(&mut client, "server_version", "the server version").await?;
        let version_num = version_num.parse().map_err(|_| CheckError::Query {
            purpose: "the server version",
            reason: format!("server_version_num is {version_num:?}, not a number"),
        })?;
        check_version(version_num, &at, &server_version)?;
        // The session sits idle until the stream starts, after the fill. The
        // setting exists from Postgres 14, so it is set here rather than at
        // login, where an older server would refuse it before S4 could say why.
        client
            .simple_query("SET idle_session_timeout = 0")
            .await
            .map_err(|error| CheckError::Query {
                purpose: SERVER,
                reason: error.to_string(),
            })?;
        let instance = server_instance(&mut client, &system.system_id).await?;

        let wal_level = show(&mut client, "wal_level", "wal_level").await?;
        if wal_level != "logical" {
            return Err(CheckError::WalLevel {
                at,
                value: wal_level,
            });
        }

        let database = &config.conn.database;
        let table = check_table(&mut client, &config.table, database, &config.slot).await?;
        let stored_generated = check_publication(
            &mut client,
            &config.publication,
            &table,
            &config.slot,
            version_num,
        )
        .await?;
        let confirmed = check_slot(&mut client, &config.slot, database, version_num).await?;
        check_readable(&mut client, &table, &config.conn.user).await?;
        let shape = table.shape(stored_generated);
        let reader = Reader::open(&config.conn, &shape, &config.slot).await?;

        let identity = StreamIdentity {
            names: vec![
                ("system_id", system.system_id),
                ("database", database.clone()),
                ("table", config.table.to_string()),
                ("slot", config.slot.clone()),
            ],
            timeline: system.timeline,
            confirmed,
            head: Position(system.xlogpos.0),
        };
        Ok(PostgresSource {
            client,
            reader,
            identity,
            mapper: ChangeMapper::new(vec![(table.clone(), shape.clone())], config.slot.clone()),
            shape,
            table,
            endpoint: at,
            server_version,
            version_num,
            instance,
            database: database.clone(),
            slot: config.slot.clone(),
            publication: config.publication.clone(),
            queue: VecDeque::new(),
            confirmed: None,
            started: false,
            watch: Watch::default(),
        })
    }

    /// What this stream is: the server, database, table, and slot, the
    /// server's timeline, and the slot's confirmed position.
    pub fn identity(&self) -> &StreamIdentity {
        &self.identity
    }

    /// The table, as the checks found it.
    pub fn table(&self) -> &TableInfo {
        &self.table
    }

    pub fn endpoint(&self) -> &Endpoint {
        &self.endpoint
    }

    /// The planner's estimate of the table's rows; `None` until the table is
    /// first vacuumed or analyzed.
    pub fn estimated_rows(&self) -> Option<u64> {
        self.table.estimated_rows
    }

    /// The next rows of the table in key order after `after`, or from the
    /// start, as one batch of inserts; `None` when there are no more.
    pub async fn read_rows(
        &mut self,
        after: Option<&RowKey>,
    ) -> Result<Option<ChangeBatch>, StreamError> {
        self.read_rows_up_to(after, BATCH_ROWS).await
    }

    /// `read_rows`, with at most `limit` rows in the batch.
    pub async fn read_rows_up_to(
        &mut self,
        after: Option<&RowKey>,
        limit: usize,
    ) -> Result<Option<ChangeBatch>, StreamError> {
        self.reader.read(after, limit).await
    }

    /// Where the fill ends: at or past the commit of every row read so far.
    pub async fn fill_end(&mut self) -> Result<Position, StreamError> {
        self.reader.fill_end().await
    }

    /// Reads the slot when the fill starts, or resumes after `rows_copied`
    /// rows: the WAL it holds and its room, W2 when an idle-slot timeout is
    /// set, and W1 when it is already past its limit. A lost slot is S21.
    pub async fn begin_fill(&mut self, rows_copied: u64) -> Result<FillReport, StreamError> {
        let stage = FillStage::Copying { rows_copied };
        let state = self.watched_slot(stage).await?;
        let estimate = self.estimated_rows();
        self.watch = Watch {
            start_room: state.safe_wal_size,
            warned: 0,
            last_held: state.held.unwrap_or(0),
        };
        let mut warnings = Vec::new();
        if let Some(timeout) = &state.idle_timeout {
            warnings.push(idle_timeout_warning(&self.slot, timeout, estimate));
        }
        if state.unreserved() {
            warnings.push(low_room_warning(
                &self.slot,
                &state,
                self.watch.start_room,
                stage,
                estimate,
            ));
            self.watch.warned = room_level(self.watch.start_room, &state);
        }
        Ok(FillReport {
            status: fill_start_status(&state),
            warnings,
        })
    }

    /// Reads the slot at a progress line of the fill or the catch-up: W1 once
    /// its room falls below a quarter of what it had at the start, and again
    /// below a tenth. A lost slot is S21.
    pub async fn check_fill(&mut self, stage: FillStage) -> Result<FillReport, StreamError> {
        let state = self.watched_slot(stage).await?;
        let estimate = self.estimated_rows();
        let watch = &mut self.watch;
        if watch.start_room.is_none() {
            watch.start_room = state.safe_wal_size;
        }
        let mut warnings = Vec::new();
        let level = room_level(watch.start_room, &state);
        if level > watch.warned {
            warnings.push(low_room_warning(
                &self.slot,
                &state,
                watch.start_room,
                stage,
                estimate,
            ));
            watch.warned = level;
        }
        if let Some(held) = state.held {
            watch.last_held = held;
        }
        Ok(FillReport {
            status: status(&state),
            warnings,
        })
    }

    /// The slot as the reader finds it. A slot that no longer exists is S14
    /// again, and one the source invalidated is S21, with `stage` for how
    /// far the fill had come.
    async fn watched_slot(&self, stage: FillStage) -> Result<SlotState, StreamError> {
        let state = self
            .reader
            .slot_state(&self.slot, self.version_num)
            .await?
            .ok_or_else(|| {
                StreamError::Check(CheckError::NoSlot {
                    slot: self.slot.clone(),
                })
            })?;
        if state.lost() {
            let estimate = self.estimated_rows();
            return Err(StreamError::SlotLost {
                slot: self.slot.clone(),
                loss: loss(&state, self.watch.last_held, share(stage, estimate)),
                progress: progress_text(stage, estimate, true),
            });
        }
        Ok(state)
    }

    /// The server's version, as `SHOW server_version` gives it.
    pub fn server_version(&self) -> &str {
        &self.server_version
    }

    /// The server, database, and encoding, for comparing with the
    /// destination's.
    pub fn instance(&self) -> &ServerInstance {
        &self.instance
    }

    fn stream_error(&self, error: PgWireError) -> StreamError {
        stream_error(error, &self.endpoint, &self.slot, &self.publication)
    }
}

/// `PostgresSource::connect`, giving up with S1 after `limit`. Without it, a
/// host that takes the connection and never answers, such as a stuck
/// pooler, or a check query that stalls, would hold startup forever.
async fn connect_within(
    config: &PostgresSourceConfig,
    limit: Duration,
) -> Result<PostgresSource, CheckError> {
    match tokio::time::timeout(limit, PostgresSource::connect_and_check(config)).await {
        Ok(connected) => connected,
        Err(_) => Err(CheckError::CannotConnect {
            at: Endpoint::from(&config.conn),
            reason: no_answer(limit),
        }),
    }
}

/// The value of a server setting. `purpose` names the check, should it fail.
async fn show(
    client: &mut ReplicationClient,
    setting: &str,
    purpose: &'static str,
) -> Result<String, CheckError> {
    let query = |reason: String| CheckError::Query { purpose, reason };
    let rows = client
        .simple_query(&format!("SHOW {setting}"))
        .await
        .map_err(|error| query(error.to_string()))?;
    let value = rows
        .first()
        .and_then(|row| row.first())
        .and_then(Option::as_ref)
        .ok_or_else(|| query(format!("SHOW {setting} returned no value")))?;
    Ok(String::from_utf8_lossy(value).into_owned())
}

impl Source for PostgresSource {
    type Error = StreamError;

    fn identity(&self) -> &StreamIdentity {
        &self.identity
    }

    fn shape(&self) -> &TableShape {
        &self.shape
    }

    fn estimated_rows(&self) -> Option<u64> {
        PostgresSource::estimated_rows(self)
    }

    async fn begin_fill(&mut self, rows_copied: u64) -> Result<FillReport, StreamError> {
        PostgresSource::begin_fill(self, rows_copied).await
    }

    async fn read_rows(
        &mut self,
        after: Option<&RowKey>,
    ) -> Result<Option<ChangeBatch>, StreamError> {
        PostgresSource::read_rows(self, after).await
    }

    async fn fill_end(&mut self) -> Result<Position, StreamError> {
        PostgresSource::fill_end(self).await
    }

    async fn check_fill(&mut self, stage: FillStage) -> Result<FillReport, StreamError> {
        PostgresSource::check_fill(self, stage).await
    }

    async fn start(&mut self, after: Option<Position>) -> Result<(), StreamError> {
        // S20: a slot that moved since startup has another consumer, and the
        // changes it took are gone. The fill can take hours, so check again.
        let confirmed = check_slot(
            &mut self.client,
            &self.slot,
            &self.database,
            self.version_num,
        )
        .await
        .map_err(StreamError::Check)?;
        if confirmed > self.identity.confirmed {
            return Err(StreamError::SlotMoved {
                slot: self.slot.clone(),
                startup: self.identity.confirmed,
                now: confirmed,
            });
        }
        let sent = self.client.start().await;
        self.started = true;
        sent.map_err(|error| self.stream_error(error))?;
        self.client
            .wait_started()
            .await
            .map_err(|error| self.stream_error(error))?;
        if let Some(after) = after {
            self.client.update_applied_lsn(Lsn(after.0));
        }
        Ok(())
    }

    async fn next(&mut self) -> Result<Option<SourceEvent>, StreamError> {
        loop {
            if let Some(event) = self.queue.pop_front() {
                return Ok(Some(event));
            }
            // The one await, so that `next` is cancel-safe: the client's
            // channel keeps an event until `recv` returns it, and the mapper
            // and the queue keep everything after that.
            // One gap: once the worker has ended, `recv` takes its handle and
            // awaits its result. If that await is cancelled, the worker's
            // real error is lost, and the next `recv` says only "replication
            // worker already joined". Closing it needs a change in
            // pgwire-replication.
            let event = match self.client.recv().await {
                Ok(Some(event)) => event,
                Ok(None) => {
                    return Err(StreamError::Lost {
                        at: self.endpoint.to_string(),
                        reason: "the stream ended".to_string(),
                    });
                }
                Err(error) => return Err(self.stream_error(error)),
            };
            self.mapper.on_event(event, &mut self.queue)?;
        }
    }

    fn confirm(&mut self, position: Position) {
        // the client sends it within its status interval
        self.client.update_applied_lsn(Lsn(position.0));
        self.confirmed = self.confirmed.max(Some(position));
    }

    async fn shutdown(mut self) {
        if !self.started {
            // A session that never started waits for commands, not for a
            // stop: dropping the client ends it.
            return;
        }
        // The client's stop sends no confirmation of its own, so wait until
        // a status update has carried the last one.
        if let Some(confirmed) = self.confirmed {
            let metrics = self.client.metrics();
            let deadline = Instant::now() + CONFIRM_WAIT;
            while metrics.last_applied_lsn().0 < confirmed.0
                && self.client.is_running()
                && Instant::now() < deadline
            {
                tokio::time::sleep(CONFIRM_POLL).await;
            }
        }
        let _ = self.client.shutdown().await;
    }
}

/// What an error from the replication session means. A change for which the
/// publication does not exist, because it was dropped or created after the
/// slot, fails with "publication ... does not exist" (42704) once Postgres
/// decodes it; anything else ends the stream.
fn stream_error(error: PgWireError, at: &Endpoint, slot: &str, publication: &str) -> StreamError {
    if sqlstate(&error) == Some("42704") && error.to_string().contains("publication") {
        return StreamError::PublicationMissing {
            slot: slot.to_string(),
            publication: publication.to_string(),
        };
    }
    StreamError::Lost {
        at: at.to_string(),
        reason: error.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;

    use super::*;
    use crate::config::{PostgresConn, Secret, SecretFrom, TableName, Tls};

    /// A host that takes the connection and never answers, like a stuck
    /// pooler, is S1 once the limit passes, and the run can exit.
    #[tokio::test]
    async fn a_source_that_never_answers_is_s1_after_the_limit() {
        // The kernel completes the handshake into the backlog; nothing
        // ever reads or answers.
        let silent = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = silent.local_addr().unwrap().port();
        let config = PostgresSourceConfig {
            conn: PostgresConn {
                user: "rep".into(),
                host: "127.0.0.1".into(),
                port,
                database: "app".into(),
                password: Some(Secret::new("s3cret".into())),
                tls: Tls::default(),
                application_name: None,
                secret_from: SecretFrom::PasswordEnv("PW".into()),
            },
            table: TableName::parse("public.orders").unwrap(),
            publication: "pub_a".into(),
            slot: "slot_a".into(),
        };

        let started = Instant::now();
        let connecting = connect_within(&config, Duration::from_millis(200));
        let connected = tokio::time::timeout(Duration::from_secs(5), connecting)
            .await
            .expect("connecting gave up within 5 s");
        let elapsed = started.elapsed();

        let Err(error) = connected else {
            panic!("connected to a listener that never answers");
        };
        assert!(matches!(error, CheckError::CannotConnect { .. }), "{error}");
        assert_eq!(
            error.to_string(),
            format!("cannot connect to rep@127.0.0.1:{port}/app: no answer within 200 ms")
        );
        assert!(elapsed < Duration::from_secs(2), "took {elapsed:?}");
    }

    #[test]
    fn the_connect_limit_is_30_s() {
        assert_eq!(no_answer(CONNECT_LIMIT), "no answer within 30 s");
    }

    fn at() -> Endpoint {
        Endpoint {
            user: "rep".into(),
            host: "db".into(),
            port: 5432,
            database: "app".into(),
        }
    }

    #[test]
    fn a_missing_publication_is_r5_and_anything_else_is_r1() {
        let missing =
            PgWireError::Server("publication \"pub_a\" does not exist (SQLSTATE 42704)".into());
        let error = stream_error(missing, &at(), "slot_a", "pub_a");
        assert!(
            matches!(&error, StreamError::PublicationMissing { slot, publication }
                if slot == "slot_a" && publication == "pub_a"),
            "{error:?}"
        );

        // the same code for another object
        let other = PgWireError::Server("type \"x\" does not exist (SQLSTATE 42704)".into());
        assert_eq!(
            stream_error(other, &at(), "slot_a", "pub_a").to_string(),
            "lost the replication stream from rep@db:5432/app: server error: type \"x\" does not exist (SQLSTATE 42704)"
        );

        let ended = PgWireError::Server(
            "terminating connection due to administrator command (SQLSTATE 57P01)".into(),
        );
        assert_eq!(
            stream_error(ended, &at(), "slot_a", "pub_a").to_string(),
            "lost the replication stream from rep@db:5432/app: server error: terminating connection due to administrator command (SQLSTATE 57P01)"
        );
    }
}
