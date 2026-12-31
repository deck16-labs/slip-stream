//! A Postgres source, read through a logical replication slot.

pub mod checks;
mod collations;
pub mod connect;
pub mod describe;
pub mod error;
pub mod fill;
pub mod lsn;
pub mod mapper;
pub mod pgoutput;
pub mod resume;
pub mod slot;
mod types;

use std::collections::{BTreeSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use pgwire_replication::{IdentifySystem, Lsn, PgWireError, ReplicationClient};

use checks::{
    CheckError, Row, SERVER, TableInfo, Tables, catalog, check_left_out, check_publication,
    check_readable, check_slot, check_version, read_tables, read_tables_again, recollated,
    server_instance,
};
use collations::read_collations;
use connect::{ConnectError, Endpoint, classify_connect, replication_config, sqlstate};
use describe::describe;
use error::StreamError;
use fill::{KeyOperators, Reader};
use mapper::ChangeMapper;
use resume::{ResumeFault, SlotNow};
use slot::{
    SlotState, fill_start_status, idle_timeout_warning, loss, low_room_warning, progress_text,
    recreate_steps, room_level, share, status,
};
use types::read_types;

use super::{RecordChange, Resume, ResumeError, Source, SourceEvent, StreamNames, TransactionId};
use crate::change::{BATCH_ROWS, ChangeBatch};
use crate::config::{PostgresSourceConfig, TableName};
use crate::fill::{FillReport, FillStage, RowKey};
use crate::model::{Model, Plan, check_models};
use crate::pg::{APPLICATION_NAME, ServerInstance, no_answer};
use crate::position::Position;

/// How long `shutdown` waits for the last confirmation to reach the server,
/// and how often it looks.
const CONFIRM_WAIT: Duration = Duration::from_secs(2);
const CONFIRM_POLL: Duration = Duration::from_millis(50);

/// How long connecting and the startup checks may take together.
const CONNECT_LIMIT: Duration = Duration::from_secs(30);

/// How often to look whether the slot is free.
const SLOT_POLL: Duration = Duration::from_millis(50);

/// How often to ask a standby that is behind how far it is.
const STANDBY_POLL: Duration = Duration::from_millis(500);

/// What asking for the WAL's end is for, in an error.
const WAL_END: &str = "where the source's WAL ends";

/// A checked replication session on a Postgres source, and a second session
/// that reads its tables. It holds the client, whose settings hold the
/// password, so it has no `Debug`.
pub struct PostgresSource {
    client: ReplicationClient,
    /// To open another session for another stream. It holds the password.
    config: PostgresSourceConfig,
    reader: Reader,
    names: StreamNames,
    /// The slot and its server as startup found them.
    startup: SlotNow,
    plan: Arc<Plan>,
    /// The plan's tables as the checks found them, in the plan's order.
    tables: Vec<TableInfo>,
    endpoint: Endpoint,
    server_version: String,
    /// `server_version_num`, which picks the catalog queries.
    version_num: u32,
    instance: ServerInstance,
    mapper: ChangeMapper,
    /// Events mapped but not yet returned by `next`.
    queue: VecDeque<SourceEvent>,
    /// The highest position the slot was told.
    told: Option<Position>,
    /// Where the slot may be: where startup found it and what `start` told it, or what
    /// `confirm` told it since. The next save remembers it.
    seen: Vec<Position>,
    /// Whether the server is a standby, once `shown` has asked.
    on_standby: Option<bool>,
    /// Whether `start` sent START_REPLICATION in the client's session, which then takes no
    /// other command.
    started: bool,
    /// Whether that session streams: from the end of `start` until `stop`.
    streams: bool,
    /// Whether this process has called `read_rows`, and has not streamed since.
    read_in_key_order: bool,
    watch: Watch,
}

/// What the first copy has seen of the slot's room.
#[derive(Default)]
struct Watch {
    /// The slot's room when `begin_fill` last looked, or when catching up after a
    /// restart first saw it; `None` without a limit.
    start_room: Option<i64>,
    /// The room level W1 last warned about: 0 for none, then 1, then 2.
    warned: u8,
    /// The WAL the slot held at the last check, for S21: a slot that has
    /// lost its WAL no longer says.
    last_held: u64,
}

impl PostgresSource {
    /// Connects and runs the startup checks over the replication session, in the
    /// order server, tables, publication, models, slot, readable, then opens the
    /// reader and asks the server on it what the models mean. What is wrong with
    /// the tables, the publication, and `models` is reported together. The
    /// replication session runs only `IDENTIFY_SYSTEM`, `SHOW`, `SET
    /// idle_session_timeout`, and `SELECT`s on the catalog. A model's SQL is only
    /// ever prepared, on the reader. Gives up with S1 if all of it takes longer
    /// than 30 s.
    pub async fn connect(
        config: &PostgresSourceConfig,
        models: &[Model],
    ) -> Result<PostgresSource, ConnectError> {
        connect_within(config, models, CONNECT_LIMIT).await
    }

    /// Sets how long to ask the server about the slot and the tables before the
    /// stream starts, and about the tables while it runs, and how long to wait for a
    /// standby that is behind, in place of `ANSWER_LIMIT`.
    pub fn answer_within(mut self, limit: Duration) -> PostgresSource {
        self.reader.limit = limit;
        self
    }

    /// `connect` without its time limit.
    async fn connect_and_check(
        config: &PostgresSourceConfig,
        models: &[Model],
    ) -> Result<PostgresSource, ConnectError> {
        let at = Endpoint::from(&config.conn);
        let fail = |error| ConnectError {
            error: Box::new(classify_connect(error, &at)),
            names: None,
        };
        let (client, system) = open_replication(config).await.map_err(fail)?;
        let name = |name: &str, value: &str| (name.to_string(), value.to_string());
        let names = StreamNames(vec![
            name("system_id", &system.system_id),
            name("database", &config.conn.database),
            name("slot", &config.slot),
        ]);
        let checked = PostgresSource::check(client, system, names.clone(), config, models).await;
        checked.map_err(|error| ConnectError {
            error: Box::new(error),
            names: Some(names),
        })
    }

    /// The checks, on a server that has said which one it is.
    async fn check(
        mut client: ReplicationClient,
        system: IdentifySystem,
        names: StreamNames,
        config: &PostgresSourceConfig,
        models: &[Model],
    ) -> Result<PostgresSource, CheckError> {
        let at = Endpoint::from(&config.conn);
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
        let (mut plan, tables) = check_plan(&mut client, config, models, version_num).await?;
        let confirmed = check_slot(&mut client, &config.slot, database, version_num).await?;
        check_readable(&mut client, &tables, &config.conn.user).await?;
        let reader = Reader::open(&config.conn).await?;
        let application_name = config.conn.application_name.as_deref();
        describe(
            reader.session(),
            &mut plan.models,
            &tables,
            application_name.unwrap_or(APPLICATION_NAME),
        )
        .await?;

        let startup = SlotNow {
            timeline: system.timeline,
            confirmed,
            head: lsn::position(system.xlogpos.0),
        };
        Ok(PostgresSource {
            client,
            config: config.clone(),
            reader,
            names,
            startup,
            mapper: new_mapper(&plan, &tables, &config.slot),
            plan: Arc::new(plan),
            tables,
            endpoint: at,
            server_version,
            version_num,
            instance,
            queue: VecDeque::new(),
            told: None,
            seen: vec![confirmed],
            on_standby: None,
            started: false,
            streams: false,
            read_in_key_order: false,
            watch: Watch::default(),
        })
    }

    /// The slot and its server as startup found them.
    pub fn startup(&self) -> SlotNow {
        self.startup
    }

    /// The plan's tables, in its order, as the checks found them.
    pub fn tables(&self) -> &[TableInfo] {
        &self.tables
    }

    pub fn endpoint(&self) -> &Endpoint {
        &self.endpoint
    }

    /// The planner's estimate of the rows of one of the plan's tables; `None`
    /// until the table is first vacuumed or analyzed.
    pub fn estimated_rows(&self, table: usize) -> Option<u64> {
        self.tables[table].estimated_rows
    }

    /// The next rows of one of the plan's tables in key order after `after`,
    /// or from the start, as one batch of inserts; `None` when there are no
    /// more.
    pub async fn read_rows(
        &mut self,
        table: usize,
        after: Option<&RowKey>,
    ) -> Result<Option<ChangeBatch>, StreamError> {
        self.read_rows_up_to(table, after, BATCH_ROWS).await
    }

    /// `read_rows`, with at most `limit` rows in the batch.
    pub async fn read_rows_up_to(
        &mut self,
        table: usize,
        after: Option<&RowKey>,
        limit: usize,
    ) -> Result<Option<ChangeBatch>, StreamError> {
        self.read_in_key_order = true;
        let shape = &self.plan.tables[table];
        let operators = self.key_operators(table);
        self.reader.read(shape, &operators, after, limit).await
    }

    /// What compares each column of the key of one of the plan's tables.
    fn key_operators(&self, table: usize) -> Vec<KeyOperators> {
        let shape = &self.plan.tables[table];
        let columns = &self.tables[table].columns;
        let operators = shape.key.iter().map(|&i| {
            let name = &shape.columns[i].name;
            let column = columns.iter().find(|column| column.name == *name);
            let column = column.expect("a key column is among its table's columns");
            column.operators.clone()
        });
        operators.collect()
    }

    /// Where the fill ends: at or past the commit of every row read so far.
    pub async fn fill_end(&mut self) -> Result<Position, StreamError> {
        self.reader.fill_end().await
    }

    /// Reads the slot before a time in which nothing reads from it: the WAL it holds and
    /// its room, W2 when an idle-slot timeout is set, and W1 when it is already past its
    /// limit. A lost slot is S21.
    pub async fn begin_fill(&mut self, stage: FillStage) -> Result<FillReport, StreamError> {
        let state = self.watched_slot(stage).await?;
        let estimate = all_rows(&self.tables);
        self.watch = Watch {
            start_room: state.safe_wal_size,
            warned: 0,
            last_held: state.held.unwrap_or(0),
        };
        let mut warnings = Vec::new();
        if let Some(timeout) = &state.idle_timeout {
            warnings.push(idle_timeout_warning(&self.config.slot, timeout, estimate));
        }
        if state.unreserved() {
            warnings.push(low_room_warning(
                &self.config.slot,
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

    /// Reads the slot at a progress line of the first copy: W1 once
    /// its room falls below a quarter of what it had at the start, and again
    /// below a tenth. A lost slot is S21.
    pub async fn check_fill(&mut self, stage: FillStage) -> Result<FillReport, StreamError> {
        let state = self.watched_slot(stage).await?;
        let estimate = all_rows(&self.tables);
        let watch = &mut self.watch;
        if watch.start_room.is_none() {
            watch.start_room = state.safe_wal_size;
        }
        let mut warnings = Vec::new();
        let level = room_level(watch.start_room, &state);
        if level > watch.warned {
            warnings.push(low_room_warning(
                &self.config.slot,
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
            .slot_state(&self.config.slot, self.version_num)
            .await?
            .ok_or_else(|| {
                StreamError::Check(CheckError::NoSlot {
                    slot: self.config.slot.clone(),
                })
            })?;
        if state.lost() {
            let estimate = all_rows(&self.tables);
            return Err(StreamError::SlotLost {
                slot: self.config.slot.clone(),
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

    /// Opens another session for another stream, if it is on the same server, which still
    /// has the same history. It is never idle, so it needs nothing set against a timeout.
    async fn connect_again(&mut self) -> Result<(), StreamError> {
        let (client, system) = open_replication(&self.config)
            .await
            .map_err(|error| StreamError::Check(classify_connect(error, &self.endpoint)))?;
        if system.system_id != self.instance.system_id || system.timeline != self.startup.timeline {
            return Err(StreamError::Lost {
                at: self.endpoint.to_string(),
                reason: "it is not the server, or not on the timeline, that it was when slip-stream started".to_string(),
            });
        }
        self.client = client;
        self.started = false;
        Ok(())
    }

    /// S20: a slot past the last position that slip-stream told it, or else past where the
    /// startup found it, has another consumer, and the changes it took are gone. The fill
    /// can take hours, so this checks again. A slot that is behind is fine: the server had
    /// not taken in what it was told.
    async fn check_slot_again(&mut self) -> Result<(), StreamError> {
        let slot = &self.config.slot;
        let database = &self.config.conn.database;
        let now = check_slot(&mut self.client, slot, database, self.version_num)
            .await
            .map_err(StreamError::Check)?;
        let known = self.told.unwrap_or(self.startup.confirmed);
        if now > known {
            return Err(StreamError::SlotMoved {
                slot: slot.clone(),
                startup: known,
                now,
            });
        }
        Ok(())
    }

    /// Compares every table with what the startup checks found. The fill reads by
    /// name, for hours at times, so it read on when a table, a column, or the key
    /// was replaced meanwhile. The stream tells of that only when a row of the
    /// table changes later, and none may. It never tells of a key in another
    /// order, in which `read_rows` skipped rows. Only that needs the order: without a call
    /// of it since the last stream, or in a run that went on after the reads, it does not
    /// matter.
    async fn check_tables(&mut self) -> Result<(), StreamError> {
        let now = read_tables_again(&mut self.client, &self.tables)
            .await
            .map_err(StreamError::Check)?;
        for (info, now) in self.tables.iter().zip(&now) {
            self.mapper.check(info.oid, now.as_ref())?;
            let now = now.as_ref().filter(|_| self.read_in_key_order);
            if let Some(column) = now.and_then(|now| recollated(info, now)) {
                return Err(StreamError::KeyRecollated {
                    table: info.table.clone(),
                    column: column.clone(),
                });
            }
        }
        Ok(())
    }

    /// Compares a table with the catalog when the mapper asks for it. The mapper
    /// goes on asking until it has an answer, and the reader knows since when, so
    /// dropping this loses nothing.
    async fn check_catalog(&mut self) -> Result<(), StreamError> {
        while let Some(unchecked) = self.mapper.unchecked() {
            let oid = unchecked.table.oid;
            let now = self.reader.table_now(unchecked).await?;
            self.mapper.check(oid, now.as_ref())?;
        }
        Ok(())
    }

    /// Whether the server is a standby. Only before the stream starts.
    async fn is_standby(&mut self) -> Result<bool, StreamError> {
        const SQL: &str = "select pg_catalog.pg_is_in_recovery()";
        let rows = answer(self.reader.limit, self.client.simple_query(SQL)).await?;
        let row = rows.first().ok_or_else(|| {
            StreamError::Check(CheckError::Query {
                purpose: WAL_END,
                reason: "the server's answer has no row".to_string(),
            })
        })?;
        Row::new(row, WAL_END).flag(0).map_err(StreamError::Check)
    }

    /// The server's timeline, and where its WAL ends: on a standby, how far it has
    /// received or replayed it, whichever is further. Only before the stream starts.
    async fn wal_end(&mut self) -> Result<(u32, Position), StreamError> {
        let system = answer(self.reader.limit, self.client.identify_system()).await?;
        Ok((system.timeline, lsn::position(system.xlogpos.0)))
    }

    /// Tells the slot that it may forget what is before `position`. The client sends it
    /// within its status interval.
    fn tell(&mut self, position: Position) {
        self.client.update_applied_lsn(Lsn(lsn::lsn(position)));
        self.told = self.told.max(Some(position));
    }

    fn stream_error(&self, error: PgWireError) -> StreamError {
        let PostgresSourceConfig {
            slot, publication, ..
        } = &self.config;
        stream_error(error, &self.endpoint, slot, publication)
    }

    /// Ends the session that streams, once the last confirmation has gone out. Its errors
    /// are dropped: whoever confirmed something holds it already.
    async fn close(&mut self) {
        // The client's stop sends no confirmation of its own, so wait until
        // a status update has carried the last one.
        if let Some(told) = self.told.map(lsn::lsn) {
            let metrics = self.client.metrics();
            let deadline = Instant::now() + CONFIRM_WAIT;
            while metrics.last_applied_lsn().0 < told
                && self.client.is_running()
                && Instant::now() < deadline
            {
                tokio::time::sleep(CONFIRM_POLL).await;
            }
        }
        let _ = self.client.shutdown().await;
    }
}

/// Opens a replication session that waits for commands, and asks which server it is on.
async fn open_replication(
    config: &PostgresSourceConfig,
) -> Result<(ReplicationClient, IdentifySystem), PgWireError> {
    let mut client = ReplicationClient::connect_gated(replication_config(config)).await?;
    // A gated client connects in the background; its first command
    // reports a failure to connect, log in, or open the session.
    let system = client.identify_system().await?;
    Ok((client, system))
}

/// A mapper for a stream of the plan's tables that has not begun.
fn new_mapper(plan: &Plan, tables: &[TableInfo], slot: &str) -> ChangeMapper {
    let shapes = plan.tables.iter().cloned();
    let followed = tables.iter().cloned().zip(shapes).collect();
    ChangeMapper::new(followed, slot.to_string())
}

/// The tables the models read, the publication, and the models themselves
/// (S6 to S8, S10 to S13, S23, S24, and S31): the plan, and its tables in its
/// order. Everything found wrong is reported together. Only S10 and S11, which are
/// about the publication and no table, stand alone, once nothing else is wrong:
/// S10's step can only be run when every table is there.
async fn check_plan(
    client: &mut ReplicationClient,
    config: &PostgresSourceConfig,
    models: &[Model],
    version_num: u32,
) -> Result<(Plan, Vec<TableInfo>), CheckError> {
    let database = &config.conn.database;
    // A model that names another database is refused, whatever it reads there.
    let here = models.iter().filter(|model| {
        let named = model.parsed.database.as_ref();
        named.is_none_or(|named| named == database)
    });
    let names: BTreeSet<(&str, &str)> = here
        .map(Model::table)
        .map(|table| (table.schema.as_str(), table.name.as_str()))
        .collect();
    let names: Vec<TableName> = names
        .into_iter()
        .map(|(schema, name)| TableName {
            schema: schema.to_string(),
            name: name.to_string(),
        })
        .collect();
    let Tables {
        mut found,
        missing,
        mut problems,
    } = read_tables(client, &names, &config.slot).await?;
    read_types(client, &mut found).await?;
    let (publication, slot) = (&config.publication, &config.slot);
    let mut published = check_publication(client, publication, &found, version_num).await?;
    problems.append(&mut published.problems);
    let texts = read_collations(client, &found, models, version_num).await?;
    let catalog = catalog(
        &found,
        missing,
        database,
        publication,
        &published,
        texts,
        version_num,
    );
    let (models, refused) = check_models(models, &catalog);
    let plan = Plan::new(models, catalog);
    let mut tables = Vec::with_capacity(plan.tables.len());
    for shape in &plan.tables {
        let info = found.iter().find(|info| info.table == shape.table);
        tables.push(info.expect("a plan's table is in the catalog").clone());
    }
    let (left_out, no_publication) = check_left_out(
        &found,
        publication,
        &published,
        &problems,
        slot,
        version_num,
    );
    problems.extend(left_out);
    CheckError::from_problems(refused, problems)?;
    match no_publication.or(published.fault) {
        Some(fault) => Err(fault),
        None => Ok((plan, tables)),
    }
}

/// About how many rows the tables hold together; `None` when one of them does
/// not say.
fn all_rows(tables: &[TableInfo]) -> Option<u64> {
    tables.iter().map(|table| table.estimated_rows).sum()
}

/// `PostgresSource::connect`, giving up with S1 after `limit`. Without it, a
/// host that takes the connection and never answers, such as a stuck
/// pooler, or a check query that stalls, would hold startup forever.
async fn connect_within(
    config: &PostgresSourceConfig,
    models: &[Model],
    limit: Duration,
) -> Result<PostgresSource, ConnectError> {
    match tokio::time::timeout(limit, PostgresSource::connect_and_check(config, models)).await {
        Ok(connected) => connected,
        Err(_) => Err(ConnectError {
            error: Box::new(CheckError::CannotConnect {
                at: Endpoint::from(&config.conn),
                reason: no_answer(limit),
            }),
            names: None,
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

    fn start_over(&self) -> String {
        recreate_steps(&self.config.slot)
    }

    fn names(&self) -> &StreamNames {
        &self.names
    }

    fn show(&self, position: Position) -> String {
        lsn::show(position)
    }

    fn begin(&mut self) -> (Position, Vec<RecordChange>) {
        let now = self.startup;
        (now.confirmed, resume::begin(&now, SystemTime::now()))
    }

    fn remember(&mut self, saved: Position) -> Vec<RecordChange> {
        resume::remember(saved, &self.seen, SystemTime::now())
    }

    async fn check_resume(&mut self, resume: &Resume<'_>) -> Result<(), ResumeError<StreamError>> {
        let refused = |fault| ResumeError::Source(StreamError::Resume(fault));
        let since = Instant::now();
        let mut now = self.startup;
        let judged = resume::judge(&now, resume).map_err(ResumeError::State)?;
        if !matches!(judged, Err(ResumeFault::SourceBehind { .. })) {
            return judged.map_err(refused);
        }
        // A standby that has just restarted takes connections before it has replayed
        // all that it sent slip-stream earlier. Nothing here outlasts this call, so the
        // engine may drop it.
        let is_standby = self.is_standby().await.map_err(ResumeError::Source)?;
        let limit = self.reader.limit;
        loop {
            (now.timeline, now.head) = self.wal_end().await.map_err(ResumeError::Source)?;
            // All of it again: a standby can also come to another timeline meanwhile.
            let fault = match resume::judge(&now, resume).map_err(ResumeError::State)? {
                Ok(()) => return Ok(()),
                Err(fault) => fault,
            };
            let ResumeFault::SourceBehind { head, position, .. } = fault else {
                return Err(refused(fault));
            };
            // A primary does not catch up. But this start asked it for its end before it looked
            // at the slot, which may have been made in between.
            if !is_standby {
                return Err(refused(fault));
            }
            let left = limit.saturating_sub(since.elapsed());
            if left.is_zero() {
                return Err(refused(ResumeFault::SourceBehind {
                    head,
                    position,
                    waited: Some(limit),
                }));
            }
            tokio::time::sleep(STANDBY_POLL.min(left)).await;
        }
    }

    fn plan(&self) -> &Arc<Plan> {
        &self.plan
    }

    fn estimated_rows(&self, table: usize) -> Option<u64> {
        PostgresSource::estimated_rows(self, table)
    }

    async fn begin_fill(&mut self, stage: FillStage) -> Result<FillReport, StreamError> {
        PostgresSource::begin_fill(self, stage).await
    }

    async fn read_rows(
        &mut self,
        table: usize,
        after: Option<&RowKey>,
    ) -> Result<Option<ChangeBatch>, StreamError> {
        PostgresSource::read_rows(self, table, after).await
    }

    async fn read_again(
        &mut self,
        table: usize,
        rows: &[(RowKey, TransactionId)],
    ) -> Result<Option<ChangeBatch>, StreamError> {
        let shape = &self.plan.tables[table];
        let operators = self.key_operators(table);
        self.reader.read_again(shape, &operators, rows).await
    }

    /// How far a standby has received or replayed the WAL, whichever is further. That misses a
    /// commit that it still replays without a stream from its primary, for which `fill_end`
    /// waits. A primary has none: after a crash it still has every commit that was on its disk,
    /// and its last record can have been past that.
    ///
    /// Asked in the session that will stream, because a read can wait in the other one.
    async fn shown(&mut self) -> Result<Option<Position>, StreamError> {
        let on_standby = match self.on_standby {
            Some(on_standby) => on_standby,
            None => self.is_standby().await?,
        };
        self.on_standby = Some(on_standby);
        if !on_standby {
            return Ok(None);
        }
        let (_, end) = self.wal_end().await?;
        Ok(Some(end))
    }

    async fn fill_end(&mut self) -> Result<Position, StreamError> {
        PostgresSource::fill_end(self).await
    }

    async fn check_fill(&mut self, stage: FillStage) -> Result<FillReport, StreamError> {
        PostgresSource::check_fill(self, stage).await
    }

    async fn start(&mut self, after: Position) -> Result<(), StreamError> {
        // The first stream's session was idle through the whole fill. A firewall that
        // forgot it lets no answer through, and nothing else would end the wait.
        let limit = self.reader.limit;
        let checks = async {
            if self.started {
                self.connect_again().await?;
            }
            self.check_slot_again().await?;
            self.check_tables().await
        };
        match tokio::time::timeout(limit, checks).await {
            Ok(checked) => checked?,
            Err(_) => {
                return Err(StreamError::StartUnanswered {
                    slot: self.config.slot.clone(),
                    at: self.endpoint.to_string(),
                    limit,
                });
            }
        }
        let sent = self.client.start().await;
        self.started = true;
        sent.map_err(|error| self.stream_error(error))?;
        self.client
            .wait_started()
            .await
            .map_err(|error| self.stream_error(error))?;
        // The run that saved it may have ended before it told the slot. From now on the
        // slot is there, or still where it was.
        self.tell(after);
        self.seen.push(after);
        self.streams = true;
        self.read_in_key_order = false;
        Ok(())
    }

    async fn stop(&mut self) -> Result<(), StreamError> {
        if !self.started {
            return Ok(());
        }
        // A server that hangs in the middle of a message would hold it.
        if tokio::time::timeout(self.reader.limit, self.close())
            .await
            .is_err()
        {
            self.client.abort();
        }
        self.streams = false;
        self.queue.clear();
        self.mapper = new_mapper(&self.plan, &self.tables, &self.config.slot);
        self.reader.stream_ended();
        // The server notices only a moment later that the session is gone, and until then
        // no other one can have the slot (S16).
        let since = Instant::now();
        while let Some(pid) = self.reader.slot_user(&self.config.slot).await? {
            if since.elapsed() >= self.reader.limit {
                return Err(StreamError::Check(CheckError::SlotInUse {
                    slot: self.config.slot.clone(),
                    pid,
                }));
            }
            tokio::time::sleep(SLOT_POLL).await;
        }
        Ok(())
    }

    async fn next(&mut self) -> Result<Option<SourceEvent>, StreamError> {
        loop {
            // First, so that no row goes out before its table's columns and key
            // are known to be the ones the plan has.
            self.check_catalog().await?;
            if let Some(event) = self.queue.pop_front() {
                return Ok(Some(event));
            }
            // `next` is cancel-safe: the client's channel keeps an event until
            // `recv` returns it, the mapper and the queue keep everything after
            // that, and what the mapper wants compared it goes on asking for.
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
        self.tell(position);
        self.seen = vec![position];
    }

    async fn shutdown(mut self) {
        if !self.streams {
            // A session that never started waits for commands, not for a stop. One whose
            // start was cut short may wait for its server. `stop` has closed one that
            // streamed. Dropping the client ends each of them.
            return;
        }
        self.close().await;
    }
}

/// What the replication session answers about the WAL's end, giving up after `limit`.
async fn answer<T>(
    limit: Duration,
    asked: impl Future<Output = Result<T, PgWireError>>,
) -> Result<T, StreamError> {
    let reason = match tokio::time::timeout(limit, asked).await {
        Ok(Ok(answer)) => return Ok(answer),
        Ok(Err(error)) => error.to_string(),
        Err(_) => no_answer(limit),
    };
    Err(StreamError::Check(CheckError::Query {
        purpose: WAL_END,
        reason,
    }))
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
    use crate::config::{PostgresConn, Secret, SecretFrom, Tls};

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
            publication: "pub_a".into(),
            slot: "slot_a".into(),
        };

        let started = Instant::now();
        let connecting = connect_within(&config, &[], Duration::from_millis(200));
        let connected = tokio::time::timeout(Duration::from_secs(5), connecting)
            .await
            .expect("connecting gave up within 5 s");
        let elapsed = started.elapsed();

        let Err(ConnectError { error, names }) = connected else {
            panic!("connected to a listener that never answers");
        };
        assert!(
            matches!(*error, CheckError::CannotConnect { .. }),
            "{error}"
        );
        assert_eq!(names, None);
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

    #[test]
    fn the_estimate_is_of_every_table_or_none() {
        let tables = |estimates: &[Option<u64>]| -> Vec<TableInfo> {
            let table = |estimated_rows: &Option<u64>| TableInfo {
                table: TableName::parse("t").unwrap(),
                oid: 1,
                columns: Vec::new(),
                key: Vec::new(),
                full: false,
                children: Vec::new(),
                estimated_rows: *estimated_rows,
            };
            estimates.iter().map(table).collect()
        };
        assert_eq!(all_rows(&tables(&[Some(5)])), Some(5));
        assert_eq!(all_rows(&tables(&[Some(5), Some(0), Some(7)])), Some(12));
        assert_eq!(all_rows(&tables(&[Some(5), None])), None);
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
