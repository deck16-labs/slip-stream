//! A Postgres destination: a copy of the source table in its own schema.

pub mod apply;
pub mod checks;
pub mod connect;
pub mod progress;
pub mod sql;

use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, Statement};

use apply::reduce;
use checks::{
    DestError, SlotCheck, SlotFault, StartOver, check_slot, check_version, first_difference,
    lock_key,
};
use connect::open_client;

use crate::change::{ChangeBatch, ColumnSpec};
use crate::config::PostgresDestConfig;
use crate::config::names::quote_ident;
use crate::dest::Destination;
use crate::fill::{FillRows, Opened};
use crate::model::Plan;
use crate::pg::{Endpoint, ServerInstance, no_answer, reason};
use crate::position::Position;
use crate::source::{StreamIdentity, TableShape};
use progress::{Phase, ProgressRow, VERSION, other_name};
use sql::{
    CONFIRMED, CopyColumn, PROGRESS, copy_columns, create_sql, delete_sql, hidden_name, upsert_sql,
};

/// How long connecting and the startup checks may take together.
const CONNECT_LIMIT: Duration = Duration::from_secs(30);

/// What a failed query was for.
const DURING: &str = "while checking it";

/// What the destination's schema holds when slip-stream connects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchemaState {
    /// There is no such schema.
    Missing,
    /// The schema exists and holds nothing of slip-stream's.
    Empty,
    /// The schema has `_slip_stream_progress`: slip-stream wrote it.
    Ours,
}

/// Which of the tables slip-stream keeps in its schema exist.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Tables {
    pub copy: bool,
    /// The copy under the name it has until it is current.
    pub hidden: bool,
    pub progress: bool,
    pub confirmed: bool,
}

/// A checked session on a Postgres destination, holding the advisory lock on
/// its schema. It holds the client, so it has no `Debug`.
pub struct PostgresDest {
    client: Client,
    endpoint: Endpoint,
    server_version: String,
    instance: ServerInstance,
    schema: String,
    copy: String,
    /// The copy's name until it is current.
    hidden: String,
    state: SchemaState,
    tables: Tables,
    /// The source's slot, for the start-over steps in messages. `open` learns
    /// it.
    slot: Option<String>,
    write: Option<Write>,
}

/// What opening learned and the writes keep: the copy's columns and key, the
/// prepared statements, and where the copy stands.
struct Write {
    columns: Vec<CopyColumn>,
    /// The key as indices into `columns`, in key order.
    key_columns: Vec<usize>,
    /// The source table's key columns, in key order, which name the values of
    /// `fill_after`.
    fill_key: Vec<String>,
    /// The table the changes go to: the hidden copy until it is current.
    target: String,
    upsert: Statement,
    delete: Statement,
    phase: Phase,
    fill_end: Option<Position>,
    /// The rows the fill has read, over all runs.
    rows_copied: u64,
    /// The key of the last row the fill read, until a commit records it.
    pending_fill: Option<serde_json::Value>,
    /// A destination transaction is open on the session.
    in_txn: bool,
    /// What the last COMMIT made durable in `_slip_stream_progress`.
    durable: Marker,
    /// What `commit` and `progress` have received since.
    pending: Marker,
    /// The last position in `_slip_stream_confirmed`.
    recorded: Option<Position>,
    /// When `_slip_stream_confirmed` was last pruned.
    pruned: Instant,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Marker {
    position: Option<Position>,
    committed_at: Option<SystemTime>,
}

/// How often `_slip_stream_confirmed` is pruned while running.
const PRUNE_EVERY: Duration = Duration::from_secs(3600);

impl PostgresDest {
    /// Connects and runs the destination's checks (D1 to D8) over one
    /// session. `copy` is the copy's table name, without its schema. Gives
    /// up with D1 if all of it takes longer than 30 s.
    pub async fn connect(
        config: &PostgresDestConfig,
        copy: &str,
    ) -> Result<PostgresDest, DestError> {
        connect_within(config, copy, CONNECT_LIMIT).await
    }

    /// `connect` without its time limit.
    async fn connect_and_check(
        config: &PostgresDestConfig,
        copy: &str,
    ) -> Result<PostgresDest, DestError> {
        let at = Endpoint::from(&config.conn);
        let schema = config.schema.as_str();
        let hidden = hidden_name(copy);
        let client = open_client(&config.conn, &at).await?;
        let failed = |error: tokio_postgres::Error| DestError::Failed {
            at: Box::new(at.clone()),
            during: DURING,
            reason: reason(&error),
        };
        let boxed = || Box::new(at.clone());

        // D3
        let version_num = show(&client, "server_version_num", &at).await?;
        let server_version = show(&client, "server_version", &at).await?;
        let version_num: u32 = version_num.parse().map_err(|_| DestError::Failed {
            at: boxed(),
            during: DURING,
            reason: format!("server_version_num is {version_num:?}, not a number"),
        })?;
        check_version(version_num, &at, &server_version)?;

        // D4
        let row = client
            .query_one(
                "select pg_is_in_recovery(), current_setting('default_transaction_read_only') = 'on'",
                &[],
            )
            .await
            .map_err(failed)?;
        let (standby, read_only): (bool, bool) = (row.get(0), row.get(1));
        if standby || read_only {
            return Err(DestError::ReadOnly {
                at: boxed(),
                standby,
            });
        }

        // the session's settings: a long apply is never cut short, a quiet
        // source never ends the session, and a commit is durable before it
        // is confirmed
        let timeouts = if version_num >= 170000 {
            "set idle_session_timeout = 0; set transaction_timeout = 0"
        } else {
            "set idle_session_timeout = 0"
        };
        client.batch_execute(timeouts).await.map_err(failed)?;
        if show(&client, "synchronous_commit", &at).await? == "off" {
            client
                .batch_execute("set synchronous_commit = on")
                .await
                .map_err(failed)?;
        }

        // D5
        let (key1, key2) = lock_key(schema);
        let locked: bool = client
            .query_one("select pg_try_advisory_lock($1, $2)", &[&key1, &key2])
            .await
            .map_err(failed)?
            .get(0);
        if !locked {
            return Err(DestError::Locked {
                at: boxed(),
                schema: schema.to_string(),
            });
        }

        // D6, D7
        let exists: bool = client
            .query_one(
                "select exists (select 1 from pg_catalog.pg_namespace where nspname = $1)",
                &[&schema],
            )
            .await
            .map_err(failed)?
            .get(0);
        if !exists {
            let can_create: bool = client
                .query_one(
                    "select has_database_privilege(current_database(), 'CREATE')",
                    &[],
                )
                .await
                .map_err(failed)?
                .get(0);
            if !can_create {
                return Err(DestError::CannotCreateSchema {
                    at: boxed(),
                    schema: schema.to_string(),
                });
            }
            let instance = server_instance(&client, &at).await?;
            return Ok(PostgresDest {
                client,
                endpoint: at,
                server_version,
                instance,
                schema: schema.to_string(),
                copy: copy.to_string(),
                hidden,
                state: SchemaState::Missing,
                tables: Tables::default(),
                slot: None,
                write: None,
            });
        }

        let names = [copy, hidden.as_str(), PROGRESS, CONFIRMED];
        let found = tables(&client, schema, &names).await.map_err(failed)?;
        let present = |name: &str| found.iter().any(|t| t.name == name);
        let tables = Tables {
            copy: present(copy),
            hidden: present(&hidden),
            progress: present(PROGRESS),
            confirmed: present(CONFIRMED),
        };
        let ours = tables.progress;
        if !ours {
            let (objects, more) = other_objects(&client, schema).await.map_err(failed)?;
            if !objects.is_empty() {
                return Err(DestError::SchemaNotOurs {
                    at: boxed(),
                    schema: schema.to_string(),
                    objects,
                    more,
                });
            }
        }

        // D8
        let mut missing = Vec::new();
        let mut schema_grant = false;
        for privilege in ["USAGE", "CREATE"] {
            let held: bool = client
                .query_one(
                    "select has_schema_privilege($1, $2)",
                    &[&schema, &privilege],
                )
                .await
                .map_err(failed)?
                .get(0);
            if !held {
                missing.push(format!("{privilege} on the schema"));
                schema_grant = true;
            }
        }
        let mut table_grant = false;
        for name in names {
            let Some(table) = found.iter().find(|t| t.name == name) else {
                continue;
            };
            for (privilege, held) in PRIVILEGES.iter().zip(table.held) {
                if !held {
                    missing.push(format!("{privilege} on {schema}.{name}"));
                    table_grant = true;
                }
            }
        }
        if !missing.is_empty() {
            return Err(DestError::MissingPrivileges {
                at: boxed(),
                schema: schema.to_string(),
                missing,
                schema_grant,
                table_grant,
            });
        }

        let instance = server_instance(&client, &at).await?;
        Ok(PostgresDest {
            client,
            endpoint: at,
            server_version,
            instance,
            schema: schema.to_string(),
            copy: copy.to_string(),
            hidden,
            state: if ours {
                SchemaState::Ours
            } else {
                SchemaState::Empty
            },
            tables,
            slot: None,
            write: None,
        })
    }

    pub fn endpoint(&self) -> &Endpoint {
        &self.endpoint
    }

    /// The server's version, as `SHOW server_version` gives it.
    pub fn server_version(&self) -> &str {
        &self.server_version
    }

    /// The server, database, and encoding, for comparing with the source's.
    pub fn instance(&self) -> &ServerInstance {
        &self.instance
    }

    pub fn schema(&self) -> &str {
        &self.schema
    }

    /// What the schema held when the checks ran.
    pub fn schema_state(&self) -> SchemaState {
        self.state
    }

    /// Which of the copy, under either name, `_slip_stream_progress`, and
    /// `_slip_stream_confirmed` existed when the checks ran.
    pub fn tables(&self) -> Tables {
        self.tables
    }

    /// The session, for the writes that follow the checks.
    pub fn client(&self) -> &Client {
        &self.client
    }
}

/// `PostgresDest::connect`, giving up with D1 after `limit`. Without it, a
/// host that takes the connection and never answers would hold startup
/// forever.
async fn connect_within(
    config: &PostgresDestConfig,
    copy: &str,
    limit: Duration,
) -> Result<PostgresDest, DestError> {
    match tokio::time::timeout(limit, PostgresDest::connect_and_check(config, copy)).await {
        Ok(connected) => connected,
        Err(_) => Err(DestError::CannotConnect {
            at: Box::new(Endpoint::from(&config.conn)),
            reason: no_answer(limit),
        }),
    }
}

/// The value of a server setting.
async fn show(client: &Client, setting: &str, at: &Endpoint) -> Result<String, DestError> {
    let failed = |reason: String| DestError::Failed {
        at: Box::new(at.clone()),
        during: DURING,
        reason,
    };
    let rows = client
        .simple_query(&format!("SHOW {setting}"))
        .await
        .map_err(|error| failed(reason(&error)))?;
    rows.iter()
        .find_map(|message| match message {
            tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0).map(str::to_string),
            _ => None,
        })
        .ok_or_else(|| failed(format!("SHOW {setting} returned no value")))
}

/// The privileges slip-stream needs on each of its tables, in the order
/// they are checked.
const PRIVILEGES: [&str; 5] = ["SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE"];

/// A table of `names` that exists in the schema, and which privileges the
/// session's role holds on it, in the order of `PRIVILEGES`.
struct FoundTable {
    name: String,
    held: [bool; 5],
}

async fn tables(
    client: &Client,
    schema: &str,
    names: &[&str],
) -> Result<Vec<FoundTable>, tokio_postgres::Error> {
    let names: Vec<String> = names.iter().map(|n| n.to_string()).collect();
    let params: [&(dyn ToSql + Sync); 2] = [&schema, &names];
    let rows = client
        .query(
            "select c.relname::text, \
                    has_table_privilege(c.oid, 'SELECT'), \
                    has_table_privilege(c.oid, 'INSERT'), \
                    has_table_privilege(c.oid, 'UPDATE'), \
                    has_table_privilege(c.oid, 'DELETE'), \
                    has_table_privilege(c.oid, 'TRUNCATE') \
             from pg_catalog.pg_class c \
             join pg_catalog.pg_namespace n on n.oid = c.relnamespace \
             where n.nspname = $1 and c.relname::text = any($2) and c.relkind in ('r', 'p')",
            &params,
        )
        .await?;
    Ok(rows
        .iter()
        .map(|row| FoundTable {
            name: row.get(0),
            held: [row.get(1), row.get(2), row.get(3), row.get(4), row.get(5)],
        })
        .collect())
}

/// Up to five names of what the schema holds besides indexes and TOAST
/// tables (relations, functions, and types that are not a table's row type
/// or an implicit array type), in name order, and whether there are more.
async fn other_objects(
    client: &Client,
    schema: &str,
) -> Result<(Vec<String>, bool), tokio_postgres::Error> {
    let rows = client
        .query(
            "select name from ( \
               select c.relname::text as name \
                 from pg_catalog.pg_class c \
                 join pg_catalog.pg_namespace n on n.oid = c.relnamespace \
                where n.nspname = $1 and c.relkind not in ('i', 'I', 't') \
               union \
               select p.proname::text \
                 from pg_catalog.pg_proc p \
                 join pg_catalog.pg_namespace n on n.oid = p.pronamespace \
                where n.nspname = $1 \
               union \
               select t.typname::text \
                 from pg_catalog.pg_type t \
                 join pg_catalog.pg_namespace n on n.oid = t.typnamespace \
                where n.nspname = $1 \
                  and t.typtype in ('b', 'd', 'e', 'r') \
                  and not exists (select 1 from pg_catalog.pg_type e where e.typarray = t.oid) \
             ) objects order by name collate \"C\" limit 6",
            &[&schema],
        )
        .await?;
    let mut names: Vec<String> = rows.iter().map(|row| row.get(0)).collect();
    let more = names.len() > 5;
    names.truncate(5);
    Ok((names, more))
}

/// The destination's server, database, and encoding, for comparing with
/// the source's.
async fn server_instance(client: &Client, at: &Endpoint) -> Result<ServerInstance, DestError> {
    let row = client
        .query_one(
            "select system_identifier, pg_postmaster_start_time()::text, \
                    current_database()::text, current_setting('server_encoding') \
             from pg_catalog.pg_control_system()",
            &[],
        )
        .await
        .map_err(|error| DestError::Failed {
            at: Box::new(at.clone()),
            during: DURING,
            reason: reason(&error),
        })?;
    Ok(ServerInstance {
        system_id: system_id_text(row.get(0)),
        started_at: row.get(1),
        database: row.get(2),
        encoding: row.get(3),
    })
}

/// The system identifier as `IDENTIFY_SYSTEM` prints it, unsigned, from the
/// signed bigint `pg_control_system()` gives, so D9 compares the same number.
fn system_id_text(bigint: i64) -> String {
    (bigint as u64).to_string()
}

/// One `text[]` parameter per column.
fn text_params(columns: &[Vec<Option<String>>]) -> Vec<&(dyn ToSql + Sync)> {
    columns.iter().map(|c| c as &(dyn ToSql + Sync)).collect()
}

impl PostgresDest {
    fn failed(&self, during: &'static str, error: &tokio_postgres::Error) -> DestError {
        DestError::Failed {
            at: Box::new(self.endpoint.clone()),
            during,
            reason: reason(error),
        }
    }

    /// How to start over with this schema.
    fn steps(&self) -> StartOver {
        StartOver {
            schema: self.schema.clone(),
            copy: self.copy.clone(),
            hidden: self.hidden.clone(),
            slot: self.slot.clone(),
        }
    }

    fn qualified(&self, table: &str) -> String {
        format!("{}.{}", quote_ident(&self.schema), quote_ident(table))
    }

    /// The name the copy has in `phase`.
    fn table_in(&self, phase: Phase) -> &str {
        match phase {
            Phase::Filling | Phase::CatchingUp => &self.hidden,
            Phase::Current => &self.copy,
        }
    }

    /// D11 to D17 against the copy the schema holds, and where it stands.
    /// Then records its position. A fault leaves everything as it was.
    async fn recover(
        &self,
        identity: &StreamIdentity,
        table: &TableShape,
        columns: &[CopyColumn],
        key: &[usize],
        start_over: &StartOver,
    ) -> Result<(ProgressRow, Opened), DestError> {
        let start_over_box = || Box::new(start_over.clone());
        let row = self.read_progress(start_over).await?;
        if let Some((field, copy_value, source_value)) = other_name(&row.source, &identity.names) {
            return Err(DestError::OtherStream {
                schema: self.schema.clone(),
                field,
                copy_value,
                source_value,
            });
        }
        if row.timeline != identity.timeline {
            return Err(DestError::Timeline {
                recorded: row.timeline,
                source: identity.timeline,
                start_over: start_over_box(),
            });
        }
        let name = self.table_in(row.phase);
        let (exists, copy) = match row.phase {
            Phase::Filling | Phase::CatchingUp => (
                self.tables.hidden,
                format!("the hidden copy {}.{name}", self.schema),
            ),
            Phase::Current => (self.tables.copy, format!("the copy {}.{name}", self.schema)),
        };
        let missing = |what: String| DestError::CopyMissing {
            missing: what,
            start_over: start_over_box(),
        };
        if !exists {
            return Err(missing(copy));
        }
        if !self.tables.confirmed {
            return Err(missing(format!("{}.{CONFIRMED}", self.schema)));
        }
        let (copy_columns, copy_key) = self.read_copy(name).await?;
        let key: Vec<String> = key.iter().map(|&i| columns[i].name.clone()).collect();
        if let Some(difference) = first_difference(&copy_columns, &copy_key, columns, &key) {
            return Err(DestError::CopyDiffers {
                copy,
                table: table.table.to_string(),
                difference,
                start_over: start_over_box(),
            });
        }
        let opened = row.opened(&table.key_names(), start_over)?;
        let position = row.resume();
        self.check_slot(identity, &row, position, start_over)
            .await?;
        let slot = (identity.confirmed != position).then_some(identity.confirmed);
        self.record_and_prune(position, slot).await?;
        let hidden = match row.phase {
            Phase::Filling | Phase::CatchingUp => {
                format!(", hidden as {}.{name} until it is current", self.schema)
            }
            Phase::Current => String::new(),
        };
        eprintln!("info: found the copy {}.{}{hidden}", self.schema, self.copy);
        Ok((row, opened))
    }

    /// The columns and primary key of `table`, one of the copy's two names, as
    /// the destination's catalog has them.
    async fn read_copy(&self, table: &str) -> Result<(Vec<CopyColumn>, Vec<String>), DestError> {
        const DURING: &str = "while checking it";
        let name = self.qualified(table);
        let columns = self
            .client
            .query(
                "select a.attname::text, format_type(a.atttypid, a.atttypmod) \
                 from pg_catalog.pg_attribute a \
                 where a.attrelid = $1::text::regclass and a.attnum > 0 and not a.attisdropped \
                 order by a.attnum",
                &[&name],
            )
            .await
            .map_err(|error| self.failed(DURING, &error))?
            .iter()
            .map(|row| CopyColumn {
                name: row.get(0),
                sql_type: row.get(1),
            })
            .collect();
        let key = self
            .client
            .query(
                "select a.attname::text \
                 from pg_catalog.pg_index i \
                 cross join lateral unnest(i.indkey::int2[]) with ordinality as k(attnum, ord) \
                 join pg_catalog.pg_attribute a on a.attrelid = i.indrelid and a.attnum = k.attnum \
                 where i.indrelid = $1::text::regclass and i.indisprimary \
                 order by k.ord",
                &[&name],
            )
            .await
            .map_err(|error| self.failed(DURING, &error))?
            .iter()
            .map(|row| row.get(0))
            .collect();
        Ok((columns, key))
    }

    /// D13 to D15, with what `_slip_stream_confirmed` holds.
    async fn check_slot(
        &self,
        identity: &StreamIdentity,
        row: &ProgressRow,
        position: Position,
        start_over: &StartOver,
    ) -> Result<(), DestError> {
        const DURING: &str = "while checking it";
        let confirmed = self.qualified(CONFIRMED);
        let text = identity.confirmed.to_string();
        let recorded: bool = self
            .client
            .query_one(
                &format!(
                    "select exists (select 1 from {confirmed} where position = $1::text::pg_lsn)"
                ),
                &[&text],
            )
            .await
            .map_err(|error| self.failed(DURING, &error))?
            .get(0);
        let least: Option<String> = self
            .client
            .query_opt(
                &format!("select position::text from {confirmed} order by position limit 1"),
                &[],
            )
            .await
            .map_err(|error| self.failed(DURING, &error))?
            .map(|row| row.get(0));
        let least = least.and_then(|text| text.parse::<Position>().ok());
        let check = SlotCheck {
            position,
            slot_start: row.slot_start,
            confirmed: identity.confirmed,
            head: identity.head,
            recorded,
            oldest: least.map_or(row.slot_start, |p| p.min(row.slot_start)),
        };
        let start_over = || Box::new(start_over.clone());
        check_slot(&check).map_err(|fault| match fault {
            SlotFault::SourceBehind => DestError::SourceBehind {
                head: identity.head,
                position,
                start_over: start_over(),
            },
            SlotFault::SlotPast => DestError::SlotPastCopy {
                confirmed: identity.confirmed,
                position,
                start_over: start_over(),
            },
            SlotFault::SlotReplaced => DestError::SlotReplaced {
                confirmed: identity.confirmed,
                position,
                start_over: start_over(),
            },
        })
    }

    /// Prepares the writes to `table`, one of the copy's two names.
    async fn prepare(
        &self,
        table: &str,
        columns: &[CopyColumn],
        key: &[usize],
    ) -> Result<(Statement, Statement), DestError> {
        const DURING: &str = "while preparing the writes to the copy";
        let prepare = async |sql: String| {
            let prepared = self.client.prepare(&sql).await;
            prepared.map_err(|error| self.failed(DURING, &error))
        };
        Ok((
            prepare(upsert_sql(&self.schema, table, columns, key)).await?,
            prepare(delete_sql(&self.schema, table, columns, key)).await?,
        ))
    }

    /// Creates the copy, hidden, and its bookkeeping tables in one transaction.
    async fn create(
        &self,
        identity: &StreamIdentity,
        columns: &[CopyColumn],
        key: &[usize],
    ) -> Result<(), DestError> {
        const DURING: &str = "while creating the copy";
        let create_schema = self.state == SchemaState::Missing;
        let script = format!(
            "BEGIN; {}",
            create_sql(
                &self.schema,
                &self.hidden,
                &self.copy,
                columns,
                key,
                create_schema
            )
        );
        let source: serde_json::Map<String, serde_json::Value> = identity
            .names
            .iter()
            .map(|(name, value)| (name.to_string(), serde_json::Value::from(value.as_str())))
            .collect();
        let source = serde_json::Value::Object(source).to_string();
        let timeline = i64::from(identity.timeline);
        let slot_start = identity.confirmed.to_string();
        let result = async {
            self.client.batch_execute(&script).await?;
            self.client
                .execute(
                    &format!(
                        "INSERT INTO {} \
                         (version, source, source_timeline, slot_start, phase, rows_copied) \
                         VALUES ($1, $2::text::jsonb, $3, $4::text::pg_lsn, $5, 0)",
                        self.qualified(PROGRESS)
                    ),
                    &[
                        &VERSION,
                        &source,
                        &timeline,
                        &slot_start,
                        &Phase::Filling.as_str(),
                    ],
                )
                .await?;
            self.client.batch_execute("COMMIT").await
        }
        .await;
        if let Err(error) = result {
            let _ = self.client.batch_execute("ROLLBACK").await;
            return Err(self.failed(DURING, &error));
        }
        Ok(())
    }

    /// Records `position` as confirmed, and refreshes the slot's own
    /// confirmed position when it is in the table, then prunes what is a
    /// week old: a position the slot may hold must outlive the prune.
    async fn record_and_prune(
        &self,
        position: Position,
        slot: Option<Position>,
    ) -> Result<(), DestError> {
        const DURING: &str = "while recording the copy's position";
        let confirmed = self.qualified(CONFIRMED);
        let result = async {
            self.client.batch_execute("BEGIN").await?;
            self.client
                .execute(
                    &format!(
                        "INSERT INTO {confirmed} (position, recorded_at) \
                         VALUES ($1::text::pg_lsn, now()) \
                         ON CONFLICT (position) DO UPDATE SET recorded_at = excluded.recorded_at"
                    ),
                    &[&position.to_string()],
                )
                .await?;
            if let Some(slot) = slot {
                self.client
                    .execute(
                        &format!(
                            "UPDATE {confirmed} SET recorded_at = now() \
                             WHERE position = $1::text::pg_lsn"
                        ),
                        &[&slot.to_string()],
                    )
                    .await?;
            }
            self.client
                .execute(
                    &format!(
                        "DELETE FROM {confirmed} WHERE recorded_at < now() - interval '7 days'"
                    ),
                    &[],
                )
                .await?;
            self.client.batch_execute("COMMIT").await
        }
        .await;
        if let Err(error) = result {
            let _ = self.client.batch_execute("ROLLBACK").await;
            return Err(self.failed(DURING, &error));
        }
        Ok(())
    }

    fn write_mut(&mut self) -> &mut Write {
        self.write.as_mut().expect("changes arrive after open")
    }

    /// `BEGIN` unless a transaction is open.
    async fn begin(&mut self, during: &'static str) -> Result<(), DestError> {
        if self.write_mut().in_txn {
            return Ok(());
        }
        self.client
            .batch_execute("BEGIN")
            .await
            .map_err(|error| self.failed(during, &error))?;
        self.write_mut().in_txn = true;
        Ok(())
    }

    /// Writes the last change per key of `batch`, in a transaction the next
    /// flush commits. Its columns are the copy's: the source stops a run
    /// whose columns change.
    async fn apply(&mut self, batch: &ChangeBatch, during: &'static str) -> Result<(), DestError> {
        self.begin(during).await?;
        let reduced = reduce(batch);
        let write = self.write_mut();
        let (upsert, delete) = (write.upsert.clone(), write.delete.clone());
        if reduced.deletes.first().is_some_and(|c| !c.is_empty()) {
            self.client
                .execute(&delete, &text_params(&reduced.deletes))
                .await
                .map_err(|error| self.failed(during, &error))?;
        }
        if reduced.upserts.first().is_some_and(|c| !c.is_empty()) {
            self.client
                .execute(&upsert, &text_params(&reduced.upserts))
                .await
                .map_err(|error| self.failed(during, &error))?;
        }
        Ok(())
    }

    /// Records the last row `fill_rows` wrote, in the open transaction.
    async fn record_fill(&mut self, during: &'static str) -> Result<(), DestError> {
        let write = self.write_mut();
        let Some(after) = write.pending_fill.take() else {
            return Ok(());
        };
        let rows_copied = i64::try_from(write.rows_copied).unwrap_or(i64::MAX);
        self.client
            .execute(
                &format!(
                    "UPDATE {} SET fill_after = $1::text::jsonb, rows_copied = $2",
                    self.qualified(PROGRESS)
                ),
                &[&after.to_string(), &rows_copied],
            )
            .await
            .map_err(|error| self.failed(during, &error))?;
        Ok(())
    }

    /// Gives the hidden copy its name, in the open transaction.
    async fn rename(&self) -> Result<(), DestError> {
        self.client
            .batch_execute(&format!(
                "ALTER TABLE {} RENAME TO {}; UPDATE {} SET phase = '{}'",
                self.qualified(&self.hidden),
                quote_ident(&self.copy),
                self.qualified(PROGRESS),
                Phase::Current.as_str()
            ))
            .await
            .map_err(|error| self.failed("while giving the hidden copy its name", &error))
    }

    /// Points the writes at the copy's name, once the rename is committed.
    async fn renamed(&mut self) -> Result<(), DestError> {
        let copy = self.copy.clone();
        let write = self.write_mut();
        write.phase = Phase::Current;
        write.target.clone_from(&copy);
        // a statement looks its table's name up again when its plan is
        // invalidated, so the ones for the hidden name would fail
        let (columns, key) = (write.columns.clone(), write.key_columns.clone());
        let (upsert, delete) = self.prepare(&copy, &columns, &key).await?;
        let write = self.write_mut();
        (write.upsert, write.delete) = (upsert, delete);
        eprintln!("info: the copy {}.{copy} is live", self.schema);
        Ok(())
    }
}

impl Destination for PostgresDest {
    type Error = DestError;

    async fn open(
        &mut self,
        identity: &StreamIdentity,
        plan: &Arc<Plan>,
    ) -> Result<Opened, DestError> {
        self.slot = identity
            .names
            .iter()
            .find(|(name, _)| *name == "slot")
            .map(|(_, value)| value.clone());
        let start_over = self.steps();
        let (model, table) = (&plan.models[0], &plan.tables[0]);
        let specs: Vec<ColumnSpec> = model.outputs.iter().map(|o| o.spec.clone()).collect();
        let columns = copy_columns(&specs);

        let (row, opened) = if self.state == SchemaState::Ours {
            let (row, opened) = self
                .recover(identity, table, &columns, &model.key, &start_over)
                .await?;
            (Some(row), opened)
        } else {
            self.create(identity, &columns, &model.key).await?;
            eprintln!(
                "info: created the copy {s}.{}; it fills as {s}.{} and takes its name once it is current",
                self.copy,
                self.hidden,
                s = self.schema
            );
            let opened = Opened::Filling {
                done: 0,
                after: None,
                rows_read: 0,
                table_rows: 0,
            };
            (None, opened)
        };

        let row = row.as_ref();
        let held = Marker {
            position: row.and_then(|row| row.position),
            committed_at: row.and_then(|row| row.committed_at),
        };
        let phase = row.map_or(Phase::Filling, |row| row.phase);
        let target = self.table_in(phase).to_string();
        let (upsert, delete) = self.prepare(&target, &columns, &model.key).await?;
        self.write = Some(Write {
            columns,
            key_columns: model.key.clone(),
            fill_key: table.key_names(),
            target,
            upsert,
            delete,
            phase,
            fill_end: row.and_then(|row| row.fill_end),
            rows_copied: row.map_or(0, |row| row.rows_copied),
            pending_fill: None,
            in_txn: false,
            durable: held,
            pending: held,
            recorded: row.map(ProgressRow::resume),
            pruned: Instant::now(),
        });
        Ok(opened)
    }

    async fn fill_rows(&mut self, rows: &FillRows<'_>) -> Result<(), DestError> {
        const DURING: &str = "while copying the table's rows";
        // also without rows to write: the next flush records how far it came
        self.begin(DURING).await?;
        for (_, batch) in rows.writes {
            self.apply(batch, DURING).await?;
        }
        let write = self.write_mut();
        write.rows_copied = rows.rows_read;
        write.pending_fill = Some(rows.after.to_json(&write.fill_key));
        Ok(())
    }

    async fn table_filled(&mut self, _table: usize) -> Result<(), DestError> {
        self.flush(false).await?;
        Ok(())
    }

    async fn fill_end(&mut self, end: Position) -> Result<(), DestError> {
        const DURING: &str = "while recording the fill's end";
        self.begin(DURING).await?;
        self.record_fill(DURING).await?;
        self.client
            .execute(
                &format!(
                    "UPDATE {} SET phase = $1, fill_end = $2::text::pg_lsn",
                    self.qualified(PROGRESS)
                ),
                &[&Phase::CatchingUp.as_str(), &end.to_string()],
            )
            .await
            .map_err(|error| self.failed(DURING, &error))?;
        self.client
            .batch_execute("COMMIT")
            .await
            .map_err(|error| self.failed(DURING, &error))?;
        let write = self.write_mut();
        write.in_txn = false;
        write.phase = Phase::CatchingUp;
        write.fill_end = Some(end);
        Ok(())
    }

    async fn changes(&mut self, _model: usize, batch: &ChangeBatch) -> Result<(), DestError> {
        self.apply(batch, "while applying changes").await
    }

    async fn truncate(&mut self, _model: usize) -> Result<(), DestError> {
        const DURING: &str = "while applying changes";
        self.begin(DURING).await?;
        let target = self.write_mut().target.clone();
        self.client
            .batch_execute(&format!("TRUNCATE {}", self.qualified(&target)))
            .await
            .map_err(|error| self.failed(DURING, &error))
    }

    async fn commit(&mut self, end: Position, committed_at: SystemTime) -> Result<(), DestError> {
        self.write_mut().pending = Marker {
            position: Some(end),
            committed_at: Some(committed_at),
        };
        Ok(())
    }

    async fn progress(&mut self, position: Position) -> Result<(), DestError> {
        self.write_mut().pending.position = Some(position);
        Ok(())
    }

    async fn flush(&mut self, confirm: bool) -> Result<Option<Position>, DestError> {
        const DURING: &str = "while committing";
        let write = self.write_mut();
        let (durable, pending) = (write.durable, write.pending);
        let moved = pending.position != durable.position;
        let record = confirm && pending.position.is_some() && pending.position != write.recorded;
        let current = write.phase == Phase::CatchingUp
            && write
                .fill_end
                .is_some_and(|end| pending.position >= Some(end));
        if !write.in_txn && !moved && !record && !current {
            return Ok(durable.position);
        }
        let prune = confirm && write.pruned.elapsed() >= PRUNE_EVERY;
        self.begin(DURING).await?;
        self.record_fill(DURING).await?;
        if moved {
            let position = pending.position.map(|p| p.to_string());
            self.client
                .execute(
                    &format!(
                        "UPDATE {} SET position = $1::text::pg_lsn, last_commit_at = $2",
                        self.qualified(PROGRESS)
                    ),
                    &[&position, &pending.committed_at],
                )
                .await
                .map_err(|error| self.failed(DURING, &error))?;
        }
        if record && let Some(position) = pending.position {
            self.client
                .execute(
                    &format!(
                        "INSERT INTO {} (position, recorded_at) \
                         VALUES ($1::text::pg_lsn, now()) \
                         ON CONFLICT (position) DO UPDATE SET recorded_at = excluded.recorded_at",
                        self.qualified(CONFIRMED)
                    ),
                    &[&position.to_string()],
                )
                .await
                .map_err(|error| self.failed(DURING, &error))?;
        }
        if prune {
            self.client
                .execute(
                    &format!(
                        "DELETE FROM {} WHERE recorded_at < now() - interval '7 days'",
                        self.qualified(CONFIRMED)
                    ),
                    &[],
                )
                .await
                .map_err(|error| self.failed(DURING, &error))?;
        }
        if current {
            // last: it waits for the hidden copy's readers, and then keeps
            // new ones waiting until the commit
            self.rename().await?;
        }
        self.client
            .batch_execute("COMMIT")
            .await
            .map_err(|error| self.failed(DURING, &error))?;
        let write = self.write_mut();
        write.in_txn = false;
        write.durable = pending;
        if record {
            write.recorded = pending.position;
        }
        if prune {
            write.pruned = Instant::now();
        }
        if current {
            self.renamed().await?;
        }
        Ok(pending.position)
    }

    async fn discard(&mut self) -> Result<(), DestError> {
        const DURING: &str = "while applying changes";
        if self.write_mut().in_txn {
            self.client
                .batch_execute("ROLLBACK")
                .await
                .map_err(|error| self.failed(DURING, &error))?;
            self.write_mut().in_txn = false;
        }
        let write = self.write_mut();
        write.pending = write.durable;
        Ok(())
    }

    fn start_over(&self) -> String {
        self.steps().to_string()
    }
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;
    use std::time::Instant;

    use super::*;
    use crate::config::{PostgresConn, Secret, SecretFrom, Tls};

    /// `pg_control_system()` gives the system identifier as a signed bigint,
    /// and `IDENTIFY_SYSTEM` prints it unsigned. A cluster made in 2039 has
    /// the top bit set: its initdb time is in the identifier's high half.
    #[test]
    fn the_system_identifier_reads_as_identify_system_prints_it() {
        assert_eq!(
            system_id_text(7_381_234_567_890_123_456),
            "7381234567890123456"
        );
        assert_eq!(
            system_id_text(-9_094_655_509_125_918_156),
            "9352088564583633460"
        );
    }

    /// A host that takes the connection and never answers, like a stuck
    /// pooler, is D1 once the limit passes, and the run can exit.
    #[tokio::test]
    async fn a_destination_that_never_answers_is_d1_after_the_limit() {
        // The kernel completes the handshake into the backlog; nothing
        // ever reads or answers.
        let silent = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = silent.local_addr().unwrap().port();
        let config = PostgresDestConfig {
            conn: PostgresConn {
                user: "rep".into(),
                host: "127.0.0.1".into(),
                port,
                database: "search".into(),
                password: Some(Secret::new("s3cret".into())),
                tls: Tls::default(),
                application_name: None,
                secret_from: SecretFrom::UrlEnv("URL".into()),
            },
            schema: "search".into(),
        };

        let started = Instant::now();
        let connecting = connect_within(&config, "orders", Duration::from_millis(200));
        let connected = tokio::time::timeout(Duration::from_secs(5), connecting)
            .await
            .expect("connecting gave up within 5 s");
        let elapsed = started.elapsed();

        let Err(error) = connected else {
            panic!("connected to a listener that never answers");
        };
        assert!(matches!(error, DestError::CannotConnect { .. }), "{error}");
        assert_eq!(
            error.to_string(),
            format!(
                "cannot connect to the destination rep@127.0.0.1:{port}/search: no answer within 200 ms"
            )
        );
        assert!(elapsed < Duration::from_secs(2), "took {elapsed:?}");
    }
}
