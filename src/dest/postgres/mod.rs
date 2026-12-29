//! A Postgres destination: a table for each model, in a schema of its own.

pub mod apply;
pub mod checks;
pub mod connect;
pub mod progress;
pub mod sql;
pub mod types;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use tokio_postgres::error::SqlState;
use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, Statement};

use apply::reduce;
use checks::{
    DestError, Drops, SlotCheck, SlotFault, check_slot, check_version, first_difference, lock_key,
};
use connect::open_client;

use crate::change::ChangeBatch;
use crate::config::names::quote_ident;
use crate::config::{PostgresDestConfig, TableName};
use crate::dest::Destination;
use crate::fill::{FillRows, Opened};
use crate::model::{Expr, Plan, RecordedTable, columns_to_json};
use crate::pg::{Endpoint, ServerInstance, no_answer, reason};
use crate::position::Position;
use crate::source::StreamIdentity;
use crate::types::TypeTree;
use progress::{Phase, ProgressRow, VERSION, WAITING, other_name};
use sql::{
    CONFIRMED, CopyColumn, MODELS, ModelCopy, OWN_TABLES, PROGRESS, TABLES, TYPES, copy_columns,
    create_sql, delete_sql, hidden_name, rename_sql, upsert_sql,
};
use types::{TypeNames, extension_types, is_restorable};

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

/// A checked session on a Postgres destination, holding the advisory lock on
/// its schema. It holds the client, so it has no `Debug`.
pub struct PostgresDest {
    client: Client,
    endpoint: Endpoint,
    server_version: String,
    instance: ServerInstance,
    schema: String,
    /// The models to copy, by name.
    models: Vec<String>,
    state: SchemaState,
    /// The tables the schema had when the checks ran: the models' copies,
    /// under either name, and slip-stream's own.
    found: Vec<String>,
    /// The models whose copies the schema holds, for the steps to start over:
    /// the recorded ones, or else `models`.
    copies: Vec<String>,
    /// The types slip-stream made in the schema, for the same.
    types: Vec<String>,
    write: Option<Write>,
}

/// What opening learned and the writes keep: the copies, their prepared
/// statements, and where they stand.
struct Write {
    plan: Arc<Plan>,
    /// One for each of the plan's models, as are the statements.
    copies: Vec<ModelCopy>,
    /// They go to the hidden names until the copies are current.
    statements: Vec<Statements>,
    /// Whether some copy has a type that slip-stream made.
    has_own_types: bool,
    phase: Phase,
    fill_end: Option<Position>,
    /// The last read of the fill, until a commit records it.
    pending_fill: Option<PendingFill>,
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

/// The writes to one copy.
#[derive(Clone)]
struct Statements {
    upsert: Statement,
    delete: Statement,
}

/// How far the fill of a table has come.
struct PendingFill {
    /// The table's index in the plan.
    table: usize,
    /// The key of the last row read, as `fill_after` holds it.
    after: serde_json::Value,
    /// The rows of the table read so far, over all runs.
    rows_read: u64,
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
    /// session. `models` names the models that `open` will bring, whose copies
    /// have their names. Gives up with D1 if all of it takes longer than 30 s.
    pub async fn connect(
        config: &PostgresDestConfig,
        models: &[String],
    ) -> Result<PostgresDest, DestError> {
        connect_within(config, models, CONNECT_LIMIT).await
    }

    /// `connect` without its time limit.
    async fn connect_and_check(
        config: &PostgresDestConfig,
        models: &[String],
    ) -> Result<PostgresDest, DestError> {
        let at = Endpoint::from(&config.conn);
        let schema = config.schema.as_str();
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
                models: models.to_vec(),
                state: SchemaState::Missing,
                found: Vec::new(),
                copies: models.to_vec(),
                types: Vec::new(),
                write: None,
            });
        }

        let names: Vec<String> = models
            .iter()
            .flat_map(|model| [model.clone(), hidden_name(model)])
            .chain(OWN_TABLES.map(String::from))
            .collect();
        let found = tables(&client, schema, &names).await.map_err(failed)?;
        let ours = found.iter().any(|table| table.name == PROGRESS);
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
        for name in &names {
            let Some(table) = found.iter().find(|t| t.name == *name) else {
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

        let found: Vec<String> = found.into_iter().map(|table| table.name).collect();
        let (copies, types) = held(&client, schema, &found).await;
        let instance = server_instance(&client, &at).await?;
        Ok(PostgresDest {
            client,
            endpoint: at,
            server_version,
            instance,
            schema: schema.to_string(),
            models: models.to_vec(),
            state: if ours {
                SchemaState::Ours
            } else {
                SchemaState::Empty
            },
            found,
            copies: if copies.is_empty() {
                models.to_vec()
            } else {
                copies
            },
            types,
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
    models: &[String],
    limit: Duration,
) -> Result<PostgresDest, DestError> {
    match tokio::time::timeout(limit, PostgresDest::connect_and_check(config, models)).await {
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
    names: &[String],
) -> Result<Vec<FoundTable>, tokio_postgres::Error> {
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

/// The names of the models whose copies the schema holds, and of the types
/// slip-stream made there, as far as the bookkeeping tables of `found` say: what
/// the steps to start over drop. A table that cannot be read says nothing here:
/// the checks of `open` report what is wrong with it.
async fn held(client: &Client, schema: &str, found: &[String]) -> (Vec<String>, Vec<String>) {
    let has = |table: &str| found.iter().any(|found| found == table);
    let names = async |column: &str, table: &str| -> Vec<String> {
        let (schema, table) = (quote_ident(schema), quote_ident(table));
        let sql = format!(
            "select name from (select {column} as name from {schema}.{table}) held \
             order by name collate \"C\""
        );
        let rows = client.query(&sql, &[]).await.unwrap_or_default();
        rows.iter()
            .filter_map(|row| row.try_get(0).ok().flatten())
            .collect()
    };
    let mut copies = Vec::new();
    if has(MODELS) {
        copies = names("model", MODELS).await;
    } else if has(PROGRESS) {
        // Versions 1 and 2 had one copy, named after its table.
        let tables = names("source ->> 'table'", PROGRESS).await;
        let tables = tables.iter().filter_map(|table| TableName::parse(table));
        copies = tables.map(|table| table.name).collect();
    }
    let types = match has(TYPES) {
        true => names("type_name", TYPES).await,
        false => Vec::new(),
    };
    (copies, types)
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

/// The copies of the plan's models, in its order.
fn copies_of(plan: &Plan, types: &TypeNames) -> Vec<ModelCopy> {
    let copies = plan.models.iter().map(|model| ModelCopy {
        name: model.name.clone(),
        columns: copy_columns(&model.outputs, types),
        key: model.key.clone(),
    });
    copies.collect()
}

/// The name a model's copy has while the copies are in `phase`.
fn name_in(phase: Phase, model: &str) -> String {
    match phase {
        Phase::Filling | Phase::CatchingUp => hidden_name(model),
        Phase::Current => model.to_string(),
    }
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

    /// `failed` for a write to a copy, whose types may be older than the source's. The
    /// server's words for a value that it refuses quote the value, so its code has to
    /// say enough.
    fn refused(&self, during: &'static str, error: &tokio_postgres::Error) -> DestError {
        let code = error.code().map_or("", SqlState::code);
        // Data exceptions.
        if !code.starts_with("22") {
            return self.failed(during, error);
        }
        DestError::ValueRefused {
            at: Box::new(self.endpoint.clone()),
            during,
            code: code.to_string(),
            reason: reason(error),
            may_be_outdated: self.write.as_ref().is_some_and(|write| write.has_own_types),
        }
    }

    fn qualified(&self, table: &str) -> String {
        format!("{}.{}", quote_ident(&self.schema), quote_ident(table))
    }

    fn has(&self, table: &str) -> bool {
        self.found.iter().any(|found| found == table)
    }

    /// D22: what the source's own types are called here. The extensions that some of
    /// them belong to must be there.
    async fn name_types(&self, plan: &Plan) -> Result<TypeNames, DestError> {
        let outputs = || plan.models.iter().flat_map(|model| &model.outputs);
        let trees: Vec<Arc<TypeTree>> = outputs()
            .filter_map(|output| output.own_type.clone())
            .filter(|tree| is_restorable(tree))
            .collect();
        let needed = extension_types(&trees);
        let mut extensions = BTreeMap::new();
        if !needed.is_empty() {
            let rows = self
                .client
                .query(
                    "select x.extname::text, t.typname::text, n.nspname::text \
                     from pg_catalog.pg_extension x \
                     join pg_catalog.pg_depend d on d.refobjid = x.oid and d.deptype = 'e' \
                       and d.refclassid = 'pg_catalog.pg_extension'::pg_catalog.regclass \
                       and d.classid = 'pg_catalog.pg_type'::pg_catalog.regclass \
                     join pg_catalog.pg_type t on t.oid = d.objid \
                     join pg_catalog.pg_namespace n on n.oid = t.typnamespace",
                    &[],
                )
                .await
                .map_err(|error| self.failed("while checking it", &error))?;
            for row in rows {
                extensions.insert((row.get(0), row.get(1)), row.get(2));
            }
        }
        for (extension, name) in needed {
            if extensions.contains_key(&(extension.clone(), name.clone())) {
                continue;
            }
            let needs = |tree: &Arc<TypeTree>| {
                extension_types(std::slice::from_ref(tree))
                    .contains(&(extension.clone(), name.clone()))
            };
            for model in &plan.models {
                let mut outputs = model.outputs.iter();
                if let Some(output) = outputs.find(|o| o.own_type.as_ref().is_some_and(needs)) {
                    let column = match &output.expr {
                        Expr::Column(column) => column,
                        // An enum that is computed, from a column that is one.
                        _ => &output.spec.name,
                    };
                    return Err(DestError::ExtensionMissing {
                        at: Box::new(self.endpoint.clone()),
                        model: model.name.clone(),
                        column: column.clone(),
                        casts_to_text: output.casts_to_text,
                        name,
                        extension,
                    });
                }
            }
        }
        Ok(TypeNames::new(
            &self.schema,
            &trees,
            &self.models,
            extensions,
        ))
    }

    /// D23: the types the schema holds are the ones the copies need, but for labels
    /// that the source has got since. Returns what adds those.
    fn compare_types(
        &self,
        types: &TypeNames,
        recorded: &[(String, serde_json::Value)],
    ) -> Result<Vec<String>, DestError> {
        let mut changes = Vec::new();
        for own in &types.own {
            let was = recorded.iter().find(|(name, _)| *name == own.name);
            let found = match was {
                Some((_, was)) => own.changes(&self.schema, was),
                None => Err("the copies do not have it yet".to_string()),
            };
            changes.extend(found.map_err(|difference| DestError::TypeChanged {
                schema: self.schema.clone(),
                source_type: own.source.clone(),
                difference,
            })?);
        }
        Ok(changes)
    }

    /// Adds labels to the copies' enums. Each is its own transaction, because a label
    /// cannot be used in the one that adds it. One that ends before the types are
    /// recorded is done again, to no effect.
    async fn add_labels(&self, types: &TypeNames, changes: &[String]) -> Result<(), DestError> {
        const DURING: &str = "while adding the source's new labels to an enum";
        for change in changes {
            self.client
                .batch_execute(change)
                .await
                .map_err(|error| self.failed(DURING, &error))?;
        }
        for own in types.own.iter().filter(|_| !changes.is_empty()) {
            self.client
                .execute(
                    &format!(
                        "UPDATE {} SET definition = $1::text::jsonb WHERE type_name = $2",
                        self.qualified(TYPES)
                    ),
                    &[&own.to_json().to_string(), &own.name],
                )
                .await
                .map_err(|error| self.failed(DURING, &error))?;
        }
        if !changes.is_empty() {
            let count = changes.len();
            let labels = if count == 1 { "label" } else { "labels" };
            eprintln!(
                "info: added {count} new {labels} to the enums in schema {}",
                self.schema
            );
        }
        Ok(())
    }

    /// D11 to D23 against the copies the schema holds, and where they stand.
    /// Then records their position. A fault leaves everything as it was.
    async fn recover(
        &self,
        identity: &StreamIdentity,
        plan: &Plan,
        types: &TypeNames,
        recorded_types: &[(String, serde_json::Value)],
        copies: &[ModelCopy],
    ) -> Result<(ProgressRow, Opened), DestError> {
        self.check_format().await?;
        let models = match self.has(MODELS) {
            true => self.read_models().await?,
            false => Vec::new(),
        };
        let row = self.read_progress().await?;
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
                schema: self.schema.clone(),
                recorded: row.timeline,
                source: identity.timeline,
            });
        }
        let missing = |what: String| DestError::CopyMissing {
            schema: self.schema.clone(),
            missing: what,
        };
        let needs = |table: &str| match self.has(table) {
            true => Ok(()),
            false => Err(missing(format!("{}.{table}", self.schema))),
        };
        needs(MODELS)?;
        plan.compare_models(&models)
            .map_err(|changed| DestError::ModelsChanged {
                schema: self.schema.clone(),
                changed,
            })?;
        needs(TABLES)?;
        let tables = self.read_tables(plan).await?;
        let recorded: Vec<RecordedTable> = tables.iter().map(|t| t.recorded.clone()).collect();
        plan.compare_tables(&recorded)
            .map_err(|changed| DestError::TableChanged { changed })?;
        needs(TYPES)?;
        let new_labels = self.compare_types(types, recorded_types)?;
        for model in copies {
            self.check_copy(model, row.phase).await?;
        }
        needs(CONFIRMED)?;
        let opened = row.opened(&tables, &self.schema)?;
        let position = row.resume();
        self.check_slot(identity, &row, position).await?;
        self.add_labels(types, &new_labels).await?;
        let slot = (identity.confirmed != position).then_some(identity.confirmed);
        self.record_and_prune(position, slot).await?;
        for ModelCopy { name, .. } in copies {
            let hidden = match row.phase {
                Phase::Filling | Phase::CatchingUp => format!(
                    ", hidden as {}.{} until it is current",
                    self.schema,
                    hidden_name(name)
                ),
                Phase::Current => String::new(),
            };
            eprintln!("info: found the copy {}.{name}{hidden}", self.schema);
        }
        Ok((row, opened))
    }

    /// D16 and D17: the model's copy exists, under the name it has in `phase`,
    /// with the model's columns and key.
    async fn check_copy(&self, model: &ModelCopy, phase: Phase) -> Result<(), DestError> {
        let name = name_in(phase, &model.name);
        let copy = match phase {
            Phase::Filling | Phase::CatchingUp => {
                format!("the hidden copy {}.{name}", self.schema)
            }
            Phase::Current => format!("the copy {}.{name}", self.schema),
        };
        if !self.has(&name) {
            return Err(DestError::CopyMissing {
                schema: self.schema.clone(),
                missing: copy,
            });
        }
        let (columns, copy_key) = self.read_copy(&name).await?;
        let key = model.key.iter().map(|&i| model.columns[i].name.clone());
        let key: Vec<String> = key.collect();
        match first_difference(&columns, &copy_key, &model.columns, &key) {
            Some(difference) => Err(DestError::CopyDiffers {
                copy,
                model: model.name.clone(),
                difference,
            }),
            None => Ok(()),
        }
    }

    /// The columns and primary key of `table`, one of the copy's two names, as
    /// the destination's catalog has them.
    async fn read_copy(&self, table: &str) -> Result<(Vec<CopyColumn>, Vec<String>), DestError> {
        const DURING: &str = "while checking it";
        let name = self.qualified(table);
        // Under this path Postgres writes the schema of every type but its own.
        self.client
            .batch_execute("set search_path = pg_catalog")
            .await
            .map_err(|error| self.failed(DURING, &error))?;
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
                equals: "=".to_string(),
            })
            .collect();
        self.client
            .batch_execute("reset search_path")
            .await
            .map_err(|error| self.failed(DURING, &error))?;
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
        let schema = || self.schema.clone();
        check_slot(&check).map_err(|fault| match fault {
            SlotFault::SourceBehind => DestError::SourceBehind {
                schema: schema(),
                head: identity.head,
                position,
            },
            SlotFault::SlotPast => DestError::SlotPastCopy {
                schema: schema(),
                confirmed: identity.confirmed,
                position,
            },
            SlotFault::SlotReplaced => DestError::SlotReplaced {
                schema: schema(),
                confirmed: identity.confirmed,
                position,
            },
        })
    }

    /// Prepares the writes to every copy, under the names they have in `phase`.
    async fn prepare(
        &self,
        copies: &[ModelCopy],
        phase: Phase,
    ) -> Result<Vec<Statements>, DestError> {
        const DURING: &str = "while preparing the writes to the copy";
        let prepare = async |sql: String| {
            let prepared = self.client.prepare(&sql).await;
            prepared.map_err(|error| self.failed(DURING, &error))
        };
        let mut statements = Vec::with_capacity(copies.len());
        for ModelCopy { name, columns, key } in copies {
            let table = name_in(phase, name);
            statements.push(Statements {
                upsert: prepare(upsert_sql(&self.schema, &table, columns, key)).await?,
                delete: prepare(delete_sql(&self.schema, &table, columns, key)).await?,
            });
        }
        Ok(statements)
    }

    /// Creates the copies, hidden, and the bookkeeping tables in one
    /// transaction.
    async fn create(
        &self,
        identity: &StreamIdentity,
        plan: &Plan,
        types: &TypeNames,
        copies: &[ModelCopy],
    ) -> Result<(), DestError> {
        const DURING: &str = "while creating the copy";
        let create_schema = self.state == SchemaState::Missing;
        let script = format!(
            "BEGIN; {}",
            create_sql(&self.schema, &types.own, copies, create_schema)
        );
        let result = async {
            self.client.batch_execute(&script).await?;
            self.record_new(identity, plan, types).await?;
            self.client.batch_execute("COMMIT").await
        }
        .await;
        if let Err(error) = result {
            let _ = self.client.batch_execute("ROLLBACK").await;
            return Err(self.failed(DURING, &error));
        }
        Ok(())
    }

    /// Records whose copies these are, and that the fill starts with the first
    /// table, in the open transaction.
    async fn record_new(
        &self,
        identity: &StreamIdentity,
        plan: &Plan,
        types: &TypeNames,
    ) -> Result<(), tokio_postgres::Error> {
        let source: serde_json::Map<String, serde_json::Value> = identity
            .names
            .iter()
            .map(|(name, value)| (name.to_string(), serde_json::Value::from(value.as_str())))
            .collect();
        self.client
            .execute(
                &format!(
                    "INSERT INTO {} (version, source, source_timeline, slot_start, phase) \
                     VALUES ($1, $2::text::jsonb, $3, $4::text::pg_lsn, $5)",
                    self.qualified(PROGRESS)
                ),
                &[
                    &VERSION,
                    &serde_json::Value::Object(source).to_string(),
                    &i64::from(identity.timeline),
                    &identity.confirmed.to_string(),
                    &Phase::Filling.as_str(),
                ],
            )
            .await?;
        for own in &types.own {
            self.client
                .execute(
                    &format!(
                        "INSERT INTO {} (type_name, source_type, definition) \
                         VALUES ($1, $2, $3::text::jsonb)",
                        self.qualified(TYPES)
                    ),
                    &[&own.name, &own.source, &own.to_json().to_string()],
                )
                .await?;
        }
        for table in plan.recorded_tables() {
            self.client
                .execute(
                    &format!(
                        "INSERT INTO {} \
                         (source_table, table_id, key, columns, rows_read, filled) \
                         VALUES ($1, $2, $3::text::jsonb, $4::text::jsonb, 0, false)",
                        self.qualified(TABLES)
                    ),
                    &[
                        &table.table,
                        &table.id,
                        &serde_json::Value::from(table.key).to_string(),
                        &columns_to_json(&table.columns),
                    ],
                )
                .await?;
        }
        for (index, model) in plan.recorded_models().into_iter().enumerate() {
            let phase = match plan.table_of(index) {
                0 => Phase::Filling.as_str(),
                _ => WAITING,
            };
            self.client
                .execute(
                    &format!(
                        "INSERT INTO {} (model, source_table, sql, phase, rows_read) \
                         VALUES ($1, $2, $3, $4, 0)",
                        self.qualified(MODELS)
                    ),
                    &[&model.name, &model.table, &model.sql, &phase],
                )
                .await?;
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

    /// Commits the open transaction.
    async fn commit_open(&mut self, during: &'static str) -> Result<(), DestError> {
        self.client
            .batch_execute("COMMIT")
            .await
            .map_err(|error| self.failed(during, &error))?;
        self.write_mut().in_txn = false;
        Ok(())
    }

    /// Writes the last change per key of `batch` to a model's copy, in a
    /// transaction the next flush commits.
    async fn apply(
        &mut self,
        model: usize,
        batch: &ChangeBatch,
        during: &'static str,
    ) -> Result<(), DestError> {
        self.begin(during).await?;
        let reduced = reduce(batch);
        let write = self.write_mut();
        // the values are bound by position
        debug_assert!(
            write.copies[model]
                .columns
                .iter()
                .map(|column| column.name.as_str())
                .eq(batch.columns()),
            "a batch has its model's columns, in order"
        );
        let Statements { upsert, delete } = write.statements[model].clone();
        if reduced.deletes.first().is_some_and(|c| !c.is_empty()) {
            self.client
                .execute(&delete, &text_params(&reduced.deletes))
                .await
                .map_err(|error| self.refused(during, &error))?;
        }
        if reduced.upserts.first().is_some_and(|c| !c.is_empty()) {
            self.client
                .execute(&upsert, &text_params(&reduced.upserts))
                .await
                .map_err(|error| self.refused(during, &error))?;
        }
        Ok(())
    }

    /// Records how far `fill_rows` has come, in the open transaction.
    async fn record_fill(&mut self, during: &'static str) -> Result<(), DestError> {
        let write = self.write_mut();
        let Some(read) = write.pending_fill.take() else {
            return Ok(());
        };
        let table = write.plan.tables[read.table].table.recorded();
        let rows_read = i64::try_from(read.rows_read).unwrap_or(i64::MAX);
        self.client
            .execute(
                &format!(
                    "UPDATE {} SET fill_after = $1::text::jsonb, rows_read = $2 \
                     WHERE source_table = $3",
                    self.qualified(TABLES)
                ),
                &[&read.after.to_string(), &rows_read, &table],
            )
            .await
            .map_err(|error| self.failed(during, &error))?;
        self.client
            .execute(
                &format!(
                    "UPDATE {} SET rows_read = $1 WHERE source_table = $2",
                    self.qualified(MODELS)
                ),
                &[&rows_read, &table],
            )
            .await
            .map_err(|error| self.failed(during, &error))?;
        Ok(())
    }

    /// Gives every hidden copy its name, in the open transaction.
    async fn rename(&mut self) -> Result<(), DestError> {
        let copies = self.write_mut().copies.clone();
        let current = Phase::Current.as_str();
        self.client
            .batch_execute(&format!(
                "{}; UPDATE {} SET phase = '{current}'; UPDATE {} SET phase = '{current}'",
                rename_sql(&self.schema, &copies),
                self.qualified(PROGRESS),
                self.qualified(MODELS)
            ))
            .await
            .map_err(|error| self.failed("while giving the hidden copies their names", &error))
    }

    /// Points the writes at the copies' names, once the rename is committed.
    async fn renamed(&mut self) -> Result<(), DestError> {
        let write = self.write_mut();
        write.phase = Phase::Current;
        // a statement looks its table's name up again when its plan is
        // invalidated, so the ones for the hidden names would fail
        let copies = write.copies.clone();
        let statements = self.prepare(&copies, Phase::Current).await?;
        self.write_mut().statements = statements;
        for ModelCopy { name, .. } in &copies {
            eprintln!("info: the copy {}.{name} is live", self.schema);
        }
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
        let types = self.name_types(plan).await?;
        let copies = copies_of(plan, &types);
        debug_assert!(
            copies.len() == self.models.len()
                && copies.iter().all(|copy| self.models.contains(&copy.name)),
            "the plan's models are the ones the checks were for"
        );

        let (row, opened) = if self.state == SchemaState::Ours {
            let recorded = match self.has(TYPES) {
                true => self.read_types().await?,
                false => Vec::new(),
            };
            let (row, opened) = self
                .recover(identity, plan, &types, &recorded, &copies)
                .await?;
            (Some(row), opened)
        } else {
            self.create(identity, plan, &types, &copies).await?;
            // For the steps to start over, which drop what was made.
            self.copies = copies.iter().map(|copy| copy.name.clone()).collect();
            self.types = types.own.iter().map(|own| own.name.clone()).collect();
            for ModelCopy { name, .. } in &copies {
                eprintln!(
                    "info: created the copy {s}.{name}; it fills as {s}.{} and takes its name once it is current",
                    hidden_name(name),
                    s = self.schema
                );
            }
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
        self.write = Some(Write {
            plan: plan.clone(),
            statements: self.prepare(&copies, phase).await?,
            copies,
            has_own_types: !types.own.is_empty(),
            phase,
            fill_end: row.and_then(|row| row.fill_end),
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
        for (model, batch) in rows.writes {
            self.apply(*model, batch, DURING).await?;
        }
        let write = self.write_mut();
        let key = write.plan.tables[rows.table].key_names();
        write.pending_fill = Some(PendingFill {
            table: rows.table,
            after: rows.after.to_json(&key),
            rows_read: rows.table_rows,
        });
        Ok(())
    }

    async fn table_filled(&mut self, table: usize) -> Result<(), DestError> {
        const DURING: &str = "while recording that a table is copied";
        self.begin(DURING).await?;
        self.record_fill(DURING).await?;
        let tables = self.write_mut().plan.tables.iter().skip(table).take(2);
        let names: Vec<String> = tables.map(|shape| shape.table.recorded()).collect();
        self.client
            .execute(
                &format!(
                    "UPDATE {} SET filled = true WHERE source_table = $1",
                    self.qualified(TABLES)
                ),
                &[&names[0]],
            )
            .await
            .map_err(|error| self.failed(DURING, &error))?;
        // the table's own models, and the next one's
        for (phase, name) in [Phase::CatchingUp, Phase::Filling].iter().zip(&names) {
            self.client
                .execute(
                    &format!(
                        "UPDATE {} SET phase = $1 WHERE source_table = $2",
                        self.qualified(MODELS)
                    ),
                    &[&phase.as_str(), name],
                )
                .await
                .map_err(|error| self.failed(DURING, &error))?;
        }
        self.commit_open(DURING).await
    }

    async fn fill_end(&mut self, end: Position) -> Result<(), DestError> {
        const DURING: &str = "while recording the fill's end";
        self.begin(DURING).await?;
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
        self.commit_open(DURING).await?;
        let write = self.write_mut();
        write.phase = Phase::CatchingUp;
        write.fill_end = Some(end);
        Ok(())
    }

    async fn changes(&mut self, model: usize, batch: &ChangeBatch) -> Result<(), DestError> {
        self.apply(model, batch, "while applying changes").await
    }

    async fn truncate(&mut self, model: usize) -> Result<(), DestError> {
        const DURING: &str = "while applying changes";
        self.begin(DURING).await?;
        let write = self.write_mut();
        let target = name_in(write.phase, &write.copies[model].name);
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
            // last: it waits for the hidden copies' readers, and then keeps
            // new ones waiting until the commit
            self.rename().await?;
        }
        self.commit_open(DURING).await?;
        let write = self.write_mut();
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
        let drops = Drops {
            schema: self.schema.clone(),
            models: self.copies.clone(),
            types: self.types.clone(),
        };
        drops.to_string()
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
        let models = ["orders".to_string()];
        let connecting = connect_within(&config, &models, Duration::from_millis(200));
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
