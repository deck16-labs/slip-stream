//! A Postgres destination: a table for each copy, in a schema of its own.

pub mod apply;
pub mod checks;
pub mod connect;
pub mod progress;
pub mod sql;
pub mod types;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use tokio_postgres::error::SqlState;
use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, Statement};

use apply::reduce;
use checks::{DestError, Drops, check_version, first_difference, lock_key};
use connect::open_client;

use crate::change::ChangeBatch;
use crate::config::PostgresDestConfig;
use crate::config::names::quote_ident;
use crate::dest::{
    ColumnRefused, CopyShape, Destination, Found, OpenError, Opening, Reached, Standing,
};
use crate::pg::{Endpoint, ServerInstance, no_answer, reason};
use crate::position::Position;
use crate::source::ANSWER_LIMIT;
use crate::types::TypeTree;
use progress::{Held, ProgressRow, VERSION, held};
use sql::{
    COPIES, CopyColumn, CopyTable, EARLIER_TABLES, OWN_TABLES, PROGRESS, TYPES, analyze_sql,
    copy_table, create_sql, delete_sql, hidden_name, rename_sql, upsert_sql,
};
use types::{TypeNames, extension_types, is_restorable};

/// How long connecting and the startup checks may take together.
const CONNECT_LIMIT: Duration = Duration::from_secs(30);

/// What a failed query was for.
const DURING: &str = "while checking it";

/// What the destination's schema holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SchemaState {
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
    /// The names of the copies it is for.
    copies: Vec<String>,
    state: SchemaState,
    /// The tables the schema has: the copies, under either name, and slip-stream's own,
    /// also those that only an earlier one made.
    found: Vec<String>,
    /// What the steps to start over drop with slip-stream's own tables. Its copies are
    /// the recorded ones, or else `copies`.
    held: Held,
    checked: Option<Checked>,
    write: Option<Write>,
    /// How long `look` waits for an answer.
    limit: Duration,
}

/// What `check` learned, for `open`.
struct Checked {
    types: TypeNames,
    copies: Vec<CopyTable>,
    /// How far the copies are; `None` when they are still to be made.
    row: Option<ProgressRow>,
    /// What adds the labels that the source's enums have got since.
    new_labels: Vec<String>,
}

/// What opening learned and the writes keep: the copies, their prepared
/// statements, and how far they are.
struct Write {
    /// In the order `Opening` had them, as are the statements.
    copies: Vec<CopyTable>,
    /// They go to the hidden names until the copies are live.
    statements: Vec<Statements>,
    /// Whether some copy has a type that slip-stream made.
    has_own_types: bool,
    /// Whether the copies have their own names.
    live: bool,
    /// Once the fill has ended.
    fill_end: Option<Position>,
    /// A destination transaction is open on the session.
    in_txn: bool,
    /// What the last COMMIT made durable in `_slip_stream_progress`.
    durable: Marker,
    /// What `commit` and `progress` have received since.
    pending: Marker,
}

/// The writes to one copy.
#[derive(Clone)]
struct Statements {
    upsert: Statement,
    delete: Statement,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Marker {
    position: Option<Position>,
    committed_at: Option<SystemTime>,
}

impl PostgresDest {
    /// Connects and runs the destination's checks (D1 to D8) over one
    /// session. `copies` names the copies that it will be opened for. Gives up with D1 if
    /// all of it takes longer than 30 s.
    pub async fn connect(
        config: &PostgresDestConfig,
        copies: &[String],
    ) -> Result<PostgresDest, DestError> {
        connect_within(config, copies, CONNECT_LIMIT).await
    }

    /// `connect` without its time limit.
    async fn connect_and_check(
        config: &PostgresDestConfig,
        copies: &[String],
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
        // source never ends the session, and a commit is durable before the state
        // is saved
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
                copies: copies.to_vec(),
                state: SchemaState::Missing,
                found: Vec::new(),
                held: Held {
                    copies: copies.to_vec(),
                    types: Vec::new(),
                },
                checked: None,
                write: None,
                limit: ANSWER_LIMIT,
            });
        }

        let names: Vec<String> = copies
            .iter()
            .flat_map(|copy| [copy.clone(), hidden_name(copy)])
            .chain(OWN_TABLES.map(String::from))
            .chain(EARLIER_TABLES.map(String::from))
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
        let mut held = held(&client, schema, &found).await;
        if held.copies.is_empty() {
            held.copies = copies.to_vec();
        }
        let instance = server_instance(&client, &at).await?;
        Ok(PostgresDest {
            client,
            endpoint: at,
            server_version,
            instance,
            schema: schema.to_string(),
            copies: copies.to_vec(),
            state: if ours {
                SchemaState::Ours
            } else {
                SchemaState::Empty
            },
            found,
            held,
            checked: None,
            write: None,
            limit: ANSWER_LIMIT,
        })
    }

    /// Sets how long `look` waits for an answer, in place of `ANSWER_LIMIT`.
    pub fn answer_within(mut self, limit: Duration) -> PostgresDest {
        self.limit = limit;
        self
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
    copies: &[String],
    limit: Duration,
) -> Result<PostgresDest, DestError> {
    match tokio::time::timeout(limit, PostgresDest::connect_and_check(config, copies)).await {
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

/// The name that the table of `copy` has once the copies are live, or before.
fn table_name(copy: &str, live: bool) -> String {
    match live {
        true => copy.to_string(),
        false => hidden_name(copy),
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
    async fn name_types(&self, copies: &[CopyShape]) -> Result<TypeNames, OpenError<DestError>> {
        let fields = || copies.iter().flat_map(|copy| &copy.columns);
        let trees: Vec<Arc<TypeTree>> = fields()
            .filter_map(|field| field.own_type.clone())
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
        for of in needed {
            if extensions.contains_key(&of) {
                continue;
            }
            let needs = |tree: &Arc<TypeTree>| {
                is_restorable(tree) && extension_types(std::slice::from_ref(tree)).contains(&of)
            };
            for (copy, shape) in copies.iter().enumerate() {
                let mut fields = shape.columns.iter();
                let column = fields.position(|field| field.own_type.as_ref().is_some_and(needs));
                if let Some(column) = column {
                    let (extension, name) = of;
                    return Err(OpenError::Column(ColumnRefused {
                        copy,
                        column,
                        reason: format!(
                            "needs the type {name} from the extension {extension}, which the destination {} does not have",
                            self.endpoint
                        ),
                        step: format!(
                            "Install it there:\n  CREATE EXTENSION {};",
                            quote_ident(&extension)
                        ),
                    }));
                }
            }
        }
        Ok(TypeNames::new(
            &self.schema,
            &trees,
            &self.copies,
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

    /// D16, D17, and D23 against the copies the schema holds: how far they are, and what
    /// adds the labels that the source's enums have got since.
    async fn compare(
        &self,
        types: &TypeNames,
        copies: &[CopyTable],
    ) -> Result<(ProgressRow, Vec<String>), DestError> {
        let row = self.read_progress().await?;
        for table in [COPIES, TYPES] {
            if !self.has(table) {
                return Err(self.missing(format!("{}.{table}", self.schema)));
            }
        }
        let new_labels = self.compare_types(types, &self.read_types().await?)?;
        for copy in copies {
            self.check_copy(copy, row.live).await?;
        }
        Ok((row, new_labels))
    }

    /// D16
    fn missing(&self, missing: String) -> DestError {
        DestError::CopyMissing {
            schema: self.schema.clone(),
            missing,
        }
    }

    /// D16 and D17: the table of a copy exists, under the name it has when the copies are
    /// `live` or not, with the copy's columns and key.
    async fn check_copy(&self, copy: &CopyTable, live: bool) -> Result<(), DestError> {
        let name = table_name(&copy.name, live);
        let hidden = if live { "" } else { "hidden " };
        let table = format!("the {hidden}copy {}.{name}", self.schema);
        if !self.has(&name) {
            return Err(self.missing(table));
        }
        let (columns, copy_key) = self.read_copy(&name).await?;
        let key = copy.key.iter().map(|&i| copy.columns[i].name.clone());
        let key: Vec<String> = key.collect();
        match first_difference(&columns, &copy_key, &copy.columns, &key) {
            Some(difference) => Err(DestError::CopyDiffers {
                copy: table,
                model: copy.name.clone(),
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

    /// Prepares the writes to every copy, under the names they have when they are `live`
    /// or not.
    async fn prepare(
        &self,
        copies: &[CopyTable],
        live: bool,
    ) -> Result<Vec<Statements>, DestError> {
        const DURING: &str = "while preparing the writes to the copy";
        let prepare = async |sql: String| {
            let prepared = self.client.prepare(&sql).await;
            prepared.map_err(|error| self.failed(DURING, &error))
        };
        let mut statements = Vec::with_capacity(copies.len());
        for CopyTable { name, columns, key } in copies {
            let table = table_name(name, live);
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
        opening: &Opening<'_>,
        types: &TypeNames,
        copies: &[CopyTable],
    ) -> Result<(), DestError> {
        const DURING: &str = "while creating the copy";
        let create_schema = self.state == SchemaState::Missing;
        let script = format!(
            "BEGIN; {}",
            create_sql(&self.schema, &types.own, copies, create_schema)
        );
        let result = async {
            self.client.batch_execute(&script).await?;
            self.record_new(opening, types).await?;
            self.client.batch_execute("COMMIT").await
        }
        .await;
        if let Err(error) = result {
            let _ = self.client.batch_execute("ROLLBACK").await;
            return Err(self.failed(DURING, &error));
        }
        Ok(())
    }

    /// Records whose copies these are, and that nothing is in them yet, in the open
    /// transaction.
    async fn record_new(
        &self,
        opening: &Opening<'_>,
        types: &TypeNames,
    ) -> Result<(), tokio_postgres::Error> {
        let names = opening.names.0.iter();
        let source: serde_json::Map<String, serde_json::Value> = names
            .map(|(name, value)| (name.clone(), serde_json::Value::from(value.as_str())))
            .collect();
        self.client
            .execute(
                &format!(
                    "INSERT INTO {} (version, pairing_id, source, live, fill_flush) \
                     VALUES ($1, $2, $3::text::jsonb, false, 0)",
                    self.qualified(PROGRESS)
                ),
                &[
                    &VERSION,
                    &opening.pairing.to_hex(),
                    &serde_json::Value::Object(source).to_string(),
                ],
            )
            .await?;
        for copy in opening.copies {
            self.client
                .execute(
                    &format!("INSERT INTO {} (copy) VALUES ($1)", self.qualified(COPIES)),
                    &[&copy.name],
                )
                .await?;
        }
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

    /// Writes the last change per key of `batch` to a copy, in a transaction the next
    /// flush commits.
    async fn apply(
        &mut self,
        copy: usize,
        batch: &ChangeBatch,
        during: &'static str,
    ) -> Result<(), DestError> {
        self.begin(during).await?;
        let reduced = reduce(batch);
        let write = self.write_mut();
        // the values are bound by position
        debug_assert!(
            write.copies[copy]
                .columns
                .iter()
                .map(|column| column.name.as_str())
                .eq(batch.columns()),
            "a batch has its copy's columns, in order"
        );
        let Statements { upsert, delete } = write.statements[copy].clone();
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

    /// Makes the fill's rows durable together with `number`.
    async fn commit_fill(&mut self, number: u64, during: &'static str) -> Result<(), DestError> {
        self.begin(during).await?;
        let number = i64::try_from(number).unwrap_or(i64::MAX);
        self.client
            .execute(
                &format!("UPDATE {} SET fill_flush = $1", self.qualified(PROGRESS)),
                &[&number],
            )
            .await
            .map_err(|error| self.failed(during, &error))?;
        self.commit_open(during).await
    }

    /// Gives every hidden copy its name, in the open transaction.
    async fn rename(&mut self) -> Result<(), DestError> {
        let copies = self.write_mut().copies.clone();
        self.client
            .batch_execute(&format!(
                "{}; UPDATE {} SET live = true",
                rename_sql(&self.schema, &copies),
                self.qualified(PROGRESS),
            ))
            .await
            .map_err(|error| self.failed("while giving the hidden copies their names", &error))
    }

    /// Points the writes at the copies' names, once the rename is committed.
    async fn renamed(&mut self) -> Result<(), DestError> {
        let write = self.write_mut();
        write.live = true;
        // a statement looks its table's name up again when its plan is
        // invalidated, so the ones for the hidden names would fail
        let copies = write.copies.clone();
        let statements = self.prepare(&copies, true).await?;
        self.write_mut().statements = statements;
        for CopyTable { name, .. } in &copies {
            eprintln!("info: the copy {}.{name} is live", self.schema);
        }
        Ok(())
    }
}

impl Destination for PostgresDest {
    type Error = DestError;

    /// Nothing about the session itself ends the wait for a server that says nothing.
    async fn look(&mut self) -> Result<Option<Found<DestError>>, DestError> {
        if self.state != SchemaState::Ours {
            return Ok(None);
        }
        match tokio::time::timeout(self.limit, self.whose()).await {
            Ok(found) => found.map(Some),
            Err(_) => Err(DestError::Unanswered {
                at: Box::new(self.endpoint.clone()),
                schema: self.schema.clone(),
                limit: self.limit,
            }),
        }
    }

    async fn check(&mut self, opening: &Opening<'_>) -> Result<Reached, OpenError<DestError>> {
        let names = opening.copies.iter().map(|copy| &copy.name);
        debug_assert!(
            names.eq(&self.copies),
            "the copies are the ones the checks were for"
        );
        let types = self.name_types(opening.copies).await?;
        let copies: Vec<CopyTable> = opening
            .copies
            .iter()
            .map(|copy| copy_table(copy, &types))
            .collect();
        let (row, new_labels) = match opening.standing {
            Standing::New => (None, Vec::new()),
            Standing::Filling { .. } | Standing::Filled { .. } => {
                let (row, new_labels) = self.compare(&types, &copies).await?;
                (Some(row), new_labels)
            }
        };
        let reached = row.as_ref().map(|row| Reached {
            position: row.position,
            flush: Some(row.fill_flush),
        });
        self.checked = Some(Checked {
            types,
            copies,
            row,
            new_labels,
        });
        Ok(reached.unwrap_or_default())
    }

    async fn open(&mut self, opening: &Opening<'_>) -> Result<(), DestError> {
        let Checked {
            types,
            copies,
            row,
            new_labels,
        } = self.checked.take().expect("open comes after check");
        let schema = self.schema.clone();
        let live = row.as_ref().is_some_and(|row| row.live);
        if row.is_none() {
            self.create(opening, &types, &copies).await?;
            // For `look`, which may be asked again.
            self.state = SchemaState::Ours;
            // For the steps to start over, which drop what was made.
            self.found.extend(OWN_TABLES.map(String::from));
            self.held = Held {
                copies: self.copies.clone(),
                types: types.own.iter().map(|own| own.name.clone()).collect(),
            };
            for CopyTable { name, .. } in &copies {
                eprintln!(
                    "info: created the copy {schema}.{name}; it fills as {schema}.{} and takes its name once it is current",
                    hidden_name(name)
                );
            }
        } else {
            self.add_labels(&types, &new_labels).await?;
            for CopyTable { name, .. } in &copies {
                let hidden = match live {
                    true => String::new(),
                    false => format!(
                        ", hidden as {schema}.{} until it is current",
                        hidden_name(name)
                    ),
                };
                eprintln!("info: found the copy {schema}.{name}{hidden}");
            }
        }

        let held = Marker {
            position: row.as_ref().and_then(|row| row.position),
            committed_at: row.as_ref().and_then(|row| row.committed_at),
        };
        self.write = Some(Write {
            statements: self.prepare(&copies, live).await?,
            copies,
            has_own_types: !types.own.is_empty(),
            live,
            fill_end: match opening.standing {
                Standing::Filled { fill_end, .. } => Some(fill_end),
                Standing::New | Standing::Filling { .. } => None,
            },
            in_txn: false,
            durable: held,
            pending: held,
        });
        Ok(())
    }

    async fn fill_rows(&mut self, writes: &[(usize, ChangeBatch)]) -> Result<(), DestError> {
        for (copy, batch) in writes {
            self.apply(*copy, batch, "while copying the table's rows")
                .await?;
        }
        Ok(())
    }

    async fn fill_flush(&mut self, number: u64) -> Result<(), DestError> {
        self.commit_fill(number, "while committing the copied rows")
            .await
    }

    /// A vacuum that looked at a copy while its first rows were not committed yet has left in
    /// the catalog that it has pages and no rows. Postgres would then take it for empty,
    /// however large it is, and read all of it for every delete. So the rows are counted now
    /// that all are there, in the transaction that records the end: a run that is killed
    /// before it is recorded ends the fill again. A vacuum that still runs keeps this waiting,
    /// so what it writes comes first, and a later one finds the rows committed.
    async fn fill_end(&mut self, number: u64, end: Position) -> Result<(), DestError> {
        const DURING: &str = "while recording the fill's end";
        self.begin(DURING).await?;
        let copies = self.write_mut().copies.clone();
        let analyze = analyze_sql(&self.schema, &copies);
        self.client
            .batch_execute(&analyze)
            .await
            .map_err(|error| self.failed(DURING, &error))?;
        self.commit_fill(number, DURING).await?;
        self.write_mut().fill_end = Some(end);
        Ok(())
    }

    async fn changes(&mut self, copy: usize, batch: &ChangeBatch) -> Result<(), DestError> {
        self.apply(copy, batch, "while applying changes").await
    }

    async fn truncate(&mut self, copy: usize) -> Result<(), DestError> {
        const DURING: &str = "while applying changes";
        self.begin(DURING).await?;
        let write = self.write_mut();
        let target = table_name(&write.copies[copy].name, write.live);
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

    async fn flush(&mut self) -> Result<Option<Position>, DestError> {
        const DURING: &str = "while committing";
        let write = self.write_mut();
        let (durable, pending) = (write.durable, write.pending);
        let moved = pending.position != durable.position;
        let goes_live = !write.live
            && write
                .fill_end
                .is_some_and(|end| pending.position >= Some(end));
        if !write.in_txn && !moved && !goes_live {
            return Ok(durable.position);
        }
        self.begin(DURING).await?;
        if moved {
            let position = pending.position.map(Position::to_hex);
            self.client
                .execute(
                    &format!(
                        "UPDATE {} SET position = $1, last_commit_at = $2",
                        self.qualified(PROGRESS)
                    ),
                    &[&position, &pending.committed_at],
                )
                .await
                .map_err(|error| self.failed(DURING, &error))?;
        }
        if goes_live {
            // last: it waits for the hidden copies' readers, and then keeps
            // new ones waiting until the commit
            self.rename().await?;
        }
        self.commit_open(DURING).await?;
        self.write_mut().durable = pending;
        if goes_live {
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

    fn place(&self) -> String {
        format!("schema {}", self.schema)
    }

    fn start_over(&self) -> String {
        let tables = OWN_TABLES.iter().chain(&EARLIER_TABLES);
        let drops = Drops {
            schema: self.schema.clone(),
            copies: self.held.copies.clone(),
            tables: tables
                .filter(|table| self.has(table))
                .map(|table| table.to_string())
                .collect(),
            types: self.held.types.clone(),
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
        let copies = ["orders".to_string()];
        let connecting = connect_within(&config, &copies, Duration::from_millis(200));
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
