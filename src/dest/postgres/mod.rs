//! A Postgres destination: a copy of the source table in its own schema.

pub mod apply;
pub mod checks;
pub mod connect;
pub mod sql;

use std::time::Duration;

use tokio_postgres::Client;
use tokio_postgres::types::ToSql;

use checks::{DestError, check_version, lock_key, reason};
use connect::open_client;

use crate::config::PostgresDestConfig;
use crate::pg::{Endpoint, ServerInstance, no_answer};
use sql::{CONFIRMED, PROGRESS};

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
    state: SchemaState,
    tables: Tables,
}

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

        // the session's settings: a long apply is never cut short, and a
        // commit is durable before it is confirmed
        if version_num >= 170000 {
            client
                .batch_execute("set transaction_timeout = 0")
                .await
                .map_err(failed)?;
        }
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
                state: SchemaState::Missing,
                tables: Tables::default(),
            });
        }

        let names = [copy, PROGRESS, CONFIRMED];
        let found = tables(&client, schema, &names).await.map_err(failed)?;
        let present = |name: &str| found.iter().any(|t| t.name == name);
        let tables = Tables {
            copy: present(copy),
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
            state: if ours {
                SchemaState::Ours
            } else {
                SchemaState::Empty
            },
            tables,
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

    /// Which of the copy, `_slip_stream_progress`, and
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
            "select system_identifier::text, pg_postmaster_start_time()::text, \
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
        system_id: row.get(0),
        started_at: row.get(1),
        database: row.get(2),
        encoding: row.get(3),
    })
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;
    use std::time::Instant;

    use super::*;
    use crate::config::{PostgresConn, Secret, SecretFrom, Tls};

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
