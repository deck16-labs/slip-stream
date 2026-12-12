//! The destination connection: TCP with the source's TLS rules, or a Unix
//! socket, then a Postgres session with pinned settings.

use std::error::Error;
use std::io;

use pgwire_replication::PgWireError;
use pgwire_replication::tls::rustls::maybe_upgrade_to_tls;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpStream, UnixStream};
use tokio_postgres::config::SslMode;
use tokio_postgres::{Client, Config, NoTls};

use super::checks::{DestError, reason};
use crate::config::PostgresConn;
use crate::pg::{APPLICATION_NAME, Endpoint, OPTIONS, tls_config};

/// What the destination's session adds to the settings both sides pin: a long
/// apply is never cut short. Settings newer than Postgres 13 are set after
/// the version check instead, since a server refuses a login that names a
/// setting it does not have.
const DEST_OPTIONS: &str =
    "-c statement_timeout=0 -c lock_timeout=0 -c idle_in_transaction_session_timeout=0";

/// Opens a session on the destination `conn` names. A host that starts with
/// `/` is a socket folder, which never uses TLS, as in libpq. The session's
/// connection runs on a spawned task.
pub async fn open_client(conn: &PostgresConn, at: &Endpoint) -> Result<Client, DestError> {
    let cannot_connect = |reason: String| DestError::CannotConnect {
        at: Box::new(at.clone()),
        reason,
    };
    let config = session_config(conn);
    if conn.host.starts_with('/') {
        let socket = format!("{}/.s.PGSQL.{}", conn.host, conn.port);
        let stream = UnixStream::connect(socket)
            .await
            .map_err(|error| cannot_connect(format!("io error: {error}")))?;
        return handshake(stream, &config, at).await;
    }
    // the config keeps an IPv6 address in the brackets its URL had
    let host = conn
        .host
        .strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(&conn.host);
    let tcp = TcpStream::connect((host, conn.port))
        .await
        .map_err(|error| cannot_connect(format!("io error: {error}")))?;
    let stream = maybe_upgrade_to_tls(tcp, &tls_config(&conn.tls), host)
        .await
        .map_err(|error: PgWireError| cannot_connect(error.to_string()))?;
    handshake(stream, &config, at).await
}

/// The settings for the session. The result holds the password: never
/// format it.
fn session_config(conn: &PostgresConn) -> Config {
    let mut config = Config::new();
    config
        .user(&conn.user)
        .dbname(&conn.database)
        .options(format!("{OPTIONS} {DEST_OPTIONS}"))
        .application_name(conn.application_name.as_deref().unwrap_or(APPLICATION_NAME))
        // TLS, if any, was negotiated on the stream
        .ssl_mode(SslMode::Disable);
    if let Some(password) = &conn.password {
        config.password(password.expose());
    }
    config
}

/// Logs in over `stream` and spawns the connection's task.
async fn handshake<S>(stream: S, config: &Config, at: &Endpoint) -> Result<Client, DestError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (client, connection) = config
        .connect_raw(stream, NoTls)
        .await
        .map_err(|error| connect_error(&error, at))?;
    tokio::spawn(async move {
        // the session's end shows as an error on its next query
        let _ = connection.await;
    });
    Ok(client)
}

/// What an error from logging in means: SQLSTATE 28P01 or 28000 is a
/// rejected login, anything else a failure to connect.
fn connect_error(error: &tokio_postgres::Error, at: &Endpoint) -> DestError {
    let at = Box::new(at.clone());
    if let Some(db) = error.as_db_error()
        && matches!(db.code().code(), "28P01" | "28000")
    {
        return DestError::LoginRejected {
            at,
            reason: db.message().to_string(),
        };
    }
    let io = error
        .source()
        .and_then(|source| source.downcast_ref::<io::Error>());
    let reason = match io {
        Some(io) => format!("io error: {io}"),
        None => reason(error),
    };
    DestError::CannotConnect { at, reason }
}
