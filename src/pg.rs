//! What the source and destination sessions share: who a connection goes to,
//! how a session opens, and which server it reached.

use std::error::Error;
use std::time::Duration;
use std::{fmt, io};

use pgwire_replication::config::SslMode as WireMode;
use pgwire_replication::tls::rustls::maybe_upgrade_to_tls;
use pgwire_replication::{PgWireError, TlsConfig};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpStream, UnixStream};
use tokio_postgres::config::SslMode as ClientMode;
use tokio_postgres::{Client, Config, NoTls};

use crate::config::{PostgresConn, RootCert, SslMode, Tls};

/// Session settings pinned on both sides so the text form of values never
/// depends on the server's defaults.
pub const OPTIONS: &str = "-c DateStyle=ISO -c IntervalStyle=postgres -c TimeZone=UTC -c extra_float_digits=3 -c bytea_output=hex -c lc_monetary=C";

/// The session's name unless the URL names one.
pub const APPLICATION_NAME: &str = "slip-stream";

/// Why connecting gave up after `limit`.
pub fn no_answer(limit: Duration) -> String {
    if limit.subsec_nanos() == 0 {
        format!("no answer within {} s", limit.as_secs())
    } else {
        format!("no answer within {} ms", limit.as_millis())
    }
}

/// libpq's `sslmode` and `sslrootcert`, as the client takes them. A root
/// certificate file turns `require` into `verify-ca`, as in libpq.
pub fn tls_config(tls: &Tls) -> TlsConfig {
    let file = match &tls.root_cert {
        Some(RootCert::File(path)) => Some(path.clone()),
        Some(RootCert::System) | None => None,
    };
    match tls.mode {
        SslMode::Disable => TlsConfig::disabled(),
        SslMode::Prefer => TlsConfig {
            mode: WireMode::Prefer,
            ..Default::default()
        },
        SslMode::Require if tls.root_cert.is_none() => TlsConfig::require(),
        SslMode::Require | SslMode::VerifyCa => TlsConfig::verify_ca(file),
        SslMode::VerifyFull => TlsConfig::verify_full(file),
    }
}

/// Why a session did not open. Each holds the reason, which names no secret.
#[derive(Debug)]
pub enum SessionError {
    CannotConnect(String),
    LoginRejected(String),
}

/// Opens a session on the server `conn` names, with `options` as its
/// `options`. A host that starts with `/` is a socket folder, which never uses
/// TLS, as in libpq; TCP takes `conn`'s TLS rules. The session's connection
/// runs on a spawned task.
pub async fn open_session(conn: &PostgresConn, options: &str) -> Result<Client, SessionError> {
    let cannot_connect = SessionError::CannotConnect;
    let config = session_config(conn, options);
    if conn.host.starts_with('/') {
        let socket = format!("{}/.s.PGSQL.{}", conn.host, conn.port);
        let stream = UnixStream::connect(socket)
            .await
            .map_err(|error| cannot_connect(format!("io error: {error}")))?;
        return handshake(stream, &config).await;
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
    handshake(stream, &config).await
}

/// The settings for the session. The result holds the password: never
/// format it.
fn session_config(conn: &PostgresConn, options: &str) -> Config {
    let mut config = Config::new();
    config
        .user(&conn.user)
        .dbname(&conn.database)
        .options(options)
        .application_name(conn.application_name.as_deref().unwrap_or(APPLICATION_NAME))
        // TLS, if any, was negotiated on the stream
        .ssl_mode(ClientMode::Disable);
    if let Some(password) = &conn.password {
        config.password(password.expose());
    }
    config
}

/// Logs in over `stream` and spawns the connection's task.
async fn handshake<S>(stream: S, config: &Config) -> Result<Client, SessionError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (client, connection) = config
        .connect_raw(stream, NoTls)
        .await
        .map_err(|error| connect_error(&error))?;
    tokio::spawn(async move {
        // the session's end shows as an error on its next query
        let _ = connection.await;
    });
    Ok(client)
}

/// What an error from logging in means: SQLSTATE 28P01 or 28000 is a
/// rejected login, anything else a failure to connect.
fn connect_error(error: &tokio_postgres::Error) -> SessionError {
    if let Some(db) = error.as_db_error()
        && matches!(db.code().code(), "28P01" | "28000")
    {
        return SessionError::LoginRejected(db.message().to_string());
    }
    let io = error
        .source()
        .and_then(|source| source.downcast_ref::<io::Error>());
    SessionError::CannotConnect(match io {
        Some(io) => format!("io error: {io}"),
        None => reason(error),
    })
}

/// `text` as an SQL string literal that means `text` whether
/// `standard_conforming_strings` is on or off: `'…'` with each `'` doubled,
/// or, when `text` holds a backslash, `E'…'` with each `\` doubled too.
pub fn sql_literal(text: &str) -> String {
    let quoted = text.replace('\'', "''");
    if text.contains('\\') {
        format!("E'{}'", quoted.replace('\\', r"\\"))
    } else {
        format!("'{quoted}'")
    }
}

/// A server's own error with its SQLSTATE, else the client's text.
pub fn reason(error: &tokio_postgres::Error) -> String {
    match error.as_db_error() {
        Some(db) => format!(
            "server error: {} (SQLSTATE {})",
            db.message(),
            db.code().code()
        ),
        None => error.to_string(),
    }
}

/// Who and where a connection goes, as messages show it. Holds no secret.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Endpoint {
    pub user: String,
    pub host: String,
    pub port: u16,
    pub database: String,
}

impl From<&PostgresConn> for Endpoint {
    fn from(conn: &PostgresConn) -> Endpoint {
        Endpoint {
            user: conn.user.clone(),
            host: conn.host.clone(),
            port: conn.port,
            database: conn.database.clone(),
        }
    }
}

impl fmt::Display for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}@{}:{}/{}",
            self.user, self.host, self.port, self.database
        )
    }
}

/// The running server (its system identifier and postmaster start time), the
/// database, and the database's encoding (`server_encoding`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerInstance {
    pub system_id: String,
    pub started_at: String,
    pub database: String,
    pub encoding: String,
}
