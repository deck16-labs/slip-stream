//! What the source and destination sessions share: who a connection goes to
//! and which server it reached.

use std::fmt;
use std::time::Duration;

use pgwire_replication::TlsConfig;
use pgwire_replication::config::SslMode as WireMode;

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
