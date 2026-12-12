//! What the source and destination sessions share: who a connection goes to
//! and which server it reached.

use std::fmt;

use crate::config::PostgresConn;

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
