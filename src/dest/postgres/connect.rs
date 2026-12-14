//! The destination connection: a session as `pg::open_session` opens one,
//! with the destination's own pinned settings.

use tokio_postgres::Client;

use super::checks::DestError;
use crate::config::PostgresConn;
use crate::pg::{Endpoint, OPTIONS, SessionError, open_session};

/// What the destination's session adds to the settings both sides pin: a long
/// apply is never cut short. Settings newer than Postgres 13 are set after
/// the version check instead, since a server refuses a login that names a
/// setting it does not have.
const DEST_OPTIONS: &str =
    "-c statement_timeout=0 -c lock_timeout=0 -c idle_in_transaction_session_timeout=0";

/// Opens a session on the destination `conn` names, at `at`.
pub async fn open_client(conn: &PostgresConn, at: &Endpoint) -> Result<Client, DestError> {
    let at = || Box::new(at.clone());
    open_session(conn, &format!("{OPTIONS} {DEST_OPTIONS}"))
        .await
        .map_err(|error| match error {
            SessionError::CannotConnect(reason) => DestError::CannotConnect { at: at(), reason },
            SessionError::LoginRejected(reason) => DestError::LoginRejected { at: at(), reason },
        })
}
