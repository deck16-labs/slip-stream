//! What slip-stream records beside the copies: `_slip_stream_progress`, the one row
//! that says whose copies these are and how far they are, `_slip_stream_copies`, and
//! `_slip_stream_types`.

use std::time::SystemTime;

use tokio_postgres::Client;

use super::PostgresDest;
use super::checks::DestError;
use super::sql::{COPIES, EARLIER_MODELS, PROGRESS, TYPES};
use crate::config::TableName;
use crate::config::names::quote_ident;
use crate::dest::Found;
use crate::pairing::PairingId;
use crate::pg::reason;
use crate::position::Position;
use crate::source::StreamNames;

/// The format these tables are written in. Version 1 had no fill, version 2 one
/// table and no models, version 3 no types, and version 4 no state file beside it.
pub const VERSION: i32 = 5;

/// What reading them is for, in an error.
const DURING: &str = "while reading the copy's progress";

/// How far the copies are, as `_slip_stream_progress` has it.
pub(super) struct ProgressRow {
    pub position: Option<Position>,
    pub committed_at: Option<SystemTime>,
    /// Whether the copies have their own names.
    pub live: bool,
    /// The last flush of the fill, 0 before the first.
    pub fill_flush: u64,
}

/// What the steps to start over drop, besides slip-stream's own tables.
#[derive(Default)]
pub(super) struct Held {
    /// The names of the copies the schema holds.
    pub copies: Vec<String>,
    /// The types slip-stream made there.
    pub types: Vec<String>,
}

/// Reads what the schema holds from the tables of `found`, which it has. One that cannot
/// be read costs only the steps, so it is a warning: `look` and `check` report what is
/// wrong with the rest.
pub(super) async fn held(client: &Client, schema: &str, found: &[String]) -> Held {
    let has = |table: &str| found.iter().any(|found| found == table);
    let names = async |column: &str, table: &str| -> Vec<String> {
        let from = format!("{}.{}", quote_ident(schema), quote_ident(table));
        let sql = format!(
            "select name from (select ({column})::text as name from {from}) held \
             where name is not null order by name collate \"C\""
        );
        match client.query(&sql, &[]).await {
            Ok(rows) => rows.iter().map(|row| row.get(0)).collect(),
            Err(error) => {
                eprintln!("warning: {}", unread_line(schema, table, &reason(&error)));
                Vec::new()
            }
        }
    };
    let mut held = Held::default();
    if has(COPIES) {
        held.copies = names("copy", COPIES).await;
    } else if has(EARLIER_MODELS) {
        // In versions 3 and 4, a copy for each model, with its name.
        held.copies = names("model", EARLIER_MODELS).await;
    } else if has(PROGRESS) {
        // Versions 1 and 2 had one copy, named after its table.
        let tables = names("source ->> 'table'", PROGRESS).await;
        let tables = tables.iter().filter_map(|table| TableName::parse(table));
        held.copies = tables.map(|table| table.name).collect();
    }
    if has(TYPES) {
        held.types = names("type_name", TYPES).await;
    }
    held
}

/// `reason` is the server's: that a table or a column cannot be read. It quotes no value.
fn unread_line(schema: &str, table: &str, reason: &str) -> String {
    format!(
        "cannot read {schema}.{table}: {reason}. If steps to start over follow, they may leave out some of what to drop in schema {schema}"
    )
}

impl PostgresDest {
    fn unreadable(&self, detail: String) -> DestError {
        DestError::ProgressUnreadable {
            schema: self.schema.clone(),
            detail,
        }
    }

    /// Whose copies these are, and whether this version wrote the tables (D19). Reads a
    /// progress table of any format, because the names decide what may be told of the
    /// rest: an error is that they cannot be read.
    pub(super) async fn whose(&self) -> Result<Found<DestError>, DestError> {
        let rows = self
            .client
            .query(
                &format!(
                    "select to_jsonb(progress)::text from {} progress",
                    self.qualified(PROGRESS)
                ),
                &[],
            )
            .await
            .map_err(|error| self.failed(DURING, &error))?;
        let row: serde_json::Value = match rows.as_slice() {
            [] => return Err(self.unreadable("the table is empty".to_string())),
            [row] => serde_json::from_str(row.get(0)).unwrap_or_default(),
            many => return Err(self.unreadable(format!("it holds {} rows", many.len()))),
        };
        let names = row["source"]
            .as_object()
            .ok_or_else(|| self.unreadable("its source is not a JSON object".to_string()))?
            .iter()
            .map(|(name, value)| {
                let value = value.as_str().map(str::to_string).unwrap_or_default();
                (name.clone(), value)
            })
            .collect();
        let version = &row["version"];
        let pairing = match version.as_i64().and_then(|v| i32::try_from(v).ok()) {
            Some(VERSION) => row["pairing_id"]
                .as_str()
                .and_then(PairingId::from_hex)
                .ok_or_else(|| self.unreadable("its pairing_id is not one".to_string())),
            Some(version @ 1..VERSION) => Err(DestError::FromEarlierSlice {
                schema: self.schema.clone(),
                version,
            }),
            _ => Err(self.unreadable(format!("its version is {version}, not {VERSION}"))),
        };
        Ok(Found {
            names: StreamNames(names),
            pairing,
        })
    }

    /// Reads how far the copies are from the one row, which is of this version.
    pub(super) async fn read_progress(&self) -> Result<ProgressRow, DestError> {
        let row = self
            .client
            .query_one(
                &format!(
                    "select position, last_commit_at, live, fill_flush from {}",
                    self.qualified(PROGRESS)
                ),
                &[],
            )
            .await
            .map_err(|error| self.failed(DURING, &error))?;
        let position: Option<&str> = row.get(0);
        let position = position.map(|text| {
            Position::from_hex(text)
                .ok_or_else(|| self.unreadable(format!("its position {text:?} is not a position")))
        });
        let flush: i64 = row.get(3);
        Ok(ProgressRow {
            position: position.transpose()?,
            committed_at: row.get(1),
            live: row.get(2),
            fill_flush: u64::try_from(flush)
                .map_err(|_| self.unreadable(format!("its fill_flush is {flush}")))?,
        })
    }

    /// The types slip-stream made: each one's name and its definition, in the order
    /// of their names.
    pub(super) async fn read_types(&self) -> Result<Vec<(String, serde_json::Value)>, DestError> {
        let rows = self
            .client
            .query(
                &format!(
                    "select type_name, definition::text from {} order by type_name collate \"C\"",
                    self.qualified(TYPES)
                ),
                &[],
            )
            .await
            .map_err(|error| self.failed(DURING, &error))?;
        Ok(rows
            .iter()
            .map(|row| {
                let definition = serde_json::from_str(row.get(1)).unwrap_or_default();
                (row.get(0), definition)
            })
            .collect())
    }
}
