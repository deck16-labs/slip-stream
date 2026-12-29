//! What slip-stream records beside the copies: `_slip_stream_progress`, the
//! one row that says whose copies these are and where they stand,
//! `_slip_stream_tables`, and `_slip_stream_models`.

use std::time::SystemTime;

use super::PostgresDest;
use super::checks::DestError;
use super::sql::{MODELS, PROGRESS, TABLES, TYPES};
use crate::dest::Found;
use crate::fill::{Opened, RowKey};
use crate::model::{Plan, RecordedModel, RecordedTable, columns_from_json, key_from_json};
use crate::pairing::PairingId;
use crate::position::Position;
use crate::source::StreamNames;

/// The format these tables are written in. Version 1 had no fill, version 2 one
/// table and no models, version 3 no types, and version 4 no state file beside it.
pub const VERSION: i32 = 5;

/// What reading them is for, in an error.
const DURING: &str = "while reading the copy's progress";

/// How far the copies have come, all together.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    /// The tables' rows are being copied, under the hidden names.
    Filling,
    /// The stream has yet to pass the fill's end, still under the hidden names.
    CatchingUp,
    /// The copies have their own names.
    Current,
}

/// The phase of a model until its table's turn to be filled comes. After that
/// its phase is `filling` while its table is, then `catching up`, and `current`
/// when all are.
pub const WAITING: &str = "waiting";

impl Phase {
    /// The phase as the tables hold it, which readers may query.
    pub fn as_str(self) -> &'static str {
        match self {
            Phase::Filling => "filling",
            Phase::CatchingUp => "catching up",
            Phase::Current => "current",
        }
    }

    pub fn parse(text: &str) -> Option<Phase> {
        [Phase::Filling, Phase::CatchingUp, Phase::Current]
            .into_iter()
            .find(|phase| phase.as_str() == text)
    }
}

/// Where the copies stand, as `_slip_stream_progress` has it.
pub(super) struct ProgressRow {
    pub position: Option<Position>,
    pub committed_at: Option<SystemTime>,
    pub phase: Phase,
    pub fill_end: Option<Position>,
}

/// What is recorded of a source table, and how far its fill has come.
pub(super) struct TableRow {
    pub recorded: RecordedTable,
    pub rows_read: u64,
    /// The key of the last row read.
    pub fill_after: Option<serde_json::Value>,
    pub filled: bool,
}

impl ProgressRow {
    /// Where the copies stand. `tables` has the plan's tables, in its order.
    pub fn opened(&self, tables: &[TableRow], schema: &str) -> Result<Opened, DestError> {
        match self.phase {
            Phase::Filling => {
                let done = tables.iter().take_while(|table| table.filled).count();
                // None once every table is filled and the end is not recorded
                let next = tables.get(done);
                let after = next
                    .and_then(|table| table.fill_after.as_ref().map(|after| (table, after)))
                    .map(|(table, after)| {
                        let RecordedTable { table, key, .. } = &table.recorded;
                        // the value is the customer's, so it is not quoted
                        RowKey::from_json(after, key).ok_or_else(|| {
                            let names = key.join(", ");
                            tables_unreadable(
                                format!(
                                    "the fill_after of {table} does not match its key ({names})"
                                ),
                                schema,
                            )
                        })
                    })
                    .transpose()?;
                Ok(Opened::Filling {
                    done,
                    after,
                    rows_read: tables.iter().map(|table| table.rows_read).sum(),
                    table_rows: next.map_or(0, |table| table.rows_read),
                })
            }
            Phase::CatchingUp => {
                let fill_end = self.fill_end.ok_or_else(|| {
                    let detail = "it is catching up but has no fill_end".to_string();
                    unreadable(detail, schema)
                })?;
                Ok(Opened::CatchingUp {
                    fill_end,
                    position: self.position,
                })
            }
            Phase::Current => Ok(Opened::Current {
                position: self.position,
            }),
        }
    }
}

fn unreadable(detail: String, schema: &str) -> DestError {
    DestError::ProgressUnreadable {
        schema: schema.to_string(),
        detail,
    }
}

fn tables_unreadable(detail: String, schema: &str) -> DestError {
    DestError::TablesUnreadable {
        schema: schema.to_string(),
        detail,
    }
}

impl PostgresDest {
    /// Whose copies these are, and whether this version wrote the tables (D19). Reads a
    /// progress table of any format, because the names decide what may be told of the
    /// rest: an error is that they cannot be read.
    pub(super) async fn whose(&self) -> Result<Found<DestError>, DestError> {
        let unreadable = |detail: String| unreadable(detail, &self.schema);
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
            [] => return Err(unreadable("the table is empty".to_string())),
            [row] => serde_json::from_str(row.get(0)).unwrap_or_default(),
            many => return Err(unreadable(format!("it holds {} rows", many.len()))),
        };
        let names = row["source"]
            .as_object()
            .ok_or_else(|| unreadable("its source is not a JSON object".to_string()))?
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
                .ok_or_else(|| unreadable("its pairing_id is not one".to_string())),
            Some(version @ 1..VERSION) => Err(DestError::FromEarlierSlice {
                schema: self.schema.clone(),
                version,
            }),
            _ => Err(unreadable(format!(
                "its version is {version}, not {VERSION}"
            ))),
        };
        Ok(Found {
            names: StreamNames(names),
            pairing,
        })
    }

    /// Reads where the copies stand from the one row, which is of this version.
    pub(super) async fn read_progress(&self) -> Result<ProgressRow, DestError> {
        let unreadable = |detail: String| unreadable(detail, &self.schema);
        let row = self
            .client
            .query_one(
                &format!(
                    "select position, last_commit_at, phase, fill_end from {}",
                    self.qualified(PROGRESS)
                ),
                &[],
            )
            .await
            .map_err(|error| self.failed(DURING, &error))?;
        let position = |text: Option<&str>, what: &str| {
            let read = |text| {
                Position::from_hex(text)
                    .ok_or_else(|| unreadable(format!("its {what} {text:?} is not a position")))
            };
            text.map(read).transpose()
        };
        let phase: &str = row.get(2);
        Ok(ProgressRow {
            position: position(row.get(0), "position")?,
            committed_at: row.get(1),
            phase: Phase::parse(phase)
                .ok_or_else(|| unreadable(format!("its phase is {phase:?}, which is not one")))?,
            fill_end: position(row.get(3), "fill_end")?,
        })
    }

    /// The models the copies were made from. Their phases are for readers: the
    /// other tables say where the copies stand.
    pub(super) async fn read_models(&self) -> Result<Vec<RecordedModel>, DestError> {
        let rows = self
            .client
            .query(
                &format!(
                    "select model, source_table, sql from {} order by model collate \"C\"",
                    self.qualified(MODELS)
                ),
                &[],
            )
            .await
            .map_err(|error| self.failed(DURING, &error))?;
        Ok(rows
            .iter()
            .map(|row| RecordedModel {
                name: row.get(0),
                table: row.get(1),
                sql: row.get(2),
            })
            .collect())
    }

    /// The types slip-stream made: each one's name and its definition, in the order
    /// they were made in.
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

    /// What is recorded of each of the plan's tables, in its order. Its models
    /// are the recorded ones, so each table has a row.
    pub(super) async fn read_tables(&self, plan: &Plan) -> Result<Vec<TableRow>, DestError> {
        let rows = self
            .client
            .query(
                &format!(
                    "select source_table, table_id, key::text, columns::text, rows_read, \
                     fill_after::text, filled from {}",
                    self.qualified(TABLES)
                ),
                &[],
            )
            .await
            .map_err(|error| self.failed(DURING, &error))?;
        plan.tables
            .iter()
            .map(|shape| {
                let table = shape.table.recorded();
                let unreadable = |detail| tables_unreadable(detail, &self.schema);
                let mut rows = rows.iter();
                let row = rows
                    .find(|row| row.get::<_, &str>(0) == table)
                    .ok_or_else(|| unreadable(format!("it has no row for {table}")))?;
                table_row(row)
                    .map_err(|what| unreadable(format!("the {what} of {table} cannot be read")))
            })
            .collect()
    }
}

/// Reads a row that `read_tables` selected. The error is the column that does
/// not hold what slip-stream writes.
fn table_row(row: &tokio_postgres::Row) -> Result<TableRow, &'static str> {
    let json = |text: &str| serde_json::from_str::<serde_json::Value>(text).ok();
    let key = json(row.get(2)).as_ref().and_then(key_from_json);
    let columns = json(row.get(3)).as_ref().and_then(columns_from_json);
    let after: Option<&str> = row.get(5);
    Ok(TableRow {
        recorded: RecordedTable {
            table: row.get(0),
            id: row.get(1),
            key: key.ok_or("key")?,
            columns: columns.ok_or("columns")?,
        },
        rows_read: u64::try_from(row.get::<_, i64>(4)).map_err(|_| "rows_read")?,
        fill_after: after
            .map(|text| json(text).ok_or("fill_after"))
            .transpose()?,
        filled: row.get(6),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fill::KeyValue;
    use crate::start_over::StartsOver;

    #[test]
    fn phases_are_stored_as_the_guide_names_them() {
        for (phase, text) in [
            (Phase::Filling, "filling"),
            (Phase::CatchingUp, "catching up"),
            (Phase::Current, "current"),
        ] {
            assert_eq!(phase.as_str(), text);
            assert_eq!(Phase::parse(text), Some(phase));
        }
        assert_eq!(Phase::parse("Current"), None);
    }

    fn progress(phase: Phase, position: Option<u64>, end: Option<u64>) -> ProgressRow {
        ProgressRow {
            position: position.map(Position),
            committed_at: None,
            phase,
            fill_end: end.map(Position),
        }
    }

    /// A table whose key is `id` and `code`.
    fn table(name: &str, rows_read: u64, after: Option<&str>, filled: bool) -> TableRow {
        TableRow {
            recorded: RecordedTable {
                table: name.into(),
                id: 1,
                key: vec!["id".into(), "code".into()],
                columns: Vec::new(),
            },
            rows_read,
            fill_after: after.map(|text| serde_json::from_str(text).unwrap()),
            filled,
        }
    }

    #[test]
    fn the_tables_say_where_the_fill_stands() {
        let opened = |tables: &[TableRow]| {
            progress(Phase::Filling, None, None)
                .opened(tables, "search")
                .unwrap()
        };
        let filling = |done, after, rows_read, table_rows| Opened::Filling {
            done,
            after,
            rows_read,
            table_rows,
        };
        let last = Some(r#"{"code": "x", "id": 3}"#);
        let key = RowKey(vec![KeyValue::Int(3), KeyValue::Text("x".into())]);
        let empty = |name| table(name, 0, None, false);
        assert_eq!(opened(&[empty("a"), empty("b")]), filling(0, None, 0, 0));
        assert_eq!(
            opened(&[table("a", 7, last, false), empty("b")]),
            filling(0, Some(key.clone()), 7, 7)
        );
        // between two tables, the first one's last key is of no use
        assert_eq!(
            opened(&[table("a", 7, last, true), empty("b")]),
            filling(1, None, 7, 0)
        );
        assert_eq!(
            opened(&[table("a", 7, last, true), table("b", 5, last, false)]),
            filling(1, Some(key), 12, 5)
        );
        // after the last one, before the fill's end is recorded
        assert_eq!(
            opened(&[table("a", 7, last, true), table("b", 5, last, true)]),
            filling(2, None, 12, 0)
        );
    }

    #[test]
    fn the_row_says_where_the_copies_stand_after_the_fill() {
        let tables = [table("a", 7, None, true)];
        let opened = |row: ProgressRow| row.opened(&tables, "search");
        assert_eq!(
            opened(progress(Phase::CatchingUp, None, Some(0x200))).unwrap(),
            Opened::CatchingUp {
                fill_end: Position(0x200),
                position: None
            }
        );
        assert_eq!(
            opened(progress(Phase::Current, Some(0x300), Some(0x200))).unwrap(),
            Opened::Current {
                position: Some(Position(0x300))
            }
        );
        let error = opened(progress(Phase::CatchingUp, None, None)).unwrap_err();
        assert_eq!(
            error.to_string(),
            "search._slip_stream_progress does not hold the one row slip-stream wrote: it is catching up but has no fill_end."
        );
        assert!(error.starts_over());
    }

    /// A key value is the customer's data, so the message leaves it out.
    #[test]
    fn a_last_key_that_does_not_fit_is_told_without_its_value() {
        let tables = [table("public.a", 7, Some(r#"{"id": "s3cret"}"#), false)];
        let error = progress(Phase::Filling, None, None)
            .opened(&tables, "search")
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "search._slip_stream_tables does not hold the rows slip-stream wrote: the fill_after of public.a does not match its key (id, code)."
        );
        assert!(error.starts_over());
        assert!(!error.to_string().contains("s3cret"), "{error}");
    }
}
