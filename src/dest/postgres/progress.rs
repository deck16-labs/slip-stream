//! What slip-stream records beside the copies: `_slip_stream_progress`, the
//! one row that says whose copies these are and where they stand,
//! `_slip_stream_tables`, and `_slip_stream_models`.

use std::time::SystemTime;

use super::PostgresDest;
use super::checks::{DestError, StartOver};
use super::sql::{MODELS, PROGRESS, TABLES};
use crate::config::TableName;
use crate::fill::{Opened, RowKey};
use crate::model::{Plan, RecordedColumn, RecordedModel, RecordedTable};
use crate::position::Position;

/// The format these tables are written in. Version 1 had no fill, and version 2
/// one table and no models.
pub const VERSION: i32 = 3;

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

pub(super) struct ProgressRow {
    pub source: Vec<(String, String)>,
    pub timeline: u32,
    pub slot_start: Position,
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
    /// The position the copies' changes start after: their own, or the slot's
    /// when they were made.
    pub fn resume(&self) -> Position {
        self.position.unwrap_or(self.slot_start)
    }

    /// Where the copies stand. `tables` has the plan's tables, in its order.
    pub fn opened(&self, tables: &[TableRow], start_over: &StartOver) -> Result<Opened, DestError> {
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
                                start_over,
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
                    unreadable(detail, start_over)
                })?;
                Ok(Opened::CatchingUp {
                    fill_end,
                    position: self.position,
                })
            }
            Phase::Current => Ok(Opened::Current {
                position: Some(self.resume()),
            }),
        }
    }
}

fn unreadable(detail: String, start_over: &StartOver) -> DestError {
    DestError::ProgressUnreadable {
        detail,
        start_over: Box::new(start_over.clone()),
    }
}

fn tables_unreadable(detail: String, start_over: &StartOver) -> DestError {
    DestError::TablesUnreadable {
        detail,
        start_over: Box::new(start_over.clone()),
    }
}

/// A table's columns as `_slip_stream_tables` holds them:
/// `[{"name": "id", "type": "bigint", "id": 1}]`.
pub(super) fn columns_to_json(columns: &[RecordedColumn]) -> serde_json::Value {
    let columns = columns.iter().map(|column| {
        serde_json::json!({
            "name": column.name,
            "type": column.source_type,
            "id": column.id,
        })
    });
    columns.collect()
}

/// Reads `columns_to_json`'s form.
fn columns_from_json(value: &serde_json::Value) -> Option<Vec<RecordedColumn>> {
    let column = |value: &serde_json::Value| {
        Some(RecordedColumn {
            name: value.get("name")?.as_str()?.to_string(),
            source_type: value.get("type")?.as_str()?.to_string(),
            id: value.get("id")?.as_i64()?,
        })
    };
    value.as_array()?.iter().map(column).collect()
}

/// A table's key as `_slip_stream_tables` holds it: `["id"]`.
fn key_from_json(value: &serde_json::Value) -> Option<Vec<String>> {
    let name = |value: &serde_json::Value| Some(value.as_str()?.to_string());
    value.as_array()?.iter().map(name).collect()
}

impl PostgresDest {
    /// D19: this version wrote the tables. It comes first, on its own: the
    /// other columns, and which tables there are, depend on it.
    pub(super) async fn check_format(&self) -> Result<(), DestError> {
        let start_over = self.steps(self.models.clone());
        let unreadable = |detail: String| unreadable(detail, &start_over);
        let table = self.qualified(PROGRESS);
        let rows = self
            .client
            .query(&format!("select version from {table}"), &[])
            .await
            .map_err(|error| self.failed(DURING, &error))?;
        let version: i32 = match rows.as_slice() {
            [] => return Err(unreadable("the table is empty".to_string())),
            [row] => row.get(0),
            many => return Err(unreadable(format!("it holds {} rows", many.len()))),
        };
        match version {
            VERSION => Ok(()),
            1 | 2 => {
                let source: Option<String> = self
                    .client
                    .query_one(&format!("select source ->> 'table' from {table}"), &[])
                    .await
                    .map_err(|error| self.failed(DURING, &error))?
                    .get(0);
                // it had one copy, named after its table
                let copy = source.and_then(|table| TableName::parse(&table));
                Err(DestError::FromEarlierSlice {
                    version,
                    start_over: Box::new(match copy {
                        Some(table) => self.steps(vec![table.name]),
                        None => start_over.clone(),
                    }),
                })
            }
            _ => Err(unreadable(format!(
                "its version is {version}, not {VERSION}"
            ))),
        }
    }

    /// Reads the one progress row, which `check_format` found.
    pub(super) async fn read_progress(
        &self,
        start_over: &StartOver,
    ) -> Result<ProgressRow, DestError> {
        let unreadable = |detail: String| unreadable(detail, start_over);
        let row = self
            .client
            .query_one(
                &format!(
                    "select source::text, source_timeline, slot_start::text, position::text, \
                     last_commit_at, phase, fill_end::text from {}",
                    self.qualified(PROGRESS)
                ),
                &[],
            )
            .await
            .map_err(|error| self.failed(DURING, &error))?;
        let position = |text: &str, what: &str| {
            text.parse::<Position>()
                .map_err(|_| unreadable(format!("its {what} {text:?} is not a position")))
        };
        let source: serde_json::Value = serde_json::from_str(row.get::<_, &str>(0))
            .map_err(|_| unreadable("its source is not JSON".to_string()))?;
        let source = source
            .as_object()
            .ok_or_else(|| unreadable("its source is not a JSON object".to_string()))?
            .iter()
            .map(|(name, value)| {
                let value = value.as_str().map(str::to_string).unwrap_or_default();
                (name.clone(), value)
            })
            .collect();
        let timeline: i64 = row.get(1);
        let phase: &str = row.get(5);
        Ok(ProgressRow {
            source,
            timeline: u32::try_from(timeline)
                .map_err(|_| unreadable(format!("its timeline {timeline} is out of range")))?,
            slot_start: position(row.get(2), "slot_start")?,
            position: row
                .get::<_, Option<&str>>(3)
                .map(|text| position(text, "position"))
                .transpose()?,
            committed_at: row.get(4),
            phase: Phase::parse(phase)
                .ok_or_else(|| unreadable(format!("its phase is {phase:?}, which is not one")))?,
            fill_end: row
                .get::<_, Option<&str>>(6)
                .map(|text| position(text, "fill_end"))
                .transpose()?,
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

    /// What is recorded of each of the plan's tables, in its order. Its models
    /// are the recorded ones, so each table has a row.
    pub(super) async fn read_tables(
        &self,
        plan: &Plan,
        start_over: &StartOver,
    ) -> Result<Vec<TableRow>, DestError> {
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
                let table = shape.table.to_string();
                let unreadable = |detail| tables_unreadable(detail, start_over);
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

/// The name `other_name` found missing, as the messages word it.
const NO_VALUE: &str = "(none)";

/// The first name the copy and the source disagree on: the name, the copy's
/// value, and the source's.
pub(super) fn other_name(
    stored: &[(String, String)],
    source: &[(&'static str, String)],
) -> Option<(String, String, String)> {
    let in_stored = |name: &str| stored.iter().find(|(n, _)| n == name).map(|(_, v)| v);
    let in_source = |name: &str| source.iter().find(|(n, _)| *n == name).map(|(_, v)| v);
    let mut names = source
        .iter()
        .map(|(n, _)| *n)
        .chain(stored.iter().map(|(n, _)| n.as_str()));
    names.find_map(|name| {
        let (copy_value, source_value) = (in_stored(name), in_source(name));
        (copy_value != source_value).then(|| {
            let value = |v: Option<&String>| v.map_or(NO_VALUE, String::as_str).to_string();
            (name.to_string(), value(copy_value), value(source_value))
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fill::KeyValue;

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

    fn start_over() -> StartOver {
        StartOver {
            schema: "search".into(),
            models: vec!["orders".into()],
            slot: None,
        }
    }

    fn progress(phase: Phase, position: Option<u64>, end: Option<u64>) -> ProgressRow {
        ProgressRow {
            source: Vec::new(),
            timeline: 1,
            slot_start: Position(0x100),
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
                .opened(tables, &start_over())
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
        let opened = |row: ProgressRow| row.opened(&tables, &start_over());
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
        assert!(
            error.to_string().starts_with(
                "search._slip_stream_progress does not hold the one row slip-stream wrote: it is catching up but has no fill_end.\n"
            ),
            "{error}"
        );
    }

    /// A key value is the customer's data, so the message leaves it out.
    #[test]
    fn a_last_key_that_does_not_fit_is_told_without_its_value() {
        let tables = [table("public.a", 7, Some(r#"{"id": "s3cret"}"#), false)];
        let error = progress(Phase::Filling, None, None)
            .opened(&tables, &start_over())
            .unwrap_err();
        assert!(
            error.to_string().starts_with(
                "search._slip_stream_tables does not hold the rows slip-stream wrote: the fill_after of public.a does not match its key (id, code).\n"
            ),
            "{error}"
        );
        assert!(!error.to_string().contains("s3cret"), "{error}");
    }

    #[test]
    fn columns_are_recorded_with_their_types_and_ids() {
        let columns = [
            RecordedColumn {
                name: "id".into(),
                source_type: "bigint".into(),
                id: 1,
            },
            RecordedColumn {
                name: "Mixed \"Case\"".into(),
                source_type: "character varying(10)".into(),
                id: 7,
            },
        ];
        let json = columns_to_json(&columns);
        assert_eq!(
            json,
            serde_json::json!([
                {"name": "id", "type": "bigint", "id": 1},
                {"name": "Mixed \"Case\"", "type": "character varying(10)", "id": 7},
            ])
        );
        assert_eq!(columns_from_json(&json).unwrap(), columns);
        let without = serde_json::json!([{"name": "id", "type": "bigint"}]);
        assert_eq!(columns_from_json(&without), None);
        assert_eq!(columns_from_json(&serde_json::json!({})), None);
    }
}
