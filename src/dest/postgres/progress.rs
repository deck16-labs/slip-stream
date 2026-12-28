//! `_slip_stream_progress`: the one row that says whose copy this is and
//! where it stands.

use std::time::SystemTime;

use super::PostgresDest;
use super::checks::{DestError, StartOver};
use super::sql::PROGRESS;
use crate::fill::{Opened, RowKey};
use crate::position::Position;

/// The format `_slip_stream_progress` is written in. Version 1 had no fill.
pub const VERSION: i32 = 2;

/// How far the copy has come.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    /// The table's rows are being copied, under the hidden name.
    Filling,
    /// The stream has yet to pass the fill's end, still under the hidden name.
    CatchingUp,
    /// The copy has its own name.
    Current,
}

impl Phase {
    /// The phase as the table holds it, which readers may query.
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
    pub rows_copied: u64,
    pub fill_after: Option<serde_json::Value>,
    pub fill_end: Option<Position>,
}

impl ProgressRow {
    /// The position the copy's changes start after: its own, or the slot's
    /// when it was made.
    pub fn resume(&self) -> Position {
        self.position.unwrap_or(self.slot_start)
    }

    /// Where the copy stands, for a table with these key columns.
    pub fn opened(&self, key: &[String], start_over: &StartOver) -> Result<Opened, DestError> {
        match self.phase {
            Phase::Filling => {
                let after = self
                    .fill_after
                    .as_ref()
                    .map(|after| {
                        // the value is the customer's, so it is not quoted
                        RowKey::from_json(after, key).ok_or_else(|| {
                            let names = key.join(", ");
                            unreadable(
                                format!("its fill_after does not match the table's key ({names})"),
                                start_over,
                            )
                        })
                    })
                    .transpose()?;
                Ok(Opened::Filling {
                    done: 0,
                    after,
                    rows_read: self.rows_copied,
                    table_rows: self.rows_copied,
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

impl PostgresDest {
    /// Reads the one progress row. Its version comes first, on its own: the
    /// other columns depend on it.
    pub(super) async fn read_progress(
        &self,
        start_over: &StartOver,
    ) -> Result<ProgressRow, DestError> {
        const DURING: &str = "while reading the copy's progress";
        let unreadable = |detail: String| unreadable(detail, start_over);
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
            VERSION => {}
            1 => {
                return Err(DestError::FromEarlierSlice {
                    start_over: Box::new(start_over.clone()),
                });
            }
            _ => {
                return Err(unreadable(format!(
                    "its version is {version}, not {VERSION}"
                )));
            }
        }

        let row = self
            .client
            .query_one(
                &format!(
                    "select source::text, source_timeline, slot_start::text, position::text, \
                     last_commit_at, phase, rows_copied, fill_after::text, fill_end::text \
                     from {table}"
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
        let rows_copied: i64 = row.get(6);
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
            rows_copied: u64::try_from(rows_copied)
                .map_err(|_| unreadable(format!("its rows_copied is {rows_copied}")))?,
            fill_after: row
                .get::<_, Option<&str>>(7)
                .map(|text| {
                    serde_json::from_str(text)
                        .map_err(|_| unreadable("its fill_after is not JSON".to_string()))
                })
                .transpose()?,
            fill_end: row
                .get::<_, Option<&str>>(8)
                .map(|text| position(text, "fill_end"))
                .transpose()?,
        })
    }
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

    #[test]
    fn the_row_says_where_the_copy_stands() {
        let start_over = StartOver {
            schema: "search".into(),
            copy: "orders".into(),
            hidden: "hidden".into(),
            slot: None,
        };
        let row = |phase, position: Option<u64>, after: Option<&str>, end: Option<u64>| {
            let row = ProgressRow {
                source: Vec::new(),
                timeline: 1,
                slot_start: Position(0x100),
                position: position.map(Position),
                committed_at: None,
                phase,
                rows_copied: 7,
                fill_after: after.map(|text| serde_json::from_str(text).unwrap()),
                fill_end: end.map(Position),
            };
            row.opened(&["id".to_string(), "code".to_string()], &start_over)
        };
        let filling = |after| Opened::Filling {
            done: 0,
            after,
            rows_read: 7,
            table_rows: 7,
        };
        assert_eq!(
            row(Phase::Filling, None, None, None).unwrap(),
            filling(None)
        );
        let key = RowKey(vec![KeyValue::Int(3), KeyValue::Text("x".into())]);
        assert_eq!(
            row(
                Phase::Filling,
                None,
                Some(r#"{"code": "x", "id": 3}"#),
                None
            )
            .unwrap(),
            filling(Some(key))
        );
        assert_eq!(
            row(Phase::CatchingUp, None, None, Some(0x200)).unwrap(),
            Opened::CatchingUp {
                fill_end: Position(0x200),
                position: None
            }
        );
        assert_eq!(
            row(Phase::Current, Some(0x300), None, Some(0x200)).unwrap(),
            Opened::Current {
                position: Some(Position(0x300))
            }
        );

        // a key value is the customer's data, so the message leaves it out
        let error = row(Phase::Filling, None, Some(r#"{"id": "s3cret"}"#), None).unwrap_err();
        assert!(
            error.to_string().starts_with(
                "search._slip_stream_progress does not hold the one row slip-stream wrote: its fill_after does not match the table's key (id, code).\n"
            ),
            "{error}"
        );
        assert!(!error.to_string().contains("s3cret"), "{error}");
        let error = row(Phase::CatchingUp, None, None, None).unwrap_err();
        assert!(
            error.to_string().starts_with(
                "search._slip_stream_progress does not hold the one row slip-stream wrote: it is catching up but has no fill_end.\n"
            ),
            "{error}"
        );
    }
}
