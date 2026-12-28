//! The reader: the source's second session, which reads each table in key
//! order for the fill, says where the fill ends, and reads the catalog while
//! the stream runs. Error text never holds a value read from a table, a key's
//! included, because values are customer data.

use std::future::Future;
use std::time::Duration;

use tokio::time::Instant;
use tokio_postgres::{Client, SimpleQueryMessage};

use super::checks::{CheckError, SLOT, sql_literal};
use super::error::StreamError;
use super::mapper::{Unchecked, typed};
use super::slot::SlotState;
use crate::change::{ChangeBatch, ChangeBatchBuilder, ColumnSpec, Op, ValueRef};
use crate::config::names::quote_ident;
use crate::config::{PostgresConn, TableName};
use crate::fill::{KeyValue, RowKey};
use crate::pg::{Endpoint, OPTIONS, SessionError, no_answer, open_session, reason};
use crate::position::Position;
use crate::source::TableShape;

/// What the reader's session adds to the settings both sides pin. With row
/// security off, a policy that would hide rows makes a read fail instead,
/// so a fill is never quietly short. The reader sits idle between reads.
pub const READER_OPTIONS: &str = "-c row_security=off -c idle_session_timeout=0";

/// How long a read waits after each time a standby's replay cancels it.
/// With the first try, a read is tried five times in all.
pub const CONFLICT_WAITS: [Duration; 4] = [
    Duration::from_secs(1),
    Duration::from_secs(2),
    Duration::from_secs(4),
    Duration::from_secs(8),
];

/// How long the session may take to answer about a table's columns before a new
/// one is asked instead, and how long that one may take, its login included.
/// The session may have sat idle for days by then, and a firewall that forgot
/// it lets no answer through.
const ANSWER_LIMIT: Duration = Duration::from_secs(5);
const REOPEN_LIMIT: Duration = Duration::from_secs(30);

/// How long a transaction that was streamed may take to become visible, and how
/// often that is looked at.
const VISIBLE_LIMIT: Duration = Duration::from_secs(30);
const VISIBLE_POLL: Duration = Duration::from_millis(20);

/// Whether an error is a standby cancelling a read because it held up WAL
/// replay: SQLSTATE 40001 or 40P01 with "conflict with recovery" in the
/// message.
pub fn is_recovery_conflict(code: &str, message: &str) -> bool {
    matches!(code, "40001" | "40P01") && message.contains("conflict with recovery")
}

/// Why `retry_conflicts` gave up.
#[derive(Debug, PartialEq, Eq)]
pub enum Retried<E> {
    /// The read failed another way.
    Failed(E),
    /// The read was cancelled by recovery this many times in a row.
    Conflicts(usize),
}

/// Calls `read` until it succeeds, fails another way, or has been cancelled
/// `waits.len() + 1` times; waits `waits[i]` after the (i+1)th cancellation.
pub async fn retry_conflicts<T, E, Fut>(
    waits: &[Duration],
    is_conflict: impl Fn(&E) -> bool,
    mut read: impl FnMut() -> Fut,
) -> Result<T, Retried<E>>
where
    Fut: Future<Output = Result<T, E>>,
{
    let mut cancelled = 0;
    loop {
        match read().await {
            Ok(value) => return Ok(value),
            Err(error) if is_conflict(&error) => {
                let Some(wait) = waits.get(cancelled) else {
                    return Err(Retried::Conflicts(cancelled + 1));
                };
                cancelled += 1;
                tokio::time::sleep(*wait).await;
            }
            Err(error) => return Err(Retried::Failed(error)),
        }
    }
}

/// Where the fill ends: the replay position on a standby, else where the next
/// WAL record would start. Then the sizes of a WAL page and of a segment.
const FILL_END_SQL: &str = "select (case when pg_catalog.pg_is_in_recovery() \
     then pg_catalog.pg_last_wal_replay_lsn() \
     else pg_catalog.pg_current_wal_insert_lsn() end)::text, \
     (select setting from pg_catalog.pg_settings where name = 'wal_block_size'), \
     (select setting from pg_catalog.pg_settings where name = 'wal_segment_size')";

/// Where the last WAL record ends, from `insert`, where the next one would
/// start. They differ only at a page boundary, where the insert position is
/// already past the new page's header. The stream reports the record's end, so
/// on a source nobody writes to it would never reach the insert position.
fn last_record_end(insert: Position, page_size: u64, segment_size: u64) -> Position {
    let page = insert.0 - insert.0 % page_size;
    // a segment's first page has a longer header
    let header = if page.is_multiple_of(segment_size) {
        40
    } else {
        24
    };
    if insert.0 - page == header {
        Position(page)
    } else {
        insert
    }
}

/// The slot's WAL and its limits on a server of `version_num`: its status,
/// its room, the WAL it holds (from the replay position on a standby), why
/// it was invalidated, `max_slot_wal_keep_size` in MB, and the idle-slot
/// timeout when set. `$1` is the slot's name.
fn slot_state_sql(version_num: u32) -> String {
    // `conflicting` exists from 16; 17 adds `invalidation_reason`. On 16
    // `conflicting` is true for every invalidated slot, but only one that
    // lost its WAL has no `restart_lsn`.
    let reason = match version_num {
        170000.. => "s.invalidation_reason",
        160000.. => "case when s.conflicting and s.restart_lsn is not null then 'rows_removed' end",
        _ => "null::text",
    };
    let idle = match version_num {
        180000.. => "nullif(pg_catalog.current_setting('idle_replication_slot_timeout'), '0')",
        _ => "null::text",
    };
    format!(
        "select s.wal_status, s.safe_wal_size, \
         pg_catalog.pg_wal_lsn_diff(case when pg_catalog.pg_is_in_recovery() \
         then pg_catalog.pg_last_wal_replay_lsn() else pg_catalog.pg_current_wal_lsn() end, \
         s.restart_lsn)::bigint, \
         {reason}, \
         (select setting::bigint from pg_catalog.pg_settings where name = 'max_slot_wal_keep_size'), \
         {idle} \
         from pg_catalog.pg_replication_slots s where s.slot_name = $1"
    )
}

/// The next read of `table`: at most `limit` rows after `after` in key
/// order, or from the start. `columns` are in table order and `key` holds
/// column indices in key order. `ONLY` leaves out the rows of tables that
/// inherit from it, which a publication of the table would include.
pub fn keyset_sql(
    table: &TableName,
    columns: &[ColumnSpec],
    key: &[usize],
    after: Option<&RowKey>,
    limit: usize,
) -> String {
    let names: Vec<String> = columns
        .iter()
        .map(|column| quote_ident(&column.name))
        .collect();
    let keys: Vec<&str> = key.iter().map(|&i| names[i].as_str()).collect();
    let mut sql = format!("SELECT {} FROM ONLY {}", names.join(", "), table.sql());
    if let Some(after) = after {
        let values: Vec<String> = after.0.iter().map(literal).collect();
        let condition = match (&keys[..], &values[..]) {
            ([key], [value]) => format!(" WHERE {key} > {value}"),
            _ => format!(" WHERE ({}) > ({})", keys.join(", "), values.join(", ")),
        };
        sql.push_str(&condition);
    }
    sql.push_str(&format!(" ORDER BY {} LIMIT {limit}", keys.join(", ")));
    sql
}

/// A key value as a quoted literal, which Postgres resolves to the type of
/// the column it is compared with: a number compares as a number, never as
/// text.
fn literal(value: &KeyValue) -> String {
    match value {
        KeyValue::Int(n) => format!("'{n}'"),
        KeyValue::Bool(b) => format!("'{b}'"),
        KeyValue::Text(text) => sql_literal(text),
    }
}

/// One value per column of `shape`, each in its column's kind, from the
/// row's text forms (`None` for NULL). The error is the reason for
/// `StreamError::Read`, and names the column without its value.
fn row_values<'a>(
    shape: &TableShape,
    texts: &[Option<&'a str>],
) -> Result<Vec<ValueRef<'a>>, String> {
    shape
        .columns
        .iter()
        .zip(texts)
        .map(|(column, text)| match text {
            None => Ok(ValueRef::Null),
            Some(text) => typed(text, column.kind)
                .map_err(|what| format!("the value of column {} is not {what}", column.name)),
        })
        .collect()
}

/// The source's second session, which reads the tables while the
/// replication session holds the slot.
pub struct Reader {
    client: Client,
    /// To open the session again. It holds the password.
    conn: PostgresConn,
    at: Endpoint,
    /// The source's slot, for the start-over steps in messages.
    slot: String,
}

impl Reader {
    /// Opens the session with the source's TLS and `application_name`, and
    /// the settings both sides pin plus `READER_OPTIONS`. Failing to connect
    /// is S1 and a rejected login S2. `slot` only goes into messages.
    pub async fn open(conn: &PostgresConn, slot: &str) -> Result<Reader, CheckError> {
        let at = Endpoint::from(conn);
        let client = open_client(conn).await.map_err(|error| match error {
            SessionError::CannotConnect(reason) => CheckError::CannotConnect {
                at: at.clone(),
                reason,
            },
            SessionError::LoginRejected(reason) => CheckError::LoginRejected {
                at: at.clone(),
                reason,
            },
        })?;
        Ok(Reader {
            client,
            conn: conn.clone(),
            at,
            slot: slot.to_string(),
        })
    }

    /// The next rows of a table in key order after `after`, or from the start,
    /// at most `limit` of them, as one batch of inserts in the shape's columns.
    /// `None` when there are no more. A read that a standby's replay cancels
    /// is tried again, up to five tries in all (S22). An error of class 22 (data exception)
    /// means the server refused a key value as the key's type, and its
    /// message would quote the value, so it is `KeyRejected` without it.
    pub async fn read(
        &self,
        shape: &TableShape,
        after: Option<&RowKey>,
        limit: usize,
    ) -> Result<Option<ChangeBatch>, StreamError> {
        let table = &shape.table;
        let failed = |reason: String| StreamError::Read {
            table: table.clone(),
            at: self.at.to_string(),
            reason,
        };
        let sql = keyset_sql(table, &shape.columns, &shape.key, after, limit);
        let conflict = |error: &tokio_postgres::Error| {
            error
                .as_db_error()
                .is_some_and(|e| is_recovery_conflict(e.code().code(), e.message()))
        };
        let messages =
            retry_conflicts(&CONFLICT_WAITS, conflict, || self.client.simple_query(&sql))
                .await
                .map_err(|retried| match retried {
                    Retried::Conflicts(tries) => StreamError::RecoveryConflicts {
                        table: table.clone(),
                        at: self.at.to_string(),
                        tries,
                    },
                    Retried::Failed(error) => {
                        let message = error.as_db_error().map(|e| e.message());
                        match (error.code().map(|code| code.code()), message) {
                            (Some(code), _) if code.starts_with("22") => StreamError::KeyRejected {
                                table: table.clone(),
                                at: self.at.to_string(),
                                code: code.to_string(),
                                slot: self.slot.clone(),
                            },
                            (Some("42501"), Some(message))
                                if message.contains("row-level security") =>
                            {
                                StreamError::Check(CheckError::RowSecurity {
                                    table: table.clone(),
                                    user: self.at.user.clone(),
                                })
                            }
                            _ => failed(reason(&error)),
                        }
                    }
                })?;
        let mut builder = ChangeBatchBuilder::new(&shape.columns, &shape.key);
        let mut texts = Vec::with_capacity(shape.columns.len());
        for message in &messages {
            let SimpleQueryMessage::Row(row) = message else {
                continue;
            };
            texts.clear();
            for index in 0..shape.columns.len() {
                texts.push(row.try_get(index).map_err(|error| failed(reason(&error)))?);
            }
            let values = row_values(shape, &texts).map_err(failed)?;
            builder.push(Op::Insert, &values);
        }
        Ok((!builder.is_empty()).then(|| builder.finish(table)))
    }

    /// Where the fill ends: at or past the commit of every row a read before
    /// it saw.
    pub async fn fill_end(&self) -> Result<Position, StreamError> {
        let failed = |reason: String| StreamError::FillEnd {
            at: self.at.to_string(),
            reason,
        };
        let messages = self
            .client
            .simple_query(FILL_END_SQL)
            .await
            .map_err(|error| failed(reason(&error)))?;
        let row = messages.iter().find_map(|message| match message {
            SimpleQueryMessage::Row(row) => Some(row),
            _ => None,
        });
        let column = |i: usize| match row.map(|row| row.try_get(i)).transpose() {
            Ok(text) => Ok(text.flatten()),
            Err(error) => Err(failed(reason(&error))),
        };
        let text = column(0)?.ok_or_else(|| failed("the server gave no WAL position".into()))?;
        let position: Position = text.parse().map_err(|_| {
            failed(format!(
                "the server gave {text:?} as its WAL position, which is not one"
            ))
        })?;
        let size = |i: usize, what: &str| {
            column(i)?
                .and_then(|text| text.parse::<u64>().ok())
                .filter(|size| *size > 0)
                .ok_or_else(|| failed(format!("the server gave no {what}")))
        };
        let (page, segment) = (size(1, "wal_block_size")?, size(2, "wal_segment_size")?);
        Ok(last_record_end(position, page, segment))
    }

    /// The slot's WAL and its limits on a server of `version_num`; `None`
    /// when the slot no longer exists.
    pub async fn slot_state(
        &self,
        slot: &str,
        version_num: u32,
    ) -> Result<Option<SlotState>, StreamError> {
        let failed = |error: tokio_postgres::Error| {
            StreamError::Check(CheckError::Query {
                purpose: SLOT,
                reason: reason(&error),
            })
        };
        let row = self
            .client
            .query_opt(&slot_state_sql(version_num), &[&slot])
            .await
            .map_err(failed)?;
        let Some(row) = row else {
            return Ok(None);
        };
        let held: Option<i64> = row.try_get(2).map_err(failed)?;
        Ok(Some(SlotState {
            wal_status: row.try_get(0).map_err(failed)?,
            safe_wal_size: row.try_get(1).map_err(failed)?,
            // a slot whose restart_lsn is past the position holds none
            held: held.map(|held| u64::try_from(held).unwrap_or(0)),
            reason: row.try_get(3).map_err(failed)?,
            limit_mb: row.try_get(4).map_err(failed)?,
            idle_timeout: row.try_get(5).map_err(failed)?,
        }))
    }

    /// The names and numbers of the columns a table has now; none if it was
    /// dropped. Postgres can stream a transaction a moment before others see
    /// what it did, and for as long as its commit waits for a synchronous
    /// standby, so this asks until the transaction is visible. Dropping this
    /// loses nothing: it can be called again.
    pub async fn column_numbers(
        &mut self,
        Unchecked { table, oid, xid }: Unchecked<'_>,
    ) -> Result<Vec<(String, i16)>, StreamError> {
        let started = Instant::now();
        let failed = |at: &Endpoint, reason| StreamError::ColumnsUnchecked {
            table: table.clone(),
            at: at.to_string(),
            reason,
        };
        loop {
            let asked = self.ask_columns(oid).await;
            let (snapshot, columns) = asked.map_err(|reason| failed(&self.at, reason))?;
            let Some(xid) = xid.filter(|&xid| !sees(&snapshot, xid)) else {
                return Ok(columns);
            };
            if started.elapsed() >= VISIBLE_LIMIT {
                return Err(failed(&self.at, not_visible(xid)));
            }
            tokio::time::sleep(VISIBLE_POLL).await;
        }
    }

    /// Asks for a table's columns once. A session that has ended, or does not
    /// answer, is opened again, once. The error is the reason.
    async fn ask_columns(&mut self, oid: u32) -> Result<Columns, String> {
        if !self.client.is_closed()
            && let Ok(Ok(columns)) =
                tokio::time::timeout(ANSWER_LIMIT, read_columns(&self.client, oid)).await
        {
            return Ok(columns);
        }
        let again = async {
            self.client = open_client(&self.conn).await.map_err(|error| match error {
                SessionError::CannotConnect(reason) => format!("cannot connect: {reason}"),
                SessionError::LoginRejected(reason) => format!("it rejected the login: {reason}"),
            })?;
            let columns = read_columns(&self.client, oid).await;
            columns.map_err(|error| reason(&error))
        };
        let answer = tokio::time::timeout(REOPEN_LIMIT, again).await;
        answer.unwrap_or_else(|_| Err(no_answer(REOPEN_LIMIT)))
    }
}

/// Opens the reader's session.
async fn open_client(conn: &PostgresConn) -> Result<Client, SessionError> {
    open_session(conn, &format!("{OPTIONS} {READER_OPTIONS}")).await
}

/// A snapshot, as `pg_current_snapshot()` writes it, and the names and numbers
/// of a table's columns in it.
type Columns = (String, Vec<(String, i16)>);

async fn read_columns(client: &Client, oid: u32) -> Result<Columns, tokio_postgres::Error> {
    // a row for a table without columns too, so that there is a snapshot
    let rows = client
        .query(
            "select pg_catalog.pg_current_snapshot()::text, a.attname::text, a.attnum \
             from (values (1)) one \
             left join pg_catalog.pg_attribute a \
             on a.attrelid = $1 and a.attnum > 0 and not a.attisdropped",
            &[&oid],
        )
        .await?;
    let mut columns = Vec::with_capacity(rows.len());
    let mut snapshot = String::new();
    for row in &rows {
        snapshot = row.try_get(0)?;
        if let Some(name) = row.try_get(1)? {
            columns.push((name, row.try_get(2)?));
        }
    }
    Ok((snapshot, columns))
}

/// Why the wait for a transaction to become visible gave up.
fn not_visible(xid: u32) -> String {
    format!(
        "what transaction {xid} did is in the stream and does not show there after {} s, as when its commit waits for a synchronous standby",
        VISIBLE_LIMIT.as_secs()
    )
}

/// Whether what transaction `xid` did shows in `snapshot`, written as
/// `xmin:xmax:` and the ids between them that still run, separated by commas:
/// it is before `xmax` and not among those. The ids have 64 bits there, and
/// `xid` is the lower half of one.
fn sees(snapshot: &str, xid: u32) -> bool {
    let low = |id: &str| id.parse::<u64>().ok().map(|id| id as u32);
    let mut parts = snapshot.split(':').skip(1);
    let xmax = parts.next().and_then(low);
    // halves wrap around, and Postgres keeps ids within 2^31 of each other
    let ended = xmax.is_some_and(|xmax| xid.wrapping_sub(xmax) > u32::MAX / 2);
    let mut running = parts.next().unwrap_or_default().split(',');
    ended && !running.any(|id| low(id) == Some(xid))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::change::ValueKind;
    use std::cell::Cell;

    fn cols(names: &[&str]) -> Vec<ColumnSpec> {
        names
            .iter()
            .map(|name| ColumnSpec {
                name: name.to_string(),
                kind: ValueKind::Text,
                source_type: None,
            })
            .collect()
    }

    #[test]
    fn the_last_record_ends_before_the_next_pages_header() {
        const PAGE: u64 = 8192;
        const SEGMENT: u64 = 16 << 20;
        let end = |insert| last_record_end(Position(insert), PAGE, SEGMENT).0;
        let page = 5 * SEGMENT + 3 * PAGE;
        assert_eq!(end(page + 24), page);
        assert_eq!(end(5 * SEGMENT + 40), 5 * SEGMENT);
        // a record that ends early in its last page
        assert_eq!(end(page + 40), page + 40);
        assert_eq!(end(page + 32), page + 32);
        assert_eq!(end(page), page);
        assert_eq!(end(page + 4096), page + 4096);
        assert_eq!(end(0), 0);
    }

    #[test]
    fn keyset_reads_are_built_as_specified() {
        let orders = TableName::parse("public.orders").unwrap();
        assert_eq!(
            keyset_sql(&orders, &cols(&["id", "note"]), &[0], None, 1024),
            "SELECT id, note FROM ONLY public.orders ORDER BY id LIMIT 1024"
        );

        // one key column compares as itself; each value is a quoted literal
        // that Postgres resolves to the column's type
        let after = RowKey(vec![KeyValue::Int(42)]);
        assert_eq!(
            keyset_sql(&orders, &cols(&["id", "note"]), &[0], Some(&after), 1024),
            "SELECT id, note FROM ONLY public.orders WHERE id > '42' ORDER BY id LIMIT 1024"
        );
        let after = RowKey(vec![KeyValue::Bool(true)]);
        assert_eq!(
            keyset_sql(&orders, &cols(&["id", "flag"]), &[1], Some(&after), 5),
            "SELECT id, flag FROM ONLY public.orders WHERE flag > 'true' ORDER BY flag LIMIT 5"
        );

        let lines = TableName {
            schema: "app".into(),
            name: "Order Lines".into(),
        };
        let after = RowKey(vec![KeyValue::Int(7), KeyValue::Text("O'Brien\\x".into())]);
        assert_eq!(
            keyset_sql(
                &lines,
                &cols(&["Region", "select", "note"]),
                &[1, 0],
                Some(&after),
                2
            ),
            "SELECT \"Region\", \"select\", note FROM ONLY app.\"Order Lines\" WHERE (\"select\", \"Region\") > ('7', E'O''Brien\\\\x') ORDER BY \"select\", \"Region\" LIMIT 2"
        );
    }

    /// Only Postgres 14 runs in the suite, so this pins what the later
    /// versions are asked for.
    #[test]
    fn the_slot_query_asks_each_version_for_what_it_has() {
        let reason_and_idle = |version_num| {
            let sql = slot_state_sql(version_num);
            let reason = ["s.invalidation_reason", "s.conflicting"]
                .into_iter()
                .find(|column| sql.contains(column));
            (reason, sql.contains("idle_replication_slot_timeout"))
        };
        assert_eq!(reason_and_idle(140000), (None, false));
        assert_eq!(reason_and_idle(159999), (None, false));
        assert_eq!(reason_and_idle(160000), (Some("s.conflicting"), false));
        // on 16 a slot that lost its WAL is `conflicting` too
        assert!(slot_state_sql(160000).contains("s.conflicting and s.restart_lsn is not null"));
        assert_eq!(
            reason_and_idle(170000),
            (Some("s.invalidation_reason"), false)
        );
        assert_eq!(
            reason_and_idle(180000),
            (Some("s.invalidation_reason"), true)
        );
    }

    #[test]
    fn values_take_their_column_kinds_and_a_bad_one_is_never_quoted() {
        let shape = TableShape {
            table: TableName::parse("public.orders").unwrap(),
            columns: vec![
                ColumnSpec {
                    name: "id".into(),
                    kind: ValueKind::Int64,
                    source_type: None,
                },
                ColumnSpec {
                    name: "flag".into(),
                    kind: ValueKind::Boolean,
                    source_type: None,
                },
                ColumnSpec {
                    name: "note".into(),
                    kind: ValueKind::Text,
                    source_type: None,
                },
            ],
            key: vec![0],
        };
        assert_eq!(
            row_values(&shape, &[Some("7"), Some("t"), None]).unwrap(),
            [ValueRef::Int(7), ValueRef::Bool(true), ValueRef::Null]
        );
        assert_eq!(
            row_values(&shape, &[Some("12secret"), None, Some("x")]).unwrap_err(),
            "the value of column id is not a 64-bit integer"
        );
        assert_eq!(
            row_values(&shape, &[Some("1"), Some("secret"), None]).unwrap_err(),
            "the value of column flag is not a boolean (t or f)"
        );
    }

    #[test]
    fn a_snapshot_sees_what_ended_before_it() {
        for (snapshot, xid, seen) in [
            ("10:10:", 9, true),
            // the next id, and one after it
            ("10:10:", 10, false),
            ("10:10:", 11, false),
            ("10:20:10,14", 9, true),
            ("10:20:10,14", 10, false),
            ("10:20:10,14", 12, true),
            ("10:20:10,14", 14, false),
            ("10:20:10,14", 20, false),
            // 2^32 ids later, and around where the lower half starts over
            ("4294967306:4294967316:4294967310", 11, true),
            ("4294967306:4294967316:4294967310", 14, false),
            ("4294967306:4294967316:4294967310", 20, false),
            (
                "4294967290:4294967300:4294967295,4294967297",
                u32::MAX,
                false,
            ),
            (
                "4294967290:4294967300:4294967295,4294967297",
                u32::MAX - 1,
                true,
            ),
            ("4294967290:4294967300:4294967295,4294967297", 1, false),
            ("4294967290:4294967300:4294967295,4294967297", 2, true),
            // never taken for visible
            ("", 5, false),
        ] {
            assert_eq!(sees(snapshot, xid), seen, "{xid} in {snapshot}");
        }
        assert_eq!(
            not_visible(742),
            "what transaction 742 did is in the stream and does not show there after 30 s, as when its commit waits for a synchronous standby"
        );
    }

    #[test]
    fn recovery_conflicts_are_told_from_other_errors() {
        let conflict = "canceling statement due to conflict with recovery";
        assert!(is_recovery_conflict("40001", conflict));
        assert!(is_recovery_conflict("40P01", conflict));
        assert!(!is_recovery_conflict(
            "40001",
            "could not serialize access due to concurrent update"
        ));
        assert!(!is_recovery_conflict(
            "57014",
            "canceling statement due to statement timeout"
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn a_read_cancelled_by_recovery_is_retried_then_stops_after_five_tries() {
        // two conflicts, then a result
        let calls = Cell::new(0);
        let start = Instant::now();
        let result: Result<i32, Retried<&str>> = retry_conflicts(
            &CONFLICT_WAITS,
            |e: &&str| *e == "conflict",
            || {
                calls.set(calls.get() + 1);
                let n = calls.get();
                async move { if n <= 2 { Err("conflict") } else { Ok(7) } }
            },
        )
        .await;
        assert!(matches!(result, Ok(7)));
        assert_eq!(calls.get(), 3);
        assert_eq!(start.elapsed(), Duration::from_secs(3));

        // conflicts every time
        let calls = Cell::new(0);
        let start = Instant::now();
        let result: Result<i32, Retried<&str>> = retry_conflicts(
            &CONFLICT_WAITS,
            |e: &&str| *e == "conflict",
            || {
                calls.set(calls.get() + 1);
                async { Err("conflict") }
            },
        )
        .await;
        assert!(matches!(result, Err(Retried::Conflicts(5))));
        assert_eq!(calls.get(), 5);
        assert_eq!(start.elapsed(), Duration::from_secs(15));

        // another error is not retried
        let calls = Cell::new(0);
        let start = Instant::now();
        let result: Result<i32, Retried<&str>> = retry_conflicts(
            &CONFLICT_WAITS,
            |e: &&str| *e == "conflict",
            || {
                calls.set(calls.get() + 1);
                async { Err("broken") }
            },
        )
        .await;
        assert!(matches!(result, Err(Retried::Failed("broken"))));
        assert_eq!(calls.get(), 1);
        assert_eq!(start.elapsed(), Duration::ZERO);
    }
}
