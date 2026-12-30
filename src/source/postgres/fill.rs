//! The reader: the source's second session, which reads each table in key
//! order for the fill, says where the fill ends, reads given rows again, and
//! reads the catalog while the stream runs. Error text never holds a value read
//! from a table, a key's included, because values are customer data.

use std::collections::HashSet;
use std::future::Future;
use std::time::Duration;

use bytes::Bytes;
use pgwire_replication::QueryRow;
use tokio::time::Instant;
use tokio_postgres::{Client, SimpleQueryMessage};

use super::checks::{CheckError, SLOT, TableInfo, TableNow, tables_now, tables_now_sql};
use super::error::StreamError;
use super::mapper::{self, Unchecked};
use super::slot::SlotState;
use crate::change::{ChangeBatch, ChangeBatchBuilder, ColumnSpec, Op, ValueRef};
use crate::config::names::quote_ident;
use crate::config::{PostgresConn, TableName};
use crate::fill::{KeyValue, RowKey};
use crate::pg::{
    APPLICATION_NAME, Endpoint, OPTIONS, SessionError, no_answer, open_session, reason, sql_literal,
};
use crate::position::Position;
use crate::source::postgres::lsn;
use crate::source::{ANSWER_LIMIT, READ_AGAIN, TableShape, TransactionId};
use crate::written::{self, Unreadable};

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

/// How often to look whether a transaction is over, or a standby has replayed a record.
const FINISHED_POLL: Duration = Duration::from_millis(20);

/// How long to ask a standby that has no stream from its primary whether it has replayed more.
/// After that it is taken to have nothing to replay. So a commit is missed that a read saw, and
/// that then takes longer than this to remove the files of the tables it dropped.
const REPLAY_WAIT: Duration = Duration::from_secs(5);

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

/// How far a server is with its WAL. On a primary, where the next record would start, and the
/// sizes of a WAL page and of a segment. On a standby the first is NULL, and the last three are
/// what `Standby` has: whether a WAL receiver runs, of which every role sees that much, how far
/// it has received, and how far the standby has replayed.
const WAL_SQL: &str = "select (case when not pg_catalog.pg_is_in_recovery() \
     then pg_catalog.pg_current_wal_insert_lsn() end)::text, \
     (select setting from pg_catalog.pg_settings where name = 'wal_block_size'), \
     (select setting from pg_catalog.pg_settings where name = 'wal_segment_size'), \
     exists (select from pg_catalog.pg_stat_wal_receiver), \
     pg_catalog.pg_last_wal_receive_lsn()::text, \
     pg_catalog.pg_last_wal_replay_lsn()::text";

/// How far a standby is with its primary's WAL.
#[derive(Debug, Clone, Copy)]
struct Standby {
    /// Whether a WAL receiver runs. Without one, `received` is from an earlier time.
    receives: bool,
    received: Option<Position>,
    replayed: Position,
}

impl Standby {
    /// Where the fill ends, or `None` when nothing says it yet. `first` is how far the standby
    /// had replayed when it was asked first.
    ///
    /// Not simply `replayed`: a standby shows what a commit did while it still replays it, and
    /// moves `replayed` only after that. A read may have seen such a commit. While a receiver
    /// runs, that was received before: Postgres starts one only once it has replayed all that
    /// it finds elsewhere. Without one, the commit begins where `replayed` was, and is over once
    /// that has moved.
    fn fill_end(self, first: Position) -> Option<Position> {
        let Standby {
            receives,
            received,
            replayed,
        } = self;
        if !receives {
            return (replayed > first).then_some(replayed);
        }
        // One that has just started says that it is at the start of a segment, and that can be
        // replayed already.
        Some(received.map_or(replayed, |received| received.max(replayed)))
    }
}

/// What `WAL_SQL` gives.
enum Wal {
    /// Where the last record ends.
    Primary(Position),
    Standby(Standby),
}

/// Where the last WAL record ends, from `insert`, where the next one would
/// start. They differ only at a page boundary, where the insert position is
/// already past the new page's header. The stream reports the record's end, so
/// on a source nobody writes to it would never reach the insert position.
fn last_record_end(insert: Position, page_size: u64, segment_size: u64) -> Position {
    let next = lsn::lsn(insert);
    let page = next - next % page_size;
    // a segment's first page has a longer header
    let header = if page.is_multiple_of(segment_size) {
        40
    } else {
        24
    };
    if next - page == header {
        lsn::position(page)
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

/// What a key column is compared with: "equal" and "greater than"
/// of its type's default btree operator class, whose order `ORDER BY` follows.
/// Each names the operator's schema, since the role's `search_path` need not
/// find the operators of a key's type, and would find others in their place,
/// such as text's for a `citext`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyOperators {
    pub equal: String,
    pub greater: String,
}

/// For a type without such a class, which `ORDER BY` refuses too.
impl Default for KeyOperators {
    fn default() -> KeyOperators {
        KeyOperators {
            equal: "=".to_string(),
            greater: ">".to_string(),
        }
    }
}

/// The conditions whose rows together are those after `values` in the order of
/// `keys`, each a range of the key's index, and the ranges in that order. One row
/// comparison says it all, but has one operator for all its columns: where they
/// are in different schemas, there is a range for each column.
fn after_conditions(keys: &[&str], operators: &[KeyOperators], values: &[String]) -> Vec<String> {
    let greater = &operators[0].greater;
    if operators.iter().all(|one| one.greater == *greater) {
        return vec![match (keys, values) {
            ([key], [value]) => format!("{key} {greater} {value}"),
            _ => format!("({}) {greater} ({})", keys.join(", "), values.join(", ")),
        }];
    }
    let range = |last: usize| {
        let terms: Vec<String> = (0..=last)
            .map(|i| {
                let KeyOperators { equal, greater } = &operators[i];
                let operator = if i < last { equal } else { greater };
                format!("{} {operator} {}", keys[i], values[i])
            })
            .collect();
        terms.join(" AND ")
    };
    (0..keys.len()).rev().map(range).collect()
}

/// The columns' names as SQL has them.
fn quoted(columns: &[ColumnSpec]) -> Vec<String> {
    let names = columns.iter().map(|column| quote_ident(&column.name));
    names.collect()
}

/// The next read of `table`: at most `limit` rows after `after` in key
/// order, or from the start. `columns` are in table order, `key` holds column
/// indices in key order, and `operators` what compares each of those. `ONLY`
/// leaves out the rows of tables that inherit from it, which a publication of
/// the table would include.
pub fn keyset_sql(
    table: &TableName,
    columns: &[ColumnSpec],
    key: &[usize],
    operators: &[KeyOperators],
    after: Option<&RowKey>,
    limit: usize,
) -> String {
    let names = quoted(columns);
    let keys: Vec<&str> = key.iter().map(|&i| names[i].as_str()).collect();
    let names = names.join(", ");
    let select = format!("SELECT {names} FROM ONLY {}", table.sql());
    let order = format!("ORDER BY {} LIMIT {limit}", keys.join(", "));
    let Some(after) = after else {
        return format!("{select} {order}");
    };
    let values: Vec<String> = after.0.iter().map(literal).collect();
    let mut reads: Vec<String> = after_conditions(&keys, operators, &values)
        .iter()
        .map(|condition| format!("{select} WHERE {condition} {order}"))
        .collect();
    match reads.len() {
        1 => reads.remove(0),
        // each range gives at most `limit` rows, so what is sorted stays small
        _ => format!(
            "SELECT {names} FROM (({})) AS rest {order}",
            reads.join(") UNION ALL (")
        ),
    }
}

/// The rows of `table` that have one of the keys `rows`, by the "equal" of the key's
/// types: a read for each key. `columns`, `key`, and `operators` are as `keyset_sql` has
/// them.
pub fn rows_sql(
    table: &TableName,
    columns: &[ColumnSpec],
    key: &[usize],
    operators: &[KeyOperators],
    rows: &[RowKey],
) -> String {
    let names = quoted(columns);
    let select = format!("SELECT {} FROM ONLY {}", names.join(", "), table.sql());
    let read = |row: &RowKey| {
        let terms: Vec<String> = key
            .iter()
            .zip(operators)
            .zip(&row.0)
            .map(|((&i, KeyOperators { equal, .. }), value)| {
                format!("{} {equal} {}", names[i], literal(value))
            })
            .collect();
        format!("{select} WHERE {}", terms.join(" AND "))
    };
    let reads: Vec<String> = rows.iter().map(read).collect();
    reads.join(" UNION ALL ")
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
/// row's text forms (`None` for NULL). The error names the column whose text gives
/// none.
fn row_values<'a>(
    shape: &'a TableShape,
    texts: &[Option<&'a str>],
) -> Result<Vec<ValueRef<'a>>, (&'a str, Unreadable)> {
    shape
        .columns
        .iter()
        .zip(texts)
        .map(|(column, text)| match text {
            None => Ok(ValueRef::Null),
            Some(text) => written::read(text, column.kind, column.size)
                .map_err(|why| (column.name.as_str(), why)),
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
    /// How long to ask for what the stream must know before it goes on.
    pub limit: Duration,
    /// Since when `table_now` has asked without an answer.
    asked: Option<Asked>,
}

impl Reader {
    /// Opens the session with the source's TLS and `application_name`, and
    /// the settings both sides pin plus `READER_OPTIONS`. Failing to connect
    /// is S1 and a rejected login S2.
    pub async fn open(conn: &PostgresConn) -> Result<Reader, CheckError> {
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
            limit: ANSWER_LIMIT,
            asked: None,
        })
    }

    /// The session, for asking what the models mean.
    pub(super) fn session(&self) -> &Client {
        &self.client
    }

    /// The next rows of a table in key order after `after`, or from the start,
    /// at most `limit` of them, as one batch of inserts in the shape's columns.
    /// `None` when there are no more.
    pub async fn read(
        &self,
        shape: &TableShape,
        operators: &[KeyOperators],
        after: Option<&RowKey>,
        limit: usize,
    ) -> Result<Option<ChangeBatch>, StreamError> {
        let TableShape {
            table,
            columns,
            key,
        } = shape;
        let sql = keyset_sql(table, columns, key, operators, after, limit);
        self.rows(shape, &sql).await
    }

    /// The rows with these keys, once the transactions beside them are over, as `read` gives
    /// them. `None` when there are none.
    pub async fn read_again(
        &self,
        shape: &TableShape,
        operators: &[KeyOperators],
        rows: &[(RowKey, TransactionId)],
    ) -> Result<Option<ChangeBatch>, StreamError> {
        debug_assert!(rows.len() <= READ_AGAIN, "{} keys at once", rows.len());
        let TableShape {
            table,
            columns,
            key,
        } = shape;
        if rows.is_empty() {
            return Ok(None);
        }
        let xids: Option<Vec<u32>> = rows.iter().map(|(_, id)| mapper::xid(id)).collect();
        let xids = xids.ok_or_else(|| {
            self.read_failed(
                table,
                "the id of a transaction is not one of Postgres's".to_string(),
            )
        })?;
        self.wait_until_over(table, &xids).await?;
        let keys: Vec<RowKey> = rows.iter().map(|(key, _)| key.clone()).collect();
        let sql = rows_sql(table, columns, key, operators, &keys);
        let Some(found) = self.rows(shape, &sql).await? else {
            return Ok(None);
        };
        // Its type can take a row's key for equal to one that is written another way, such
        // as 1.0 and 1.00. That row has the other key. Each key is taken away with its row:
        // when both were asked for, both found it.
        let mut asked: HashSet<RowKey> = keys.into_iter().collect();
        let mut batch = ChangeBatchBuilder::new(columns, key);
        for row in 0..found.num_rows() {
            if asked.remove(&RowKey::of(&found, key, row)) {
                let values = (0..columns.len()).map(|column| found.value(column, row));
                batch.push(Op::Insert, &values.collect::<Vec<_>>());
            }
        }
        Ok((!batch.is_empty()).then(|| batch.finish(table)))
    }

    /// Waits until others see what each of these transactions did, or until the limit.
    async fn wait_until_over(&self, table: &TableName, xids: &[u32]) -> Result<(), StreamError> {
        let names: Vec<String> = xids.iter().map(u32::to_string).collect();
        let since = Instant::now();
        loop {
            let unfinished = tokio::time::timeout(self.limit, self.unfinished(&names))
                .await
                .map_err(|_| self.read_failed(table, no_answer(self.limit)))?
                .map_err(|error| self.read_failed(table, reason(&error)))?;
            let mut asked = xids.iter().zip(&names);
            let Some((&xid, _)) = asked.find(|(_, name)| unfinished.contains(name)) else {
                return Ok(());
            };
            if since.elapsed() >= self.limit {
                return Err(StreamError::RowsUnfinished {
                    table: table.clone(),
                    at: self.at.to_string(),
                    application_name: self.application_name(),
                    xid,
                    limit: self.limit,
                });
            }
            tokio::time::sleep(FINISHED_POLL).await;
        }
    }

    /// Those of the transactions `xids` that are not over.
    async fn unfinished(&self, xids: &[String]) -> Result<Vec<String>, tokio_postgres::Error> {
        let rows = self.client.query(UNFINISHED_SQL, &[&xids]).await?;
        rows.iter().map(|row| row.try_get(0)).collect()
    }

    /// What the session calls itself.
    fn application_name(&self) -> String {
        let name = self.conn.application_name.as_deref();
        name.unwrap_or(APPLICATION_NAME).to_string()
    }

    fn read_failed(&self, table: &TableName, reason: String) -> StreamError {
        StreamError::Read {
            table: table.clone(),
            at: self.at.to_string(),
            reason,
        }
    }

    /// The rows of a table that `sql` reads, as one batch of inserts in the shape's
    /// columns; `None` when there are none. A read that a standby's replay cancels
    /// is tried again, up to five tries in all (S22). An error of class 22 (data exception)
    /// means the server refused a key value as the key's type, and its
    /// message would quote the value, so it is `KeyRejected` without it.
    async fn rows(
        &self,
        shape: &TableShape,
        sql: &str,
    ) -> Result<Option<ChangeBatch>, StreamError> {
        let table = &shape.table;
        let failed = |reason: String| self.read_failed(table, reason);
        let conflict = |error: &tokio_postgres::Error| {
            error
                .as_db_error()
                .is_some_and(|e| is_recovery_conflict(e.code().code(), e.message()))
        };
        let messages = retry_conflicts(&CONFLICT_WAITS, conflict, || self.client.simple_query(sql))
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
            let values = row_values(shape, &texts).map_err(|(column, why)| match why {
                Unreadable::Not(what) => {
                    failed(format!("the value of column {column} is not {what}"))
                }
                Unreadable::NoPlace(what) => StreamError::NoPlace {
                    table: Box::new(table.clone()),
                    column: column.to_string(),
                    what,
                    position: None,
                },
            })?;
            builder.push(Op::Insert, &values);
        }
        Ok((!builder.is_empty()).then(|| builder.finish(table)))
    }

    /// Where the fill ends: at or past the commit of every row a read before
    /// it saw. A standby without a stream from its primary may have to be asked
    /// for up to `REPLAY_WAIT`.
    pub async fn fill_end(&self) -> Result<Position, StreamError> {
        let since = Instant::now();
        let mut first = None;
        loop {
            let standby = match self.wal().await? {
                Wal::Primary(end) => return Ok(end),
                Wal::Standby(standby) => standby,
            };
            let first = *first.get_or_insert(standby.replayed);
            if let Some(end) = standby.fill_end(first) {
                return Ok(end);
            }
            if since.elapsed() >= REPLAY_WAIT {
                return Ok(standby.replayed);
            }
            tokio::time::sleep(FINISHED_POLL).await;
        }
    }

    /// How far the server is with its WAL.
    async fn wal(&self) -> Result<Wal, StreamError> {
        let failed = |reason: String| StreamError::FillEnd {
            at: self.at.to_string(),
            reason,
        };
        let messages = self
            .client
            .simple_query(WAL_SQL)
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
        let position = |i: usize| {
            let parsed = column(i)?.map(|text| {
                lsn::parse(text).ok_or_else(|| {
                    failed(format!(
                        "the server gave {text:?} as its WAL position, which is not one"
                    ))
                })
            });
            parsed.transpose()
        };
        let Some(insert) = position(0)? else {
            let replayed = position(5)?;
            return Ok(Wal::Standby(Standby {
                receives: column(3)? == Some("t"),
                received: position(4)?,
                replayed: replayed
                    .ok_or_else(|| failed("the server gave no WAL position".into()))?,
            }));
        };
        let size = |i: usize, what: &str| {
            column(i)?
                .and_then(|text| text.parse::<u64>().ok())
                .filter(|size| *size > 0)
                .ok_or_else(|| failed(format!("the server gave no {what}")))
        };
        let (page, segment) = (size(1, "wal_block_size")?, size(2, "wal_segment_size")?);
        Ok(Wal::Primary(last_record_end(insert, page, segment)))
    }

    /// The slot's WAL and its limits on a server of `version_num`; `None`
    /// when the slot no longer exists.
    pub async fn slot_state(
        &self,
        slot: &str,
        version_num: u32,
    ) -> Result<Option<SlotState>, StreamError> {
        let gave_up = |reason: String| {
            StreamError::Check(CheckError::Query {
                purpose: SLOT,
                reason,
            })
        };
        let failed = |error: tokio_postgres::Error| gave_up(reason(&error));
        let sql = slot_state_sql(version_num);
        // The engine asks this between its calls of `next`, whose own limit could
        // not end the run while this waited for a server that no longer answers.
        let row = tokio::time::timeout(self.limit, self.client.query_opt(&sql, &[&slot]))
            .await
            .map_err(|_| gave_up(no_answer(self.limit)))?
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

    /// The process that uses the slot; `None` when none does, or the slot is gone.
    pub async fn slot_user(&self, slot: &str) -> Result<Option<i32>, StreamError> {
        const SQL: &str =
            "select active_pid from pg_catalog.pg_replication_slots where slot_name = $1";
        let gave_up = |reason: String| {
            StreamError::Check(CheckError::Query {
                purpose: SLOT,
                reason,
            })
        };
        let row = tokio::time::timeout(self.limit, self.client.query_opt(SQL, &[&slot]))
            .await
            .map_err(|_| gave_up(no_answer(self.limit)))?;
        row.and_then(|row| row.map_or(Ok(None), |row| row.try_get(0)))
            .map_err(|error| gave_up(reason(&error)))
    }

    /// Forgets what `table_now` was asked for a stream that has ended, and since when.
    pub fn stream_ended(&mut self) {
        self.asked = None;
    }

    /// What the catalog has for a table now, as `tables_now` gives it. Postgres
    /// can stream a transaction before others see what it did, and for as long as
    /// its commit waits for a synchronous standby. If it may have altered the
    /// table, this waits until it is over.
    ///
    /// The engine drops this whenever a timer of its own comes due, and asks
    /// again, so what has to outlast that is in `asked`: `limit` counts from the
    /// first time it asked, until it had an answer.
    pub async fn table_now(
        &mut self,
        Unchecked { table, xid }: Unchecked<'_>,
    ) -> Result<Option<TableNow>, StreamError> {
        let since = self.asked.get_or_insert_with(Asked::now).since;
        let answer = loop {
            match self.ask_catalog(table, xid).await {
                Ok(Answer::Now(now)) => break Ok(now),
                Ok(Answer::Unfinished(_)) if since.elapsed() < self.limit => {
                    tokio::time::sleep(FINISHED_POLL).await;
                }
                Ok(Answer::Unfinished(xid)) => {
                    break Err(StreamError::TransactionUnfinished {
                        table: table.table.clone(),
                        at: self.at.to_string(),
                        application_name: self.application_name(),
                        xid,
                        limit: self.limit,
                    });
                }
                Err(reason) => {
                    break Err(StreamError::ColumnsUnchecked {
                        table: table.table.clone(),
                        at: self.at.to_string(),
                        reason,
                    });
                }
            }
        };
        self.asked = None;
        answer
    }

    /// Asks the catalog about a table once. A session that has ended, or that does
    /// not answer within a sixth of the limit, is replaced by a new one: it may
    /// have sat idle for days, and a firewall that forgot it lets no answer
    /// through. The error is the reason.
    async fn ask_catalog(&mut self, table: &TableInfo, xid: Option<u32>) -> Result<Answer, String> {
        let asked = self.asked.get_or_insert_with(Asked::now);
        let soon = self.limit / 6;
        if !asked.replace && !self.client.is_closed() {
            let answer = tokio::time::timeout(soon, read_table(&self.client, table, xid)).await;
            if let Ok(Ok(answer)) = answer {
                return Ok(answer);
            }
            asked.replace = true;
        }
        // However late it is by now, one try long enough to be answered: between
        // two of these the engine may have been busy with something else.
        let left = self.limit.saturating_sub(asked.since.elapsed()).max(soon);
        let again = async {
            let client = open_client(&self.conn).await.map_err(|error| match error {
                SessionError::CannotConnect(reason) => format!("cannot connect: {reason}"),
                SessionError::LoginRejected(reason) => format!("it rejected the login: {reason}"),
            })?;
            let answer = read_table(&client, table, xid).await?;
            Ok((client, answer))
        };
        let answered = tokio::time::timeout(left, again).await;
        let (client, answer) = answered.unwrap_or_else(|_| Err(no_answer(self.limit)))?;
        self.client = client;
        asked.replace = false;
        Ok(answer)
    }
}

/// A question about a table that has no answer yet.
struct Asked {
    since: Instant,
    /// Whether the session did not answer it, so that only a new one may.
    replace: bool,
}

impl Asked {
    fn now() -> Asked {
        Asked {
            since: Instant::now(),
            replace: false,
        }
    }
}

/// Opens the reader's session.
async fn open_client(conn: &PostgresConn) -> Result<Client, SessionError> {
    open_session(conn, &format!("{OPTIONS} {READER_OPTIONS}")).await
}

/// What the catalog says of a table.
enum Answer {
    /// As `tables_now` gives it.
    Now(Option<TableNow>),
    /// This transaction may have altered it, and is not over.
    Unfinished(u32),
}

/// Whether transaction `$2` holds the lock on table `$1` that adding, dropping,
/// and renaming a column take, and making another key. Postgres lets go of it
/// only once others see what the transaction did. A transaction also holds a
/// lock on its own id, and that tells it from any other: one that alters the
/// table later hides nothing, and may take long.
const ALTERING_SQL: &str = "select exists (select 1 from pg_catalog.pg_locks \
     where granted and (locktype = 'relation' and relation = $1 and mode = 'AccessExclusiveLock' \
     or locktype = 'transactionid' and transactionid::text = $2 and mode = 'ExclusiveLock') \
     group by virtualtransaction having count(distinct locktype) = 2)";

/// Which of the transactions `$1` are not over. Each holds a lock on its own id, and
/// Postgres lets go of it only once others see what the transaction did.
const UNFINISHED_SQL: &str = "select transactionid::text from pg_catalog.pg_locks \
     where locktype = 'transactionid' and granted and mode = 'ExclusiveLock' \
     and transactionid::text = any ($1)";

/// What the catalog has for a table, as the transaction `xid` left it. The order
/// matters. Had the catalog come first, the transaction could end between the
/// queries: its lock would be gone, and the answer old.
///
/// Only a transaction that may have altered the table is waited for. An ordinary
/// one must never be: its commit may be waiting for slip-stream, if that is a
/// synchronous standby of the source.
async fn read_table(
    client: &Client,
    table: &TableInfo,
    xid: Option<u32>,
) -> Result<Answer, String> {
    let failed = |error: tokio_postgres::Error| reason(&error);
    if let Some(xid) = xid {
        let row = client
            .query_one(ALTERING_SQL, &[&table.oid, &xid.to_string()])
            .await
            .map_err(failed)?;
        if row.try_get(0).map_err(failed)? {
            return Ok(Answer::Unfinished(xid));
        }
    }
    let table = std::slice::from_ref(table);
    let rows = text_rows(client, &tables_now_sql(table)).await;
    let now = tables_now(table, &rows.map_err(failed)?).map_err(|error| error.to_string())?;
    Ok(Answer::Now(now.into_iter().next().flatten()))
}

/// The rows a query gives, in the form the replication session gives them.
async fn text_rows(client: &Client, sql: &str) -> Result<Vec<QueryRow>, tokio_postgres::Error> {
    let messages = client.simple_query(sql).await?;
    let rows = messages.iter().filter_map(|message| match message {
        SimpleQueryMessage::Row(row) => Some(row),
        _ => None,
    });
    rows.map(|row| {
        let cell = |i| {
            Ok(row
                .try_get(i)?
                .map(|text| Bytes::copy_from_slice(text.as_bytes())))
        };
        (0..row.len()).map(cell).collect()
    })
    .collect()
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
                size: None,
                source_type: None,
            })
            .collect()
    }

    #[test]
    fn the_last_record_ends_before_the_next_pages_header() {
        const PAGE: u64 = 8192;
        const SEGMENT: u64 = 16 << 20;
        let end = |insert| lsn::lsn(last_record_end(lsn::position(insert), PAGE, SEGMENT));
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

    /// A commit that a read saw can still be replayed when the standby is asked.
    #[test]
    fn the_fill_ends_on_a_standby_past_what_it_replays() {
        let at = lsn::position;
        let end = |receives, received: Option<u64>, replayed| {
            let received = received.map(at);
            let standby = Standby {
                receives,
                received,
                replayed: at(replayed),
            };
            // it was at 100 when it was asked first
            standby.fill_end(at(100)).map(lsn::lsn)
        };
        // A receiver runs, with more received than is replayed, and with nothing more.
        assert_eq!(end(true, Some(180), 100), Some(180));
        assert_eq!(end(true, Some(100), 100), Some(100));
        assert_eq!(end(true, Some(180), 150), Some(180));
        // After a restart it says that it is at a segment's start, until the primary writes
        // something new. There is nothing left to replay then.
        assert_eq!(end(true, Some(64), 100), Some(100));
        assert_eq!(end(true, Some(64), 150), Some(150));
        assert_eq!(end(true, None, 100), Some(100));
        // None runs: what was received is from before, wherever that is.
        assert_eq!(end(false, Some(180), 100), None);
        assert_eq!(end(false, Some(100), 100), None);
        assert_eq!(end(false, Some(64), 100), None);
        assert_eq!(end(false, None, 100), None);
        assert_eq!(end(false, None, 150), Some(150));
        assert_eq!(end(false, Some(180), 150), Some(150));
    }

    fn operators_in(schema: &str) -> KeyOperators {
        KeyOperators {
            greater: format!("OPERATOR({schema}.>)"),
            equal: format!("OPERATOR({schema}.=)"),
        }
    }

    /// The operators of a key of `columns` built-in types.
    fn catalog(columns: usize) -> Vec<KeyOperators> {
        vec![operators_in("pg_catalog"); columns]
    }

    #[test]
    fn keyset_reads_are_built_as_specified() {
        let orders = TableName::parse("public.orders").unwrap();
        assert_eq!(
            keyset_sql(
                &orders,
                &cols(&["id", "note"]),
                &[0],
                &catalog(1),
                None,
                1024
            ),
            "SELECT id, note FROM ONLY public.orders ORDER BY id LIMIT 1024"
        );

        // one key column compares as itself, by the operator named with its
        // schema; each value is a quoted literal that Postgres resolves to the
        // column's type
        let after = RowKey(vec![KeyValue::Int(42)]);
        assert_eq!(
            keyset_sql(
                &orders,
                &cols(&["id", "note"]),
                &[0],
                &catalog(1),
                Some(&after),
                1024
            ),
            "SELECT id, note FROM ONLY public.orders WHERE id OPERATOR(pg_catalog.>) '42' ORDER BY id LIMIT 1024"
        );
        let after = RowKey(vec![KeyValue::Bool(true)]);
        assert_eq!(
            keyset_sql(
                &orders,
                &cols(&["id", "flag"]),
                &[1],
                &catalog(1),
                Some(&after),
                5
            ),
            "SELECT id, flag FROM ONLY public.orders WHERE flag OPERATOR(pg_catalog.>) 'true' ORDER BY flag LIMIT 5"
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
                &catalog(2),
                Some(&after),
                2
            ),
            "SELECT \"Region\", \"select\", note FROM ONLY app.\"Order Lines\" WHERE (\"select\", \"Region\") OPERATOR(pg_catalog.>) ('7', E'O''Brien\\\\x') ORDER BY \"select\", \"Region\" LIMIT 2"
        );
    }

    /// A row comparison has one operator for all its columns.
    #[test]
    fn a_key_whose_operators_are_in_several_schemas_compares_column_by_column() {
        let orders = TableName::parse("public.orders").unwrap();
        let after = RowKey(vec![
            KeyValue::Text("a".into()),
            KeyValue::Int(2),
            KeyValue::Int(3),
        ]);
        let operators = [
            operators_in("x"),
            operators_in("pg_catalog"),
            operators_in("pg_catalog"),
        ];
        assert_eq!(
            keyset_sql(
                &orders,
                &cols(&["a", "b", "c"]),
                &[0, 1, 2],
                &operators,
                Some(&after),
                9
            ),
            "SELECT a, b, c FROM ((SELECT a, b, c FROM ONLY public.orders WHERE a OPERATOR(x.=) 'a' AND b OPERATOR(pg_catalog.=) '2' AND c OPERATOR(pg_catalog.>) '3' ORDER BY a, b, c LIMIT 9) UNION ALL (SELECT a, b, c FROM ONLY public.orders WHERE a OPERATOR(x.=) 'a' AND b OPERATOR(pg_catalog.>) '2' ORDER BY a, b, c LIMIT 9) UNION ALL (SELECT a, b, c FROM ONLY public.orders WHERE a OPERATOR(x.>) 'a' ORDER BY a, b, c LIMIT 9)) AS rest ORDER BY a, b, c LIMIT 9"
        );
    }

    #[test]
    fn rows_are_asked_for_by_key() {
        let orders = TableName::parse("public.orders").unwrap();
        let int = |n| RowKey(vec![KeyValue::Int(n)]);
        assert_eq!(
            rows_sql(
                &orders,
                &cols(&["id", "note"]),
                &[0],
                &catalog(1),
                &[int(42)]
            ),
            "SELECT id, note FROM ONLY public.orders WHERE id OPERATOR(pg_catalog.=) '42'"
        );
        assert_eq!(
            rows_sql(
                &orders,
                &cols(&["id", "note"]),
                &[0],
                &catalog(1),
                &[int(42), int(-7)]
            ),
            "SELECT id, note FROM ONLY public.orders WHERE id OPERATOR(pg_catalog.=) '42' UNION ALL SELECT id, note FROM ONLY public.orders WHERE id OPERATOR(pg_catalog.=) '-7'"
        );

        // in key order, which is not the table's, and quoted as the reads in key order are
        let lines = TableName {
            schema: "app".into(),
            name: "Order Lines".into(),
        };
        let key = |id, region: &str| RowKey(vec![KeyValue::Int(id), KeyValue::Text(region.into())]);
        assert_eq!(
            rows_sql(
                &lines,
                &cols(&["Region", "select", "note"]),
                &[1, 0],
                &catalog(2),
                &[key(7, "O'Brien\\x"), key(8, "")]
            ),
            "SELECT \"Region\", \"select\", note FROM ONLY app.\"Order Lines\" WHERE \"select\" OPERATOR(pg_catalog.=) '7' AND \"Region\" OPERATOR(pg_catalog.=) E'O''Brien\\\\x' UNION ALL SELECT \"Region\", \"select\", note FROM ONLY app.\"Order Lines\" WHERE \"select\" OPERATOR(pg_catalog.=) '8' AND \"Region\" OPERATOR(pg_catalog.=) ''"
        );

        // each column by its own type's operator
        assert_eq!(
            rows_sql(
                &orders,
                &cols(&["a", "b"]),
                &[0, 1],
                &[operators_in("x"), operators_in("pg_catalog")],
                &[RowKey(vec![
                    KeyValue::Text("a".into()),
                    KeyValue::Bool(true)
                ])]
            ),
            "SELECT a, b FROM ONLY public.orders WHERE a OPERATOR(x.=) 'a' AND b OPERATOR(pg_catalog.=) 'true'"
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
                    size: None,
                    source_type: None,
                },
                ColumnSpec {
                    name: "flag".into(),
                    kind: ValueKind::Boolean,
                    size: None,
                    source_type: None,
                },
                ColumnSpec {
                    name: "note".into(),
                    kind: ValueKind::Text,
                    size: None,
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
            ("id", Unreadable::Not("a 64-bit integer"))
        );
        assert_eq!(
            row_values(&shape, &[Some("1"), Some("secret"), None]).unwrap_err(),
            ("flag", Unreadable::Not("a boolean (t or f)"))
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
