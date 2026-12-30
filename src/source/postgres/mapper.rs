//! Turns the replication stream into source events: the followed tables' rows
//! in whole transactions, and progress between them. Error text never holds a
//! value read from a table, because values are customer data.

use std::collections::VecDeque;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use pgwire_replication::ReplicationEvent;

use super::checks::{CatalogColumn, KeyNow, TableInfo, TableNow};
use super::error::{NewKey, StreamError};
use super::pgoutput::{self, Datum, Message, OldTuple, Relation};
use crate::change::{
    BATCH_ROWS, ChangeBatchBuilder, ColumnSpec, Op, SourceChanges, ValueKind, ValueRef,
};
use crate::config::TableName;
use crate::position::Position;
use crate::source::postgres::lsn;
use crate::source::{SourceEvent, TableShape, TransactionId};
use crate::written::{self, Unreadable};

/// Microseconds from 1970-01-01 to 2000-01-01, where Postgres counts from.
const PG_EPOCH_MICROS: i64 = 946_684_800_000_000;

/// A table being followed.
struct Tracked {
    /// The table as the catalog had it at startup.
    table: TableInfo,
    /// The columns its batches carry.
    shape: TableShape,
    /// `None` until the table's first Relation message.
    form: Option<Form>,
    /// Whether it still has to be compared with the catalog.
    check: Check,
    /// Rows not yet sent as `Changes`.
    builder: ChangeBatchBuilder,
    /// The values that Postgres left out of them, as `SourceChanges` has them.
    omitted: Vec<(usize, usize)>,
}

/// Where the comparison of a table with the catalog stands.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Check {
    /// Before its next row: a Relation message came.
    AtItsNextRow,
    /// Now: a row came after that message.
    Now,
    Done,
}

/// How a table's rows arrive, as its last Relation message gave it.
struct Form {
    /// How many values a row has.
    width: usize,
    /// Where each of the shape's columns stands among them.
    places: Vec<usize>,
}

/// A row as a batch takes it.
struct Row<'a> {
    /// One for each of the shape's columns.
    values: Vec<ValueRef<'a>>,
    /// The columns whose values Postgres left out, in order. These are `Null` in `values`.
    omitted: Vec<usize>,
}

/// The transaction being read.
struct Txn {
    xid: u32,
    commit: Position,
    committed_at: SystemTime,
    /// Whether its `Begin` went out, which happens before its first change
    /// to a followed table.
    begun: bool,
}

/// A followed table that must be compared with the catalog.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Unchecked<'a> {
    pub table: &'a TableInfo,
    /// The transaction being read, which may have altered the table itself: the
    /// catalog must be read as that left it.
    pub xid: Option<u32>,
}

/// Turns replication events into source events for the followed tables.
/// Changes are tracked by relation id: other tables are ignored, and a
/// transaction without changes to a followed table becomes `Progress`.
pub struct ChangeMapper {
    tables: Vec<Tracked>,
    /// The source's slot, for messages.
    slot: String,
    txn: Option<Txn>,
}

impl ChangeMapper {
    /// Each table's batches carry its shape's columns and no others.
    pub fn new(tables: Vec<(TableInfo, TableShape)>, slot: String) -> Self {
        let tables = tables
            .into_iter()
            .map(|(table, shape)| Tracked {
                builder: ChangeBatchBuilder::new(&shape.columns, &shape.key),
                omitted: Vec::new(),
                table,
                shape,
                form: None,
                check: Check::Done,
            })
            .collect();
        ChangeMapper {
            tables,
            slot,
            txn: None,
        }
    }

    /// A followed table that must be compared with the catalog, with `check`,
    /// before what was mapped goes out. The first row after every Relation
    /// message of a followed table asks for it. Such a message holds names and
    /// types only, so it can look like the one before it although a column was
    /// dropped and another took its name, or although the key is another one.
    /// Postgres sends one when it first streams a table and after it forgot what
    /// it knew of it, as after an `ALTER TABLE`, and so not often.
    pub fn unchecked(&self) -> Option<Unchecked<'_>> {
        let table = self.tables.iter().find(|table| table.check == Check::Now)?;
        Some(Unchecked {
            table: &table.table,
            xid: self.txn.as_ref().map(|txn| txn.xid),
        })
    }

    /// Compares the table with relation id `oid` with `now`, which the catalog
    /// has for it: its name, the columns that are read, and its key. It may be
    /// ahead of the stream, and show a change the stream has yet to come to: that
    /// one would stop the run too.
    pub fn check(&mut self, oid: u32, now: Option<&TableNow>) -> Result<(), StreamError> {
        let Some(tracked) = find(&mut self.tables, oid) else {
            return Ok(());
        };
        let info = &tracked.table;
        let (table, slot) = (info.table.clone(), self.slot.clone());
        let Some(now) = now else {
            return Err(StreamError::TableReplaced { table, slot });
        };
        let changed = tracked.shape.columns.iter().find(|column| {
            let before = info.columns.iter().find(|c| c.name == column.name);
            let mut columns = now.columns.iter();
            let now = columns.find(|(name, _)| *name == column.name);
            before.map(CatalogColumn::id) != now.map(|(_, id)| *id)
        });
        if let Some(column) = changed {
            let column = column.name.clone();
            return Err(StreamError::ColumnChanged {
                table,
                column,
                slot,
            });
        }
        if let Some(now) = changed_key(info, now.key.as_ref()) {
            return Err(StreamError::KeyReplaced {
                table,
                before: info.key.clone(),
                now,
                slot,
            });
        }
        tracked.check = Check::Done;
        Ok(())
    }

    /// Maps one replication event, adding what it gives to `out`.
    pub fn on_event(
        &mut self,
        event: ReplicationEvent,
        out: &mut VecDeque<SourceEvent>,
    ) -> Result<(), StreamError> {
        match event {
            // A transaction is placed at the start of its commit record.
            ReplicationEvent::Begin {
                final_lsn,
                xid,
                commit_time_micros,
            } => {
                if let Some(txn) = &self.txn {
                    return Err(decode(
                        txn.commit,
                        "a transaction began before the one before it committed",
                    ));
                }
                self.txn = Some(Txn {
                    xid,
                    commit: lsn::position(final_lsn.0),
                    committed_at: pg_time(commit_time_micros),
                    begun: false,
                });
            }
            ReplicationEvent::XLogData {
                wal_start, data, ..
            } => {
                let at = self
                    .txn
                    .as_ref()
                    .map_or(lsn::position(wal_start.0), |txn| txn.commit);
                let message = pgoutput::decode(&data).map_err(|detail| decode(at, detail))?;
                self.on_message(message, at, out)?;
            }
            ReplicationEvent::Commit {
                end_lsn,
                commit_time_micros,
                ..
            } => {
                for table in &mut self.tables {
                    table.flush(out);
                }
                let end = lsn::position(end_lsn.0);
                out.push_back(match self.txn.take() {
                    Some(Txn { begun: true, .. }) => SourceEvent::Commit {
                        end,
                        committed_at: pg_time(commit_time_micros),
                    },
                    _ => SourceEvent::Progress { position: end },
                });
            }
            ReplicationEvent::KeepAlive { wal_end, .. } => {
                if self.txn.is_none() && wal_end.0 > 0 {
                    out.push_back(SourceEvent::Progress {
                        position: lsn::position(wal_end.0),
                    });
                }
            }
            ReplicationEvent::Message { .. } | ReplicationEvent::StoppedAt { .. } => {}
        }
        Ok(())
    }

    /// The models read tables by name, and the stream follows them by relation
    /// id. A migration can part the two: `ALTER TABLE orders RENAME TO
    /// orders_old`, then `ALTER TABLE orders_new RENAME TO orders`. The copy
    /// would go on with the old table's changes, and miss the new one's.
    fn check_name(&self, relation: &Relation) -> Result<(), StreamError> {
        let replaced = self
            .tables
            .iter()
            .map(|tracked| &tracked.table)
            .find(|info| {
                let TableName { schema, name } = &info.table;
                let named = *schema == relation.namespace && *name == relation.name;
                named != (info.oid == relation.id)
            });
        match replaced {
            None => Ok(()),
            Some(info) => Err(StreamError::TableReplaced {
                table: info.table.clone(),
                slot: self.slot.clone(),
            }),
        }
    }

    /// A pgoutput message. `at` is where errors place it: the transaction's
    /// commit, or the message's own position outside a transaction.
    fn on_message(
        &mut self,
        message: Message,
        at: Position,
        out: &mut VecDeque<SourceEvent>,
    ) -> Result<(), StreamError> {
        match message {
            Message::Relation(relation) => {
                self.check_name(&relation)?;
                match find(&mut self.tables, relation.id) {
                    Some(table) => table.follow(&relation, &self.slot),
                    None => Ok(()),
                }
            }
            Message::Insert { rel, new } => {
                let Some(table) = find(&mut self.tables, rel) else {
                    return Ok(());
                };
                let new = table.pick(&new, at)?;
                let row = table.row(&new, false, at)?;
                // An insert that leaves a value out was an update. With a row filter in the
                // publication, Postgres sends an update as an insert when it brings a row
                // into the filter. The startup checks refuse a filter, but one can be added
                // later. The row is not new, so it is no `Insert`: one without a `Delete` right
                // before it has all its values.
                let op = match row.omitted[..] {
                    [] => Op::Insert,
                    _ => Op::Upsert,
                };
                begin(&mut self.txn, at, out)?;
                table.push(op, &row, out);
                Ok(())
            }
            Message::Update { rel, old, new } => {
                let Some(table) = find(&mut self.tables, rel) else {
                    return Ok(());
                };
                let mut new = table.pick(&new, at)?;
                let (old, whole) = match &old {
                    Some(OldTuple::Full(old)) => (Some(table.pick(old, at)?), true),
                    Some(OldTuple::Key(old)) => (Some(table.pick(old, at)?), false),
                    None => (None, false),
                };
                // A value left out of the new row is taken from the old one. An old key has
                // NULLs for the other columns, whatever their values are.
                if let Some(old) = &old {
                    for (column, value) in new.iter_mut().enumerate() {
                        let known = whole || table.shape.key.contains(&column);
                        if known && **value == Datum::Unchanged {
                            *value = old[column];
                        }
                    }
                }
                // the old row, when the update moved it to another key
                let moved = old.filter(|old| table.shape.key.iter().any(|&k| old[k] != new[k]));
                let deleted = match &moved {
                    Some(old) => Some(table.row(old, true, at)?),
                    None => None,
                };
                let row = table.row(&new, false, at)?;
                begin(&mut self.txn, at, out)?;
                match deleted {
                    Some(deleted) => table.push_moved(&deleted, &row, out),
                    None => table.push(Op::Upsert, &row, out),
                }
                Ok(())
            }
            Message::Delete {
                rel,
                old: OldTuple::Key(old) | OldTuple::Full(old),
            } => {
                let Some(table) = find(&mut self.tables, rel) else {
                    return Ok(());
                };
                let old = table.pick(&old, at)?;
                let row = table.row(&old, true, at)?;
                begin(&mut self.txn, at, out)?;
                table.push(Op::Delete, &row, out);
                Ok(())
            }
            Message::Truncate { rels } => {
                for rel in rels {
                    let Some(table) = find(&mut self.tables, rel) else {
                        continue;
                    };
                    begin(&mut self.txn, at, out)?;
                    table.flush(out);
                    out.push_back(SourceEvent::Truncate {
                        table: table.shape.table.clone(),
                    });
                }
                Ok(())
            }
            // types and origins
            _ => Ok(()),
        }
    }
}

/// What a table's key has become, unless it is the one it was.
fn changed_key(info: &TableInfo, now: Option<&KeyNow>) -> Option<NewKey> {
    let Some(now) = now else {
        return Some(NewKey::Gone);
    };
    let number = |name: &String| {
        let column = info.columns.iter().find(|column| column.name == *name);
        column.map(|column| column.number)
    };
    if !info
        .key
        .iter()
        .map(number)
        .eq(now.numbers.iter().copied().map(Some))
    {
        return Some(NewKey::Columns(now.names.clone()));
    }
    now.deferrable.then_some(NewKey::Deferrable)
}

/// The followed table with relation id `oid`.
fn find(tables: &mut [Tracked], oid: u32) -> Option<&mut Tracked> {
    tables.iter_mut().find(|tracked| tracked.table.oid == oid)
}

impl Tracked {
    /// Takes the form of the table's later rows from a Relation message,
    /// which Postgres also repeats. The key's columns must still be in the
    /// table's replica identity: an old row holds only the identity's
    /// columns, so with the key outside it, a change cannot be tied to the
    /// row it replaces. They, and the others the shape names, must be as the
    /// catalog had them, and in its order:
    /// renames can swap two columns of one type, and a column can be dropped
    /// and added back, and only the order tells. Other columns may come, go,
    /// and stand anywhere.
    fn follow(&mut self, relation: &Relation, slot: &str) -> Result<(), StreamError> {
        let catalog = |name: &str| self.table.columns.iter().find(|c| c.name == name);
        let place = |name: &str| relation.columns.iter().position(|c| c.name == name);
        for name in &self.table.key {
            // with `FULL`, Postgres flags every column
            let kept = place(name).is_some_and(|i| {
                let now = &relation.columns[i];
                now.is_key && catalog(name).is_some_and(|c| c.type_oid == now.type_oid)
            });
            if !kept {
                return Err(StreamError::KeyChanged {
                    table: self.table.table.clone(),
                    column: name.clone(),
                    slot: slot.to_string(),
                });
            }
        }
        let changed = |column: &str| StreamError::ColumnChanged {
            table: self.table.table.clone(),
            column: column.to_string(),
            slot: slot.to_string(),
        };
        let places = self
            .shape
            .columns
            .iter()
            .map(|column| {
                let known = catalog(&column.name);
                place(&column.name)
                    .filter(|&i| {
                        let now = &relation.columns[i];
                        known.is_some_and(|known| {
                            (known.type_oid, known.type_mod) == (now.type_oid, now.type_mod)
                        })
                    })
                    .ok_or_else(|| changed(&column.name))
            })
            .collect::<Result<Vec<_>, _>>()?;
        // the first column that a later one of the shape now stands before
        let misplaced =
            (0..places.len()).find(|&i| places[i + 1..].iter().any(|&later| later < places[i]));
        if let Some(i) = misplaced {
            return Err(changed(&self.shape.columns[i].name));
        }
        self.form = Some(Form {
            width: relation.columns.len(),
            places,
        });
        self.check = Check::AtItsNextRow;
        Ok(())
    }

    /// The shape's values of a row. Postgres sends a table's Relation message
    /// before its first change, so a row without one cannot be read.
    fn pick<'a>(&self, datums: &'a [Datum], at: Position) -> Result<Vec<&'a Datum>, StreamError> {
        let table = &self.shape.table;
        let form = self.form.as_ref().ok_or_else(|| {
            decode(
                at,
                format!("a change to {table} came before its Relation message"),
            )
        })?;
        if datums.len() != form.width {
            return Err(decode(
                at,
                format!(
                    "a change to {table} has {} values, but its Relation message names {} columns",
                    datums.len(),
                    form.width
                ),
            ));
        }
        Ok(form.places.iter().map(|&place| &datums[place]).collect())
    }

    /// One value per column of the shape, each of its column's kind, from
    /// what `pick` gave. With `key_only`, values outside the key are `Null`.
    fn row<'a>(
        &self,
        datums: &[&'a Datum],
        key_only: bool,
        at: Position,
    ) -> Result<Row<'a>, StreamError> {
        let table = &self.shape.table;
        let mut omitted = Vec::new();
        let values = self
            .shape
            .columns
            .iter()
            .zip(datums)
            .enumerate()
            .map(|(index, (column, &datum))| {
                let in_key = self.shape.key.contains(&index);
                if key_only && !in_key {
                    return Ok(ValueRef::Null);
                }
                value(datum, column).or_else(|bad| match bad {
                    Bad::Missing if !in_key => {
                        omitted.push(index);
                        Ok(ValueRef::Null)
                    }
                    Bad::Missing => Err(StreamError::KeyLeftOut {
                        table: table.clone(),
                        column: column.name.clone(),
                        position: at,
                    }),
                    Bad::Text(Unreadable::NoPlace(what)) => Err(StreamError::NoPlace {
                        table: Box::new(table.clone()),
                        column: column.name.clone(),
                        what,
                        position: Some(at),
                    }),
                    Bad::Text(Unreadable::Not(what)) => Err(decode(
                        at,
                        format!(
                            "the value of column {} of {table} is not {what}",
                            column.name
                        ),
                    )),
                })
            })
            .collect::<Result<_, _>>()?;
        Ok(Row { values, omitted })
    }

    /// Adds a row. A full batch goes out as `Changes`.
    fn push(&mut self, op: Op, row: &Row, out: &mut VecDeque<SourceEvent>) {
        if self.check == Check::AtItsNextRow {
            self.check = Check::Now;
        }
        let place = self.builder.len();
        self.omitted
            .extend(row.omitted.iter().map(|&column| (place, column)));
        self.builder.push(op, &row.values);
        if self.builder.len() >= BATCH_ROWS {
            self.flush(out);
        }
    }

    /// Adds the two changes of a row that has another key now, both in one batch.
    fn push_moved(&mut self, deleted: &Row, row: &Row, out: &mut VecDeque<SourceEvent>) {
        if self.builder.len() + 2 > BATCH_ROWS {
            self.flush(out);
        }
        self.push(Op::Delete, deleted, out);
        self.push(Op::Insert, row, out);
    }

    /// Sends the rows not yet sent.
    fn flush(&mut self, out: &mut VecDeque<SourceEvent>) {
        if !self.builder.is_empty() {
            out.push_back(SourceEvent::Changes(SourceChanges {
                batch: self.builder.finish(&self.shape.table),
                omitted: std::mem::take(&mut self.omitted),
            }));
        }
    }
}

/// Sends the transaction's `Begin`, once, before its first event.
fn begin(
    txn: &mut Option<Txn>,
    at: Position,
    out: &mut VecDeque<SourceEvent>,
) -> Result<(), StreamError> {
    let txn = txn
        .as_mut()
        .ok_or_else(|| decode(at, "a change arrived outside a transaction"))?;
    if !txn.begun {
        txn.begun = true;
        out.push_back(SourceEvent::Begin {
            commit: txn.commit,
            committed_at: txn.committed_at,
            id: transaction_id(txn.xid),
        });
    }
    Ok(())
}

/// What the source calls the transaction `xid`.
fn transaction_id(xid: u32) -> TransactionId {
    TransactionId(xid.to_be_bytes().to_vec())
}

/// The transaction that `transaction_id` gave this name. `None` for a name of another form.
pub(super) fn xid(id: &TransactionId) -> Option<u32> {
    Some(u32::from_be_bytes(id.0[..].try_into().ok()?))
}

fn decode(position: Position, detail: impl Into<String>) -> StreamError {
    StreamError::Decode {
        position,
        detail: detail.into(),
    }
}

/// Why a datum gives no value. Never holds the datum itself.
enum Bad {
    /// Postgres left the value out.
    Missing,
    /// Its text is not one that a batch holds.
    Text(Unreadable),
}

/// A datum in its column's kind.
fn value<'a>(datum: &'a Datum, column: &ColumnSpec) -> Result<ValueRef<'a>, Bad> {
    let bytes = match datum {
        Datum::Null => return Ok(ValueRef::Null),
        Datum::Unchanged => return Err(Bad::Missing),
        Datum::Text(bytes) => bytes,
    };
    let text = std::str::from_utf8(bytes).map_err(|_| Unreadable::Not("UTF-8 text"));
    text.and_then(|text| written::read(text, column.kind, column.size))
        .map_err(Bad::Text)
}

/// The kind of a column's values, by the oid of the type under its domains.
pub(super) fn kind(type_oid: u32, is_enum: bool) -> ValueKind {
    match type_oid {
        _ if is_enum => ValueKind::Enum,
        16 => ValueKind::Boolean,
        17 => ValueKind::Bytes,
        20 => ValueKind::Int64,
        21 => ValueKind::Int16,
        23 => ValueKind::Int32,
        25 | 1043 => ValueKind::Text,
        114 | 3802 => ValueKind::Json,
        700 => ValueKind::Float32,
        701 => ValueKind::Float64,
        1042 => ValueKind::Char,
        1082 => ValueKind::Date,
        1083 => ValueKind::Time,
        1114 => ValueKind::Timestamp,
        1184 => ValueKind::TimestampTz,
        1700 => ValueKind::Numeric,
        2950 => ValueKind::Uuid,
        _ => ValueKind::Other,
    }
}

/// A Postgres timestamp, in microseconds since 2000-01-01.
fn pg_time(micros: i64) -> SystemTime {
    let unix = micros.saturating_add(PG_EPOCH_MICROS);
    let offset = Duration::from_micros(unix.unsigned_abs());
    if unix >= 0 {
        UNIX_EPOCH + offset
    } else {
        UNIX_EPOCH - offset
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use arrow_schema::DataType;
    use bytes::Bytes;
    use pgwire_replication::Lsn;

    use super::*;
    use crate::change::{ChangeBatch, Op, ValueRef};
    use crate::source::postgres::checks::{ColumnId, Generated};
    use crate::source::postgres::pgoutput::RelColumn;
    use crate::source::postgres::pgoutput::test_encode::{self as enc, UNCHANGED};

    const OID: u32 = 16385;
    const OTHER: u32 = 16400;
    /// 2026-12-09 14:03:11.204517 UTC, in microseconds since 2000-01-01.
    const COMMIT_TIME: i64 = 850_140_191_204_517;
    /// The same time, in microseconds since 1970-01-01.
    const COMMIT_TIME_UNIX: u64 = 1_796_824_991_204_517;
    /// A table nobody follows.
    const UNFOLLOWED: u32 = 16999;
    /// Table `t`'s columns: `id int8` (the key), `name text`, `n int4`.
    const COLUMNS: &[(&str, u32)] = &[("id", 20), ("name", 25), ("n", 23)];

    fn table() -> TableInfo {
        table_with(COLUMNS, &["id"])
    }

    /// Table `public.t`, as the startup checks would find it.
    fn declared(type_oid: u32) -> &'static str {
        match type_oid {
            20 => "bigint",
            23 => "integer",
            25 => "text",
            _ => "unknown",
        }
    }

    fn table_with(columns: &[(&str, u32)], key: &[&str]) -> TableInfo {
        TableInfo {
            table: TableName::parse("public.t").unwrap(),
            oid: OID,
            columns: (1..)
                .zip(columns)
                .map(|(number, (name, type_oid))| CatalogColumn {
                    number,
                    name: name.to_string(),
                    type_oid: *type_oid,
                    type_mod: -1,
                    declared: declared(*type_oid).to_string(),
                    builtin: true,
                    large: false,
                    base_type_oid: *type_oid,
                    base_type_mod: -1,
                    composite: false,
                    is_enum: false,
                    casts_to_text: true,
                    own_type: None,
                    collation: None,
                    generated: Generated::No,
                    operators: Default::default(),
                    operator_schemas: Vec::new(),
                })
                .collect(),
            key: key.iter().map(|name| name.to_string()).collect(),
            identity_index: None,
            full: true,
            children: Vec::new(),
            estimated_rows: None,
        }
    }

    /// The shape for a model of every column.
    fn shape_of(table: &TableInfo) -> TableShape {
        let place = |name: &String| table.columns.iter().position(|c| c.name == *name);
        TableShape {
            table: table.table.clone(),
            columns: table.columns.iter().map(CatalogColumn::spec).collect(),
            key: table.key.iter().filter_map(place).collect(),
        }
    }

    fn xlog(data: Bytes) -> ReplicationEvent {
        ReplicationEvent::XLogData {
            wal_start: Lsn(0x18),
            wal_end: Lsn(0),
            server_time_micros: 0,
            data,
        }
    }

    /// A Relation message for `oid` with `columns`, `id` its key.
    fn relation_for(oid: u32, columns: &[(&str, u32)]) -> ReplicationEvent {
        relation_keyed(oid, columns, &["id"])
    }

    /// A Relation message that flags the columns in `keys` as the table's
    /// replica identity.
    fn relation_keyed(oid: u32, columns: &[(&str, u32)], keys: &[&str]) -> ReplicationEvent {
        let columns: Vec<RelColumn> = columns
            .iter()
            .map(|(name, type_oid)| RelColumn {
                name: name.to_string(),
                type_oid: *type_oid,
                type_mod: -1,
                is_key: keys.contains(name),
            })
            .collect();
        let name = match oid {
            OID => "t",
            OTHER => "u",
            _ => "x",
        };
        xlog(enc::relation(oid, "public", name, b'f', &columns))
    }

    fn relation() -> ReplicationEvent {
        relation_for(OID, COLUMNS)
    }

    fn insert(values: &[Option<&str>]) -> ReplicationEvent {
        xlog(enc::insert(OID, values))
    }

    fn begin(final_lsn: u64) -> ReplicationEvent {
        ReplicationEvent::Begin {
            final_lsn: Lsn(final_lsn),
            xid: 700,
            commit_time_micros: COMMIT_TIME,
        }
    }

    fn commit(lsn: u64, end_lsn: u64) -> ReplicationEvent {
        ReplicationEvent::Commit {
            lsn: Lsn(lsn),
            end_lsn: Lsn(end_lsn),
            commit_time_micros: COMMIT_TIME,
        }
    }

    fn keepalive(wal_end: u64) -> ReplicationEvent {
        ReplicationEvent::KeepAlive {
            wal_end: Lsn(wal_end),
            reply_requested: false,
            server_time_micros: 0,
        }
    }

    /// `table`'s shape with only the columns named, in table order.
    fn reading(table: &TableInfo, names: &[&str]) -> TableShape {
        let mut info = table.clone();
        info.columns
            .retain(|column| names.contains(&column.name.as_str()));
        shape_of(&info)
    }

    /// Table `public.u`, the second of two, with the columns of `t`.
    fn second_table() -> TableInfo {
        TableInfo {
            table: TableName::parse("public.u").unwrap(),
            oid: OTHER,
            ..table()
        }
    }

    /// Feeds `events` to a mapper for every column of `table` and returns
    /// what came out.
    fn map(
        table: TableInfo,
        events: Vec<ReplicationEvent>,
    ) -> Result<Vec<SourceEvent>, StreamError> {
        let shape = shape_of(&table);
        map_tables(vec![(table, shape)], events)
    }

    fn map_tables(
        tables: Vec<(TableInfo, TableShape)>,
        events: Vec<ReplicationEvent>,
    ) -> Result<Vec<SourceEvent>, StreamError> {
        let mut mapper = ChangeMapper::new(tables, "slot_a".to_string());
        let mut out = VecDeque::new();
        for event in events {
            mapper.on_event(event, &mut out)?;
        }
        Ok(out.into())
    }

    /// Each event as a line: `begin 0/10`, `changes: upsert 1 "a" null;
    /// delete 2 null null`, `truncate public.t`, `commit 0/20`, `progress 0/30`. Changes
    /// that leave values out end with these: ` omitting [(0, 2)]`.
    fn show(events: &[SourceEvent]) -> Vec<String> {
        events
            .iter()
            .map(|event| match event {
                SourceEvent::Begin { commit, .. } => format!("begin {}", lsn::show(*commit)),
                SourceEvent::Changes(SourceChanges { batch, omitted }) => {
                    let rows: Vec<String> = (0..batch.num_rows())
                        .map(|row| {
                            let op = match batch.op(row) {
                                Op::Upsert => "upsert",
                                Op::Insert => "insert",
                                Op::Delete => "delete",
                            };
                            let values: Vec<String> = (0..batch.columns().len())
                                .map(|column| match batch.value(column, row) {
                                    ValueRef::Text(v) => format!("{v:?}"),
                                    v => written::write(&v).map_or("null".into(), Into::into),
                                })
                                .collect();
                            format!("{op} {}", values.join(" "))
                        })
                        .collect();
                    let omitting = match &omitted[..] {
                        [] => String::new(),
                        omitted => format!(" omitting {omitted:?}"),
                    };
                    format!("changes: {}{omitting}", rows.join("; "))
                }
                SourceEvent::Truncate { table } => format!("truncate {table}"),
                SourceEvent::Commit { end, .. } => format!("commit {}", lsn::show(*end)),
                SourceEvent::Progress { position } => format!("progress {}", lsn::show(*position)),
            })
            .collect()
    }

    fn changes(event: &SourceEvent) -> &SourceChanges {
        match event {
            SourceEvent::Changes(changes) => changes,
            other => panic!(
                "expected changes, got {:?}",
                show(std::slice::from_ref(other))
            ),
        }
    }

    fn batch(event: &SourceEvent) -> &ChangeBatch {
        &changes(event).batch
    }

    #[test]
    fn an_insert_becomes_begin_changes_commit() {
        let events = map(
            table(),
            vec![
                begin(0x10),
                relation(),
                insert(&[Some("1"), Some("a"), Some("5")]),
                commit(0x10, 0x20),
            ],
        )
        .unwrap();
        assert_eq!(
            show(&events),
            ["begin 0/10", r#"changes: insert 1 "a" 5"#, "commit 0/20"]
        );
        let at = UNIX_EPOCH + Duration::from_micros(COMMIT_TIME_UNIX);
        assert!(
            matches!(events[0], SourceEvent::Begin { committed_at, .. } if committed_at == at),
            "{:?}",
            events[0]
        );
        assert!(
            matches!(events[2], SourceEvent::Commit { committed_at, .. } if committed_at == at),
            "{:?}",
            events[2]
        );
        let batch = batch(&events[1]);
        assert_eq!(batch.table.to_string(), "public.t");
        assert_eq!(batch.columns(), ["id", "name", "n"]);
        assert_eq!(batch.key(), [0]);
    }

    #[test]
    fn an_update_that_keeps_the_key_is_one_upsert() {
        let events = map(
            table(),
            vec![
                begin(0x10),
                relation(),
                // default identity: no old row
                xlog(enc::update(OID, None, &[Some("1"), Some("b"), Some("6")])),
                // FULL: the whole old row
                xlog(enc::update(
                    OID,
                    Some((b'O', &[Some("1"), Some("b"), Some("6")])),
                    &[Some("1"), Some("c"), None],
                )),
                // an old key equal to the new one
                xlog(enc::update(
                    OID,
                    Some((b'K', &[Some("1"), None, None])),
                    &[Some("1"), Some("d"), Some("7")],
                )),
                commit(0x10, 0x20),
            ],
        )
        .unwrap();
        assert_eq!(
            show(&events),
            [
                "begin 0/10",
                r#"changes: upsert 1 "b" 6; upsert 1 "c" null; upsert 1 "d" 7"#,
                "commit 0/20"
            ]
        );
    }

    #[test]
    fn an_update_that_changes_the_key_is_a_delete_then_an_insert() {
        let key_only: &[Option<&str>] = &[Some("1"), None, None];
        let full_row: &[Option<&str>] = &[Some("1"), Some("a"), Some("5")];
        for (tag, old) in [(b'K', key_only), (b'O', full_row)] {
            let events = map(
                table(),
                vec![
                    begin(0x10),
                    relation(),
                    xlog(enc::update(
                        OID,
                        Some((tag, old)),
                        &[Some("2"), Some("a"), Some("5")],
                    )),
                    commit(0x10, 0x20),
                ],
            )
            .unwrap();
            assert_eq!(
                show(&events),
                [
                    "begin 0/10",
                    r#"changes: delete 1 null null; insert 2 "a" 5"#,
                    "commit 0/20"
                ],
                "old tuple {}",
                char::from(tag)
            );
        }
    }

    #[test]
    fn a_full_old_row_leaves_nothing_omitted() {
        let events = map(
            table(),
            vec![
                begin(0x10),
                relation(),
                xlog(enc::update(
                    OID,
                    Some((b'O', &[Some("1"), Some("big"), Some("5")])),
                    &[Some("1"), Some(UNCHANGED), Some("6")],
                )),
                // with a key change too
                xlog(enc::update(
                    OID,
                    Some((b'O', &[Some("1"), Some("big"), Some("6")])),
                    &[Some("2"), Some(UNCHANGED), Some("6")],
                )),
                commit(0x10, 0x20),
            ],
        )
        .unwrap();
        assert_eq!(
            show(&events),
            [
                "begin 0/10",
                r#"changes: upsert 1 "big" 6; delete 1 null null; insert 2 "big" 6"#,
                "commit 0/20"
            ]
        );
    }

    /// An old row that leaves a value out itself has nothing to give for it.
    #[test]
    fn a_value_that_the_full_old_row_leaves_out_too_stays_omitted() {
        let old: &[Option<&str>] = &[Some("1"), Some(UNCHANGED), Some("5")];
        let events = map(
            table(),
            vec![
                begin(0x10),
                relation(),
                xlog(enc::update(
                    OID,
                    Some((b'O', old)),
                    &[Some("1"), Some(UNCHANGED), Some(UNCHANGED)],
                )),
                // with a key change too
                xlog(enc::update(
                    OID,
                    Some((b'O', old)),
                    &[Some("2"), Some(UNCHANGED), Some("6")],
                )),
                commit(0x10, 0x20),
            ],
        )
        .unwrap();
        assert_eq!(
            show(&events),
            [
                "begin 0/10",
                "changes: upsert 1 null 5; delete 1 null null; insert 2 null 6 omitting [(0, 1), (2, 1)]",
                "commit 0/20"
            ]
        );
    }

    #[test]
    fn an_omitted_value_is_named_by_row_and_column() {
        let old_key: &[Option<&str>] = &[Some("1"), None, None];
        let events = map(
            table(),
            vec![
                begin(0x10),
                relation(),
                insert(&[Some("1"), Some("a"), Some("5")]),
                // no old row
                xlog(enc::update(
                    OID,
                    None,
                    &[Some("1"), Some(UNCHANGED), Some("6")],
                )),
                // an old key: its other values are NULLs that say nothing
                xlog(enc::update(
                    OID,
                    Some((b'K', old_key)),
                    &[Some("1"), Some(UNCHANGED), Some("7")],
                )),
                // with another key, and two values left out
                xlog(enc::update(
                    OID,
                    Some((b'K', old_key)),
                    &[Some("2"), Some(UNCHANGED), Some(UNCHANGED)],
                )),
                // a real NULL
                xlog(enc::update(OID, None, &[Some("3"), None, Some("6")])),
                commit(0x10, 0x20),
            ],
        )
        .unwrap();
        assert_eq!(
            show(&events),
            [
                "begin 0/10",
                r#"changes: insert 1 "a" 5; upsert 1 null 6; upsert 1 null 7; delete 1 null null; insert 2 null null; upsert 3 null 6 omitting [(1, 1), (2, 1), (4, 1), (4, 2)]"#,
                "commit 0/20"
            ]
        );
    }

    /// Whatever ends a batch ends its list too: a truncate, a commit, or the limit. A new
    /// Relation message ends neither.
    #[test]
    fn omitted_values_are_numbered_within_their_own_batch() {
        let update = |oid, id: &str| {
            let new = [Some(id), Some(UNCHANGED), Some("6")];
            xlog(enc::update(oid, None, &new))
        };
        let (t, u) = (table(), second_table());
        let tables = vec![(t.clone(), shape_of(&t)), (u.clone(), shape_of(&u))];
        let events = map_tables(
            tables,
            vec![
                begin(0x10),
                relation(),
                relation_for(OTHER, COLUMNS),
                insert(&[Some("1"), Some("a"), Some("5")]),
                update(OID, "1"),
                update(OTHER, "7"),
                xlog(enc::truncate(&[OID])),
                update(OID, "2"),
                // a column that no model reads came first
                relation_for(OID, &[("x", 25), ("id", 20), ("name", 25), ("n", 23)]),
                xlog(enc::update(
                    OID,
                    None,
                    &[Some(UNCHANGED), Some("3"), Some(UNCHANGED), Some("6")],
                )),
                commit(0x10, 0x20),
                begin(0x30),
                xlog(enc::update(
                    OID,
                    None,
                    &[Some("x"), Some("4"), Some("d"), Some(UNCHANGED)],
                )),
                commit(0x30, 0x40),
            ],
        )
        .unwrap();
        assert_eq!(
            show(&events),
            [
                "begin 0/10",
                r#"changes: insert 1 "a" 5; upsert 1 null 6 omitting [(1, 1)]"#,
                "truncate public.t",
                "changes: upsert 2 null 6; upsert 3 null 6 omitting [(0, 1), (1, 1)]",
                "changes: upsert 7 null 6 omitting [(0, 1)]",
                "commit 0/20",
                "begin 0/30",
                r#"changes: upsert 4 "d" null omitting [(0, 2)]"#,
                "commit 0/40"
            ]
        );

        let mut events = vec![begin(0x10), relation()];
        events.extend((0..1500).map(|id| update(OID, &id.to_string())));
        events.push(commit(0x10, 0x20));
        let events = map(table(), events).unwrap();
        assert_eq!(events.len(), 4);
        for (event, rows) in [(&events[1], 1024), (&events[2], 476)] {
            assert_eq!(batch(event).num_rows(), rows);
            let omitted: Vec<_> = (0..rows).map(|row| (row, 1)).collect();
            assert_eq!(changes(event).omitted, omitted);
        }
    }

    /// Of a row that an update brings into a publication's row filter, Postgres sends an
    /// insert. One that is whole is a new row.
    #[test]
    fn an_insert_that_leaves_a_value_out_is_an_upsert() {
        let events = map(
            table(),
            vec![
                begin(0x10),
                relation(),
                insert(&[Some("1"), Some("a"), Some("5")]),
                insert(&[Some("2"), Some(UNCHANGED), Some("6")]),
                insert(&[Some("3"), None, Some("7")]),
                commit(0x10, 0x20),
            ],
        )
        .unwrap();
        assert_eq!(
            show(&events[1..2]),
            [r#"changes: insert 1 "a" 5; upsert 2 null 6; insert 3 null 7 omitting [(1, 1)]"#]
        );
    }

    /// Postgres sends the old key with an update that leaves a large key value out. Only
    /// a key that differs from it is another one.
    #[test]
    fn an_unchanged_key_is_taken_from_the_old_one_and_does_not_move_the_row() {
        let columns = &[("code", 25), ("region", 23), ("n", 23), ("note", 25)];
        let relation = || relation_keyed(OID, columns, &["code", "region"]);
        let map = |events: Vec<ReplicationEvent>| {
            let events = [
                vec![begin(0x10), relation()],
                events,
                vec![commit(0x10, 0x20)],
            ]
            .concat();
            let events = map(table_with(columns, &["region", "code"]), events).unwrap();
            show(&events[1..events.len() - 1])
        };
        let update = |tag, new: &[Option<&str>]| {
            let note = (tag == b'O').then_some("note");
            let n = (tag == b'O').then_some("5");
            let old = [Some("large"), Some("1"), n, note];
            xlog(enc::update(OID, Some((tag, &old)), new))
        };
        for tag in *b"KO" {
            let events = map(vec![
                update(tag, &[Some(UNCHANGED), Some("1"), Some("6"), Some("a")]),
                // the other column of the key changed
                update(tag, &[Some(UNCHANGED), Some("2"), Some("7"), Some("b")]),
            ]);
            assert_eq!(
                events,
                [
                    r#"changes: upsert "large" 1 6 "a"; delete "large" 1 null null; insert "large" 2 7 "b""#
                ],
                "old tuple {}",
                char::from(tag)
            );
        }
        // another value left out beside it is not in the old key
        let events = map(vec![update(
            b'K',
            &[Some(UNCHANGED), Some("1"), Some("6"), Some(UNCHANGED)],
        )]);
        assert_eq!(
            events,
            [r#"changes: upsert "large" 1 6 null omitting [(0, 3)]"#]
        );
    }

    #[test]
    fn a_key_left_out_without_the_old_one_is_r2() {
        let new = &[Some(UNCHANGED), Some("6")];
        for change in [
            enc::update(OID, None, new),
            // an old one that leaves it out too
            enc::update(OID, Some((b'K', &[Some(UNCHANGED), None])), new),
            // which leaves open whether the new key is another one
            enc::update(
                OID,
                Some((b'K', &[Some(UNCHANGED), None])),
                &[Some("a"), Some("6")],
            ),
            enc::insert(OID, new),
            enc::delete(OID, b'K', &[Some(UNCHANGED), None]),
        ] {
            let columns = &[("code", 25), ("n", 23)];
            let error = map(
                table_with(columns, &["code"]),
                vec![
                    begin(0x16B3748),
                    relation_keyed(OID, columns, &["code"]),
                    xlog(change),
                ],
            )
            .unwrap_err();
            let StreamError::KeyLeftOut {
                table,
                column,
                position,
            } = &error
            else {
                panic!("{error:?}");
            };
            assert_eq!(table.to_string(), "public.t");
            assert_eq!(column, "code");
            assert_eq!(*position, lsn::position(0x16B3748));
        }
    }

    /// The `Delete` of a moved row says which one its `Insert` was, so they stay together.
    #[test]
    fn a_moved_row_is_never_split_between_batches() {
        for (before, sizes) in [(1023, &[1023, 2][..]), (1022, &[1024]), (1024, &[1024, 2])] {
            let mut events = vec![begin(0x10), relation()];
            for id in 0..before {
                let id = id.to_string();
                events.push(insert(&[Some(id.as_str()), None, None]));
            }
            events.push(xlog(enc::update(
                OID,
                Some((b'K', &[Some("1"), None, None])),
                &[Some("5000"), Some(UNCHANGED), Some("6")],
            )));
            events.push(commit(0x10, 0x20));
            let events = map(table(), events).unwrap();
            let sent: Vec<&SourceChanges> =
                events[1..events.len() - 1].iter().map(changes).collect();
            let rows: Vec<usize> = sent.iter().map(|sent| sent.batch.num_rows()).collect();
            assert_eq!(rows, sizes, "after {before} rows");
            let (last, others) = sent.split_last().unwrap();
            let end = last.batch.num_rows();
            assert_eq!(last.batch.op(end - 2), Op::Delete);
            assert_eq!(last.batch.value(0, end - 2), ValueRef::Int(1));
            assert_eq!(last.batch.op(end - 1), Op::Insert);
            assert_eq!(last.batch.value(0, end - 1), ValueRef::Int(5000));
            assert_eq!(last.omitted, [(end - 1, 1)]);
            assert!(others.iter().all(|sent| sent.omitted.is_empty()));
        }
    }

    #[test]
    fn a_transaction_carries_its_xid() {
        let begin = ReplicationEvent::Begin {
            final_lsn: Lsn(0x10),
            xid: 0x0102_03F4,
            commit_time_micros: COMMIT_TIME,
        };
        let row = insert(&[Some("1"), None, None]);
        let events = map(table(), vec![begin, relation(), row, commit(0x10, 0x20)]).unwrap();
        let SourceEvent::Begin { id, .. } = &events[0] else {
            panic!("{:?}", show(&events));
        };
        assert_eq!(*id, TransactionId(vec![1, 2, 3, 0xF4]));
        assert_eq!(xid(id), Some(0x0102_03F4));
        assert_eq!(xid(&TransactionId(vec![1, 2, 3])), None);
    }

    #[test]
    fn a_delete_carries_only_the_key() {
        let events = map(
            table(),
            vec![
                begin(0x10),
                relation(),
                xlog(enc::delete(OID, b'K', &[Some("1"), None, None])),
                xlog(enc::delete(OID, b'O', &[Some("2"), Some("a"), Some("5")])),
                commit(0x10, 0x20),
            ],
        )
        .unwrap();
        assert_eq!(
            show(&events),
            [
                "begin 0/10",
                "changes: delete 1 null null; delete 2 null null",
                "commit 0/20"
            ]
        );
    }

    #[test]
    fn a_truncate_of_the_table_is_its_own_event() {
        let events = map(
            table(),
            vec![
                begin(0x10),
                relation(),
                insert(&[Some("1"), Some("a"), Some("5")]),
                xlog(enc::truncate(&[OTHER, OID])),
                insert(&[Some("2"), Some("b"), Some("6")]),
                commit(0x10, 0x20),
                // a transaction that only truncates
                begin(0x30),
                xlog(enc::truncate(&[OID])),
                commit(0x30, 0x40),
            ],
        )
        .unwrap();
        assert_eq!(
            show(&events),
            [
                "begin 0/10",
                r#"changes: insert 1 "a" 5"#,
                "truncate public.t",
                r#"changes: insert 2 "b" 6"#,
                "commit 0/20",
                "begin 0/30",
                "truncate public.t",
                "commit 0/40"
            ]
        );
    }

    #[test]
    fn other_tables_are_ignored_and_their_transactions_become_progress() {
        // the other table's key column has another type: it is never checked
        let other = || relation_for(OTHER, &[("id", 23), ("x", 25)]);
        let events = map(
            table(),
            vec![
                begin(0x10),
                other(),
                xlog(enc::insert(OTHER, &[Some("9"), Some("x")])),
                xlog(enc::truncate(&[OTHER])),
                commit(0x10, 0x20),
                // an empty transaction
                begin(0x28),
                commit(0x28, 0x30),
                begin(0x40),
                other(),
                xlog(enc::insert(OTHER, &[Some("9"), Some("x")])),
                relation(),
                insert(&[Some("1"), Some("a"), Some("5")]),
                xlog(enc::update(OTHER, None, &[Some("9"), Some("y")])),
                xlog(enc::delete(OTHER, b'K', &[Some("9"), None])),
                commit(0x40, 0x50),
            ],
        )
        .unwrap();
        assert_eq!(
            show(&events),
            [
                "progress 0/20",
                "progress 0/30",
                "begin 0/40",
                r#"changes: insert 1 "a" 5"#,
                "commit 0/50"
            ]
        );
    }

    #[test]
    fn keepalives_between_transactions_are_progress_and_inside_are_ignored() {
        let events = map(
            table(),
            vec![
                keepalive(0x8),
                // a keepalive before the server has sent anything
                keepalive(0),
                begin(0x10),
                keepalive(0x50),
                relation(),
                insert(&[Some("1"), Some("a"), Some("5")]),
                keepalive(0x60),
                commit(0x10, 0x20),
                keepalive(0x70),
            ],
        )
        .unwrap();
        assert_eq!(
            show(&events),
            [
                "progress 0/8",
                "begin 0/10",
                r#"changes: insert 1 "a" 5"#,
                "commit 0/20",
                "progress 0/70"
            ]
        );
    }

    #[test]
    fn logical_messages_and_stops_are_ignored() {
        let message = |transactional| ReplicationEvent::Message {
            transactional,
            lsn: Lsn(0x12),
            prefix: "app".into(),
            content: Bytes::from_static(b"hello"),
        };
        let events = map(
            table(),
            vec![
                message(false),
                begin(0x10),
                message(true),
                commit(0x10, 0x20),
                ReplicationEvent::StoppedAt { reached: Lsn(0x20) },
            ],
        )
        .unwrap();
        assert_eq!(show(&events), ["progress 0/20"]);
    }

    #[test]
    fn batches_split_at_1024_rows() {
        let mut events = vec![begin(0x10), relation()];
        for id in 0..2500 {
            let id = id.to_string();
            events.push(insert(&[Some(id.as_str()), None, None]));
        }
        events.push(commit(0x10, 0x20));
        let events = map(table(), events).unwrap();
        assert_eq!(events.len(), 5);
        assert_eq!(show(&events[..1]), ["begin 0/10"]);
        let sizes: Vec<usize> = events[1..4]
            .iter()
            .map(|event| batch(event).num_rows())
            .collect();
        assert_eq!(sizes, [1024, 1024, 452]);
        assert_eq!(batch(&events[3]).value(0, 0), ValueRef::Int(2048));
        assert_eq!(batch(&events[3]).value(0, 451), ValueRef::Int(2499));
        assert_eq!(show(&events[4..]), ["commit 0/20"]);
    }

    #[test]
    fn two_tables_keep_their_own_order_inside_one_transaction() {
        let (t, u) = (table(), second_table());
        let tables = vec![(t.clone(), shape_of(&t)), (u.clone(), shape_of(&u))];
        let mut events = vec![begin(0x10), relation(), relation_for(OTHER, COLUMNS)];
        for id in 0..1500 {
            let id = id.to_string();
            for oid in [OID, OTHER] {
                events.push(xlog(enc::insert(oid, &[Some(id.as_str()), None, None])));
            }
        }
        events.push(commit(0x10, 0x20));
        let events = map_tables(tables, events).unwrap();

        assert_eq!(events.len(), 6);
        assert_eq!(show(&events[..1]), ["begin 0/10"]);
        assert_eq!(show(&events[5..]), ["commit 0/20"]);
        let batches: Vec<(String, usize)> = events[1..5]
            .iter()
            .map(|event| (batch(event).table.to_string(), batch(event).num_rows()))
            .collect();
        let of = |table: &str, rows| (table.to_string(), rows);
        assert_eq!(
            batches,
            [
                of("public.t", 1024),
                of("public.u", 1024),
                of("public.t", 476),
                of("public.u", 476)
            ]
        );
        for table in ["public.t", "public.u"] {
            let ids: Vec<ValueRef> = events[1..5]
                .iter()
                .map(batch)
                .filter(|batch| batch.table.to_string() == table)
                .flat_map(|batch| (0..batch.num_rows()).map(|row| batch.value(0, row)))
                .collect();
            assert_eq!(ids, (0..1500).map(ValueRef::Int).collect::<Vec<_>>());
        }
    }

    #[test]
    fn a_truncate_of_several_tables_gives_an_event_for_each() {
        let (t, u) = (table(), second_table());
        let tables = vec![(t.clone(), shape_of(&t)), (u.clone(), shape_of(&u))];
        let events = map_tables(
            tables,
            vec![
                begin(0x10),
                relation(),
                relation_for(OTHER, COLUMNS),
                insert(&[Some("1"), Some("a"), Some("5")]),
                xlog(enc::insert(OTHER, &[Some("2"), Some("b"), Some("6")])),
                xlog(enc::truncate(&[OID, OTHER])),
                commit(0x10, 0x20),
            ],
        )
        .unwrap();
        assert_eq!(
            show(&events),
            [
                "begin 0/10",
                r#"changes: insert 1 "a" 5"#,
                "truncate public.t",
                r#"changes: insert 2 "b" 6"#,
                "truncate public.u",
                "commit 0/20"
            ]
        );
    }

    /// The truncate sends what its own table has pending, and nothing else.
    #[test]
    fn a_truncate_of_one_table_leaves_the_others_rows_pending() {
        let (t, u) = (table(), second_table());
        let tables = vec![(t.clone(), shape_of(&t)), (u.clone(), shape_of(&u))];
        let events = map_tables(
            tables,
            vec![
                begin(0x10),
                relation(),
                relation_for(OTHER, COLUMNS),
                insert(&[Some("1"), Some("a"), Some("5")]),
                xlog(enc::insert(OTHER, &[Some("2"), Some("b"), Some("6")])),
                xlog(enc::truncate(&[OTHER])),
                insert(&[Some("3"), Some("c"), Some("7")]),
                xlog(enc::insert(OTHER, &[Some("4"), Some("d"), Some("8")])),
                commit(0x10, 0x20),
            ],
        )
        .unwrap();
        assert_eq!(
            show(&events),
            [
                "begin 0/10",
                r#"changes: insert 2 "b" 6"#,
                "truncate public.u",
                r#"changes: insert 1 "a" 5; insert 3 "c" 7"#,
                r#"changes: insert 4 "d" 8"#,
                "commit 0/20"
            ]
        );
    }

    /// The full old row has every column of the table, and the shape two of
    /// them, with one it does not read between.
    #[test]
    fn a_full_old_row_is_read_by_the_columns_places() {
        let table = table_with(&[("id", 20), ("x", 25), ("name", 25), ("n", 23)], &["id"]);
        let shape = reading(&table, &["id", "name"]);
        let relation = relation_for(OID, &[("id", 20), ("x", 25), ("name", 25), ("n", 23)]);
        let events = map_tables(
            vec![(table, shape)],
            vec![
                begin(0x10),
                relation,
                xlog(enc::update(
                    OID,
                    Some((b'O', &[Some("1"), Some("x"), Some("a"), Some("5")])),
                    &[Some("1"), Some("y"), Some("b"), Some("6")],
                )),
                // both texts left out, with a new key too
                xlog(enc::update(
                    OID,
                    Some((b'O', &[Some("1"), Some("y"), Some("b"), Some("6")])),
                    &[Some("2"), Some(UNCHANGED), Some(UNCHANGED), Some("7")],
                )),
                xlog(enc::delete(
                    OID,
                    b'O',
                    &[Some("2"), Some("y"), Some("b"), Some("7")],
                )),
                commit(0x10, 0x20),
            ],
        )
        .unwrap();
        assert_eq!(
            show(&events[1..2]),
            [r#"changes: upsert 1 "b"; delete 1 null; insert 2 "b"; delete 2 null"#]
        );
    }

    #[test]
    fn a_batch_has_the_shapes_columns_and_their_types() {
        let table = table();
        let shape = reading(&table, &["id", "n"]);
        let events = map_tables(
            vec![(table, shape.clone())],
            vec![
                begin(0x10),
                relation(),
                insert(&[Some("1"), Some("a"), Some("5")]),
                xlog(enc::delete(OID, b'O', &[Some("2"), Some("a"), Some("5")])),
                commit(0x10, 0x20),
            ],
        )
        .unwrap();
        assert_eq!(show(&events[1..2]), ["changes: insert 1 5; delete 2 null"]);
        assert_eq!(batch(&events[1]).column_specs(), shape.columns);
        assert_eq!(batch(&events[1]).key(), [0]);
    }

    #[test]
    fn a_change_to_a_column_outside_the_shape_does_nothing() {
        let table = table();
        let shape = reading(&table, &["id", "n"]);
        // how the table looks after a change, and a row in that form
        type Form<'a> = (&'a [(&'a str, u32)], &'a [Option<&'a str>]);
        let forms: [Form; 5] = [
            // added before, between, and after the columns read
            (
                &[("x", 25), ("id", 20), ("name", 25), ("n", 23)],
                &[Some("x"), Some("2"), Some("b"), Some("6")],
            ),
            (
                &[("id", 20), ("x", 25), ("name", 25), ("n", 23)],
                &[Some("2"), Some("x"), Some("b"), Some("6")],
            ),
            (
                &[("id", 20), ("name", 25), ("n", 23), ("x", 25)],
                &[Some("2"), Some("b"), Some("6"), Some("x")],
            ),
            // retyped
            (
                &[("id", 20), ("name", 16), ("n", 23)],
                &[Some("2"), Some("not a boolean"), Some("6")],
            ),
            // dropped
            (&[("id", 20), ("n", 23)], &[Some("2"), Some("6")]),
        ];
        for (columns, values) in forms {
            let events = map_tables(
                vec![(table.clone(), shape.clone())],
                vec![
                    begin(0x10),
                    relation(),
                    insert(&[Some("1"), Some("a"), Some("5")]),
                    relation_for(OID, columns),
                    insert(values),
                    commit(0x10, 0x20),
                ],
            )
            .unwrap();
            assert_eq!(
                show(&events),
                [
                    "begin 0/10",
                    "changes: insert 1 5; insert 2 6",
                    "commit 0/20"
                ],
                "{columns:?}"
            );
        }

        // left out of an update without FULL: nobody asked for the value
        let events = map_tables(
            vec![(table, shape)],
            vec![
                begin(0x10),
                relation(),
                xlog(enc::update(
                    OID,
                    None,
                    &[Some("1"), Some(UNCHANGED), Some("6")],
                )),
                xlog(enc::update(
                    OID,
                    Some((b'K', &[Some("1"), None, None])),
                    &[Some("2"), Some(UNCHANGED), Some("7")],
                )),
                commit(0x10, 0x20),
            ],
        )
        .unwrap();
        assert_eq!(
            show(&events[1..2]),
            ["changes: upsert 1 6; delete 1 null; insert 2 7"]
        );
    }

    /// R6 for column `column` of `public.t`.
    fn r6(column: &str) -> String {
        format!(
            "public.t: column {column}, which a model reads, was added, dropped, renamed, or given another type, and slot slot_a holds changes from before and after that. slip-stream follows column changes from slice 4.7."
        )
    }

    /// The error for a Relation message with `columns`, after a row in the
    /// old form, from a mapper that reads all of `table`.
    fn changed_to(table: TableInfo, columns: &[(&str, u32)]) -> StreamError {
        let old: Vec<(&str, u32)> = table
            .columns
            .iter()
            .map(|column| (column.name.as_str(), column.type_oid))
            .collect();
        let row: Vec<Option<&str>> = old.iter().map(|_| Some("1")).collect();
        let events = vec![
            begin(0x10),
            relation_for(OID, &old),
            insert(&row),
            relation_for(OID, columns),
        ];
        map(table, events).unwrap_err()
    }

    #[test]
    fn a_column_read_that_is_dropped_renamed_or_retyped_is_r6() {
        for columns in [
            // retyped
            &[("id", 20), ("name", 1043), ("n", 23)][..],
            // dropped
            &[("id", 20), ("n", 23)],
            // renamed
            &[("id", 20), ("title", 25), ("n", 23)],
        ] {
            let error = changed_to(table(), columns);
            assert!(
                matches!(error, StreamError::ColumnChanged { .. }),
                "{error:?}"
            );
            assert_eq!(error.to_string(), r6("name"), "{columns:?}");
        }

        // the same type with another modifier: numeric(10,2) to numeric(12,2)
        let mut amounts = table_with(&[("id", 20), ("amount", 1700)], &["id"]);
        amounts.columns[1].type_mod = 655366;
        let error = changed_to(amounts, &[("id", 20), ("amount", 1700)]);
        assert_eq!(error.to_string(), r6("amount"));
    }

    /// The key of `table` when it has these columns.
    fn key_of(table: &TableInfo, names: &[&str]) -> KeyNow {
        let number = |name: &&str| {
            let mut columns = table.columns.iter();
            columns.find(|c| c.name == *name).unwrap().number
        };
        KeyNow {
            numbers: names.iter().map(number).collect(),
            names: names.iter().map(|name| name.to_string()).collect(),
            deferrable: false,
        }
    }

    /// What the catalog has for `table` when nothing changed.
    fn unchanged(table: &TableInfo) -> TableNow {
        let key: Vec<&str> = table.key.iter().map(String::as_str).collect();
        TableNow {
            columns: table
                .columns
                .iter()
                .map(|c| (c.name.clone(), c.id()))
                .collect(),
            collations: vec![0; table.columns.len()],
            key: Some(key_of(table, &key)),
        }
    }

    /// What `check` says of `now` after a Relation message and a row of `table`.
    /// The mapper goes on asking until it has passed.
    fn checked(table: &TableInfo, shape: TableShape, now: Option<&TableNow>) -> Result<(), String> {
        let followed = vec![(table.clone(), shape)];
        let mut mapper = ChangeMapper::new(followed, "slot_a".to_string());
        let mut out = VecDeque::new();
        let columns: Vec<(&str, u32)> = table
            .columns
            .iter()
            .map(|c| (c.name.as_str(), c.type_oid))
            .collect();
        let key: Vec<&str> = table.key.iter().map(String::as_str).collect();
        let row: Vec<Option<&str>> = columns.iter().map(|_| Some("1")).collect();
        for event in [
            begin(0x10),
            relation_keyed(OID, &columns, &key),
            insert(&row),
        ] {
            mapper.on_event(event, &mut out).unwrap();
        }
        let checked = mapper.check(OID, now);
        assert_eq!(mapper.unchecked().is_none(), checked.is_ok());
        checked.map_err(|error| error.to_string())
    }

    /// Names and types cannot say that a column or the key is another one now, so
    /// the first row after every Relation message of a followed table asks for
    /// what the catalog has.
    #[test]
    fn the_first_row_after_a_relation_message_asks_for_the_catalog() {
        let (t, u) = (table(), second_table());
        let followed = vec![(t.clone(), shape_of(&t)), (u.clone(), shape_of(&u))];
        let mut mapper = ChangeMapper::new(followed, "slot_a".to_string());
        let mut out = VecDeque::new();
        let mut feed = |mapper: &mut ChangeMapper, event| {
            mapper.on_event(event, &mut out).unwrap();
        };
        let asks = |table| {
            Some(Unchecked {
                table,
                xid: Some(700),
            })
        };
        assert_eq!(mapper.unchecked(), None);
        feed(&mut mapper, begin(0x10));
        // a table nobody follows
        feed(&mut mapper, relation_for(UNFOLLOWED, COLUMNS));
        assert_eq!(mapper.unchecked(), None);
        // the first message, and one that says the same again
        for _ in 0..2 {
            feed(&mut mapper, relation());
            // a truncate has no columns: it empties the copies whatever they are
            feed(&mut mapper, xlog(enc::truncate(&[OID])));
            assert_eq!(mapper.unchecked(), None);
            feed(&mut mapper, insert(&[Some("1"), None, None]));
            assert_eq!(mapper.unchecked(), asks(&t));
            feed(&mut mapper, insert(&[Some("2"), None, None]));
            assert_eq!(mapper.unchecked(), asks(&t));
            mapper.check(OID, Some(&unchanged(&t))).unwrap();
            assert_eq!(mapper.unchecked(), None);
            feed(&mut mapper, insert(&[Some("3"), None, None]));
            assert_eq!(mapper.unchecked(), None);
        }
        feed(&mut mapper, relation_for(OTHER, COLUMNS));
        feed(
            &mut mapper,
            xlog(enc::delete(OTHER, b'K', &[Some("1"), None, None])),
        );
        assert_eq!(mapper.unchecked(), asks(&u));
    }

    #[test]
    fn a_column_read_with_another_number_or_type_is_r6() {
        let table = table();
        let check = |read: &[&str], now: &[(&str, i16)]| {
            let types = |name: &str| COLUMNS.iter().find(|c| c.0 == name).map_or(25, |c| c.1);
            let columns = now.iter().map(|&(name, number)| {
                let id = ColumnId {
                    number,
                    type_oid: types(name),
                    type_mod: -1,
                };
                (name.to_string(), id)
            });
            let now = TableNow {
                columns: columns.collect(),
                collations: Vec::new(),
                key: Some(key_of(&table, &["id"])),
            };
            checked(&table, reading(&table, read), Some(&now))
        };
        let all = &["id", "name", "n"];
        let now = &[("id", 1), ("name", 2), ("n", 3)];
        assert_eq!(check(all, now), Ok(()));
        // the catalog's order says nothing, and others may have come
        let more = &[("x", 9), ("n", 3), ("name", 2), ("id", 1)];
        assert_eq!(check(all, more), Ok(()));
        // name was dropped, and another column took its name
        let replaced = &[("id", 1), ("name", 4), ("n", 3)];
        assert_eq!(check(all, replaced), Err(r6("name")));
        // which is nothing to a model that does not read it
        assert_eq!(check(&["id", "n"], replaced), Ok(()));
        // gone, in the catalog only: the stream has yet to come to that
        assert_eq!(check(all, &[("id", 1), ("name", 2)]), Err(r6("n")));
        // the key counts too, and so does a table that is gone
        let key = &[("id", 4), ("name", 2), ("n", 3)];
        assert_eq!(check(&["id", "n"], key), Err(r6("id")));
        assert_eq!(check(all, &[]), Err(r6("id")));

        // the same columns, one of them with another type or modifier
        for change in [
            |id: &mut ColumnId| id.type_oid = 20,
            |id: &mut ColumnId| id.type_mod = 7,
        ] {
            let mut now = unchanged(&table);
            change(&mut now.columns[2].1);
            let check = |read| checked(&table, reading(&table, read), Some(&now));
            assert_eq!(check(all), Err(r6("n")));
            assert_eq!(check(&["id", "name"]), Ok(()));
        }
        // the table's name is not its own any more
        assert_eq!(checked(&table, shape_of(&table), None), Err(R7.to_string()));
    }

    /// A Relation message flags the columns of the replica identity. That says
    /// nothing of the key with `FULL`, which flags them all, and never which
    /// order they have.
    #[test]
    fn another_key_in_the_catalog_is_r4_with_both_keys() {
        let table = table_with(&[("a", 23), ("b", 23), ("n", 23), ("m", 23)], &["a", "b"]);
        // the model reads the key and `n`
        let check = |key: Option<KeyNow>| {
            let now = TableNow {
                key,
                ..unchanged(&table)
            };
            checked(&table, reading(&table, &["a", "b", "n"]), Some(&now))
        };
        let key = |names: &[&str]| key_of(&table, names);
        let deferrable = |names: &[&str]| KeyNow {
            deferrable: true,
            ..key(names)
        };
        assert_eq!(check(Some(key(&["a", "b"]))), Ok(()));
        for (now, says) in [
            (Some(key(&["n"])), "(n)"),
            (Some(key(&["a"])), "(a)"),
            (Some(key(&["a", "n"])), "(a, n)"),
            (Some(key(&["b", "a"])), "(b, a)"),
            // whether a model reads the column that came or not
            (Some(key(&["a", "b", "n"])), "(a, b, n)"),
            (Some(key(&["a", "b", "m"])), "(a, b, m)"),
            (None, "gone"),
            (Some(deferrable(&["a", "b"])), "a deferrable primary key"),
            (Some(deferrable(&["b"])), "(b)"),
        ] {
            let error = format!(
                "public.t: its key was (a, b) and is now {says}, and slot slot_a holds changes from before and after that. slip-stream cannot follow a change of a table's key."
            );
            assert_eq!(check(now), Err(error));
        }
    }

    /// R7 for `public.t`.
    const R7: &str = "public.t: it was renamed, or another table took its name, and slot slot_a holds changes from before and after that. slip-stream cannot follow that.";

    /// `alter table t rename to t_old; alter table t_new rename to t`: the models
    /// read `t`, and from then on another table's changes are the ones they want.
    #[test]
    fn a_table_that_gave_up_its_name_is_r7() {
        let named = |oid, schema: &str, name: &str| {
            let columns: Vec<RelColumn> = COLUMNS
                .iter()
                .map(|(name, type_oid)| RelColumn {
                    name: name.to_string(),
                    type_oid: *type_oid,
                    type_mod: -1,
                    is_key: *name == "id",
                })
                .collect();
            xlog(enc::relation(oid, schema, name, b'f', &columns))
        };
        for renamed in [
            // the followed table goes by another name
            named(OID, "public", "t_old"),
            named(OID, "archive", "t"),
            // another table has its name
            named(UNFOLLOWED, "public", "t"),
        ] {
            let (t, u) = (table(), second_table());
            let followed = vec![(t.clone(), shape_of(&t)), (u.clone(), shape_of(&u))];
            let mut mapper = ChangeMapper::new(followed, "slot_a".to_string());
            let mut out = VecDeque::new();
            for event in [
                begin(0x10),
                relation(),
                insert(&[Some("1"), None, None]),
                commit(0x10, 0x20),
                begin(0x30),
            ] {
                mapper.on_event(event, &mut out).unwrap();
            }
            let before = out.len();
            let error = mapper.on_event(renamed, &mut out).unwrap_err();
            assert_eq!(error.to_string(), R7);
            assert_eq!(out.len(), before);
        }

        // a name nobody follows is nobody's business, in any schema
        let events = map(
            table(),
            vec![
                begin(0x10),
                named(UNFOLLOWED, "archive", "t"),
                named(OTHER, "public", "t_old"),
                commit(0x10, 0x20),
            ],
        );
        assert_eq!(show(&events.unwrap()), ["progress 0/20"]);
    }

    /// Two columns of one type can swap names by renames, and a column can be
    /// dropped and added back: every name and type is then as before, but the
    /// rows are not. Only the order tells.
    #[test]
    fn a_column_read_that_changed_its_place_is_r6() {
        let table = || table_with(&[("id", 20), ("a", 25), ("b", 25)], &["id"]);
        // a and b swapped names, or a was dropped and added back
        let error = changed_to(table(), &[("id", 20), ("b", 25), ("a", 25)]);
        assert_eq!(error.to_string(), r6("a"));
        // the key column counts too
        let error = changed_to(table(), &[("a", 25), ("b", 25), ("id", 20)]);
        assert_eq!(error.to_string(), r6("id"));

        // the order holds among the columns read, wherever others stand
        let table = table();
        let shape = reading(&table, &["id", "b"]);
        let events = map_tables(
            vec![(table, shape)],
            vec![
                begin(0x10),
                relation_for(OID, &[("a", 25), ("id", 20), ("x", 25), ("b", 25)]),
                xlog(enc::insert(
                    OID,
                    &[Some("a"), Some("1"), Some("x"), Some("b")],
                )),
                commit(0x10, 0x20),
            ],
        )
        .unwrap();
        assert_eq!(show(&events[1..2]), [r#"changes: insert 1 "b""#]);
    }

    /// R4 for key column `column` of `public.t`.
    fn r4(column: &str) -> String {
        format!(
            "public.t: key column {column} was dropped, renamed, given another type, or left out of the table's replica identity, and slot slot_a holds changes from before and after that. slip-stream cannot follow a change of a table's key."
        )
    }

    #[test]
    fn a_changed_key_column_is_r4() {
        let expected = r4("id");
        // retyped
        let error = map(
            table(),
            vec![
                begin(0x10),
                relation_for(OID, &[("id", 23), ("name", 25), ("n", 23)]),
            ],
        )
        .unwrap_err();
        assert!(matches!(error, StreamError::KeyChanged { .. }), "{error:?}");
        assert_eq!(error.to_string(), expected);
        // dropped, after rows went by
        let error = map(
            table(),
            vec![
                begin(0x10),
                relation(),
                insert(&[Some("1"), Some("a"), Some("5")]),
                relation_for(OID, &[("name", 25), ("n", 23)]),
            ],
        )
        .unwrap_err();
        assert_eq!(error.to_string(), expected);
        // the second column of a compound key
        let compound = table_with(&[("a", 23), ("b", 23), ("n", 23)], &["b", "a"]);
        let error = map(
            compound,
            vec![
                begin(0x10),
                relation_keyed(OID, &[("b", 23), ("n", 23)], &["b"]),
            ],
        )
        .unwrap_err();
        assert_eq!(error.to_string(), r4("a"));
    }

    /// `alter table ... replica identity using index` on `ref` while
    /// running: the old tuple then holds `ref`, and its `id` is NULL. Read by
    /// the old identity, an update would delete a NULL key, an update of `id`
    /// would leave the old row, and a delete would be lost.
    #[test]
    fn a_key_column_left_out_of_the_replica_identity_is_r4() {
        const COLUMNS: &[(&str, u32)] = &[("id", 23), ("ref", 23), ("n", 23)];
        let changes = [
            // an update that keeps both
            xlog(enc::update(
                OID,
                Some((b'K', &[None, Some("1"), None])),
                &[Some("1"), Some("11"), Some("-5")],
            )),
            // an update of id alone sends no old tuple
            xlog(enc::update(OID, None, &[Some("2"), Some("11"), Some("-5")])),
            xlog(enc::delete(OID, b'K', &[None, Some("11"), None])),
        ];
        for change in changes {
            let mut mapper = ChangeMapper::new(
                vec![{
                    let table = table_with(COLUMNS, &["id"]);
                    let shape = shape_of(&table);
                    (table, shape)
                }],
                "slot_a".to_string(),
            );
            let mut out = VecDeque::new();
            let mut feed = |event| mapper.on_event(event, &mut out);
            feed(begin(0x10)).unwrap();
            feed(relation_keyed(OID, COLUMNS, &["id"])).unwrap();
            let error = feed(relation_keyed(OID, COLUMNS, &["ref"])).and_then(|()| feed(change));
            let error = error.unwrap_err();
            assert!(matches!(error, StreamError::KeyChanged { .. }), "{error:?}");
            assert_eq!(error.to_string(), r4("id"));
            assert!(out.is_empty(), "{:?}", show(out.make_contiguous()));
        }

        // every column of the key must be in the identity, and R4 comes
        // before R6
        let columns = &[("a", 23), ("b", 23), ("n", 23)];
        let error = map(
            table_with(columns, &["b", "a"]),
            vec![
                begin(0x10),
                relation_keyed(OID, &[("a", 23), ("b", 23), ("n", 20)], &["b"]),
            ],
        )
        .unwrap_err();
        assert_eq!(error.to_string(), r4("a"));
    }

    #[test]
    fn the_key_follows_the_catalog_key_order() {
        let compound = table_with(&[("a", 23), ("b", 23), ("n", 23)], &["b", "a"]);
        let events = map(
            compound,
            vec![
                begin(0x10),
                relation_keyed(OID, &[("a", 23), ("b", 23), ("n", 23)], &["a", "b"]),
                xlog(enc::insert(OID, &[Some("1"), Some("2"), Some("3")])),
                xlog(enc::delete(OID, b'K', &[Some("1"), Some("2"), None])),
                commit(0x10, 0x20),
            ],
        )
        .unwrap();
        let batch = batch(&events[1]);
        assert_eq!(batch.key(), [1, 0]);
        assert_eq!(
            show(&events[1..2]),
            ["changes: insert 1 2 3; delete 1 2 null"]
        );
    }

    #[test]
    fn integers_booleans_and_text_get_their_kinds() {
        let columns = &[("id", 20), ("s", 21), ("i", 23), ("b", 16), ("num", 1700)];
        let events = map(
            table_with(columns, &["id"]),
            vec![
                begin(0x10),
                relation_for(OID, columns),
                xlog(enc::insert(
                    OID,
                    &[
                        Some("-9223372036854775808"),
                        Some("-32768"),
                        Some("2147483647"),
                        Some("t"),
                        Some("129.50"),
                    ],
                )),
                xlog(enc::insert(
                    OID,
                    &[
                        Some("9223372036854775807"),
                        Some("32767"),
                        Some("-2147483648"),
                        Some("f"),
                        None,
                    ],
                )),
                commit(0x10, 0x20),
            ],
        )
        .unwrap();
        let batch = batch(&events[1]);
        let schema = batch.batch.schema();
        let types: Vec<&DataType> = schema
            .fields()
            .iter()
            .skip(1)
            .map(|f| f.data_type())
            .collect();
        assert_eq!(
            types,
            [
                &DataType::Int64,
                &DataType::Int16,
                &DataType::Int32,
                &DataType::Boolean,
                &DataType::Utf8
            ]
        );
        assert_eq!(
            show(&events[1..2]),
            [
                r#"changes: insert -9223372036854775808 -32768 2147483647 true "129.50"; insert 9223372036854775807 32767 -2147483648 false null"#
            ]
        );
    }

    #[test]
    fn bad_data_is_r3_and_never_quotes_a_value() {
        let decode = |events: Vec<ReplicationEvent>| {
            let error = map(table_with(COLUMNS, &["id"]), events).unwrap_err();
            assert!(matches!(error, StreamError::Decode { .. }), "{error:?}");
            let text = error.to_string();
            assert!(!text.contains("secret"), "{text}");
            text
        };
        let change = |values: &[Option<&str>]| vec![begin(0x10), relation(), insert(values)];
        let prefix = "cannot decode a change from the replication stream at 0/10: ";

        for values in [
            [Some("12secret"), None, None],
            [Some("1"), None, Some("secret")],
            // out of range for int4
            [Some("1"), None, Some("2147483648")],
        ] {
            let text = decode(change(&values));
            assert!(text.starts_with(prefix), "{text}");
        }

        // a boolean that is neither t nor f
        let flags = &[("id", 20), ("flag", 16)];
        let error = map(
            table_with(flags, &["id"]),
            vec![
                begin(0x10),
                relation_for(OID, flags),
                xlog(enc::insert(OID, &[Some("1"), Some("secret")])),
            ],
        )
        .unwrap_err();
        let text = error.to_string();
        assert!(!text.contains("secret"), "{text}");
        assert!(text.starts_with(prefix), "{text}");

        // text that is not UTF-8
        let mut data = enc::insert(OID, &[Some("1"), Some("secret\u{7f}"), None]).to_vec();
        let at = data.windows(6).position(|w| w == b"secret").unwrap();
        data[at + 6] = 0xff;
        let text = decode(vec![begin(0x10), relation(), xlog(Bytes::from(data))]);
        assert!(text.starts_with(prefix), "{text}");

        // a row with the wrong number of values
        let text = decode(change(&[Some("1"), Some("secret")]));
        assert!(text.starts_with(prefix), "{text}");

        // a payload the decoder refuses
        let text = decode(vec![begin(0x10), xlog(Bytes::from_static(b"Z"))]);
        assert_eq!(text, format!("{prefix}unknown pgoutput message type 'Z'"));

        // a change before the table's Relation message
        let text = decode(vec![begin(0x10), insert(&[Some("1"), None, None])]);
        assert!(text.starts_with(prefix), "{text}");

        // a change outside a transaction, at the message's position
        let text = decode(vec![relation(), insert(&[Some("1"), None, None])]);
        assert!(
            text.starts_with("cannot decode a change from the replication stream at 0/18: "),
            "{text}"
        );

        // a transaction that begins inside another
        let text = decode(vec![begin(0x10), begin(0x30)]);
        assert!(text.starts_with(prefix), "{text}");
    }
}
