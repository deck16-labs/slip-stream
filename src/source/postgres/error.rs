//! What can go wrong once the source is checked: the stream and the reads of
//! the tables. Messages never hold a value read from a table, because values
//! are customer data.

use std::fmt;
use std::time::Duration;

use super::checks::CheckError;
use super::lsn;
use super::resume::ResumeFault;
use super::slot::{SlotLoss, limit_bytes, size};
use crate::config::TableName;
use crate::pg::no_answer;
use crate::position::Position;
use crate::start_over::StartsOver;

/// A problem with the stream or with a read of a table. Messages never
/// hold a value read from one.
#[derive(Debug)]
pub enum StreamError {
    /// R1
    Lost { at: String, reason: String },
    /// R2: a change leaves a value of the key out, and the old key did not come with it.
    KeyLeftOut {
        table: TableName,
        column: String,
        position: Position,
    },
    /// R3
    Decode { position: Position, detail: String },
    /// A row holds a value that no batch has a place for.
    NoPlace {
        table: Box<TableName>,
        column: String,
        /// What it is, without the value.
        what: &'static str,
        /// The change it came in; `None` for a row of the first copy.
        position: Option<Position>,
    },
    /// R4, as a Relation message shows it: a column of the key is not as it was,
    /// or not in the replica identity any more.
    KeyChanged {
        table: TableName,
        column: String,
        slot: String,
    },
    /// R4, as the catalog shows it: the table has another key.
    KeyReplaced {
        table: TableName,
        /// The columns of the key it had at startup.
        before: Vec<String>,
        now: NewKey,
        slot: String,
    },
    /// The fill read a table in the order of its key, and that order changed.
    KeyRecollated { table: TableName, column: String },
    /// R6: a column a model reads, in a change the slot holds, is not as it
    /// was at startup.
    ColumnChanged {
        table: TableName,
        column: String,
        slot: String,
    },
    /// R7: a table the models read no longer has its name, or another table has
    /// it.
    TableReplaced { table: TableName, slot: String },
    /// R5: the publication does not exist for a change the slot holds: it
    /// was dropped, or the slot was created before it. Postgres 14 to 17
    /// fail so; 18 and later skip such changes with a warning.
    PublicationMissing { slot: String, publication: String },
    /// The source did not answer the checks before the stream starts.
    StartUnanswered {
        slot: String,
        at: String,
        /// How long it was waited for.
        limit: Duration,
    },
    /// A table's key and the columns the models read could not be compared with
    /// the catalog after a Relation message.
    ColumnsUnchecked {
        table: TableName,
        at: String,
        reason: String,
    },
    /// The transaction a table's rows came in locked the table, and so may have
    /// altered it, and what it did cannot be seen yet.
    TransactionUnfinished {
        table: TableName,
        at: String,
        /// slip-stream's `application_name`, which can make it a synchronous
        /// standby.
        application_name: String,
        xid: u32,
        /// How long it was waited for.
        limit: Duration,
    },
    /// The transaction that last changed a row which has to be read again is not over, so
    /// the row cannot be seen yet as that one left it.
    RowsUnfinished {
        table: TableName,
        at: String,
        application_name: String,
        xid: u32,
        /// How long it was waited for.
        limit: Duration,
    },
    /// A read of a table failed.
    Read {
        table: TableName,
        at: String,
        reason: String,
    },
    /// Where the fill ends could not be read.
    FillEnd { at: String, reason: String },
    /// The source refused the last key copied as a value of the table's key
    /// (an SQLSTATE of class 22). The server's message is left out, because
    /// it quotes the key's value.
    KeyRejected {
        table: TableName,
        at: String,
        code: String,
    },
    /// S22: every try of a read was cancelled because it held up WAL replay
    /// on a standby.
    RecoveryConflicts {
        table: TableName,
        at: String,
        tries: usize,
    },
    /// S20: the slot's confirmed position moved past the last one that slip-stream
    /// knows of, so another program reads from it.
    SlotMoved {
        slot: String,
        /// Where the startup found it, or where slip-stream told it to be since.
        startup: Position,
        now: Position,
    },
    /// S21: the source invalidated the slot during the first copy.
    /// `progress` says how far that had come.
    SlotLost {
        slot: String,
        loss: SlotLoss,
        progress: String,
    },
    /// S27 to S30: the stream cannot go on from the saved position.
    Resume(ResumeFault),
    /// A startup check that no longer holds.
    Check(CheckError),
}

/// What became of a table's key.
#[derive(Debug, PartialEq, Eq)]
pub enum NewKey {
    /// It has these columns now.
    Columns(Vec<String>),
    /// It has the same columns, and is a deferrable primary key.
    Deferrable,
    Gone,
}

impl fmt::Display for NewKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            NewKey::Columns(columns) => write!(f, "({})", columns.join(", ")),
            NewKey::Deferrable => f.write_str("a deferrable primary key"),
            NewKey::Gone => f.write_str("gone"),
        }
    }
}

impl fmt::Display for StreamError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StreamError::Lost { at, reason } => {
                write!(f, "lost the replication stream from {at}: {reason}")
            }
            StreamError::KeyLeftOut {
                table,
                column,
                position,
            } => write!(
                f,
                "{table}: the change at {} leaves out key column {column}, and does not say which row it is for. Of version 14, Postgres sends the old key with such a change from 14.3 on, and every later version does. Update the source to the latest minor release of its version, or have it send whole old rows, which needs a primary key:\n  ALTER TABLE {} REPLICA IDENTITY FULL;\n  With that, Postgres refuses the application's updates of the table when a publication has a column list for it, or from version 18 on leaves out a generated column of it. \"The replica identity\" in docs/postgres-source-setup.md has the queries that find those.\n  Then start over.",
                lsn::show(*position),
                table.sql()
            ),
            StreamError::Decode { position, detail } => write!(
                f,
                "cannot decode a change from the replication stream at {}: {detail}",
                lsn::show(*position)
            ),
            StreamError::NoPlace {
                table,
                column,
                what,
                position,
            } => {
                let place = match position {
                    Some(position) => format!("in the change at {}", lsn::show(*position)),
                    None => "while the table was being copied".to_string(),
                };
                write!(
                    f,
                    "{table}: column {column} of a row holds {what}, {place}, and slip-stream cannot carry that. A restart meets the same row again. Correct the row on the source, or have no model read the column."
                )
            }
            StreamError::KeyChanged {
                table,
                column,
                slot,
            } => write!(
                f,
                "{table}: key column {column} was dropped, renamed, given another type, or left out of the table's replica identity, and slot {slot} holds changes from before and after that. slip-stream cannot follow a change of a table's key."
            ),
            StreamError::KeyReplaced {
                table,
                before,
                now,
                slot,
            } => write!(
                f,
                "{table}: its key was ({}) and is now {now}, and slot {slot} holds changes from before and after that. slip-stream cannot follow a change of a table's key.",
                before.join(", ")
            ),
            StreamError::KeyRecollated { table, column } => write!(
                f,
                "{table}: the collation of key column {column} changed while its rows were copied, so rows may be missing."
            ),
            StreamError::ColumnChanged {
                table,
                column,
                slot,
            } => write!(
                f,
                "{table}: column {column}, which a model reads, was added, dropped, renamed, or given another type, and slot {slot} holds changes from before and after that. slip-stream follows column changes from slice 4.7."
            ),
            StreamError::TableReplaced { table, slot } => write!(
                f,
                "{table}: it was renamed, or another table took its name, and slot {slot} holds changes from before and after that. slip-stream cannot follow that."
            ),
            StreamError::PublicationMissing { slot, publication } => write!(
                f,
                "publication {publication} does not exist for a change in slot {slot}: the publication was dropped, or the slot was created before it. Postgres cannot read the slot past that change. Create the publication if it is missing, then start over."
            ),
            StreamError::StartUnanswered { slot, at, limit } => write!(
                f,
                "cannot check slot {slot} and the tables on {at} before the stream starts: {}. A firewall may have dropped the session, which sits idle while the tables are copied. The next start resumes the copy.",
                no_answer(*limit)
            ),
            StreamError::ColumnsUnchecked { table, at, reason } => write!(
                f,
                "{table} may have changed, and slip-stream cannot read its columns and key from {at}: {reason}. It does not go on unchecked, because its key or a column it copies could be another one by now. The next start resumes the copy."
            ),
            StreamError::TransactionUnfinished {
                table,
                at,
                application_name,
                xid,
                limit,
            } => write!(
                f,
                "{table}: transaction {xid} on the source {at} locked this table, as ALTER TABLE and TRUNCATE do, and wrote rows to it. The stream has them, but after {} s the transaction is still not finished there. Until it is, slip-stream cannot tell whether the table's columns and key are the same ones, and it does not go on without knowing. A commit waits like this for a synchronous standby. If synchronous_standby_names covers slip-stream's own connection (application_name {application_name}), as '*' does, the commit waits for slip-stream while slip-stream waits for the commit. Leave slip-stream out of that setting on the source:\n  SHOW synchronous_standby_names;\n  ALTER SYSTEM SET synchronous_standby_names = '<the standbys, without slip-stream>';\n  SELECT pg_reload_conf();\n  Managed Postgres services set it in their parameter settings.",
                limit.as_secs()
            ),
            StreamError::RowsUnfinished {
                table,
                at,
                xid,
                limit,
                ..
            } => write!(
                f,
                "{table}: transaction {xid} on the source {at} moved a row to another key, and Postgres left a large value of it out of the stream. So slip-stream has to read the row, but after {} s the transaction is still not finished there, and nobody can see yet what it did. A commit waits like this for a synchronous standby that does not answer. To see what it waits for, on the source:\n  SELECT pid, application_name, state, wait_event FROM pg_catalog.pg_stat_activity WHERE backend_xid::text = '{xid}';\n  SHOW synchronous_standby_names;\nStart slip-stream again once it is finished: it goes on where it was.",
                limit.as_secs()
            ),
            StreamError::Read { table, at, reason } => {
                write!(f, "a read of {table} from {at} failed: {reason}")
            }
            StreamError::FillEnd { at, reason } => {
                write!(f, "cannot read where the WAL of {at} ends: {reason}")
            }
            StreamError::KeyRejected { table, at, code } => write!(
                f,
                "the source {at} rejected the last key copied as a value of the key of {table} (SQLSTATE {code}): the key column's type, or an enum label in it, changed while the table was being copied, so the copy cannot resume after that key."
            ),
            StreamError::RecoveryConflicts { table, at, tries } => write!(
                f,
                "the standby {at} cancelled a read of {table} {tries} times in a row, because the read held up WAL replay. On the standby, have the primary keep the rows that queries there still need:\n  ALTER SYSTEM SET hot_standby_feedback = on;\n  SELECT pg_reload_conf();\n  or, if that is on already or a lock on the table is the cause, let replay wait longer before it cancels them:\n  ALTER SYSTEM SET max_standby_streaming_delay = '5min';\n  SELECT pg_reload_conf();\n  Managed Postgres services set these in their parameter settings. The next start resumes the copy."
            ),
            StreamError::SlotMoved { slot, startup, now } => write!(
                f,
                "replication slot {slot} moved from {} to {} while slip-stream was copying the tables: another program is reading from it. A slot cannot be shared, and the changes in between are lost to slip-stream.",
                lsn::show(*startup),
                lsn::show(*now)
            ),
            StreamError::SlotLost {
                slot,
                loss,
                progress,
            } => match loss {
                SlotLoss::WalRemoved {
                    held,
                    limit_mb,
                    suggested_gb: g,
                } => write!(
                    f,
                    "replication slot {slot} was invalidated: it held more WAL than max_slot_wal_keep_size ({}) allows, {} when last checked. {progress}. Raise the limit before starting over; about {g} GB should cover the copy and the catch-up (an estimate):\n  ALTER SYSTEM SET max_slot_wal_keep_size = '{g}GB';\n  SELECT pg_reload_conf();\n  Managed Postgres services set it in their parameter settings.",
                    size(limit_bytes(*limit_mb)),
                    size(*held)
                ),
                SlotLoss::IdleTimeout { timeout } => write!(
                    f,
                    "replication slot {slot} was invalidated: it was idle for longer than idle_replication_slot_timeout ({timeout}), and nothing reads it while slip-stream copies the tables. {progress}. Turn the timeout off before starting over:\n  ALTER SYSTEM SET idle_replication_slot_timeout = 0;\n  SELECT pg_reload_conf();\n  Managed Postgres services set it in their parameter settings."
                ),
                SlotLoss::Other { reason } => write!(
                    f,
                    "replication slot {slot} was invalidated; Postgres gives the reason {reason}. {progress}."
                ),
            },
            StreamError::Resume(fault) => fmt::Display::fmt(fault, f),
            StreamError::Check(error) => fmt::Display::fmt(error, f),
        }
    }
}

impl std::error::Error for StreamError {}

impl StartsOver for StreamError {
    fn starts_over(&self) -> bool {
        match self {
            StreamError::KeyLeftOut { .. }
            | StreamError::NoPlace { .. }
            | StreamError::KeyChanged { .. }
            | StreamError::KeyReplaced { .. }
            | StreamError::KeyRecollated { .. }
            | StreamError::ColumnChanged { .. }
            | StreamError::TableReplaced { .. }
            | StreamError::PublicationMissing { .. }
            | StreamError::KeyRejected { .. }
            | StreamError::SlotMoved { .. }
            | StreamError::SlotLost { .. }
            | StreamError::Resume(_) => true,
            StreamError::Check(error) => error.starts_over(),
            StreamError::Lost { .. }
            | StreamError::Decode { .. }
            | StreamError::StartUnanswered { .. }
            | StreamError::ColumnsUnchecked { .. }
            | StreamError::TransactionUnfinished { .. }
            | StreamError::RowsUnfinished { .. }
            | StreamError::Read { .. }
            | StreamError::FillEnd { .. }
            | StreamError::RecoveryConflicts { .. } => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn orders() -> TableName {
        TableName::parse("public.orders").unwrap()
    }

    #[test]
    fn stream_errors_say_what_happened_and_what_to_do() {
        let cases = [
            (
                StreamError::Lost {
                    at: "rep@db:5432/app".into(),
                    reason: "the stream ended".into(),
                },
                "lost the replication stream from rep@db:5432/app: the stream ended",
            ),
            (
                StreamError::KeyLeftOut {
                    table: TableName::parse("Sales.Order Lines").unwrap(),
                    column: "code".into(),
                    position: lsn::position(0x16B3748),
                },
                "Sales.Order Lines: the change at 0/16B3748 leaves out key column code, and does not say which row it is for. Of version 14, Postgres sends the old key with such a change from 14.3 on, and every later version does. Update the source to the latest minor release of its version, or have it send whole old rows, which needs a primary key:\n  ALTER TABLE \"Sales\".\"Order Lines\" REPLICA IDENTITY FULL;\n  With that, Postgres refuses the application's updates of the table when a publication has a column list for it, or from version 18 on leaves out a generated column of it. \"The replica identity\" in docs/postgres-source-setup.md has the queries that find those.\n  Then start over.",
            ),
            (
                StreamError::Decode {
                    position: lsn::position(0x16B3748),
                    detail: "truncated pgoutput message: missing datum bytes".into(),
                },
                "cannot decode a change from the replication stream at 0/16B3748: truncated pgoutput message: missing datum bytes",
            ),
            (
                StreamError::NoPlace {
                    table: Box::new(orders()),
                    column: "total".into(),
                    what: "NaN in a numeric with a size",
                    position: Some(lsn::position(0x16B3748)),
                },
                "public.orders: column total of a row holds NaN in a numeric with a size, in the change at 0/16B3748, and slip-stream cannot carry that. A restart meets the same row again. Correct the row on the source, or have no model read the column.",
            ),
            (
                StreamError::KeyChanged {
                    table: orders(),
                    column: "id".into(),
                    slot: "slot_a".into(),
                },
                "public.orders: key column id was dropped, renamed, given another type, or left out of the table's replica identity, and slot slot_a holds changes from before and after that. slip-stream cannot follow a change of a table's key.",
            ),
            (
                StreamError::KeyReplaced {
                    table: orders(),
                    before: vec!["id".into(), "region".into()],
                    now: NewKey::Columns(vec!["region".into(), "id".into()]),
                    slot: "slot_a".into(),
                },
                "public.orders: its key was (id, region) and is now (region, id), and slot slot_a holds changes from before and after that. slip-stream cannot follow a change of a table's key.",
            ),
            (
                StreamError::KeyRecollated {
                    table: orders(),
                    column: "code".into(),
                },
                "public.orders: the collation of key column code changed while its rows were copied, so rows may be missing.",
            ),
            (
                StreamError::ColumnChanged {
                    table: orders(),
                    column: "total".into(),
                    slot: "slot_a".into(),
                },
                "public.orders: column total, which a model reads, was added, dropped, renamed, or given another type, and slot slot_a holds changes from before and after that. slip-stream follows column changes from slice 4.7.",
            ),
            (
                StreamError::TableReplaced {
                    table: orders(),
                    slot: "slot_a".into(),
                },
                "public.orders: it was renamed, or another table took its name, and slot slot_a holds changes from before and after that. slip-stream cannot follow that.",
            ),
            (
                StreamError::PublicationMissing {
                    slot: "slot_a".into(),
                    publication: "pub_a".into(),
                },
                "publication pub_a does not exist for a change in slot slot_a: the publication was dropped, or the slot was created before it. Postgres cannot read the slot past that change. Create the publication if it is missing, then start over.",
            ),
            (
                StreamError::StartUnanswered {
                    slot: "slot_a".into(),
                    at: "rep@db:5432/app".into(),
                    limit: Duration::from_secs(30),
                },
                "cannot check slot slot_a and the tables on rep@db:5432/app before the stream starts: no answer within 30 s. A firewall may have dropped the session, which sits idle while the tables are copied. The next start resumes the copy.",
            ),
            (
                StreamError::ColumnsUnchecked {
                    table: orders(),
                    at: "rep@db:5432/app".into(),
                    reason: "connection closed".into(),
                },
                "public.orders may have changed, and slip-stream cannot read its columns and key from rep@db:5432/app: connection closed. It does not go on unchecked, because its key or a column it copies could be another one by now. The next start resumes the copy.",
            ),
            (
                StreamError::TransactionUnfinished {
                    table: orders(),
                    at: "rep@db:5432/app".into(),
                    application_name: "slip-stream".into(),
                    xid: 742,
                    limit: Duration::from_secs(30),
                },
                "public.orders: transaction 742 on the source rep@db:5432/app locked this table, as ALTER TABLE and TRUNCATE do, and wrote rows to it. The stream has them, but after 30 s the transaction is still not finished there. Until it is, slip-stream cannot tell whether the table's columns and key are the same ones, and it does not go on without knowing. A commit waits like this for a synchronous standby. If synchronous_standby_names covers slip-stream's own connection (application_name slip-stream), as '*' does, the commit waits for slip-stream while slip-stream waits for the commit. Leave slip-stream out of that setting on the source:\n  SHOW synchronous_standby_names;\n  ALTER SYSTEM SET synchronous_standby_names = '<the standbys, without slip-stream>';\n  SELECT pg_reload_conf();\n  Managed Postgres services set it in their parameter settings.",
            ),
            (
                StreamError::RowsUnfinished {
                    table: orders(),
                    at: "rep@db:5432/app".into(),
                    application_name: "slip-stream".into(),
                    xid: 742,
                    limit: Duration::from_secs(30),
                },
                "public.orders: transaction 742 on the source rep@db:5432/app moved a row to another key, and Postgres left a large value of it out of the stream. So slip-stream has to read the row, but after 30 s the transaction is still not finished there, and nobody can see yet what it did. A commit waits like this for a synchronous standby that does not answer. To see what it waits for, on the source:\n  SELECT pid, application_name, state, wait_event FROM pg_catalog.pg_stat_activity WHERE backend_xid::text = '742';\n  SHOW synchronous_standby_names;\nStart slip-stream again once it is finished: it goes on where it was.",
            ),
            (
                StreamError::Read {
                    table: orders(),
                    at: "rep@db:5432/app".into(),
                    reason: "connection closed".into(),
                },
                "a read of public.orders from rep@db:5432/app failed: connection closed",
            ),
            (
                StreamError::FillEnd {
                    at: "rep@db:5432/app".into(),
                    reason: "connection closed".into(),
                },
                "cannot read where the WAL of rep@db:5432/app ends: connection closed",
            ),
            (
                StreamError::Check(CheckError::NoSlot {
                    slot: "slot_a".into(),
                }),
                "replication slot slot_a does not exist\n  SELECT pg_create_logical_replication_slot('slot_a', 'pgoutput');",
            ),
        ];
        let mut starting_over = Vec::new();
        for (error, expected) in cases {
            assert_eq!(error.to_string(), expected);
            if error.starts_over() {
                let name = format!("{error:?}");
                starting_over.push(name.split([' ', '(']).next().unwrap().to_string());
            }
        }
        assert_eq!(
            starting_over,
            [
                "KeyLeftOut",
                "NoPlace",
                "KeyChanged",
                "KeyReplaced",
                "KeyRecollated",
                "ColumnChanged",
                "TableReplaced",
                "PublicationMissing",
            ]
        );

        let rejected = StreamError::KeyRejected {
            table: orders(),
            at: "rep@db:5432/app".into(),
            code: "22P02".into(),
        };
        assert!(rejected.starts_over());
        assert_eq!(
            rejected.to_string(),
            "the source rep@db:5432/app rejected the last key copied as a value of the key of public.orders (SQLSTATE 22P02): the key column's type, or an enum label in it, changed while the table was being copied, so the copy cannot resume after that key."
        );
    }

    #[test]
    fn s20_and_s21_read_as_specified() {
        let moved = StreamError::SlotMoved {
            slot: "slot_a".into(),
            startup: lsn::position(0x16B3748),
            now: lsn::position(0x16B5000),
        };
        assert!(moved.starts_over());
        assert_eq!(
            moved.to_string(),
            "replication slot slot_a moved from 0/16B3748 to 0/16B5000 while slip-stream was copying the tables: another program is reading from it. A slot cannot be shared, and the changes in between are lost to slip-stream."
        );

        let lost = |loss| StreamError::SlotLost {
            slot: "slot_a".into(),
            loss,
            progress: "slip-stream had read 500 of about 2000 rows".into(),
        };
        let wal_removed = lost(SlotLoss::WalRemoved {
            held: 3 << 30,
            limit_mb: 10240,
            suggested_gb: 24,
        });
        assert!(wal_removed.starts_over());
        assert_eq!(
            wal_removed.to_string(),
            "replication slot slot_a was invalidated: it held more WAL than max_slot_wal_keep_size (10.0 GB) allows, 3.0 GB when last checked. slip-stream had read 500 of about 2000 rows. Raise the limit before starting over; about 24 GB should cover the copy and the catch-up (an estimate):\n  ALTER SYSTEM SET max_slot_wal_keep_size = '24GB';\n  SELECT pg_reload_conf();\n  Managed Postgres services set it in their parameter settings."
        );
        let idle = lost(SlotLoss::IdleTimeout {
            timeout: "1d".into(),
        });
        assert!(idle.starts_over());
        assert_eq!(
            idle.to_string(),
            "replication slot slot_a was invalidated: it was idle for longer than idle_replication_slot_timeout (1d), and nothing reads it while slip-stream copies the tables. slip-stream had read 500 of about 2000 rows. Turn the timeout off before starting over:\n  ALTER SYSTEM SET idle_replication_slot_timeout = 0;\n  SELECT pg_reload_conf();\n  Managed Postgres services set it in their parameter settings."
        );
        let other = lost(SlotLoss::Other {
            reason: "rows_removed".into(),
        });
        assert!(other.starts_over());
        assert_eq!(
            other.to_string(),
            "replication slot slot_a was invalidated; Postgres gives the reason rows_removed. slip-stream had read 500 of about 2000 rows."
        );
    }

    #[test]
    fn a_check_that_no_longer_holds_starts_over_if_the_check_does() {
        let lost = StreamError::Check(CheckError::SlotInvalidated { slot: "s".into() });
        assert!(lost.starts_over());
        let gone = StreamError::Check(CheckError::NoSlot { slot: "s".into() });
        assert!(!gone.starts_over());
    }

    #[test]
    fn s22_reads_as_specified() {
        let error = StreamError::RecoveryConflicts {
            table: orders(),
            at: "rep@standby:5432/app".into(),
            tries: 5,
        };
        assert_eq!(
            error.to_string(),
            "the standby rep@standby:5432/app cancelled a read of public.orders 5 times in a row, because the read held up WAL replay. On the standby, have the primary keep the rows that queries there still need:\n  ALTER SYSTEM SET hot_standby_feedback = on;\n  SELECT pg_reload_conf();\n  or, if that is on already or a lock on the table is the cause, let replay wait longer before it cancels them:\n  ALTER SYSTEM SET max_standby_streaming_delay = '5min';\n  SELECT pg_reload_conf();\n  Managed Postgres services set these in their parameter settings. The next start resumes the copy."
        );
    }
}
