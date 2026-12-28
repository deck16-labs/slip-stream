//! What can go wrong once the source is checked: the stream and the reads of
//! the tables. Messages never hold a value read from a table, because values
//! are customer data.

use std::fmt;
use std::time::Duration;

use super::checks::CheckError;
use super::slot::{SlotLoss, limit_bytes, size, start_over_steps};
use crate::config::TableName;
use crate::pg::no_answer;
use crate::position::Position;

/// A problem with the stream or with a read of a table. Messages never
/// hold a value read from one.
#[derive(Debug)]
pub enum StreamError {
    /// R1
    Lost { at: String, reason: String },
    /// R2
    MissingValue {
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
        slot: String,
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
    KeyRecollated {
        table: TableName,
        column: String,
        slot: String,
    },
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
        slot: String,
    },
    /// S22: every try of a read was cancelled because it held up WAL replay
    /// on a standby.
    RecoveryConflicts {
        table: TableName,
        at: String,
        tries: usize,
    },
    /// S20: the slot's confirmed position moved past the one read at
    /// startup, so another program reads from it.
    SlotMoved {
        slot: String,
        startup: Position,
        now: Position,
    },
    /// S21: the source invalidated the slot during the fill or the catch-up.
    /// `progress` says how far the fill had come.
    SlotLost {
        slot: String,
        loss: SlotLoss,
        progress: String,
    },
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
            StreamError::MissingValue {
                table,
                column,
                position,
            } => write!(
                f,
                "{table}: a change at {position} left out the value of {column}, and slip-stream has no copy of it, so this change cannot be recovered. Set REPLICA IDENTITY FULL on {table}, then start over with a new slot and a new change file."
            ),
            StreamError::Decode { position, detail } => write!(
                f,
                "cannot decode a change from the replication stream at {position}: {detail}"
            ),
            StreamError::NoPlace {
                table,
                column,
                what,
                position,
                slot,
            } => {
                let place = match position {
                    Some(position) => format!("in the change at {position}"),
                    None => "while the table was being copied".to_string(),
                };
                write!(
                    f,
                    "{table}: column {column} of a row holds {what}, {place}, and slip-stream cannot carry that. A restart meets the same row again. Correct the row on the source, or have no model read the column.{}",
                    start_over_steps(slot)
                )
            }
            StreamError::KeyChanged {
                table,
                column,
                slot,
            } => write!(
                f,
                "{table}: key column {column} was dropped, renamed, given another type, or left out of the table's replica identity, and slot {slot} holds changes from before and after that. slip-stream cannot follow a change of a table's key.{}",
                start_over_steps(slot)
            ),
            StreamError::KeyReplaced {
                table,
                before,
                now,
                slot,
            } => write!(
                f,
                "{table}: its key was ({}) and is now {now}, and slot {slot} holds changes from before and after that. slip-stream cannot follow a change of a table's key.{}",
                before.join(", "),
                start_over_steps(slot)
            ),
            StreamError::KeyRecollated {
                table,
                column,
                slot,
            } => write!(
                f,
                "{table}: the collation of key column {column} changed while its rows were copied, so rows may be missing.{}",
                start_over_steps(slot)
            ),
            StreamError::ColumnChanged {
                table,
                column,
                slot,
            } => write!(
                f,
                "{table}: column {column}, which a model reads, was added, dropped, renamed, or given another type, and slot {slot} holds changes from before and after that. slip-stream follows column changes from slice 4.7.{}",
                start_over_steps(slot)
            ),
            StreamError::TableReplaced { table, slot } => write!(
                f,
                "{table}: it was renamed, or another table took its name, and slot {slot} holds changes from before and after that. slip-stream cannot follow that.{}",
                start_over_steps(slot)
            ),
            StreamError::PublicationMissing { slot, publication } => write!(
                f,
                "publication {publication} does not exist for a change in slot {slot}: the publication was dropped, or the slot was created before it. Postgres cannot read the slot past that change. Create the publication if it is missing, then recreate the slot:\n  SELECT pg_drop_replication_slot('{slot}');\n  SELECT pg_create_logical_replication_slot('{slot}', 'pgoutput');\n  If the change file already has changes, start a new file too."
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
            StreamError::Read { table, at, reason } => {
                write!(f, "a read of {table} from {at} failed: {reason}")
            }
            StreamError::FillEnd { at, reason } => {
                write!(f, "cannot read where the WAL of {at} ends: {reason}")
            }
            StreamError::KeyRejected {
                table,
                at,
                code,
                slot,
            } => write!(
                f,
                "the source {at} rejected the last key copied as a value of the key of {table} (SQLSTATE {code}): the key column's type, or an enum label in it, changed while the table was being copied, so the copy cannot resume after that key.{}",
                start_over_steps(slot)
            ),
            StreamError::RecoveryConflicts { table, at, tries } => write!(
                f,
                "the standby {at} cancelled a read of {table} {tries} times in a row, because the read held up WAL replay. On the standby, have the primary keep the rows that queries there still need:\n  ALTER SYSTEM SET hot_standby_feedback = on;\n  SELECT pg_reload_conf();\n  or, if that is on already or a lock on the table is the cause, let replay wait longer before it cancels them:\n  ALTER SYSTEM SET max_standby_streaming_delay = '5min';\n  SELECT pg_reload_conf();\n  Managed Postgres services set these in their parameter settings. The next start resumes the copy."
            ),
            StreamError::SlotMoved { slot, startup, now } => write!(
                f,
                "replication slot {slot} moved from {startup} to {now} while slip-stream was copying the tables: another program is reading from it. A slot cannot be shared, and the changes in between are lost to slip-stream.{}",
                start_over_steps(slot)
            ),
            StreamError::SlotLost {
                slot,
                loss,
                progress,
            } => {
                let steps = start_over_steps(slot);
                match loss {
                    SlotLoss::WalRemoved {
                        held,
                        limit_mb,
                        suggested_gb: g,
                    } => write!(
                        f,
                        "replication slot {slot} was invalidated: it held more WAL than max_slot_wal_keep_size ({}) allows, {} when last checked. {progress}. Raise the limit before starting over; about {g} GB should cover the copy and the catch-up (an estimate):\n  ALTER SYSTEM SET max_slot_wal_keep_size = '{g}GB';\n  SELECT pg_reload_conf();\n  Managed Postgres services set it in their parameter settings.{steps}",
                        size(limit_bytes(*limit_mb)),
                        size(*held)
                    ),
                    SlotLoss::IdleTimeout { timeout } => write!(
                        f,
                        "replication slot {slot} was invalidated: it was idle for longer than idle_replication_slot_timeout ({timeout}), and nothing reads it while slip-stream copies the tables. {progress}. Turn the timeout off before starting over:\n  ALTER SYSTEM SET idle_replication_slot_timeout = 0;\n  SELECT pg_reload_conf();\n  Managed Postgres services set it in their parameter settings.{steps}"
                    ),
                    SlotLoss::Other { reason } => write!(
                        f,
                        "replication slot {slot} was invalidated; Postgres gives the reason {reason}. {progress}.{steps}"
                    ),
                }
            }
            StreamError::Check(error) => fmt::Display::fmt(error, f),
        }
    }
}

impl std::error::Error for StreamError {}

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
                StreamError::MissingValue {
                    table: orders(),
                    column: "note".into(),
                    position: Position(0x16B3748),
                },
                "public.orders: a change at 0/16B3748 left out the value of note, and slip-stream has no copy of it, so this change cannot be recovered. Set REPLICA IDENTITY FULL on public.orders, then start over with a new slot and a new change file.",
            ),
            (
                StreamError::Decode {
                    position: Position(0x16B3748),
                    detail: "truncated pgoutput message: missing datum bytes".into(),
                },
                "cannot decode a change from the replication stream at 0/16B3748: truncated pgoutput message: missing datum bytes",
            ),
            (
                StreamError::NoPlace {
                    table: Box::new(orders()),
                    column: "total".into(),
                    what: "NaN in a numeric with a size",
                    position: Some(Position(0x16B3748)),
                    slot: "slot_a".into(),
                },
                "public.orders: column total of a row holds NaN in a numeric with a size, in the change at 0/16B3748, and slip-stream cannot carry that. A restart meets the same row again. Correct the row on the source, or have no model read the column.\n  To start over, recreate the slot on the source:\n    SELECT pg_drop_replication_slot('slot_a');\n    SELECT pg_create_logical_replication_slot('slot_a', 'pgoutput');\n  and start the destination over too: drop the copy and slip-stream's tables in a postgres destination's schema (docs/postgres-destination-setup.md, \"Starting over\"), or start a new file for a jsonl destination.",
            ),
            (
                StreamError::KeyChanged {
                    table: orders(),
                    column: "id".into(),
                    slot: "slot_a".into(),
                },
                "public.orders: key column id was dropped, renamed, given another type, or left out of the table's replica identity, and slot slot_a holds changes from before and after that. slip-stream cannot follow a change of a table's key.\n  To start over, recreate the slot on the source:\n    SELECT pg_drop_replication_slot('slot_a');\n    SELECT pg_create_logical_replication_slot('slot_a', 'pgoutput');\n  and start the destination over too: drop the copy and slip-stream's tables in a postgres destination's schema (docs/postgres-destination-setup.md, \"Starting over\"), or start a new file for a jsonl destination.",
            ),
            (
                StreamError::KeyReplaced {
                    table: orders(),
                    before: vec!["id".into(), "region".into()],
                    now: NewKey::Columns(vec!["region".into(), "id".into()]),
                    slot: "slot_a".into(),
                },
                "public.orders: its key was (id, region) and is now (region, id), and slot slot_a holds changes from before and after that. slip-stream cannot follow a change of a table's key.\n  To start over, recreate the slot on the source:\n    SELECT pg_drop_replication_slot('slot_a');\n    SELECT pg_create_logical_replication_slot('slot_a', 'pgoutput');\n  and start the destination over too: drop the copy and slip-stream's tables in a postgres destination's schema (docs/postgres-destination-setup.md, \"Starting over\"), or start a new file for a jsonl destination.",
            ),
            (
                StreamError::KeyRecollated {
                    table: orders(),
                    column: "code".into(),
                    slot: "slot_a".into(),
                },
                "public.orders: the collation of key column code changed while its rows were copied, so rows may be missing.\n  To start over, recreate the slot on the source:\n    SELECT pg_drop_replication_slot('slot_a');\n    SELECT pg_create_logical_replication_slot('slot_a', 'pgoutput');\n  and start the destination over too: drop the copy and slip-stream's tables in a postgres destination's schema (docs/postgres-destination-setup.md, \"Starting over\"), or start a new file for a jsonl destination.",
            ),
            (
                StreamError::ColumnChanged {
                    table: orders(),
                    column: "total".into(),
                    slot: "slot_a".into(),
                },
                "public.orders: column total, which a model reads, was added, dropped, renamed, or given another type, and slot slot_a holds changes from before and after that. slip-stream follows column changes from slice 4.7.\n  To start over, recreate the slot on the source:\n    SELECT pg_drop_replication_slot('slot_a');\n    SELECT pg_create_logical_replication_slot('slot_a', 'pgoutput');\n  and start the destination over too: drop the copy and slip-stream's tables in a postgres destination's schema (docs/postgres-destination-setup.md, \"Starting over\"), or start a new file for a jsonl destination.",
            ),
            (
                StreamError::TableReplaced {
                    table: orders(),
                    slot: "slot_a".into(),
                },
                "public.orders: it was renamed, or another table took its name, and slot slot_a holds changes from before and after that. slip-stream cannot follow that.\n  To start over, recreate the slot on the source:\n    SELECT pg_drop_replication_slot('slot_a');\n    SELECT pg_create_logical_replication_slot('slot_a', 'pgoutput');\n  and start the destination over too: drop the copy and slip-stream's tables in a postgres destination's schema (docs/postgres-destination-setup.md, \"Starting over\"), or start a new file for a jsonl destination.",
            ),
            (
                StreamError::PublicationMissing {
                    slot: "slot_a".into(),
                    publication: "pub_a".into(),
                },
                "publication pub_a does not exist for a change in slot slot_a: the publication was dropped, or the slot was created before it. Postgres cannot read the slot past that change. Create the publication if it is missing, then recreate the slot:\n  SELECT pg_drop_replication_slot('slot_a');\n  SELECT pg_create_logical_replication_slot('slot_a', 'pgoutput');\n  If the change file already has changes, start a new file too.",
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
        for (error, expected) in cases {
            assert_eq!(error.to_string(), expected);
        }

        let rejected = StreamError::KeyRejected {
            table: orders(),
            at: "rep@db:5432/app".into(),
            code: "22P02".into(),
            slot: "slot_a".into(),
        };
        assert_eq!(
            rejected.to_string(),
            format!(
                "the source rep@db:5432/app rejected the last key copied as a value of the key of public.orders (SQLSTATE 22P02): the key column's type, or an enum label in it, changed while the table was being copied, so the copy cannot resume after that key.{STEPS}"
            )
        );
    }

    /// The start-over steps for slot `slot_a`.
    const STEPS: &str = "\n  To start over, recreate the slot on the source:\n    SELECT pg_drop_replication_slot('slot_a');\n    SELECT pg_create_logical_replication_slot('slot_a', 'pgoutput');\n  and start the destination over too: drop the copy and slip-stream's tables in a postgres destination's schema (docs/postgres-destination-setup.md, \"Starting over\"), or start a new file for a jsonl destination.";

    #[test]
    fn s20_and_s21_read_as_specified() {
        let moved = StreamError::SlotMoved {
            slot: "slot_a".into(),
            startup: Position(0x16B3748),
            now: Position(0x16B5000),
        };
        assert_eq!(
            moved.to_string(),
            format!(
                "replication slot slot_a moved from 0/16B3748 to 0/16B5000 while slip-stream was copying the tables: another program is reading from it. A slot cannot be shared, and the changes in between are lost to slip-stream.{STEPS}"
            )
        );

        let lost = |loss| StreamError::SlotLost {
            slot: "slot_a".into(),
            loss,
            progress: "slip-stream had copied 500 of about 2000 rows".into(),
        };
        let wal_removed = lost(SlotLoss::WalRemoved {
            held: 3 << 30,
            limit_mb: 10240,
            suggested_gb: 24,
        });
        assert_eq!(
            wal_removed.to_string(),
            format!(
                "replication slot slot_a was invalidated: it held more WAL than max_slot_wal_keep_size (10.0 GB) allows, 3.0 GB when last checked. slip-stream had copied 500 of about 2000 rows. Raise the limit before starting over; about 24 GB should cover the copy and the catch-up (an estimate):\n  ALTER SYSTEM SET max_slot_wal_keep_size = '24GB';\n  SELECT pg_reload_conf();\n  Managed Postgres services set it in their parameter settings.{STEPS}"
            )
        );
        let idle = lost(SlotLoss::IdleTimeout {
            timeout: "1d".into(),
        });
        assert_eq!(
            idle.to_string(),
            format!(
                "replication slot slot_a was invalidated: it was idle for longer than idle_replication_slot_timeout (1d), and nothing reads it while slip-stream copies the tables. slip-stream had copied 500 of about 2000 rows. Turn the timeout off before starting over:\n  ALTER SYSTEM SET idle_replication_slot_timeout = 0;\n  SELECT pg_reload_conf();\n  Managed Postgres services set it in their parameter settings.{STEPS}"
            )
        );
        let other = lost(SlotLoss::Other {
            reason: "rows_removed".into(),
        });
        assert_eq!(
            other.to_string(),
            format!(
                "replication slot slot_a was invalidated; Postgres gives the reason rows_removed. slip-stream had copied 500 of about 2000 rows.{STEPS}"
            )
        );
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
