//! The replication slot during the fill: the WAL it holds, the room it has
//! left before the source invalidates it, and the texts that report them.
//! The reader runs the query; the source keeps the watch.

use super::checks::sql_literal;
use crate::fill::FillStage;

pub const MB: u64 = 1 << 20;
pub const GB: u64 = 1 << 30;

/// Below 1 GB: whole MB, rounded ("0 MB", "512 MB"); from 1 GB: "{:.1} GB".
pub fn size(bytes: u64) -> String {
    if bytes < GB {
        format!("{} MB", (bytes + MB / 2) / MB)
    } else {
        format!("{:.1} GB", bytes as f64 / GB as f64)
    }
}

/// `max_slot_wal_keep_size` in bytes; none for no limit.
pub(super) fn limit_bytes(limit_mb: i64) -> u64 {
    u64::try_from(limit_mb).unwrap_or(0) * MB
}

/// The slot's room in bytes: none once it is past its limit.
fn room(safe_wal_size: Option<i64>) -> u64 {
    safe_wal_size
        .and_then(|bytes| u64::try_from(bytes).ok())
        .unwrap_or(0)
}

/// The slot as `pg_replication_slots` and the settings show it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotState {
    pub wal_status: Option<String>,
    pub safe_wal_size: Option<i64>,
    pub held: Option<u64>,
    /// invalidation_reason (17+), or "rows_removed" when `conflicting` with
    /// its WAL still there (16).
    pub reason: Option<String>,
    /// max_slot_wal_keep_size in MB; -1 is no limit.
    pub limit_mb: i64,
    /// idle_replication_slot_timeout as current_setting shows it, when not 0 (18+).
    pub idle_timeout: Option<String>,
}

impl SlotState {
    /// Whether the source invalidated the slot: `wal_status` is `lost`, or
    /// Postgres gives a reason.
    pub fn lost(&self) -> bool {
        self.wal_status.as_deref() == Some("lost") || self.reason.is_some()
    }

    /// Past its limit: the next checkpoint removes the WAL it needs.
    pub fn unreserved(&self) -> bool {
        self.wal_status.as_deref() == Some("unreserved")
    }

    fn has_limit(&self) -> bool {
        self.limit_mb >= 0
    }

    fn held(&self) -> u64 {
        self.held.unwrap_or(0)
    }
}

/// The share of the rows copied so far, from the estimate; 1 while catching up.
pub fn share(stage: FillStage, estimate: Option<u64>) -> Option<f64> {
    match (stage, estimate) {
        (FillStage::CatchingUp, _) => Some(1.0),
        (FillStage::Copying { rows_copied }, Some(estimate)) if rows_copied > 0 && estimate > 0 => {
            Some((rows_copied as f64 / estimate as f64).min(1.0))
        }
        _ => None,
    }
}

/// A `max_slot_wal_keep_size`, in whole GB, that should let the copy and
/// the catch-up finish: twice the WAL held, divided by the share copied, or
/// four times the limit without a share; at least 1 GB above the limit.
pub fn suggested_limit_gb(held: u64, limit_mb: i64, share: Option<f64>) -> u64 {
    let limit = limit_bytes(limit_mb) as f64;
    let wanted = match share {
        Some(share) if share > 0.0 => 2.0 * held as f64 / share,
        _ => 4.0 * limit,
    };
    (wanted.max(limit + GB as f64) / GB as f64).ceil() as u64
}

/// 0; 1 below a quarter of `start_room`; 2 below a tenth, or wal_status unreserved.
pub fn room_level(start_room: Option<i64>, state: &SlotState) -> u8 {
    if state.unreserved() {
        return 2;
    }
    match (start_room, state.safe_wal_size) {
        (Some(start), Some(room)) if start > 0 => {
            if room.saturating_mul(10) < start {
                2
            } else if room.saturating_mul(4) < start {
                1
            } else {
                0
            }
        }
        _ => 0,
    }
}

/// How far the fill has come, as a sentence without its full stop.
pub fn progress_text(stage: FillStage, estimate: Option<u64>, past: bool) -> String {
    let (has, is) = if past { ("had", "was") } else { ("has", "is") };
    match (stage, estimate) {
        (FillStage::Copying { rows_copied }, Some(estimate)) => {
            format!("slip-stream {has} copied {rows_copied} of about {estimate} rows")
        }
        (FillStage::Copying { rows_copied }, None) => {
            format!("slip-stream {has} copied {rows_copied} rows")
        }
        (FillStage::CatchingUp, _) => {
            format!("slip-stream {has} copied every row and {is} catching up")
        }
    }
}

/// The slot's room when the fill starts, and how to raise its limit.
pub fn fill_start_status(state: &SlotState) -> String {
    let held = size(state.held());
    if state.has_limit() {
        format!(
            "the slot holds {held} of WAL and can hold {} more before the source invalidates it; the copy and the catch-up must finish before then. To raise the limit without a restart: ALTER SYSTEM SET max_slot_wal_keep_size = '<size>'; SELECT pg_reload_conf();",
            size(room(state.safe_wal_size))
        )
    } else {
        format!(
            "the slot holds {held} of WAL; max_slot_wal_keep_size is -1, so the source keeps the slot's WAL on its disk until the catch-up passes it, and its free disk space is the limit"
        )
    }
}

/// The slot's room, for a progress line.
pub fn status(state: &SlotState) -> String {
    let held = size(state.held());
    if state.has_limit() {
        format!(
            "the slot holds {held} of WAL and can hold {} more",
            size(room(state.safe_wal_size))
        )
    } else {
        format!("the slot holds {held} of WAL")
    }
}

/// W1: the slot's room is running out.
pub fn low_room_warning(
    slot: &str,
    state: &SlotState,
    start_room: Option<i64>,
    stage: FillStage,
    estimate: Option<u64>,
) -> String {
    let standing = if state.unreserved() {
        format!(
            "is past max_slot_wal_keep_size ({}), and the source removes the WAL it needs at the next checkpoint (wal_status is unreserved)",
            size(limit_bytes(state.limit_mb))
        )
    } else {
        format!(
            "can hold only {} more WAL before the source invalidates it, down from {} when slip-stream first checked it",
            size(room(state.safe_wal_size)),
            size(room(start_room))
        )
    };
    let g = suggested_limit_gb(state.held(), state.limit_mb, share(stage, estimate));
    format!(
        "replication slot {slot} {standing}; it holds {}. {}. Raise max_slot_wal_keep_size to about {g} GB (an estimate) so the copy and the catch-up can finish:\n  ALTER SYSTEM SET max_slot_wal_keep_size = '{g}GB';\n  SELECT pg_reload_conf();\n  Managed Postgres services set it in their parameter settings. slip-stream keeps going and needs no restart.",
        size(state.held()),
        progress_text(stage, estimate, false)
    )
}

/// W2: an idle-slot timeout could invalidate the slot during the copy.
pub fn idle_timeout_warning(slot: &str, timeout: &str, estimate: Option<u64>) -> String {
    let rows = match estimate {
        Some(estimate) => format!("about {estimate} rows"),
        None => "its row count is unknown".to_string(),
    };
    format!(
        "idle_replication_slot_timeout is {timeout} on the source, and nothing reads replication slot {slot} until slip-stream has copied the table ({rows}). If the slot goes unread for longer than that, counted from when it was made or last read, a checkpoint invalidates it and the copy must start over. Turn the timeout off, or raise it to cover the copy too:\n  ALTER SYSTEM SET idle_replication_slot_timeout = 0;\n  SELECT pg_reload_conf();\n  Managed Postgres services set it in their parameter settings. slip-stream keeps going and needs no restart."
    )
}

/// Why the source invalidated the slot, with what S21's steps need.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SlotLoss {
    WalRemoved {
        held: u64,
        limit_mb: i64,
        suggested_gb: u64,
    },
    IdleTimeout {
        timeout: String,
    },
    Other {
        reason: String,
    },
}

/// The cause of a lost slot. `last_held` is the WAL the slot held at the
/// last check: a slot that has lost its WAL no longer says.
pub fn loss(state: &SlotState, last_held: u64, share: Option<f64>) -> SlotLoss {
    match state.reason.as_deref() {
        None | Some("wal_removed") => {
            let held = state.held.map_or(last_held, |held| held.max(last_held));
            SlotLoss::WalRemoved {
                held,
                limit_mb: state.limit_mb,
                suggested_gb: suggested_limit_gb(held, state.limit_mb, share),
            }
        }
        Some("idle_timeout") => SlotLoss::IdleTimeout {
            timeout: state
                .idle_timeout
                .clone()
                .unwrap_or_else(|| "its set value".to_string()),
        },
        Some(reason) => SlotLoss::Other {
            reason: reason.to_string(),
        },
    }
}

/// How to start over with a new slot and a new destination, for the end of
/// a message.
pub fn start_over_steps(slot: &str) -> String {
    let lit = sql_literal(slot);
    format!(
        "\n  To start over, recreate the slot on the source:\n    SELECT pg_drop_replication_slot({lit});\n    SELECT pg_create_logical_replication_slot({lit}, 'pgoutput');\n  and start the destination over too: drop the copy and slip-stream's tables in a postgres destination's schema (docs/postgres-destination-setup.md, \"Starting over\"), or start a new file for a jsonl destination."
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn state(wal_status: &str, safe_wal_size: Option<i64>, held: u64, limit_mb: i64) -> SlotState {
        SlotState {
            wal_status: Some(wal_status.to_string()),
            safe_wal_size,
            held: Some(held),
            reason: None,
            limit_mb,
            idle_timeout: None,
        }
    }

    #[test]
    fn sizes_read_as_postgres_writes_them() {
        assert_eq!(size(0), "0 MB");
        assert_eq!(size(1_572_864), "2 MB");
        assert_eq!(size(512 * MB), "512 MB");
        assert_eq!(size(GB), "1.0 GB");
        assert_eq!(size(3 * GB / 2), "1.5 GB");
        assert_eq!(size(12 * GB), "12.0 GB");
    }

    #[test]
    fn the_suggested_limit_errs_high() {
        assert_eq!(suggested_limit_gb(3 * GB, 10240, Some(0.25)), 24);
        assert_eq!(suggested_limit_gb(GB, 10240, Some(1.0)), 11);
        assert_eq!(suggested_limit_gb(GB, 10240, None), 40);
        assert_eq!(suggested_limit_gb(3 * GB / 2, 4096, Some(0.4)), 8);
        assert_eq!(suggested_limit_gb(0, 64, Some(0.5)), 2);
    }

    #[test]
    fn the_share_copied_comes_from_the_estimate() {
        let copying = |rows_copied| FillStage::Copying { rows_copied };
        assert_eq!(share(copying(500), Some(2000)), Some(0.25));
        assert_eq!(share(copying(3000), Some(2000)), Some(1.0));
        assert_eq!(share(copying(0), Some(2000)), None);
        assert_eq!(share(copying(500), None), None);
        assert_eq!(share(copying(500), Some(0)), None);
        assert_eq!(share(FillStage::CatchingUp, None), Some(1.0));
    }

    #[test]
    fn the_room_level_rises_at_a_quarter_and_a_tenth() {
        let room = |safe| state("reserved", safe, 0, 1);
        assert_eq!(room_level(Some(1000), &room(Some(300))), 0);
        assert_eq!(room_level(Some(1000), &room(Some(249))), 1);
        assert_eq!(room_level(Some(1000), &room(Some(99))), 2);
        let unreserved = state("unreserved", Some(-5), 0, 1);
        assert_eq!(room_level(Some(1000), &unreserved), 2);

        // with no start, only unreserved counts
        assert_eq!(room_level(None, &room(Some(1))), 0);
        assert_eq!(room_level(None, &unreserved), 2);

        assert_eq!(room_level(Some(1000), &room(None)), 0);
    }

    #[test]
    fn the_cause_of_a_lost_slot_picks_its_steps() {
        let lost = |wal_status: &str, reason: Option<&str>, idle_timeout: Option<&str>| SlotState {
            wal_status: Some(wal_status.to_string()),
            safe_wal_size: None,
            held: None,
            reason: reason.map(String::from),
            limit_mb: 10240,
            idle_timeout: idle_timeout.map(String::from),
        };
        let wal_removed = SlotLoss::WalRemoved {
            held: 3 * GB,
            limit_mb: 10240,
            suggested_gb: 24,
        };

        let removed = lost("lost", Some("wal_removed"), None);
        assert!(removed.lost());
        assert_eq!(loss(&removed, 3 * GB, Some(0.25)), wal_removed);

        // before 17, Postgres gives no reason, and WAL is the only cause
        let before_17 = lost("lost", None, None);
        assert!(before_17.lost());
        assert_eq!(loss(&before_17, 3 * GB, Some(0.25)), wal_removed);

        let idle = lost("lost", Some("idle_timeout"), Some("1d"));
        assert_eq!(
            loss(&idle, 0, None),
            SlotLoss::IdleTimeout {
                timeout: "1d".into()
            }
        );
        // turned off since
        let idle = lost("lost", Some("idle_timeout"), None);
        assert_eq!(
            loss(&idle, 0, None),
            SlotLoss::IdleTimeout {
                timeout: "its set value".into()
            }
        );

        // 16 reports a conflict with recovery as `conflicting` only
        let conflict = lost("reserved", Some("rows_removed"), None);
        assert!(conflict.lost());
        assert_eq!(
            loss(&conflict, 0, None),
            SlotLoss::Other {
                reason: "rows_removed".into()
            }
        );

        assert!(!state("unreserved", Some(-5), 0, 1).lost());
    }

    const W1_TAIL: &str = "\n  SELECT pg_reload_conf();\n  Managed Postgres services set it in their parameter settings. slip-stream keeps going and needs no restart.";

    #[test]
    fn every_slot_text_reads_as_specified() {
        let shrinking = state("reserved", Some(2 * GB as i64), 3 * GB, 10240);
        assert_eq!(
            low_room_warning(
                "slip_stream_app",
                &shrinking,
                Some(9 * GB as i64),
                FillStage::Copying { rows_copied: 500 },
                Some(2000)
            ),
            format!(
                "replication slot slip_stream_app can hold only 2.0 GB more WAL before the source invalidates it, down from 9.0 GB when slip-stream first checked it; it holds 3.0 GB. slip-stream has copied 500 of about 2000 rows. Raise max_slot_wal_keep_size to about 24 GB (an estimate) so the copy and the catch-up can finish:\n  ALTER SYSTEM SET max_slot_wal_keep_size = '24GB';{W1_TAIL}"
            )
        );
        let unreserved = state("unreserved", Some(-50 * MB as i64), 3 * GB / 2, 1024);
        assert_eq!(
            low_room_warning(
                "slip_stream_app",
                &unreserved,
                Some(GB as i64),
                FillStage::CatchingUp,
                Some(2000)
            ),
            format!(
                "replication slot slip_stream_app is past max_slot_wal_keep_size (1.0 GB), and the source removes the WAL it needs at the next checkpoint (wal_status is unreserved); it holds 1.5 GB. slip-stream has copied every row and is catching up. Raise max_slot_wal_keep_size to about 3 GB (an estimate) so the copy and the catch-up can finish:\n  ALTER SYSTEM SET max_slot_wal_keep_size = '3GB';{W1_TAIL}"
            )
        );

        let w2_tail = ". If the slot goes unread for longer than that, counted from when it was made or last read, a checkpoint invalidates it and the copy must start over. Turn the timeout off, or raise it to cover the copy too:\n  ALTER SYSTEM SET idle_replication_slot_timeout = 0;\n  SELECT pg_reload_conf();\n  Managed Postgres services set it in their parameter settings. slip-stream keeps going and needs no restart.";
        assert_eq!(
            idle_timeout_warning("slip_stream_app", "1d", Some(2000)),
            format!(
                "idle_replication_slot_timeout is 1d on the source, and nothing reads replication slot slip_stream_app until slip-stream has copied the table (about 2000 rows){w2_tail}"
            )
        );
        assert_eq!(
            idle_timeout_warning("slip_stream_app", "30min", None),
            format!(
                "idle_replication_slot_timeout is 30min on the source, and nothing reads replication slot slip_stream_app until slip-stream has copied the table (its row count is unknown){w2_tail}"
            )
        );

        let limited = state("reserved", Some(19 * GB as i64 / 2), 512 * MB, 10240);
        assert_eq!(
            fill_start_status(&limited),
            "the slot holds 512 MB of WAL and can hold 9.5 GB more before the source invalidates it; the copy and the catch-up must finish before then. To raise the limit without a restart: ALTER SYSTEM SET max_slot_wal_keep_size = '<size>'; SELECT pg_reload_conf();"
        );
        let unlimited = state("reserved", None, 1_572_864, -1);
        assert_eq!(
            fill_start_status(&unlimited),
            "the slot holds 2 MB of WAL; max_slot_wal_keep_size is -1, so the source keeps the slot's WAL on its disk until the catch-up passes it, and its free disk space is the limit"
        );
        assert_eq!(
            status(&limited),
            "the slot holds 512 MB of WAL and can hold 9.5 GB more"
        );
        // past the limit, the room is none
        assert_eq!(
            status(&unreserved),
            "the slot holds 1.5 GB of WAL and can hold 0 MB more"
        );
        assert_eq!(status(&unlimited), "the slot holds 2 MB of WAL");

        let copying = FillStage::Copying { rows_copied: 500 };
        assert_eq!(
            progress_text(copying, Some(2000), true),
            "slip-stream had copied 500 of about 2000 rows"
        );
        assert_eq!(
            progress_text(copying, None, false),
            "slip-stream has copied 500 rows"
        );
        assert_eq!(
            progress_text(copying, None, true),
            "slip-stream had copied 500 rows"
        );
        assert_eq!(
            progress_text(FillStage::CatchingUp, Some(2000), true),
            "slip-stream had copied every row and was catching up"
        );

        assert_eq!(
            start_over_steps("slip_stream_app"),
            "\n  To start over, recreate the slot on the source:\n    SELECT pg_drop_replication_slot('slip_stream_app');\n    SELECT pg_create_logical_replication_slot('slip_stream_app', 'pgoutput');\n  and start the destination over too: drop the copy and slip-stream's tables in a postgres destination's schema (docs/postgres-destination-setup.md, \"Starting over\"), or start a new file for a jsonl destination."
        );
    }
}
