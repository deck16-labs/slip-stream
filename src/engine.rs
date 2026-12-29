//! The engine: runs the models over a source's rows to fill a new destination,
//! then over the source's events, and confirms positions back to the source only
//! after the destination has made them durable.

#[cfg(test)]
mod fake;
mod fill;
mod models;

use std::future::Future;
use std::time::Duration;

use tokio::time::{Instant, sleep_until};

use crate::dest::Destination;
use crate::fill::{FillReport, FillStage};
use crate::position::Position;
use crate::source::{ANSWER_LIMIT, Source, SourceEvent};

use models::Models;

pub use fill::{FillStart, fill};
pub use models::{ModelError, RowAt};

/// When the engine flushes, confirms, records a quiet stream's progress, and
/// reports on a fill.
#[derive(Debug, Clone, Copy)]
pub struct Timings {
    /// The longest a marker waits for the flush that makes it durable. A flush
    /// that comes due inside a source transaction waits for its commit.
    pub flush_delay: Duration,
    /// How long after the last marker a position the source reported between
    /// transactions is written as a progress marker.
    pub quiet: Duration,
    /// The least time between two confirmations to the source.
    pub confirm_every: Duration,
    /// During the fill, the least time between two flushes.
    pub fill_flush_every: Duration,
    /// How often the fill and the catch-up check the source and log how far
    /// they have come.
    pub report_every: Duration,
    /// How long the source goes on asking for what it must know before it gives
    /// another event. Its own to keep: the engine drops what it asks whenever
    /// another of these comes due.
    pub answer_limit: Duration,
}

impl Default for Timings {
    fn default() -> Self {
        Timings {
            flush_delay: Duration::from_millis(100),
            quiet: Duration::from_secs(10),
            confirm_every: Duration::from_secs(1),
            fill_flush_every: Duration::from_secs(1),
            report_every: Duration::from_secs(10),
            answer_limit: ANSWER_LIMIT,
        }
    }
}

/// What stopped the fill or the stream: the source's error, the destination's,
/// or a row that a model cannot compute.
#[derive(Debug)]
pub enum EngineError<S, D> {
    Source(S),
    Destination(D),
    Model(ModelError),
}

/// What the destination holds durably, and what the source was told.
struct Durability {
    /// The last position the destination reported durable.
    durable: Position,
    /// The last position confirmed to the source.
    confirmed: Position,
    last_confirm_at: Option<Instant>,
    confirm_every: Duration,
}

impl Durability {
    /// Flushes the destination, and confirms what it reports durable when
    /// `confirm` is set; never anything the destination has not reported.
    async fn flush<S: Source, D: Destination>(
        &mut self,
        source: &mut S,
        dest: &mut D,
        confirm: bool,
    ) -> Result<(), EngineError<S::Error, D::Error>> {
        if let Some(position) = dest
            .flush(confirm)
            .await
            .map_err(EngineError::Destination)?
        {
            self.durable = position;
            if confirm {
                source.confirm(position);
                self.confirmed = position;
                self.last_confirm_at = Some(Instant::now());
            }
        }
        Ok(())
    }

    /// A flush that is due confirms unless it confirmed within `confirm_every`.
    async fn flush_due<S: Source, D: Destination>(
        &mut self,
        source: &mut S,
        dest: &mut D,
    ) -> Result<(), EngineError<S::Error, D::Error>> {
        let confirm = self
            .last_confirm_at
            .is_none_or(|at| at.elapsed() >= self.confirm_every);
        self.flush(source, dest, confirm).await
    }

    /// When a durable position still waits to be confirmed, the time it may be.
    fn confirm_at(&self) -> Option<Instant> {
        if self.durable > self.confirmed {
            self.last_confirm_at.map(|at| at + self.confirm_every)
        } else {
            None
        }
    }
}

/// Streams `source` through its plan's models into `dest` until `stop` resolves
/// or the source ends. Transactions whose `Begin.commit` is below `resume`, the
/// destination's position, are skipped. Flushes happen only between source
/// transactions, and a position is confirmed to the source, at most once per
/// `confirm_every`, only after `dest.flush` has reported it durable. A stop or
/// the source's end inside a transaction discards it and confirms nothing. A
/// clean stop returns the last position the destination reported durable, or
/// `resume`.
///
/// A row that a model cannot compute stops the stream at its transaction's
/// commit, before anything of that transaction is committed. Like any error, it
/// leaves what was already sent unfinished, for the destination to undo.
///
/// `fill_end` is where the fill ended, unless the destination is already past it.
/// Until that position is durable the destination is catching up: the source is
/// checked and the way left logged every `report_every`, and a position the source
/// reports at or past the fill end is written and flushed at once.
pub async fn stream<S: Source, D: Destination>(
    source: &mut S,
    dest: &mut D,
    resume: Position,
    fill_end: Option<Position>,
    timings: Timings,
    stop: impl Future<Output = ()>,
) -> Result<Position, EngineError<S::Error, D::Error>> {
    tokio::pin!(stop);
    let mut models = Models::new(source.plan().clone());
    let mut state = Durability {
        durable: resume,
        confirmed: resume,
        last_confirm_at: None,
        confirm_every: timings.confirm_every,
    };
    let mut last_marker = resume;
    let mut in_txn = false;
    let mut skipping = false;
    let mut first_unflushed: Option<Instant> = None;
    let mut last_marker_at = Instant::now();
    // The furthest position the source reported between transactions, past
    // the last marker.
    let mut pending_progress: Option<Position> = None;
    let mut report_at = Instant::now() + timings.report_every;
    if fill_end.is_some_and(|end| end <= resume) {
        // Nothing to catch up on: say so, so that the destination knows.
        dest.progress(resume)
            .await
            .map_err(EngineError::Destination)?;
        state.flush(source, dest, true).await?;
    }
    loop {
        // The fill end, until it is durable.
        let catching_up_to = fill_end.filter(|end| state.durable < *end);
        let flush_at = first_unflushed.map(|at| at + timings.flush_delay);
        let quiet_at = last_marker_at + timings.quiet;
        // Never inside a transaction: recovery could cut the file there.
        let progress_due = !in_txn && pending_progress.is_some();
        let confirm_at = if in_txn || flush_at.is_some() {
            None
        } else {
            state.confirm_at()
        };
        tokio::select! {
            biased;
            () = &mut stop => {
                return finish(source, dest, state, in_txn && !skipping).await;
            }
            () = sleep_until(flush_at.unwrap_or(quiet_at)), if flush_at.is_some() && !in_txn => {
                state.flush_due(source, dest).await?;
                first_unflushed = None;
            }
            () = sleep_until(quiet_at), if progress_due => {
                if let Some(position) = pending_progress.take() {
                    dest.progress(position).await.map_err(EngineError::Destination)?;
                    last_marker = position;
                    last_marker_at = Instant::now();
                    state.flush_due(source, dest).await?;
                    first_unflushed = None;
                }
            }
            () = sleep_until(confirm_at.unwrap_or(quiet_at)), if confirm_at.is_some() => {
                state.flush(source, dest, true).await?;
            }
            () = sleep_until(report_at), if catching_up_to.is_some() => {
                if let Some(end) = catching_up_to {
                    let report = source
                        .check_fill(FillStage::CatchingUp)
                        .await
                        .map_err(EngineError::Source)?;
                    eprintln!("info: {}", catch_up_line(last_marker, end, &report.status));
                    log_warnings(&report);
                    report_at = Instant::now() + timings.report_every;
                }
            }
            event = source.next() => {
                let Some(event) = event.map_err(EngineError::Source)? else {
                    return finish(source, dest, state, in_txn && !skipping).await;
                };
                match event {
                    SourceEvent::Begin { commit, .. } => {
                        in_txn = true;
                        // Every resume position is a `Commit.end` or a
                        // `Progress` position, so by the rules on
                        // `SourceEvent` this is a transaction the destination
                        // already holds.
                        skipping = commit < resume;
                    }
                    SourceEvent::Changes(batch) => {
                        if !skipping {
                            for (model, writes) in models.changes(&batch) {
                                dest.changes(model, &writes)
                                    .await
                                    .map_err(EngineError::Destination)?;
                            }
                        }
                    }
                    SourceEvent::Truncate { table } => {
                        if !skipping {
                            for model in models.truncate(&table) {
                                dest.truncate(model).await.map_err(EngineError::Destination)?;
                            }
                        }
                    }
                    SourceEvent::Commit { end, committed_at } => {
                        if !skipping {
                            models.commit(end).map_err(EngineError::Model)?;
                            dest.commit(end, committed_at)
                                .await
                                .map_err(EngineError::Destination)?;
                            let now = Instant::now();
                            last_marker = end;
                            last_marker_at = now;
                            first_unflushed.get_or_insert(now);
                            if pending_progress.is_some_and(|position| position <= end) {
                                pending_progress = None;
                            }
                        }
                        in_txn = false;
                        skipping = false;
                    }
                    SourceEvent::Progress { position } => {
                        if position <= last_marker {
                            // The last marker already says as much.
                        } else if !in_txn && catching_up_to.is_some_and(|end| end <= position) {
                            dest.progress(position).await.map_err(EngineError::Destination)?;
                            last_marker = position;
                            last_marker_at = Instant::now();
                            // One still waiting is before the fill end.
                            pending_progress = None;
                            state.flush_due(source, dest).await?;
                            first_unflushed = None;
                        } else {
                            pending_progress = pending_progress.max(Some(position));
                        }
                    }
                }
            }
        }
    }
}

/// How far the catch-up has come, for the log.
fn catch_up_line(at: Position, end: Position, status: &str) -> String {
    with_status(
        format!("catching up: at {at} of the fill end {end}"),
        status,
    )
}

/// `line`, then the source's status when it has one.
fn with_status(line: String, status: &str) -> String {
    if status.is_empty() {
        line
    } else {
        format!("{line}; {status}")
    }
}

fn log_warnings(report: &FillReport) {
    for warning in &report.warnings {
        eprintln!("warning: {warning}");
    }
}

/// The end of the stream. Between transactions: flush and confirm. Inside one:
/// discard it, and confirm nothing; what committed since the last flush is
/// replayed.
async fn finish<S: Source, D: Destination>(
    source: &mut S,
    dest: &mut D,
    mut state: Durability,
    in_txn: bool,
) -> Result<Position, EngineError<S::Error, D::Error>> {
    if in_txn {
        dest.discard().await.map_err(EngineError::Destination)?;
    } else {
        state.flush(source, dest, true).await?;
    }
    Ok(state.durable)
}

#[cfg(test)]
mod tests {
    use super::fake::*;
    use super::*;

    type Outcome = (
        Result<Position, EngineError<FakeError, FakeError>>,
        Vec<(u64, Call)>,
    );

    /// Streams `script` with the default timings until `stop_ms` has passed.
    async fn run(script: Vec<Step>, resume: u64, stop_ms: u64, fail: Option<Fail>) -> Outcome {
        let recorder = Recorder::new();
        let mut source = FakeSource::new(&recorder, resume);
        source.script = script.into();
        play(source, None, stop_ms, fail).await
    }

    /// `run`, catching up to `fill_end`, with what each check gives.
    async fn catch_up(
        script: Vec<Step>,
        resume: u64,
        fill_end: u64,
        checks: Vec<Result<FillReport, FakeError>>,
        stop_ms: u64,
    ) -> Outcome {
        let recorder = Recorder::new();
        let mut source = FakeSource::new(&recorder, resume);
        source.script = script.into();
        source.checks = checks.into();
        play(source, Some(Position(fill_end)), stop_ms, None).await
    }

    /// Streams `source` from its confirmed position.
    async fn play(
        mut source: FakeSource,
        fill_end: Option<Position>,
        stop_ms: u64,
        fail: Option<Fail>,
    ) -> Outcome {
        let recorder = source.recorder.clone();
        let resume = source.identity.confirmed;
        let mut dest = FakeDest::new(&recorder, Some(resume));
        dest.fail = fail;
        let stop = tokio::time::sleep(Duration::from_millis(stop_ms));
        let result = stream(
            &mut source,
            &mut dest,
            resume,
            fill_end,
            Timings::default(),
            stop,
        )
        .await;
        (result, recorder.calls())
    }

    fn position(result: Result<Position, EngineError<FakeError, FakeError>>) -> u64 {
        match result {
            Ok(position) => position.0,
            Err(error) => panic!("the stream failed: {error:?}"),
        }
    }

    use Call::*;

    #[tokio::test(start_paused = true)]
    async fn transactions_at_or_before_resume_are_skipped() {
        let script = [
            // ended before the resume position
            txn(0x100, 1, 0x180).into_iter().collect::<Vec<_>>(),
            // ended at it, with a truncate
            vec![begin(0x1F0), row(2), truncate(), commit(0x200)],
            // begins at it: written
            txn(0x200, 3, 0x280).into(),
            txn(0x300, 4, 0x380).into(),
        ]
        .into_iter()
        .flatten()
        .collect();
        let (result, calls) = run(script, 0x200, 1000, None).await;
        assert_eq!(position(result), 0x380);
        assert_eq!(
            calls,
            [
                (0, Changes(0, 3)),
                (0, Commit(0x280)),
                (0, Changes(0, 4)),
                (0, Commit(0x380)),
                (100, Flush(true, Some(0x380))),
                (100, Confirm(0x380)),
                (1000, Flush(true, Some(0x380))),
                (1000, Confirm(0x380)),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn confirmations_follow_flushes_and_never_lead_them() {
        let mut script: Vec<Step> = txn(0x100, 1, 0x110).into();
        script.push(wait(50));
        script.extend(txn(0x110, 2, 0x120));
        script.push(wait(200));
        script.extend(txn(0x120, 3, 0x130));
        let (result, calls) = run(script, 0x10, 1000, None).await;
        assert_eq!(position(result), 0x130);
        // a flush no later than 100 ms after the first unflushed marker
        assert_eq!(
            calls,
            [
                (0, Changes(0, 1)),
                (0, Commit(0x110)),
                (50, Changes(0, 2)),
                (50, Commit(0x120)),
                (100, Flush(true, Some(0x120))),
                (100, Confirm(0x120)),
                (250, Changes(0, 3)),
                (250, Commit(0x130)),
                (350, Flush(false, Some(0x130))),
                (1000, Flush(true, Some(0x130))),
                (1000, Confirm(0x130)),
            ]
        );
        // every confirmation is the position the flush just before it reported
        for (i, (_, call)) in calls.iter().enumerate() {
            if let Confirm(position) = call {
                assert_eq!(calls[i - 1].1, Flush(true, Some(*position)), "{calls:?}");
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_quiet_table_gets_a_progress_marker_after_the_quiet_period() {
        let mut script: Vec<Step> = txn(0x100, 1, 0x110).into();
        script.extend([wait(1000), progress(0x200), wait(2000), progress(0x300)]);
        let (result, calls) = run(script, 0x10, 30_000, None).await;
        assert_eq!(position(result), 0x300);
        assert_eq!(
            calls,
            [
                (0, Changes(0, 1)),
                (0, Commit(0x110)),
                (100, Flush(true, Some(0x110))),
                (100, Confirm(0x110)),
                // 10 s after the commit marker, the latest progress
                (10_000, Progress(0x300)),
                (10_000, Flush(true, Some(0x300))),
                (10_000, Confirm(0x300)),
                (30_000, Flush(true, Some(0x300))),
                (30_000, Confirm(0x300)),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn progress_inside_the_quiet_period_writes_nothing() {
        // Stopped before the quiet period ends.
        let mut script: Vec<Step> = txn(0x100, 1, 0x110).into();
        script.extend([wait(1000), progress(0x200)]);
        let (result, calls) = run(script, 0x10, 9_999, None).await;
        assert_eq!(position(result), 0x110);
        assert_eq!(
            calls,
            [
                (0, Changes(0, 1)),
                (0, Commit(0x110)),
                (100, Flush(true, Some(0x110))),
                (100, Confirm(0x110)),
                (9_999, Flush(true, Some(0x110))),
                (9_999, Confirm(0x110)),
            ]
        );

        // A commit marker within the quiet period covers the progress before it.
        let mut script: Vec<Step> = txn(0x100, 1, 0x110).into();
        script.extend([wait(2000), progress(0x200), wait(3000)]);
        script.extend(txn(0x200, 2, 0x220));
        let (result, calls) = run(script, 0x10, 30_000, None).await;
        assert_eq!(position(result), 0x220);
        assert_eq!(
            calls,
            [
                (0, Changes(0, 1)),
                (0, Commit(0x110)),
                (100, Flush(true, Some(0x110))),
                (100, Confirm(0x110)),
                (5_000, Changes(0, 2)),
                (5_000, Commit(0x220)),
                (5_100, Flush(true, Some(0x220))),
                (5_100, Confirm(0x220)),
                (30_000, Flush(true, Some(0x220))),
                (30_000, Confirm(0x220)),
            ]
        );

        // Progress at or below the last marker is ignored, however long the
        // table stays quiet.
        let mut script: Vec<Step> = txn(0x100, 1, 0x110).into();
        script.extend([wait(1000), progress(0x100), progress(0x110)]);
        let (result, calls) = run(script, 0x10, 30_000, None).await;
        assert_eq!(position(result), 0x110);
        assert!(
            !calls.iter().any(|(_, call)| matches!(call, Progress(_))),
            "{calls:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn progress_never_lands_inside_a_transaction() {
        let script = vec![
            begin(0x100),
            row(1),
            progress(0x150),
            wait(20_000),
            commit(0x200),
        ];
        let (result, calls) = run(script, 0x10, 40_000, None).await;
        assert_eq!(position(result), 0x200);
        assert_eq!(
            calls,
            [
                (0, Changes(0, 1)),
                (20_000, Commit(0x200)),
                (20_100, Flush(true, Some(0x200))),
                (20_100, Confirm(0x200)),
                (40_000, Flush(true, Some(0x200))),
                (40_000, Confirm(0x200)),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn stop_flushes_and_confirms_the_last_marker() {
        // Stopped before the flush delay is up.
        let (result, calls) = run(txn(0x100, 1, 0x110).into(), 0x10, 50, None).await;
        assert_eq!(position(result), 0x110);
        assert_eq!(
            calls,
            [
                (0, Changes(0, 1)),
                (0, Commit(0x110)),
                (50, Flush(true, Some(0x110))),
                (50, Confirm(0x110)),
            ]
        );

        // Nothing written: the resume position.
        let (result, calls) = run(txn(0x5, 1, 0x8).into(), 0x10, 50, None).await;
        assert_eq!(position(result), 0x10);
        assert_eq!(calls, [(50, Flush(true, Some(0x10))), (50, Confirm(0x10))]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_destination_error_stops_without_confirming() {
        // The flush fails.
        let (result, calls) = run(txn(0x100, 1, 0x110).into(), 0x10, 1000, Some(Fail::Flush)).await;
        assert!(
            matches!(result, Err(EngineError::Destination(FakeError))),
            "{result:?}"
        );
        assert_eq!(calls, [(0, Changes(0, 1)), (0, Commit(0x110))]);

        // A write fails.
        let (result, calls) =
            run(txn(0x100, 1, 0x110).into(), 0x10, 1000, Some(Fail::Commit)).await;
        assert!(
            matches!(result, Err(EngineError::Destination(FakeError))),
            "{result:?}"
        );
        assert_eq!(calls, [(0, Changes(0, 1))]);
    }

    /// `run` over table orders with other models.
    async fn run_models(models: &[(&str, &str)], script: Vec<Step>) -> Outcome {
        let recorder = Recorder::new();
        let mut source = FakeSource::new(&recorder, 0x10);
        source.plan = plan(&["orders"], models);
        source.script = script.into();
        play(source, None, 1000, None).await
    }

    #[tokio::test(start_paused = true)]
    async fn a_row_that_cannot_be_computed_stops_the_stream_at_its_commit() {
        let mut script: Vec<Step> = txn(0x100, 1, 0x110).into();
        // The row is only held until the commit, whatever comes in between.
        script.extend([begin(0x110), row(0), row(2), wait(500), commit(0x200)]);
        script.extend(txn(0x200, 3, 0x300));
        let model = ("m", "select id, 10 / id as x from orders");
        let (result, calls) = run_models(&[model], script).await;
        let Err(EngineError::Model(error)) = result else {
            panic!("{result:?}");
        };
        assert_eq!(
            error.to_string(),
            "model m cannot compute `x` for a row of public.orders: division by zero, in the transaction that ends at 0/200. A restart meets the same row again. Make the model guard against it, for example with a / nullif(b, 0), or fix the row on the source. Then start over."
        );
        assert_eq!(
            calls,
            [(0, Changes(0, 1)), (0, Commit(0x110)), (0, Changes(0, 2))]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_row_in_a_skipped_transaction_is_not_computed() {
        let mut script: Vec<Step> = txn(0x5, 0, 0x8).into();
        script.extend(txn(0x100, 1, 0x110));
        let model = ("m", "select id, 10 / id as x from orders");
        let (result, _) = run_models(&[model], script).await;
        assert_eq!(position(result), 0x110);
    }

    #[tokio::test(start_paused = true)]
    async fn changes_and_truncates_go_to_every_model_that_wants_them() {
        let models = [
            ("a", "select id from orders"),
            ("b", "select id from orders where id > 5"),
        ];
        let script = vec![
            begin(0x100),
            inserted(1),
            inserted(7),
            // An update to a row the second filter drops: that model deletes it.
            row(2),
            truncate(),
            commit(0x110),
        ];
        let (result, calls) = run_models(&models, script).await;
        assert_eq!(position(result), 0x110);
        assert_eq!(
            calls[..8],
            [
                (0, Changes(0, 1)),
                (0, Changes(0, 7)),
                (0, Changes(1, 7)),
                (0, Changes(0, 2)),
                (0, Changes(1, 2)),
                (0, Truncate(0)),
                (0, Truncate(1)),
                (0, Commit(0x110)),
            ]
        );

        // A transaction no model wants anything of still moves the position.
        let script = vec![begin(0x100), inserted(1), commit(0x110)];
        let (result, calls) = run_models(&models[1..], script).await;
        assert_eq!(position(result), 0x110);
        assert_eq!(calls[0], (0, Commit(0x110)));
    }

    #[tokio::test(start_paused = true)]
    async fn a_flush_waits_for_the_source_transaction_to_end() {
        let mut script: Vec<Step> = txn(0x100, 1, 0x110).into();
        script.extend([wait(50), begin(0x110), row(2), wait(500), commit(0x200)]);
        let (result, calls) = run(script, 0x10, 1000, None).await;
        assert_eq!(position(result), 0x200);
        assert_eq!(
            calls,
            [
                (0, Changes(0, 1)),
                (0, Commit(0x110)),
                (50, Changes(0, 2)),
                (550, Commit(0x200)),
                (550, Flush(true, Some(0x200))),
                (550, Confirm(0x200)),
                (1000, Flush(true, Some(0x200))),
                (1000, Confirm(0x200)),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_inside_a_transaction_discards_it() {
        let mut script: Vec<Step> = txn(0x100, 1, 0x110).into();
        script.extend([wait(200), begin(0x110), row(2)]);
        let (result, calls) = run(script, 0x10, 300, None).await;
        assert_eq!(position(result), 0x110);
        assert_eq!(
            calls,
            [
                (0, Changes(0, 1)),
                (0, Commit(0x110)),
                (100, Flush(true, Some(0x110))),
                (100, Confirm(0x110)),
                (200, Changes(0, 2)),
                (300, Discard),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn confirmations_come_at_most_once_a_second() {
        let mut script: Vec<Step> = txn(0x100, 1, 0x110).into();
        script.push(wait(300));
        script.extend(txn(0x200, 2, 0x210));
        script.push(wait(300));
        script.extend(txn(0x300, 3, 0x310));
        let (result, calls) = run(script, 0x10, 3000, None).await;
        assert_eq!(position(result), 0x310);
        assert_eq!(
            calls,
            [
                (0, Changes(0, 1)),
                (0, Commit(0x110)),
                (100, Flush(true, Some(0x110))),
                (100, Confirm(0x110)),
                (300, Changes(0, 2)),
                (300, Commit(0x210)),
                (400, Flush(false, Some(0x210))),
                (600, Changes(0, 3)),
                (600, Commit(0x310)),
                (700, Flush(false, Some(0x310))),
                (1100, Flush(true, Some(0x310))),
                (1100, Confirm(0x310)),
                (3000, Flush(true, Some(0x310))),
                (3000, Confirm(0x310)),
            ]
        );
    }
    #[tokio::test(start_paused = true)]
    async fn a_progress_at_or_past_the_fill_end_is_written_and_flushed_at_once() {
        let mut script: Vec<Step> = txn(0x100, 1, 0x110).into();
        script.extend([wait(1000), progress(0x150), wait(1000), progress(0x250)]);
        // Past the quiet period, so that the earlier progress has its chance
        // to be written after the later one.
        let (result, calls) = catch_up(script, 0x10, 0x200, vec![], 15_000).await;
        assert_eq!(position(result), 0x250);
        assert_eq!(
            calls,
            [
                (0, Changes(0, 1)),
                (0, Commit(0x110)),
                (100, Flush(true, Some(0x110))),
                (100, Confirm(0x110)),
                (2000, Progress(0x250)),
                (2000, Flush(true, Some(0x250))),
                (2000, Confirm(0x250)),
                (15_000, Flush(true, Some(0x250))),
                (15_000, Confirm(0x250)),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn after_the_fill_end_progress_waits_for_the_quiet_period_again() {
        let script = vec![progress(0x200), wait(1000), progress(0x300)];
        let (result, calls) = catch_up(script, 0x10, 0x200, vec![], 10_500).await;
        assert_eq!(position(result), 0x300);
        assert_eq!(
            calls,
            [
                (0, Progress(0x200)),
                (0, Flush(true, Some(0x200))),
                (0, Confirm(0x200)),
                (10_000, Progress(0x300)),
                (10_000, Flush(true, Some(0x300))),
                (10_000, Confirm(0x300)),
                (10_500, Flush(true, Some(0x300))),
                (10_500, Confirm(0x300)),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_fill_end_at_or_before_the_resume_position_is_reached_at_once() {
        for fill_end in [0x200, 0x180] {
            let script = txn(0x200, 1, 0x210).into();
            let (result, calls) = catch_up(script, 0x200, fill_end, vec![], 20_000).await;
            assert_eq!(position(result), 0x210);
            assert_eq!(
                calls,
                [
                    (0, Progress(0x200)),
                    (0, Flush(true, Some(0x200))),
                    (0, Confirm(0x200)),
                    (0, Changes(0, 1)),
                    (0, Commit(0x210)),
                    (100, Flush(false, Some(0x210))),
                    (1000, Flush(true, Some(0x210))),
                    (1000, Confirm(0x210)),
                    (20_000, Flush(true, Some(0x210))),
                    (20_000, Confirm(0x210)),
                ]
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn catching_up_checks_the_source_until_the_fill_end_is_durable() {
        let mut script = vec![wait(15_000)];
        script.extend(txn(0x300, 1, 0x310));
        let (result, calls) = catch_up(script, 0x10, 0x300, vec![], 30_000).await;
        assert_eq!(position(result), 0x310);
        assert_eq!(
            calls,
            [
                (10_000, Check(None)),
                (15_000, Changes(0, 1)),
                (15_000, Commit(0x310)),
                (15_100, Flush(true, Some(0x310))),
                (15_100, Confirm(0x310)),
                (30_000, Flush(true, Some(0x310))),
                (30_000, Confirm(0x310)),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_check_while_catching_up_stops_the_stream() {
        let checks = vec![Ok(FillReport::default()), Err(FakeError)];
        let (result, calls) = catch_up(vec![], 0x10, 0x300, checks, 60_000).await;
        assert!(
            matches!(result, Err(EngineError::Source(FakeError))),
            "{result:?}"
        );
        assert_eq!(calls, [(10_000, Check(None)), (20_000, Check(None))]);
    }

    #[test]
    fn the_catch_up_line_reads_as_specified() {
        assert_eq!(
            catch_up_line(
                Position(0x150),
                Position(0x200),
                "the slot holds 12 MB of WAL"
            ),
            "catching up: at 0/150 of the fill end 0/200; the slot holds 12 MB of WAL"
        );
        assert_eq!(
            catch_up_line(Position(0x150), Position(0x200), ""),
            "catching up: at 0/150 of the fill end 0/200"
        );
    }
}
