//! The engine: brings the source's tables into the mirrors, writes the copies from them, and
//! then streams the source's changes through the models and into the mirrors. The mirrors are
//! saved with their position: from step 3 of the first copy on they are the tables there. A
//! position goes from one side to the next in this order: the destination makes it durable, the
//! state file saves it, and only then the source is told. So what the source was told is never
//! past the saved position, and that never past the destination's, whenever slip-stream dies.
//! Until the copies are written the destination has no position, and the numbers of its flushes
//! keep the same order between it and the state. A save can take a while, so the stream goes on
//! meanwhile.

// An error ends the run, once, so its size costs nothing.
#![expect(clippy::result_large_err)]

mod catch_up;
#[cfg(test)]
pub(crate) mod fake;
mod first_copy;
mod models;
mod read;
mod rows;
mod write;

use std::future::Future;
use std::time::Duration;

use tokio::time::{Instant, sleep_until};

use crate::dest::Destination;
use crate::fill::{FillReport, FillStage};
use crate::position::Position;
use crate::source::{ANSWER_LIMIT, Source, SourceEvent};
use crate::state::mirrors::Mirrors;
use crate::state::{State, StateError};

use models::Models;
use rows::{Filling, Placed, mirrored, table_of};

pub use first_copy::first_copy;
pub use models::{ModelError, RowAt};
pub use rows::{Mismatch, RowUnknown};

/// When the engine flushes, saves, records a quiet stream's progress, and reports on the
/// first copy.
#[derive(Debug, Clone, Copy)]
pub struct Timings {
    /// The longest a marker waits for the flush that makes it durable. A flush
    /// that comes due inside a source transaction waits for its commit.
    pub flush_delay: Duration,
    /// How long after the last marker a position the source reported between
    /// transactions is written as a progress marker.
    pub quiet: Duration,
    /// The least time from the beginning of one save of the position to that of the
    /// next. Each position is confirmed to the source once it is saved.
    pub confirm_every: Duration,
    /// The least time between two saves while the tables are read, and between two flushes
    /// while the copies are written.
    pub fill_flush_every: Duration,
    /// How often the steps of the first copy check the source and log how far they have
    /// come.
    pub report_every: Duration,
    /// How much of the mirrors may wait to be saved, in bytes as `Mirrors::waiting` counts
    /// them, before reading waits for the save. A transaction can go past it, because it is
    /// saved only once it has ended.
    pub most_waiting: usize,
    /// How long the source goes on asking for what it must know before it gives
    /// another event. Its own to keep: the engine drops what it asks whenever
    /// another of these comes due. Also how long the destination may take to say that
    /// it is still there.
    pub answer_limit: Duration,
}

impl Timings {
    /// Whether as much of `mirrors` waits to be saved as may. Then nothing more is read until a
    /// save is done, but only between two transactions: one is saved only as a whole.
    fn is_full(&self, mirrors: &Mirrors) -> bool {
        mirrors.waiting() >= self.most_waiting
    }
}

impl Default for Timings {
    fn default() -> Self {
        Timings {
            flush_delay: Duration::from_millis(100),
            quiet: Duration::from_secs(10),
            confirm_every: Duration::from_secs(1),
            fill_flush_every: Duration::from_secs(1),
            report_every: Duration::from_secs(10),
            most_waiting: 128 << 20,
            answer_limit: ANSWER_LIMIT,
        }
    }
}

/// What stopped the first copy or the stream: the source's error, the destination's, a row
/// that a model cannot compute, one that the state should have, or a save that failed.
#[derive(Debug)]
pub enum EngineError<S, D> {
    Source(S),
    Destination(D),
    Model(ModelError),
    Row(RowUnknown),
    State(StateError),
}

/// When a stream's position is saved, beside the stream. `position` below is always one that
/// may be saved: the engine has gone through everything before it, and the destination, once
/// the copies are written, has it all durably.
struct Saves {
    /// When the next save is due: from the stream's start on, then `every` after the last
    /// one began. It stays while the loop goes round. One that moved on with the clock would
    /// never come while the source always has its next event ready.
    due_at: Instant,
    every: Duration,
}

impl Saves {
    fn new(every: Duration) -> Saves {
        Saves {
            due_at: Instant::now(),
            every,
        }
    }

    /// When to begin a save. `None` when the state is at `position` already, and while
    /// another save runs.
    fn at(&self, state: &State, position: Position) -> Option<Instant> {
        let is_new = position > state.saved().position;
        (is_new && !state.is_saving()).then_some(self.due_at)
    }

    /// Begins to save `position`, with what the source remembers of it, unless the state is
    /// there already. Only between transactions, and while no save runs.
    fn begin<S: Source>(&mut self, source: &mut S, state: &mut State, position: Position) {
        if position > state.saved().position {
            state.begin_save(position, source.remember(position));
            self.due_at = Instant::now() + self.every;
        }
    }
}

/// How far the engine and the destination are in the stream.
struct Reached {
    /// The end of the last transaction the engine went through, or a later position
    /// between two that the source reported. It starts at the saved position, also when
    /// the destination is ahead of that.
    processed: Position,
    /// The last position the destination reported durable.
    durable: Position,
    /// The end of the last transaction that the mirrors have, or `None` while they have a part
    /// of one.
    in_mirrors: Option<Position>,
}

impl Reached {
    /// The position that may be saved. Only between transactions, and once everything is
    /// flushed that was written: a save takes along every change that the mirrors have.
    fn by_both(&self) -> Position {
        let position = self.processed.min(self.durable);
        assert!(
            self.in_mirrors.is_some_and(|end| end <= position),
            "the mirrors have changes past the position to be saved"
        );
        position
    }

    async fn flush<S, D: Destination>(
        &mut self,
        dest: &mut D,
    ) -> Result<(), EngineError<S, D::Error>> {
        if let Some(position) = dest.flush().await.map_err(EngineError::Destination)? {
            self.durable = position;
        }
        Ok(())
    }

    /// A flush that is due, and the beginning of a save if that is due too.
    async fn flush_due<S: Source, D: Destination>(
        &mut self,
        saves: &mut Saves,
        source: &mut S,
        dest: &mut D,
        state: &mut State,
    ) -> Result<(), EngineError<S::Error, D::Error>> {
        self.flush(dest).await?;
        let position = self.by_both();
        let due_at = saves.at(state, position);
        if due_at.is_some_and(|at| at <= Instant::now()) {
            saves.begin(source, state, position);
        }
        Ok(())
    }
}

/// Tells the source which position was saved. Nothing else does.
fn confirm<S: Source, D>(
    source: &mut S,
    saved: Result<Option<Position>, StateError>,
) -> Result<(), EngineError<S::Error, D>> {
    if let Some(position) = saved.map_err(EngineError::State)? {
        source.confirm(position);
    }
    Ok(())
}

/// Saves `position`, if the state is not there yet, waits for that, and confirms it. For the
/// end of a stream between two transactions, once no save runs any more.
async fn save_rest<S: Source, D>(
    source: &mut S,
    state: &mut State,
    position: Position,
) -> Result<(), EngineError<S::Error, D>> {
    if position > state.saved().position {
        let saved = state.save(position, source.remember(position)).await;
        confirm(source, saved.map(|()| Some(position)))?;
    }
    Ok(())
}

/// What the engine does with a source transaction.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Txn {
    /// The state has it, and so has the destination.
    Skipped,
    /// The destination has it and the state does not: it goes through the models, and
    /// nothing of it is written.
    Replayed,
    Written,
}

/// Streams `source` through its plan's models into `dest` until `stop` resolves
/// or the source ends. `held` is the destination's position, or while it has none the one
/// that the copies were written at.
///
/// Transactions whose `Begin.commit` is below the saved position are skipped. Those
/// below `held` are replayed for the state alone, and nothing of them is written. After
/// a restart the saved position thus moves up to the destination's step by step: it
/// never jumps over what the engine has not gone through.
///
/// Each batch gets the values that the source left out, goes through the models, and is
/// written. Only then it goes into its mirror, because the models may ask for the rows before
/// it. A lookup that is not answered from memory holds everything else up, so there is none
/// for a batch that does not need it.
///
/// Flushes happen only between source transactions, and so does the beginning of a save,
/// at most once per `confirm_every`. It saves what the engine has gone through and the
/// destination has reported durable, and that is all that the mirrors have by then. The
/// stream goes on meanwhile, and the position is confirmed to the source once it is saved.
/// But while `most_waiting` or more waits to be saved, no new transaction is read, and a save
/// begins at once if none runs. A stop or the source's end inside a transaction discards it
/// and begins no save. A clean stop returns the last position the destination reported
/// durable, or `held`.
///
/// A row that a model cannot compute stops the stream at its transaction's
/// commit, before anything of that transaction is committed. Like any error, it
/// leaves what was already sent unfinished, for the destination to undo. A save or a lookup
/// that fails stops it too, and so does a change that leaves out a value which the mirror does
/// not have, before a model gets it. After an error nothing more is saved or confirmed.
///
/// However it ends, no save runs when this returns. So it must be awaited to its end.
///
/// `fill_end` is where the source was once the copies were written, unless the destination is
/// already past it. Until that position is durable the destination is catching up: the source
/// is checked and the way left logged every `report_every`, and a position the source
/// reports at or past the fill end is written and flushed at once.
pub async fn stream<S: Source, D: Destination>(
    source: &mut S,
    dest: &mut D,
    state: &mut State,
    held: Position,
    fill_end: Option<Position>,
    timings: Timings,
    stop: impl Future<Output = ()>,
) -> Result<Position, EngineError<S::Error, D::Error>> {
    let ended = run_stream(source, dest, state, held, fill_end, timings, stop).await;
    // After an error a save may run still. That error is the one to tell, whatever comes
    // of the save.
    let _ = state.save_done().await;
    ended
}

/// The stream itself. After an error a save may run still.
async fn run_stream<S: Source, D: Destination>(
    source: &mut S,
    dest: &mut D,
    state: &mut State,
    held: Position,
    fill_end: Option<Position>,
    timings: Timings,
    stop: impl Future<Output = ()>,
) -> Result<Position, EngineError<S::Error, D::Error>> {
    tokio::pin!(stop);
    let mut models = Models::new(source.plan().clone());
    let tables = mirrored(source.plan(), state.saved());
    let saved = state.saved().position;
    let mut saves = Saves::new(timings.confirm_every);
    let mut reached = Reached {
        processed: saved,
        durable: held,
        in_mirrors: Some(saved),
    };
    let mut last_marker = held;
    // The open transaction, if there is one.
    let mut txn: Option<Txn> = None;
    // Where the last one that began is placed.
    let mut began_at = saved;
    let mut first_unflushed: Option<Instant> = None;
    let mut last_marker_at = Instant::now();
    // The furthest position the source reported between transactions, past
    // the last marker.
    let mut pending_progress: Option<Position> = None;
    let mut report_at = Instant::now() + timings.report_every;
    if fill_end.is_some_and(|end| end <= held) {
        // Nothing to catch up on: say so, so that the destination knows.
        dest.progress(held)
            .await
            .map_err(EngineError::Destination)?;
        reached.flush(dest).await?;
    }
    loop {
        // Then the source has to wait until the save is done.
        let is_full = txn.is_none() && timings.is_full(state.mirrors());
        if is_full && !state.is_saving() {
            if first_unflushed.take().is_some() {
                reached.flush(dest).await?;
            }
            saves.begin(source, state, reached.by_both());
        }
        // The fill end, until it is durable.
        let catching_up_to = fill_end.filter(|end| reached.durable < *end);
        let flush_at = first_unflushed.map(|at| at + timings.flush_delay);
        let quiet_at = last_marker_at + timings.quiet;
        // Never inside a transaction: recovery could cut the file there.
        let progress_due = txn.is_none() && pending_progress.is_some();
        // A flush that is to come begins a save too. While transactions are replayed there
        // is none, and only this moves the saved position.
        let save_at = if txn.is_some() || flush_at.is_some() {
            None
        } else {
            saves.at(state, reached.by_both())
        };
        tokio::select! {
            biased;
            () = &mut stop => return finish(source, dest, state, reached, txn).await,
            saved = state.save_done(), if state.is_saving() => confirm(source, saved)?,
            () = sleep_until(flush_at.unwrap_or(quiet_at)), if flush_at.is_some() && txn.is_none() => {
                reached.flush_due(&mut saves, source, dest, state).await?;
                first_unflushed = None;
            }
            () = sleep_until(quiet_at), if progress_due => {
                if let Some(position) = pending_progress.take() {
                    dest.progress(position).await.map_err(EngineError::Destination)?;
                    reached.processed = reached.processed.max(position);
                    last_marker = position;
                    last_marker_at = Instant::now();
                    reached.flush_due(&mut saves, source, dest, state).await?;
                    first_unflushed = None;
                }
            }
            () = sleep_until(save_at.unwrap_or(quiet_at)), if save_at.is_some() => {
                saves.begin(source, state, reached.by_both());
            }
            () = sleep_until(report_at), if catching_up_to.is_some() => {
                if let Some(end) = catching_up_to {
                    let report = source
                        .check_fill(FillStage::CopiesCatchUp)
                        .await
                        .map_err(EngineError::Source)?;
                    let (at, end) = (source.show(last_marker), source.show(end));
                    eprintln!("info: {}", catch_up_line(&at, &end, &report.status));
                    log_warnings(&report);
                    report_at = Instant::now() + timings.report_every;
                }
            }
            event = source.next(), if !is_full => {
                let Some(event) = event.map_err(EngineError::Source)? else {
                    return finish(source, dest, state, reached, txn).await;
                };
                match event {
                    SourceEvent::Begin { commit, .. } => {
                        began_at = commit;
                        // The saved position and the destination's are each a
                        // `Commit.end` or a `Progress` position, so by the rules on
                        // `SourceEvent` whoever is past `commit` has all of this
                        // transaction.
                        txn = Some(if commit < saved {
                            Txn::Skipped
                        } else if commit < held {
                            Txn::Replayed
                        } else {
                            Txn::Written
                        });
                        if txn != Some(Txn::Skipped) {
                            reached.in_mirrors = None;
                        }
                    }
                    SourceEvent::Changes(changes) => {
                        if txn != Some(Txn::Skipped) {
                            let table = table_of(&tables, &changes.batch.table);
                            let mirrors = state.mirrors();
                            let placed = Placed::of(table, changes, Filling::Current, mirrors);
                            let placed = placed.await;
                            let placed = placed
                                .map_err(|error| error.error(table, || source.show(began_at)))?;
                            let writes = models.changes(&placed, mirrors).await;
                            for (model, writes) in writes.map_err(EngineError::State)? {
                                if txn == Some(Txn::Written) {
                                    dest.changes(model, &writes)
                                        .await
                                        .map_err(EngineError::Destination)?;
                                }
                            }
                            // Only now: the models asked for the rows before.
                            placed.apply(state.mirrors_mut());
                        }
                    }
                    SourceEvent::Truncate { table } => {
                        if txn != Some(Txn::Skipped) {
                            for model in models.truncate(&table) {
                                if txn == Some(Txn::Written) {
                                    dest.truncate(model).await.map_err(EngineError::Destination)?;
                                }
                            }
                            let place = table_of(&tables, &table).place;
                            state.mirrors_mut().truncate(place);
                        }
                    }
                    SourceEvent::Commit { end, committed_at } => {
                        if txn != Some(Txn::Skipped) {
                            models.commit(|| source.show(end)).map_err(EngineError::Model)?;
                            reached.in_mirrors = Some(end);
                        }
                        if txn == Some(Txn::Written) {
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
                        reached.processed = reached.processed.max(end);
                        txn = None;
                    }
                    SourceEvent::Progress { position } => {
                        if txn.is_none() {
                            reached.processed = reached.processed.max(position);
                        }
                        if position <= last_marker {
                            // The last marker already says as much.
                        } else if txn.is_none() && catching_up_to.is_some_and(|end| end <= position) {
                            dest.progress(position).await.map_err(EngineError::Destination)?;
                            last_marker = position;
                            last_marker_at = Instant::now();
                            // One still waiting is before the fill end.
                            pending_progress = None;
                            reached.flush_due(&mut saves, source, dest, state).await?;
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
fn catch_up_line(at: &str, end: &str, status: &str) -> String {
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

/// The end of the stream. The save that runs is waited for and confirmed. Then, between
/// transactions: flush, save the rest, and confirm that. Inside one: discard it, and save
/// nothing more, because the mirrors have a part of it; what committed since the last flush is
/// replayed.
async fn finish<S: Source, D: Destination>(
    source: &mut S,
    dest: &mut D,
    state: &mut State,
    mut reached: Reached,
    txn: Option<Txn>,
) -> Result<Position, EngineError<S::Error, D::Error>> {
    confirm(source, state.save_done().await)?;
    if txn.is_some() {
        dest.discard().await.map_err(EngineError::Destination)?;
    } else {
        reached.flush(dest).await?;
        save_rest(source, state, reached.by_both()).await?;
    }
    Ok(reached.durable)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use bytes::Bytes;

    use super::fake::*;
    use super::*;
    use crate::change::{ChangeBatchBuilder, ColumnSpec, Op, SourceChanges, ValueKind, ValueRef};
    use crate::config::TableName;
    use crate::model::{Plan, plan_over};
    use crate::position::at;
    use crate::source::TableShape;
    use crate::state::mirrors::Mirrors;

    type Outcome = (
        Result<Position, EngineError<FakeError, FakeError>>,
        Vec<(u64, Call)>,
    );

    /// Streams `script` with the default timings until `stop_ms` has passed. The state
    /// and the destination are both at `resume`.
    async fn run(script: Vec<Step>, resume: u64, stop_ms: u64, fail: Option<Fail>) -> Outcome {
        let recorder = Recorder::new();
        let mut source = FakeSource::new(&recorder, resume);
        source.script = script.into();
        play(source, resume, None, stop_ms, fail).await
    }

    /// `run` with the state at `saved` and the destination ahead of it, at `held`.
    async fn replay(
        script: Vec<Step>,
        saved: u64,
        held: u64,
        stop_ms: u64,
        fail: Option<Fail>,
    ) -> Outcome {
        let recorder = Recorder::new();
        let mut source = FakeSource::new(&recorder, saved);
        source.script = script.into();
        play(source, held, None, stop_ms, fail).await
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
        play(source, resume, Some(at(fill_end)), stop_ms, None).await
    }

    /// Streams `source` from its confirmed position, where the state is too, into a
    /// destination at `held`.
    async fn play(
        mut source: FakeSource,
        held: u64,
        fill_end: Option<Position>,
        stop_ms: u64,
        fail: Option<Fail>,
    ) -> Outcome {
        let recorder = source.recorder.clone();
        let saved = number_of(source.confirmed);
        let mut state = state_at(&source, saved, fail).await;
        let held = at(held);
        let mut dest = FakeDest::new(&recorder, Some(held));
        dest.fail = fail;
        let stop = tokio::time::sleep(Duration::from_millis(stop_ms));
        source.is_started();
        let result = stream(
            &mut source,
            &mut dest,
            &mut state,
            held,
            fill_end,
            Timings::default(),
            stop,
        )
        .await;
        (result, recorder.calls())
    }

    fn position(result: Result<Position, EngineError<FakeError, FakeError>>) -> u64 {
        match result {
            Ok(position) => number_of(position),
            Err(error) => panic!("the stream failed: {error:?}"),
        }
    }

    use Call::*;

    const CATCHING_UP: FillStage = FillStage::CopiesCatchUp;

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
                (100, Flush(Some(0x380))),
                (100, Save(0x380)),
                (100, Confirm(0x380)),
                (1000, Flush(Some(0x380))),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn saves_follow_flushes_and_confirmations_follow_saves() {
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
                (100, Flush(Some(0x120))),
                (100, Save(0x120)),
                (100, Confirm(0x120)),
                (250, Changes(0, 3)),
                (250, Commit(0x130)),
                (350, Flush(Some(0x130))),
                (1000, Flush(Some(0x130))),
                (1000, Save(0x130)),
                (1000, Confirm(0x130)),
            ]
        );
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
                (100, Flush(Some(0x110))),
                (100, Save(0x110)),
                (100, Confirm(0x110)),
                // 10 s after the commit marker, the latest progress
                (10_000, Progress(0x300)),
                (10_000, Flush(Some(0x300))),
                (10_000, Save(0x300)),
                (10_000, Confirm(0x300)),
                (30_000, Flush(Some(0x300))),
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
                (100, Flush(Some(0x110))),
                (100, Save(0x110)),
                (100, Confirm(0x110)),
                (9_999, Flush(Some(0x110))),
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
                (100, Flush(Some(0x110))),
                (100, Save(0x110)),
                (100, Confirm(0x110)),
                (5_000, Changes(0, 2)),
                (5_000, Commit(0x220)),
                (5_100, Flush(Some(0x220))),
                (5_100, Save(0x220)),
                (5_100, Confirm(0x220)),
                (30_000, Flush(Some(0x220))),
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
                (20_100, Flush(Some(0x200))),
                (20_100, Save(0x200)),
                (20_100, Confirm(0x200)),
                (40_000, Flush(Some(0x200))),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_flushes_saves_and_confirms_the_last_marker() {
        // Stopped before the flush delay is up.
        let (result, calls) = run(txn(0x100, 1, 0x110).into(), 0x10, 50, None).await;
        assert_eq!(position(result), 0x110);
        assert_eq!(
            calls,
            [
                (0, Changes(0, 1)),
                (0, Commit(0x110)),
                (50, Flush(Some(0x110))),
                (50, Save(0x110)),
                (50, Confirm(0x110)),
            ]
        );

        // Nothing written: the state is there already.
        let (result, calls) = run(txn(0x5, 1, 0x8).into(), 0x10, 50, None).await;
        assert_eq!(position(result), 0x10);
        assert_eq!(calls, [(50, Flush(Some(0x10)))]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_destination_error_stops_without_confirming() {
        // The flush fails.
        let (result, calls) = run(txn(0x100, 1, 0x110).into(), 0x10, 1000, Some(Fail::Flush)).await;
        assert!(
            matches!(result, Err(EngineError::Destination(FAILURE))),
            "{result:?}"
        );
        assert_eq!(calls, [(0, Changes(0, 1)), (0, Commit(0x110))]);

        // A write fails.
        let (result, calls) =
            run(txn(0x100, 1, 0x110).into(), 0x10, 1000, Some(Fail::Commit)).await;
        assert!(
            matches!(result, Err(EngineError::Destination(FAILURE))),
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
        play(source, 0x10, None, 1000, None).await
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
            "model m cannot compute `x` for a row of public.orders: division by zero, in the transaction that ends at at 0x200. A restart meets the same row again. Make the model guard against it, for example with a / nullif(b, 0), or fix the row on the source. Then start over."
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

    /// The run ends before a model can take the NULL in its place for a value. A
    /// transaction that the state has already is not looked at.
    #[tokio::test(start_paused = true)]
    async fn a_value_left_out_ends_the_run_before_a_model_has_the_batch() {
        // The transaction is new, or only the state does not have it, or both have it.
        for (saved, held, refused) in [
            (0x100, 0x100, true),
            (0x100, 0x300, true),
            (0x300, 0x300, false),
        ] {
            let recorder = Recorder::new();
            let mut source = FakeSource::new(&recorder, saved);
            source.plan = numbers();
            let changes = changed(&[(Op::Upsert, 1, 10), (Op::Upsert, 2, LEFT_OUT)]);
            source.script = [begin(0x1F0), changes, commit(0x200)].into();
            let (result, calls) = play(source, held, None, 1000, None).await;
            if refused {
                let Err(EngineError::Row(error)) = result else {
                    panic!("{result:?}");
                };
                assert_eq!(error.table.to_string(), "public.orders");
                assert_eq!(error.at, "at 0x1F0");
                assert_eq!(calls, []);
            } else {
                assert_eq!(position(result), held);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_damaged_row_that_is_looked_up_ends_the_run() {
        const MADE: [Made; 2] = [
            (0x10, &[Some(&[(Insert, 1, 10)])], 0x100),
            (0x100, &[Some(&[(Upsert, 1, LEFT_OUT)])], 0x110),
        ];
        let mut source = FakeSource::new(&Recorder::new(), 0x100);
        source.plan = numbers();
        source.script = steps(MADE[1]).into();
        drop(state_of(&source, &MADE, 0x100).await);
        let mut file = source.recorder.files().pop().unwrap();
        damage_row(&mut file, 0, 1);
        let mut state = state_from(&source.recorder, file, None);
        let mut dest = FakeDest::new(&source.recorder, Some(at(0x100)));
        source.is_started();
        let (held, timings) = (at(0x100), Timings::default());
        let stop = tokio::time::sleep(Duration::from_secs(1));
        let result = stream(
            &mut source,
            &mut dest,
            &mut state,
            held,
            None,
            timings,
            stop,
        );
        let Err(EngineError::State(error)) = result.await else {
            panic!("a damaged row was used");
        };
        assert_eq!(error.to_string(), t1("mirrors"));
        assert_eq!(source.recorder.calls(), []);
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
            truncate(),
            commit(0x110),
        ];
        let (result, calls) = run_models(&models, script).await;
        assert_eq!(position(result), 0x110);
        assert_eq!(
            calls[..6],
            [
                (0, Changes(0, 1)),
                (0, Changes(0, 7)),
                (0, Changes(1, 7)),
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

    /// `public.orders (id bigint, n bigint)`, with a copy of it all and one of the rows whose
    /// `n` is large.
    fn numbers() -> Arc<Plan> {
        let column = |name: &str| ColumnSpec {
            name: name.to_string(),
            kind: ValueKind::Int64,
            size: None,
            source_type: None,
        };
        let shape = TableShape {
            table: TableName::parse("public.orders").unwrap(),
            columns: vec![column("id"), column("n")],
            key: vec![0],
        };
        let models = [
            ("all", "select id, n from orders"),
            ("large", "select id, n from orders where n > 25"),
        ];
        plan_over(vec![shape], &models)
    }

    /// An `n` that did not change, which the source left out.
    const LEFT_OUT: i64 = i64::MIN;

    /// Changes of that table in one batch, each an operation, an id, and an `n`.
    fn changed(rows: &[(Op, i64, i64)]) -> Step {
        let TableShape {
            table,
            columns,
            key,
        } = &numbers().tables[0];
        let mut batch = ChangeBatchBuilder::new(columns, key);
        let mut omitted = Vec::new();
        for (row, &(op, id, n)) in rows.iter().enumerate() {
            let n = match (op, n) {
                (Op::Delete, _) => ValueRef::Null,
                (_, LEFT_OUT) => {
                    omitted.push((row, 1));
                    ValueRef::Null
                }
                _ => ValueRef::Int(n),
            };
            batch.push(op, &[ValueRef::Int(id), n]);
        }
        let batch = batch.finish(table);
        Step::Event(SourceEvent::Changes(SourceChanges { batch, omitted }))
    }

    /// What a transaction does to that table: its batches, `None` for a truncate.
    type Does = &'static [Option<&'static [(Op, i64, i64)]>];

    /// A transaction's `commit`, what it does, and its end.
    type Made = (u64, Does, u64);

    fn steps((commit_at, does, end): Made) -> Vec<Step> {
        let does = does.iter().map(|rows| rows.map_or_else(truncate, changed));
        let mut steps = vec![begin(commit_at)];
        steps.extend(does);
        steps.push(commit(end));
        steps
    }

    /// The table after those of the transactions that ended by `position`.
    fn table_at(made: &[Made], position: u64) -> BTreeMap<i64, i64> {
        let mut table = BTreeMap::new();
        for (_, does, _) in made.iter().filter(|(_, _, end)| *end <= position) {
            // The row that a delete took, if the next change moves it.
            let mut moved = None;
            for rows in *does {
                let Some(rows) = rows else {
                    table.clear();
                    continue;
                };
                for &(op, id, n) in *rows {
                    let n = match (op, n) {
                        (Op::Delete, _) => {
                            moved = table.remove(&id);
                            continue;
                        }
                        (Op::Insert, LEFT_OUT) => moved.unwrap(),
                        (_, LEFT_OUT) => table[&id],
                        (_, n) => n,
                    };
                    table.insert(id, n);
                }
            }
        }
        table
    }

    /// The state of a pipeline of `source` at `saved`, whose mirror is the table there.
    async fn state_of(source: &FakeSource, made: &[Made], saved: u64) -> State {
        let state = state_at(source, saved, None).await;
        with_table(state, source, made).await
    }

    async fn with_table(mut state: State, source: &FakeSource, made: &[Made]) -> State {
        let rows = table_at(made, number_of(state.saved().position));
        let rows: Vec<_> = rows.iter().map(|(id, n)| (Op::Insert, *id, *n)).collect();
        let Step::Event(SourceEvent::Changes(rows)) = changed(&rows) else {
            unreachable!("they are changes");
        };
        let table = &mirrored(&source.plan, state.saved())[0];
        read_rows(&mut state, table, rows.batch).await;
        source.recorder.clear();
        state
    }

    /// Every position that was saved since there were `before` files, in order. A run can be
    /// killed after any of these saves, so in each file the mirror has to be the table there.
    async fn saved_since(before: usize, source: &FakeSource, made: &[Made]) -> Vec<u64> {
        let mut positions = Vec::new();
        for file in source.recorder.files().split_off(before) {
            let state = state_from(&Recorder::new(), file, None);
            let rows = mirror_of(&state, &mirrored(&source.plan, state.saved())[0]).await;
            let value = |column, row| match rows.value(column, row) {
                ValueRef::Int(n) => n,
                other => panic!("no number: {other:?}"),
            };
            let found = (0..rows.num_rows()).map(|row| (value(0, row), value(1, row)));
            let found: BTreeMap<i64, i64> = found.collect();
            let position = number_of(state.saved().position);
            assert_eq!(found, table_at(made, position), "at {position:#x}");
            positions.push(position);
        }
        positions
    }

    /// Streams `source`, with its state and the destination's position, until `stop_ms` has
    /// passed. Gives how far the destination is then.
    async fn stream_until(
        source: &mut FakeSource,
        state: &mut State,
        held: u64,
        stop_ms: u64,
    ) -> u64 {
        let mut dest = FakeDest::new(&source.recorder, Some(at(held)));
        let stop = tokio::time::sleep(Duration::from_millis(stop_ms));
        source.is_started();
        let timings = Timings::default();
        position(stream(source, &mut dest, state, at(held), None, timings, stop).await)
    }

    use Op::{Delete, Insert, Upsert};

    /// Every kind of change, and what the state has when these tests begin, at 0x100.
    const MADE: [Made; 8] = [
        (
            0x10,
            &[Some(&[(Insert, 1, 10), (Insert, 2, 30), (Insert, 3, 40)])],
            0x100,
        ),
        (0x100, &[Some(&[(Upsert, 1, 31), (Delete, 2, 0)])], 0x110),
        (0x110, &[Some(&[(Upsert, 1, LEFT_OUT)])], 0x120),
        // in more than one batch
        (
            0x120,
            &[
                Some(&[(Insert, 4, 50), (Upsert, 1, 5)]),
                Some(&[(Delete, 3, 0), (Insert, 5, LEFT_OUT)]),
            ],
            0x130,
        ),
        (0x130, &[Some(&[(Upsert, 5, 41)])], 0x140),
        (
            0x140,
            &[Some(&[(Upsert, 4, 6)]), Some(&[(Delete, 1, 0)])],
            0x150,
        ),
        (
            0x150,
            &[Some(&[(Insert, 9, 9)]), None, Some(&[(Insert, 6, 60)])],
            0x160,
        ),
        (
            0x160,
            &[Some(&[(Upsert, 6, LEFT_OUT), (Insert, 7, 7)])],
            0x170,
        ),
    ];

    #[tokio::test(start_paused = true)]
    async fn rows_are_saved_with_the_position_that_has_them() {
        let mut source = FakeSource::new(&Recorder::new(), 0x100);
        source.plan = numbers();
        let mut state = state_of(&source, &MADE, 0x100).await;
        let before = source.recorder.files().len();
        let [_, first, second, third, fourth, fifth, sixth, seventh] = MADE.map(steps);
        let mut inside = fifth;
        inside.insert(2, wait(1000));
        let script = [
            // saved at 100
            first,
            vec![wait(300)],
            second,
            // The next save is due at 1100, when the second is flushed and the third is not.
            vec![wait(750)],
            third,
            vec![wait(250)],
            fourth,
            // This one is flushed at 1400. The save is due at 2150, when the fifth is open and
            // the mirror has a part of it.
            vec![wait(800)],
            inside,
            vec![wait(3000), progress(0x150), wait(500)],
            sixth,
            seventh,
        ];
        source.script = script.into_iter().flatten().collect();
        let reached = stream_until(&mut source, &mut state, 0x100, 20_000).await;
        assert_eq!(reached, 0x170);
        let saved = saved_since(before, &source, &MADE).await;
        assert_eq!(saved, [0x110, 0x130, 0x150, 0x170]);
    }

    /// The rows of a save are fixed when it begins, whatever the stream brings meanwhile.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn what_comes_while_a_save_runs_is_saved_with_the_next() {
        let mut source = FakeSource::new(&Recorder::new(), 0x100);
        source.plan = numbers();
        let [_, first, rest @ ..] = MADE.map(steps);
        let mut script = first;
        script.push(after(BeginSave(0x110)));
        let last = rest.len() - 1;
        for (index, steps) in rest.into_iter().enumerate() {
            if index == last {
                script.push(after(BeginSave(0x160)));
            }
            script.extend(steps);
        }
        script.push(after(Flush(Some(0x170))));
        source.script = script.into();
        let stop = Confirm(0x170);
        let mut before = 0;
        let test = async |recorder: &Recorder, gate: &Gate| {
            before = recorder.files().len();
            recorder.comes(Flush(Some(0x160))).await;
            gate.open();
            recorder.comes(Flush(Some(0x170))).await;
            gate.open();
            gate.open();
        };
        let held = hold_saves_of(&mut source, &MADE, stop, test).await;
        assert_eq!(position(held.result), 0x170);
        let saved = saved_since(before, &source, &MADE).await;
        assert_eq!(saved, [0x110, 0x160, 0x170]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_replayed_transaction_updates_the_mirrors() {
        let mut source = FakeSource::new(&Recorder::new(), 0x110);
        source.plan = numbers();
        let mut state = state_of(&source, &MADE, 0x120).await;
        let before = source.recorder.files().len();
        // The state has the first two, and the destination three more.
        source.script = MADE[1..].iter().flat_map(|made| steps(*made)).collect();
        let reached = stream_until(&mut source, &mut state, 0x150, 5000).await;
        assert_eq!(reached, 0x170);
        // The first save comes as soon as there is something, and the others in their time.
        let saved = saved_since(before, &source, &MADE).await;
        assert_eq!(saved, [0x130, 0x170]);
        let written = source.recorder.made().into_iter();
        let written = written.filter(|call| matches!(call, Changes(..) | Truncate(_) | Commit(_)));
        assert_eq!(
            written.collect::<Vec<_>>(),
            [
                Changes(0, 9),
                Truncate(0),
                Truncate(1),
                Changes(0, 6),
                Changes(1, 6),
                Commit(0x160),
                Changes(0, 6),
                Changes(1, 6),
                Commit(0x170),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_replayed_truncate_empties_the_mirror() {
        let mut source = FakeSource::new(&Recorder::new(), 0x150);
        source.plan = numbers();
        let mut state = state_of(&source, &MADE, 0x150).await;
        let before = source.recorder.files().len();
        source.script = steps(MADE[6]).into();
        let reached = stream_until(&mut source, &mut state, 0x160, 5000).await;
        assert_eq!(reached, 0x160);
        let saved = saved_since(before, &source, &MADE).await;
        assert_eq!(saved, [0x160]);
        let calls = [Save(0x160), Confirm(0x160), Flush(Some(0x160))];
        assert_eq!(source.recorder.made(), calls);
    }

    #[tokio::test(start_paused = true)]
    async fn a_skipped_transaction_does_not_touch_the_mirrors() {
        let mut source = FakeSource::new(&Recorder::new(), 0x100);
        source.plan = numbers();
        let mut state = state_of(&source, &MADE, 0x170).await;
        source.recorder.lookups();
        // Some of them leave a value out of a row that is gone by now.
        source.script = MADE[1..].iter().flat_map(|made| steps(*made)).collect();
        let reached = stream_until(&mut source, &mut state, 0x170, 5000).await;
        assert_eq!(reached, 0x170);
        assert_eq!(source.recorder.lookups(), [[0; 0]; 0]);
        assert_eq!(source.recorder.made(), [Flush(Some(0x170))]);
        // Its rows can be read only while no change waits, a truncate neither.
        let table = &mirrored(&source.plan, state.saved())[0];
        let rows = mirror_of(&state, table).await.num_rows();
        assert_eq!(rows, table_at(&MADE, 0x170).len());
    }

    /// Whether it is written or replayed, and whether or not the one before it could be saved.
    #[tokio::test(start_paused = true)]
    async fn a_stop_inside_a_transaction_saves_nothing_of_it() {
        for held in [0x110, 0x160] {
            for stop_ms in [500, 2000] {
                let mut source = FakeSource::new(&Recorder::new(), 0x100);
                source.plan = numbers();
                let mut state = state_of(&source, &MADE, 0x100).await;
                let before = source.recorder.files().len();
                let [_, first, second, mut third, ..] = MADE.map(steps);
                // The commit does not come.
                third.pop();
                source.script = [first, vec![wait(150)], second, third]
                    .into_iter()
                    .flatten()
                    .collect();
                let reached = stream_until(&mut source, &mut state, held, stop_ms).await;
                // A destination that has less than that has not flushed the second.
                assert_eq!(reached, held);
                assert!(!state.is_saving());
                assert!(state.mirrors().waiting() > 0, "what it did is in memory");
                let saved = saved_since(before, &source, &MADE).await;
                assert_eq!(saved, [0x110], "{held:#x}, {stop_ms}");
                assert_eq!(source.recorder.made().last(), Some(&Discard));
            }
        }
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
                (550, Flush(Some(0x200))),
                (550, Save(0x200)),
                (550, Confirm(0x200)),
                (1000, Flush(Some(0x200))),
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
                (100, Flush(Some(0x110))),
                (100, Save(0x110)),
                (100, Confirm(0x110)),
                (200, Changes(0, 2)),
                (300, Discard),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn saves_come_at_most_once_a_second() {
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
                (100, Flush(Some(0x110))),
                (100, Save(0x110)),
                (100, Confirm(0x110)),
                (300, Changes(0, 2)),
                (300, Commit(0x210)),
                (400, Flush(Some(0x210))),
                (600, Changes(0, 3)),
                (600, Commit(0x310)),
                (700, Flush(Some(0x310))),
                // everything is flushed: there is only the save to make
                (1100, Save(0x310)),
                (1100, Confirm(0x310)),
                (3000, Flush(Some(0x310))),
            ]
        );
    }

    /// Three transactions that the state does not have. The destination has the first
    /// two.
    fn ahead() -> Vec<Step> {
        let mut script: Vec<Step> = txn(0x100, 1, 0x200).into();
        script.extend(txn(0x200, 2, 0x300));
        script.extend(txn(0x300, 3, 0x400));
        script
    }

    #[tokio::test(start_paused = true)]
    async fn what_the_destination_has_is_replayed_for_the_state_alone() {
        let (result, calls) = replay(ahead(), 0x100, 0x300, 3000, None).await;
        assert_eq!(position(result), 0x400);
        assert_eq!(
            calls,
            [
                // without a flush, since nothing was written
                (0, Save(0x200)),
                (0, Confirm(0x200)),
                (0, Changes(0, 3)),
                (0, Commit(0x400)),
                (100, Flush(Some(0x400))),
                (1000, Save(0x400)),
                (1000, Confirm(0x400)),
                (3000, Flush(Some(0x400))),
            ]
        );

        // The timer moves the saved position through what is replayed, also through a
        // truncate and a position between two transactions.
        let mut script = vec![begin(0x100), row(1), truncate(), commit(0x200), wait(400)];
        script.extend(txn(0x200, 2, 0x280));
        script.extend([wait(1000), progress(0x2C0)]);
        let (result, calls) = replay(script, 0x100, 0x300, 5000, None).await;
        assert_eq!(position(result), 0x300);
        assert_eq!(
            calls,
            [
                (0, Save(0x200)),
                (0, Confirm(0x200)),
                (1000, Save(0x280)),
                (1000, Confirm(0x280)),
                (2000, Save(0x2C0)),
                (2000, Confirm(0x2C0)),
                (5000, Flush(Some(0x300))),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_save_that_is_due_waits_for_the_open_transaction_and_its_flush() {
        let mut script: Vec<Step> = txn(0x100, 1, 0x200).into();
        // Due at 1000 ms, when the next one is open.
        script.extend(txn(0x200, 2, 0x300));
        script.extend([wait(500), begin(0x300), row(3), wait(1000), commit(0x400)]);
        let (result, calls) = replay(script, 0x100, 0x300, 3000, None).await;
        assert_eq!(position(result), 0x400);
        assert_eq!(
            calls,
            [
                (0, Save(0x200)),
                (0, Confirm(0x200)),
                (500, Changes(0, 3)),
                (1500, Commit(0x400)),
                (1600, Flush(Some(0x400))),
                (1600, Save(0x400)),
                (1600, Confirm(0x400)),
                (3000, Flush(Some(0x400))),
            ]
        );
    }

    /// The destination ended at a position between two transactions, which the source
    /// reported and may not report again.
    #[tokio::test(start_paused = true)]
    async fn a_position_the_engine_did_not_reach_itself_is_not_saved() {
        let script = txn(0x100, 1, 0x200).into();
        let (result, calls) = replay(script, 0x100, 0x300, 5000, None).await;
        assert_eq!(position(result), 0x300);
        assert_eq!(
            calls,
            [
                (0, Save(0x200)),
                (0, Confirm(0x200)),
                (5000, Flush(Some(0x300))),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_replayed_transaction_goes_through_the_models() {
        let recorder = Recorder::new();
        let mut source = FakeSource::new(&recorder, 0x100);
        source.plan = plan(&["orders"], &[("m", "select id, 10 / id as x from orders")]);
        let mut script: Vec<Step> = txn(0x100, 0, 0x200).into();
        script.extend(txn(0x300, 1, 0x400));
        source.script = script.into();
        let (result, calls) = play(source, 0x300, None, 1000, None).await;
        let Err(EngineError::Model(error)) = result else {
            panic!("{result:?}");
        };
        let error = error.to_string();
        assert!(
            error.contains(", in the transaction that ends at at 0x200. "),
            "{error}"
        );
        assert_eq!(calls, []);
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_while_replaying_saves_only_what_was_replayed() {
        let mut script: Vec<Step> = txn(0x100, 1, 0x180).into();
        // No save is due when this one ends, so only the stop saves it.
        script.extend(txn(0x180, 2, 0x200));
        script.push(wait(5000));
        script.extend(txn(0x200, 3, 0x300));
        let (result, calls) = replay(script, 0x100, 0x300, 500, None).await;
        assert_eq!(position(result), 0x300);
        assert_eq!(
            calls,
            [
                (0, Save(0x180)),
                (0, Confirm(0x180)),
                (500, Flush(Some(0x300))),
                (500, Save(0x200)),
                (500, Confirm(0x200)),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_inside_a_transaction_saves_nothing() {
        // Replayed: the one before it is not saved either, though it could be.
        let mut script: Vec<Step> = txn(0x100, 1, 0x180).into();
        script.extend(txn(0x180, 2, 0x200));
        script.extend([begin(0x200), row(3)]);
        let (result, calls) = replay(script, 0x100, 0x300, 500, None).await;
        assert_eq!(position(result), 0x300);
        assert_eq!(
            calls,
            [(0, Save(0x180)), (0, Confirm(0x180)), (500, Discard)]
        );

        // Skipped.
        let script = vec![begin(0x200), row(1)];
        let (result, calls) = run(script, 0x300, 500, None).await;
        assert_eq!(position(result), 0x300);
        assert_eq!(calls, [(500, Discard)]);

        // Written.
        let mut script: Vec<Step> = txn(0x100, 1, 0x110).into();
        // The first save is due with the first flush, which waits for the open one.
        script.extend([begin(0x110), row(2)]);
        let (result, calls) = run(script, 0x10, 500, None).await;
        assert_eq!(position(result), 0x10);
        assert_eq!(
            calls,
            [
                (0, Changes(0, 1)),
                (0, Commit(0x110)),
                (0, Changes(0, 2)),
                (500, Discard),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_save_stops_the_run_and_confirms_nothing() {
        let failed = |result: &Result<Position, _>| match result {
            Err(EngineError::State(error)) => error.to_string(),
            other => panic!("{other:?}"),
        };
        let why = "cannot write the state file /srv/slip/state/state.redb: disk full";
        // when a flush finds it due, when the timer does, and at a stop
        let mut script: Vec<Step> = txn(0x100, 1, 0x110).into();
        script.extend(txn(0x110, 2, 0x120));
        let (result, calls) = run(script, 0x10, 5000, Some(Fail::Save)).await;
        assert_eq!(failed(&result), why);
        assert_eq!(calls.last(), Some(&(100, Flush(Some(0x120)))));

        let (result, calls) = replay(ahead(), 0x100, 0x300, 5000, Some(Fail::Save)).await;
        assert_eq!(failed(&result), why);
        assert_eq!(calls, []);

        let script = txn(0x100, 1, 0x110).into();
        let (result, calls) = run(script, 0x10, 50, Some(Fail::Save)).await;
        assert_eq!(failed(&result), why);
        assert_eq!(calls.last(), Some(&(50, Flush(Some(0x110)))));
    }

    /// The source always has its next event ready, so every timer of the loop loses to it
    /// until its time has come. That must not move on meanwhile.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_replay_without_a_pause_is_saved_on_the_way() {
        let recorder = Recorder::new();
        let mut source = FakeSource::new(&recorder, 0x100);
        source.waits_for_saves = false;
        let give_up = Instant::now() + LIMIT;
        source.script = [Step::ReadyUntil {
            from: 0x100,
            is_there: |call| matches!(call, Save(_)),
            give_up,
        }]
        .into();
        let mut state = state_at(&source, 0x100, None).await;
        // It has everything that will come.
        let held = at(1 << 60);
        let mut dest = FakeDest::new(&recorder, Some(held));
        let stop = std::future::pending();
        let timings = Timings::default();
        source.is_started();
        let streamed = stream(
            &mut source,
            &mut dest,
            &mut state,
            held,
            None,
            timings,
            stop,
        );
        assert_eq!(position(streamed.await), 1 << 60);
        let mut saves = recorder.made();
        saves.retain(|call| matches!(call, Save(_)));
        // The end saves the last position in any case.
        assert_eq!(saves.last(), Some(&Save(number_of(state.saved().position))));
        assert!(saves.len() > 1, "only at the end: {saves:?}");
    }

    /// What a stream with a held store came to.
    struct Held {
        result: Result<Position, EngineError<FakeError, FakeError>>,
        recorder: Recorder,
        state: State,
    }

    /// Streams `script`, with the state at 0x100 and the destination at `held`, while each
    /// save waits for `test` to let it go. The stop comes with the call `stop`. For real
    /// time: a paused clock stands still while a save runs.
    async fn hold_saves(
        script: Vec<Step>,
        held: u64,
        timings: Timings,
        fail: Option<Fail>,
        stop: Call,
        test: impl AsyncFnOnce(&Recorder, &Gate),
    ) -> Held {
        let mut source = FakeSource::new(&Recorder::new(), 0x100);
        source.plan = plan(&["orders"], &[("m", "select id, 10 / id as x from orders")]);
        source.script = script.into();
        let (state, gate) = held_state_at(&source, 0x100).await;
        hold_saves_in(
            &mut source,
            state,
            gate,
            held,
            None,
            timings,
            fail,
            stop,
            test,
        )
        .await
    }

    /// The same for the script of `source`, whose table is that of `numbers` as `made` has it.
    /// Each flush finds a save due.
    async fn hold_saves_of(
        source: &mut FakeSource,
        made: &[Made],
        stop: Call,
        test: impl AsyncFnOnce(&Recorder, &Gate),
    ) -> Held {
        let (state, gate) = held_state_at(source, 0x100).await;
        let state = with_table(state, source, made).await;
        hold_saves_in(source, state, gate, 0x100, None, BRISK, None, stop, test).await
    }

    #[expect(clippy::too_many_arguments)]
    async fn hold_saves_in(
        source: &mut FakeSource,
        mut state: State,
        gate: Gate,
        held: u64,
        fill_end: Option<u64>,
        timings: Timings,
        fail: Option<Fail>,
        stop: Call,
        test: impl AsyncFnOnce(&Recorder, &Gate),
    ) -> Held {
        source.waits_for_saves = false;
        let recorder = source.recorder.clone();
        let held = at(held);
        let mut dest = FakeDest::new(&recorder, Some(held));
        dest.fail = fail;
        source.is_started();
        let streamed = stream(
            source,
            &mut dest,
            &mut state,
            held,
            fill_end.map(at),
            timings,
            recorder.comes(stop),
        );
        let both = async { tokio::join!(streamed, test(&recorder, &gate)) };
        let both = tokio::time::timeout(2 * LIMIT, both).await;
        let (result, ()) = both.expect("the stream does not end");
        Held {
            result,
            recorder,
            state,
        }
    }

    /// Long enough for a stream that does not wait for its save to go on and be found out.
    const A_WHILE: Duration = Duration::from_millis(50);

    /// Nothing is flushed before the stop.
    const NO_FLUSH: Timings = Timings {
        flush_delay: Duration::from_secs(3600),
        ..BRISK
    };

    /// Each flush finds a save due.
    const BRISK: Timings = Timings {
        flush_delay: Duration::from_millis(1),
        quiet: Duration::from_secs(3600),
        confirm_every: Duration::from_millis(1),
        fill_flush_every: Duration::from_secs(3600),
        report_every: Duration::from_secs(3600),
        most_waiting: usize::MAX,
        answer_limit: ANSWER_LIMIT,
    };

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_slow_save_does_not_hold_up_the_stream() {
        let mut script: Vec<Step> = txn(0x100, 1, 0x110).into();
        script.push(after(BeginSave(0x110)));
        let mut expected = vec![
            Changes(0, 1),
            Commit(0x110),
            Flush(Some(0x110)),
            BeginSave(0x110),
        ];
        for id in 2..=11 {
            let end = 0x100 + 0x10 * id;
            script.extend(txn(end - 0x10, id as i64, end));
            script.push(after(Flush(Some(end))));
            expected.extend([Changes(0, id as i64), Commit(end), Flush(Some(end))]);
        }
        let stop = Confirm(0x1B0);
        let held = hold_saves(script, 0x100, BRISK, None, stop, async |recorder, gate| {
            recorder.comes(Flush(Some(0x1B0))).await;
            // Nor does it begin another one.
            tokio::time::sleep(A_WHILE).await;
            assert_eq!(recorder.made(), expected);
            gate.open();
            recorder.comes(BeginSave(0x1B0)).await;
            tokio::time::sleep(A_WHILE).await;
            expected.extend([Save(0x110), Confirm(0x110), BeginSave(0x1B0)]);
            assert_eq!(recorder.made(), expected);
            gate.open();
        });
        let held = held.await;
        assert_eq!(position(held.result), 0x1B0);
        let end = [Save(0x1B0), Confirm(0x1B0), Flush(Some(0x1B0))];
        expected.extend(end);
        assert_eq!(held.recorder.made(), expected);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stop_waits_for_the_running_save_and_then_saves_the_rest() {
        // The first is only replayed, so it is saved without a flush.
        let mut script: Vec<Step> = txn(0x100, 1, 0x200).into();
        script.push(after(BeginSave(0x200)));
        script.extend(txn(0x200, 2, 0x300));
        let stop = Commit(0x300);
        let held = hold_saves(
            script,
            0x200,
            NO_FLUSH,
            None,
            stop,
            async |recorder, gate| {
                recorder.comes(stop).await;
                tokio::time::sleep(A_WHILE).await;
                gate.open();
                recorder.comes(BeginSave(0x300)).await;
                tokio::time::sleep(A_WHILE).await;
                gate.open();
            },
        );
        let held = held.await;
        assert_eq!(position(held.result), 0x300);
        assert!(!held.state.is_saving());
        assert_eq!(
            held.recorder.made(),
            [
                BeginSave(0x200),
                Changes(0, 2),
                Commit(0x300),
                Save(0x200),
                Confirm(0x200),
                Flush(Some(0x300)),
                BeginSave(0x300),
                Save(0x300),
                Confirm(0x300),
            ]
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stop_inside_a_transaction_confirms_only_the_running_save() {
        let mut script: Vec<Step> = txn(0x100, 1, 0x200).into();
        script.push(after(BeginSave(0x200)));
        // This one could be saved too.
        script.extend(txn(0x200, 2, 0x300));
        script.extend([begin(0x300), row(3)]);
        let stop = Changes(0, 3);
        let held = hold_saves(script, 0x300, BRISK, None, stop, async |recorder, gate| {
            recorder.comes(stop).await;
            tokio::time::sleep(A_WHILE).await;
            gate.open();
        });
        let held = held.await;
        assert_eq!(position(held.result), 0x300);
        assert!(!held.state.is_saving());
        assert_eq!(
            held.recorder.made(),
            [
                BeginSave(0x200),
                Changes(0, 3),
                Save(0x200),
                Confirm(0x200),
                Discard,
            ]
        );
    }

    /// What waits for a save: a row of `orders` with only an id takes this much.
    fn waiting(rows: usize) -> usize {
        let (key, row) = (Bytes::from(vec![0; 4 + 8]), Bytes::from(vec![0; 1 + 8]));
        rows * Mirrors::size_of(&key, Some(&row))
    }

    /// Nothing is due for an hour, neither a flush nor, after the first one, a save.
    const NOTHING_DUE: Timings = Timings {
        confirm_every: Duration::from_secs(3600),
        ..NO_FLUSH
    };

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_stream_waits_while_too_much_is_unsaved() {
        let mut script = Vec::new();
        for id in 1..=7 {
            let end = 0x100 + 0x10 * id;
            script.extend(txn(end - 0x10, id as i64, end));
            script.push(Step::Note(id));
        }
        let timings = Timings {
            most_waiting: waiting(3),
            ..NOTHING_DUE
        };
        let one = |id: u64| [Changes(0, id as i64), Commit(0x100 + 0x10 * id), Note(id)];
        // The third is one too many, and what is waited for begins at once.
        let mut expected = [one(1), one(2), one(3)].concat();
        expected.pop();
        expected.extend([Flush(Some(0x130)), BeginSave(0x130)]);
        let test = async |recorder: &Recorder, gate: &Gate| {
            recorder.comes(BeginSave(0x130)).await;
            tokio::time::sleep(A_WHILE).await;
            assert_eq!(recorder.made(), expected);
            // Then there is room for three more, and no longer.
            gate.open();
            recorder.comes(BeginSave(0x160)).await;
            tokio::time::sleep(A_WHILE).await;
            expected.extend([Save(0x130), Confirm(0x130), Note(3)]);
            expected.extend([one(4), one(5), one(6)].concat());
            expected.pop();
            expected.extend([Flush(Some(0x160)), BeginSave(0x160)]);
            assert_eq!(recorder.made(), expected);
            gate.open();
            // and the last one at the stop
            gate.open();
        };
        let held = hold_saves(script, 0x100, timings, None, Note(7), test).await;
        assert_eq!(position(held.result), 0x170);
        assert_eq!(held.state.saved().position, at(0x170));
        expected.extend([Save(0x160), Confirm(0x160), Note(6)]);
        expected.extend(one(7));
        expected.extend([
            Flush(Some(0x170)),
            BeginSave(0x170),
            Save(0x170),
            Confirm(0x170),
        ]);
        assert_eq!(held.recorder.made(), expected);
    }

    /// The rows of the save that runs count too. When it is done, what came since may still be
    /// too much, and no other flush is needed for what is only replayed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_transaction_past_the_limit_is_read_to_its_end() {
        let mut script: Vec<Step> = txn(0x100, 1, 0x110).into();
        script.push(after(BeginSave(0x110)));
        script.push(begin(0x110));
        script.extend((2..=9).map(row));
        script.extend([Step::Note(1), commit(0x200), Step::Note(2)]);
        script.extend(txn(0x200, 10, 0x300));
        script.push(Step::Note(3));
        let timings = Timings {
            most_waiting: waiting(3),
            ..NOTHING_DUE
        };
        let test = async |recorder: &Recorder, gate: &Gate| {
            recorder.comes(Note(1)).await;
            tokio::time::sleep(A_WHILE).await;
            assert_eq!(recorder.made(), [BeginSave(0x110), Note(1)]);
            gate.open();
            recorder.comes(BeginSave(0x200)).await;
            tokio::time::sleep(A_WHILE).await;
            assert_eq!(
                recorder.made()[2..],
                [Save(0x110), Confirm(0x110), BeginSave(0x200)]
            );
            gate.open();
            gate.open();
        };
        let held = hold_saves(script, 0x400, timings, None, Note(3), test).await;
        assert_eq!(position(held.result), 0x400);
        assert_eq!(held.state.saved().position, at(0x300));
    }

    /// Only the source has to wait.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_progress_line_and_a_stop_come_while_the_stream_waits() {
        let mut source = FakeSource::new(&Recorder::new(), 0x100);
        let mut script: Vec<Step> = txn(0x100, 1, 0x110).into();
        script.push(Step::Note(1));
        source.script = script.into();
        let (state, gate) = held_state_at(&source, 0x100).await;
        let timings = Timings {
            most_waiting: waiting(1),
            report_every: Duration::from_millis(20),
            ..NOTHING_DUE
        };
        let stop = Check(CATCHING_UP);
        let test = async |recorder: &Recorder, gate: &Gate| {
            recorder.comes(stop).await;
            tokio::time::sleep(A_WHILE).await;
            gate.open();
        };
        let fill_end = Some(0x900);
        let held = hold_saves_in(
            &mut source,
            state,
            gate,
            0x100,
            fill_end,
            timings,
            None,
            stop,
            test,
        );
        let held = held.await;
        assert_eq!(position(held.result), 0x110);
        let expected = [
            Changes(0, 1),
            Commit(0x110),
            Flush(Some(0x110)),
            BeginSave(0x110),
            Check(CATCHING_UP),
            Save(0x110),
            Confirm(0x110),
            Flush(Some(0x110)),
        ];
        assert_eq!(held.recorder.made(), expected);
    }

    /// Nobody waits for the file then either: the rows are in memory.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_lookup_sees_the_rows_of_the_save_that_runs() {
        const MADE: [Made; 4] = [
            (0x100, &[Some(&[(Insert, 1, 30), (Insert, 2, 30)])], 0x110),
            (
                0x110,
                &[Some(&[(Upsert, 1, LEFT_OUT), (Delete, 2, 0)])],
                0x120,
            ),
            (0x120, &[Some(&[(Upsert, 1, 5)])], 0x130),
            // `large` does not have it any more.
            (0x130, &[Some(&[(Delete, 1, 0)])], 0x140),
        ];
        let mut source = FakeSource::new(&Recorder::new(), 0x100);
        source.plan = numbers();
        let [first, rest @ ..] = MADE.map(steps);
        source.script = first.into();
        source.script.push_back(after(BeginSave(0x110)));
        source.script.extend(rest.into_iter().flatten());
        let mut before = 0;
        let test = async |recorder: &Recorder, gate: &Gate| {
            before = recorder.files().len();
            recorder.comes(Commit(0x140)).await;
            gate.open();
            gate.open();
        };
        let stop = Commit(0x140);
        let held = hold_saves_of(&mut source, &MADE, stop, test).await;
        assert_eq!(position(held.result), 0x140);
        let mut made = held.recorder.made();
        made.retain(|call| matches!(call, Changes(..) | Commit(_)));
        assert_eq!(
            made,
            [
                Changes(0, 1),
                Changes(1, 1),
                Commit(0x110),
                Changes(0, 1),
                Changes(1, 1),
                Commit(0x120),
                Changes(0, 1),
                Changes(1, 1),
                Commit(0x130),
                Changes(0, 1),
                Commit(0x140),
            ]
        );
        assert_eq!(held.recorder.lookups(), [[0; 0]; 0]);
        assert_eq!(saved_since(before, &source, &MADE).await, [0x110, 0x140]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_save_that_took_longer_than_the_time_between_two_is_followed_at_once() {
        let mut script: Vec<Step> = txn(0x100, 1, 0x200).into();
        script.extend(txn(0x200, 2, 0x300));
        let stop = Confirm(0x300);
        let timings = Timings::default();
        let held = hold_saves(script, 0x300, timings, None, stop, async |_, gate| {
            // The first save runs by now, and nothing else moves the clock.
            tokio::time::advance(Duration::from_millis(1500)).await;
            gate.open();
            gate.open();
        });
        let mut calls = held.await.recorder.calls();
        calls.retain(|(_, call)| matches!(call, Save(_) | Confirm(_)));
        assert_eq!(
            calls,
            [
                (1500, Save(0x200)),
                (1500, Confirm(0x200)),
                (1500, Save(0x300)),
                (1500, Confirm(0x300)),
            ]
        );
    }

    /// Whatever ends the stream, and whatever comes of the save.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_error_waits_for_the_running_save() {
        for (id, fail) in [(2, Some(Fail::Commit)), (0, None)] {
            for save_fails in [false, true] {
                let mut script: Vec<Step> = txn(0x100, 1, 0x200).into();
                script.push(after(BeginSave(0x200)));
                script.extend([begin(0x200), row(3), row(id), commit(0x300)]);
                let never = Confirm(0x200);
                let test = async |recorder: &Recorder, gate: &Gate| {
                    recorder.comes(Changes(0, 3)).await;
                    tokio::time::sleep(A_WHILE).await;
                    match save_fails {
                        true => gate.fail(),
                        false => gate.open(),
                    }
                };
                let held = hold_saves(script, 0x200, NO_FLUSH, fail, never, test).await;
                // The stream's own error, also when the save has one.
                match held.result {
                    Err(EngineError::Destination(FAILURE)) => assert!(fail.is_some()),
                    Err(EngineError::Model(_)) => assert!(fail.is_none()),
                    other => panic!("{other:?}"),
                }
                assert!(!held.state.is_saving());
                let saved = if save_fails { 0x100 } else { 0x200 };
                assert_eq!(held.state.saved().position, at(saved));
                let mut expected = vec![BeginSave(0x200), Changes(0, 3)];
                expected.extend((id != 0).then_some(Changes(0, 2)));
                expected.extend((!save_fails).then_some(Save(0x200)));
                assert_eq!(held.recorder.made(), expected);
            }
        }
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
                (100, Flush(Some(0x110))),
                (100, Save(0x110)),
                (100, Confirm(0x110)),
                (2000, Progress(0x250)),
                (2000, Flush(Some(0x250))),
                (2000, Save(0x250)),
                (2000, Confirm(0x250)),
                (15_000, Flush(Some(0x250))),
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
                (0, Flush(Some(0x200))),
                (0, Save(0x200)),
                (0, Confirm(0x200)),
                (10_000, Progress(0x300)),
                (10_000, Flush(Some(0x300))),
                (10_000, Save(0x300)),
                (10_000, Confirm(0x300)),
                (10_500, Flush(Some(0x300))),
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
                    (0, Flush(Some(0x200))),
                    (0, Changes(0, 1)),
                    (0, Commit(0x210)),
                    (100, Flush(Some(0x210))),
                    (100, Save(0x210)),
                    (100, Confirm(0x210)),
                    (20_000, Flush(Some(0x210))),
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
                (10_000, Check(CATCHING_UP)),
                (15_000, Changes(0, 1)),
                (15_000, Commit(0x310)),
                (15_100, Flush(Some(0x310))),
                (15_100, Save(0x310)),
                (15_100, Confirm(0x310)),
                (30_000, Flush(Some(0x310))),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_check_while_catching_up_stops_the_stream() {
        let checks = vec![Ok(FillReport::default()), Err(FAILURE)];
        let (result, calls) = catch_up(vec![], 0x10, 0x300, checks, 60_000).await;
        assert!(
            matches!(result, Err(EngineError::Source(FAILURE))),
            "{result:?}"
        );
        assert_eq!(
            calls,
            [(10_000, Check(CATCHING_UP)), (20_000, Check(CATCHING_UP))]
        );
    }

    #[test]
    fn the_catch_up_line_reads_as_specified() {
        assert_eq!(
            catch_up_line("0/150", "0/200", "the slot holds 12 MB of WAL"),
            "catching up: at 0/150 of the fill end 0/200; the slot holds 12 MB of WAL"
        );
        assert_eq!(
            catch_up_line("0/150", "0/200", ""),
            "catching up: at 0/150 of the fill end 0/200"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn positions_are_shown_as_the_source_shows_them() {
        let script = vec![begin(0x1F0), inserted(0), commit(0x200)];
        let recorder = Recorder::new();
        let mut source = FakeSource::new(&recorder, 0x100);
        source.plan = plan(
            &["orders"],
            &[("orders", "select id, 10 / id as x from orders")],
        );
        source.script = script.into();
        assert_eq!(source.show(at(0x200)), "at 0x200");
        let (result, _) = play(source, 0x100, None, 1000, None).await;
        let Err(EngineError::Model(error)) = result else {
            panic!("{result:?}");
        };
        assert_eq!(error.at, RowAt::Commit("at 0x200".to_string()));
    }
}
