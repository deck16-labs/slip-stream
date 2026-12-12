//! The engine: moves a source's events into a destination, and confirms
//! positions back to the source only after the destination has made them durable.

use std::future::Future;
use std::time::Duration;

use tokio::time::{Instant, sleep_until};

use crate::dest::Destination;
use crate::position::Position;
use crate::source::{Source, SourceEvent};

/// When the engine flushes, confirms, and records a quiet stream's progress.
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
}

impl Default for Timings {
    fn default() -> Self {
        Timings {
            flush_delay: Duration::from_millis(100),
            quiet: Duration::from_secs(10),
            confirm_every: Duration::from_secs(1),
        }
    }
}

/// What stopped the stream: the source's error or the destination's.
#[derive(Debug)]
pub enum EngineError<S, D> {
    Source(S),
    Destination(D),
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

/// Streams `source` into `dest` until `stop` resolves or the source ends.
/// Transactions whose `Begin.commit` is below `resume`, the destination's
/// position, are skipped. Flushes happen only between source transactions, and a
/// position is confirmed to the source, at most once per `confirm_every`, only
/// after `dest.flush` has reported it durable. A stop or the source's end inside
/// a transaction discards it and confirms nothing. A clean stop returns the last
/// position the destination reported durable, or `resume`.
pub async fn stream<S: Source, D: Destination>(
    source: &mut S,
    dest: &mut D,
    resume: Position,
    timings: Timings,
    stop: impl Future<Output = ()>,
) -> Result<Position, EngineError<S::Error, D::Error>> {
    tokio::pin!(stop);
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
    loop {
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
                            dest.changes(&batch).await.map_err(EngineError::Destination)?;
                        }
                    }
                    SourceEvent::Truncate { table } => {
                        if !skipping {
                            dest.truncate(&table).await.map_err(EngineError::Destination)?;
                        }
                    }
                    SourceEvent::Commit { end, committed_at } => {
                        if !skipping {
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
                        if position > last_marker {
                            pending_progress = pending_progress.max(Some(position));
                        }
                    }
                }
            }
        }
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
    use std::collections::VecDeque;
    use std::fmt;
    use std::sync::{Arc, Mutex};
    use std::time::{SystemTime, UNIX_EPOCH};

    use tokio::time::Instant;

    use super::*;
    use crate::change::{ChangeBatch, ChangeBatchBuilder, ColumnSpec, Op, ValueKind, ValueRef};
    use crate::config::TableName;
    use crate::source::{SourceEvent, StreamIdentity, TableShape};

    /// What the fake source and destination were asked to do.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Call {
        /// A batch holding the row with this id.
        Changes(i64),
        Truncate,
        Commit(u64),
        Progress(u64),
        /// A flush, whether it was to be confirmed, and the position it reported durable.
        Flush(bool, Option<u64>),
        /// A stop inside a transaction.
        Discard,
        /// The source was told this position is durable.
        Confirm(u64),
    }

    /// Every call, with the milliseconds since the test began, in order.
    #[derive(Clone)]
    struct Recorder {
        start: Instant,
        calls: Arc<Mutex<Vec<(u64, Call)>>>,
    }

    impl Recorder {
        fn new() -> Recorder {
            Recorder {
                start: Instant::now(),
                calls: Arc::default(),
            }
        }

        fn record(&self, call: Call) {
            let ms = self.start.elapsed().as_millis() as u64;
            self.calls.lock().unwrap().push((ms, call));
        }

        fn calls(&self) -> Vec<(u64, Call)> {
            self.calls.lock().unwrap().clone()
        }
    }

    #[derive(Debug)]
    struct FakeError;

    impl fmt::Display for FakeError {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("fake failure")
        }
    }

    impl std::error::Error for FakeError {}

    enum Step {
        Event(SourceEvent),
        /// Nothing arrives for this long.
        Wait(Duration),
    }

    /// Plays a script of events, then waits forever.
    struct FakeSource {
        identity: StreamIdentity,
        shape: TableShape,
        script: VecDeque<Step>,
        /// Kept across cancelled `next` calls, so a wait is never restarted.
        until: Option<Instant>,
        recorder: Recorder,
    }

    impl Source for FakeSource {
        type Error = FakeError;

        fn identity(&self) -> &StreamIdentity {
            &self.identity
        }

        fn shape(&self) -> &TableShape {
            &self.shape
        }

        async fn start(&mut self, _after: Option<Position>) -> Result<(), FakeError> {
            Ok(())
        }

        async fn next(&mut self) -> Result<Option<SourceEvent>, FakeError> {
            loop {
                if let Some(until) = self.until {
                    tokio::time::sleep_until(until).await;
                    self.until = None;
                }
                match self.script.pop_front() {
                    Some(Step::Event(event)) => return Ok(Some(event)),
                    Some(Step::Wait(wait)) => self.until = Some(Instant::now() + wait),
                    None => std::future::pending().await,
                }
            }
        }

        fn confirm(&mut self, position: Position) {
            self.recorder.record(Call::Confirm(position.0));
        }

        async fn shutdown(self) {}
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Fail {
        Commit,
        Flush,
    }

    /// Records what it receives; `flush` reports the last marker, as the
    /// change file does.
    struct FakeDest {
        recorder: Recorder,
        last: Option<Position>,
        fail: Option<Fail>,
    }

    impl Destination for FakeDest {
        type Error = FakeError;

        async fn open(
            &mut self,
            _identity: &StreamIdentity,
            _table: &TableShape,
        ) -> Result<Option<Position>, FakeError> {
            Ok(self.last)
        }

        async fn changes(&mut self, batch: &ChangeBatch) -> Result<(), FakeError> {
            let ValueRef::Int(id) = batch.value(0, 0) else {
                panic!("the fake batches hold one id");
            };
            self.recorder.record(Call::Changes(id));
            Ok(())
        }

        async fn truncate(&mut self, _table: &TableName) -> Result<(), FakeError> {
            self.recorder.record(Call::Truncate);
            Ok(())
        }

        async fn commit(
            &mut self,
            end: Position,
            _committed_at: SystemTime,
        ) -> Result<(), FakeError> {
            if self.fail == Some(Fail::Commit) {
                return Err(FakeError);
            }
            self.recorder.record(Call::Commit(end.0));
            self.last = Some(end);
            Ok(())
        }

        async fn progress(&mut self, position: Position) -> Result<(), FakeError> {
            self.recorder.record(Call::Progress(position.0));
            self.last = Some(position);
            Ok(())
        }

        async fn flush(&mut self, confirm: bool) -> Result<Option<Position>, FakeError> {
            if self.fail == Some(Fail::Flush) {
                return Err(FakeError);
            }
            self.recorder
                .record(Call::Flush(confirm, self.last.map(|p| p.0)));
            Ok(self.last)
        }

        async fn discard(&mut self) -> Result<(), FakeError> {
            self.recorder.record(Call::Discard);
            Ok(())
        }
    }

    fn table() -> TableName {
        TableName::parse("public.orders").unwrap()
    }

    fn begin(commit: u64) -> Step {
        Step::Event(SourceEvent::Begin {
            commit: Position(commit),
            committed_at: UNIX_EPOCH,
        })
    }

    fn row(id: i64) -> Step {
        let columns = [ColumnSpec {
            name: "id".to_string(),
            kind: ValueKind::Int64,
            source_type: None,
        }];
        let mut builder = ChangeBatchBuilder::new(&columns, &[0]);
        builder.push(Op::Upsert, &[ValueRef::Int(id)]);
        Step::Event(SourceEvent::Changes(builder.finish(&table())))
    }

    fn truncate() -> Step {
        Step::Event(SourceEvent::Truncate { table: table() })
    }

    fn commit(end: u64) -> Step {
        Step::Event(SourceEvent::Commit {
            end: Position(end),
            committed_at: UNIX_EPOCH,
        })
    }

    fn progress(position: u64) -> Step {
        Step::Event(SourceEvent::Progress {
            position: Position(position),
        })
    }

    fn wait(ms: u64) -> Step {
        Step::Wait(Duration::from_millis(ms))
    }

    /// A transaction of one row; `commit` is below `end`, as the source
    /// contract requires.
    fn txn(commit_at: u64, id: i64, end: u64) -> [Step; 3] {
        [begin(commit_at), row(id), commit(end)]
    }

    type Outcome = (
        Result<Position, EngineError<FakeError, FakeError>>,
        Vec<(u64, Call)>,
    );

    /// Streams `script` with the default timings until `stop_ms` has passed.
    async fn run(script: Vec<Step>, resume: u64, stop_ms: u64, fail: Option<Fail>) -> Outcome {
        let recorder = Recorder::new();
        let mut source = FakeSource {
            identity: StreamIdentity {
                names: vec![("table", "public.orders".to_string())],
                timeline: 1,
                confirmed: Position(resume),
                head: Position(resume),
            },
            shape: TableShape {
                table: TableName::parse("public.orders").unwrap(),
                columns: vec![ColumnSpec {
                    name: "id".to_string(),
                    kind: ValueKind::Int64,
                    source_type: None,
                }],
                key: vec![0],
            },
            script: script.into(),
            until: None,
            recorder: recorder.clone(),
        };
        let mut dest = FakeDest {
            recorder: recorder.clone(),
            last: Some(Position(resume)),
            fail,
        };
        let stop = tokio::time::sleep(Duration::from_millis(stop_ms));
        let result = stream(
            &mut source,
            &mut dest,
            Position(resume),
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
                (0, Changes(3)),
                (0, Commit(0x280)),
                (0, Changes(4)),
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
                (0, Changes(1)),
                (0, Commit(0x110)),
                (50, Changes(2)),
                (50, Commit(0x120)),
                (100, Flush(true, Some(0x120))),
                (100, Confirm(0x120)),
                (250, Changes(3)),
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
                (0, Changes(1)),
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
                (0, Changes(1)),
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
                (0, Changes(1)),
                (0, Commit(0x110)),
                (100, Flush(true, Some(0x110))),
                (100, Confirm(0x110)),
                (5_000, Changes(2)),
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
                (0, Changes(1)),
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
                (0, Changes(1)),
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
        assert_eq!(calls, [(0, Changes(1)), (0, Commit(0x110))]);

        // A write fails.
        let (result, calls) =
            run(txn(0x100, 1, 0x110).into(), 0x10, 1000, Some(Fail::Commit)).await;
        assert!(
            matches!(result, Err(EngineError::Destination(FakeError))),
            "{result:?}"
        );
        assert_eq!(calls, [(0, Changes(1))]);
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
                (0, Changes(1)),
                (0, Commit(0x110)),
                (50, Changes(2)),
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
                (0, Changes(1)),
                (0, Commit(0x110)),
                (100, Flush(true, Some(0x110))),
                (100, Confirm(0x110)),
                (200, Changes(2)),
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
                (0, Changes(1)),
                (0, Commit(0x110)),
                (100, Flush(true, Some(0x110))),
                (100, Confirm(0x110)),
                (300, Changes(2)),
                (300, Commit(0x210)),
                (400, Flush(false, Some(0x210))),
                (600, Changes(3)),
                (600, Commit(0x310)),
                (700, Flush(false, Some(0x310))),
                (1100, Flush(true, Some(0x310))),
                (1100, Confirm(0x310)),
                (3000, Flush(true, Some(0x310))),
                (3000, Confirm(0x310)),
            ]
        );
    }
}
