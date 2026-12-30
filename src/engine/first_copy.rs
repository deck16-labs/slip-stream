//! The first copy, before a pipeline's changes go to the destination: the source's tables are
//! read into the mirrors, the changes made meanwhile are applied to them, and then the copies
//! are written from the mirrors. Each step goes on where the state says that a run left it.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use super::catch_up::catch_up;
use super::read::read;
use super::rows::{Mirrored, mirrored};
use super::write::write;
use super::{EngineError, Timings, log_warnings, with_status};
use crate::config::TableName;
use crate::dest::Destination;
use crate::fill::{FillReport, FillStage, RowKey};
use crate::source::Source;
use crate::state::{FirstCopy, Progress, State, StateError};

/// Takes the first copy from wherever the state is to `Written`. `flush` is the last number
/// a flush had, in the state or at the destination: a run may have died before the state had
/// the destination's last one. False when `stop` came first. The state then has what was read
/// or applied, and the destination what was written.
///
/// It starts the source's stream for the second step, and stops it again. When `stop` comes in
/// that step, the last confirmation may not have gone out yet: `Source::shutdown` sends it.
///
/// However it ends, no save runs when this returns. So it must be awaited to its end.
pub async fn first_copy<S: Source, D: Destination>(
    source: &mut S,
    dest: &mut D,
    state: &mut State,
    flush: u64,
    timings: Timings,
    stop: Pin<&mut impl Future<Output = ()>>,
) -> Result<bool, EngineError<S::Error, D::Error>> {
    let copied = every_step(source, dest, state, flush, timings, stop).await;
    // After an error a save may run still. That error is the one to tell, whatever comes
    // of the save.
    let _ = state.save_done().await;
    if let Ok(false) = copied {
        eprintln!("info: stopped during the first copy; the next start resumes it");
    }
    copied
}

/// The steps that are left. After an error a save may run still.
async fn every_step<S: Source, D: Destination>(
    source: &mut S,
    dest: &mut D,
    state: &mut State,
    flush: u64,
    timings: Timings,
    mut stop: Pin<&mut impl Future<Output = ()>>,
) -> Result<bool, EngineError<S::Error, D::Error>> {
    let tables = mirrored(source.plan(), state.saved());
    loop {
        let stop = stop.as_mut();
        let is_over = match state.saved().first_copy {
            FirstCopy::Read => read(source, dest, state, &tables, timings, stop).await?,
            FirstCopy::CatchUp { end, .. } => {
                catch_up(source, dest, state, &tables, end, timings, stop).await?
            }
            FirstCopy::Write => write(source, dest, state, &tables, flush, timings, stop).await?,
            FirstCopy::Written { .. } => return Ok(true),
        };
        if !is_over {
            return Ok(false);
        }
    }
}

/// The key to go on after in `table`; `None` at its first row. `unreadable` is the error for
/// one that is no key of the table.
pub(super) fn resume_after(
    table: &Mirrored,
    progress: &Progress,
    unreadable: impl FnOnce() -> StateError,
) -> Result<Option<RowKey>, StateError> {
    let after = progress.after.as_ref();
    let key = after.map(|after| table.key(after).ok_or_else(unreadable));
    key.transpose()
}

/// What a progress line of the first two steps asks. The destination has nothing to do in
/// them, for hours at times, and a firewall could forget a session that is idle for so long.
/// So it is asked something too, and only an error counts.
pub(super) async fn ask_both<S: Source, D: Destination>(
    source: &mut S,
    dest: &mut D,
    stage: FillStage,
) -> Result<FillReport, EngineError<S::Error, D::Error>> {
    let report = source.check_fill(stage).await;
    let report = report.map_err(EngineError::Source)?;
    dest.look().await.map_err(EngineError::Destination)?;
    Ok(report)
}

/// Logs what `Source::begin_fill` gave.
pub(super) fn log_begun(report: &FillReport) {
    if !report.status.is_empty() {
        eprintln!("info: {}", report.status);
    }
    log_warnings(report);
}

/// How a log line names the `index`th of `count` tables.
pub(super) fn label(table: &TableName, index: usize, count: usize) -> String {
    format!("{table}, table {} of {count}", index + 1)
}

/// How far a step is with a table: `rows` in all, out of about `of`. This run did `this_run`
/// of them in `elapsed`.
pub(super) struct Pace<'a> {
    /// `read` or `wrote`.
    pub did: &'static str,
    pub label: &'a str,
    pub rows: u64,
    pub of: Option<u64>,
    pub this_run: u64,
    pub elapsed: Duration,
}

impl Pace<'_> {
    pub fn line(&self, status: &str) -> String {
        let Pace {
            did, label, rows, ..
        } = self;
        let of = self
            .of
            .map_or(String::new(), |of| format!(" of about {of}"));
        let rate = self.this_run as f64 / self.elapsed.as_secs_f64();
        with_status(
            format!("{did} {rows}{of} rows of {label}, {rate:.0} rows a second"),
            status,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::super::fake::*;
    use super::*;
    use crate::position::at;
    use Call::*;

    const READING: Call = BeginFill(FillStage::Reading { rows_read: 0 });

    fn writing(rows_written: u64) -> Call {
        BeginFill(FillStage::Writing {
            rows_written,
            of: 2,
        })
    }

    /// A source at 0x10 whose table has the rows 1 and 2, and that ends at 0x200. It
    /// streams a row to there.
    fn source() -> FakeSource {
        let mut source = FakeSource::new(&Recorder::new(), 0x10);
        source.reads = vec![[ReadStep::Rows(vec![1, 2])].into()];
        source.fill_end = at(0x200);
        source.script = txn(0x100, 7, 0x200).into();
        source
    }

    /// Runs until the first copy is over, and gives whether it is.
    async fn run(
        source: &mut FakeSource,
        state: &mut State,
        timings: Timings,
    ) -> Result<bool, EngineError<FakeError, FakeError>> {
        let mut dest = FakeDest::new(&source.recorder, None);
        let stop = std::pin::pin!(std::future::pending());
        let flush = state.saved().flush;
        first_copy(source, &mut dest, state, flush, timings, stop).await
    }

    #[tokio::test(start_paused = true)]
    async fn each_step_begins_where_the_one_before_it_ended() {
        let mut source = source();
        let mut state = state_at(&source, 0x10, None).await;
        let before = source.recorder.files().len();
        let copied = run(&mut source, &mut state, Timings::default()).await;
        assert!(copied.unwrap());
        let steps = [
            &[
                READING,
                Read(0, None),
                Read(0, Some(2)),
                SaveTableRead(2),
                SaveReadEnd(0x200),
            ][..],
            &[Start(0x10), Save(0x200), Confirm(0x200), SaveCaughtUp, Stop],
            &[
                writing(0),
                FillRows(0, 7),
                FillFlush(1),
                SaveFill(1),
                FillEnd(2, 0x200),
                SaveFillEnd(2, 0x200),
            ],
        ];
        assert_eq!(source.recorder.made(), steps.concat());
        let (at, end) = (at(0x200), at(0x200));
        assert_eq!(state.saved().first_copy, FirstCopy::Written { at, end });

        // A run that finds the file as one of these saves left it goes on in that step.
        let files = source.recorder.files()[before..].to_vec();
        let first_calls = [
            // the table's rows, and the end of the reads
            Some(BeginFill(FillStage::Reading { rows_read: 2 })),
            Some(Start(0x10)),
            // where the mirrors are current, which no stream has to tell again
            Some(SaveCaughtUp),
            // the end of that step, the copy's rows, and the end of all
            Some(writing(0)),
            Some(writing(3)),
            None,
        ];
        assert_eq!(files.len(), first_calls.len());
        for (file, first_call) in files.into_iter().zip(first_calls) {
            let mut source = self::source();
            source.reads.clear();
            let mut state = state_from(&source.recorder, file, None);
            let copied = run(&mut source, &mut state, Timings::default()).await;
            assert!(copied.unwrap());
            assert_eq!(source.recorder.made().first().copied(), first_call);
        }
    }

    /// As in the stream. The step's own error is the one to tell, whatever comes of the save.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_error_waits_for_the_running_save() {
        for save_fails in [false, true] {
            let mut source = source();
            source.waits_for_saves = false;
            source.fill_end = at(0x900);
            // It fails while the save runs.
            source.checks = vec![Err(FAILURE)].into();
            let (mut state, gate) = held_state_at(&source, 0x10).await;
            state.read_ended(at(0x900)).await.unwrap();
            let recorder = source.recorder.clone();
            recorder.clear();
            let timings = Timings {
                report_every: Duration::from_millis(500),
                ..Timings::default()
            };
            let ran = run(&mut source, &mut state, timings);
            let test = async {
                recorder.comes(Check(FillStage::MirrorsCatchUp)).await;
                tokio::time::sleep(Duration::from_millis(50)).await;
                match save_fails {
                    true => gate.fail(),
                    false => gate.open(),
                }
            };
            let both = async { tokio::join!(ran, test) };
            let both = tokio::time::timeout(2 * LIMIT, both).await;
            let (result, ()) = both.expect("the first copy does not end");
            assert!(
                matches!(result, Err(EngineError::Source(FAILURE))),
                "{result:?}"
            );
            assert!(!state.is_saving());
            let mut expected = vec![
                Start(0x10),
                BeginSave(0x200),
                Check(FillStage::MirrorsCatchUp),
            ];
            expected.extend((!save_fails).then_some(Save(0x200)));
            assert_eq!(recorder.made(), expected);
        }
    }
}
