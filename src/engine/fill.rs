//! The fill: copies the rows a table already holds, before its changes stream.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use tokio::time::Instant;

use super::{EngineError, Timings, log_warnings, with_status};
use crate::config::TableName;
use crate::dest::Destination;
use crate::fill::{FillStage, RowKey};
use crate::position::Position;
use crate::source::Source;

/// Copies the source's rows into `dest`, resuming after `after`, until a read
/// returns none (then records and returns the fill end) or `stop` resolves
/// (then flushes and returns `None`). `rows_copied` is what earlier runs
/// copied. Confirms nothing.
pub async fn fill<S: Source, D: Destination>(
    source: &mut S,
    dest: &mut D,
    mut after: Option<RowKey>,
    rows_copied: u64,
    timings: Timings,
    mut stop: Pin<&mut impl Future<Output = ()>>,
) -> Result<Option<Position>, EngineError<S::Error, D::Error>> {
    let started = Instant::now();
    let estimate = source.estimated_rows();
    let report = tokio::select! {
        biased;
        () = &mut stop => return stopped(dest, rows_copied).await,
        report = source.begin_fill(rows_copied) => report.map_err(EngineError::Source)?,
    };
    eprintln!("info: {}", start_line(&source.shape().table, estimate));
    if !report.status.is_empty() {
        eprintln!("info: {}", report.status);
    }
    log_warnings(&report);

    // The rows this run copied.
    let mut copied = 0;
    let mut flushed_at = started;
    let mut reported_at = started;
    loop {
        let batch = tokio::select! {
            biased;
            () = &mut stop => return stopped(dest, rows_copied + copied).await,
            batch = source.read_rows(after.as_ref()) => batch.map_err(EngineError::Source)?,
        };
        let Some(batch) = batch else { break };
        // A batch without rows says the same.
        let Some(key) = RowKey::last_of(&batch) else {
            break;
        };
        dest.fill_rows(&batch, &key)
            .await
            .map_err(EngineError::Destination)?;
        copied += batch.num_rows() as u64;
        after = Some(key);
        if flushed_at.elapsed() >= timings.fill_flush_every {
            dest.flush(false).await.map_err(EngineError::Destination)?;
            flushed_at = Instant::now();
        }
        if reported_at.elapsed() >= timings.report_every {
            let rows_copied = rows_copied + copied;
            let report = source
                .check_fill(FillStage::Copying { rows_copied })
                .await
                .map_err(EngineError::Source)?;
            eprintln!(
                "info: {}",
                progress_line(
                    rows_copied,
                    estimate,
                    copied,
                    started.elapsed(),
                    &report.status
                )
            );
            log_warnings(&report);
            reported_at = Instant::now();
        }
    }
    dest.flush(false).await.map_err(EngineError::Destination)?;
    let end = source.fill_end().await.map_err(EngineError::Source)?;
    dest.fill_end(end).await.map_err(EngineError::Destination)?;
    // What this run copied, since the time is this run's too.
    eprintln!(
        "info: copied {copied} rows in {:.1} s; the fill ended at {end}",
        started.elapsed().as_secs_f64()
    );
    Ok(Some(end))
}

/// A stop: keeps the rows copied so far, `rows` in all.
async fn stopped<S, D: Destination>(
    dest: &mut D,
    rows: u64,
) -> Result<Option<Position>, EngineError<S, D::Error>> {
    dest.flush(false).await.map_err(EngineError::Destination)?;
    eprintln!("info: stopped during the fill after {rows} rows; the next start resumes it");
    Ok(None)
}

fn start_line(table: &TableName, estimate: Option<u64>) -> String {
    match estimate {
        Some(estimate) => format!("copying the rows of {table} first: about {estimate} rows"),
        None => format!(
            "copying the rows of {table} first: its row count is unknown until it is analyzed"
        ),
    }
}

/// How far the fill has come: `rows` in all, of which this run copied
/// `copied` in `elapsed`.
fn progress_line(
    rows: u64,
    estimate: Option<u64>,
    copied: u64,
    elapsed: Duration,
    status: &str,
) -> String {
    let of = estimate.map_or(String::new(), |estimate| format!(" of about {estimate}"));
    let rate = copied as f64 / elapsed.as_secs_f64();
    with_status(
        format!("copied {rows}{of} rows, {rate:.0} rows a second"),
        status,
    )
}

#[cfg(test)]
mod tests {
    use super::super::fake::*;
    use super::*;
    use crate::fill::FillReport;
    use Call::*;

    type Outcome = (
        Result<Option<Position>, EngineError<FakeError, FakeError>>,
        Vec<(u64, Call)>,
    );

    fn rows(ids: &[i64]) -> ReadStep {
        ReadStep::Rows(ids.to_vec())
    }

    fn pause(ms: u64) -> ReadStep {
        ReadStep::Wait(Duration::from_millis(ms))
    }

    /// Fills from `reads` with the default timings, after `after`, an id and
    /// the rows copied up to it, until `stop_ms` has passed. The fill end is
    /// 0/500.
    async fn run(
        reads: Vec<ReadStep>,
        after: Option<(i64, u64)>,
        checks: Vec<Result<FillReport, FakeError>>,
        stop_ms: u64,
    ) -> Outcome {
        let recorder = Recorder::new();
        let mut source = FakeSource::new(&recorder, 0x10);
        source.reads = reads.into();
        source.checks = checks.into();
        source.fill_end = Position(0x500);
        let mut dest = FakeDest {
            recorder: recorder.clone(),
            last: None,
            fail: None,
        };
        let stop = tokio::time::sleep(Duration::from_millis(stop_ms));
        tokio::pin!(stop);
        let result = fill(
            &mut source,
            &mut dest,
            after.map(|(id, _)| key(id)),
            after.map_or(0, |(_, rows)| rows),
            Timings::default(),
            stop,
        )
        .await;
        (result, recorder.calls())
    }

    fn end(result: Result<Option<Position>, EngineError<FakeError, FakeError>>) -> Option<u64> {
        match result {
            Ok(end) => end.map(|end| end.0),
            Err(error) => panic!("the fill failed: {error:?}"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_fill_copies_every_batch_then_records_the_fill_end() {
        let (result, calls) = run(vec![rows(&[1, 2]), rows(&[3])], None, vec![], 60_000).await;
        assert_eq!(end(result), Some(0x500));
        assert_eq!(
            calls,
            [
                (0, BeginFill(0)),
                (0, Read(None)),
                (0, FillRows(2)),
                (0, Read(Some(2))),
                (0, FillRows(3)),
                (0, Read(Some(3))),
                (0, Flush(false, None)),
                (0, FillEnd(0x500)),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_fill_resumes_after_the_key_it_is_given() {
        let (result, calls) = run(vec![rows(&[8])], Some((7, 5)), vec![], 60_000).await;
        assert_eq!(end(result), Some(0x500));
        assert_eq!(
            calls,
            [
                (0, BeginFill(5)),
                (0, Read(Some(7))),
                (0, FillRows(8)),
                (0, Read(Some(8))),
                (0, Flush(false, None)),
                (0, FillEnd(0x500)),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_empty_table_ends_the_fill_at_once() {
        let (result, calls) = run(vec![], None, vec![], 60_000).await;
        assert_eq!(end(result), Some(0x500));
        assert_eq!(
            calls,
            [
                (0, BeginFill(0)),
                (0, Read(None)),
                (0, Flush(false, None)),
                (0, FillEnd(0x500)),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_fill_flushes_about_once_a_second() {
        let reads = vec![
            rows(&[1]),
            pause(400),
            rows(&[2]),
            pause(400),
            rows(&[3]),
            pause(400),
            rows(&[4]),
        ];
        let (result, calls) = run(reads, None, vec![], 60_000).await;
        assert_eq!(end(result), Some(0x500));
        assert_eq!(
            calls,
            [
                (0, BeginFill(0)),
                (0, Read(None)),
                (0, FillRows(1)),
                (0, Read(Some(1))),
                (400, FillRows(2)),
                (400, Read(Some(2))),
                (800, FillRows(3)),
                (800, Read(Some(3))),
                (1200, FillRows(4)),
                (1200, Flush(false, None)),
                (1200, Read(Some(4))),
                (1200, Flush(false, None)),
                (1200, FillEnd(0x500)),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_during_the_fill_flushes_and_ends_without_a_fill_end() {
        let reads = vec![rows(&[1]), pause(5000), rows(&[2])];
        let (result, calls) = run(reads, None, vec![], 300).await;
        assert_eq!(end(result), None);
        assert_eq!(
            calls,
            [
                (0, BeginFill(0)),
                (0, Read(None)),
                (0, FillRows(1)),
                (0, Read(Some(1))),
                (300, Flush(false, None)),
            ]
        );
    }

    /// A server that stops answering must not keep the run from stopping.
    #[tokio::test(start_paused = true)]
    async fn a_stop_while_the_fill_begins_ends_it() {
        let recorder = Recorder::new();
        let mut source = FakeSource::new(&recorder, 0x10);
        source.begin_takes = Duration::from_secs(3600);
        let mut dest = FakeDest {
            recorder: recorder.clone(),
            last: None,
            fail: None,
        };
        let stop = tokio::time::sleep(Duration::from_millis(300));
        tokio::pin!(stop);
        let timings = Timings::default();
        let result = fill(&mut source, &mut dest, None, 0, timings, stop).await;
        assert_eq!(end(result), None);
        assert_eq!(
            recorder.calls(),
            [(0, BeginFill(0)), (300, Flush(false, None))]
        );
    }

    /// Seven reads, 4 s apart, from 0 to 24 s.
    fn slow_reads() -> Vec<ReadStep> {
        let mut reads = vec![rows(&[1])];
        for id in 2..=7 {
            reads.extend([pause(4000), rows(&[id])]);
        }
        reads
    }

    #[tokio::test(start_paused = true)]
    async fn the_fill_checks_the_source_every_report_interval() {
        // 10 rows were copied before this run.
        let (result, calls) = run(slow_reads(), Some((0, 10)), vec![], 60_000).await;
        assert_eq!(end(result), Some(0x500));
        assert_eq!(
            calls,
            [
                (0, BeginFill(10)),
                (0, Read(Some(0))),
                (0, FillRows(1)),
                (0, Read(Some(1))),
                (4000, FillRows(2)),
                (4000, Flush(false, None)),
                (4000, Read(Some(2))),
                (8000, FillRows(3)),
                (8000, Flush(false, None)),
                (8000, Read(Some(3))),
                (12_000, FillRows(4)),
                (12_000, Flush(false, None)),
                (12_000, Check(Some(14))),
                (12_000, Read(Some(4))),
                (16_000, FillRows(5)),
                (16_000, Flush(false, None)),
                (16_000, Read(Some(5))),
                (20_000, FillRows(6)),
                (20_000, Flush(false, None)),
                (20_000, Read(Some(6))),
                (24_000, FillRows(7)),
                (24_000, Flush(false, None)),
                (24_000, Check(Some(17))),
                (24_000, Read(Some(7))),
                (24_000, Flush(false, None)),
                (24_000, FillEnd(0x500)),
            ]
        );

        // A check that fails stops the fill.
        let (result, calls) = run(slow_reads(), None, vec![Err(FakeError)], 60_000).await;
        assert!(
            matches!(result, Err(EngineError::Source(FakeError))),
            "{result:?}"
        );
        assert_eq!(calls.last(), Some(&(12_000, Check(Some(4)))));
        assert!(
            !calls.iter().any(|(_, call)| matches!(call, FillEnd(_))),
            "{calls:?}"
        );
    }

    #[test]
    fn every_line_reads_as_specified() {
        let table = TableName::parse("public.orders").unwrap();
        assert_eq!(
            start_line(&table, Some(2000)),
            "copying the rows of public.orders first: about 2000 rows"
        );
        assert_eq!(
            start_line(&table, None),
            "copying the rows of public.orders first: its row count is unknown until it is analyzed"
        );
        let room = "the slot holds 12 MB of WAL and can hold 52 MB more";
        // 500 of the 1500 rows are from before this run: they do not count
        // toward its rate
        assert_eq!(
            progress_line(1500, Some(2000), 1000, Duration::from_millis(12_500), room),
            "copied 1500 of about 2000 rows, 80 rows a second; the slot holds 12 MB of WAL and can hold 52 MB more"
        );
        assert_eq!(
            progress_line(1500, None, 1500, Duration::from_secs(10), ""),
            "copied 1500 rows, 150 rows a second"
        );
    }
}
