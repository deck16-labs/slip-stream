//! The fill: copies the rows the plan's tables already hold, one table after
//! another, before their changes stream.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use tokio::time::Instant;

use super::{EngineError, Models, Timings, log_warnings, with_status};
use crate::config::TableName;
use crate::dest::Destination;
use crate::fill::{FillRows, FillStage, RowKey};
use crate::position::Position;
use crate::source::Source;

/// Where a fill starts, as `Opened::Filling` says it: by default at the first
/// row of the first table.
#[derive(Debug, Clone, Default)]
pub struct FillStart {
    pub done: usize,
    pub after: Option<RowKey>,
    pub rows_read: u64,
    pub table_rows: u64,
}

/// Runs the models over the rows of the source's tables, from `start` on, and
/// writes theirs to `dest`. Each table is read until a read returns none. Then
/// records and returns the fill end; or, once `stop` resolves, flushes and
/// returns `None`. Confirms nothing. A row that a model cannot compute stops it.
pub async fn fill<S: Source, D: Destination>(
    source: &mut S,
    dest: &mut D,
    start: FillStart,
    timings: Timings,
    mut stop: Pin<&mut impl Future<Output = ()>>,
) -> Result<Option<Position>, EngineError<S::Error, D::Error>> {
    let started = Instant::now();
    let FillStart {
        done,
        mut after,
        mut rows_read,
        mut table_rows,
    } = start;
    // What earlier runs read.
    let earlier = rows_read;
    let report = tokio::select! {
        biased;
        () = &mut stop => return stopped(dest, rows_read).await,
        report = source.begin_fill(rows_read) => report.map_err(EngineError::Source)?,
    };
    let plan = source.plan().clone();
    let models = Models::new(plan.clone());
    let tables: Vec<(String, Option<u64>)> = plan
        .tables
        .iter()
        .enumerate()
        .map(|(table, shape)| {
            let label = label(&shape.table, table, plan.tables.len());
            (label, source.estimated_rows(table))
        })
        .collect();
    let announce = |table: usize| {
        if let Some((label, estimate)) = tables.get(table) {
            eprintln!("info: {}", start_line(label, *estimate));
        }
    };
    announce(done);
    if !report.status.is_empty() {
        eprintln!("info: {}", report.status);
    }
    log_warnings(&report);

    let mut flushed_at = started;
    let mut reported_at = started;
    for (table, (label, estimate)) in tables.iter().enumerate().skip(done) {
        // The rate is this run's.
        let (table_started, table_earlier) = (Instant::now(), table_rows);
        loop {
            let batch = tokio::select! {
                biased;
                () = &mut stop => return stopped(dest, rows_read).await,
                batch = source.read_rows(table, after.as_ref()) => {
                    batch.map_err(EngineError::Source)?
                }
            };
            let Some(batch) = batch else { break };
            // A batch without rows says the same.
            let Some(key) = RowKey::last_of(&batch) else {
                break;
            };
            let writes = models.fill(table, &batch).map_err(EngineError::Model)?;
            rows_read += batch.num_rows() as u64;
            table_rows += batch.num_rows() as u64;
            let rows = FillRows {
                table,
                after: &key,
                rows_read,
                table_rows,
                writes: &writes,
            };
            dest.fill_rows(&rows)
                .await
                .map_err(EngineError::Destination)?;
            after = Some(key);
            if flushed_at.elapsed() >= timings.fill_flush_every {
                dest.flush(false).await.map_err(EngineError::Destination)?;
                flushed_at = Instant::now();
            }
            if reported_at.elapsed() >= timings.report_every {
                let report = source
                    .check_fill(FillStage::Copying { rows_read })
                    .await
                    .map_err(EngineError::Source)?;
                eprintln!(
                    "info: {}",
                    progress_line(
                        label,
                        table_rows,
                        *estimate,
                        table_rows - table_earlier,
                        table_started.elapsed(),
                        &report.status
                    )
                );
                log_warnings(&report);
                reported_at = Instant::now();
            }
        }
        dest.table_filled(table)
            .await
            .map_err(EngineError::Destination)?;
        flushed_at = Instant::now();
        after = None;
        table_rows = 0;
        announce(table + 1);
    }
    let end = source.fill_end().await.map_err(EngineError::Source)?;
    dest.fill_end(end).await.map_err(EngineError::Destination)?;
    // What this run copied, since the time is this run's too.
    eprintln!(
        "info: copied {} rows in {:.1} s; the fill ended at {end}",
        rows_read - earlier,
        started.elapsed().as_secs_f64()
    );
    Ok(Some(end))
}

/// A stop: keeps the rows read so far, `rows` in all.
async fn stopped<S, D: Destination>(
    dest: &mut D,
    rows: u64,
) -> Result<Option<Position>, EngineError<S, D::Error>> {
    dest.flush(false).await.map_err(EngineError::Destination)?;
    eprintln!("info: stopped during the fill after {rows} rows; the next start resumes it");
    Ok(None)
}

/// How a log line names the `index`th of `count` tables.
fn label(table: &TableName, index: usize, count: usize) -> String {
    format!("{table}, table {} of {count}", index + 1)
}

fn start_line(label: &str, estimate: Option<u64>) -> String {
    match estimate {
        Some(estimate) => format!("copying the rows of {label}: about {estimate} rows"),
        None => {
            format!("copying the rows of {label}: its row count is unknown until it is analyzed")
        }
    }
}

/// How far a table's fill has come: `rows` in all, of which this run read
/// `read` in `elapsed`.
fn progress_line(
    label: &str,
    rows: u64,
    estimate: Option<u64>,
    read: u64,
    elapsed: Duration,
    status: &str,
) -> String {
    let of = estimate.map_or(String::new(), |estimate| format!(" of about {estimate}"));
    let rate = read as f64 / elapsed.as_secs_f64();
    with_status(
        format!("copied {rows}{of} rows of {label}, {rate:.0} rows a second"),
        status,
    )
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::super::fake::*;
    use super::*;
    use crate::fill::FillReport;
    use crate::model::Plan;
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

    /// Where an earlier run stopped: in the first table, after an id and the
    /// rows read up to it.
    fn stopped_after(id: i64, rows: u64) -> FillStart {
        FillStart {
            done: 0,
            after: Some(key(id)),
            rows_read: rows,
            table_rows: rows,
        }
    }

    /// Fills one table from `reads` with the default timings, until `stop_ms`
    /// has passed. The fill end is 0/500.
    async fn run(
        reads: Vec<ReadStep>,
        start: FillStart,
        checks: Vec<Result<FillReport, FakeError>>,
        stop_ms: u64,
    ) -> Outcome {
        let recorder = Recorder::new();
        let mut source = FakeSource::new(&recorder, 0x10);
        source.reads = vec![reads.into()];
        source.checks = checks.into();
        source.fill_end = Position(0x500);
        let mut dest = FakeDest::new(&recorder, None);
        let stop = tokio::time::sleep(Duration::from_millis(stop_ms));
        tokio::pin!(stop);
        let timings = Timings::default();
        let result = fill(&mut source, &mut dest, start, timings, stop).await;
        (result, recorder.calls())
    }

    /// Tables a and b, with two models on the first and one on the second.
    fn two_tables() -> Arc<Plan> {
        plan(
            &["a", "b"],
            &[
                ("a_all", "select id from a"),
                ("a_large", "select id from a where id > 100"),
                ("b_tenths", "select id, 10 / id as x from b"),
            ],
        )
    }

    /// Fills `plan`'s tables from their reads, and gives what each `fill_rows`
    /// brought too.
    async fn run_tables(
        plan: Arc<Plan>,
        reads: Vec<Vec<ReadStep>>,
        start: FillStart,
    ) -> (Outcome, Vec<Filled>) {
        let recorder = Recorder::new();
        let mut source = FakeSource::new(&recorder, 0x10);
        source.plan = plan;
        source.reads = reads.into_iter().map(Into::into).collect();
        source.fill_end = Position(0x500);
        let mut dest = FakeDest::new(&recorder, None);
        let stop = std::future::pending();
        tokio::pin!(stop);
        let timings = Timings::default();
        let result = fill(&mut source, &mut dest, start, timings, stop).await;
        ((result, recorder.calls()), dest.filled)
    }

    /// The calls without their times.
    fn made(calls: Vec<(u64, Call)>) -> Vec<Call> {
        calls.into_iter().map(|(_, call)| call).collect()
    }

    fn end(result: Result<Option<Position>, EngineError<FakeError, FakeError>>) -> Option<u64> {
        match result {
            Ok(end) => end.map(|end| end.0),
            Err(error) => panic!("the fill failed: {error:?}"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_fill_copies_every_batch_then_records_the_fill_end() {
        let (result, calls) = run(
            vec![rows(&[1, 2]), rows(&[3])],
            FillStart::default(),
            vec![],
            60_000,
        )
        .await;
        assert_eq!(end(result), Some(0x500));
        assert_eq!(
            calls,
            [
                (0, BeginFill(0)),
                (0, Read(0, None)),
                (0, FillRows(0, 2)),
                (0, Read(0, Some(2))),
                (0, FillRows(0, 3)),
                (0, Read(0, Some(3))),
                (0, TableFilled(0)),
                (0, FillEnd(0x500)),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_fill_resumes_after_the_key_it_is_given() {
        let (result, calls) = run(vec![rows(&[8])], stopped_after(7, 5), vec![], 60_000).await;
        assert_eq!(end(result), Some(0x500));
        assert_eq!(
            calls,
            [
                (0, BeginFill(5)),
                (0, Read(0, Some(7))),
                (0, FillRows(0, 8)),
                (0, Read(0, Some(8))),
                (0, TableFilled(0)),
                (0, FillEnd(0x500)),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_empty_table_ends_the_fill_at_once() {
        let (result, calls) = run(vec![], FillStart::default(), vec![], 60_000).await;
        assert_eq!(end(result), Some(0x500));
        assert_eq!(
            calls,
            [
                (0, BeginFill(0)),
                (0, Read(0, None)),
                (0, TableFilled(0)),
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
        let (result, calls) = run(reads, FillStart::default(), vec![], 60_000).await;
        assert_eq!(end(result), Some(0x500));
        assert_eq!(
            calls,
            [
                (0, BeginFill(0)),
                (0, Read(0, None)),
                (0, FillRows(0, 1)),
                (0, Read(0, Some(1))),
                (400, FillRows(0, 2)),
                (400, Read(0, Some(2))),
                (800, FillRows(0, 3)),
                (800, Read(0, Some(3))),
                (1200, FillRows(0, 4)),
                (1200, Flush(false, None)),
                (1200, Read(0, Some(4))),
                (1200, TableFilled(0)),
                (1200, FillEnd(0x500)),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_during_the_fill_flushes_and_ends_without_a_fill_end() {
        let reads = vec![rows(&[1]), pause(5000), rows(&[2])];
        let (result, calls) = run(reads, FillStart::default(), vec![], 300).await;
        assert_eq!(end(result), None);
        assert_eq!(
            calls,
            [
                (0, BeginFill(0)),
                (0, Read(0, None)),
                (0, FillRows(0, 1)),
                (0, Read(0, Some(1))),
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
        let mut dest = FakeDest::new(&recorder, None);
        let stop = tokio::time::sleep(Duration::from_millis(300));
        tokio::pin!(stop);
        let timings = Timings::default();
        let result = fill(&mut source, &mut dest, FillStart::default(), timings, stop).await;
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
        // 10 rows were read before this run.
        let (result, calls) = run(slow_reads(), stopped_after(0, 10), vec![], 60_000).await;
        assert_eq!(end(result), Some(0x500));
        assert_eq!(
            calls,
            [
                (0, BeginFill(10)),
                (0, Read(0, Some(0))),
                (0, FillRows(0, 1)),
                (0, Read(0, Some(1))),
                (4000, FillRows(0, 2)),
                (4000, Flush(false, None)),
                (4000, Read(0, Some(2))),
                (8000, FillRows(0, 3)),
                (8000, Flush(false, None)),
                (8000, Read(0, Some(3))),
                (12_000, FillRows(0, 4)),
                (12_000, Flush(false, None)),
                (12_000, Check(Some(14))),
                (12_000, Read(0, Some(4))),
                (16_000, FillRows(0, 5)),
                (16_000, Flush(false, None)),
                (16_000, Read(0, Some(5))),
                (20_000, FillRows(0, 6)),
                (20_000, Flush(false, None)),
                (20_000, Read(0, Some(6))),
                (24_000, FillRows(0, 7)),
                (24_000, Flush(false, None)),
                (24_000, Check(Some(17))),
                (24_000, Read(0, Some(7))),
                (24_000, TableFilled(0)),
                (24_000, FillEnd(0x500)),
            ]
        );

        // A check that fails stops the fill.
        let (result, calls) = run(
            slow_reads(),
            FillStart::default(),
            vec![Err(FakeError)],
            60_000,
        )
        .await;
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

    #[tokio::test(start_paused = true)]
    async fn tables_fill_in_order_and_each_is_read_once() {
        let reads = vec![vec![rows(&[1, 2])], vec![rows(&[5]), rows(&[10])]];
        let ((result, calls), filled) = run_tables(two_tables(), reads, FillStart::default()).await;
        assert_eq!(end(result), Some(0x500));
        assert_eq!(
            made(calls),
            [
                BeginFill(0),
                Read(0, None),
                FillRows(0, 2),
                Read(0, Some(2)),
                TableFilled(0),
                Read(1, None),
                FillRows(1, 5),
                Read(1, Some(5)),
                FillRows(1, 10),
                Read(1, Some(10)),
                TableFilled(1),
                FillEnd(0x500),
            ]
        );
        let counts: Vec<(u64, u64)> = filled.iter().map(|f| (f.rows_read, f.table_rows)).collect();
        assert_eq!(counts, [(2, 2), (3, 1), (4, 2)]);
    }

    #[tokio::test(start_paused = true)]
    async fn each_model_gets_its_rows_of_a_read() {
        let reads = vec![vec![rows(&[1, 101])], vec![rows(&[5])]];
        let (_, filled) = run_tables(two_tables(), reads, FillStart::default()).await;
        assert_eq!(
            filled,
            [
                Filled {
                    rows_read: 2,
                    table_rows: 2,
                    writes: vec![(0, vec![1, 101]), (1, vec![101])],
                },
                Filled {
                    rows_read: 3,
                    table_rows: 1,
                    writes: vec![(2, vec![5])],
                },
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_finished_table_is_not_read_again() {
        let reads = || vec![vec![rows(&[1])], vec![rows(&[7])]];
        let start = FillStart {
            done: 1,
            after: Some(key(5)),
            rows_read: 12,
            table_rows: 2,
        };
        let ((result, calls), filled) = run_tables(two_tables(), reads(), start).await;
        assert_eq!(end(result), Some(0x500));
        assert_eq!(
            made(calls),
            [
                BeginFill(12),
                Read(1, Some(5)),
                FillRows(1, 7),
                Read(1, Some(7)),
                TableFilled(1),
                FillEnd(0x500),
            ]
        );
        assert_eq!((filled[0].rows_read, filled[0].table_rows), (13, 3));

        // Stopped between the last table and the fill's end.
        let start = FillStart {
            done: 2,
            after: None,
            rows_read: 13,
            table_rows: 0,
        };
        let ((result, calls), _) = run_tables(two_tables(), reads(), start).await;
        assert_eq!(end(result), Some(0x500));
        assert_eq!(made(calls), [BeginFill(13), FillEnd(0x500)]);
    }

    #[tokio::test(start_paused = true)]
    async fn the_table_after_a_resumed_one_starts_at_its_first_row() {
        let reads = vec![vec![rows(&[8])], vec![rows(&[1])]];
        let ((result, calls), filled) = run_tables(two_tables(), reads, stopped_after(7, 5)).await;
        assert_eq!(end(result), Some(0x500));
        assert_eq!(
            made(calls),
            [
                BeginFill(5),
                Read(0, Some(7)),
                FillRows(0, 8),
                Read(0, Some(8)),
                TableFilled(0),
                Read(1, None),
                FillRows(1, 1),
                Read(1, Some(1)),
                TableFilled(1),
                FillEnd(0x500),
            ]
        );
        let counts: Vec<(u64, u64)> = filled.iter().map(|f| (f.rows_read, f.table_rows)).collect();
        assert_eq!(counts, [(6, 6), (7, 1)]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_read_no_model_keeps_still_moves_the_fill() {
        let plan = plan(&["a"], &[("a_large", "select id from a where id > 100")]);
        let reads = vec![vec![rows(&[1, 2]), rows(&[3])]];
        let ((result, calls), filled) = run_tables(plan, reads, FillStart::default()).await;
        assert_eq!(end(result), Some(0x500));
        assert_eq!(
            made(calls),
            [
                BeginFill(0),
                Read(0, None),
                FillRows(0, 2),
                Read(0, Some(2)),
                FillRows(0, 3),
                Read(0, Some(3)),
                TableFilled(0),
                FillEnd(0x500),
            ]
        );
        let empty = |rows| Filled {
            rows_read: rows,
            table_rows: rows,
            writes: vec![],
        };
        assert_eq!(filled, [empty(2), empty(3)]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_row_the_fill_cannot_compute_stops_it() {
        let reads = vec![vec![rows(&[1])], vec![rows(&[5]), rows(&[6, 0])]];
        let ((result, calls), _) = run_tables(two_tables(), reads, FillStart::default()).await;
        let Err(EngineError::Model(error)) = result else {
            panic!("{result:?}");
        };
        assert_eq!(
            error.to_string(),
            "model b_tenths cannot compute `x` for a row of public.b: division by zero, while copying the table. A restart meets the same row again. Make the model guard against it, for example with a / nullif(b, 0), or fix the row on the source. Then start over."
        );
        assert_eq!(
            made(calls),
            [
                BeginFill(0),
                Read(0, None),
                FillRows(0, 1),
                Read(0, Some(1)),
                TableFilled(0),
                Read(1, None),
                FillRows(1, 5),
                Read(1, Some(5)),
            ]
        );
    }

    #[test]
    fn every_line_reads_as_specified() {
        let table = TableName::parse("public.orders").unwrap();
        let second = label(&table, 1, 3);
        assert_eq!(
            start_line(&second, Some(2000)),
            "copying the rows of public.orders, table 2 of 3: about 2000 rows"
        );
        assert_eq!(
            start_line(&label(&table, 0, 1), None),
            "copying the rows of public.orders, table 1 of 1: its row count is unknown until it is analyzed"
        );
        let room = "the slot holds 12 MB of WAL and can hold 52 MB more";
        // 500 of the 1500 rows are from before this run: they do not count
        // toward its rate
        assert_eq!(
            progress_line(
                &second,
                1500,
                Some(2000),
                1000,
                Duration::from_millis(12_500),
                room
            ),
            "copied 1500 of about 2000 rows of public.orders, table 2 of 3, 80 rows a second; the slot holds 12 MB of WAL and can hold 52 MB more"
        );
        assert_eq!(
            progress_line(&second, 1500, None, 1500, Duration::from_secs(10), ""),
            "copied 1500 rows of public.orders, table 2 of 3, 150 rows a second"
        );
    }
}
