//! The fill: copies the rows the plan's tables already hold, one table after
//! another, before their changes stream.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use tokio::time::Instant;

use super::{EngineError, Models, Timings, log_warnings, with_status};
use crate::config::TableName;
use crate::dest::Destination;
use crate::fill::{FillStage, RowKey};
use crate::model::Plan;
use crate::position::Position;
use crate::source::Source;
use crate::state::{State, StateError, TableFill};

/// How far one of the plan's tables is.
struct Table {
    /// Its index in `Saved::tables`, which are not always in the plan's order.
    saved: usize,
    fill: TableFill,
}

/// The fill's flushes. The destination makes the rows durable together with a number,
/// and only then the state saves the number with how far the table is, so the state never
/// has rows that the destination has not.
struct Flushes {
    /// The last number used.
    number: u64,
    /// When the last one was, or the fill began.
    at: Instant,
}

impl Flushes {
    /// Must be awaited to its end, as `State` says.
    async fn flush<S, D: Destination>(
        &mut self,
        dest: &mut D,
        state: &mut State,
        table: &Table,
    ) -> Result<(), EngineError<S, D::Error>> {
        self.number += 1;
        dest.fill_flush(self.number)
            .await
            .map_err(EngineError::Destination)?;
        state
            .filled(self.number, table.saved, table.fill.clone())
            .await
            .map_err(EngineError::State)?;
        self.at = Instant::now();
        Ok(())
    }
}

/// Runs the models over the rows of the source's tables, from where `state` says on, and
/// writes theirs to `dest`. Each table is read until a read returns none. Then records
/// and returns the fill end; or, once `stop` resolves, flushes what was read and returns
/// `None`. Confirms nothing. A row that a model cannot compute stops it.
///
/// `flush` is the last number that a flush of the fill had, in the state or the
/// destination: a run may have died before the state had the destination's last one.
pub async fn fill<S: Source, D: Destination>(
    source: &mut S,
    dest: &mut D,
    state: &mut State,
    flush: u64,
    timings: Timings,
    mut stop: Pin<&mut impl Future<Output = ()>>,
) -> Result<Option<Position>, EngineError<S::Error, D::Error>> {
    let started = Instant::now();
    let plan = source.plan().clone();
    let mut tables = tables(&plan, state);
    let done = tables.iter().take_while(|table| table.fill.done).count();
    let mut after = resume_after(&plan, &tables, done, state).map_err(EngineError::State)?;
    let mut rows_read: u64 = tables.iter().map(|table| table.fill.rows_read).sum();
    // What earlier runs read.
    let earlier = rows_read;
    let report = tokio::select! {
        biased;
        () = &mut stop => return stopped(rows_read),
        report = source.begin_fill(rows_read) => report.map_err(EngineError::Source)?,
    };
    let models = Models::new(plan.clone());
    let labels: Vec<(String, Option<u64>)> = plan
        .tables
        .iter()
        .enumerate()
        .map(|(table, shape)| {
            let label = label(&shape.table, table, plan.tables.len());
            (label, source.estimated_rows(table))
        })
        .collect();
    let announce = |table: usize| {
        if let Some((label, estimate)) = labels.get(table) {
            eprintln!("info: {}", start_line(label, *estimate));
        }
    };
    announce(done);
    if !report.status.is_empty() {
        eprintln!("info: {}", report.status);
    }
    log_warnings(&report);

    let mut flushes = Flushes {
        number: flush,
        at: started,
    };
    let mut reported_at = started;
    for (index, table) in tables.iter_mut().enumerate().skip(done) {
        let key = plan.tables[index].key_names();
        let (label, estimate) = &labels[index];
        // The rate is this run's.
        let (table_started, table_earlier) = (Instant::now(), table.fill.rows_read);
        // Whether anything was read since the last flush.
        let mut unflushed = false;
        loop {
            let batch = tokio::select! {
                biased;
                () = &mut stop => {
                    if unflushed {
                        flushes.flush(dest, state, table).await?;
                    }
                    return stopped(rows_read);
                }
                batch = source.read_rows(index, after.as_ref()) => {
                    batch.map_err(EngineError::Source)?
                }
            };
            let Some(batch) = batch else { break };
            // A batch without rows says the same.
            let Some(last) = RowKey::last_of(&batch) else {
                break;
            };
            let writes = models.fill(index, &batch).map_err(EngineError::Model)?;
            if !writes.is_empty() {
                dest.fill_rows(&writes)
                    .await
                    .map_err(EngineError::Destination)?;
            }
            // Also when no model keeps a row of them.
            rows_read += batch.num_rows() as u64;
            table.fill.rows_read += batch.num_rows() as u64;
            table.fill.after = Some(last.to_json(&key));
            after = Some(last);
            unflushed = true;
            if flushes.at.elapsed() >= timings.fill_flush_every {
                flushes.flush(dest, state, table).await?;
                unflushed = false;
            }
            if reported_at.elapsed() >= timings.report_every {
                let report = source
                    .check_fill(FillStage::Copying { rows_read })
                    .await
                    .map_err(EngineError::Source)?;
                let rows = table.fill.rows_read;
                eprintln!(
                    "info: {}",
                    progress_line(
                        label,
                        rows,
                        *estimate,
                        rows - table_earlier,
                        table_started.elapsed(),
                        &report.status
                    )
                );
                log_warnings(&report);
                reported_at = Instant::now();
            }
        }
        table.fill.done = true;
        flushes.flush(dest, state, table).await?;
        after = None;
        announce(index + 1);
    }
    let end = source.fill_end().await.map_err(EngineError::Source)?;
    let last = flushes.number + 1;
    dest.fill_end(last, end)
        .await
        .map_err(EngineError::Destination)?;
    state
        .fill_ended(last, end)
        .await
        .map_err(EngineError::State)?;
    // What this run copied, since the time is this run's too.
    eprintln!(
        "info: copied {} rows in {:.1} s; the fill ended at {}",
        rows_read - earlier,
        started.elapsed().as_secs_f64(),
        source.show(end)
    );
    Ok(Some(end))
}

/// How far each of the plan's tables is, in the plan's order. The state has them in the
/// order of their recorded names, in which `public."a b"` comes before `public.a`.
fn tables(plan: &Plan, state: &State) -> Vec<Table> {
    let saved = state.saved();
    let table = |name: String| {
        let mut tables = saved.tables.iter();
        let index = tables.position(|table| table.table == name);
        let index = index.expect("the state's tables were compared with the plan's");
        Table {
            saved: index,
            fill: saved.fill[index].clone(),
        }
    };
    let names = plan.tables.iter().map(|shape| shape.table.recorded());
    names.map(table).collect()
}

/// The key to go on after in the table at `index`; `None` at its first row, or when there
/// is no such table.
fn resume_after(
    plan: &Plan,
    tables: &[Table],
    index: usize,
    state: &State,
) -> Result<Option<RowKey>, StateError> {
    let Some(after) = tables
        .get(index)
        .and_then(|table| table.fill.after.as_ref())
    else {
        return Ok(None);
    };
    let key = RowKey::from_json(after, &plan.tables[index].key_names());
    key.map(Some).ok_or_else(|| state.fill_unreadable())
}

/// A stop: the state has everything that was read, `rows` in all.
fn stopped<E>(rows: u64) -> Result<Option<Position>, E> {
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

    use serde_json::json;

    use super::super::fake::*;
    use super::*;
    use crate::position::at;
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

    /// A table of which `rows_read` rows are copied, the last one with this id.
    fn part(rows_read: u64, id: i64) -> TableFill {
        TableFill {
            after: Some(json!({ "id": id })),
            rows_read,
            done: false,
        }
    }

    /// A table that is copied, all `rows_read` rows of it.
    fn done(rows_read: u64, id: i64) -> TableFill {
        TableFill {
            done: true,
            ..part(rows_read, id)
        }
    }

    /// The state of a pipeline whose fill has come this far, `fills` in the plan's order.
    /// Its flushes had the numbers 1, 2, and so on.
    async fn state_with(source: &FakeSource, fills: &[TableFill], fail: Option<Fail>) -> State {
        let mut state = state_at(source, 0x10, fail).await;
        let places: Vec<usize> = tables(&source.plan, &state)
            .iter()
            .map(|table| table.saved)
            .collect();
        for ((number, fill), place) in (1..).zip(fills).zip(places) {
            source.recorder.flushed(number);
            state.filled(number, place, fill.clone()).await.unwrap();
        }
        source.recorder.clear();
        state
    }

    /// What the state has of each table, in the plan's order.
    fn fills(source: &FakeSource, state: &State) -> Vec<TableFill> {
        let tables = tables(&source.plan, state);
        tables.into_iter().map(|table| table.fill).collect()
    }

    /// A source of one table with these reads. The fill ends at 0x500.
    fn source_of(reads: Vec<ReadStep>) -> FakeSource {
        let mut source = FakeSource::new(&Recorder::new(), 0x10);
        source.reads = vec![reads.into()];
        source.fill_end = at(0x500);
        source
    }

    /// Fills from where `state` is, with the default timings, until `stop_ms` has
    /// passed.
    async fn run(source: &mut FakeSource, state: &mut State, stop_ms: u64) -> Outcome {
        let mut dest = FakeDest::new(&source.recorder, None);
        run_into(source, &mut dest, state, stop_ms).await
    }

    async fn run_into(
        source: &mut FakeSource,
        dest: &mut FakeDest,
        state: &mut State,
        stop_ms: u64,
    ) -> Outcome {
        let recorder = source.recorder.clone();
        let stop = tokio::time::sleep(Duration::from_millis(stop_ms));
        tokio::pin!(stop);
        let (flush, timings) = (state.saved().flush, Timings::default());
        let result = fill(source, dest, state, flush, timings, stop).await;
        (result, recorder.calls())
    }

    /// A new pipeline's fill of one table with these reads.
    async fn run_new(reads: Vec<ReadStep>, stop_ms: u64) -> Outcome {
        let mut source = source_of(reads);
        let mut state = state_with(&source, &[], None).await;
        run(&mut source, &mut state, stop_ms).await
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

    /// Fills `plan`'s tables from their reads, going on after `fills`. Gives the calls,
    /// what each `fill_rows` brought, and what the state has of each table at the end.
    async fn run_tables(
        plan: Arc<Plan>,
        reads: Vec<Vec<ReadStep>>,
        before: &[TableFill],
    ) -> (Outcome, Vec<Vec<(usize, Vec<i64>)>>, Vec<TableFill>) {
        let mut source = source_of(vec![]);
        source.plan = plan;
        source.reads = reads.into_iter().map(Into::into).collect();
        let mut state = state_with(&source, before, None).await;
        let mut dest = FakeDest::new(&source.recorder, None);
        let outcome = run_into(&mut source, &mut dest, &mut state, 60_000).await;
        (outcome, dest.filled, fills(&source, &state))
    }

    /// These calls without their times.
    fn made(calls: Vec<(u64, Call)>) -> Vec<Call> {
        calls.into_iter().map(|(_, call)| call).collect()
    }

    fn end(result: Result<Option<Position>, EngineError<FakeError, FakeError>>) -> Option<u64> {
        match result {
            Ok(end) => end.map(number_of),
            Err(error) => panic!("the fill failed: {error:?}"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_fill_copies_every_batch_then_records_the_fill_end() {
        let mut source = source_of(vec![rows(&[1, 2]), rows(&[3])]);
        let mut state = state_with(&source, &[], None).await;
        let (result, calls) = run(&mut source, &mut state, 60_000).await;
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
                (0, FillFlush(1)),
                (0, SaveFill(1)),
                (0, FillEnd(2, 0x500)),
                (0, SaveFillEnd(2, 0x500)),
            ]
        );
        let saved = state.saved();
        assert_eq!((saved.flush, saved.fill_end), (2, Some(at(0x500))));
        assert_eq!(saved.fill, [done(3, 3)]);
        // Nothing is streamed yet.
        assert_eq!(saved.position, at(0x10));
    }

    #[tokio::test(start_paused = true)]
    async fn the_fill_resumes_after_the_states_key() {
        let mut source = source_of(vec![rows(&[8])]);
        let mut state = state_with(&source, &[part(5, 7)], None).await;
        let (result, calls) = run(&mut source, &mut state, 60_000).await;
        assert_eq!(end(result), Some(0x500));
        assert_eq!(
            calls,
            [
                (0, BeginFill(5)),
                (0, Read(0, Some(7))),
                (0, FillRows(0, 8)),
                (0, Read(0, Some(8))),
                (0, FillFlush(2)),
                (0, SaveFill(2)),
                (0, FillEnd(3, 0x500)),
                (0, SaveFillEnd(3, 0x500)),
            ]
        );
        assert_eq!(state.saved().fill, [done(6, 8)]);
    }

    #[tokio::test(start_paused = true)]
    async fn an_empty_table_is_a_flush_too() {
        let mut source = source_of(vec![]);
        let mut state = state_with(&source, &[], None).await;
        let (result, calls) = run(&mut source, &mut state, 60_000).await;
        assert_eq!(end(result), Some(0x500));
        assert_eq!(
            calls,
            [
                (0, BeginFill(0)),
                (0, Read(0, None)),
                (0, FillFlush(1)),
                (0, SaveFill(1)),
                (0, FillEnd(2, 0x500)),
                (0, SaveFillEnd(2, 0x500)),
            ]
        );
        let empty = TableFill {
            done: true,
            ..TableFill::default()
        };
        assert_eq!(state.saved().fill, [empty]);
    }

    /// A run died after a flush of the destination and before the state had it.
    #[tokio::test(start_paused = true)]
    async fn numbers_go_on_from_the_given_one_and_rows_from_the_states_key() {
        let mut source = source_of(vec![rows(&[8])]);
        let mut state = state_with(&source, &[part(5, 7)], None).await;
        source.recorder.flushed(4);
        let mut dest = FakeDest::new(&source.recorder, None);
        let stop = std::pin::pin!(std::future::pending());
        let timings = Timings::default();
        let result = fill(&mut source, &mut dest, &mut state, 4, timings, stop).await;
        assert_eq!(end(result), Some(0x500));
        // It reads from the state's key, not from what the destination has.
        assert_eq!(
            source.recorder.made(),
            [
                BeginFill(5),
                Read(0, Some(7)),
                FillRows(0, 8),
                Read(0, Some(8)),
                FillFlush(5),
                SaveFill(5),
                FillEnd(6, 0x500),
                SaveFillEnd(6, 0x500),
            ]
        );
        assert_eq!(state.saved().flush, 6);
    }

    /// `public."a b"` comes before `public.a` in the state, and after it in the plan.
    #[tokio::test(start_paused = true)]
    async fn progress_is_saved_for_the_right_table() {
        let plan = || {
            plan(
                &["a", "a b"],
                &[
                    ("one", "select id from a"),
                    ("two", "select id from \"a b\""),
                ],
            )
        };
        let reads = vec![vec![rows(&[1, 2])], vec![rows(&[5])]];
        let mut source = source_of(vec![]);
        source.plan = plan();
        source.reads = reads.into_iter().map(Into::into).collect();
        let mut state = state_with(&source, &[], None).await;
        let names = |state: &State| -> Vec<String> {
            let tables = state.saved().tables.iter();
            tables.map(|table| table.table.clone()).collect()
        };
        assert_eq!(names(&state), ["public.\"a b\"", "public.a"]);
        let planned = source.plan.tables.iter();
        let planned: Vec<String> = planned.map(|shape| shape.table.recorded()).collect();
        assert_eq!(planned, ["public.a", "public.\"a b\""]);

        let (result, _) = run(&mut source, &mut state, 60_000).await;
        assert_eq!(end(result), Some(0x500));
        assert_eq!(state.saved().fill, [done(1, 5), done(2, 2)]);

        // And read for the right one: the first of the plan's is copied.
        let mut source = source_of(vec![]);
        source.plan = plan();
        source.reads = vec![vec![rows(&[1])].into(), vec![rows(&[7])].into()];
        let mut state = state_with(&source, &[done(2, 2), part(3, 6)], None).await;
        assert_eq!(state.saved().fill, [part(3, 6), done(2, 2)]);
        let (result, calls) = run(&mut source, &mut state, 60_000).await;
        assert_eq!(end(result), Some(0x500));
        assert_eq!(calls[..2], [(0, BeginFill(5)), (0, Read(1, Some(6)))]);
        assert_eq!(state.saved().fill, [done(4, 7), done(2, 2)]);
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
        let (result, calls) = run_new(reads, 60_000).await;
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
                (1200, FillFlush(1)),
                (1200, SaveFill(1)),
                (1200, Read(0, Some(4))),
                (1200, FillFlush(2)),
                (1200, SaveFill(2)),
                (1200, FillEnd(3, 0x500)),
                (1200, SaveFillEnd(3, 0x500)),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_saves_what_it_flushed() {
        let mut source = source_of(vec![rows(&[1]), pause(5000), rows(&[2])]);
        let mut state = state_with(&source, &[], None).await;
        let (result, calls) = run(&mut source, &mut state, 300).await;
        assert_eq!(end(result), None);
        assert_eq!(
            calls,
            [
                (0, BeginFill(0)),
                (0, Read(0, None)),
                (0, FillRows(0, 1)),
                (0, Read(0, Some(1))),
                (300, FillFlush(1)),
                (300, SaveFill(1)),
            ]
        );
        assert_eq!(state.saved().fill, [part(1, 1)]);
        assert_eq!(state.saved().fill_end, None);

        // With nothing read since the last flush, there is nothing to make durable.
        let mut source = source_of(vec![pause(5000), rows(&[8])]);
        let mut state = state_with(&source, &[part(5, 7)], None).await;
        let (result, calls) = run(&mut source, &mut state, 300).await;
        assert_eq!(end(result), None);
        assert_eq!(calls, [(0, BeginFill(5)), (0, Read(0, Some(7)))]);
        assert_eq!(state.saved().fill, [part(5, 7)]);
    }

    /// A server that stops answering must not keep the run from stopping.
    #[tokio::test(start_paused = true)]
    async fn a_stop_while_the_fill_begins_ends_it() {
        let mut source = source_of(vec![rows(&[1])]);
        source.begin_takes = Duration::from_secs(3600);
        let mut state = state_with(&source, &[], None).await;
        let (result, calls) = run(&mut source, &mut state, 300).await;
        assert_eq!(end(result), None);
        assert_eq!(calls, [(0, BeginFill(0))]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_save_ends_the_fill() {
        let why = "cannot write the state file /srv/slip/state/state.redb: disk full";
        // At the end of a table, about once a second, and at a stop.
        let slow = || vec![rows(&[1]), pause(1500), rows(&[2]), pause(5000)];
        for (reads, stop_ms, at) in [
            (vec![rows(&[1])], 60_000, 0),
            (slow(), 60_000, 1500),
            (slow(), 300, 300),
        ] {
            let mut source = source_of(reads);
            let mut state = state_with(&source, &[], Some(Fail::Save)).await;
            let (result, calls) = run(&mut source, &mut state, stop_ms).await;
            let Err(EngineError::State(error)) = result else {
                panic!("{result:?}");
            };
            assert_eq!(error.to_string(), why);
            assert_eq!(calls.last(), Some(&(at, FillFlush(1))));
            assert_eq!(state.saved().flush, 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_flush_saves_nothing() {
        let mut source = source_of(vec![rows(&[1])]);
        let mut state = state_with(&source, &[], None).await;
        let mut dest = FakeDest::new(&source.recorder, None);
        dest.fail = Some(Fail::Flush);
        let (result, calls) = run_into(&mut source, &mut dest, &mut state, 60_000).await;
        assert!(
            matches!(result, Err(EngineError::Destination(FAILURE))),
            "{result:?}"
        );
        assert_eq!(calls.last(), Some(&(0, Read(0, Some(1)))));
    }

    /// The key's value is the customer's, so the message leaves it out.
    #[tokio::test(start_paused = true)]
    async fn a_last_key_that_does_not_fit_is_t1() {
        for after in [
            json!({ "code": "s3cret" }),
            json!({ "id": ["s3cret"] }),
            json!("s3cret"),
        ] {
            let mut source = source_of(vec![rows(&[1])]);
            let before = TableFill {
                after: Some(after),
                ..part(5, 7)
            };
            let mut state = state_with(&source, &[before], None).await;
            let (result, calls) = run(&mut source, &mut state, 60_000).await;
            let Err(EngineError::State(error)) = result else {
                panic!("{result:?}");
            };
            assert_eq!(
                error.to_string(),
                "the state file /srv/slip/state/state.redb is damaged: its entry `fill` cannot be read. If it is this pipeline's, delete it and start slip-stream again: it then gives the steps to start over."
            );
            assert_eq!(calls, []);
        }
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
        let mut source = source_of(slow_reads());
        let mut state = state_with(&source, &[part(10, 0)], None).await;
        let (result, calls) = run(&mut source, &mut state, 60_000).await;
        assert_eq!(end(result), Some(0x500));
        let checks: Vec<(u64, Call)> = calls
            .iter()
            .filter(|(_, call)| matches!(call, Check(_)))
            .copied()
            .collect();
        assert_eq!(
            checks,
            [(12_000, Check(Some(14))), (24_000, Check(Some(17)))]
        );
        // with what was read already flushed
        let first = calls.iter().position(|call| *call == checks[0]).unwrap();
        assert_eq!(
            calls[first - 3..first + 2],
            [
                (12_000, FillRows(0, 4)),
                (12_000, FillFlush(4)),
                (12_000, SaveFill(4)),
                checks[0],
                (12_000, Read(0, Some(4))),
            ]
        );

        // A check that fails stops the fill.
        let mut source = source_of(slow_reads());
        source.checks = vec![Err(FAILURE)].into();
        let mut state = state_with(&source, &[], None).await;
        let (result, calls) = run(&mut source, &mut state, 60_000).await;
        assert!(
            matches!(result, Err(EngineError::Source(FAILURE))),
            "{result:?}"
        );
        assert_eq!(calls.last(), Some(&(12_000, Check(Some(4)))));
        assert_eq!(state.saved().fill_end, None);
    }

    #[tokio::test(start_paused = true)]
    async fn tables_fill_in_order_and_each_is_read_once() {
        let reads = vec![vec![rows(&[1, 2])], vec![rows(&[5]), rows(&[10])]];
        let ((result, calls), _, fills) = run_tables(two_tables(), reads, &[]).await;
        assert_eq!(end(result), Some(0x500));
        assert_eq!(
            made(calls),
            [
                BeginFill(0),
                Read(0, None),
                FillRows(0, 2),
                Read(0, Some(2)),
                FillFlush(1),
                SaveFill(1),
                Read(1, None),
                FillRows(2, 5),
                Read(1, Some(5)),
                FillRows(2, 10),
                Read(1, Some(10)),
                FillFlush(2),
                SaveFill(2),
                FillEnd(3, 0x500),
                SaveFillEnd(3, 0x500),
            ]
        );
        assert_eq!(fills, [done(2, 2), done(2, 10)]);
    }

    #[tokio::test(start_paused = true)]
    async fn each_copy_gets_its_rows_of_a_read() {
        let reads = vec![vec![rows(&[1, 101])], vec![rows(&[5])]];
        let (_, filled, _) = run_tables(two_tables(), reads, &[]).await;
        assert_eq!(
            filled,
            [vec![(0, vec![1, 101]), (1, vec![101])], vec![(2, vec![5])],]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_finished_table_is_not_read_again() {
        let reads = || vec![vec![rows(&[1])], vec![rows(&[7])]];
        let before = [done(10, 9), part(2, 5)];
        let ((result, calls), _, fills) = run_tables(two_tables(), reads(), &before).await;
        assert_eq!(end(result), Some(0x500));
        assert_eq!(
            made(calls),
            [
                BeginFill(12),
                Read(1, Some(5)),
                FillRows(2, 7),
                Read(1, Some(7)),
                FillFlush(3),
                SaveFill(3),
                FillEnd(4, 0x500),
                SaveFillEnd(4, 0x500),
            ]
        );
        assert_eq!(fills, [done(10, 9), done(3, 7)]);

        // Ended between the last table and the fill's end, or right after the
        // destination had that: it is ended again, with a new number.
        let before = [done(10, 9), done(3, 7)];
        let ((result, calls), _, _) = run_tables(two_tables(), reads(), &before).await;
        assert_eq!(end(result), Some(0x500));
        assert_eq!(
            made(calls),
            [BeginFill(13), FillEnd(3, 0x500), SaveFillEnd(3, 0x500)]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_table_after_a_resumed_one_starts_at_its_first_row() {
        let reads = vec![vec![rows(&[8])], vec![rows(&[1])]];
        let ((result, calls), _, fills) = run_tables(two_tables(), reads, &[part(5, 7)]).await;
        assert_eq!(end(result), Some(0x500));
        assert_eq!(
            made(calls),
            [
                BeginFill(5),
                Read(0, Some(7)),
                FillRows(0, 8),
                Read(0, Some(8)),
                FillFlush(2),
                SaveFill(2),
                Read(1, None),
                FillRows(2, 1),
                Read(1, Some(1)),
                FillFlush(3),
                SaveFill(3),
                FillEnd(4, 0x500),
                SaveFillEnd(4, 0x500),
            ]
        );
        assert_eq!(fills, [done(6, 8), done(1, 1)]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_read_no_model_keeps_still_moves_the_fill() {
        let plan = plan(&["a"], &[("a_large", "select id from a where id > 100")]);
        let mut source = source_of(vec![rows(&[1, 2]), pause(1000), rows(&[3]), pause(5000)]);
        source.plan = plan;
        let mut state = state_with(&source, &[], None).await;
        let (result, calls) = run(&mut source, &mut state, 1300).await;
        assert_eq!(end(result), None);
        assert_eq!(
            made(calls),
            [
                BeginFill(0),
                Read(0, None),
                Read(0, Some(2)),
                FillFlush(1),
                SaveFill(1),
                Read(0, Some(3)),
            ]
        );
        assert_eq!(state.saved().fill, [part(3, 3)]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_row_the_fill_cannot_compute_stops_it() {
        let reads = vec![vec![rows(&[1])], vec![rows(&[5]), rows(&[6, 0])]];
        let ((result, calls), _, fills) = run_tables(two_tables(), reads, &[]).await;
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
                FillFlush(1),
                SaveFill(1),
                Read(1, None),
                FillRows(2, 5),
                Read(1, Some(5)),
            ]
        );
        assert_eq!(fills, [done(1, 1), TableFill::default()]);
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
