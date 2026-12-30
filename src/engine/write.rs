//! Step 3 of the first copy: writes the copies from the mirrors, which do not change
//! meanwhile. The source is only asked how its slot does and, at the end, where it is.

use std::future::Future;
use std::pin::Pin;

use bytes::Bytes;
use tokio::time::Instant;

use super::first_copy::{Pace, label, log_begun, resume_after};
use super::rows::Mirrored;
use super::{EngineError, Models, Timings, log_warnings};
use crate::change::BATCH_ROWS;
use crate::dest::Destination;
use crate::fill::FillStage;
use crate::source::Source;
use crate::state::mirrors::Mirrors;
use crate::state::{Progress, State};

/// The flushes of the copies' first rows. The destination makes the rows durable together with
/// a number, and only then the state saves the number with how far the table is, so the state
/// never has rows that the destination has not.
struct Flushes {
    /// The last number used.
    number: u64,
    /// When the last one was, or the step began.
    at: Instant,
}

impl Flushes {
    /// Must be awaited to its end, as `State` says.
    async fn flush<S, D: Destination>(
        &mut self,
        dest: &mut D,
        state: &mut State,
        place: usize,
        progress: &Progress,
    ) -> Result<(), EngineError<S, D::Error>> {
        self.number += 1;
        dest.fill_flush(self.number)
            .await
            .map_err(EngineError::Destination)?;
        state
            .rows_written(self.number, place, progress.clone())
            .await
            .map_err(EngineError::State)?;
        self.at = Instant::now();
        Ok(())
    }
}

/// Runs the models over the mirrors of `tables`, from where the state says on, and writes
/// theirs to `dest`. Then says where the source is, which is where the copies go live. False
/// when `stop` came first, with everything flushed that was written. A row that a model cannot
/// compute stops it.
pub(super) async fn write<S: Source, D: Destination>(
    source: &mut S,
    dest: &mut D,
    state: &mut State,
    tables: &[Mirrored],
    flush: u64,
    timings: Timings,
    mut stop: Pin<&mut impl Future<Output = ()>>,
) -> Result<bool, EngineError<S::Error, D::Error>> {
    let started = Instant::now();
    let saved = &state.saved().written;
    let done = tables.iter().take_while(|table| saved[table.place].done);
    let done = done.count();
    // What the last row written is called in the mirror.
    let mut after: Option<Bytes> = match tables.get(done) {
        Some(table) => resume_after(table, &saved[table.place], || state.written_unreadable())
            .map_err(EngineError::State)?
            .map(|key| state.mirrors().key(table.place, &key)),
        None => None,
    };
    let mut rows_written: u64 = saved.iter().map(|table| table.rows).sum();
    // What earlier runs wrote.
    let earlier = rows_written;
    let of = state.saved().read.iter().map(|table| table.rows).sum();
    let report = tokio::select! {
        biased;
        () = &mut stop => return Ok(false),
        report = source.begin_fill(FillStage::Writing { rows_written, of }) => {
            report.map_err(EngineError::Source)?
        }
    };
    log_begun(&report);

    let models = Models::new(source.plan().clone());
    let mut flushes = Flushes {
        number: flush,
        at: started,
    };
    let mut reported_at = started;
    for (index, table) in tables.iter().enumerate().skip(done) {
        let place = table.place;
        let mut progress = state.saved().written[place].clone();
        // The rate is this run's.
        let (table_started, table_earlier) = (Instant::now(), progress.rows);
        loop {
            // Neither the mirror's page nor the destination may be left in the middle.
            if has_come(stop.as_mut()).await {
                if progress != state.saved().written[place] {
                    flushes.flush(dest, state, place, &progress).await?;
                }
                return Ok(false);
            }
            let page = state.mirrors().page(place, after.as_ref(), BATCH_ROWS);
            let page = page.await.map_err(EngineError::State)?;
            let Some((last, _)) = page.last() else { break };
            let batch = table.rows(&page);
            let batch = batch.ok_or_else(|| EngineError::State(state.mirrors().unreadable()))?;
            let writes = models.fill(index, &batch).map_err(EngineError::Model)?;
            if !writes.is_empty() {
                dest.fill_rows(&writes)
                    .await
                    .map_err(EngineError::Destination)?;
            }
            // Also when no model keeps a row of them.
            rows_written += batch.num_rows() as u64;
            progress.rows += batch.num_rows() as u64;
            progress.after = Some(Bytes::copy_from_slice(Mirrors::row_key(last)));
            after = Some(last.clone());
            if flushes.at.elapsed() >= timings.fill_flush_every {
                flushes.flush(dest, state, place, &progress).await?;
            }
            if reported_at.elapsed() >= timings.report_every {
                let report = source
                    .check_fill(FillStage::Writing { rows_written, of })
                    .await
                    .map_err(EngineError::Source)?;
                let pace = Pace {
                    did: "wrote",
                    label: &label(&table.shape.table, index, tables.len()),
                    rows: progress.rows,
                    of: Some(state.saved().read[place].rows),
                    this_run: progress.rows - table_earlier,
                    elapsed: table_started.elapsed(),
                };
                eprintln!("info: {}", pace.line(&report.status));
                log_warnings(&report);
                reported_at = Instant::now();
            }
        }
        progress.done = true;
        flushes.flush(dest, state, place, &progress).await?;
        after = None;
    }
    let end = tokio::select! {
        biased;
        () = &mut stop => return Ok(false),
        end = source.fill_end() => end.map_err(EngineError::Source)?,
    };
    let last = flushes.number + 1;
    dest.fill_end(last, end)
        .await
        .map_err(EngineError::Destination)?;
    state
        .copies_written(last, end)
        .await
        .map_err(EngineError::State)?;
    // What this run wrote, since the time is this run's too.
    eprintln!(
        "info: wrote {} rows in {:.1} s; catching up to {}",
        rows_written - earlier,
        started.elapsed().as_secs_f64(),
        source.show(end)
    );
    Ok(true)
}

/// Whether `stop` has come, without waiting for it.
async fn has_come(stop: Pin<&mut impl Future<Output = ()>>) -> bool {
    tokio::select! {
        biased;
        () = stop => true,
        () = std::future::ready(()) => false,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use super::super::fake::*;
    use super::super::rows::mirrored;
    use super::*;
    use crate::change::{ChangeBatchBuilder, ColumnSpec, Op, ValueKind, ValueRef};
    use crate::config::TableName;
    use crate::fill::{KeyValue, RowKey};
    use crate::model::{Plan, plan_over};
    use crate::position::at;
    use crate::source::TableShape;
    use crate::state::checksum::with_checksum;
    use crate::state::{FirstCopy, Progress};
    use Call::*;

    type Outcome = (
        Result<bool, EngineError<FakeError, FakeError>>,
        Vec<(u64, Call)>,
    );

    /// A whole page of rows, and then two more.
    const PAGE: i64 = BATCH_ROWS as i64;
    const LAST: i64 = PAGE + 2;

    /// So many rows, as one table's ids.
    fn first(rows: i64) -> Vec<i64> {
        (1..=rows).collect()
    }

    /// The step begins, with so many rows written by earlier runs, of so many that were read.
    fn begins(rows_written: u64, of: u64) -> Call {
        BeginFill(FillStage::Writing { rows_written, of })
    }

    /// A table of which so many rows are written, the last one with this id.
    fn part(rows: u64, id: i64) -> Progress {
        Progress {
            after: Some(RowKey(vec![KeyValue::Int(id)]).to_bytes().into()),
            rows,
            done: false,
        }
    }

    /// A table that is written, all of its rows.
    fn done(rows: u64, id: i64) -> Progress {
        Progress {
            done: true,
            ..part(rows, id)
        }
    }

    fn nothing() -> Progress {
        Progress {
            done: true,
            ..Progress::default()
        }
    }

    /// A source whose tables cannot be read any more. It is at 0x500.
    fn source_of(plan: Arc<Plan>) -> FakeSource {
        let mut source = FakeSource::new(&Recorder::new(), 0x10);
        source.reads = plan
            .tables
            .iter()
            .map(|_| [ReadStep::Fail].into())
            .collect();
        source.plan = plan;
        source.fill_end = at(0x500);
        source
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

    fn one_table() -> Arc<Plan> {
        plan(&["a"], &[("a_all", "select id from a")])
    }

    /// The state of a pipeline whose mirrors have these rows and whose copies have so many of
    /// them, both in the plan's order. The flushes had the numbers 1, 2, and so on.
    async fn state_with(
        source: &FakeSource,
        rows: &[&[i64]],
        written: &[Progress],
        fail: Option<Fail>,
    ) -> State {
        let mut state = mirrored_state_at(source, 0x10, rows).await;
        let tables = mirrored(&source.plan, state.saved());
        for ((number, progress), table) in (1..).zip(written).zip(&tables) {
            source.recorder.flushed(number);
            let progress = progress.clone();
            state
                .rows_written(number, table.place, progress)
                .await
                .unwrap();
        }
        drop(state);
        let file = source.recorder.files().pop().unwrap();
        source.recorder.clear();
        state_from(&source.recorder, file, fail)
    }

    /// What the state has written of each table, in the plan's order.
    fn written_of(source: &FakeSource, state: &State) -> Vec<Progress> {
        let tables = mirrored(&source.plan, state.saved());
        let written = tables
            .iter()
            .map(|table| &state.saved().written[table.place]);
        written.cloned().collect()
    }

    /// Writes from where `state` is, with the default timings, until `stop_ms` has passed.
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
        let tables = mirrored(&source.plan, state.saved());
        let (flush, timings) = (state.saved().flush, Timings::default());
        let result = write(source, dest, state, &tables, flush, timings, stop).await;
        (result, recorder.calls())
    }

    fn is_over(result: Result<bool, EngineError<FakeError, FakeError>>) -> bool {
        result.unwrap_or_else(|error| panic!("writing failed: {error:?}"))
    }

    #[tokio::test(start_paused = true)]
    async fn the_copies_are_written_from_the_mirrors_alone() {
        let mut source = source_of(two_tables());
        let rows: [&[i64]; 2] = [&first(LAST), &[5, 10]];
        let mut state = state_with(&source, &rows, &[], None).await;
        let mut dest = FakeDest::new(&source.recorder, None);
        let (result, calls) = run_into(&mut source, &mut dest, &mut state, 60_000).await;
        assert!(is_over(result));
        let all = LAST as u64 + 2;
        assert_eq!(
            calls,
            [
                (0, begins(0, all)),
                (0, FillRows(0, PAGE)),
                (0, FillRows(1, PAGE)),
                (0, FillRows(0, LAST)),
                (0, FillRows(1, LAST)),
                (0, FillFlush(1)),
                (0, SaveFill(1)),
                (0, FillRows(2, 10)),
                (0, FillFlush(2)),
                (0, SaveFill(2)),
                (0, FillEnd(3, 0x500)),
                (0, SaveFillEnd(3, 0x500)),
            ]
        );
        // Each copy gets its rows of a page.
        let large = Vec::from_iter(101..=PAGE);
        assert_eq!(
            dest.filled,
            [
                vec![(0, first(PAGE)), (1, large)],
                vec![(0, vec![PAGE + 1, LAST]), (1, vec![PAGE + 1, LAST])],
                vec![(2, vec![5, 10])],
            ]
        );
        assert_eq!(
            written_of(&source, &state),
            [done(LAST as u64, LAST), done(2, 10)]
        );
        let saved = state.saved();
        let (at, end) = (at(0x10), at(0x500));
        assert_eq!(saved.first_copy, FirstCopy::Written { at, end });
        assert_eq!((saved.position, saved.flush), (at, 3));
    }

    #[tokio::test(start_paused = true)]
    async fn writing_resumes_after_the_states_key() {
        let mut source = source_of(two_tables());
        let rows: [&[i64]; 2] = [&[1, 7, 8], &[1]];
        let mut state = state_with(&source, &rows, &[part(2, 7)], None).await;
        let (result, _) = run(&mut source, &mut state, 60_000).await;
        assert!(is_over(result));
        assert_eq!(
            source.recorder.made(),
            [
                begins(2, 4),
                FillRows(0, 8),
                FillFlush(2),
                SaveFill(2),
                // the next table from its first row
                FillRows(2, 1),
                FillFlush(3),
                SaveFill(3),
                FillEnd(4, 0x500),
                SaveFillEnd(4, 0x500),
            ]
        );
        assert_eq!(written_of(&source, &state), [done(3, 8), done(1, 1)]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_finished_table_is_not_written_again() {
        for finished in [done(1, 9), nothing()] {
            let mut source = source_of(two_tables());
            let rows: [&[i64]; 2] = [&[9], &[5, 7]];
            let before = [finished.clone(), part(1, 5)];
            let mut state = state_with(&source, &rows, &before, None).await;
            let (result, _) = run(&mut source, &mut state, 60_000).await;
            assert!(is_over(result));
            assert_eq!(
                source.recorder.made(),
                [
                    begins(finished.rows + 1, 3),
                    FillRows(2, 7),
                    FillFlush(3),
                    SaveFill(3),
                    FillEnd(4, 0x500),
                    SaveFillEnd(4, 0x500),
                ]
            );
            assert_eq!(written_of(&source, &state), [finished, done(2, 7)]);
        }

        // Ended between the last table and the end of the step, or right after the
        // destination had that: it is ended again, with a new number.
        let mut source = source_of(two_tables());
        let before = [done(1, 9), done(1, 5)];
        let mut state = state_with(&source, &[&[9], &[5]], &before, None).await;
        let (result, _) = run(&mut source, &mut state, 60_000).await;
        assert!(is_over(result));
        assert_eq!(
            source.recorder.made(),
            [begins(2, 2), FillEnd(3, 0x500), SaveFillEnd(3, 0x500)]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_empty_table_is_a_flush_too() {
        let mut source = source_of(two_tables());
        let mut state = state_with(&source, &[&[], &[]], &[], None).await;
        let (result, _) = run(&mut source, &mut state, 60_000).await;
        assert!(is_over(result));
        assert_eq!(
            source.recorder.made(),
            [
                begins(0, 0),
                FillFlush(1),
                SaveFill(1),
                FillFlush(2),
                SaveFill(2),
                FillEnd(3, 0x500),
                SaveFillEnd(3, 0x500),
            ]
        );
        assert_eq!(written_of(&source, &state), [nothing(), nothing()]);
    }

    /// A run died after a flush of the destination and before the state had it.
    #[tokio::test(start_paused = true)]
    async fn numbers_go_on_from_the_given_one_and_rows_from_the_states_key() {
        let mut source = source_of(one_table());
        let mut state = state_with(&source, &[&[7, 8]], &[part(1, 7)], None).await;
        source.recorder.flushed(4);
        let mut dest = FakeDest::new(&source.recorder, None);
        let stop = std::pin::pin!(std::future::pending());
        let timings = Timings::default();
        let tables = mirrored(&source.plan, state.saved());
        let result = write(
            &mut source,
            &mut dest,
            &mut state,
            &tables,
            4,
            timings,
            stop,
        );
        assert!(is_over(result.await));
        // It writes from the state's key, not from what the destination has.
        assert_eq!(
            source.recorder.made(),
            [
                begins(1, 2),
                FillRows(0, 8),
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
    async fn rows_and_progress_are_the_right_tables() {
        let mut source = source_of(plan(
            &["a", "a b"],
            &[
                ("one", "select id from a"),
                ("two", "select id from \"a b\""),
            ],
        ));
        let rows: [&[i64]; 2] = [&[1, 2, 3], &[5, 6]];
        let before = [done(3, 3), part(1, 5)];
        let mut state = state_with(&source, &rows, &before, None).await;
        assert_eq!(state.saved().written, [part(1, 5), done(3, 3)]);
        let (result, _) = run(&mut source, &mut state, 60_000).await;
        assert!(is_over(result));
        assert_eq!(source.recorder.made()[..2], [begins(4, 5), FillRows(1, 6)]);
        assert_eq!(state.saved().written, [done(2, 6), done(3, 3)]);
    }

    #[tokio::test(start_paused = true)]
    async fn the_destination_flushes_about_once_a_second() {
        let mut source = source_of(one_table());
        let rows = first(3 * PAGE + 1);
        let mut state = state_with(&source, &[&rows], &[], None).await;
        let mut dest = FakeDest::new(&source.recorder, None);
        dest.fill_takes = Duration::from_millis(600);
        let (result, calls) = run_into(&mut source, &mut dest, &mut state, 60_000).await;
        assert!(is_over(result));
        assert_eq!(
            calls[1..],
            [
                (600, FillRows(0, PAGE)),
                (1200, FillRows(0, 2 * PAGE)),
                (1200, FillFlush(1)),
                (1200, SaveFill(1)),
                (1800, FillRows(0, 3 * PAGE)),
                (2400, FillRows(0, 3 * PAGE + 1)),
                (2400, FillFlush(2)),
                (2400, SaveFill(2)),
                (2400, FillFlush(3)),
                (2400, SaveFill(3)),
                (2400, FillEnd(4, 0x500)),
                (2400, SaveFillEnd(4, 0x500)),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_flushes_what_was_written() {
        // In the second case the rows are flushed already when the stop is seen.
        for takes in [600, 1200] {
            let mut source = source_of(one_table());
            let rows = first(LAST);
            let mut state = state_with(&source, &[&rows], &[], None).await;
            let mut dest = FakeDest::new(&source.recorder, None);
            dest.fill_takes = Duration::from_millis(takes);
            let (result, calls) = run_into(&mut source, &mut dest, &mut state, 300).await;
            assert!(!is_over(result));
            assert_eq!(
                calls[1..],
                [
                    (takes, FillRows(0, PAGE)),
                    (takes, FillFlush(1)),
                    (takes, SaveFill(1)),
                ]
            );
            assert_eq!(state.saved().written, [part(PAGE as u64, PAGE)]);
            assert_eq!(state.saved().first_copy, FirstCopy::Write);
        }
    }

    /// A server that stops answering must not keep the run from stopping.
    #[tokio::test(start_paused = true)]
    async fn a_stop_while_the_step_begins_ends_it() {
        let mut source = source_of(one_table());
        source.begin_takes = Duration::from_secs(3600);
        let mut state = state_with(&source, &[&[1]], &[], None).await;
        let (result, calls) = run(&mut source, &mut state, 300).await;
        assert!(!is_over(result));
        assert_eq!(calls, [(0, begins(0, 1))]);
    }

    /// A source can need some time to know where it is.
    #[tokio::test(start_paused = true)]
    async fn a_stop_while_the_source_says_where_it_is_keeps_what_was_written() {
        let mut source = source_of(one_table());
        source.end_takes = Duration::from_secs(5);
        let mut state = state_with(&source, &[&[1]], &[], None).await;
        let (result, calls) = run(&mut source, &mut state, 300).await;
        assert!(!is_over(result));
        assert_eq!(calls.last(), Some(&(0, SaveFill(1))));
        assert_eq!(state.saved().first_copy, FirstCopy::Write);
        assert_eq!(state.saved().written, [done(1, 1)]);

        // The next run only asks that.
        source.end_takes = Duration::ZERO;
        source.recorder.clear();
        assert!(is_over(run(&mut source, &mut state, 60_000).await.0));
        let expected = [begins(1, 1), FillEnd(2, 0x500), SaveFillEnd(2, 0x500)];
        assert_eq!(source.recorder.made(), expected);
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_save_or_flush_ends_the_run() {
        let mut source = source_of(one_table());
        let mut state = state_with(&source, &[&[1]], &[], Some(Fail::Save)).await;
        let (result, calls) = run(&mut source, &mut state, 60_000).await;
        let Err(EngineError::State(error)) = result else {
            panic!("{result:?}");
        };
        assert_eq!(
            error.to_string(),
            "cannot write the state file /srv/slip/state/state.redb: disk full"
        );
        assert_eq!(calls.last(), Some(&(0, FillFlush(1))));
        assert_eq!(state.saved().flush, 0);

        // Nothing is saved that the destination did not make durable.
        let mut source = source_of(one_table());
        let mut state = state_with(&source, &[&[1]], &[], None).await;
        let mut dest = FakeDest::new(&source.recorder, None);
        dest.fail = Some(Fail::Flush);
        let (result, calls) = run_into(&mut source, &mut dest, &mut state, 60_000).await;
        assert!(
            matches!(result, Err(EngineError::Destination(FAILURE))),
            "{result:?}"
        );
        assert_eq!(calls.last(), Some(&(0, FillRows(0, 1))));
    }

    fn refused(result: Result<bool, EngineError<FakeError, FakeError>>) -> String {
        match result {
            Err(EngineError::State(error)) => error.to_string(),
            other => panic!("{other:?}"),
        }
    }

    /// The values are the customer's, so the messages leave them out.
    #[tokio::test(start_paused = true)]
    async fn a_key_or_a_row_that_cannot_be_read_is_t1() {
        let before = Progress {
            after: Some("s3cret".into()),
            ..part(1, 1)
        };
        let mut source = source_of(one_table());
        let mut state = state_with(&source, &[&[1, 2]], &[before], None).await;
        let (result, calls) = run(&mut source, &mut state, 60_000).await;
        assert_eq!(refused(result), t1("written"));
        assert_eq!(calls, []);

        let row = |id: i64| -> Bytes { [&[0], &id.to_le_bytes()[..]].concat().into() };
        let key = |id: i64| -> Bytes {
            let key = RowKey(vec![KeyValue::Int(id)]).to_bytes();
            [&[0; 4], &key[..]].concat().into()
        };
        for (name, value) in [
            // no row, one of another key, and no key, each with a checksum that is right
            (key(2), Bytes::from_static(b"s3cret")),
            (key(2), row(3)),
            (Bytes::from_static(b"\0\0\0\0s3cret"), row(2)),
        ] {
            let mut source = source_of(one_table());
            drop(state_with(&source, &[&[1, 2]], &[], None).await);
            let mut file = source.recorder.files().pop().unwrap();
            assert!(file.contains_key(&("mirrors", key(1))));
            let value = with_checksum(&name, &value);
            file.insert(("mirrors", name), value);
            let mut state = state_from(&source.recorder, file, None);
            let (result, calls) = run(&mut source, &mut state, 60_000).await;
            assert_eq!(refused(result), t1("mirrors"));
            assert_eq!(calls, [(0, begins(0, 2))]);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_damaged_row_ends_it_before_its_page_is_written() {
        let column = |name: &str| ColumnSpec {
            name: name.to_string(),
            kind: ValueKind::Int64,
            size: None,
            source_type: None,
        };
        let shape = TableShape {
            table: TableName::parse("a").unwrap(),
            columns: vec![column("id"), column("n")],
            key: vec![0],
        };
        let mut rows = ChangeBatchBuilder::new(&shape.columns, &shape.key);
        for id in first(LAST) {
            rows.push(Op::Insert, &[ValueRef::Int(id), ValueRef::Int(7)]);
        }
        let rows = rows.finish(&shape.table);
        let mut source = source_of(plan_over(vec![shape], &[("a_all", "select id, n from a")]));
        let mut state = state_at(&source, 0x10, None).await;
        let tables = mirrored(&source.plan, state.saved());
        read_rows(&mut state, &tables[0], rows).await;
        state.read_ended(at(0x10)).await.unwrap();
        state.caught_up().await.unwrap();
        let mut file = source.recorder.files().pop().unwrap();
        source.recorder.clear();

        // The last row, which is in the second page.
        damage_row(&mut file, 0, LAST);
        let mut state = state_from(&source.recorder, file, None);
        let (result, calls) = run(&mut source, &mut state, 60_000).await;
        assert_eq!(refused(result), t1("mirrors"));
        let made = [(0, begins(0, LAST as u64)), (0, FillRows(0, PAGE))];
        assert_eq!(calls, made);
    }

    #[tokio::test(start_paused = true)]
    async fn the_source_is_checked_every_report_interval() {
        // A page was written before this run.
        let rows = first(6 * PAGE);
        let before = [part(PAGE as u64, PAGE)];
        let slow = Duration::from_secs(4);
        let mut source = source_of(one_table());
        let mut state = state_with(&source, &[&rows], &before, None).await;
        let mut dest = FakeDest::new(&source.recorder, None);
        dest.fill_takes = slow;
        let (result, calls) = run_into(&mut source, &mut dest, &mut state, 60_000).await;
        assert!(is_over(result));
        let check = |pages: i64| {
            Check(FillStage::Writing {
                rows_written: (pages * PAGE) as u64,
                of: 6 * PAGE as u64,
            })
        };
        // The flushes keep the destination's session alive.
        let asked = calls
            .iter()
            .filter(|(_, call)| matches!(call, Check(_) | Look));
        let asked: Vec<(u64, Call)> = asked.copied().collect();
        assert_eq!(asked, [(12_000, check(4))]);

        // A check that fails stops the step.
        let mut source = source_of(one_table());
        source.checks = vec![Err(FAILURE)].into();
        let mut state = state_with(&source, &[&rows], &[], None).await;
        let mut dest = FakeDest::new(&source.recorder, None);
        dest.fill_takes = slow;
        let (result, calls) = run_into(&mut source, &mut dest, &mut state, 60_000).await;
        assert!(
            matches!(result, Err(EngineError::Source(FAILURE))),
            "{result:?}"
        );
        assert_eq!(calls.last(), Some(&(12_000, check(3))));
        assert_eq!(state.saved().first_copy, FirstCopy::Write);
    }

    #[tokio::test(start_paused = true)]
    async fn a_page_no_model_keeps_still_moves_the_step() {
        let model = ("a_large", "select id from a where id > 100000");
        let mut source = source_of(plan(&["a"], &[model]));
        let rows = first(LAST);
        let mut state = state_with(&source, &[&rows], &[], None).await;
        let (result, _) = run(&mut source, &mut state, 60_000).await;
        assert!(is_over(result));
        assert_eq!(source.recorder.made()[1..3], [FillFlush(1), SaveFill(1)]);
        assert_eq!(state.saved().written, [done(LAST as u64, LAST)]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_row_that_cannot_be_computed_stops_it() {
        let mut source = source_of(two_tables());
        let rows: [&[i64]; 2] = [&[1], &[0, 5]];
        let mut state = state_with(&source, &rows, &[], None).await;
        let (result, _) = run(&mut source, &mut state, 60_000).await;
        let Err(EngineError::Model(error)) = result else {
            panic!("{result:?}");
        };
        assert_eq!(
            error.to_string(),
            "model b_tenths cannot compute `x` for a row of public.b: division by zero, while copying the table. A restart meets the same row again. Make the model guard against it, for example with a / nullif(b, 0), or fix the row on the source. Then start over."
        );
        assert_eq!(
            source.recorder.made(),
            [begins(0, 3), FillRows(0, 1), FillFlush(1), SaveFill(1)]
        );
        assert_eq!(
            written_of(&source, &state),
            [done(1, 1), Progress::default()]
        );
    }

    #[test]
    fn the_progress_line_reads_as_specified() {
        let table = TableName::parse("public.orders").unwrap();
        // 500 of the 1500 rows are from before this run.
        let pace = Pace {
            did: "wrote",
            label: &label(&table, 1, 3),
            rows: 1500,
            of: Some(2000),
            this_run: 1000,
            elapsed: Duration::from_millis(12_500),
        };
        assert_eq!(
            pace.line("the slot holds 12 MB of WAL"),
            "wrote 1500 of about 2000 rows of public.orders, table 2 of 3, 80 rows a second; the slot holds 12 MB of WAL"
        );
    }
}
