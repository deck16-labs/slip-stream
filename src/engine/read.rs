//! Step 1 of the first copy: reads the rows that the source's tables hold into the mirrors,
//! one table after another.

use std::future::Future;
use std::pin::Pin;

use tokio::time::Instant;

use super::first_copy::{Pace, ask_both, label, log_begun, resume_after};
use super::rows::{Mirrored, Placed};
use super::{EngineError, Timings, log_warnings};
use crate::dest::Destination;
use crate::fill::{FillStage, RowKey};
use crate::source::Source;
use crate::state::State;

/// Reads each of `tables` until a read finds no more rows, from where the state says on. The
/// rows are saved together with how far the table is. Then saves where the source is, which
/// is where the mirrors are right. False when `stop` came first, with everything saved that
/// was read.
pub(super) async fn read<S: Source, D: Destination>(
    source: &mut S,
    dest: &mut D,
    state: &mut State,
    tables: &[Mirrored],
    timings: Timings,
    mut stop: Pin<&mut impl Future<Output = ()>>,
) -> Result<bool, EngineError<S::Error, D::Error>> {
    let started = Instant::now();
    let saved = &state.saved().read;
    let done = tables.iter().take_while(|table| saved[table.place].done);
    let done = done.count();
    let mut after = match tables.get(done) {
        Some(table) => resume_after(table, &saved[table.place], || state.read_unreadable())
            .map_err(EngineError::State)?,
        None => None,
    };
    let mut rows_read: u64 = saved.iter().map(|table| table.rows).sum();
    // What earlier runs read.
    let earlier = rows_read;
    let report = tokio::select! {
        biased;
        () = &mut stop => return Ok(false),
        report = source.begin_fill(FillStage::Reading { rows_read }) => {
            report.map_err(EngineError::Source)?
        }
    };
    let labels: Vec<(String, Option<u64>)> = (0..)
        .zip(tables)
        .map(|(index, table)| {
            let label = label(&table.shape.table, index, tables.len());
            (label, source.estimated_rows(index))
        })
        .collect();
    let announce = |table: usize| {
        if let Some((label, estimate)) = labels.get(table) {
            eprintln!("info: {}", start_line(label, *estimate));
        }
    };
    announce(done);
    log_begun(&report);

    let (mut saved_at, mut reported_at) = (started, started);
    for (index, table) in tables.iter().enumerate().skip(done) {
        let (label, estimate) = &labels[index];
        let mut progress = state.saved().read[table.place].clone();
        // The rate is this run's.
        let (table_started, table_earlier) = (Instant::now(), progress.rows);
        loop {
            let batch = tokio::select! {
                biased;
                () = &mut stop => {
                    if progress != state.saved().read[table.place] {
                        let saved = state.rows_read(table.place, progress).await;
                        saved.map_err(EngineError::State)?;
                    }
                    return Ok(false);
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
            let placed = Placed::whole(table, batch, state.mirrors());
            let rows = placed.batch().num_rows() as u64;
            placed.apply(state.mirrors_mut());
            rows_read += rows;
            progress.rows += rows;
            progress.after = Some(last.to_bytes().into());
            after = Some(last);
            if saved_at.elapsed() >= timings.fill_flush_every || timings.is_full(state.mirrors()) {
                let saved = state.rows_read(table.place, progress.clone()).await;
                saved.map_err(EngineError::State)?;
                saved_at = Instant::now();
            }
            if reported_at.elapsed() >= timings.report_every {
                let report = ask_both(source, dest, FillStage::Reading { rows_read }).await?;
                let pace = Pace {
                    did: "read",
                    label,
                    rows: progress.rows,
                    of: *estimate,
                    this_run: progress.rows - table_earlier,
                    elapsed: table_started.elapsed(),
                };
                eprintln!("info: {}", pace.line(&report.status));
                log_warnings(&report);
                reported_at = Instant::now();
            }
        }
        progress.done = true;
        let saved = state.rows_read(table.place, progress).await;
        saved.map_err(EngineError::State)?;
        saved_at = Instant::now();
        after = None;
        announce(index + 1);
    }
    let end = tokio::select! {
        biased;
        () = &mut stop => return Ok(false),
        end = source.fill_end() => end.map_err(EngineError::Source)?,
    };
    state.read_ended(end).await.map_err(EngineError::State)?;
    // What this run read, since the time is this run's too.
    eprintln!(
        "info: read {} rows in {:.1} s; catching up to {}",
        rows_read - earlier,
        started.elapsed().as_secs_f64(),
        source.show(end)
    );
    Ok(true)
}

fn start_line(label: &str, estimate: Option<u64>) -> String {
    match estimate {
        Some(estimate) => format!("reading the rows of {label}: about {estimate} rows"),
        None => {
            format!("reading the rows of {label}: its row count is unknown until it is analyzed")
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use super::super::fake::*;
    use super::super::rows::mirrored;
    use super::*;
    use crate::config::TableName;
    use crate::fill::KeyValue;
    use crate::model::Plan;
    use crate::position::at;
    use crate::state::{FirstCopy, Progress};
    use Call::*;

    type Outcome = (
        Result<bool, EngineError<FakeError, FakeError>>,
        Vec<(u64, Call)>,
    );

    fn rows(ids: &[i64]) -> ReadStep {
        ReadStep::Rows(ids.to_vec())
    }

    fn pause(ms: u64) -> ReadStep {
        ReadStep::Wait(Duration::from_millis(ms))
    }

    /// The step begins, with so many rows read by earlier runs.
    fn begins(rows_read: u64) -> Call {
        BeginFill(FillStage::Reading { rows_read })
    }

    /// A table of which so many rows are read, the last one with this id.
    fn part(rows: u64, id: i64) -> Progress {
        Progress {
            after: Some(RowKey(vec![KeyValue::Int(id)]).to_bytes().into()),
            rows,
            done: false,
        }
    }

    /// A table that is read, all of its rows.
    fn done(rows: u64, id: i64) -> Progress {
        Progress {
            done: true,
            ..part(rows, id)
        }
    }

    /// The state of a pipeline that has read this much of its tables, in the plan's order.
    async fn state_with(source: &FakeSource, read: &[Progress], fail: Option<Fail>) -> State {
        let mut state = state_at(source, 0x10, None).await;
        let tables = mirrored(&source.plan, state.saved());
        for (table, progress) in tables.iter().zip(read) {
            state
                .rows_read(table.place, progress.clone())
                .await
                .unwrap();
        }
        drop(state);
        let file = source.recorder.files().pop().unwrap();
        source.recorder.clear();
        state_from(&source.recorder, file, fail)
    }

    /// What the state has read of each table, in the plan's order.
    fn read_of(source: &FakeSource, state: &State) -> Vec<Progress> {
        let tables = mirrored(&source.plan, state.saved());
        let read = tables.iter().map(|table| &state.saved().read[table.place]);
        read.cloned().collect()
    }

    /// The ids in the mirror of each table, in the plan's order.
    async fn ids_of(source: &FakeSource, state: &State) -> Vec<Vec<i64>> {
        let mut found = Vec::new();
        for table in mirrored(&source.plan, state.saved()) {
            found.push(ids(&mirror_of(state, &table).await));
        }
        found
    }

    /// A source of one table with these reads. It is at 0x500 when they are over.
    fn source_of(reads: Vec<ReadStep>) -> FakeSource {
        let mut source = FakeSource::new(&Recorder::new(), 0x10);
        source.reads = vec![reads.into()];
        source.fill_end = at(0x500);
        source
    }

    /// Tables a and b.
    fn two_tables(a: Vec<ReadStep>, b: Vec<ReadStep>) -> FakeSource {
        let mut source = source_of(vec![]);
        source.plan = plan_of_two();
        source.reads = vec![a.into(), b.into()];
        source
    }

    fn plan_of_two() -> Arc<Plan> {
        // One that cannot compute any row: no model has a part in this step.
        let models = [
            ("a_all", "select id from a"),
            ("a_none", "select id, 1 / (id - id) as x from a"),
            ("b_all", "select id from b"),
        ];
        plan(&["a", "b"], &models)
    }

    /// Reads from where `state` is, with the default timings, until `stop_ms` has passed.
    async fn run(source: &mut FakeSource, state: &mut State, stop_ms: u64) -> Outcome {
        run_with(source, state, stop_ms, Timings::default()).await
    }

    async fn run_with(
        source: &mut FakeSource,
        state: &mut State,
        stop_ms: u64,
        timings: Timings,
    ) -> Outcome {
        let mut dest = FakeDest::new(&source.recorder, None);
        run_beside(source, &mut dest, state, stop_ms, timings).await
    }

    async fn run_beside(
        source: &mut FakeSource,
        dest: &mut FakeDest,
        state: &mut State,
        stop_ms: u64,
        timings: Timings,
    ) -> Outcome {
        let recorder = source.recorder.clone();
        let stop = tokio::time::sleep(Duration::from_millis(stop_ms));
        tokio::pin!(stop);
        let tables = mirrored(&source.plan, state.saved());
        let result = read(source, dest, state, &tables, timings, stop).await;
        (result, recorder.calls())
    }

    fn is_over(result: Result<bool, EngineError<FakeError, FakeError>>) -> bool {
        result.unwrap_or_else(|error| panic!("reading failed: {error:?}"))
    }

    #[tokio::test(start_paused = true)]
    async fn every_table_is_read_into_its_mirror_in_order() {
        let mut source = two_tables(vec![rows(&[1, 2]), rows(&[3])], vec![rows(&[5])]);
        let mut state = state_with(&source, &[], None).await;
        let (result, calls) = run(&mut source, &mut state, 60_000).await;
        assert!(is_over(result));
        assert_eq!(
            calls,
            [
                (0, begins(0)),
                (0, Read(0, None)),
                (0, Read(0, Some(2))),
                (0, Read(0, Some(3))),
                (0, SaveTableRead(3)),
                (0, Read(1, None)),
                (0, Read(1, Some(5))),
                (0, SaveTableRead(1)),
                (0, SaveReadEnd(0x500)),
            ]
        );
        assert_eq!(read_of(&source, &state), [done(3, 3), done(1, 5)]);
        assert_eq!(ids_of(&source, &state).await, [vec![1, 2, 3], vec![5]]);
        let saved = state.saved();
        let end = at(0x500);
        assert_eq!(saved.first_copy, FirstCopy::CatchUp { end, round: 1 });
        // Nothing is streamed yet, and nothing written.
        assert_eq!((saved.position, saved.flush), (at(0x10), 0));
    }

    #[tokio::test(start_paused = true)]
    async fn reading_resumes_after_the_states_key() {
        let mut source = two_tables(vec![rows(&[8])], vec![rows(&[1])]);
        let mut state = state_with(&source, &[part(5, 7)], None).await;
        let (result, _) = run(&mut source, &mut state, 60_000).await;
        assert!(is_over(result));
        assert_eq!(
            source.recorder.made(),
            [
                begins(5),
                Read(0, Some(7)),
                Read(0, Some(8)),
                SaveTableRead(6),
                // the next one from its first row
                Read(1, None),
                Read(1, Some(1)),
                SaveTableRead(1),
                SaveReadEnd(0x500),
            ]
        );
        assert_eq!(read_of(&source, &state), [done(6, 8), done(1, 1)]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_finished_table_is_not_read_again() {
        let empty = Progress {
            done: true,
            ..Progress::default()
        };
        for first in [done(10, 9), empty] {
            let mut source = two_tables(vec![rows(&[1])], vec![rows(&[7])]);
            let mut state = state_with(&source, &[first.clone(), part(2, 5)], None).await;
            let (result, _) = run(&mut source, &mut state, 60_000).await;
            assert!(is_over(result));
            assert_eq!(
                source.recorder.made(),
                [
                    begins(first.rows + 2),
                    Read(1, Some(5)),
                    Read(1, Some(7)),
                    SaveTableRead(3),
                    SaveReadEnd(0x500),
                ]
            );
            assert_eq!(read_of(&source, &state), [first, done(3, 7)]);
        }

        // Ended between the last table and the end of the step.
        let mut source = two_tables(vec![rows(&[1])], vec![rows(&[7])]);
        let mut state = state_with(&source, &[done(10, 9), done(3, 7)], None).await;
        let (result, _) = run(&mut source, &mut state, 60_000).await;
        assert!(is_over(result));
        assert_eq!(source.recorder.made(), [begins(13), SaveReadEnd(0x500)]);
    }

    #[tokio::test(start_paused = true)]
    async fn an_empty_table_is_read_once() {
        let mut source = two_tables(vec![], vec![]);
        let mut state = state_with(&source, &[], None).await;
        let (result, _) = run(&mut source, &mut state, 60_000).await;
        assert!(is_over(result));
        assert_eq!(
            source.recorder.made(),
            [
                begins(0),
                Read(0, None),
                SaveTableRead(0),
                Read(1, None),
                SaveTableRead(0),
                SaveReadEnd(0x500),
            ]
        );
        let empty = Progress {
            done: true,
            ..Progress::default()
        };
        assert_eq!(read_of(&source, &state), [empty.clone(), empty]);
    }

    /// `public."a b"` comes before `public.a` in the state, and after it in the plan.
    #[tokio::test(start_paused = true)]
    async fn rows_and_progress_are_saved_for_the_right_table() {
        let source = |a: &[i64], b: &[i64]| {
            let mut source = two_tables(vec![rows(a)], vec![rows(b)]);
            source.plan = plan(
                &["a", "a b"],
                &[
                    ("one", "select id from a"),
                    ("two", "select id from \"a b\""),
                ],
            );
            source
        };
        let mut first = source(&[1, 2], &[5]);
        let mut state = state_with(&first, &[], None).await;
        let (result, _) = run(&mut first, &mut state, 60_000).await;
        assert!(is_over(result));
        assert_eq!(state.saved().read, [done(1, 5), done(2, 2)]);
        assert_eq!(ids_of(&first, &state).await, [vec![1, 2], vec![5]]);

        // And gone on with for the right one.
        let mut second = source(&[1], &[7]);
        let mut state = state_with(&second, &[done(2, 2), part(3, 6)], None).await;
        assert_eq!(state.saved().read, [part(3, 6), done(2, 2)]);
        let (result, calls) = run(&mut second, &mut state, 60_000).await;
        assert!(is_over(result));
        assert_eq!(calls[..2], [(0, begins(5)), (0, Read(1, Some(6)))]);
        assert_eq!(state.saved().read, [done(4, 7), done(2, 2)]);
    }

    #[tokio::test(start_paused = true)]
    async fn rows_are_saved_about_once_a_second() {
        let reads = vec![
            rows(&[1]),
            pause(400),
            rows(&[2]),
            pause(400),
            rows(&[3]),
            pause(400),
            rows(&[4]),
        ];
        let mut source = source_of(reads);
        let mut state = state_with(&source, &[], None).await;
        let (result, calls) = run(&mut source, &mut state, 60_000).await;
        assert!(is_over(result));
        assert_eq!(
            calls,
            [
                (0, begins(0)),
                (0, Read(0, None)),
                (0, Read(0, Some(1))),
                (400, Read(0, Some(2))),
                (800, Read(0, Some(3))),
                (1200, SaveRead(4)),
                (1200, Read(0, Some(4))),
                (1200, SaveTableRead(4)),
                (1200, SaveReadEnd(0x500)),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn rows_are_saved_as_soon_as_too_many_wait() {
        let mut source = source_of(vec![rows(&[1]), rows(&[2]), rows(&[3]), rows(&[4])]);
        let mut state = state_with(&source, &[], None).await;
        // How much two of them take.
        let table = &mirrored(&source.plan, state.saved())[0];
        let two = batch(&table.shape.table, crate::change::Op::Insert, &[1, 2]);
        Placed::whole(table, two, state.mirrors()).apply(state.mirrors_mut());
        let timings = Timings {
            most_waiting: state.mirrors().waiting(),
            ..Timings::default()
        };
        let mut state = state_with(&source, &[], None).await;
        let (result, _) = run_with(&mut source, &mut state, 60_000, timings).await;
        assert!(is_over(result));
        assert_eq!(
            source.recorder.made(),
            [
                begins(0),
                Read(0, None),
                Read(0, Some(1)),
                SaveRead(2),
                Read(0, Some(2)),
                Read(0, Some(3)),
                SaveRead(4),
                Read(0, Some(4)),
                SaveTableRead(4),
                SaveReadEnd(0x500),
            ]
        );
    }

    /// Whenever a run is killed, the file has the rows that it says it has, and no others.
    #[tokio::test(start_paused = true)]
    async fn rows_are_saved_with_how_far_the_table_is() {
        let slow = |tens: i64| {
            let read = |n: i64| [pause(600), rows(&[tens + n, tens + n + 1])];
            [0, 2, 4, 6].into_iter().flat_map(read).collect()
        };
        let mut source = two_tables(slow(10), slow(20));
        let mut state = state_with(&source, &[], None).await;
        let (result, _) = run(&mut source, &mut state, 60_000).await;
        assert!(is_over(result));
        let files = source.recorder.files();
        let mut seen = Vec::new();
        for file in files {
            let state = state_from(&Recorder::new(), file, None);
            let (read, ids) = (read_of(&source, &state), ids_of(&source, &state).await);
            for ((progress, ids), first) in read.iter().zip(&ids).zip([10, 20]) {
                let has = progress.rows as i64;
                assert_eq!(*ids, Vec::from_iter(first..first + has));
                let after = ids.last().map(|id| part(0, *id).after.unwrap());
                assert_eq!(progress.after, after);
            }
            seen.push(read.iter().map(|table| table.rows).sum::<u64>());
        }
        seen.dedup();
        assert_eq!(seen, [0, 4, 8, 12, 16], "the rows in each file");
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_saves_what_was_read() {
        let mut source = source_of(vec![rows(&[1]), pause(5000), rows(&[2])]);
        let mut state = state_with(&source, &[], None).await;
        let (result, calls) = run(&mut source, &mut state, 300).await;
        assert!(!is_over(result));
        assert_eq!(
            calls,
            [
                (0, begins(0)),
                (0, Read(0, None)),
                (0, Read(0, Some(1))),
                (300, SaveRead(1)),
            ]
        );
        assert_eq!(state.saved().read, [part(1, 1)]);
        assert_eq!(state.saved().first_copy, FirstCopy::Read);
        assert_eq!(ids_of(&source, &state).await, [[1]]);

        // With nothing read since the last save, there is nothing to save.
        let mut source = source_of(vec![pause(5000), rows(&[8])]);
        let mut state = state_with(&source, &[part(5, 7)], None).await;
        let (result, calls) = run(&mut source, &mut state, 300).await;
        assert!(!is_over(result));
        assert_eq!(calls, [(0, begins(5)), (0, Read(0, Some(7)))]);
        assert_eq!(state.saved().read, [part(5, 7)]);
    }

    /// A server that stops answering must not keep the run from stopping.
    #[tokio::test(start_paused = true)]
    async fn a_stop_while_the_step_begins_ends_it() {
        let mut source = source_of(vec![rows(&[1])]);
        source.begin_takes = Duration::from_secs(3600);
        let mut state = state_with(&source, &[], None).await;
        let (result, calls) = run(&mut source, &mut state, 300).await;
        assert!(!is_over(result));
        assert_eq!(calls, [(0, begins(0))]);
    }

    /// A source can need some time to know where it is.
    #[tokio::test(start_paused = true)]
    async fn a_stop_while_the_source_says_where_it_is_keeps_what_was_read() {
        let mut source = source_of(vec![rows(&[1])]);
        source.end_takes = Duration::from_secs(5);
        let mut state = state_with(&source, &[], None).await;
        let (result, calls) = run(&mut source, &mut state, 300).await;
        assert!(!is_over(result));
        assert_eq!(calls.last(), Some(&(0, SaveTableRead(1))));
        assert_eq!(state.saved().first_copy, FirstCopy::Read);

        // The next run only asks that.
        source.end_takes = Duration::ZERO;
        source.recorder.clear();
        assert!(is_over(run(&mut source, &mut state, 60_000).await.0));
        assert_eq!(source.recorder.made(), [begins(1), SaveReadEnd(0x500)]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_full_disk_while_reading_ends_the_run_and_the_next_one_goes_on() {
        let why = "cannot write the state file /srv/slip/state/state.redb: disk full";
        // At the end of a table, about once a second, and at a stop.
        let slow = || vec![rows(&[8]), pause(1500), rows(&[9]), pause(5000)];
        for (reads, stop_ms, read_then) in [
            (vec![rows(&[8])], 60_000, 8),
            (slow(), 60_000, 8),
            (slow(), 300, 8),
        ] {
            let mut source = source_of(reads);
            let mut state = state_with(&source, &[part(5, 7)], Some(Fail::Save)).await;
            let (result, _) = run(&mut source, &mut state, stop_ms).await;
            let Err(EngineError::State(error)) = result else {
                panic!("{result:?}");
            };
            assert_eq!(error.to_string(), why);
            let last = source.recorder.made().pop();
            assert_eq!(last, Some(Read(0, Some(read_then))));
            assert_eq!(state.saved().read, [part(5, 7)]);
            drop(state);

            // There is room again.
            let file = source.recorder.files().pop().unwrap();
            let mut source = source_of(vec![rows(&[8, 9])]);
            let mut state = state_from(&source.recorder, file, None);
            let (result, calls) = run(&mut source, &mut state, 60_000).await;
            assert!(is_over(result));
            assert_eq!(calls[..2], [(0, begins(5)), (0, Read(0, Some(7)))]);
            assert_eq!(state.saved().read, [done(7, 9)]);
            assert_eq!(ids_of(&source, &state).await, [[8, 9]]);
        }
    }

    /// The key's value is the customer's, so the message leaves it out.
    #[tokio::test(start_paused = true)]
    async fn a_last_key_that_is_none_of_the_table_is_t1() {
        let mut source = source_of(vec![rows(&[1])]);
        let before = Progress {
            after: Some("s3cret".into()),
            ..part(5, 7)
        };
        let mut state = state_with(&source, &[before], None).await;
        let (result, calls) = run(&mut source, &mut state, 60_000).await;
        let Err(EngineError::State(error)) = result else {
            panic!("{result:?}");
        };
        assert_eq!(
            error.to_string(),
            "the state file /srv/slip/state/state.redb is damaged: its entry `read` cannot be read. If it is this pipeline's, delete it and start slip-stream again: it then gives the steps to start over."
        );
        assert_eq!(calls, []);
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
    async fn the_destination_is_asked_while_the_source_is_read() {
        // 10 rows were read before this run.
        let mut source = source_of(slow_reads());
        let mut state = state_with(&source, &[part(10, 0)], None).await;
        let (result, calls) = run(&mut source, &mut state, 60_000).await;
        assert!(is_over(result));
        let check = |rows_read| Check(FillStage::Reading { rows_read });
        let asked = calls
            .iter()
            .filter(|(_, call)| matches!(call, Check(_) | Look));
        let asked: Vec<(u64, Call)> = asked.copied().collect();
        assert_eq!(
            asked,
            [
                (12_000, check(14)),
                (12_000, Look),
                (24_000, check(17)),
                (24_000, Look),
            ]
        );
        // with what was read already saved
        let first = calls.iter().position(|call| *call == asked[0]).unwrap();
        assert_eq!(
            calls[first - 1..first + 3],
            [
                (12_000, SaveRead(14)),
                asked[0],
                asked[1],
                (12_000, Read(0, Some(4))),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_side_that_is_gone_ends_the_reading() {
        // The source, and then the destination.
        for source_fails in [true, false] {
            let mut source = source_of(slow_reads());
            let mut dest = FakeDest::new(&source.recorder, None);
            match source_fails {
                true => source.checks = vec![Err(FAILURE)].into(),
                false => dest.found = Err(FAILURE),
            }
            let mut state = state_with(&source, &[], None).await;
            let timings = Timings::default();
            let (result, calls) =
                run_beside(&mut source, &mut dest, &mut state, 60_000, timings).await;
            let (error, last) = match source_fails {
                true => (
                    matches!(result, Err(EngineError::Source(FAILURE))),
                    Check(FillStage::Reading { rows_read: 4 }),
                ),
                false => (
                    matches!(result, Err(EngineError::Destination(FAILURE))),
                    Look,
                ),
            };
            assert!(error, "{result:?}");
            assert_eq!(calls.last(), Some(&(12_000, last)));
            assert_eq!(state.saved().first_copy, FirstCopy::Read);
        }
    }

    #[test]
    fn every_line_reads_as_specified() {
        let table = TableName::parse("public.orders").unwrap();
        let second = label(&table, 1, 3);
        assert_eq!(
            start_line(&second, Some(2000)),
            "reading the rows of public.orders, table 2 of 3: about 2000 rows"
        );
        assert_eq!(
            start_line(&label(&table, 0, 1), None),
            "reading the rows of public.orders, table 1 of 1: its row count is unknown until it is analyzed"
        );
        let room = "the slot holds 12 MB of WAL and can hold 52 MB more";
        // 500 of the 1500 rows are from before this run: they do not count
        // toward its rate
        let pace = Pace {
            did: "read",
            label: &second,
            rows: 1500,
            of: Some(2000),
            this_run: 1000,
            elapsed: Duration::from_millis(12_500),
        };
        assert_eq!(
            pace.line(room),
            "read 1500 of about 2000 rows of public.orders, table 2 of 3, 80 rows a second; the slot holds 12 MB of WAL and can hold 52 MB more"
        );
        let pace = Pace {
            of: None,
            this_run: 1500,
            elapsed: Duration::from_secs(10),
            ..pace
        };
        assert_eq!(
            pace.line(""),
            "read 1500 rows of public.orders, table 2 of 3, 150 rows a second"
        );
    }
}
