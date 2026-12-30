//! Step 2 of the first copy: applies the changes that the source made since the start to the
//! mirrors, until these are right. No model runs, and nothing goes to the destination.

use std::future::Future;
use std::pin::Pin;

use tokio::time::{Instant, sleep_until};

use super::first_copy::ask_both;
use super::rows::{Mirrored, NotPlaced, Placed, RowUnknown};
use super::{EngineError, Saves, Timings, catch_up_line, confirm, log_warnings, save_rest};
use crate::config::TableName;
use crate::dest::Destination;
use crate::fill::FillStage;
use crate::position::Position;
use crate::source::{Source, SourceEvent};
use crate::state::State;

/// Streams the source from the saved position on into the mirrors of `tables`, until they
/// have everything up to `end`. Then saves and confirms where they are, saves that the step is
/// over, and ends the stream. Starts none when the state is there already. False when `stop`
/// or the stream's end came first.
///
/// Positions are saved and confirmed as in `stream`, only that there is no destination to wait
/// for. A stop between two transactions saves the rest. Inside one nothing more is saved, and
/// what the mirrors have of it goes with `state`. After an error a save may run still.
pub(super) async fn catch_up<S: Source, D: Destination>(
    source: &mut S,
    dest: &mut D,
    state: &mut State,
    tables: &[Mirrored],
    end: Position,
    timings: Timings,
    stop: Pin<&mut impl Future<Output = ()>>,
) -> Result<bool, EngineError<S::Error, D::Error>> {
    let is_current = state.saved().position >= end && state.mirrors().marks().is_empty();
    if !is_current && !replay(source, dest, state, tables, end, timings, stop).await? {
        return Ok(false);
    }
    state.caught_up().await.map_err(EngineError::State)?;
    if !is_current {
        source.stop().await.map_err(EngineError::Source)?;
    }
    eprintln!(
        "info: the mirrors are current at {}; writing the copies",
        source.show(state.saved().position)
    );
    Ok(true)
}

/// The stream itself, which it does not end. True once everything up to `end` is saved and
/// confirmed.
async fn replay<S: Source, D: Destination>(
    source: &mut S,
    dest: &mut D,
    state: &mut State,
    tables: &[Mirrored],
    end: Position,
    timings: Timings,
    mut stop: Pin<&mut impl Future<Output = ()>>,
) -> Result<bool, EngineError<S::Error, D::Error>> {
    let saved = state.saved().position;
    tokio::select! {
        biased;
        () = &mut stop => return Ok(false),
        started = source.start(saved) => started.map_err(EngineError::Source)?,
    }
    let mut saves = Saves::new(timings.confirm_every);
    // The end of the last transaction, or a later position between two that the source
    // reported.
    let mut processed = saved;
    // Where the open transaction is placed, if there is one.
    let mut txn: Option<Position> = None;
    let mut report_at = Instant::now() + timings.report_every;
    loop {
        if txn.is_none() && processed >= end {
            confirm(source, state.save_done().await)?;
            save_rest(source, state, processed).await?;
            return Ok(true);
        }
        // Then nothing more is read until the save is done. Inside a transaction that would
        // never end: it is saved only as a whole.
        let is_full = txn.is_none() && state.mirrors().waiting() >= timings.most_waiting;
        if is_full && !state.is_saving() {
            saves.begin(source, state, processed);
        }
        let save_at = match txn {
            Some(_) => None,
            None => saves.at(state, processed),
        };
        tokio::select! {
            biased;
            () = &mut stop => return stopped(source, state, processed, txn).await,
            saved = state.save_done(), if state.is_saving() => confirm(source, saved)?,
            () = sleep_until(save_at.unwrap_or(report_at)), if save_at.is_some() => {
                saves.begin(source, state, processed);
            }
            () = sleep_until(report_at) => {
                let report = ask_both(source, dest, FillStage::MirrorsCatchUp).await?;
                let (at, end) = (source.show(processed), source.show(end));
                eprintln!("info: {}", catch_up_line(&at, &end, &report.status));
                log_warnings(&report);
                report_at = Instant::now() + timings.report_every;
            }
            event = source.next(), if !is_full => {
                let Some(event) = event.map_err(EngineError::Source)? else {
                    return stopped(source, state, processed, txn).await;
                };
                // The state has all of a transaction that is placed before its position, as
                // `stream` says.
                let new_at = txn.filter(|commit| *commit >= saved);
                match event {
                    SourceEvent::Begin { commit, .. } => txn = Some(commit),
                    SourceEvent::Changes(changes) => {
                        if let Some(commit) = new_at {
                            let table = table_of(tables, &changes.batch.table);
                            let placed = Placed::of(table, changes, state.mirrors()).await;
                            let placed = placed.map_err(|error| match error {
                                NotPlaced::State(error) => EngineError::State(error),
                                NotPlaced::Unknown => EngineError::Row(RowUnknown {
                                    table: table.shape.table.clone(),
                                    at: source.show(commit),
                                }),
                            })?;
                            placed.apply(state.mirrors_mut());
                        }
                    }
                    SourceEvent::Truncate { table } => {
                        if new_at.is_some() {
                            let place = table_of(tables, &table).place;
                            state.mirrors_mut().truncate(place);
                        }
                    }
                    SourceEvent::Commit { end, .. } => {
                        processed = processed.max(end);
                        txn = None;
                    }
                    SourceEvent::Progress { position } => {
                        if txn.is_none() {
                            processed = processed.max(position);
                        }
                    }
                }
            }
        }
    }
}

/// The end of a stream that did not come to its end: the save that runs is waited for and
/// confirmed. Then, between two transactions, the rest is saved and confirmed. Inside one,
/// `txn`, nothing more: the mirrors have a part of it.
async fn stopped<S: Source, D>(
    source: &mut S,
    state: &mut State,
    processed: Position,
    txn: Option<Position>,
) -> Result<bool, EngineError<S::Error, D>> {
    confirm(source, state.save_done().await)?;
    if txn.is_none() {
        save_rest(source, state, processed).await?;
    }
    Ok(false)
}

fn table_of<'a>(tables: &'a [Mirrored], name: &TableName) -> &'a Mirrored {
    let mut tables = tables.iter();
    tables
        .find(|table| table.shape.table == *name)
        .expect("a source sends changes to the plan's tables only")
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::super::fake::*;
    use super::super::rows::mirrored;
    use super::*;
    use crate::change::{
        ChangeBatch, ChangeBatchBuilder, ColumnSpec, Op, SourceChanges, ValueKind, ValueRef,
    };
    use crate::model::plan_over;
    use crate::position::at;
    use crate::source::TableShape;
    use crate::state::FirstCopy;
    use Call::*;
    use Op::{Delete, Insert, Upsert};

    type Outcome = (
        Result<bool, EngineError<FakeError, FakeError>>,
        Vec<(u64, Call)>,
    );

    /// A row's id and its `n`.
    type Row = (i64, i64);

    /// `(id bigint, n bigint)` under this name.
    fn shape(table: &str) -> TableShape {
        let column = |name: &str| ColumnSpec {
            name: name.to_string(),
            kind: ValueKind::Int64,
            size: None,
            source_type: None,
        };
        TableShape {
            table: TableName::parse(table).unwrap(),
            columns: vec![column("id"), column("n")],
            key: vec![0],
        }
    }

    fn batch_of(table: &str, rows: &[(Op, i64, Option<i64>)]) -> ChangeBatch {
        let shape = shape(table);
        let mut batch = ChangeBatchBuilder::new(&shape.columns, &shape.key);
        for (op, id, n) in rows {
            batch.push(
                *op,
                &[ValueRef::Int(*id), n.map_or(ValueRef::Null, ValueRef::Int)],
            );
        }
        batch.finish(&shape.table)
    }

    /// One change of a table.
    fn change(table: &str, op: Op, id: i64, n: i64) -> Step {
        let n = (op != Delete).then_some(n);
        Step::Event(SourceEvent::Changes(SourceChanges {
            batch: batch_of(table, &[(op, id, n)]),
            omitted: Vec::new(),
        }))
    }

    /// The same without the value of `n`.
    fn left_out(table: &str, id: i64) -> Step {
        Step::Event(SourceEvent::Changes(SourceChanges {
            batch: batch_of(table, &[(Upsert, id, None)]),
            omitted: vec![(0, 1)],
        }))
    }

    fn truncated(table: &str) -> Step {
        let table = TableName::parse(table).unwrap();
        Step::Event(SourceEvent::Truncate { table })
    }

    /// A transaction that writes this row of a.
    fn sets(commit_at: u64, id: i64, n: i64, end: u64) -> [Step; 3] {
        [begin(commit_at), change("a", Upsert, id, n), commit(end)]
    }

    /// A source at 0x100 with the tables a and b, that streams `script`. Two models read a,
    /// and one cannot compute any row.
    fn source_of(script: Vec<Step>) -> FakeSource {
        let mut source = FakeSource::new(&Recorder::new(), 0x100);
        let models = [
            ("a_all", "select id, n from a"),
            ("a_none", "select id, 1 / (id - id) as x from a"),
            ("b_all", "select id, n from b"),
        ];
        source.plan = plan_over(vec![shape("a"), shape("b")], &models);
        source.script = script.into();
        source
    }

    /// The state of a pipeline that has read these rows of its two tables, and whose mirrors
    /// are right at `end`. It is saved at 0x100.
    async fn state_of(source: &FakeSource, rows: [&[Row]; 2], end: u64) -> State {
        let mut state = state_at(source, 0x100, None).await;
        let tables = mirrored(&source.plan, state.saved());
        for ((table, name), rows) in tables.iter().zip(["a", "b"]).zip(rows) {
            let rows: Vec<_> = rows.iter().map(|(id, n)| (Insert, *id, Some(*n))).collect();
            read_rows(&mut state, table, batch_of(name, &rows)).await;
        }
        state.read_ended(at(end)).await.unwrap();
        source.recorder.clear();
        state
    }

    /// The rows in the mirrors of a and b, once everything is saved.
    async fn rows_of(source: &FakeSource, state: &State) -> [Vec<Row>; 2] {
        let mut found = [Vec::new(), Vec::new()];
        for (table, found) in mirrored(&source.plan, state.saved()).iter().zip(&mut found) {
            let rows = mirror_of(state, table).await;
            let int = |column, row| match rows.value(column, row) {
                ValueRef::Int(n) => n,
                other => panic!("every value is a number, not {other:?}"),
            };
            found.extend((0..rows.num_rows()).map(|row| (int(0, row), int(1, row))));
        }
        found
    }

    /// Catches up with the default timings, until `stop_ms` has passed.
    async fn run(source: &mut FakeSource, state: &mut State, stop_ms: u64) -> Outcome {
        let mut dest = FakeDest::new(&source.recorder, None);
        run_beside(source, &mut dest, state, stop_ms, Timings::default()).await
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
        let result = run_until(source, dest, state, timings, stop).await;
        (result, recorder.calls())
    }

    async fn run_until(
        source: &mut FakeSource,
        dest: &mut FakeDest,
        state: &mut State,
        timings: Timings,
        stop: Pin<&mut impl Future<Output = ()>>,
    ) -> Result<bool, EngineError<FakeError, FakeError>> {
        let tables = mirrored(&source.plan, state.saved());
        let FirstCopy::CatchUp { end, .. } = state.saved().first_copy else {
            panic!("the state is in step 2");
        };
        catch_up(source, dest, state, &tables, end, timings, stop).await
    }

    fn is_over(result: Result<bool, EngineError<FakeError, FakeError>>) -> bool {
        result.unwrap_or_else(|error| panic!("catching up failed: {error:?}"))
    }

    #[tokio::test(start_paused = true)]
    async fn changes_are_replayed_over_the_rows_read() {
        let script = vec![
            begin(0x100),
            // no read found this row: it was deleted before
            change("a", Upsert, 1, 10),
            change("a", Insert, 2, 20),
            // a read found it as it is after the next transaction
            change("a", Upsert, 3, 30),
            change("a", Delete, 4, 0),
            commit(0x180),
            begin(0x200),
            change("a", Delete, 1, 0),
            change("a", Upsert, 3, 31),
            // b was read before this, and the row after it as well
            change("b", Insert, 8, 80),
            truncated("b"),
            change("b", Insert, 7, 71),
            commit(0x280),
        ];
        let mut source = source_of(script);
        let read: [&[Row]; 2] = [&[(3, 31), (5, 50)], &[(6, 60), (7, 70)]];
        let mut state = state_of(&source, read, 0x280).await;
        assert!(is_over(run(&mut source, &mut state, 60_000).await.0));
        assert_eq!(state.saved().first_copy, FirstCopy::Write);
        assert_eq!(state.saved().position, at(0x280));
        assert_eq!(
            rows_of(&source, &state).await,
            [vec![(2, 20), (3, 31), (5, 50)], vec![(7, 71)]]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn nothing_reaches_a_model_or_the_destination() {
        let mut script: Vec<Step> = sets(0x100, 1, 10, 0x180).into();
        script.extend([begin(0x180), truncated("a"), commit(0x200)]);
        let mut source = source_of(script);
        let mut state = state_of(&source, [&[], &[]], 0x200).await;
        // The model `a_none` could not compute the row.
        let (result, calls) = run(&mut source, &mut state, 60_000).await;
        assert!(is_over(result));
        assert_eq!(
            calls,
            [
                (0, Start(0x100)),
                (0, Save(0x180)),
                (0, Confirm(0x180)),
                (0, Save(0x200)),
                (0, Confirm(0x200)),
                (0, SaveCaughtUp),
                (0, Stop),
            ]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_end_that_is_reached_already_starts_no_stream() {
        for end in [0x100, 0x80] {
            let mut source = source_of(sets(0x100, 1, 10, 0x180).into());
            let mut state = state_of(&source, [&[(1, 1)], &[]], end).await;
            let (result, calls) = run(&mut source, &mut state, 60_000).await;
            assert!(is_over(result));
            assert_eq!(calls, [(0, SaveCaughtUp)]);
            assert_eq!(state.saved().first_copy, FirstCopy::Write);
            assert_eq!(rows_of(&source, &state).await, [vec![(1, 1)], vec![]]);
        }
    }

    /// The end is where the source's WAL ended, so it need not be a transaction's: the first
    /// position at or past it counts, but only between two transactions.
    #[tokio::test(start_paused = true)]
    async fn the_end_is_reached_by_a_commit_or_between_two() {
        for (last, reached) in [
            (vec![progress(0x2F0), progress(0x300)], 0x300),
            (vec![progress(0x380)], 0x380),
            (sets(0x200, 2, 20, 0x300).into(), 0x300),
            (sets(0x200, 2, 20, 0x380).into(), 0x380),
            (
                vec![
                    begin(0x200),
                    progress(0x300),
                    wait(500),
                    change("a", Insert, 2, 20),
                    commit(0x2F0),
                    progress(0x310),
                ],
                0x310,
            ),
        ] {
            let mut script: Vec<Step> = sets(0x100, 1, 10, 0x200).into();
            script.extend(last);
            // This one is step 4's.
            script.extend(sets(0x400, 3, 30, 0x480));
            let mut source = source_of(script);
            let mut state = state_of(&source, [&[], &[]], 0x300).await;
            let (result, calls) = run(&mut source, &mut state, 60_000).await;
            assert!(is_over(result));
            assert_eq!(state.saved().position, at(reached));
            let calls: Vec<Call> = calls.into_iter().map(|(_, call)| call).collect();
            let end = [Save(reached), Confirm(reached), SaveCaughtUp, Stop];
            assert!(calls.ends_with(&end), "{calls:?}");
            let [a, _] = rows_of(&source, &state).await;
            assert!(!a.contains(&(3, 30)), "{a:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn what_the_state_has_already_is_skipped() {
        let script = [
            sets(0x20, 1, 10, 0x80).into(),
            // ended where the state is, with a truncate and a value that nobody knows
            vec![begin(0x90), left_out("a", 9), truncated("a"), commit(0x100)],
            sets(0x100, 2, 20, 0x200).into(),
        ];
        let script: Vec<Step> = script.into_iter().flatten().collect();
        let mut source = source_of(script);
        let mut state = state_of(&source, [&[(5, 50)], &[]], 0x200).await;
        assert!(is_over(run(&mut source, &mut state, 60_000).await.0));
        assert_eq!(
            rows_of(&source, &state).await,
            [vec![(2, 20), (5, 50)], vec![]]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn each_save_is_confirmed() {
        let mut script: Vec<Step> = sets(0x100, 1, 10, 0x110).into();
        for n in 1..=5 {
            let end = 0x100 + 0x10 * n;
            script.push(wait(450));
            script.extend(sets(end, 1, 10 + n as i64, end + 0x10));
        }
        // One comes due inside a transaction, and waits for its end.
        script.extend([
            begin(0x160),
            change("a", Upsert, 2, 20),
            wait(1000),
            commit(0x170),
            wait(300),
            progress(0x200),
        ]);
        let mut source = source_of(script);
        let mut state = state_of(&source, [&[], &[]], 0x200).await;
        let (result, calls) = run(&mut source, &mut state, 60_000).await;
        assert!(is_over(result));
        assert_eq!(
            calls,
            [
                (0, Start(0x100)),
                (0, Save(0x110)),
                (0, Confirm(0x110)),
                (1000, Save(0x130)),
                (1000, Confirm(0x130)),
                (2000, Save(0x150)),
                (2000, Confirm(0x150)),
                (3250, Save(0x170)),
                (3250, Confirm(0x170)),
                (3550, Save(0x200)),
                (3550, Confirm(0x200)),
                (3550, SaveCaughtUp),
                (3550, Stop),
            ]
        );
    }

    /// Whenever a run is killed, the mirrors are the tables as of the saved position, for rows
    /// that were there already.
    #[tokio::test(start_paused = true)]
    async fn rows_are_saved_with_the_position_that_has_them() {
        let mut script = Vec::new();
        for n in 0..6 {
            let end = 0x110 + 0x10 * n;
            script.extend([
                begin(end - 0x10),
                change("a", Upsert, 1, n as i64),
                wait(300),
                change("b", Upsert, 1, n as i64),
                commit(end),
                wait(200),
            ]);
        }
        let mut source = source_of(script);
        let read: [&[Row]; 2] = [&[(1, -1)], &[(1, -1)]];
        let mut state = state_of(&source, read, 0x160).await;
        assert!(is_over(run(&mut source, &mut state, 60_000).await.0));
        let mut seen = Vec::new();
        for file in source.recorder.files() {
            let state = state_from(&Recorder::new(), file, None);
            if state.saved().first_copy == FirstCopy::Read {
                continue;
            }
            let position = number_of(state.saved().position);
            let n = (position as i64 - 0x110) / 0x10;
            let expected = if position == 0x100 { -1 } else { n };
            let rows = vec![(1, expected)];
            assert_eq!(rows_of(&source, &state).await, [rows.clone(), rows]);
            seen.push(position);
        }
        seen.dedup();
        assert_eq!(seen, [0x100, 0x110, 0x130, 0x150, 0x160]);
    }

    /// Runs `script` while each save of a position waits for `test` to let it go, until
    /// `stop` was called. For real time: a paused clock stands still while a save runs.
    async fn hold_saves(
        script: Vec<Step>,
        end: u64,
        timings: Timings,
        stop: Call,
        test: impl AsyncFnOnce(&Recorder, &Gate),
    ) -> (
        Result<bool, EngineError<FakeError, FakeError>>,
        FakeSource,
        State,
    ) {
        let mut source = source_of(script);
        source.waits_for_saves = false;
        let (mut state, gate) = held_state_at(&source, 0x100).await;
        state.read_ended(at(end)).await.unwrap();
        source.recorder.clear();
        let recorder = source.recorder.clone();
        let mut dest = FakeDest::new(&recorder, None);
        let result = {
            let stop = std::pin::pin!(recorder.comes(stop));
            let ran = run_until(&mut source, &mut dest, &mut state, timings, stop);
            let both = async { tokio::join!(ran, test(&recorder, &gate)) };
            let both = tokio::time::timeout(2 * LIMIT, both).await;
            both.expect("the step does not end").0
        };
        (result, source, state)
    }

    /// Long enough for a step that reads on to be found out.
    const A_WHILE: Duration = Duration::from_millis(50);

    /// How much the rows of `count` changes take while they wait.
    async fn waiting(count: i64) -> usize {
        let source = source_of(vec![]);
        let mut state = state_at(&source, 0x100, None).await;
        let table = &mirrored(&source.plan, state.saved())[0];
        let rows: Vec<_> = (1..=count).map(|id| (Insert, id, Some(id))).collect();
        Placed::whole(table, batch_of("a", &rows), state.mirrors()).apply(state.mirrors_mut());
        state.mirrors().waiting()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn it_stops_reading_while_too_much_waits() {
        let mut script = Vec::new();
        for id in 1..=5 {
            let end = 0x100 + 0x10 * id;
            script.extend(sets(end - 0x10, id as i64, 0, end));
            script.push(match id {
                1 => after(BeginSave(0x110)),
                _ => Step::Note(id),
            });
        }
        let timings = Timings {
            most_waiting: waiting(3).await,
            confirm_every: Duration::from_secs(3600),
            ..Timings::default()
        };
        let test = async |recorder: &Recorder, gate: &Gate| {
            // The row of the save that runs counts too, so the third is the last one.
            recorder.comes(Note(2)).await;
            tokio::time::sleep(A_WHILE).await;
            assert_eq!(recorder.made(), [Start(0x100), BeginSave(0x110), Note(2)]);
            // Once it is saved there is room for one more. Then another save begins, though
            // none is due for an hour.
            gate.open();
            recorder.comes(BeginSave(0x140)).await;
            tokio::time::sleep(A_WHILE).await;
            assert_eq!(
                recorder.made()[3..],
                [Save(0x110), Confirm(0x110), Note(3), BeginSave(0x140)]
            );
            gate.open();
            // and the last one at the end
            gate.open();
        };
        let never = Look;
        let (result, source, state) = hold_saves(script, 0x150, timings, never, test).await;
        assert!(is_over(result));
        assert_eq!(state.saved().position, at(0x150));
        let [a, _] = rows_of(&source, &state).await;
        assert_eq!(a, [(1, 0), (2, 0), (3, 0), (4, 0), (5, 0)]);
    }

    /// It can be saved only once it has ended, so nothing holds it up before that.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_transaction_past_the_limit_is_read_to_its_end() {
        let mut script = vec![begin(0x100)];
        script.extend((1..=9).map(|id| change("a", Insert, id, id)));
        script.extend([Step::Note(1), commit(0x200), Step::Note(2)]);
        script.extend(sets(0x200, 10, 10, 0x300));
        let timings = Timings {
            most_waiting: waiting(2).await,
            confirm_every: Duration::from_secs(3600),
            ..Timings::default()
        };
        let test = async |recorder: &Recorder, gate: &Gate| {
            recorder.comes(BeginSave(0x200)).await;
            tokio::time::sleep(A_WHILE).await;
            assert_eq!(recorder.made(), [Start(0x100), Note(1), BeginSave(0x200)]);
            gate.open();
            gate.open();
        };
        let never = Look;
        let (result, source, state) = hold_saves(script, 0x300, timings, never, test).await;
        assert!(is_over(result));
        let [a, _] = rows_of(&source, &state).await;
        assert_eq!(a, Vec::from_iter((1..=10).map(|id| (id, id))));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stop_waits_for_the_running_save_and_saves_the_rest() {
        // Between two transactions, and inside one, of which nothing is saved.
        for inside in [false, true] {
            let mut script: Vec<Step> = sets(0x100, 1, 10, 0x200).into();
            script.push(after(BeginSave(0x200)));
            script.extend(sets(0x200, 1, 11, 0x300));
            if inside {
                script.extend([begin(0x300), change("a", Upsert, 1, 12)]);
            }
            script.push(Step::Note(1));
            let test = async |recorder: &Recorder, gate: &Gate| {
                recorder.comes(Note(1)).await;
                tokio::time::sleep(A_WHILE).await;
                assert_eq!(recorder.made().last(), Some(&Note(1)));
                gate.open();
                gate.open();
            };
            let timings = Timings::default();
            let (result, source, state) = hold_saves(script, 0x900, timings, Note(1), test).await;
            assert!(!is_over(result));
            assert!(!state.is_saving());
            let mut expected = vec![
                Start(0x100),
                BeginSave(0x200),
                Note(1),
                Save(0x200),
                Confirm(0x200),
            ];
            if !inside {
                expected.extend([BeginSave(0x300), Save(0x300), Confirm(0x300)]);
            }
            assert_eq!(source.recorder.made(), expected);
            // What a run finds that goes on from there.
            let file = source.recorder.files().pop().unwrap();
            let state = state_from(&Recorder::new(), file, None);
            let (position, n) = if inside { (0x200, 10) } else { (0x300, 11) };
            assert_eq!(state.saved().position, at(position));
            assert_eq!(rows_of(&source, &state).await, [vec![(1, n)], vec![]]);
        }
    }

    /// The source's stream ends for good only in tests. Then nobody knows the rest.
    #[tokio::test(start_paused = true)]
    async fn the_streams_end_is_like_a_stop() {
        let mut script: Vec<Step> = sets(0x100, 1, 10, 0x200).into();
        script.push(Step::End);
        let mut source = source_of(script);
        let mut state = state_of(&source, [&[], &[]], 0x300).await;
        let (result, calls) = run(&mut source, &mut state, 60_000).await;
        assert!(!is_over(result));
        assert_eq!(calls.last(), Some(&(0, Confirm(0x200))));
    }

    /// A server that stops answering must not keep the run from stopping.
    #[tokio::test(start_paused = true)]
    async fn a_stop_while_the_source_starts_ends_it() {
        let mut source = source_of(vec![]);
        source.start_takes = Duration::from_secs(3600);
        let mut state = state_of(&source, [&[], &[]], 0x300).await;
        let (result, calls) = run(&mut source, &mut state, 300).await;
        assert!(!is_over(result));
        assert_eq!(calls, [(0, Start(0x100))]);
    }

    /// The source always has its next event ready. A save, a progress line, and a stop get
    /// their turn all the same.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_source_without_a_pause_holds_nothing_up() {
        let hour = Duration::from_secs(3600);
        for (what, is_there, stop_after) in [
            (
                "a save",
                (|call| matches!(call, Save(_))) as fn(&Call) -> bool,
                hour,
            ),
            ("a progress line", |call| matches!(call, Check(_)), hour),
            ("a stop", |_| false, Duration::from_millis(20)),
        ] {
            let recorder = Recorder::new();
            let mut source = FakeSource::new(&recorder, 0x100);
            source.waits_for_saves = false;
            let give_up = Instant::now() + LIMIT;
            source.script = [Step::ReadyUntil {
                from: 0x100,
                is_there,
                give_up,
            }]
            .into();
            let mut state = read_state_at(&source, 0x100, &[&[]], 1 << 60).await;
            let mut dest = FakeDest::new(&recorder, None);
            let timings = Timings {
                report_every: Duration::from_millis(1),
                ..Timings::default()
            };
            let stop = std::pin::pin!(tokio::time::sleep(stop_after));
            let result = run_until(&mut source, &mut dest, &mut state, timings, stop).await;
            assert!(!is_over(result));
            assert!(Instant::now() < give_up, "{what} did not get its turn");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn both_sides_are_asked_with_each_progress_line() {
        // Also inside a transaction.
        let script = vec![
            begin(0x100),
            change("a", Insert, 1, 10),
            wait(15_000),
            commit(0x200),
            wait(8_000),
            progress(0x300),
        ];
        let check = Check(FillStage::MirrorsCatchUp);
        let mut source = source_of(script);
        let mut state = state_of(&source, [&[], &[]], 0x300).await;
        let (result, calls) = run(&mut source, &mut state, 60_000).await;
        assert!(is_over(result));
        let asked = calls
            .iter()
            .filter(|(_, call)| matches!(call, Check(_) | Look));
        let asked: Vec<(u64, Call)> = asked.copied().collect();
        assert_eq!(
            asked,
            [
                (10_000, check),
                (10_000, Look),
                (20_000, check),
                (20_000, Look),
            ]
        );

        for source_fails in [true, false] {
            let mut source = source_of(vec![]);
            let mut dest = FakeDest::new(&source.recorder, None);
            match source_fails {
                true => source.checks = vec![Err(FAILURE)].into(),
                false => dest.found = Err(FAILURE),
            }
            let mut state = state_of(&source, [&[], &[]], 0x300).await;
            let timings = Timings::default();
            let (result, calls) =
                run_beside(&mut source, &mut dest, &mut state, 60_000, timings).await;
            let (error, last) = match source_fails {
                true => (matches!(result, Err(EngineError::Source(FAILURE))), check),
                false => (
                    matches!(result, Err(EngineError::Destination(FAILURE))),
                    Look,
                ),
            };
            assert!(error, "{result:?}");
            assert_eq!(calls.last(), Some(&(10_000, last)));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_value_left_out_is_the_mirrors_or_ends_the_run() {
        let script = vec![
            begin(0x100),
            left_out("a", 1),
            commit(0x180),
            begin(0x1F0),
            left_out("a", 2),
            commit(0x200),
        ];
        let mut source = source_of(script);
        let mut state = state_of(&source, [&[(1, 10)], &[]], 0x300).await;
        let (result, calls) = run(&mut source, &mut state, 60_000).await;
        let Err(EngineError::Row(error)) = result else {
            panic!("{result:?}");
        };
        assert_eq!(error.table.to_string(), "public.a");
        assert_eq!(error.at, "at 0x1F0");
        assert_eq!(calls.last(), Some(&(0, Confirm(0x180))));
        assert_eq!(rows_of(&source, &state).await, [vec![(1, 10)], vec![]]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_save_ends_it_and_confirms_nothing() {
        // On the way, and at the end.
        for script in [
            sets(0x100, 1, 10, 0x200).into(),
            sets(0x100, 1, 10, 0x300).into(),
        ] {
            let mut source = source_of(script);
            drop(state_of(&source, [&[], &[]], 0x300).await);
            let file = source.recorder.files().pop().unwrap();
            let mut state = state_from(&source.recorder, file, Some(Fail::Save));
            let (result, calls) = run(&mut source, &mut state, 60_000).await;
            let Err(EngineError::State(error)) = result else {
                panic!("{result:?}");
            };
            assert_eq!(
                error.to_string(),
                "cannot write the state file /srv/slip/state/state.redb: disk full"
            );
            assert_eq!(calls, [(0, Start(0x100))]);
        }
    }
}
