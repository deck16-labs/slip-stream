//! Step 2 of the first copy: applies the changes that the source made since the start to the
//! mirrors, until these are right. No model runs, and nothing goes to the destination.
//!
//! A source leaves out a large value that did not change. When the row's key changed
//! meanwhile, the mirror may not have it, or have another row's under the old key. Such a
//! value is marked missing. The step goes in rounds: once the mirrors have everything up to
//! their end, every row without a mark is exact. Then those with one are read again by their
//! keys, and the source says where the next round ends. Until that end, a row that was read
//! again can have a value that is newer than the rest of it, or another row's. When there is
//! too much to read, some rows keep their marks and are read in the next round.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;

use bytes::Bytes;
use tokio::time::{Instant, sleep_until};

use super::first_copy::ask_both;
use super::rows::{Filling, Mirrored, Mismatch, Placed, RowUnknown, table_of};
use super::{EngineError, Saves, Timings, catch_up_line, confirm, log_warnings, save_rest};
use crate::dest::Destination;
use crate::fill::FillStage;
use crate::position::Position;
use crate::source::{READ_AGAIN, Source, SourceEvent, TransactionId};
use crate::state::mirrors::{Mark, Mirrors};
use crate::state::{FirstCopy, State};

/// Streams the source from the saved position on into the mirrors of `tables`, until they
/// have everything up to the end of the step and no row has a missing value. Then saves and
/// confirms where they are, saves that the step is over, and ends the stream. Starts none
/// when the state is there already. False when `stop` or the stream's end came first.
///
/// Positions are saved and confirmed as in `stream`, only that there is no destination to wait
/// for. A stop between two transactions saves the rest. Inside one nothing more is saved, and
/// what the mirrors have of it goes with `state`. A stop while rows are read again keeps none
/// that this round has read. After an error a save may run still.
pub(super) async fn catch_up<S: Source, D: Destination>(
    source: &mut S,
    dest: &mut D,
    state: &mut State,
    tables: &[Mirrored],
    timings: Timings,
    stop: Pin<&mut impl Future<Output = ()>>,
) -> Result<bool, EngineError<S::Error, D::Error>> {
    let (end, _) = round_of(state);
    let is_current = state.saved().position >= end && state.mirrors().marks().is_empty();
    if !is_current && !replay(source, dest, state, tables, timings, stop).await? {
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

/// Where this round ends, and its number.
fn round_of(state: &State) -> (Position, u32) {
    match state.saved().first_copy {
        FirstCopy::CatchUp { end, round } => (end, round),
        _ => panic!("the state is not in step 2"),
    }
}

/// The stream itself, which it does not end. True once everything up to the end of the last
/// round is saved and confirmed.
async fn replay<S: Source, D: Destination>(
    source: &mut S,
    dest: &mut D,
    state: &mut State,
    tables: &[Mirrored],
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
    // Where the open transaction is placed and what the source calls it, if there is one.
    let mut txn: Option<(Position, TransactionId)> = None;
    // The rows that the last round asked for, each with the transaction that its mark had. After
    // a restart nobody knows them.
    let mut asked = BTreeMap::new();
    let mut report_at = Instant::now() + timings.report_every;
    loop {
        let (end, round) = round_of(state);
        if txn.is_none() && processed >= end {
            confirm(source, state.save_done().await)?;
            save_rest(source, state, processed).await?;
            if state.mirrors().marks().is_empty() {
                return Ok(true);
            }
            if let Some(table) = unexplained(state, tables, &asked) {
                return Err(EngineError::Row(RowUnknown {
                    table: table.shape.table.clone(),
                    why: Mismatch::NotAtTheSource,
                    at: source.show(end),
                }));
            }
            let stop = stop.as_mut();
            let read = read_again(source, dest, state, tables, &mut report_at, timings, stop);
            match read.await? {
                Some(rows) => asked = rows,
                None => return Ok(false),
            }
            continue;
        }
        // Then nothing more is read until the save is done. Inside a transaction that would
        // never end: it is saved only as a whole.
        let is_full = txn.is_none() && timings.is_full(state.mirrors());
        if is_full && !state.is_saving() {
            saves.begin(source, state, processed);
        }
        let save_at = match txn {
            Some(_) => None,
            None => saves.at(state, processed),
        };
        tokio::select! {
            biased;
            () = &mut stop => return stopped(source, state, processed, txn.is_some()).await,
            saved = state.save_done(), if state.is_saving() => confirm(source, saved)?,
            () = sleep_until(save_at.unwrap_or(report_at)), if save_at.is_some() => {
                saves.begin(source, state, processed);
            }
            () = sleep_until(report_at) => {
                report(source, dest, processed, end).await?;
                report_at = Instant::now() + timings.report_every;
            }
            event = source.next(), if !is_full => {
                let Some(event) = event.map_err(EngineError::Source)? else {
                    return stopped(source, state, processed, txn.is_some()).await;
                };
                // The state has all of a transaction that is placed before its position, as
                // `stream` says.
                let new = txn.as_ref().filter(|(commit, _)| *commit >= saved);
                match event {
                    SourceEvent::Begin { commit, id, .. } => txn = Some((commit, id)),
                    SourceEvent::Changes(changes) => {
                        if let Some((commit, by)) = new {
                            let table = table_of(tables, &changes.batch.table);
                            let filling = Filling::CatchingUp { round, by };
                            let placed = Placed::of(table, changes, filling, state.mirrors());
                            let placed = placed.await;
                            let placed = placed
                                .map_err(|error| error.error(table, || source.show(*commit)))?;
                            placed.apply(state.mirrors_mut());
                        }
                    }
                    SourceEvent::Truncate { table } => {
                        if new.is_some() {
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

/// Asks both sides, and logs how far this round is.
async fn report<S: Source, D: Destination>(
    source: &mut S,
    dest: &mut D,
    processed: Position,
    end: Position,
) -> Result<(), EngineError<S::Error, D::Error>> {
    let report = ask_both(source, dest, FillStage::MirrorsCatchUp).await?;
    let (at, end) = (source.show(processed), source.show(end));
    eprintln!("info: {}", catch_up_line(&at, &end, &report.status));
    log_warnings(&report);
    Ok(())
}

/// The end of a stream that did not come to its end: the save that runs is waited for and
/// confirmed. Then, between two transactions, the rest is saved and confirmed. Inside one
/// nothing more: the mirrors have a part of it.
async fn stopped<S: Source, D>(
    source: &mut S,
    state: &mut State,
    processed: Position,
    in_txn: bool,
) -> Result<bool, EngineError<S::Error, D>> {
    confirm(source, state.save_done().await)?;
    if !in_txn {
        save_rest(source, state, processed).await?;
    }
    Ok(false)
}

/// A table with a row that was not there when the last round asked for the rows `asked`, and
/// that no change since was about. Then the source does not send every change, and to ask
/// again would never end.
fn unexplained<'a>(
    state: &State,
    tables: &'a [Mirrored],
    asked: &BTreeMap<Bytes, TransactionId>,
) -> Option<&'a Mirrored> {
    let is_as_asked = |(name, mark): (&Bytes, &Mark)| asked.get(name) == Some(&mark.changed_by);
    let mut tables = tables.iter();
    tables.find(|table| state.mirrors().marks_of(table.place).any(is_as_asked))
}

/// Reads the rows with a mark again, takes their missing values, and saves them with the end
/// of the next round. Only once the mirrors have everything up to the end of this one, and
/// that is saved and confirmed: a transaction that the source waits for may itself wait for
/// slip-stream to have it. A progress line that is due at `report_at` comes between two reads.
///
/// All that is read is in memory until it is saved. So the round ends with the read that brings
/// it to `most_waiting`, and the other rows keep their marks. Gives the rows that it asked for,
/// each with the transaction that its mark had, or `None` when `stop` came first.
///
/// The mirrors stay as they are until the reads are over, so that no stop and no error leaves
/// a value there that a save would write with the old end.
async fn read_again<S: Source, D: Destination>(
    source: &mut S,
    dest: &mut D,
    state: &mut State,
    tables: &[Mirrored],
    report_at: &mut Instant,
    timings: Timings,
    mut stop: Pin<&mut impl Future<Output = ()>>,
) -> Result<Option<BTreeMap<Bytes, TransactionId>>, EngineError<S::Error, D::Error>> {
    let (end, _) = round_of(state);
    let mirrors = state.mirrors();
    eprintln!("info: {}", read_again_line(mirrors.marks().len()));
    let mut asked = BTreeMap::new();
    // The rows that were found, with their missing values, and how much they are.
    let (mut whole, mut size) = (BTreeMap::new(), 0);
    'reads: for (index, table) in tables.iter().enumerate() {
        let marks: Vec<(&Bytes, &Mark)> = mirrors.marks_of(table.place).collect();
        for marks in marks.chunks(READ_AGAIN) {
            if *report_at <= Instant::now() {
                report(source, dest, state.saved().position, end).await?;
                *report_at = Instant::now() + timings.report_every;
            }
            let rows = marks.iter().map(|(name, mark)| {
                let key = table.key(Mirrors::row_key(name));
                key.map(|key| (key, mark.changed_by.clone()))
            });
            let rows: Option<Vec<_>> = rows.collect();
            let rows = rows.ok_or_else(|| EngineError::State(mirrors.unreadable()))?;
            let found = tokio::select! {
                biased;
                () = &mut stop => return Ok(None),
                found = source.read_again(index, &rows) => found.map_err(EngineError::Source)?,
            };
            let rows = marks.iter();
            asked.extend(rows.map(|(name, mark)| ((*name).clone(), mark.changed_by.clone())));
            if let Some(found) = found {
                let rows = table.completed(&found, mirrors).await;
                for (name, row) in rows.map_err(EngineError::State)? {
                    size += Mirrors::size_of(&name, Some(&row));
                    whole.insert(name, row);
                }
            }
            if size >= timings.most_waiting {
                break 'reads;
            }
        }
    }
    // Asked only now, so that every change that a read could have seen is before it.
    let end = tokio::select! {
        biased;
        () = &mut stop => return Ok(None),
        end = source.fill_end() => end.map_err(EngineError::Source)?,
    };
    let names: BTreeSet<Bytes> = whole.keys().cloned().collect();
    for (name, row) in whole {
        state.mirrors_mut().put(name, row);
    }
    let saved = state.read_again(names, end).await;
    saved.map_err(EngineError::State)?;
    Ok(Some(asked))
}

fn read_again_line(rows: usize) -> String {
    let rows = match rows {
        1 => "1 row".to_string(),
        rows => format!("{rows} rows"),
    };
    format!("reading {rows} again whose key changed meanwhile")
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
    use crate::config::TableName;
    use crate::model::plan_over;
    use crate::position::at;
    use crate::source::TableShape;
    use Call::*;
    use Change::*;
    use Op::{Delete, Insert, Upsert};

    type Outcome = (
        Result<bool, EngineError<FakeError, FakeError>>,
        Vec<(u64, Call)>,
    );

    /// A row's id and its `n`. Its `big` and its `twin` are `BIG`.
    type Row = (i64, i64);
    const BIG: &str = "big";

    /// A row's id, its `n`, and its `big`. Its `twin` is always the same, and is never left out.
    type Whole = (i64, i64, &'static str);

    fn whole((id, n): Row) -> Whole {
        (id, n, BIG)
    }

    /// `(id bigint, n bigint, big text, twin text)` under this name.
    fn shape(table: &str) -> TableShape {
        let column = |name: &str, kind| ColumnSpec {
            name: name.to_string(),
            kind,
            size: None,
            source_type: None,
        };
        TableShape {
            table: TableName::parse(table).unwrap(),
            columns: vec![
                column("id", ValueKind::Int64),
                column("n", ValueKind::Int64),
                column("big", ValueKind::Text),
                column("twin", ValueKind::Text),
            ],
            key: vec![0],
        }
    }

    /// What a change does to a row.
    #[derive(Clone, Copy)]
    enum Change {
        Inserts(Whole),
        Sets(Whole),
        /// The same without `big`, which did not change.
        Keeps(Whole),
        /// The row under this key gets another one. `big` did not change, and is left out.
        Moves(i64, Whole),
        Deletes(i64),
    }

    /// These changes to a table, in one batch.
    fn changes(table: &str, changes: &[Change]) -> SourceChanges {
        let shape = shape(table);
        let mut batch = ChangeBatchBuilder::new(&shape.columns, &shape.key);
        let mut omitted = Vec::new();
        for change in changes {
            if let Deletes(id) | Moves(id, _) = change {
                let null = ValueRef::Null;
                batch.push(
                    Delete,
                    &[ValueRef::Int(*id), null.clone(), null.clone(), null],
                );
            }
            let (op, (id, n, big)) = match change {
                Deletes(_) => continue,
                Inserts(row) | Moves(_, row) => (Insert, *row),
                Sets(row) | Keeps(row) => (Upsert, *row),
            };
            let twin = ValueRef::Text(big);
            let big = match change {
                Keeps(_) | Moves(..) => {
                    omitted.push((batch.len(), 2));
                    ValueRef::Null
                }
                _ => twin.clone(),
            };
            batch.push(op, &[ValueRef::Int(id), ValueRef::Int(n), big, twin]);
        }
        SourceChanges {
            batch: batch.finish(&shape.table),
            omitted,
        }
    }

    fn inserts(table: &str, rows: &[Whole]) -> ChangeBatch {
        let rows: Vec<Change> = rows.iter().copied().map(Inserts).collect();
        changes(table, &rows).batch
    }

    fn changed(table: &str, rows: &[Change]) -> Step {
        Step::Event(SourceEvent::Changes(changes(table, rows)))
    }

    /// One change of a table.
    fn change(table: &str, op: Op, id: i64, n: i64) -> Step {
        let change = match op {
            Insert => Inserts(whole((id, n))),
            Upsert => Sets(whole((id, n))),
            Delete => Deletes(id),
        };
        changed(table, &[change])
    }

    fn truncated(table: &str) -> Step {
        let table = TableName::parse(table).unwrap();
        Step::Event(SourceEvent::Truncate { table })
    }

    /// A transaction that writes this row of a.
    fn sets(commit_at: u64, id: i64, n: i64, end: u64) -> [Step; 3] {
        [begin(commit_at), change("a", Upsert, id, n), commit(end)]
    }

    /// A transaction with these changes of a, in one batch.
    fn does(commit_at: u64, rows: &[Change], end: u64) -> [Step; 3] {
        [begin(commit_at), changed("a", rows), commit(end)]
    }

    /// The other table. The state has it first, and the plan has a first.
    const B: &str = "a b";

    /// A source at 0x100 with the tables a and b, that streams `script`. Two models read a,
    /// and one cannot compute any row.
    fn source_of(script: Vec<Step>) -> FakeSource {
        let mut source = FakeSource::new(&Recorder::new(), 0x100);
        let models = [
            ("a_all", "select * from a"),
            ("a_none", "select id, 1 / (id - id) as x from a"),
            ("b_all", "select * from \"a b\""),
        ];
        source.plan = plan_over(vec![shape("a"), shape(B)], &models);
        source.script = script.into();
        source
    }

    /// The state of a pipeline that has read these rows of its two tables, and whose mirrors
    /// are right at `end`. It is saved at 0x100.
    async fn state_of(source: &FakeSource, rows: [&[Row]; 2], end: u64) -> State {
        let [a, b] = rows.map(|rows| rows.iter().copied().map(whole).collect::<Vec<_>>());
        whole_state_of(source, [&a, &b], end).await
    }

    async fn whole_state_of(source: &FakeSource, rows: [&[Whole]; 2], end: u64) -> State {
        let mut state = state_at(source, 0x100, None).await;
        let tables = mirrored(&source.plan, state.saved());
        assert!(tables[1].place < tables[0].place);
        for ((table, name), rows) in tables.iter().zip(["a", B]).zip(rows) {
            read_rows(&mut state, table, inserts(name, rows)).await;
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
            for row in 0..rows.num_rows() {
                let [ValueRef::Int(id), ValueRef::Int(n)] =
                    [0, 1].map(|column| rows.value(column, row))
                else {
                    panic!("an id or an n is no number");
                };
                for column in [2, 3] {
                    assert_eq!(rows.value(column, row), ValueRef::Text(BIG), "row {id}");
                }
                found.push((id, n));
            }
        }
        found
    }

    /// The rows in the mirror of a, once everything is saved, each as `5 1 big twin`, with
    /// `-` for a NULL.
    async fn shown(source: &FakeSource, state: &State) -> Vec<String> {
        let rows = mirror_of(state, &mirrored(&source.plan, state.saved())[0]).await;
        let value = |column, row| match rows.value(column, row) {
            ValueRef::Null => "-".to_string(),
            ValueRef::Int(n) => n.to_string(),
            ValueRef::Text(text) => text.to_string(),
            other => panic!("no column has {other:?}"),
        };
        let row = |row| [0, 1, 2, 3].map(|column| value(column, row)).join(" ");
        (0..rows.num_rows()).map(row).collect()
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
        catch_up(source, dest, state, &tables, timings, stop).await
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
            change(B, Insert, 8, 80),
            truncated(B),
            change(B, Insert, 7, 71),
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
            vec![
                begin(0x90),
                changed("a", &[Keeps((9, 90, "s3cret"))]),
                truncated("a"),
                commit(0x100),
            ],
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
                change(B, Upsert, 1, n as i64),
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
        let rows: Vec<_> = (1..=count).map(|id| whole((id, id))).collect();
        Placed::whole(table, inserts("a", &rows), state.mirrors()).apply(state.mirrors_mut());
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

    /// Everything in `parts`, in order.
    fn all<const N: usize>(parts: [Vec<Step>; N]) -> Vec<Step> {
        parts.into_iter().flatten().collect()
    }

    /// The source as it is when rows are read again: what a has, and where it ends then.
    fn moment(a: &[Whole], end: u64) -> Moment {
        moment_of([a, &[]], end)
    }

    fn moment_of([a, b]: [&[Whole]; 2], end: u64) -> Moment {
        Moment {
            tables: vec![inserts("a", a), inserts(B, b)],
            end,
        }
    }

    /// `source_of`, whose tables are like this whenever rows are read again.
    fn source_with(script: Vec<Step>, moments: &[Moment]) -> FakeSource {
        let mut source = source_of(script);
        source.moments = moments.to_vec().into();
        source
    }

    /// Catches up from what step 1 read of a, and gives the calls and the rows of a.
    async fn catches_up(
        source: &mut FakeSource,
        read: &[Whole],
        end: u64,
    ) -> (Vec<Call>, Vec<String>) {
        let mut state = whole_state_of(source, [read, &[]], end).await;
        let (result, _) = run(source, &mut state, 60_000).await;
        assert!(is_over(result));
        assert_exact(&state);
        (source.recorder.made(), shown(source, &state).await)
    }

    /// The step is over, and nothing is left of its marks.
    fn assert_exact(state: &State) {
        assert_eq!(state.saved().first_copy, FirstCopy::Write);
        assert_eq!(state.mirrors().marks().len(), 0);
    }

    /// The rows that the source was asked for again: each round's with their transactions.
    fn asked(calls: &[Call]) -> Vec<Vec<(i64, u64)>> {
        let mut rounds = Vec::new();
        let mut round = Vec::new();
        for call in calls {
            match call {
                Asked(id, by) => round.push((*id, *by)),
                SaveReadAgain(_) => rounds.push(std::mem::take(&mut round)),
                _ => {}
            }
        }
        assert!(round.is_empty(), "a round was not saved: {calls:?}");
        rounds
    }

    #[tokio::test(start_paused = true)]
    async fn a_value_left_out_is_the_mirrors() {
        let script = all([
            does(0x100, &[Keeps((1, 11, "a")), Sets((1, 12, "b"))], 0x180).into(),
            does(0x180, &[Keeps((1, 13, "b"))], 0x200).into(),
        ]);
        let mut source = source_with(script, &[]);
        let (calls, rows) = catches_up(&mut source, &[(1, 10, "a")], 0x200).await;
        assert_eq!(rows, ["1 13 b b"]);
        assert_eq!(asked(&calls), [[]; 0]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_damaged_row_ends_it() {
        let script = does(0x100, &[Keeps((1, 11, BIG))], 0x180).into();
        let mut source = source_of(script);
        drop(state_of(&source, [&[(1, 10)], &[]], 0x180).await);
        let mut file = source.recorder.files().pop().unwrap();
        damage_row(&mut file, 1, 1);
        let mut state = state_from(&source.recorder, file, None);
        let (result, calls) = run(&mut source, &mut state, 60_000).await;
        let Err(EngineError::State(error)) = result else {
            panic!("{result:?}");
        };
        assert_eq!(error.to_string(), t1("mirrors"));
        assert_eq!(calls, [(0, Start(0x100))]);
    }

    /// The reads were at 5 and at 3 before the rows moved there, and at 10 and at 7 after it.
    #[tokio::test(start_paused = true)]
    async fn a_moved_row_that_no_read_found_is_read_again() {
        let script = all([
            does(0x100, &[Moves(10, (5, 1, "a")), Keeps((7, 2, "c"))], 0x180).into(),
            does(0x180, &[Moves(7, (3, 3, "c"))], 0x200).into(),
            vec![progress(0x280)],
        ]);
        let now = moment(&[(1, 0, "x"), (3, 3, "c"), (5, 1, "a")], 0x280);
        let mut source = source_with(script, &[now]);
        let (calls, rows) = catches_up(&mut source, &[(1, 0, "x")], 0x200).await;
        assert_eq!(rows, ["1 0 x x", "3 3 c c", "5 1 a a"]);
        assert_eq!(
            calls,
            [
                Start(0x100),
                Save(0x180),
                Confirm(0x180),
                Save(0x200),
                Confirm(0x200),
                ReadAgain(0, 2),
                Asked(3, 0x180),
                Asked(5, 0x100),
                SaveReadAgain(0x280),
                Save(0x280),
                Confirm(0x280),
                SaveCaughtUp,
                Stop,
            ]
        );
    }

    /// The read was at 10 when another row was there already.
    #[tokio::test(start_paused = true)]
    async fn a_reused_key_never_gives_its_value_to_the_row_that_left() {
        for in_one_batch in [true, false] {
            let (left, came) = (Moves(10, (5, 1, "a")), Inserts((10, 2, "b")));
            let script = match in_one_batch {
                true => does(0x100, &[left, came], 0x200).into(),
                false => all([
                    does(0x100, &[left], 0x180).into(),
                    does(0x180, &[came], 0x200).into(),
                ]),
            };
            let now = moment(&[(5, 1, "a"), (10, 2, "b")], 0x200);
            let mut source = source_with(script, &[now]);
            let (calls, rows) = catches_up(&mut source, &[(10, 2, "b")], 0x200).await;
            assert_eq!(rows, ["5 1 a a", "10 2 b b"]);
            assert_eq!(asked(&calls), [[(5, 0x100)]]);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_row_that_moves_again_while_it_is_read_again_takes_another_round() {
        // To another key, and away and back: then its mark is there again, by another
        // transaction.
        for (moves, id) in [
            (&[Moves(5, (6, 2, "a"))][..], 6),
            (&[Moves(5, (6, 2, "a")), Moves(6, (5, 2, "a"))], 5),
        ] {
            let script = all([
                does(0x100, &[Moves(10, (5, 1, "a"))], 0x200).into(),
                does(0x200, moves, 0x280).into(),
            ]);
            let then = moment(&[(id, 2, "a")], 0x280);
            let mut source = source_with(script, &[moment(&[], 0x280), then]);
            let (calls, rows) = catches_up(&mut source, &[], 0x200).await;
            assert_eq!(rows, [format!("{id} 2 a a")]);
            assert_eq!(asked(&calls), [[(5, 0x100)], [(id, 0x200)]]);
        }
    }

    /// The read found another row at 5, which got that key later.
    #[tokio::test(start_paused = true)]
    async fn a_row_read_again_never_lends_its_value() {
        for (meanwhile, now, expected, second) in [
            (
                &[&[Moves(5, (7, 1, "a"))][..], &[Inserts((5, 2, "b"))]][..],
                &[(5, 2, "b"), (7, 1, "a")][..],
                &["5 2 b b", "7 1 a a"][..],
                &[(7, 0x200)][..],
            ),
            // the same after a change that left the row where it was, and in one batch
            (
                &[&[
                    Keeps((5, 3, "a")),
                    Moves(5, (7, 4, "a")),
                    Inserts((5, 2, "b")),
                ]],
                &[(5, 2, "b"), (7, 4, "a")],
                &["5 2 b b", "7 4 a a"],
                &[(7, 0x200)],
            ),
            // Nor does the row that has the key by then. It does no harm to ask for it.
            (
                &[
                    &[Moves(5, (7, 1, "a"))],
                    &[Inserts((5, 2, "b"))],
                    &[Moves(5, (8, 2, "b"))],
                    &[Moves(7, (5, 1, "a"))],
                ],
                &[(5, 1, "a"), (8, 2, "b")],
                &["5 1 a a", "8 2 b b"],
                &[(5, 0x260), (8, 0x240)],
            ),
        ] {
            let mut script: Vec<Step> = does(0x100, &[Moves(10, (5, 1, "a"))], 0x200).into();
            for (at, rows) in (0x200..).step_by(0x20).zip(meanwhile) {
                script.extend(does(at, rows, at + 0x20));
            }
            script.extend([progress(0x280), progress(0x300)]);
            let first = moment(&[(5, 2, "b")], 0x280);
            let mut source = source_with(script, &[first, moment(now, 0x300)]);
            let (calls, rows) = catches_up(&mut source, &[], 0x200).await;
            assert_eq!(rows, expected);
            assert_eq!(asked(&calls), [&[(5, 0x100)], second]);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_exact_row_lends_its_value_in_a_later_round() {
        let script = all([
            does(0x100, &[Moves(10, (5, 1, "a"))], 0x200).into(),
            does(0x200, &[Moves(8, (9, 4, "c"))], 0x220).into(),
            // from a row that an earlier change of the batch made, and to a key just left
            does(
                0x220,
                &[
                    Sets((3, 5, "e")),
                    Moves(3, (4, 6, "e")),
                    Moves(9, (3, 7, "c")),
                ],
                0x280,
            )
            .into(),
        ]);
        let now = moment(&[(3, 7, "c"), (4, 6, "e"), (5, 1, "a")], 0x280);
        let mut source = source_with(script, &[now]);
        let read = [(3, 3, "d"), (8, 3, "c")];
        let (calls, rows) = catches_up(&mut source, &read, 0x200).await;
        assert_eq!(rows, ["3 7 c c", "4 6 e e", "5 1 a a"]);
        // No third round.
        assert_eq!(asked(&calls), [[(5, 0x100)]]);
    }

    /// At the end of a round, what it read again is exact.
    #[tokio::test(start_paused = true)]
    async fn a_row_read_again_in_the_round_before_lends_its_value() {
        let script = all([
            does(
                0x100,
                &[Moves(10, (5, 1, "a")), Moves(11, (6, 1, "f"))],
                0x200,
            )
            .into(),
            does(0x200, &[Moves(6, (7, 1, "f"))], 0x280).into(),
            does(0x280, &[Moves(5, (8, 2, "a"))], 0x300).into(),
        ]);
        let moments = [
            moment(&[(5, 1, "a"), (7, 1, "f")], 0x280),
            moment(&[(7, 1, "f"), (8, 2, "a")], 0x300),
        ];
        let mut source = source_with(script, &moments);
        let (calls, rows) = catches_up(&mut source, &[], 0x200).await;
        assert_eq!(rows, ["7 1 f f", "8 2 a a"]);
        let first = [(5, 0x100), (6, 0x100)];
        assert_eq!(asked(&calls), [&first[..], &[(7, 0x200)]]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_value_sent_a_delete_or_a_truncate_clears_the_mark() {
        let moved = || changed("a", &[Moves(10, (5, 1, "a"))]);
        for (cleared, expected) in [
            (changed("a", &[Sets((5, 2, "b"))]), &["5 2 b b"][..]),
            (changed("a", &[Deletes(5)]), &[]),
            (
                changed("a", &[Deletes(5), Inserts((5, 3, "c"))]),
                &["5 3 c c"],
            ),
            (truncated("a"), &[]),
        ] {
            let script = vec![
                begin(0x100),
                moved(),
                commit(0x180),
                begin(0x180),
                cleared,
                commit(0x200),
            ];
            let mut source = source_with(script, &[]);
            let (calls, rows) = catches_up(&mut source, &[], 0x200).await;
            assert_eq!(rows, expected);
            assert_eq!(asked(&calls), [[]; 0]);
        }
        // A truncate of one table leaves the other's.
        let script = vec![
            begin(0x100),
            moved(),
            changed(B, &[Moves(10, (5, 1, "a"))]),
            truncated(B),
            commit(0x200),
        ];
        let mut source = source_with(script, &[moment(&[(5, 1, "a")], 0x200)]);
        let (calls, rows) = catches_up(&mut source, &[], 0x200).await;
        assert_eq!(rows, ["5 1 a a"]);
        assert_eq!(asked(&calls), [[(5, 0x100)]]);
    }

    /// The source does not send all that happens to it.
    #[tokio::test(start_paused = true)]
    async fn a_row_that_nothing_explains_ends_the_run() {
        for (table, name, end) in [
            ("a", "public.a", 0x280),
            // where nothing at all happened since
            ("a", "public.a", 0x200),
            (B, "public.a b", 0x280),
        ] {
            let index = usize::from(table == B);
            let script = |then: u64| {
                vec![
                    begin(0x100),
                    changed(table, &[Moves(10, (5, 1, "a"))]),
                    commit(0x200),
                    progress(end),
                    progress(then),
                ]
            };
            let gone = |end| moment_of([&[(6, 2, "s3cret")]; 2], end);
            let mut source = source_with(script(end), &[gone(end)]);
            let mut state = state_of(&source, [&[], &[]], 0x200).await;
            let (result, _) = run(&mut source, &mut state, 60_000).await;
            let Err(EngineError::Row(error)) = result else {
                panic!("{result:?}");
            };
            assert_eq!(error.table.to_string(), name);
            assert_eq!(error.why, Mismatch::NotAtTheSource);
            assert_eq!(error.at, format!("at 0x{end:X}"));
            let mut expected = vec![
                Start(0x100),
                Save(0x200),
                Confirm(0x200),
                ReadAgain(index, 1),
                Asked(5, 0x100),
                SaveReadAgain(end),
            ];
            if end > 0x200 {
                expected.extend([Save(end), Confirm(end)]);
            }
            assert_eq!(source.recorder.made(), expected);

            // The next run does not know what was asked for, so it asks once more.
            let file = source.recorder.files().pop().unwrap();
            let mut source = source_with(script(0x300), &[gone(0x300)]);
            let mut state = state_from(&source.recorder, file, None);
            let (result, _) = run(&mut source, &mut state, 60_000).await;
            let Err(EngineError::Row(error)) = result else {
                panic!("{result:?}");
            };
            assert_eq!(error.at, "at 0x300");
            assert_eq!(
                source.recorder.made(),
                [
                    Start(end),
                    ReadAgain(index, 1),
                    Asked(5, 0x100),
                    SaveReadAgain(0x300),
                    Save(0x300),
                    Confirm(0x300),
                ]
            );
        }
    }

    /// What a file says of step 2: the position, the end, the round, and the rows of a.
    async fn told(source: &FakeSource, state: &State) -> (u64, u64, u32, Vec<String>) {
        let saved = state.saved();
        let FirstCopy::CatchUp { end, round } = saved.first_copy else {
            panic!("the state is in step 2");
        };
        let rows = shown(source, state).await;
        (number_of(saved.position), number_of(end), round, rows)
    }

    #[tokio::test(start_paused = true)]
    async fn a_kill_around_the_second_read_goes_on_there() {
        // The row that moved to 5 goes on to 7, and another one gets its key.
        let script = || {
            all([
                does(0x100, &[Moves(10, (5, 1, "a"))], 0x200).into(),
                does(0x200, &[Moves(5, (7, 1, "a"))], 0x240).into(),
                does(0x240, &[Inserts((5, 2, "b"))], 0x280).into(),
                vec![progress(0x300)],
            ])
        };
        let now = |end| moment(&[(1, 0, "x"), (5, 2, "b"), (7, 1, "a")], end);
        let moments = [now(0x280), now(0x300)];
        let mut source = source_with(script(), &moments);
        let mut state = whole_state_of(&source, [&[(1, 0, "x")], &[]], 0x200).await;
        let before = source.recorder.files().len() - 1;
        let (result, _) = run(&mut source, &mut state, 60_000).await;
        assert!(is_over(result));

        let mut files = source.recorder.files().split_off(before);
        let last = files.pop().unwrap();
        assert_exact(&state_from(&Recorder::new(), last, None));
        let mut found = Vec::new();
        for file in &files {
            let state = state_from(&Recorder::new(), file.clone(), None);
            found.push(told(&source, &state).await);
        }
        let rows = |rows: &[&str]| rows.iter().map(|row| row.to_string()).collect();
        assert_eq!(
            found,
            [
                (0x100, 0x200, 1, rows(&["1 0 x x"])),
                (0x200, 0x200, 1, rows(&["1 0 x x", "5 1 - a"])),
                // The value that was read comes with the new end. It is the other row's, and
                // only it is taken from there.
                (0x200, 0x280, 2, rows(&["1 0 x x", "5 1 b a"])),
                (0x240, 0x280, 2, rows(&["1 0 x x", "7 1 - a"])),
                (0x280, 0x280, 2, rows(&["1 0 x x", "5 2 b b", "7 1 - a"])),
                (0x280, 0x300, 3, rows(&["1 0 x x", "5 2 b b", "7 1 a a"])),
                (0x300, 0x300, 3, rows(&["1 0 x x", "5 2 b b", "7 1 a a"])),
            ]
        );

        // Whatever the source did until the next run.
        for moments in [&moments[..], &moments[1..]] {
            for file in &files {
                let mut source = source_with(script(), moments);
                let mut state = state_from(&source.recorder, file.clone(), None);
                let (result, _) = run(&mut source, &mut state, 60_000).await;
                assert!(is_over(result));
                assert_exact(&state);
                assert_eq!(
                    shown(&source, &state).await,
                    ["1 0 x x", "5 2 b b", "7 1 a a"]
                );
            }
        }
    }

    /// The fake source refuses to be asked before everything it gave is confirmed.
    #[tokio::test(start_paused = true)]
    async fn rows_are_asked_for_with_the_transaction_that_last_changed_them() {
        let script = all([
            does(
                0x100,
                &[Moves(10, (5, 1, "a")), Moves(11, (6, 1, "c"))],
                0x140,
            )
            .into(),
            does(0x140, &[Keeps((5, 2, "a"))], 0x180).into(),
            vec![
                begin(0x180),
                changed(B, &[Moves(11, (12, 1, "d"))]),
                changed("a", &[Moves(6, (7, 1, "c"))]),
                commit(0x200),
            ],
        ]);
        let now = [&[(5, 2, "a"), (7, 1, "c")][..], &[(12, 1, "d")]];
        let mut source = source_with(script, &[moment_of(now, 0x200)]);
        let mut state = state_of(&source, [&[], &[]], 0x200).await;
        assert!(is_over(run(&mut source, &mut state, 60_000).await.0));
        assert_exact(&state);
        assert_eq!(shown(&source, &state).await, ["5 2 a a", "7 1 c c"]);
        let calls = source.recorder.made();
        assert_eq!(
            calls[calls.len() - 10..],
            [
                Save(0x200),
                Confirm(0x200),
                ReadAgain(0, 2),
                Asked(5, 0x140),
                Asked(7, 0x180),
                ReadAgain(1, 1),
                Asked(12, 0x180),
                SaveReadAgain(0x200),
                SaveCaughtUp,
                Stop,
            ]
        );
    }

    #[test]
    fn the_line_about_rows_read_again_reads_as_specified() {
        assert_eq!(
            read_again_line(12),
            "reading 12 rows again whose key changed meanwhile"
        );
        assert_eq!(
            read_again_line(1),
            "reading 1 row again whose key changed meanwhile"
        );
    }

    /// The rows with the ids from 1 to `count`, and a transaction that moves each of them
    /// there, for a source that takes a second to read some of them again.
    async fn moved(count: i64) -> (FakeSource, State) {
        let rows: Vec<Whole> = (1..=count).map(|id| whole((id, id))).collect();
        let moves: Vec<Change> = rows.iter().map(|row| Moves(1000 + row.0, *row)).collect();
        let script = does(0x100, &moves, 0x200).into();
        let mut source = source_with(script, &[moment(&rows, 0x200)]);
        source.again_takes = Duration::from_secs(1);
        let state = state_of(&source, [&[], &[]], 0x200).await;
        (source, state)
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_while_rows_are_read_again_keeps_none_of_them() {
        // In the first read, between the two, in the second one, and while the source says
        // where it is.
        for (stop_ms, reads) in [(500, 1), (1000, 1), (1500, 2), (2500, 2)] {
            let (mut source, mut state) = moved(101).await;
            source.end_takes = Duration::from_secs(5);
            let (result, calls) = run(&mut source, &mut state, stop_ms).await;
            assert!(!is_over(result));
            let calls = calls.iter().filter(|(_, call)| !matches!(call, Asked(..)));
            let calls: Vec<Call> = calls.map(|(_, call)| *call).collect();
            let every = [
                Start(0x100),
                Save(0x200),
                Confirm(0x200),
                ReadAgain(0, 100),
                ReadAgain(0, 1),
            ];
            assert_eq!(calls, every[..3 + reads]);
            assert_eq!(state.mirrors().marks().len(), 101);
            assert_eq!(state.mirrors().waiting(), 0);

            // The next run reads them all.
            let file = source.recorder.files().pop().unwrap();
            let (mut source, _) = moved(101).await;
            let mut state = state_from(&source.recorder, file, None);
            assert!(is_over(run(&mut source, &mut state, 60_000).await.0));
            assert_exact(&state);
            let [rows, _] = rows_of(&source, &state).await;
            assert_eq!(rows, Vec::from_iter((1..=101).map(|id| (id, id))));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_progress_line_comes_once_the_source_has_said_where_it_is() {
        let row = whole((1, 1));
        let mut script: Vec<Step> = does(0x100, &[Moves(1001, row)], 0x200).into();
        script.extend([wait(500), progress(0x300)]);
        let mut source = source_with(script, &[moment(&[row], 0x300)]);
        source.end_takes = Duration::from_secs(5);
        let mut state = state_of(&source, [&[], &[]], 0x200).await;
        let timings = Timings {
            report_every: Duration::from_secs(2),
            ..Timings::default()
        };
        let mut dest = FakeDest::new(&source.recorder, None);
        let (result, calls) = run_beside(&mut source, &mut dest, &mut state, 60_000, timings).await;
        assert!(is_over(result));
        assert_eq!(
            calls[3..],
            [
                (0, ReadAgain(0, 1)),
                (0, Asked(1, 0x100)),
                (5000, SaveReadAgain(0x300)),
                (5000, Check(FillStage::MirrorsCatchUp)),
                (5000, Look),
                (5500, Save(0x300)),
                (5500, Confirm(0x300)),
                (5500, SaveCaughtUp),
                (5500, Stop),
            ]
        );
    }

    /// No read is given up for one.
    #[tokio::test(start_paused = true)]
    async fn a_progress_line_comes_between_two_reads() {
        let (mut source, mut state) = moved(250).await;
        let timings = Timings {
            report_every: Duration::from_millis(1500),
            ..Timings::default()
        };
        let mut dest = FakeDest::new(&source.recorder, None);
        let (result, calls) = run_beside(&mut source, &mut dest, &mut state, 60_000, timings).await;
        assert!(is_over(result));
        let ids = calls.iter().filter_map(|(_, call)| match call {
            Asked(id, _) => Some(*id),
            _ => None,
        });
        assert!(ids.eq(1..=250));
        let calls = calls.into_iter();
        let calls: Vec<_> = calls
            .filter(|(_, call)| !matches!(call, Asked(..)))
            .collect();
        assert_eq!(
            calls[3..],
            [
                (0, ReadAgain(0, 100)),
                (1000, ReadAgain(0, 100)),
                (2000, Check(FillStage::MirrorsCatchUp)),
                (2000, Look),
                (2000, ReadAgain(0, 50)),
                (3000, SaveReadAgain(0x200)),
                (3000, SaveCaughtUp),
                (3000, Stop),
            ]
        );
    }

    /// Timings that end a round once it has read so much.
    fn at_most(most_waiting: usize) -> Timings {
        Timings {
            most_waiting,
            ..Timings::default()
        }
    }

    /// `run` with such timings.
    async fn run_with(
        source: &mut FakeSource,
        state: &mut State,
        stop_ms: u64,
        timings: Timings,
    ) -> Result<bool, EngineError<FakeError, FakeError>> {
        let mut dest = FakeDest::new(&source.recorder, None);
        run_beside(source, &mut dest, state, stop_ms, timings)
            .await
            .0
    }

    /// Nothing happens at the source meanwhile. So the marks that are left are as they were,
    /// and that is no reason for R2: nobody asked for their rows.
    #[tokio::test(start_paused = true)]
    async fn a_round_that_has_read_too_much_leaves_the_rest_to_the_next() {
        for (most_waiting, rounds) in [
            (waiting(101).await, &[1..=200, 201..=250][..]),
            (waiting(100).await, &[1..=100, 101..=200, 201..=250]),
            // Each reads something.
            (1, &[1..=100, 101..=200, 201..=250]),
        ] {
            let (mut source, mut state) = moved(250).await;
            let ran = run_with(&mut source, &mut state, 60_000, at_most(most_waiting));
            assert!(is_over(ran.await));
            assert_exact(&state);
            let rounds = rounds.iter().cloned();
            let rounds = rounds.map(|ids| ids.map(|id| (id, 0x100)).collect());
            let rounds: Vec<Vec<(i64, u64)>> = rounds.collect();
            assert_eq!(asked(&source.recorder.made()), rounds);
            let [rows, _] = rows_of(&source, &state).await;
            assert_eq!(rows, Vec::from_iter((1..=250).map(|id| (id, id))));
        }

        // The next table is left too.
        let script = vec![
            begin(0x100),
            changed("a", &[Moves(10, (5, 1, BIG))]),
            changed(B, &[Moves(10, (6, 2, BIG))]),
            commit(0x200),
        ];
        let now = moment_of([&[(5, 1, BIG)], &[(6, 2, BIG)]], 0x200);
        let mut source = source_with(script, &[now]);
        let mut state = state_of(&source, [&[], &[]], 0x200).await;
        let ran = run_with(&mut source, &mut state, 60_000, at_most(1));
        assert!(is_over(ran.await));
        assert_exact(&state);
        assert_eq!(rows_of(&source, &state).await, [vec![(5, 1)], vec![(6, 2)]]);
        let asked = asked(&source.recorder.made());
        assert_eq!(asked, [[(5, 0x100)], [(6, 0x100)]]);
    }

    /// In the first round, only the rows up to 100 are read.
    #[tokio::test(start_paused = true)]
    async fn rows_that_are_left_to_the_next_round_can_change_until_then() {
        let rows = |ids: std::ops::RangeInclusive<i64>| ids.map(|id| (id, 0, "a"));
        let moves: Vec<Change> = rows(1..=105).map(|row| Moves(1000 + row.0, row)).collect();
        let script = all([
            does(0x100, &moves, 0x200).into(),
            does(
                0x200,
                &[
                    Moves(1, (201, 1, "a")),
                    // It has a mark still, so it lends nothing.
                    Moves(101, (202, 1, "a")),
                    Keeps((102, 1, "a")),
                    Sets((103, 1, "b")),
                    Deletes(104),
                ],
                0x280,
            )
            .into(),
        ]);
        let now: Vec<Whole> = rows(2..=100)
            .chain([(102, 1, "a"), (103, 1, "b"), (105, 0, "a")])
            .chain([(201, 1, "a"), (202, 1, "a")])
            .collect();
        let mut source = source_with(script, &[moment(&now, 0x280)]);
        let mut state = state_of(&source, [&[], &[]], 0x200).await;
        let ran = run_with(&mut source, &mut state, 60_000, at_most(1));
        assert!(is_over(ran.await));
        assert_exact(&state);
        let expected = now
            .iter()
            .map(|(id, n, big)| format!("{id} {n} {big} {big}"));
        assert_eq!(shown(&source, &state).await, Vec::from_iter(expected));
        let first = (1..=100).map(|id| (id, 0x100)).collect();
        let second = vec![(102, 0x200), (105, 0x100), (201, 0x200), (202, 0x200)];
        assert_eq!(asked(&source.recorder.made()), [first, second]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_row_that_nothing_explains_ends_the_run_once_it_was_asked_for() {
        for (gone, rounds) in [(1, 1), (100, 1), (101, 2)] {
            let (mut source, mut state) = moved(250).await;
            let rows: Vec<Whole> = (1..=250).map(|id| whole((id, id))).collect();
            let there = rows.into_iter().filter(|row| row.0 != gone);
            source.moments = [moment(&there.collect::<Vec<_>>(), 0x200)].into();
            let ran = run_with(&mut source, &mut state, 60_000, at_most(1)).await;
            assert!(matches!(ran, Err(EngineError::Row(_))), "{ran:?}");
            assert_eq!(asked(&source.recorder.made()).len(), rounds, "{gone}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_run_that_ends_between_two_rounds_keeps_what_was_read() {
        // Each read takes a second, and is a round.
        let (mut source, mut state) = moved(250).await;
        let before = source.recorder.files().len();
        let ran = run_with(&mut source, &mut state, 1500, at_most(1)).await;
        assert!(!is_over(ran));
        assert_eq!(state.mirrors().marks().len(), 150);
        let stopped = source.recorder.files().pop().unwrap();

        let (mut source, mut state) = moved(250).await;
        let ran = run_with(&mut source, &mut state, 60_000, at_most(1)).await;
        assert!(is_over(ran));
        let mut files = source.recorder.files().split_off(before);
        files.pop();
        let marks = |file: &Entries| {
            let state = state_from(&Recorder::new(), file.clone(), None);
            state.mirrors().marks().len()
        };
        assert_eq!(Vec::from_iter(files.iter().map(marks)), [250, 150, 50, 0]);
        assert!(stopped == files[1]);

        for file in files {
            let left = marks(&file);
            let (mut source, _) = moved(250).await;
            let mut state = state_from(&source.recorder, file, None);
            let ran = run_with(&mut source, &mut state, 60_000, at_most(1)).await;
            assert!(is_over(ran));
            assert_exact(&state);
            let asked = asked(&source.recorder.made()).concat();
            let ids = (1..=250).skip(250 - left);
            assert_eq!(asked, Vec::from_iter(ids.map(|id| (id, 0x100))));
            let [rows, _] = rows_of(&source, &state).await;
            assert_eq!(rows, Vec::from_iter((1..=250).map(|id| (id, id))));
        }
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

        // The one that brings the rows that were read again.
        let (mut source, mut state) = moved(1).await;
        assert!(!is_over(run(&mut source, &mut state, 500).await.0));
        let file = source.recorder.files().pop().unwrap();
        let (mut source, _) = moved(1).await;
        let mut state = state_from(&source.recorder, file, Some(Fail::Save));
        let (result, _) = run(&mut source, &mut state, 60_000).await;
        assert!(matches!(result, Err(EngineError::State(_))), "{result:?}");
        assert_eq!(
            source.recorder.made(),
            [Start(0x200), ReadAgain(0, 1), Asked(1, 0x100)]
        );
    }
}
