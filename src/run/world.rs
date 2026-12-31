//! A source, a destination, and a state file in memory that outlive a run. What a run does
//! to one of them for good is a step. A run dies after any number of them on purpose, also
//! between two that come microseconds apart, where a kill at random rarely falls, and the
//! next one has to go on.
//!
//! None of the three is kinder than a real one, but for what is named below. The destination
//! loses what it had not made durable. The source goes on committing, sends everything after its
//! slot's position again, and its slot can fall back, or miss the last confirmation of a stream.
//! Its reads can see a transaction later than its stream has it, and after a death it can show
//! less than before, as a standby does that crashed. A save of a position takes a while, in
//! which the run goes on, and can die. Each refuses what the real one would. After
//! every step the order that the engine promises is asserted, after every save the mirrors, and
//! after every transaction at the destination the copies.
//!
//! They are kinder in four points. A call fails only once the run has died, and no save lands
//! while a row is looked up: the tests of `engine` have such errors, and those of
//! `state::mirrors` such saves. A source that shows less after a death catches up by a
//! transaction with nearly every call. And where it says that it is, it is past every commit
//! that it shows, while a standby can still replay one: the tests of `source::postgres::fill`
//! have that.
//!
//! What happens on the source is a `History`: the one written by hand, or a random one.

mod histories;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::future::{Future, poll_fn};
use std::io;
use std::path::Path;
use std::sync::{Arc, Condvar, LazyLock, Mutex, MutexGuard, PoisonError};
use std::task::Poll;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use tokio::time::{Instant, advance, sleep, sleep_until};

use super::{RunError, run_with};
use crate::change::{
    ChangeBatch, ChangeBatchBuilder, ColumnSpec, Op, SourceChanges, ValueKind, ValueRef,
};
use crate::config::TableName;
use crate::dest::{CopyShape, Destination, Found, OpenError, Opening, Reached, Standing};
use crate::engine::Timings;
use crate::engine::fake::{Entries, apply, names, number_of, page_of, put_in, put_into, values_of};
use crate::fill::{FillReport, FillStage, KeyValue, RowKey};
use crate::model::{Plan, plan_over};
use crate::pairing::PairingId;
use crate::position::{Position, at};
use crate::row::RowForm;
use crate::source::{
    RecordChange, Resume, ResumeError, Source, SourceEvent, StreamNames, TableShape, TransactionId,
};
use crate::start_over::StartsOver;
use crate::state::checksum::without_checksum;
use crate::state::store::{Entry, Store, StoreError, Stores, Table, Write};
use crate::state::{State, StateDir};

use histories::{
    BIG, BIG_COLUMN, BY_HAND, Big, Change, Commits, CopyRows, History, MODELS, Met, Row, Rows,
    Seen, TABLES, Transaction,
};

/// Where the slot is made.
const FIRST: u64 = 0x100;

/// How long a read takes. At that pace a save comes after every second read of the history
/// written by hand, and the rows of a last one wait for the table's end.
const READ_TAKES: Duration = Duration::from_millis(600);

/// How long it takes to read rows again.
const READ_AGAIN_TAKES: Duration = Duration::from_millis(100);

/// How long the destination takes for the rows of a page of a mirror, which has all rows of
/// its table. So a flush is due before it is known that the table has no more.
const WRITE_TAKES: Duration = Duration::from_millis(1200);

/// The plan of `MODELS` over `TABLES`.
static PLAN: LazyLock<Arc<Plan>> = LazyLock::new(|| {
    let shape = |table: &&str| TableShape {
        table: TableName::parse(table).unwrap(),
        columns: columns(),
        key: vec![0],
    };
    plan_over(TABLES.iter().map(shape).collect(), &MODELS)
});

/// Long after the last transaction, and after the engine wrote that the source is quiet.
const QUIET: Duration = Duration::from_secs(600);

/// How long a thread that saves waits for `with_open_saves` at most, in real time. It needs
/// that only when a run fails while it has a batch: then nothing says that it waits for the save.
const PATIENCE: Duration = Duration::from_secs(5);

/// What every wait in a world is a multiple of, so that `with_open_saves` can move the clock by
/// this much and miss nothing.
const TICK: Duration = Duration::from_millis(100);

/// Something that a run does for good.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Step {
    MakeState,
    /// In place of a pipeline whose copies were never made.
    MakeStateAgain,
    MakeCopies,
    /// The state notes that the copies are made.
    NoteCopies,
    /// The state has more rows of a table in its mirror, and how far the reads are.
    SaveRead,
    /// The same once the table is read to its end.
    SaveTableRead,
    SaveReadEnd,
    /// The state has the rows that were read again, and where the next round ends.
    SaveReadAgain,
    SaveCaughtUp,
    /// The destination flushes rows of a table that has more, and the state saves that.
    FillFlush,
    SaveFill,
    /// The same once every row of the table is written.
    TableEnd,
    SaveTableEnd,
    FillEnd,
    SaveFillEnd,
    /// The flush that gives the copies their names.
    GoLive,
    /// Any other flush of the stream after that.
    Flush,
    /// A save of a position lands, before the copies are written and after. It began a while
    /// ago, and other steps can have come since. Then the position is confirmed.
    Save,
    Confirm,
}

/// Each kind that a run without a death makes, in this order, unless the source is quiet.
/// There can be others in between.
const KINDS: [Step; 19] = [
    Step::MakeState,
    Step::MakeCopies,
    Step::NoteCopies,
    // the tables are read
    Step::SaveRead,
    Step::SaveTableRead,
    Step::SaveReadEnd,
    // the mirrors catch up
    Step::Save,
    Step::Confirm,
    Step::SaveCaughtUp,
    // the copies are written
    Step::FillFlush,
    Step::SaveFill,
    Step::TableEnd,
    Step::SaveTableEnd,
    Step::FillEnd,
    Step::SaveFillEnd,
    // the stream
    Step::GoLive,
    Step::Flush,
    Step::Save,
    Step::Confirm,
];

/// What a run died before, or in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Died {
    Before(Step),
    /// This call, which leaves nothing behind, but takes a while, and how many of its kind
    /// went well before it.
    In(&'static str, usize),
}

/// The calls that a run can die in.
const CALLS: [&str; 2] = ["start", "stop"];

/// When a run dies. Every call after that fails.
#[derive(Debug, Clone, Copy)]
enum Fuse {
    /// After so many steps: the next one does not happen.
    Steps(usize),
    /// In one of `CALLS`, after so many of its kind.
    Call(usize, usize),
}

impl Fuse {
    /// Every fuse in turn, from `Steps(0)` on: the next one of its kind, or the first one of
    /// the next kind once a run `survived` this one.
    fn next(self, survived: bool) -> Option<Fuse> {
        match self {
            Fuse::Steps(steps) if !survived => Some(Fuse::Steps(steps + 1)),
            Fuse::Call(call, before) if !survived => Some(Fuse::Call(call, before + 1)),
            Fuse::Steps(_) => Some(Fuse::Call(0, 0)),
            Fuse::Call(call, _) => (call + 1 < CALLS.len()).then_some(Fuse::Call(call + 1, 0)),
        }
    }
}

/// What happens on the source between a death and the next run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Meanwhile {
    Nothing,
    /// It commits its next transaction.
    Commits,
    /// It crashes too. It writes the slot's position to disk only now and then, so the slot
    /// is back at the one it was told before the last.
    SlotBackByOne,
    SlotBackToFirst,
    /// It is a standby, which crashes and starts again from long before: at first it shows no
    /// transaction at all, and then one more with each call.
    FallsBack,
}

const MEANWHILE: [Meanwhile; 5] = [
    Meanwhile::Nothing,
    Meanwhile::Commits,
    Meanwhile::SlotBackByOne,
    Meanwhile::SlotBackToFirst,
    Meanwhile::FallsBack,
];

fn show(position: Position) -> String {
    format!("{:#x}", number_of(position))
}

/// How the message of a call that comes after the death ends.
const DIED: &str = "the run has died";

/// Why a call fails.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Fault {
    Died,
    /// The real one refuses this too, and then a person has to help.
    Refused(String),
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Fault::Died => f.write_str(DIED),
            Fault::Refused(why) => f.write_str(why),
        }
    }
}

impl std::error::Error for Fault {}

impl StartsOver for Fault {
    fn starts_over(&self) -> bool {
        false
    }
}

impl From<Fault> for StoreError {
    fn from(fault: Fault) -> StoreError {
        StoreError::Io(io::Error::other(fault))
    }
}

fn refused(why: impl Into<String>) -> Fault {
    Fault::Refused(why.into())
}

/// The copies and what is recorded with them.
#[derive(Debug, Clone)]
struct Copies {
    pairing: PairingId,
    names: StreamNames,
    shapes: Vec<CopyShape>,
    /// Each copy's rows, in the order of `shapes`.
    rows: Vec<CopyRows>,
    /// The first rows as a change file has them, in which a row that is written twice is there
    /// twice: each with the flush it came with, its copy, and its id.
    first_rows: Vec<(u64, usize, i64)>,
    position: Option<Position>,
    /// The last flush of their first rows.
    flush: u64,
    live: bool,
}

/// A save of a position that has begun.
#[derive(Debug, Clone)]
struct Saving {
    position: Position,
    lands_at: Instant,
    fate: Fate,
    /// What it writes, once its thread is there.
    writes: Vec<Write>,
}

/// What comes of a save.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fate {
    /// Its thread waits for the disk.
    Open,
    Lands,
    /// The run ended before.
    Lost,
}

/// What a run did, and what came after it, for a test that fails.
#[derive(Debug, Clone, Default)]
struct Run {
    steps: Vec<Step>,
    died: Option<Died>,
    /// Whether the save that was open then landed.
    landed: bool,
    then: Option<Meanwhile>,
}

/// What outlives a run, and what the runs so far did to it.
#[derive(Clone)]
struct Lasting {
    history: Arc<History>,
    /// How many of its transactions are committed.
    committed: usize,
    /// How many of these, the last ones, the source does not show yet after it fell back.
    behind: usize,
    /// How many calls the source had since the last of them.
    calls_since: usize,
    /// Those that no read sees yet, by their index, and when one will. `None` until their
    /// position is confirmed.
    unseen: BTreeMap<usize, Option<Instant>>,
    slot: Position,
    /// Every position that the slot was told, the first one included, in order.
    told: Vec<Position>,
    /// Where the source was when the engine last asked. Once the copies are written, that is
    /// where they may go live.
    written_until: Position,
    /// What the destination has made durable. `None` before it has copies.
    copies: Option<Copies>,
    /// The state file's entries. `None` when there is no file.
    state: Option<Entries>,
    state_is_open: bool,
    /// The save that runs. After a death it stays here: it may have landed or not.
    saving: Option<Saving>,
    /// How many saves of a position have begun.
    saves: usize,
    /// Whether the engine may be looking a row up, on another thread: from when it has a batch
    /// until it asks for more.
    looks_up: bool,
    /// Whether the engine waits for the stream's next event, among other things.
    is_asked: bool,
    /// When the run is stopped.
    stops_at: Instant,
    /// When the run dies; `None` for never. Each step takes one off `Fuse::Steps`.
    fuse: Option<Fuse>,
    /// How many of each of `CALLS` it made.
    calls: BTreeMap<&'static str, usize>,
    /// Whether the last page of a mirror was empty: its table is written then.
    mirror_is_over: bool,
    /// The rows that were asked for again in this round.
    asked: BTreeSet<(usize, i64)>,
    /// Those that changed in this round, and whether the engine can know that they are exact.
    changed: BTreeMap<(usize, i64), bool>,
    met: BTreeSet<Met>,
    /// Whether the last session at the destination ended with writes that it had neither made
    /// durable nor discarded.
    left_open: bool,
    runs: Vec<Run>,
}

impl Lasting {
    fn died(&self) -> Option<Died> {
        self.runs.last().and_then(|run| run.died)
    }

    fn run(&mut self) -> &mut Run {
        self.runs.last_mut().expect("a run does this")
    }

    fn alive(&self) -> Result<(), Fault> {
        match self.died() {
            None => Ok(()),
            Some(_) => Err(Fault::Died),
        }
    }

    /// Lets `effect` happen for good if the fuse does.
    fn step(&mut self, step: Step, effect: impl FnOnce(&mut Lasting)) -> Result<(), Fault> {
        self.alive()?;
        if let Some(Fuse::Steps(left)) = &mut self.fuse {
            let Some(rest) = left.checked_sub(1) else {
                self.run().died = Some(Died::Before(step));
                return Err(Fault::Died);
            };
            *left = rest;
        }
        effect(self);
        self.run().steps.push(step);
        self.assert_in_order();
        Ok(())
    }

    /// One of `CALLS`, which the run may die in. What is lasting is as if it died before the
    /// next step, but the run finds out in another place.
    fn call(&mut self, call: &'static str) -> Result<(), Fault> {
        self.alive()?;
        let calls = self.calls.get(call).copied().unwrap_or(0);
        if let Some(Fuse::Call(of, before)) = self.fuse
            && (CALLS[of], before) == (call, calls)
        {
            self.run().died = Some(Died::In(call, before));
        }
        self.calls.insert(call, calls + 1);
        self.alive()
    }

    /// The slot is never past the saved position, nor that past the destination's once the
    /// copies are written. Their flushes keep the same order between the state and the
    /// destination.
    fn assert_in_order(&self) {
        let slot = self.slot;
        let Some(state) = &self.state else {
            assert_eq!(slot, self.told[0], "nothing is saved");
            return;
        };
        let saved = self.saved("position");
        assert!(
            slot <= saved,
            "out of order: the slot at {}, the state at {}",
            show(slot),
            show(saved)
        );
        let copies = self.copies.as_ref();
        if self.step_of_the_copy() == 4 {
            // Without a position of its own the destination has the copies as they were written.
            let destination = copies.and_then(|copies| copies.position);
            let destination = destination.unwrap_or(self.saved("written_at"));
            assert!(
                saved <= destination,
                "out of order: the state at {}, the destination at {}",
                show(saved),
                show(destination)
            );
        }
        let saved = u64::from_be_bytes(meta(state, "flush").try_into().unwrap());
        let flush = copies.map_or(0, |copies| copies.flush);
        assert!(
            saved <= flush,
            "out of order: the state has flush {saved} of the copies, the destination {flush}"
        );
    }

    /// A position that the state has.
    fn saved(&self, key: &'static str) -> Position {
        let state = self.state.as_ref().expect("the file is there");
        Position::from_bytes(meta(state, key).try_into().unwrap())
    }

    /// Which rows a table of the state is about whose keys are those of the mirrors.
    fn named_in(&self, table: Table) -> BTreeSet<(usize, i64)> {
        let state = self.state.as_ref().expect("the file is there");
        let named = page_of(state, table, &[], usize::MAX);
        named.iter().map(|(key, _)| row_named(key)).collect()
    }

    /// While the tables are read, each mirror has the rows that the state says were read. At
    /// the end of each round of step 2, every row is exact but for the missing values. From
    /// step 3 on the mirrors are the tables as of the saved position.
    fn assert_mirrors(&self) {
        let state = self.state.as_ref().expect("the file is there");
        let step = self.step_of_the_copy();
        let position = self.saved("position");
        if step == 2 && position < self.saved("mirror_end") {
            return;
        }
        let form = RowForm::new(&columns());
        let mut mirrors = [Rows::new(), Rows::new()];
        for (key, row) in page_of(state, "mirrors", &[], usize::MAX) {
            let (table, id) = row_named(&key);
            let row = without_checksum(&key, &row).expect("its checksum is right");
            let row = form.read(&row).expect("it is a row");
            let row: Vec<Option<i64>> = row.into_iter().map(number_in).collect();
            assert_eq!(
                row[0],
                Some(id),
                "a row of {} has another key",
                TABLES[table]
            );
            mirrors[table].insert(id, row[1..].try_into().unwrap());
        }
        if step == 1 {
            for (mirror, table) in mirrors.iter().zip(TABLES) {
                let read = &state[&("read", format!("public.{table}").into())];
                let rows = u64::from_be_bytes(read[1..9].try_into().unwrap());
                assert_eq!(mirror.len() as u64, rows, "the rows read of {table}");
            }
            return;
        }
        let mut expected = self.history.tables_at(position).clone();
        let marked = self.named_in("missing");
        assert!(step == 2 || marked.is_empty(), "values are missing");
        for (table, id) in marked {
            let row = expected[table].get_mut(&id).expect("a row has the mark");
            row[BIG] = None;
        }
        for ((mirror, expected), table) in mirrors.iter().zip(&expected).zip(TABLES) {
            assert_eq!(mirror, expected, "mirror {table} at {}", show(position));
        }
    }

    /// The copies have the rows of the models at their position, also while nobody sees them.
    fn assert_rows(&self, copies: &Copies) {
        // Without one of their own they are as they were written.
        let position = copies.position.unwrap_or_else(|| self.saved("written_at"));
        let expected = self.history.copies_at(position);
        for ((rows, expected), (model, _)) in copies.rows.iter().zip(expected).zip(MODELS) {
            assert_eq!(rows, expected, "copy {model} at {}", show(position));
        }
    }

    /// Every row of the copies is written, and each one once.
    fn assert_first_rows(&self, copies: &Copies) {
        let expected = self.history.copies_at(self.saved("position"));
        for (copy, (expected, (model, _))) in expected.iter().zip(MODELS).enumerate() {
            assert_eq!(copies.rows[copy], *expected, "the first rows of {model}");
            let ids = copies.first_rows.iter().filter(|(_, of, _)| *of == copy);
            let ids: Vec<i64> = ids.map(|(.., id)| *id).collect();
            let once: Vec<i64> = expected.keys().copied().collect();
            assert_eq!(ids, once, "the first rows of {model} in a change file");
        }
    }

    /// The last run ended by itself: everything has come all the way, and the source knows.
    fn assert_current(&self) {
        assert_eq!(self.shown(), self.history.transactions.len());
        let copies = self.copies.as_ref().expect("the copies are made");
        assert!(copies.live, "the copies are hidden");
        self.assert_rows(copies);
        assert_eq!(
            copies.position,
            Some(self.head()),
            "the destination's position"
        );
        // and so is the saved one, which is between them
        assert_eq!(self.slot, self.head(), "the slot's position");
        self.assert_mirrors();
        let state = self.state.as_ref().unwrap();
        assert_eq!(meta(state, "made"), [1], "the copies are noted");
    }

    /// How many transactions the source shows, unless somebody waits for one of them.
    fn shown(&self) -> usize {
        self.committed - self.behind
    }

    /// Where the source's WAL ends.
    fn head(&self) -> Position {
        let last = self.shown().checked_sub(1);
        at(last.map_or(FIRST, |last| self.history.transactions[last].head))
    }

    fn is_seen(&self, transaction: usize) -> bool {
        match self.unseen.get(&transaction) {
            None => true,
            Some(seen_at) => seen_at.is_some_and(|at| at <= Instant::now()),
        }
    }

    /// The rows of a source table that a read finds now.
    fn table(&self, table: usize) -> Rows {
        let is_seen = |transaction| self.is_seen(transaction);
        self.history.table_seen(table, self.shown(), is_seen)
    }

    /// An earlier transaction that the next one has to wait for, by its index. Postgres lets
    /// nobody change a row that another transaction has changed until that one is over, and
    /// that is when others see it.
    fn blocker(&self) -> Option<usize> {
        let next = self.history.transactions.get(self.committed)?;
        let mut unseen = self.unseen.keys().copied();
        unseen.find(|earlier| {
            !self.is_seen(*earlier) && next.conflicts(&self.history.transactions[*earlier])
        })
    }

    /// Commits the next transaction, unless there is none, or it has to wait.
    fn commit(&mut self) -> bool {
        if self.committed == self.history.transactions.len() || self.blocker().is_some() {
            return false;
        }
        match self.history.transactions[self.committed].seen {
            Seen::AtOnce => {}
            Seen::Later(later) => {
                let seen_at = Instant::now() + later;
                self.unseen.insert(self.committed, Some(seen_at));
            }
            Seen::OnceConfirmed(_) => _ = self.unseen.insert(self.committed, None),
        }
        self.committed += 1;
        self.calls_since = 0;
        true
    }

    /// When the next transaction commits.
    fn next_commits(&self) -> Option<Commits> {
        let next = self.history.transactions.get(self.committed);
        next.map(|next| next.commits)
    }

    /// Commits the next transaction if it is one that commits now.
    fn commit_if(&mut self, now: Commits) {
        if self.next_commits() == Some(now) {
            assert!(self.commit(), "it has to wait");
        }
    }

    /// The source has a call, and goes on by itself meanwhile.
    fn goes_on(&mut self) {
        self.behind = self.behind.saturating_sub(1);
        let now = self.step_of_the_copy();
        while let Some(Commits::InStep(step, calls)) = self.next_commits() {
            let is_due = now > step || (now == step && self.calls_since >= calls);
            if !is_due || !self.commit() {
                break;
            }
        }
        self.calls_since += 1;
    }

    /// The step of the first copy that the state is in.
    fn step_of_the_copy(&self) -> u8 {
        meta(self.state.as_ref().expect("the file is there"), "step")[0]
    }

    /// The slot may forget everything before `position`. It never goes back for that.
    fn tell(&mut self, position: Position) -> Result<(), Fault> {
        self.step(Step::Confirm, |world| {
            if position > world.slot {
                world.slot = position;
                world.told.push(position);
            }
            let history = world.history.clone();
            for (transaction, seen_at) in &mut world.unseen {
                let Transaction { end, seen, .. } = history.transactions[*transaction];
                if let (Seen::OnceConfirmed(later), None) = (seen, &seen_at)
                    && at(end) <= position
                {
                    *seen_at = Some(Instant::now() + later);
                }
            }
        })
    }

    /// The engine is about to save this position.
    fn save_begins(&mut self, position: Position) {
        let saves = &self.history.saves;
        let takes = saves[self.saves % saves.len()];
        self.saves += 1;
        self.saving = Some(Saving {
            position,
            lands_at: Instant::now() + takes,
            fate: Fate::Open,
            writes: Vec::new(),
        });
    }

    /// Whether a save is open, and the run has nothing to do before some time has gone by. A
    /// lookup on another thread takes none.
    fn waits_for_time(&self) -> bool {
        let saving = self.saving.as_ref();
        saving.is_some_and(|saving| saving.fate == Fate::Open) && !self.looks_up
    }

    /// The save that was open when the run died landed all the same.
    fn land(&mut self) {
        let saving = self.saving.take().expect("a save was open");
        apply(
            &saving.writes,
            self.state.as_mut().expect("the file is there"),
        );
        self.run().landed = true;
        self.assert_in_order();
        self.assert_mirrors();
    }

    fn wait_for_the_next_run(&mut self, meanwhile: Meanwhile) {
        self.run().then = Some(meanwhile);
        if matches!(
            meanwhile,
            Meanwhile::SlotBackByOne | Meanwhile::SlotBackToFirst
        ) {
            // No commit waits for a standby any more, and everybody sees them all.
            self.unseen.clear();
        }
        match meanwhile {
            Meanwhile::Nothing => {}
            Meanwhile::Commits => _ = self.commit(),
            Meanwhile::SlotBackByOne => self.slot_back_by_one(),
            Meanwhile::SlotBackToFirst => self.slot = self.told[0],
            Meanwhile::FallsBack => self.behind = self.committed,
        }
    }

    /// The slot is where it was before it was told the last position.
    fn slot_back_by_one(&mut self) {
        let mut before = self.told.iter().rev();
        if let Some(before) = before.find(|told| **told < self.slot) {
            self.slot = *before;
        }
    }
}

/// What the state says of itself under `key`.
fn meta<'a>(state: &'a Entries, key: &'static str) -> &'a [u8] {
    &state[&("meta", key.into())]
}

/// The table and the id of the row that has this key in the mirrors. Their numbers are in the
/// order of the names, as the tables are.
fn row_named(key: &Bytes) -> (usize, i64) {
    let (number, key) = key.split_first_chunk().expect("a number comes first");
    let key = RowKey::from_bytes(key, &[ValueKind::Int64]).expect("a key is one id");
    (u32::from_be_bytes(*number) as usize, id_of(&key))
}

fn id_of(key: &RowKey) -> i64 {
    match key.0[..] {
        [KeyValue::Int(id)] => id,
        _ => panic!("a key is one id: {key:?}"),
    }
}

/// The world as a run's source, destination, and state hold it.
#[derive(Clone)]
struct World(Arc<Shared>);

struct Shared {
    lasting: Mutex<Lasting>,
    /// For the thread of a save that is open, when its fate is known.
    fate_is_known: Condvar,
}

impl World {
    /// Before the first run.
    fn new(history: &Arc<History>) -> World {
        World::with(Lasting {
            history: history.clone(),
            committed: 0,
            behind: 0,
            calls_since: 0,
            unseen: BTreeMap::new(),
            slot: at(FIRST),
            told: vec![at(FIRST)],
            written_until: at(FIRST),
            copies: None,
            state: None,
            state_is_open: false,
            saving: None,
            saves: 0,
            looks_up: false,
            is_asked: false,
            stops_at: Instant::now(),
            fuse: None,
            calls: BTreeMap::new(),
            mirror_is_over: false,
            asked: BTreeSet::new(),
            changed: BTreeMap::new(),
            met: BTreeSet::new(),
            left_open: false,
            runs: Vec::new(),
        })
    }

    fn with(lasting: Lasting) -> World {
        World(Arc::new(Shared {
            lasting: Mutex::new(lasting),
            fate_is_known: Condvar::new(),
        }))
    }

    /// With the history written by hand.
    fn by_hand() -> World {
        World::new(&BY_HAND)
    }

    /// The same, but everything is committed before the slot is made, and nothing comes
    /// after. So the mirrors are current once they are read, and the stream brings nothing.
    fn quiet() -> World {
        let world = World::by_hand();
        {
            let mut now = world.now();
            now.committed = now.history.transactions.len();
            now.slot = now.head();
            now.told = vec![now.slot];
        }
        world
    }

    /// Another world that is as this one is now.
    fn copy(&self) -> World {
        World::with(self.now().clone())
    }

    /// Also after an assertion failed, while the test unwinds.
    fn now(&self) -> MutexGuard<'_, Lasting> {
        let Shared { lasting, .. } = &*self.0;
        lasting.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// What the death of the last run can have left. If a save was open then, that can have
    /// landed or not. For a run that died just before the save landed, only one of the two is
    /// here: the next fuse has the other.
    fn left_by_the_death(&self) -> Vec<World> {
        let is_either = {
            let mut world = self.now();
            let is_open = world.saving.is_some();
            if is_open {
                world.met.insert(Met::SaveOpenOverADeath);
            }
            is_open && world.died() != Some(Died::Before(Step::Save))
        };
        let mut left = vec![self.copy()];
        if is_either {
            let landed = self.copy();
            let _show = ShowRuns(&landed);
            landed.now().land();
            left.push(landed.clone());
        }
        left
    }

    /// Runs until the source is quiet, or until `fuse` ends it. Gives whether it ended by
    /// itself. Any other end needs a person, and fails the test.
    async fn run(&self, fuse: Option<Fuse>) -> bool {
        self.run_for(QUIET, fuse).await
    }

    /// The same with a stop after so long.
    async fn run_for(&self, limit: Duration, fuse: Option<Fuse>) -> bool {
        let _show = ShowRuns(self);
        {
            let mut world = self.now();
            world.fuse = fuse;
            world.calls.clear();
            world.asked.clear();
            world.changed.clear();
            world.saving = None;
            world.stops_at = Instant::now() + limit;
            world.runs.push(Run::default());
        }
        let ended = self.with_open_saves(self.run_to_its_end(limit)).await;
        let world = self.now();
        assert!(!world.state_is_open, "the run holds the state still");
        match (ended, world.died()) {
            (Ok(()), None) => {
                assert!(
                    !world.left_open,
                    "a stop leaves the destination's writes open"
                );
                true
            }
            // A confirmation cannot fail, and this one was the last call of a stop.
            (Ok(()), Some(Died::Before(Step::Confirm))) => false,
            (Err(error), Some(_)) if error.to_string().contains(DIED) => false,
            (Ok(()), Some(died)) => panic!("the run went on although it died: {died:?}"),
            (Err(error), _) => panic!("the run needs a person: {error}"),
        }
    }

    async fn run_to_its_end(&self, limit: Duration) -> Result<(), RunError> {
        let dir = StateDir::kept_by(Path::new("/srv/slip/state"), Arc::new(self.clone()));
        let state = State::open(&dir)?;
        let source = WorldSource {
            world: self.clone(),
            history: self.now().history.clone(),
            names: names("slot_a"),
            next: 0,
            next_at: None,
            queue: VecDeque::new(),
            batches_given: 0,
            streams: false,
            given: None,
            ended: None,
        };
        let dest = WorldDest {
            world: self.clone(),
            checked: false,
            write: None,
        };
        let timings = self.now().history.timings;
        run_with(source, dest, &dir, state, timings, sleep(limit)).await
    }

    /// Polls `run` to its end, and lets each save of a position take the time that the history
    /// gives it. tokio's paused clock stands still while a blocking thread works, and a save is
    /// one that waits. So this moves the clock while one is open, whenever `run` has nothing to
    /// do but wait for it. Nothing here depends on how quick a thread is.
    async fn with_open_saves<T>(&self, run: impl Future<Output = T>) -> T {
        let _lost = LostWithTheRun(self);
        let mut run = std::pin::pin!(run);
        loop {
            let is_waiting = poll_fn(|_| match self.now().waits_for_time() {
                true => Poll::Ready(()),
                false => Poll::Pending,
            });
            tokio::select! {
                biased;
                ended = &mut run => return ended,
                () = is_waiting => {}
            }
            let (died, lands_at) = {
                let world = self.now();
                (
                    world.died(),
                    world.saving.as_ref().map(|saving| saving.lands_at),
                )
            };
            if died.is_some() {
                self.end_save(Fate::Lost);
            } else if lands_at <= Some(Instant::now()) {
                self.end_save(Fate::Lands);
            } else {
                self.now().meets_a_wait();
                advance(TICK).await;
            }
        }
    }

    /// Says what comes of the open save, if there is one.
    fn end_save(&self, fate: Fate) {
        if let Some(saving) = &mut self.now().saving
            && saving.fate == Fate::Open
        {
            saving.fate = fate;
            self.0.fate_is_known.notify_all();
        }
    }

    /// The next run after a death goes on by itself, and brings everything up to date.
    async fn assert_resumes(&self) {
        assert!(self.run(None).await);
        self.assert_current();
    }

    fn assert_current(&self) {
        let _show = ShowRuns(self);
        self.now().assert_current();
    }
}

/// Ends the open save when an assertion fails in a run. Its thread would wait on, and the test
/// for it.
struct LostWithTheRun<'a>(&'a World);

impl Drop for LostWithTheRun<'_> {
    fn drop(&mut self) {
        self.0.end_save(Fate::Lost);
    }
}

/// Shows the history, if it is a random one, and what the runs did when a test fails.
struct ShowRuns<'a>(&'a World);

impl Drop for ShowRuns<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            let world = self.0.now();
            eprintln!("{}the steps of each run:", world.history);
            for (number, run) in (1..).zip(&world.runs) {
                let Run {
                    steps,
                    died,
                    landed,
                    then,
                } = run;
                eprintln!("  run {number}: {steps:?}");
                if let Some(died) = died {
                    let landed = if *landed { ", and its save landed" } else { "" };
                    eprintln!("    died: {died:?}{landed}");
                }
                if let Some(then) = then {
                    eprintln!("    then on the source: {then:?}");
                }
            }
        }
    }
}

/// The columns of either table.
fn columns() -> Vec<ColumnSpec> {
    let column = |name: &str| ColumnSpec {
        name: name.to_string(),
        kind: ValueKind::Int64,
        size: None,
        source_type: None,
    };
    ["id", "n", "big", "twin"].map(column).into()
}

fn number_in(value: ValueRef<'_>) -> Option<i64> {
    match value {
        ValueRef::Int(n) => Some(n),
        ValueRef::Null => None,
        other => panic!("every value is a number, not {other:?}"),
    }
}

/// The id of a row, and the values after it.
fn row_in(batch: &ChangeBatch, row: usize) -> (i64, Vec<Option<i64>>) {
    let id = number_in(batch.value(0, row)).expect("an id is never NULL");
    let values = 1..batch.columns().len();
    let values = values.map(|column| number_in(batch.value(column, row)));
    (id, values.collect())
}

/// One run's session on the source.
struct WorldSource {
    world: World,
    history: Arc<History>,
    names: StreamNames,
    /// The transaction to send next, and when, once that is known: also after `next` was
    /// dropped.
    next: usize,
    next_at: Option<Instant>,
    /// What comes before that, each with how long after the event before it.
    queue: VecDeque<(Duration, SourceEvent)>,
    /// How many batches the stream gave of the transaction before `next`.
    batches_given: usize,
    /// Whether it was started, and not stopped since.
    streams: bool,
    /// The end of the last transaction that this session gave, or a position after it.
    given: Option<Position>,
    /// The end of the last transaction that it gave.
    ended: Option<Position>,
}

impl WorldSource {
    /// The rows that a read finds, as inserts.
    fn found(&self, table: usize, rows: &[(i64, Row)]) -> Option<ChangeBatch> {
        let rows: Vec<Change> = rows
            .iter()
            .map(|(id, row)| Change::Insert(*id, *row))
            .collect();
        (!rows.is_empty()).then(|| self.changes(table, &rows).batch)
    }

    fn changes(&self, table: usize, changes: &[Change]) -> SourceChanges {
        let mut batch = ChangeBatchBuilder::new(&columns(), &[0]);
        let mut omitted = Vec::new();
        let mut rows = 0;
        let mut push = |op, id, [n, big, twin]: Row, sent| {
            let big = match sent {
                Big::Sent => big,
                Big::LeftOut => {
                    omitted.push((rows, BIG_COLUMN));
                    None
                }
            };
            let values = [Some(id), n, big, twin];
            batch.push(op, &values.map(|n| n.map_or(ValueRef::Null, ValueRef::Int)));
            rows += 1;
        };
        for change in changes {
            match *change {
                Change::Insert(id, row) => push(Op::Insert, id, row, Big::Sent),
                Change::Update(id, row, big) => push(Op::Upsert, id, row, big),
                Change::Move(from, to, row, big) => {
                    push(Op::Delete, from, [None; 3], Big::Sent);
                    push(Op::Insert, to, row, big);
                }
                Change::Delete(id) => push(Op::Delete, id, [None; 3], Big::Sent),
                Change::Truncate => panic!("a truncate comes alone"),
            }
        }
        SourceChanges {
            batch: batch.finish(&PLAN.tables[table].table),
            omitted,
        }
    }

    /// Queues the next transaction, which is committed by now, the position that the stream tells
    /// after it, and where the WAL ends when it was the last one.
    fn send(&mut self) {
        let history = self.history.clone();
        let transaction = &history.transactions[self.next];
        let begin = SourceEvent::Begin {
            commit: at(transaction.commit),
            committed_at: UNIX_EPOCH,
            id: TransactionId(transaction.commit.to_be_bytes().to_vec()),
        };
        self.queue.push_back((Duration::ZERO, begin));
        for (table, changes) in &transaction.batches {
            let event = match changes[..] {
                [Change::Truncate] => SourceEvent::Truncate {
                    table: PLAN.tables[*table].table.clone(),
                },
                _ => SourceEvent::Changes(self.changes(*table, changes)),
            };
            self.queue.push_back((transaction.spread, event));
        }
        let commit = SourceEvent::Commit {
            end: at(transaction.end),
            committed_at: UNIX_EPOCH,
        };
        self.queue.push_back((transaction.spread, commit));
        self.next += 1;
        self.batches_given = 0;
        if let Some(position) = transaction.tells {
            let progress = SourceEvent::Progress {
                position: at(position),
            };
            self.queue.push_back((Duration::ZERO, progress));
        }
        self.tell_the_head();
    }

    /// Whether it gave a transaction's `Begin`, and not its `Commit`. The rest of one waits in
    /// the queue.
    fn is_inside(&self) -> bool {
        let next = self.queue.front().map(|(_, event)| event);
        !matches!(
            next,
            None | Some(SourceEvent::Begin { .. } | SourceEvent::Progress { .. })
        )
    }

    /// Queues where the WAL ends, if everything before that is sent.
    fn tell_the_head(&mut self) {
        let world = self.world.now();
        if self.next == world.shown() {
            let progress = SourceEvent::Progress {
                position: world.head(),
            };
            self.queue.push_back((Duration::ZERO, progress));
        }
    }

    /// Notes what the engine has with an event that it is given.
    fn gives(&mut self, event: &SourceEvent) {
        let mut world = self.world.now();
        match event {
            SourceEvent::Changes(_) | SourceEvent::Truncate { .. } => {
                world.looks_up = true;
                world.meets((self.next - 1, self.batches_given));
                self.batches_given += 1;
            }
            SourceEvent::Commit { end, .. } => {
                (self.given, self.ended) = (Some(*end), Some(*end));
                match world.step_of_the_copy() {
                    2 => world.goes_on(),
                    _ if world.saving.is_some() => _ = world.met.insert(Met::TransactionInASave),
                    _ => {}
                }
            }
            SourceEvent::Progress { position } => self.given = self.given.max(Some(*position)),
            SourceEvent::Begin { .. } => {}
        }
    }
}

/// The source is asked for its next event, as long as this lives.
struct Asked(World);

impl Asked {
    fn of(world: &World) -> Asked {
        let mut now = world.now();
        (now.is_asked, now.looks_up) = (true, false);
        Asked(world.clone())
    }
}

impl Drop for Asked {
    fn drop(&mut self) {
        self.0.now().is_asked = false;
    }
}

/// What the source remembers of a position that the slot is told: that it was.
fn told(position: Position) -> RecordChange {
    RecordChange::Put {
        key: position.to_bytes().to_vec(),
        value: Vec::new(),
    }
}

impl Source for WorldSource {
    type Error = Fault;

    fn start_over(&self) -> String {
        "on the source:\n    make the slot again".to_string()
    }

    fn names(&self) -> &StreamNames {
        &self.names
    }

    fn show(&self, position: Position) -> String {
        show(position)
    }

    fn begin(&mut self) -> (Position, Vec<RecordChange>) {
        let slot = self.world.now().slot;
        (slot, vec![told(slot)])
    }

    fn remember(&mut self, saved: Position) -> Vec<RecordChange> {
        // Where the destination is says nothing of what the engine went through.
        assert!(Some(saved) <= self.given, "saved what this run did not see");
        // A save takes along every change that the mirrors have. In step 2 no comparison would
        // tell: until a round is over, nobody knows what the mirrors have to be.
        assert!(!self.is_inside(), "a save begins inside a transaction");
        assert!(
            self.ended <= Some(saved),
            "a save is before what the mirrors have"
        );
        self.world.now().save_begins(saved);
        vec![told(saved)]
    }

    /// S28 to S30.
    async fn check_resume(&mut self, resume: &Resume<'_>) -> Result<(), ResumeError<Fault>> {
        let Resume {
            saved,
            destination,
            records,
        } = *resume;
        let (slot, head) = {
            let mut world = self.world.now();
            world.alive().map_err(ResumeError::Source)?;
            // A standby is waited for.
            while world.behind > 0 && world.head() < destination.unwrap_or(saved) {
                world.behind -= 1;
            }
            (world.slot, world.head())
        };
        let known = records.get(&slot.to_bytes()).map_err(ResumeError::State)?;
        let why = if head < destination.unwrap_or(saved) {
            format!("the source ends at {}, before the copies", show(head))
        } else if slot > saved {
            format!("the slot at {} is past the state", show(slot))
        } else if known.is_none() {
            format!("the slot at {} was never told that", show(slot))
        } else {
            return Ok(());
        };
        Err(ResumeError::Source(refused(why)))
    }

    fn plan(&self) -> &Arc<Plan> {
        &PLAN
    }

    fn estimated_rows(&self, _table: usize) -> Option<u64> {
        None
    }

    async fn begin_fill(&mut self, stage: FillStage) -> Result<FillReport, Fault> {
        assert!(!self.streams, "nothing reads the slot in this step");
        let mut world = self.world.now();
        world.alive()?;
        if matches!(stage, FillStage::Writing { .. }) {
            world.commit_if(Commits::BeforeWriting);
        }
        world.goes_on();
        Ok(FillReport::default())
    }

    async fn read_rows(
        &mut self,
        table: usize,
        after: Option<&RowKey>,
    ) -> Result<Option<ChangeBatch>, Fault> {
        sleep(READ_TAKES).await;
        let after = after.map(id_of);
        let rows = {
            let mut world = self.world.now();
            world.alive()?;
            if let Some(after) = after {
                world.commit_if(Commits::BeforeRead(table, after));
            }
            world.goes_on();
            world.table(table)
        };
        let rows = rows.into_iter().filter(|(id, _)| Some(*id) > after);
        let rows: Vec<(i64, Row)> = rows.take(self.history.read_rows).collect();
        Ok(self.found(table, &rows))
    }

    /// As in Postgres, a read does not see a transaction that is not over. So this waits until
    /// each of those that it is given is, as the real one does. It gives up on one that waits
    /// until slip-stream confirms it: nothing is confirmed while the engine waits here.
    async fn read_again(
        &mut self,
        table: usize,
        rows: &[(RowKey, TransactionId)],
    ) -> Result<Option<ChangeBatch>, Fault> {
        assert!(self.streams, "rows are read again while it streams");
        let mut over = Instant::now();
        {
            let mut world = self.world.now();
            world.alive()?;
            world.goes_on();
            for (_, TransactionId(id)) in rows {
                let commit = u64::from_be_bytes(id[..].try_into().unwrap());
                let mut transactions = self.history.transactions.iter();
                let by = transactions.position(|t| t.commit == commit);
                match world.unseen.get(&by.expect("the source named it so")) {
                    None => {}
                    Some(Some(seen_at)) => over = over.max(*seen_at),
                    Some(None) => return Err(refused("a transaction is still not over")),
                }
            }
            if over > Instant::now() {
                world.met.insert(Met::ReadThatWaits);
            }
        }
        sleep_until(over).await;
        sleep(READ_AGAIN_TAKES).await;
        let mut world = self.world.now();
        world.alive()?;
        let asked: Vec<i64> = rows.iter().map(|(key, _)| id_of(key)).collect();
        world.asked.extend(asked.iter().map(|id| (table, *id)));
        let found = world.table(table).into_iter();
        let found: Vec<(i64, Row)> = found.filter(|(id, _)| asked.contains(id)).collect();
        // The change that moved or deleted a row can come right after it was read.
        world.goes_on();
        Ok(self.found(table, &found))
    }

    async fn shown(&mut self) -> Result<Option<Position>, Fault> {
        let world = self.world.now();
        world.alive()?;
        Ok(Some(world.head()))
    }

    async fn fill_end(&mut self) -> Result<Position, Fault> {
        let mut world = self.world.now();
        world.alive()?;
        world.goes_on();
        let reading = world.step_of_the_copy() == 1;
        let mut left = self.history.transactions[world.committed..].iter();
        assert!(
            left.all(|transaction| match transaction.commits {
                Commits::BeforeRead(..) => false,
                Commits::BeforeWriting => reading,
                Commits::InStep(..) | Commits::InStream => true,
            }),
            "a transaction did not commit in its step"
        );
        let seen = world.state.as_ref().unwrap().get(&("meta", "seen".into()));
        if reading && seen.is_some_and(|seen| world.head().to_bytes()[..] < seen[..]) {
            world.met.insert(Met::EndBeforeWhatWasSeen);
        }
        world.written_until = world.head();
        Ok(world.head())
    }

    async fn check_fill(&mut self, _stage: FillStage) -> Result<FillReport, Fault> {
        self.world.now().alive()?;
        Ok(FillReport::default())
    }

    /// Streams from where the slot is, which can be before `after`, and tells it that one.
    async fn start(&mut self, after: Position) -> Result<(), Fault> {
        assert!(!self.streams, "it is started already");
        self.world.now().call("start")?;
        let slot = self.world.now().slot;
        // S20
        if slot > after {
            return Err(refused(format!(
                "the slot at {} is past the state",
                show(slot)
            )));
        }
        let sent = self.history.transactions.iter();
        self.next = sent.take_while(|t| at(t.commit) < slot).count();
        self.streams = true;
        self.tell_the_head();
        let mut world = self.world.now();
        world.alive()?;
        match slot < after {
            true => world.tell(after),
            false => Ok(()),
        }
    }

    async fn stop(&mut self) -> Result<(), Fault> {
        assert!(self.streams, "there is nothing to stop");
        self.world.now().call("stop")?;
        self.queue.clear();
        self.next_at = None;
        self.streams = false;
        if self.history.loses_a_confirmation {
            self.world.now().slot_back_by_one();
        }
        Ok(())
    }

    async fn next(&mut self) -> Result<Option<SourceEvent>, Fault> {
        assert!(self.streams, "only a stream has events");
        let _asked = Asked::of(&self.world);
        loop {
            let after = match (self.queue.front(), self.history.transactions.get(self.next)) {
                (Some((after, _)), _) => *after,
                (None, Some(transaction)) => transaction.pause,
                (None, None) => return std::future::pending().await,
            };
            let next_at = *self.next_at.get_or_insert_with(|| Instant::now() + after);
            if next_at > Instant::now() {
                sleep_until(next_at).await;
            }
            self.world.now().alive()?;
            if let Some((_, event)) = self.queue.pop_front() {
                self.next_at = None;
                self.gives(&event);
                return Ok(Some(event));
            }
            let seen_at = {
                let mut world = self.world.now();
                if self.next < world.shown() {
                    None
                } else if world.behind > 0 {
                    world.behind -= 1;
                    None
                } else if world.step_of_the_copy() < 4 {
                    // Nothing more comes in this step while the engine only waits.
                    Some(None)
                } else if let Some(blocker) = world.blocker() {
                    Some(world.unseen[&blocker])
                } else {
                    world.commit();
                    None
                }
            };
            match seen_at {
                None => {
                    self.next_at = None;
                    self.send();
                }
                Some(Some(seen_at)) => sleep_until(seen_at).await,
                // The engine asks again once it has confirmed something.
                Some(None) => return std::future::pending().await,
            }
        }
    }

    fn confirm(&mut self, position: Position) {
        assert!(self.streams, "nothing sends it to the slot any more");
        // It cannot fail. A dead run does not get to its next event.
        let _ = self.world.now().tell(position);
    }

    /// This comes only after a clean stop. Every transaction that came whole is saved by then,
    /// and the slot was told.
    async fn shutdown(self) {
        let world = self.world.now();
        if !self.streams || world.died().is_some() {
            return;
        }
        let saved = world.saved("position");
        assert_eq!(world.slot, saved, "the slot after a clean stop");
        assert!(
            self.is_inside() || self.ended <= Some(saved),
            "a clean stop does not save the rest"
        );
    }
}

/// One run's session on the destination.
struct WorldDest {
    world: World,
    checked: bool,
    write: Option<Writing>,
}

/// What the session knows once the copies are open.
struct Writing {
    /// The copies as the open transaction leaves them. Lost with the session.
    copies: Copies,
    /// Whether there is one.
    in_txn: bool,
    /// Whether it ends inside a transaction of the source.
    in_source_txn: bool,
    /// Once every row is written.
    fill_end: Option<Position>,
}

/// The writes of an open transaction are lost with the session, as when a connection closes. But
/// after a stop there may be none: see `Destination::discard`.
impl Drop for WorldDest {
    fn drop(&mut self) {
        let is_open = self.write.as_ref().is_some_and(|write| write.in_txn);
        self.world.now().left_open = is_open;
    }
}

impl WorldDest {
    /// The session's writes, while the run lives.
    fn write(&mut self) -> Result<&mut Writing, Fault> {
        self.world.now().alive()?;
        Ok(self.write.as_mut().expect("writes come after open"))
    }

    /// Makes everything written durable.
    fn commit_open(&mut self, step: Step) -> Result<(), Fault> {
        let write = self.write.as_mut().expect("writes come after open");
        let copies = write.copies.clone();
        self.world
            .now()
            .step(step, |world| world.copies = Some(copies))?;
        write.in_txn = false;
        Ok(())
    }

    /// An upsert replaces a row that is there. A delete of one that is not would do nothing,
    /// but no model writes one here: each can be computed for every row.
    fn write_rows(&mut self, copy: usize, batch: &ChangeBatch) -> Result<(), Fault> {
        let write = self.write()?;
        write.in_txn = true;
        let rows = &mut write.copies.rows[copy];
        assert_eq!(batch.key(), [0], "a copy's key is its id");
        let mut is_large_deleted = false;
        for row in 0..batch.num_rows() {
            let (id, values) = row_in(batch, row);
            match batch.op(row) {
                Op::Upsert | Op::Insert => _ = rows.insert(id, values),
                Op::Delete => {
                    let deleted = rows.remove(&id);
                    let (model, _) = MODELS[copy];
                    assert!(deleted.is_some(), "{model} has no row {id} to delete");
                    is_large_deleted |= model == "b_large";
                }
            }
        }
        if is_large_deleted {
            self.world.now().met.insert(Met::LargeRowDeleted);
        }
        Ok(())
    }

    /// A flush of the copies' first rows.
    fn flush_fill(&mut self, number: u64, step: Step) -> Result<(), Fault> {
        let write = self.write()?;
        assert_eq!(write.fill_end, None, "every row is written");
        assert!(number > write.copies.flush, "flush {number} again");
        write.copies.flush = number;
        // Those that came since the last flush have no number yet.
        for (of, ..) in &mut write.copies.first_rows {
            *of = (*of).min(number);
        }
        self.commit_open(step)
    }
}

impl Destination for WorldDest {
    type Error = Fault;

    async fn look(&mut self) -> Result<Option<Found<Fault>>, Fault> {
        let world = self.world.now();
        world.alive()?;
        Ok(world.copies.as_ref().map(|copies| Found {
            names: copies.names.clone(),
            pairing: Ok(copies.pairing),
        }))
    }

    async fn check(&mut self, opening: &Opening<'_>) -> Result<Reached, OpenError<Fault>> {
        let world = self.world.now();
        world.alive()?;
        self.checked = true;
        if opening.standing == Standing::New {
            return Ok(Reached::default());
        }
        let Some(copies) = &world.copies else {
            return Err(refused("there are no copies").into());
        };
        assert_eq!(copies.pairing, opening.pairing);
        assert_eq!(copies.names, *opening.names);
        if copies.shapes != opening.copies {
            return Err(refused("a copy has other columns").into());
        }
        Ok(Reached {
            position: copies.position,
            flush: Some(copies.flush),
            cuts_back: false,
        })
    }

    async fn open(&mut self, opening: &Opening<'_>) -> Result<(), Fault> {
        assert!(self.checked, "open comes after check");
        let mut world = self.world.now();
        world.alive()?;
        if opening.standing == Standing::New {
            if world.copies.is_some() {
                return Err(refused("there are tables with the copies' names"));
            }
            let copies = Copies {
                pairing: opening.pairing,
                names: opening.names.clone(),
                shapes: opening.copies.to_vec(),
                rows: vec![CopyRows::new(); opening.copies.len()],
                first_rows: Vec::new(),
                position: None,
                flush: 0,
                live: false,
            };
            world.step(Step::MakeCopies, |world| world.copies = Some(copies))?;
        }
        let mut copies = world.copies.clone().expect("they are made");
        if let Standing::Filling { flush } = opening.standing {
            // A change file is cut back to what the state has. Tables keep the rows, and get
            // them again.
            copies.first_rows.retain(|(of, ..)| *of <= flush);
        }
        self.write = Some(Writing {
            copies,
            in_txn: false,
            in_source_txn: false,
            fill_end: match opening.standing {
                Standing::Filled { fill_end, .. } => Some(fill_end),
                Standing::New | Standing::Filling { .. } => None,
            },
        });
        Ok(())
    }

    async fn fill_rows(&mut self, writes: &[(usize, ChangeBatch)]) -> Result<(), Fault> {
        sleep(WRITE_TAKES).await;
        assert_eq!(self.write()?.fill_end, None, "every row is written");
        for (copy, batch) in writes {
            self.write_rows(*copy, batch)?;
            let ids = (0..batch.num_rows()).map(|row| row_in(batch, row).0);
            let rows = ids.map(|id| (u64::MAX, *copy, id));
            self.write()?.copies.first_rows.extend(rows);
        }
        Ok(())
    }

    async fn fill_flush(&mut self, number: u64) -> Result<(), Fault> {
        let step = match self.world.now().mirror_is_over {
            true => Step::TableEnd,
            false => Step::FillFlush,
        };
        self.flush_fill(number, step)
    }

    async fn fill_end(&mut self, number: u64, end: Position) -> Result<(), Fault> {
        self.flush_fill(number, Step::FillEnd)?;
        let world = self.world.now();
        world.assert_first_rows(world.copies.as_ref().expect("they are durable"));
        drop(world);
        self.write()?.fill_end = Some(end);
        Ok(())
    }

    async fn changes(&mut self, copy: usize, batch: &ChangeBatch) -> Result<(), Fault> {
        self.write()?.in_source_txn = true;
        self.write_rows(copy, batch)
    }

    async fn truncate(&mut self, copy: usize) -> Result<(), Fault> {
        let write = self.write()?;
        (write.in_txn, write.in_source_txn) = (true, true);
        write.copies.rows[copy].clear();
        Ok(())
    }

    async fn commit(&mut self, end: Position, _committed_at: SystemTime) -> Result<(), Fault> {
        let write = self.write()?;
        assert!(write.fill_end.is_some(), "not every row is written");
        assert!(
            Some(end) > write.copies.position,
            "a transaction it has is written again"
        );
        write.copies.position = Some(end);
        write.in_source_txn = false;
        // Before a later transaction can heal a fault, also one of the same flush.
        let copies = &self.write.as_ref().expect("it writes").copies;
        self.world.now().assert_rows(copies);
        Ok(())
    }

    async fn progress(&mut self, position: Position) -> Result<(), Fault> {
        let write = self.write()?;
        assert!(!write.in_source_txn, "progress inside a transaction");
        assert!(Some(position) >= write.copies.position, "progress back");
        write.copies.position = Some(position);
        Ok(())
    }

    async fn flush(&mut self) -> Result<Option<Position>, Fault> {
        let durable = self.world.now().copies.clone().expect("they are made");
        let write = self.write()?;
        assert!(!write.in_source_txn, "a flush inside a transaction");
        let position = write.copies.position;
        let goes_live =
            !write.copies.live && write.fill_end.is_some_and(|end| position >= Some(end));
        if !write.in_txn && position == durable.position && !goes_live {
            return Ok(position);
        }
        write.copies.live |= goes_live;
        if goes_live {
            let until = self.world.now().written_until;
            assert!(position >= Some(until), "the copies go live too early");
        }
        self.commit_open(match goes_live {
            true => Step::GoLive,
            false => Step::Flush,
        })?;
        let mut world = self.world.now();
        world.assert_rows(world.copies.as_ref().expect("they are durable"));
        if world.saving.is_some() {
            world.met.insert(Met::FlushInASave);
        }
        Ok(position)
    }

    async fn discard(&mut self) -> Result<(), Fault> {
        let durable = self.world.now().copies.clone().expect("they are made");
        let write = self.write()?;
        write.copies = durable;
        (write.in_txn, write.in_source_txn) = (false, false);
        Ok(())
    }

    fn place(&self) -> String {
        "schema search".to_string()
    }

    fn start_over(&self) -> String {
        "in the destination:\n    drop the copies".to_string()
    }
}

/// The state file.
impl Stores for World {
    fn open(&self, _path: &Path) -> Result<Option<Arc<dyn Store>>, StoreError> {
        let mut world = self.now();
        if world.state_is_open {
            return Err(StoreError::InUse);
        }
        world.state_is_open = world.state.is_some();
        Ok(match world.state_is_open {
            true => Some(Arc::new(WorldStore(self.clone()))),
            false => None,
        })
    }

    fn make(&self, _path: &Path, first: &[Write]) -> Result<Arc<dyn Store>, StoreError> {
        let mut world = self.now();
        world.alive()?;
        if world.state.is_some() {
            return Err(StoreError::InUse);
        }
        world.step(Step::MakeState, |world| {
            let mut entries = Entries::new();
            apply(first, &mut entries);
            world.state = Some(entries);
        })?;
        world.assert_mirrors();
        world.state_is_open = true;
        Ok(Arc::new(WorldStore(self.clone())))
    }
}

/// The open state file.
struct WorldStore(World);

impl Drop for WorldStore {
    fn drop(&mut self) {
        self.0.now().state_is_open = false;
    }
}

impl Store for WorldStore {
    fn get(&self, table: Table, keys: &[Bytes]) -> Result<Vec<Option<Bytes>>, StoreError> {
        let world = self.0.now();
        world.alive()?;
        let entries = world.state.as_ref().expect("the file is there");
        Ok(values_of(entries, table, keys))
    }

    fn page(&self, table: Table, from: &[u8], limit: usize) -> Result<Vec<Entry>, StoreError> {
        let mut world = self.0.now();
        world.alive()?;
        let entries = world.state.as_ref().expect("the file is there");
        let page = page_of(entries, table, from, limit);
        if table == "mirrors" {
            // After its last row can come those of the next mirror.
            world.mirror_is_over = !page.iter().any(|(key, _)| key[..4] == from[..4]);
        }
        Ok(page)
    }

    fn save(&self, writes: &[Write]) -> Result<(), StoreError> {
        let mut world = self.0.now();
        let meta = |key: &str| put_in(writes, "meta", key.as_bytes());
        let is_read_again = meta("round").is_some() && meta("step").is_none();
        // Whether a table is done comes first.
        let done = |table| put_into(writes, table).map(|progress| progress[0] == 1);
        let step = if meta("pairing").is_some() {
            Step::MakeStateAgain
        } else if meta("position").is_some() {
            Step::Save
        } else if let Some(step) = meta("step") {
            match step {
                [2] => Step::SaveReadEnd,
                [3] => Step::SaveCaughtUp,
                [4] => Step::SaveFillEnd,
                other => panic!("there is no step {other:?}"),
            }
        } else if is_read_again {
            Step::SaveReadAgain
        } else if let Some(done) = done("read") {
            match done {
                true => Step::SaveTableRead,
                false => Step::SaveRead,
            }
        } else if let Some(done) = done("written") {
            match done {
                true => Step::SaveTableEnd,
                false => Step::SaveFill,
            }
        } else {
            assert!(meta("made").is_some(), "no state saves this: {writes:?}");
            Step::NoteCopies
        };
        if step == Step::Save {
            let saving = world.saving.as_mut();
            saving.expect("the source remembers it").writes = writes.to_vec();
            // Meanwhile the run goes on, and others read what was there before.
            let is_open = |world: &mut Lasting| {
                let saving = world.saving.as_ref();
                saving.is_some_and(|saving| saving.fate == Fate::Open)
            };
            let fate_is_known = &self.0.0.fate_is_known;
            let known = fate_is_known.wait_timeout_while(world, PATIENCE, is_open);
            (world, _) = known.unwrap_or_else(PoisonError::into_inner);
            let saving = world.saving.as_ref();
            if saving.is_some_and(|saving| saving.fate == Fate::Lost) {
                return Err(Fault::Died.into());
            }
        }
        world.step(step, |world| {
            apply(writes, world.state.as_mut().expect("the file is there"));
            if step == Step::Save {
                world.saving = None;
            }
        })?;
        if is_read_again {
            world.meets_a_round();
        }
        world.assert_mirrors();
        Ok(())
    }
}

/// Lets the first run of a `new` world die before any of its steps and in any of its
/// `CALLS`, and the next one go on. Gives the steps of a run that did not die, and the calls
/// that the others died in.
async fn die_at_any_point(new: fn() -> World, meanwhile: Meanwhile) -> (Vec<Step>, Vec<Died>) {
    let mut whole = Vec::new();
    let mut deaths = Vec::new();
    let mut fuse = Some(Fuse::Steps(0));
    while let Some(this) = fuse {
        let world = new();
        let survived = world.run(Some(this)).await;
        if survived {
            world.assert_current();
            whole.clone_from(&world.now().runs[0].steps);
        } else {
            deaths.extend(world.now().died());
            for world in world.left_by_the_death() {
                world.now().wait_for_the_next_run(meanwhile);
                world.assert_resumes().await;
            }
        }
        fuse = this.next(survived);
    }
    let (steps, calls): (Vec<Died>, Vec<Died>) = deaths
        .into_iter()
        .partition(|died| matches!(died, Died::Before(_)));
    // Not one is left out.
    let every: Vec<Died> = whole.iter().copied().map(Died::Before).collect();
    assert_eq!(steps, every);
    eprintln!("{} steps: {whole:?}; also died {calls:?}", whole.len());
    (whole, calls)
}

/// The same with a second run that dies too, at any point of its own.
async fn die_twice(new: fn() -> World, meanwhile: Meanwhile) {
    let mut pairs = 0;
    let mut first = Some(Fuse::Steps(0));
    while let Some(this) = first {
        let once = new();
        let survived = once.run(Some(this)).await;
        first = this.next(survived);
        if survived {
            continue;
        }
        for once in once.left_by_the_death() {
            once.now().wait_for_the_next_run(meanwhile);
            let mut second = Some(Fuse::Steps(0));
            while let Some(this) = second {
                let world = once.copy();
                let survived = world.run(Some(this)).await;
                if survived {
                    world.assert_current();
                } else {
                    for world in world.left_by_the_death() {
                        world.now().wait_for_the_next_run(meanwhile);
                        world.assert_resumes().await;
                        pairs += 1;
                    }
                }
                second = this.next(survived);
            }
        }
    }
    eprintln!("on the source between two runs: {meanwhile:?}; {pairs} pairs of deaths");
}

#[tokio::test(start_paused = true)]
async fn a_run_that_dies_at_any_point_is_resumed() {
    for meanwhile in MEANWHILE {
        let (whole, calls) = die_at_any_point(World::by_hand, meanwhile).await;
        let mut steps = whole.iter();
        for kind in KINDS {
            assert!(steps.any(|step| *step == kind), "no {kind:?}: {whole:?}");
        }
        // The save that begins with the first of these is still open at the second.
        let mut pairs = whole.windows(2);
        let is_open = |pair: &[Step]| pair == [Step::GoLive, Step::Flush];
        assert!(
            pairs.any(is_open),
            "no save is open over a flush: {whole:?}"
        );
        // The start for the mirrors, the one for the copies, and the stop between them.
        let every = [
            Died::In("start", 0),
            Died::In("start", 1),
            Died::In("stop", 0),
        ];
        assert_eq!(calls, every);
    }
}

#[tokio::test(start_paused = true)]
async fn a_run_that_dies_twice_is_resumed() {
    for meanwhile in MEANWHILE {
        die_twice(World::by_hand, meanwhile).await;
    }
}

/// Nothing happens on a quiet source between two runs either: its slot was told only one
/// position, so it has none to fall back to.
#[tokio::test(start_paused = true)]
async fn a_run_on_a_quiet_source_that_dies_at_any_point_is_resumed() {
    let (whole, calls) = die_at_any_point(World::quiet, Meanwhile::Nothing).await;
    // The mirrors are current without a stream, and the copies go live at once, where the
    // slot began: no other position is saved.
    let at_once = [Step::SaveFillEnd, Step::GoLive];
    assert!(whole.ends_with(&at_once), "{whole:?}");
    assert!(!whole.contains(&Step::Save), "{whole:?}");
    assert_eq!(calls, [Died::In("start", 0)]);
}

#[tokio::test(start_paused = true)]
async fn a_run_on_a_quiet_source_that_dies_twice_is_resumed() {
    die_twice(World::quiet, Meanwhile::Nothing).await;
}
