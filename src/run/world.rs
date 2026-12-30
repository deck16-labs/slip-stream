//! A source, a destination, and a state file in memory that outlive a run. What a run does
//! to one of them for good is a step. A run dies after any number of them on purpose, also
//! between two that come microseconds apart, where a kill at random rarely falls, and the
//! next one has to go on.
//!
//! None of the three is kinder than a real one. The destination loses what it had not made
//! durable. The source goes on committing, sends everything after its slot's position
//! again, and its slot can fall back. Each refuses what the real one would, and after every
//! step the order that the engine promises is asserted.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::io;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use tokio::time::{Instant, sleep, sleep_until};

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
use crate::state::store::{Entry, Store, StoreError, Stores, Table, Write};
use crate::state::{State, StateDir};

/// The two tables, by their index in the plan. Each has the columns `id`, its key, and `n`.
const A: usize = 0;
const B: usize = 1;

const TABLES: [&str; 2] = ["a", "b"];

const MODELS: [(&str, &str); 3] = [
    ("a_all", "select * from a"),
    ("b_all", "select * from b"),
    ("b_large", "select id, n * 2 as twice from b where n > 25"),
];

/// The rows of a table, or of a copy: an id, and the one other column.
type Rows = &'static [(i64, i64)];

/// What the tables hold when the slot is made, and where that is. No transaction before the
/// truncate brings the last row of `b`: only the reads do, with the last one.
const FIRST_ROWS: [Rows; 2] = [
    &[(1, 10), (2, 20), (3, 30)],
    &[(1, 10), (2, 20), (3, 30), (4, 40), (5, 50), (9, 90)],
];
const FIRST: u64 = 0x100;

/// How many rows a read gives at most, and how long it takes. At that pace a save comes
/// after every second read, and the rows of a last one wait for the table's end.
const READ_ROWS: usize = 2;
const READ_TAKES: Duration = Duration::from_millis(600);

/// How long the destination takes for the rows of a page of a mirror, which has all rows of
/// its table. So a flush is due before it is known that the table has no more.
const WRITE_TAKES: Duration = Duration::from_millis(1200);

struct Transaction {
    /// Its `Begin.commit` and its `Commit.end`.
    commit: u64,
    end: u64,
    /// Where the source's WAL ends until the next one.
    head: u64,
    commits: Commits,
    /// How long after the one before it the stream has it.
    pause: Duration,
    changes: &'static [Change],
    /// The rows of each copy that has everything up to here, in the order of `MODELS`.
    copies: [Rows; 3],
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Commits {
    /// Just before the read of this table that goes on after this id.
    BeforeRead(usize, i64),
    /// Between the end of the first stream and the first rows that are written.
    BeforeWriting,
    /// While the stream runs.
    InStream,
}

enum Change {
    Insert(usize, i64, i64),
    Update(usize, i64, i64),
    Delete(usize, i64),
    Truncate(usize),
}

use Change::*;

/// Nearly every row changes only once: a later change would hide that one was lost.
/// Positions touch where the contract lets them.
const TRANSACTIONS: [Transaction; 6] = [
    Transaction {
        commit: FIRST,
        end: 0x180,
        head: 0x200,
        commits: Commits::BeforeRead(A, 2),
        pause: Duration::ZERO,
        changes: &[
            Truncate(A),
            Insert(A, 8, 80),
            Insert(A, 9, 90),
            // not read yet: the first is deleted where it never was, the second written twice
            Delete(B, 4),
            Insert(B, 6, 60),
        ],
        copies: [
            &[(8, 80), (9, 90)],
            &[(1, 10), (2, 20), (3, 30), (5, 50), (6, 60), (9, 90)],
            &[(3, 60), (5, 100), (6, 120), (9, 180)],
        ],
    },
    Transaction {
        commit: 0x200,
        end: 0x280,
        head: 0x300,
        commits: Commits::BeforeRead(B, 2),
        pause: Duration::from_millis(150),
        changes: &[
            // read already, so only the stream tells of these three
            Update(B, 1, 100),
            Delete(B, 2),
            Insert(A, 4, 40),
            Update(B, 5, 5),
        ],
        copies: [
            &[(4, 40), (8, 80), (9, 90)],
            &[(1, 100), (3, 30), (5, 5), (6, 60), (9, 90)],
            &[(1, 200), (3, 60), (6, 120), (9, 180)],
        ],
    },
    Transaction {
        commit: 0x300,
        end: 0x380,
        head: 0x380,
        commits: Commits::BeforeWriting,
        pause: Duration::from_millis(300),
        // `b_large` had the first, and never has the last.
        changes: &[Update(B, 3, 3), Insert(A, 10, 100), Insert(B, 10, 10)],
        copies: [
            &[(4, 40), (8, 80), (9, 90), (10, 100)],
            &[(1, 100), (3, 3), (5, 5), (6, 60), (9, 90), (10, 10)],
            &[(1, 200), (6, 120), (9, 180)],
        ],
    },
    Transaction {
        commit: 0x380,
        end: 0x400,
        head: 0x480,
        commits: Commits::InStream,
        pause: Duration::ZERO,
        changes: &[
            Delete(A, 8),
            Update(B, 6, 61),
            // `b_large` has nothing to do for these two
            Update(B, 10, 11),
            Delete(B, 10),
            Delete(B, 9),
        ],
        copies: [
            &[(4, 40), (9, 90), (10, 100)],
            &[(1, 100), (3, 3), (5, 5), (6, 61)],
            &[(1, 200), (6, 122)],
        ],
    },
    Transaction {
        commit: 0x500,
        end: 0x580,
        head: 0x580,
        commits: Commits::InStream,
        pause: Duration::from_millis(300),
        changes: &[Truncate(B), Insert(B, 7, 70)],
        copies: [&[(4, 40), (9, 90), (10, 100)], &[(7, 70)], &[(7, 140)]],
    },
    Transaction {
        commit: 0x600,
        end: 0x680,
        head: 0x700,
        commits: Commits::InStream,
        pause: Duration::from_millis(1500),
        changes: &[Update(A, 9, 91), Insert(B, 8, 8)],
        copies: [
            &[(4, 40), (9, 91), (10, 100)],
            &[(7, 70), (8, 8)],
            &[(7, 140)],
        ],
    },
];

/// Long after the last transaction, and after the engine wrote that the source is quiet.
const QUIET: Duration = Duration::from_secs(60);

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
    /// Any other flush of the stream after that, and the save and the confirmation of a
    /// position, before the copies are written and after.
    Flush,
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
}

const MEANWHILE: [Meanwhile; 4] = [
    Meanwhile::Nothing,
    Meanwhile::Commits,
    Meanwhile::SlotBackByOne,
    Meanwhile::SlotBackToFirst,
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
    rows: Vec<BTreeMap<i64, i64>>,
    position: Option<Position>,
    /// The last flush of their first rows.
    flush: u64,
    live: bool,
}

/// What outlives a run, and what the runs so far did to it.
#[derive(Clone)]
struct Lasting {
    /// How many of `TRANSACTIONS` are committed.
    committed: usize,
    slot: Position,
    /// Every position that the slot was told, the first one included, in order.
    told: Vec<Position>,
    /// What the destination has made durable. `None` before it has copies.
    copies: Option<Copies>,
    /// The state file's entries. `None` when there is no file.
    state: Option<Entries>,
    state_is_open: bool,
    /// When the run dies; `None` for never. Each step takes one off `Fuse::Steps`.
    fuse: Option<Fuse>,
    /// Where the run died.
    died: Option<Died>,
    /// How many of each of `CALLS` it made.
    calls: BTreeMap<&'static str, usize>,
    /// Whether the last page of a mirror was empty: its table is written then.
    mirror_is_over: bool,
    /// The steps of each run.
    runs: Vec<Vec<Step>>,
}

impl Lasting {
    fn alive(&self) -> Result<(), Fault> {
        match self.died {
            None => Ok(()),
            Some(_) => Err(Fault::Died),
        }
    }

    /// Lets `effect` happen for good if the fuse does.
    fn step(&mut self, step: Step, effect: impl FnOnce(&mut Lasting)) -> Result<(), Fault> {
        self.alive()?;
        if let Some(Fuse::Steps(left)) = &mut self.fuse {
            let Some(rest) = left.checked_sub(1) else {
                self.died = Some(Died::Before(step));
                return Err(Fault::Died);
            };
            *left = rest;
        }
        effect(self);
        self.runs.last_mut().expect("a run makes it").push(step);
        self.assert_in_order();
        self.assert_mirrors();
        Ok(())
    }

    /// One of `CALLS`, which the run may die in. What is lasting is as if it died before the
    /// next step, but the run finds out in another place.
    fn call(&mut self, call: &'static str) -> Result<(), Fault> {
        self.alive()?;
        let calls = self.calls.entry(call).or_default();
        if let Some(Fuse::Call(of, before)) = self.fuse
            && (CALLS[of], before) == (call, *calls)
        {
            self.died = Some(Died::In(call, before));
        }
        *calls += 1;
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
        let bytes = |key: &'static str| &state[&("meta", key.into())][..];
        let position = |key| Position::from_bytes(bytes(key).try_into().unwrap());
        let saved = position("position");
        assert!(
            slot <= saved,
            "out of order: the slot at {}, the state at {}",
            show(slot),
            show(saved)
        );
        let copies = self.copies.as_ref();
        if bytes("step") == [4] {
            // Without a position of its own the destination has the copies as they were written.
            let destination = copies.and_then(|copies| copies.position);
            let destination = destination.unwrap_or(position("written_at"));
            assert!(
                saved <= destination,
                "out of order: the state at {}, the destination at {}",
                show(saved),
                show(destination)
            );
        }
        let saved = u64::from_be_bytes(bytes("flush").try_into().unwrap());
        let flush = copies.map_or(0, |copies| copies.flush);
        assert!(
            saved <= flush,
            "out of order: the state has flush {saved} of the copies, the destination {flush}"
        );
    }

    /// While the tables are read, each mirror has the rows that the state says were read. Once
    /// the mirrors are current, they are the tables as of the saved position.
    fn assert_mirrors(&self) {
        let Some(state) = &self.state else {
            return;
        };
        let form = RowForm::new(&columns());
        let mut mirrors = [BTreeMap::new(), BTreeMap::new()];
        for ((_, key), row) in state.iter().filter(|((table, _), _)| *table == "mirrors") {
            // The numbers are in the order of the names, as the tables are.
            let number = u32::from_be_bytes(*key.first_chunk().unwrap());
            let row = form.read(row).expect("it is a row");
            let [id, n] = [0, 1].map(|column| number_in(row[column].clone()));
            mirrors[number as usize].insert(id, n);
        }
        let meta = |key: &'static str| &state[&("meta", key.into())][..];
        match meta("step") {
            [1] => {
                for (mirror, table) in mirrors.iter().zip(TABLES) {
                    let read = &state[&("read", format!("public.{table}").into())];
                    let rows = u64::from_be_bytes(read[1..9].try_into().unwrap());
                    assert_eq!(mirror.len() as u64, rows, "the rows read of {table}");
                }
                return;
            }
            [2] => return,
            _ => {}
        }
        let position = Position::from_bytes(meta("position").try_into().unwrap());
        let before = TRANSACTIONS.iter().take_while(|t| at(t.end) <= position);
        let before = before.count();
        for (table, mirror) in mirrors.iter().enumerate() {
            let expected = table_after(table, before);
            assert_eq!(*mirror, expected, "mirror {table} at {}", show(position));
        }
    }

    /// Live copies have the rows of the models at their position, and nobody sees others.
    fn assert_rows(&self) {
        let copies = self.copies.as_ref().expect("the copies are made");
        assert!(copies.live, "the copies are hidden");
        let mut before = TRANSACTIONS.iter().rev();
        let last = before.find(|t| Some(at(t.end)) <= copies.position);
        let expected = last.expect("they are live after the fill").copies;
        let rows = copies.rows.iter();
        let rows: Vec<Vec<(i64, i64)>> = rows
            .map(|rows| rows.iter().map(|(id, n)| (*id, *n)).collect())
            .collect();
        assert_eq!(rows, expected, "at {:?}", copies.position.map(show));
    }

    /// The last run ended by itself: everything has come all the way, and the source knows.
    fn assert_current(&self) {
        self.assert_rows();
        assert_eq!(self.committed, TRANSACTIONS.len());
        let destination = self.copies.as_ref().unwrap().position;
        assert_eq!(destination, Some(self.head()), "the destination's position");
        // and so is the saved one, which is between them
        assert_eq!(self.slot, self.head(), "the slot's position");
        let state = self.state.as_ref().unwrap();
        assert_eq!(
            state[&("meta", "made".into())],
            [1][..],
            "the copies are noted"
        );
    }

    /// Where the source's WAL ends.
    fn head(&self) -> Position {
        let last = self.committed.checked_sub(1);
        at(last.map_or(FIRST, |last| TRANSACTIONS[last].head))
    }

    /// The rows of a source table, as of the transactions committed so far.
    fn table(&self, table: usize) -> BTreeMap<i64, i64> {
        table_after(table, self.committed)
    }

    /// Commits the next transaction if it is one that commits now.
    fn commit_if(&mut self, now: Commits) {
        let next = TRANSACTIONS.get(self.committed);
        if next.is_some_and(|next| next.commits == now) {
            self.committed += 1;
        }
    }

    /// The step of the first copy that the state is in.
    fn step_of_the_copy(&self) -> u8 {
        let state = self.state.as_ref().expect("the file is there");
        state[&("meta", "step".into())][0]
    }

    /// The slot may forget everything before `position`. It never goes back for that.
    fn tell(&mut self, position: Position) -> Result<(), Fault> {
        self.step(Step::Confirm, |world| {
            if position > world.slot {
                world.slot = position;
                world.told.push(position);
            }
        })
    }

    fn wait_for_the_next_run(&mut self, meanwhile: Meanwhile) {
        match meanwhile {
            Meanwhile::Nothing => {}
            Meanwhile::Commits => {
                self.committed = (self.committed + 1).min(TRANSACTIONS.len());
            }
            Meanwhile::SlotBackByOne => {
                let mut before = self.told.iter().rev();
                if let Some(before) = before.find(|told| **told < self.slot) {
                    self.slot = *before;
                }
            }
            Meanwhile::SlotBackToFirst => self.slot = self.told[0],
        }
    }
}

/// The rows of a source table after the first `count` transactions.
fn table_after(table: usize, count: usize) -> BTreeMap<i64, i64> {
    let mut rows: BTreeMap<i64, i64> = FIRST_ROWS[table].iter().copied().collect();
    let committed = TRANSACTIONS[..count].iter();
    for change in committed.flat_map(|transaction| transaction.changes) {
        match *change {
            Insert(of, id, n) | Update(of, id, n) if of == table => {
                rows.insert(id, n);
            }
            Delete(of, id) if of == table => {
                rows.remove(&id);
            }
            Truncate(of) if of == table => rows.clear(),
            _ => {}
        }
    }
    rows
}

/// The world as a run's source, destination, and state hold it.
#[derive(Clone)]
struct World {
    plan: Arc<Plan>,
    lasting: Arc<Mutex<Lasting>>,
}

impl World {
    /// Before the first run.
    fn new() -> World {
        let shape = |table: &&str| TableShape {
            table: TableName::parse(table).unwrap(),
            columns: columns(),
            key: vec![0],
        };
        let lasting = Lasting {
            committed: 0,
            slot: at(FIRST),
            told: vec![at(FIRST)],
            copies: None,
            state: None,
            state_is_open: false,
            fuse: None,
            died: None,
            calls: BTreeMap::new(),
            mirror_is_over: false,
            runs: Vec::new(),
        };
        World {
            plan: plan_over(TABLES.iter().map(shape).collect(), &MODELS),
            lasting: Arc::new(Mutex::new(lasting)),
        }
    }

    /// The same, but everything is committed before the slot is made, and nothing comes
    /// after. So the mirrors are current once they are read, and the stream brings nothing.
    fn quiet() -> World {
        let world = World::new();
        {
            let mut now = world.now();
            now.committed = TRANSACTIONS.len();
            now.slot = now.head();
            now.told = vec![now.slot];
        }
        world
    }

    /// Another world that is as this one is now.
    fn copy(&self) -> World {
        World {
            plan: self.plan.clone(),
            lasting: Arc::new(Mutex::new(self.now().clone())),
        }
    }

    /// Also after an assertion failed, while the test unwinds.
    fn now(&self) -> MutexGuard<'_, Lasting> {
        self.lasting.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Runs until the source is quiet, or until `fuse` ends it. Gives whether it ended by
    /// itself. Any other end needs a person, and fails the test.
    async fn run(&self, fuse: Option<Fuse>) -> bool {
        {
            let mut world = self.now();
            world.fuse = fuse;
            world.died = None;
            world.calls.clear();
            world.runs.push(Vec::new());
        }
        let ended = self.run_to_its_end().await;
        let world = self.now();
        assert!(!world.state_is_open, "the run holds the state still");
        match (ended, world.died) {
            (Ok(()), None) => true,
            // A confirmation cannot fail, and this one was the last call of a stop.
            (Ok(()), Some(Died::Before(Step::Confirm))) => false,
            (Err(error), Some(_)) if error.to_string().contains(DIED) => false,
            (Ok(()), Some(died)) => panic!("the run went on although it died: {died:?}"),
            (Err(error), _) => panic!("the run needs a person: {error}"),
        }
    }

    async fn run_to_its_end(&self) -> Result<(), RunError> {
        let dir = StateDir::kept_by(Path::new("/srv/slip/state"), Arc::new(self.clone()));
        let state = State::open(&dir)?;
        let source = WorldSource {
            world: self.clone(),
            names: names("slot_a"),
            next: 0,
            next_at: None,
            queue: VecDeque::new(),
            streams: false,
            given: None,
        };
        let dest = WorldDest {
            world: self.clone(),
            checked: false,
            write: None,
        };
        run_with(source, dest, &dir, state, Timings::default(), sleep(QUIET)).await
    }

    /// The next run after a death goes on by itself, and brings everything up to date.
    async fn assert_resumes(&self) {
        assert!(self.run(None).await);
        self.now().assert_current();
    }
}

/// Shows what the runs did when a test fails.
struct ShowRuns<'a>(&'a World, Meanwhile);

impl Drop for ShowRuns<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            let ShowRuns(world, meanwhile) = self;
            let world = world.now();
            eprintln!("on the source between two runs: {meanwhile:?}; the steps of each run:");
            for (run, steps) in (1..).zip(&world.runs) {
                eprintln!("  run {run}: {steps:?}");
            }
            if let Some(died) = world.died {
                eprintln!("  the last one died: {died:?}");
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
    vec![column("id"), column("n")]
}

fn number_in(value: ValueRef<'_>) -> i64 {
    match value {
        ValueRef::Int(n) => n,
        other => panic!("every value is a number, not {other:?}"),
    }
}

/// One run's session on the source.
struct WorldSource {
    world: World,
    names: StreamNames,
    /// The transaction to send next, and when, once that is known: also after `next` was
    /// dropped.
    next: usize,
    next_at: Option<Instant>,
    queue: VecDeque<SourceEvent>,
    /// Whether it was started, and not stopped since.
    streams: bool,
    /// The last position that this session gave: a transaction's end, or the WAL's.
    given: Option<Position>,
}

impl WorldSource {
    fn batch(&self, table: usize, rows: &[(Op, i64, Option<i64>)]) -> ChangeBatch {
        let mut batch = ChangeBatchBuilder::new(&columns(), &[0]);
        for (op, id, n) in rows {
            let n = n.map_or(ValueRef::Null, ValueRef::Int);
            batch.push(*op, &[ValueRef::Int(*id), n]);
        }
        batch.finish(&self.world.plan.tables[table].table)
    }

    /// Queues the next transaction, which is committed by now, and where the WAL ends when
    /// it was the last one.
    fn send(&mut self) {
        let transaction = &TRANSACTIONS[self.next];
        self.queue.push_back(SourceEvent::Begin {
            commit: at(transaction.commit),
            committed_at: UNIX_EPOCH,
            id: TransactionId(transaction.commit.to_be_bytes().to_vec()),
        });
        for change in transaction.changes {
            let (table, row) = match *change {
                Insert(table, id, n) => (table, Some((Op::Insert, id, Some(n)))),
                Update(table, id, n) => (table, Some((Op::Upsert, id, Some(n)))),
                Delete(table, id) => (table, Some((Op::Delete, id, None))),
                Truncate(table) => (table, None),
            };
            self.queue.push_back(match row {
                Some(row) => SourceEvent::Changes(SourceChanges {
                    batch: self.batch(table, &[row]),
                    omitted: Vec::new(),
                }),
                None => SourceEvent::Truncate {
                    table: self.world.plan.tables[table].table.clone(),
                },
            });
        }
        self.queue.push_back(SourceEvent::Commit {
            end: at(transaction.end),
            committed_at: UNIX_EPOCH,
        });
        self.next += 1;
        self.tell_the_head();
    }

    /// Queues where the WAL ends, if everything before that is sent.
    fn tell_the_head(&mut self) {
        let world = self.world.now();
        if self.next == world.committed {
            self.queue.push_back(SourceEvent::Progress {
                position: world.head(),
            });
        }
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
        vec![told(saved)]
    }

    /// S28 to S30.
    async fn check_resume(&mut self, resume: &Resume<'_>) -> Result<(), ResumeError<Fault>> {
        let world = self.world.now().clone();
        world.alive().map_err(ResumeError::Source)?;
        let Resume {
            saved,
            destination,
            records,
        } = *resume;
        let (slot, head) = (world.slot, world.head());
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
        &self.world.plan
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
        Ok(FillReport::default())
    }

    async fn read_rows(
        &mut self,
        table: usize,
        after: Option<&RowKey>,
    ) -> Result<Option<ChangeBatch>, Fault> {
        sleep(READ_TAKES).await;
        let after = after.map(|key| match key.0[..] {
            [KeyValue::Int(id)] => id,
            _ => panic!("a key is one id: {key:?}"),
        });
        let rows = {
            let mut world = self.world.now();
            world.alive()?;
            if let Some(after) = after {
                world.commit_if(Commits::BeforeRead(table, after));
            }
            world.table(table)
        };
        let rows = rows.into_iter().filter(|(id, _)| Some(*id) > after);
        let rows: Vec<(Op, i64, Option<i64>)> = rows
            .take(READ_ROWS)
            .map(|(id, n)| (Op::Insert, id, Some(n)))
            .collect();
        Ok((!rows.is_empty()).then(|| self.batch(table, &rows)))
    }

    async fn read_again(
        &mut self,
        table: usize,
        rows: &[(RowKey, TransactionId)],
    ) -> Result<Option<ChangeBatch>, Fault> {
        let found = {
            let world = self.world.now();
            world.alive()?;
            world.table(table)
        };
        let asked = |id: i64| rows.iter().any(|(key, _)| key.0 == [KeyValue::Int(id)]);
        let rows: Vec<(Op, i64, Option<i64>)> = found
            .into_iter()
            .filter(|(id, _)| asked(*id))
            .map(|(id, n)| (Op::Insert, id, Some(n)))
            .collect();
        Ok((!rows.is_empty()).then(|| self.batch(table, &rows)))
    }

    async fn fill_end(&mut self) -> Result<Position, Fault> {
        let world = self.world.now();
        world.alive()?;
        let reading = world.step_of_the_copy() == 1;
        let mut left = TRANSACTIONS[world.committed..].iter();
        assert!(
            left.all(|transaction| match transaction.commits {
                Commits::BeforeRead(..) => false,
                Commits::BeforeWriting => reading,
                Commits::InStream => true,
            }),
            "a transaction did not commit in its step"
        );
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
        let sent = TRANSACTIONS.iter().take_while(|t| at(t.commit) < slot);
        self.next = sent.count();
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
        Ok(())
    }

    async fn next(&mut self) -> Result<Option<SourceEvent>, Fault> {
        assert!(self.streams, "only a stream has events");
        loop {
            self.world.now().alive()?;
            if let Some(event) = self.queue.pop_front() {
                match event {
                    SourceEvent::Commit { end: given, .. }
                    | SourceEvent::Progress { position: given } => self.given = Some(given),
                    _ => {}
                }
                return Ok(Some(event));
            }
            let Some(transaction) = TRANSACTIONS.get(self.next) else {
                return std::future::pending().await;
            };
            let next_at = self.next_at;
            let next_at = next_at.unwrap_or_else(|| Instant::now() + transaction.pause);
            self.next_at = Some(next_at);
            sleep_until(next_at).await;
            self.next_at = None;
            {
                let mut world = self.world.now();
                world.committed = world.committed.max(self.next + 1);
            }
            self.send();
        }
    }

    fn confirm(&mut self, position: Position) {
        assert!(self.streams, "nothing sends it to the slot any more");
        // It cannot fail. A dead run does not get to its next event.
        let _ = self.world.now().tell(position);
    }

    async fn shutdown(self) {}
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
        for row in 0..batch.num_rows() {
            let id = number_in(batch.value(0, row));
            match batch.op(row) {
                Op::Upsert | Op::Insert => _ = rows.insert(id, number_in(batch.value(1, row))),
                Op::Delete => {
                    let deleted = rows.remove(&id);
                    assert!(deleted.is_some(), "copy {copy} has no row {id} to delete");
                }
            }
        }
        Ok(())
    }

    /// A flush of the copies' first rows.
    fn flush_fill(&mut self, number: u64, step: Step) -> Result<(), Fault> {
        let write = self.write()?;
        assert_eq!(write.fill_end, None, "every row is written");
        assert!(number > write.copies.flush, "flush {number} again");
        write.copies.flush = number;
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
                rows: vec![BTreeMap::new(); opening.copies.len()],
                position: None,
                flush: 0,
                live: false,
            };
            world.step(Step::MakeCopies, |world| world.copies = Some(copies))?;
        }
        self.write = Some(Writing {
            copies: world.copies.clone().expect("they are made"),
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
        let live = write.copies.live;
        self.commit_open(match goes_live {
            true => Step::GoLive,
            false => Step::Flush,
        })?;
        if live {
            self.world.now().assert_rows();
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
        world.step(step, |world| {
            apply(writes, world.state.as_mut().expect("the file is there"));
        })?;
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
        let _show = ShowRuns(&world, meanwhile);
        let survived = world.run(Some(this)).await;
        if survived {
            let world = world.now();
            world.assert_current();
            whole.clone_from(&world.runs[0]);
        } else {
            deaths.extend(world.now().died);
            world.now().wait_for_the_next_run(meanwhile);
            world.assert_resumes().await;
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
        once.now().wait_for_the_next_run(meanwhile);
        let mut second = Some(Fuse::Steps(0));
        while let Some(this) = second {
            let world = once.copy();
            let _show = ShowRuns(&world, meanwhile);
            let survived = world.run(Some(this)).await;
            if survived {
                world.now().assert_current();
            } else {
                world.now().wait_for_the_next_run(meanwhile);
                world.assert_resumes().await;
                pairs += 1;
            }
            second = this.next(survived);
        }
    }
    eprintln!("on the source between two runs: {meanwhile:?}; {pairs} pairs of deaths");
}

#[tokio::test(start_paused = true)]
async fn a_run_that_dies_at_any_point_is_resumed() {
    for meanwhile in MEANWHILE {
        let (whole, calls) = die_at_any_point(World::new, meanwhile).await;
        let mut steps = whole.iter();
        for kind in KINDS {
            assert!(steps.any(|step| *step == kind), "no {kind:?}: {whole:?}");
        }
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
        die_twice(World::new, meanwhile).await;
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
