//! What happens on the source of a world: a history has the first rows of two tables and every
//! transaction after them, and knows what each table and each copy has to be at every position.
//! It works that out by itself, with nothing of the engine. One is written by hand, for the tests
//! in `world.rs`. The tests here go over random ones.

use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};
use std::thread;

use super::*;

/// The two tables, by their index in the plan. Each has the columns `id`, its key, `n`, `big`,
/// and `twin`.
pub(super) const A: usize = 0;
pub(super) const B: usize = 1;

pub(super) const TABLES: [&str; 2] = ["a", "b"];

/// What `copies_of` works out by itself. The last one fails on a row that never existed.
pub(super) const MODELS: [(&str, &str); 3] = [
    ("a_all", "select * from a"),
    ("b_large", "select * from b where n > 25"),
    (
        "b_whole",
        "select id, big, 1 / (case when big = twin then 1 else 0 end) as whole from b",
    ),
];

/// The values of a row after its id: `n`, `big`, and `twin`. In every row that ever existed
/// `twin` is what `big` is, and the source never leaves `twin` out. So a row that has the `big`
/// of another version shows it.
pub(super) type Row = [Option<i64>; 3];

/// Where `Row` has `big`, and the plan's columns.
pub(super) const BIG: usize = 1;
pub(super) const BIG_COLUMN: usize = 2;

/// The rows of a table by their ids.
pub(super) type Rows = BTreeMap<i64, Row>;

/// The rows of a copy: the values after the id, by the id.
pub(super) type CopyRows = BTreeMap<i64, Vec<Option<i64>>>;

/// The rows of the copies while the tables have these, in the order of `MODELS`.
fn copies_of([a, b]: &[Rows; 2]) -> [CopyRows; 3] {
    let all = |(id, row): (&i64, &Row)| (*id, row.to_vec());
    let is_large = |(_, [n, ..]): &(&i64, &Row)| n.is_some_and(|n| n > 25);
    let whole = |(id, [_, big, _]): (&i64, &Row)| (*id, vec![*big, Some(1)]);
    [
        a.iter().map(all).collect(),
        b.iter().filter(is_large).map(all).collect(),
        b.iter().map(whole).collect(),
    ]
}

/// One change of a table's rows, by their ids. A row is given as it is after the change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Change {
    Insert(i64, Row),
    Update(i64, Row, Big),
    /// An update that changes the id, from the first one to the second.
    Move(i64, i64, Row, Big),
    Delete(i64),
    Truncate,
}

/// Whether the source sends `big` with an update.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Big {
    Sent,
    /// The update left it alone, and it is large.
    LeftOut,
}

use Change::*;

impl Change {
    fn apply(&self, rows: &mut Rows) {
        match *self {
            Insert(id, row) | Update(id, row, _) => _ = rows.insert(id, row),
            Move(from, to, row, _) => {
                rows.remove(&from);
                rows.insert(to, row);
            }
            Delete(id) => _ = rows.remove(&id),
            Truncate => rows.clear(),
        }
    }

    /// Whether it changes the row with this id, or makes one.
    fn touches(&self, id: i64) -> bool {
        match *self {
            Insert(of, _) | Update(of, ..) | Delete(of) => of == id,
            Move(from, to, ..) => from == id || to == id,
            Truncate => true,
        }
    }

    /// Whether Postgres makes one of the two wait until the other's transaction is over.
    fn conflicts(&self, other: &Change) -> bool {
        match *other {
            Insert(id, _) | Update(id, ..) | Delete(id) => self.touches(id),
            Move(from, to, ..) => self.touches(from) || self.touches(to),
            Truncate => true,
        }
    }
}

/// The changes that the source sends together, all of one table. A truncate comes alone.
pub(super) type Batch = (usize, Vec<Change>);

#[derive(Debug, Clone)]
pub(super) struct Transaction {
    /// Its `Begin.commit` and its `Commit.end`.
    pub commit: u64,
    pub end: u64,
    /// Where the source's WAL ends until the next one.
    pub head: u64,
    pub commits: Commits,
    pub seen: Seen,
    /// How long after the one before it the stream has it.
    pub pause: Duration,
    /// How long after the one before it the stream has each of its batches, and its commit.
    pub spread: Duration,
    /// A position that the stream tells right after it: where the WAL ends until the next one,
    /// or an earlier one, which says nothing new.
    pub tells: Option<u64>,
    pub batches: Vec<Batch>,
}

/// When a transaction commits, once the one before it has.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Commits {
    /// Just before the read of this table that goes on after this id.
    BeforeRead(usize, i64),
    /// Between the end of the first stream and the first rows that are written.
    BeforeWriting,
    /// In this step of the first copy, after so many more calls of the source, or as soon as
    /// that step is over.
    InStep(u8, usize),
    /// While the stream runs that goes to the copies.
    InStream,
}

/// When a read of the source sees what a transaction did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Seen {
    /// Once it has committed.
    AtOnce,
    /// Postgres streams a transaction as soon as its commit is in the WAL. But others see what
    /// it did only so much later, as when its commit waits for a synchronous standby.
    Later(Duration),
    /// The same, and slip-stream is that standby: so much after its position is confirmed.
    OnceConfirmed(Duration),
}

impl Transaction {
    fn changes_of(&self, table: usize) -> impl Iterator<Item = &Change> {
        let batches = self.batches.iter().filter(move |(of, _)| *of == table);
        batches.flat_map(|(_, changes)| changes)
    }

    pub fn conflicts(&self, other: &Transaction) -> bool {
        [A, B].into_iter().any(|table| {
            let mut changes = self.changes_of(table);
            changes.any(|change| other.changes_of(table).any(|other| change.conflicts(other)))
        })
    }

    fn apply(&self, tables: &mut [Rows; 2]) {
        for (table, changes) in &self.batches {
            for change in changes {
                change.apply(&mut tables[*table]);
            }
        }
    }
}

pub(super) struct History {
    /// What it was made from, if it is a random one.
    seed: Option<u64>,
    pub transactions: Vec<Transaction>,
    /// The tables before the first transaction, and after each. The same for the copies.
    tables: Vec<[Rows; 2]>,
    copies: Vec<[CopyRows; 3]>,
    /// How many rows a read gives at most.
    pub read_rows: usize,
    /// How long the saves of a position take, in turn.
    pub saves: Vec<Duration>,
    /// Whether the slot misses the last confirmation when the engine ends its first stream. The
    /// real client waits only so long for it to go out.
    pub loses_a_confirmation: bool,
    pub timings: Timings,
}

impl History {
    /// With the first rows of the tables.
    pub fn new(first: [Rows; 2], transactions: Vec<Transaction>) -> History {
        let mut tables = vec![first];
        for transaction in &transactions {
            let mut after = tables.last().expect("the first rows are there").clone();
            transaction.apply(&mut after);
            tables.push(after);
        }
        History {
            seed: None,
            transactions,
            copies: tables.iter().map(copies_of).collect(),
            tables,
            read_rows: 2,
            saves: vec![Duration::from_millis(500)],
            loses_a_confirmation: false,
            timings: Timings::default(),
        }
    }

    /// How many transactions are over at `position`.
    fn over_at(&self, position: Position) -> usize {
        self.transactions.partition_point(|t| at(t.end) <= position)
    }

    pub fn tables_at(&self, position: Position) -> &[Rows; 2] {
        &self.tables[self.over_at(position)]
    }

    pub fn copies_at(&self, position: Position) -> &[CopyRows; 3] {
        &self.copies[self.over_at(position)]
    }

    /// A table as a read finds it that sees those of the first `committed` transactions which
    /// `is_seen` says.
    pub fn table_seen(
        &self,
        table: usize,
        committed: usize,
        is_seen: impl Fn(usize) -> bool,
    ) -> Rows {
        let mut rows = self.tables[0][table].clone();
        for index in (0..committed).filter(|index| is_seen(*index)) {
            let changes = self.transactions[index].changes_of(table);
            changes.for_each(|change| change.apply(&mut rows));
        }
        rows
    }

    /// Whether the last change of this row before `batch` of the transaction at `index` was in a
    /// transaction that ends after `from` and not after `to`.
    pub fn last_changed_between(
        &self,
        (index, batch): (usize, usize),
        (table, id): (usize, i64),
        (from, to): (Position, Position),
    ) -> bool {
        let is_about =
            |(of, changes): &Batch| *of == table && changes.iter().any(|change| change.touches(id));
        if self.transactions[index].batches[..batch]
            .iter()
            .any(is_about)
        {
            return false;
        }
        let mut before = self.transactions[..index].iter().rev();
        let last = before.find(|t| t.batches.iter().any(is_about));
        last.is_some_and(|last| from < at(last.end) && at(last.end) <= to)
    }

    /// A table's rows before `batch` of the transaction at `index`.
    pub fn rows_before(&self, (index, batch): (usize, usize), table: usize) -> Rows {
        let mut rows = self.tables[index][table].clone();
        for (of, changes) in &self.transactions[index].batches[..batch] {
            if *of == table {
                changes.iter().for_each(|change| change.apply(&mut rows));
            }
        }
        rows
    }
}

/// Nearly every row changes only once: a later change would hide that one was lost.
/// Positions touch where the contract lets them. Each row's `big` is its `n`.
pub(super) static BY_HAND: LazyLock<Arc<History>> = LazyLock::new(|| {
    let rows = |rows: &[i64]| rows.iter().map(|n| (n / 10, [Some(*n); 3])).collect();
    // No transaction before the truncate brings the last row of `b`: only the reads do, with
    // the last one.
    let first = [rows(&[10, 20, 30]), rows(&[10, 20, 30, 40, 50, 90])];
    let insert = |id, n| Insert(id, [Some(n); 3]);
    let update = |id, n| Update(id, [Some(n); 3], Big::Sent);
    let transaction =
        |[commit, end, head]: [u64; 3], commits, pause, changes: Vec<(usize, Change)>| {
            let alone = |(table, change)| (table, vec![change]);
            Transaction {
                commit,
                end,
                head,
                commits,
                seen: Seen::AtOnce,
                pause: Duration::from_millis(pause),
                spread: Duration::ZERO,
                tells: None,
                batches: changes.into_iter().map(alone).collect(),
            }
        };
    let transactions = vec![
        transaction(
            [FIRST, 0x180, 0x200],
            Commits::BeforeRead(A, 2),
            0,
            vec![
                (A, Truncate),
                (A, insert(8, 80)),
                (A, insert(9, 90)),
                // not read yet: the first is deleted where it never was, the second written twice
                (B, Delete(4)),
                (B, insert(6, 60)),
            ],
        ),
        transaction(
            [0x200, 0x280, 0x300],
            Commits::BeforeRead(B, 2),
            200,
            vec![
                // read already, so only the stream tells of these three
                (B, update(1, 100)),
                (B, Delete(2)),
                (A, insert(4, 40)),
                (B, update(5, 5)),
            ],
        ),
        transaction(
            [0x300, 0x380, 0x380],
            Commits::BeforeWriting,
            300,
            // `b_large` had the first, and never has the last.
            vec![(B, update(3, 3)), (A, insert(10, 100)), (B, insert(10, 10))],
        ),
        transaction(
            [0x380, 0x400, 0x480],
            Commits::InStream,
            0,
            vec![
                (A, Delete(8)),
                (B, update(6, 61)),
                // `b_large` has nothing to do for these two
                (B, update(10, 11)),
                (B, Delete(10)),
                (B, Delete(9)),
            ],
        ),
        transaction(
            [0x500, 0x580, 0x580],
            Commits::InStream,
            300,
            vec![(B, Truncate), (B, insert(7, 70))],
        ),
        transaction(
            [0x600, 0x680, 0x700],
            Commits::InStream,
            1500,
            vec![(A, update(9, 91)), (B, insert(8, 8))],
        ),
    ];
    Arc::new(History::new(first, transactions))
});

/// What the random histories have to meet, all of them together. A test that never met one of
/// these would prove less than it says.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Met {
    /// A row with a missing value at the end of a round.
    Mark,
    /// The same at the end of a later one: rows are read again a second time.
    SecondRound,
    /// A round that did not ask for every row with a mark.
    RoundCutShort,
    /// An exact row that came to the key of one that was read again in this round, and went on
    /// from there without its `big`.
    MoveThroughAReadKey,
    /// Rows that were read again only once a transaction was over.
    ReadThatWaits,
    /// Reads that ended while the source was behind what an earlier run had seen.
    EndBeforeWhatWasSeen,
    /// A run that died while a save was open.
    SaveOpenOverADeath,
    /// A flush of the destination while one was open.
    FlushInASave,
    /// A transaction that went through the models while one was open.
    TransactionInASave,
    /// A stream that did not go on while one was open, because too much waited to be saved.
    StreamThatWaits,
    /// A lookup of a row whose newest version only the open save has.
    LookupInTheSave,
    /// A delete that `b_large` got.
    LargeRowDeleted,
    /// A row of `b` that went, or changed, and that `b_large` did not have, in a transaction that
    /// was written.
    NothingToDelete,
}

impl Met {
    const EVERY: [Met; 13] = [
        Met::Mark,
        Met::SecondRound,
        Met::RoundCutShort,
        Met::MoveThroughAReadKey,
        Met::ReadThatWaits,
        Met::EndBeforeWhatWasSeen,
        Met::SaveOpenOverADeath,
        Met::FlushInASave,
        Met::TransactionInASave,
        Met::StreamThatWaits,
        Met::LookupInTheSave,
        Met::LargeRowDeleted,
        Met::NothingToDelete,
    ];
}

impl Lasting {
    /// Notes what the engine meets with this batch, now that the stream gives it. It skips what
    /// the state has already, which the stream can give again after a restart.
    pub(super) fn meets(&mut self, (index, batch): (usize, usize)) {
        let history = self.history.clone();
        let transaction = &history.transactions[index];
        let (table, changes) = &transaction.batches[batch];
        let commit = at(transaction.commit);
        if commit < self.saved("position") {
            return;
        }
        let step = self.step_of_the_copy();
        // What the destination has is not written again.
        let copies = self.copies.as_ref().expect("the copies are made");
        let is_written = step == 4 && Some(commit) >= copies.position;
        let is_large = |row: &Row| row[0].is_some_and(|n| n > 25);
        let mut rows = history.rows_before((index, batch), *table);
        for (nth, change) in changes.iter().enumerate() {
            let ended = match change {
                Delete(id) | Move(id, ..) => rows.get(id),
                Update(id, row, _) if !is_large(row) => rows.get(id),
                _ => None,
            };
            if is_written && *table == B && ended.is_some_and(|row| !is_large(row)) {
                self.met.insert(Met::NothingToDelete);
            }
            change.apply(&mut rows);
            if step == 2 {
                self.follows(*table, change);
            }
            // The row that an earlier change of the batch made needs no lookup.
            if let Update(id, _, Big::LeftOut) = *change
                && !changes[..nth].iter().any(|earlier| earlier.touches(id))
                && let Some(saving) = &self.saving
                && saving.fate == Fate::Open
                && history.last_changed_between(
                    (index, batch),
                    (*table, id),
                    (self.saved("position"), saving.position),
                )
            {
                self.met.insert(Met::LookupInTheSave);
            }
        }
    }

    /// Follows a row through step 2, and whether it is exact: one that was read again in this
    /// round is not, nor one with a mark, until its `big` is sent.
    fn follows(&mut self, table: usize, change: &Change) {
        let changed = match *change {
            Insert(id, _) | Update(id, _, Big::Sent) => Some((id, true)),
            Move(from, to, _, big) => {
                let from = (table, from);
                let was_read_again = self.named_in("again").contains(&from);
                let is_exact = self.changed.remove(&from);
                let is_exact = is_exact.unwrap_or_else(|| {
                    !was_read_again && !self.named_in("missing").contains(&from)
                });
                if is_exact && was_read_again && big == Big::LeftOut {
                    self.met.insert(Met::MoveThroughAReadKey);
                }
                Some((to, big == Big::Sent || (is_exact && !was_read_again)))
            }
            Update(..) | Delete(_) | Truncate => None,
        };
        self.changed
            .extend(changed.map(|(id, is_exact)| ((table, id), is_exact)));
    }

    /// Notes whether the engine waits for the open save alone. In step 4 it does so only when too
    /// much waits to be saved, or at a stop.
    pub(super) fn meets_a_wait(&mut self) {
        if self.step_of_the_copy() == 4 && !self.is_asked && Instant::now() < self.stops_at {
            self.met.insert(Met::StreamThatWaits);
        }
    }

    /// Notes what a round was, once the state has the rows that were read again in it.
    pub(super) fn meets_a_round(&mut self) {
        self.met.insert(Met::Mark);
        let round = meta(self.state.as_ref().expect("the file is there"), "round");
        if u32::from_be_bytes(round.try_into().unwrap()) > 2 {
            self.met.insert(Met::SecondRound);
        }
        if !self.named_in("missing").is_subset(&self.asked) {
            self.met.insert(Met::RoundCutShort);
        }
        self.asked.clear();
        self.changed.clear();
    }
}

/// For a test that fails: the seed, and what happens on the source.
impl fmt::Display for History {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Some(seed) = self.seed else { return Ok(()) };
        let row = |[n, big, _]: &Row| {
            let value = |value: &Option<i64>| value.map_or("NULL".to_string(), |n| n.to_string());
            format!("n {} big {}", value(n), value(big))
        };
        writeln!(
            f,
            "seed {seed}: set SLIP_STREAM_TEST_SEED={seed} to repeat this history"
        )?;
        for (table, rows) in TABLES.iter().zip(&self.tables[0]) {
            let rows: Vec<String> = rows
                .iter()
                .map(|(id, r)| format!("{id}: {}", row(r)))
                .collect();
            writeln!(f, "  {table} at first: {}", rows.join(", "))?;
        }
        for transaction in &self.transactions {
            let Transaction {
                commit,
                end,
                head,
                commits,
                seen,
                pause,
                spread,
                tells,
                batches,
            } = transaction;
            let tells = tells.map_or("nothing".to_string(), |position| format!("{position:#x}"));
            writeln!(
                f,
                "  {commit:#x} to {end:#x}, then the WAL to {head:#x}: commits {commits:?}, seen {seen:?}, sent after {pause:?}, its batches {spread:?} apart, tells {tells} after it"
            )?;
            for (table, changes) in batches {
                let changes = changes.iter().map(|change| match change {
                    Insert(id, r) => format!("insert {id}: {}", row(r)),
                    Update(id, r, Big::Sent) => format!("update {id}: {}", row(r)),
                    Update(id, r, Big::LeftOut) => format!("update {id}: {} left out", row(r)),
                    Move(from, to, r, Big::Sent) => format!("{from} to {to}: {}", row(r)),
                    Move(from, to, r, Big::LeftOut) => {
                        format!("{from} to {to}: {} left out", row(r))
                    }
                    Delete(id) => format!("delete {id}"),
                    Truncate => "truncate".to_string(),
                });
                let changes: Vec<String> = changes.collect();
                writeln!(f, "    {}: {}", TABLES[*table], changes.join(", "))?;
            }
        }
        let Timings {
            flush_delay,
            quiet,
            confirm_every,
            fill_flush_every,
            most_waiting,
            ..
        } = self.timings;
        writeln!(
            f,
            "  a read gives {} rows; the saves take {:?} in turn; the last confirmation of the first stream is lost: {}",
            self.read_rows, self.saves, self.loses_a_confirmation
        )?;
        writeln!(
            f,
            "  a flush after {flush_delay:?}, a save every {confirm_every:?}, quiet after {quiet:?}, a flush of the first rows every {fill_flush_every:?}, at most {most_waiting} bytes wait"
        )
    }
}

/// SplitMix64
struct Random(u64);

impl Random {
    /// A number below `n`.
    fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut random = self.0;
        random = (random ^ (random >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        random = (random ^ (random >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (random ^ (random >> 31)) as usize % n
    }

    fn one_in(&mut self, n: usize) -> bool {
        self.below(n) == 0
    }

    fn of<T: Copy>(&mut self, some: &[T]) -> T {
        some[self.below(some.len())]
    }

    /// Up to `most` ticks of the clock, and at times none.
    fn ticks(&mut self, most: usize) -> Duration {
        TICK * self.below(most + 1) as u32
    }
}

/// So few that keys are used again and again.
const IDS: i64 = 12;

/// Makes the changes of a random history.
struct Changes {
    random: Random,
    tables: [Rows; 2],
    /// For each table, the key that a row left last.
    freed: [Option<i64>; 2],
    /// For each table, the key of the row that changed last.
    last: [Option<i64>; 2],
    /// The last `big`. No two are the same, so a wrong one is never the right one by chance.
    big: i64,
}

impl Changes {
    fn n(&mut self) -> Option<i64> {
        (!self.random.one_in(10)).then(|| self.random.below(50) as i64)
    }

    /// Another `big`. `b_whole` would fail on a NULL, so only `a` has some.
    fn big(&mut self, table: usize) -> Option<i64> {
        self.big += 1;
        (table == B || !self.random.one_in(8)).then_some(self.big)
    }

    fn new_row(&mut self, table: usize) -> Row {
        let big = self.big(table);
        [self.n(), big, big]
    }

    /// What an update makes of a row. Half of them leave `big` alone.
    fn updated(&mut self, table: usize, row: Row) -> (Row, Big) {
        match self.random.one_in(2) {
            true => self.kept(row),
            false => (self.new_row(table), Big::Sent),
        }
    }

    /// What an update makes of a row that leaves `big` alone. A NULL is not large, so the source
    /// sends it all the same.
    fn kept(&mut self, [_, big, _]: Row) -> (Row, Big) {
        let sent = if big.is_some() {
            Big::LeftOut
        } else {
            Big::Sent
        };
        ([self.n(), big, big], sent)
    }

    /// A row's new key: half the time the one that was freed last, so that others follow a row
    /// closely.
    fn free_key(&mut self, table: usize) -> Option<i64> {
        let is_free = |id: &i64| !self.tables[table].contains_key(id);
        let free: Vec<i64> = (1..=IDS).filter(is_free).collect();
        let freed = self.freed[table].filter(|id| free.contains(id));
        match freed {
            Some(freed) if self.random.one_in(2) => Some(freed),
            _ if free.is_empty() => None,
            _ => Some(self.random.of(&free)),
        }
    }

    fn next(&mut self, table: usize) -> Change {
        // Often the same row again, also in one transaction.
        let id = match self.last[table] {
            Some(last) if self.random.one_in(3) => last,
            _ => 1 + self.random.below(IDS as usize) as i64,
        };
        let taken: Vec<i64> = self.tables[table].keys().copied().collect();
        let change = match self.tables[table].get(&id).copied() {
            // Another row gets the free key, or a new one.
            None if !taken.is_empty() && self.random.one_in(2) => {
                let from = self.random.of(&taken);
                let (row, big) = self.updated(table, self.tables[table][&from]);
                Move(from, id, row, big)
            }
            None => Insert(id, self.new_row(table)),
            Some(before) => match (self.random.below(10), self.free_key(table)) {
                (0..2, _) => Delete(id),
                (2..6, Some(to)) => {
                    let (row, big) = self.updated(table, before);
                    Move(id, to, row, big)
                }
                _ => {
                    let (row, big) = self.updated(table, before);
                    Update(id, row, big)
                }
            },
        };
        if let Delete(id) | Move(id, ..) = change {
            self.freed[table] = Some(id);
        }
        let (Insert(last, _) | Update(last, ..) | Move(_, last, ..) | Delete(last)) = change else {
            unreachable!("a truncate is made elsewhere");
        };
        self.last[table] = Some(last);
        change.apply(&mut self.tables[table]);
        change
    }

    /// Two rows that change their keys with each other, by way of a third one, and nothing else
    /// but `n`. So a read that sees that already finds another row's `big` under each key.
    fn swap(&mut self, table: usize) -> Option<[Change; 3]> {
        let by = self.free_key(table)?;
        let mut taken: Vec<i64> = self.tables[table].keys().copied().collect();
        if taken.len() < 2 {
            return None;
        }
        let one = taken.swap_remove(self.random.below(taken.len()));
        let other = self.random.of(&taken);
        Some([(one, by), (other, one), (by, other)].map(|(from, to)| {
            let (row, big) = self.kept(self.tables[table][&from]);
            let change = Move(from, to, row, big);
            change.apply(&mut self.tables[table]);
            change
        }))
    }

    /// The changes of one transaction, as the source sends them: those of a table together,
    /// unless a truncate comes in between, or there are too many for one batch, which happens
    /// here at random.
    fn transaction(&mut self, count: usize) -> Vec<Batch> {
        let mut batches: Vec<Batch> = Vec::new();
        let mut truncate = self.random.one_in(10).then(|| self.random.below(count));
        let mut made = 0;
        while made < count {
            let table = self.random.of(&[A, B]);
            if truncate.take_if(|at| *at <= made).is_some() {
                self.tables[table].clear();
                batches.push((table, vec![Truncate]));
                made += 1;
                continue;
            }
            let swap = match made + 3 <= count && self.random.one_in(4) {
                true => self.swap(table),
                false => None,
            };
            let changes = swap.map_or_else(|| vec![self.next(table)], Vec::from);
            made += changes.len();
            for change in changes {
                let last = batches.iter_mut().rfind(|(of, _)| *of == table);
                match last {
                    Some((_, changes)) if changes[..] != [Truncate] && !self.random.one_in(4) => {
                        changes.push(change);
                    }
                    _ => batches.push((table, vec![change])),
                }
            }
        }
        batches
    }
}

impl History {
    fn random(seed: u64) -> History {
        let mut changes = Changes {
            random: Random(seed),
            tables: [Rows::new(), Rows::new()],
            freed: [None; 2],
            last: [None; 2],
            big: 100,
        };
        for table in [A, B] {
            for id in 1..=IDS {
                if changes.random.one_in(2) {
                    let row = changes.new_row(table);
                    changes.tables[table].insert(id, row);
                }
            }
        }
        let first = changes.tables.clone();

        let count = 12 + changes.random.below(9);
        // Nearly half of all commit in step 1: some have to wait for one that is not over until
        // slip-stream confirms it, and with them all that come after.
        let in_step_1 = count * 3 / 5;
        let in_step_2 = in_step_1 + 2 + changes.random.below(3);
        let in_step_3 = in_step_2 + changes.random.below(3);
        let mut head = FIRST;
        let transactions = (0..count).map(|index| {
            // Those of step 2 are large, so that rows change again that are read again.
            let size = match (in_step_1..in_step_2).contains(&index) {
                true => 4 + changes.random.below(3),
                false => 1 + changes.random.below(6),
            };
            let batches = changes.transaction(size);
            let random = &mut changes.random;
            let commit = head + 0x10 * random.below(2) as u64;
            let end = commit + 0x10;
            head = end + 0x10 * random.below(3) as u64;
            Transaction {
                commit,
                end,
                head,
                commits: match index {
                    _ if index < in_step_1 => Commits::InStep(1, random.below(2)),
                    _ if index < in_step_2 => Commits::InStep(2, random.below(4)),
                    _ if index < in_step_3 => Commits::InStep(3, random.below(2)),
                    _ => Commits::InStream,
                },
                seen: match random.below(12) {
                    0..2 => Seen::Later(random.ticks(30)),
                    2 => Seen::OnceConfirmed(random.ticks(10)),
                    _ => Seen::AtOnce,
                },
                pause: match random.below(3) {
                    0 => Duration::ZERO,
                    1 => random.ticks(3),
                    _ => random.ticks(15),
                },
                spread: match random.below(3) {
                    0 => random.ticks(5),
                    _ => Duration::ZERO,
                },
                tells: match random.below(6) {
                    0..2 => Some(head),
                    2 => Some(commit),
                    _ => None,
                },
                batches,
            }
        });
        let transactions = transactions.collect();
        let random = &mut changes.random;
        let seconds = Duration::from_secs;
        History {
            seed: Some(seed),
            read_rows: 1 + random.below(4),
            // Up to three seconds, and one in three at once.
            saves: (0..5)
                .map(|_| {
                    if random.one_in(3) {
                        Duration::ZERO
                    } else {
                        random.ticks(30)
                    }
                })
                .collect(),
            loses_a_confirmation: random.one_in(2),
            timings: Timings {
                flush_delay: random.of(&[0, 1, 3]) * TICK,
                quiet: random.of(&[seconds(1), seconds(10)]),
                confirm_every: random.of(&[Duration::ZERO, 5 * TICK, seconds(1)]),
                fill_flush_every: random.of(&[Duration::ZERO, seconds(1)]),
                // For one row, for a few, and for all of them.
                most_waiting: random.of(&[1, 500, Timings::default().most_waiting]),
                ..Timings::default()
            },
            ..History::new(first, transactions)
        }
    }
}

/// What one history met in all its runs, and how many runs that were.
#[derive(Default)]
struct Outcome {
    met: BTreeSet<Met>,
    runs: usize,
}

impl Outcome {
    /// Adds a world. It had `earlier` of its runs as part of another one.
    fn add(&mut self, world: &World, earlier: usize) {
        let world = world.now();
        self.met.extend(&world.met);
        self.runs += world.runs.len() - earlier;
    }
}

/// Goes over `count` random histories, each of them with `each`. All together have to meet
/// `every`.
///
/// Each part of them is this test again, in a process of its own: that is quicker, and what
/// slip-stream logs in thousands of runs does not bury what a failure says.
/// `SLIP_STREAM_TEST_HISTORIES` gives another `count`. `SLIP_STREAM_TEST_SEED` repeats the
/// history with this seed, in this process.
fn over_histories<F: Future<Output = Outcome>>(
    test: &str,
    count: u64,
    every: &[Met],
    each: impl Fn(u64) -> F,
) {
    const HISTORIES: &str = "SLIP_STREAM_TEST_HISTORIES";
    const SEED: &str = "SLIP_STREAM_TEST_SEED";
    // It goes before each number that a part gives.
    const COUNTED: &str = "counted: ";
    let number = |name: &str| std::env::var(name).ok().map(|n| n.parse::<u64>().unwrap());
    if let Some(first) = number(SEED) {
        for seed in first..first + number(HISTORIES).unwrap_or(1) {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build();
            let Outcome { met, runs } = runtime.unwrap().block_on(each(seed));
            met.iter().for_each(|met| eprintln!("{COUNTED}{met:?} 1"));
            eprintln!("{COUNTED}Runs {runs}");
        }
        return;
    }
    let count = number(HISTORIES).unwrap_or(count);
    let parts = thread::available_parallelism().map_or(1, |n| n.get() as u64);
    // Whether a part passed, and what it said.
    let run = |part: u64| {
        let (before, to) = (count * part / parts, count * (part + 1) / parts);
        let mut again = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "--nocapture"])
            .arg(format!("run::world::histories::{test}"))
            .env(SEED, (before + 1).to_string())
            .env(HISTORIES, (to - before).to_string())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let lines = BufReader::new(again.stderr.take().unwrap()).lines();
        let lines = lines.map(Result::unwrap);
        let said: Vec<String> = lines.filter(|line| !line.starts_with("info: ")).collect();
        (again.wait().unwrap().success(), said)
    };
    let run = &run;
    let ran: Vec<(bool, Vec<String>)> = thread::scope(|scope| {
        let parts: Vec<_> = (0..parts).map(|n| scope.spawn(move || run(n))).collect();
        parts.into_iter().map(|part| part.join().unwrap()).collect()
    });
    let mut counts: BTreeMap<&str, u64> = BTreeMap::new();
    for (passed, said) in &ran {
        let (counted, other): (Vec<&str>, Vec<&str>) = said
            .iter()
            .map(|line| &line[..])
            .partition(|line| line.starts_with(COUNTED));
        assert!(passed, "{}", other.join("\n"));
        for counted in counted {
            let (what, number) = counted[COUNTED.len()..].split_once(' ').unwrap();
            *counts.entry(what).or_default() += number.parse::<u64>().unwrap();
        }
    }
    // A run that ends with R2, or with any other error, has failed the test by now.
    eprintln!("{count} histories, none of which needed a person: {counts:?}");
    for met in every {
        let met = format!("{met:?}");
        assert!(
            counts.contains_key(&met[..]),
            "no history met {met}: {counts:?}"
        );
    }
}

/// Lets other runs follow one that died, until one ends by itself. Now and then the first of
/// them dies too, or is stopped.
async fn go_on(mut world: World, random: &mut Random) -> World {
    let rest = async |world: &World, random: &mut Random| {
        let meanwhile = random.of(&MEANWHILE);
        world.now().wait_for_the_next_run(meanwhile);
        sleep(random.ticks(10)).await;
    };
    rest(&world, random).await;
    match random.below(6) {
        0 => {
            let fuse = Fuse::Steps(random.below(40));
            if !world.run(Some(fuse)).await {
                let mut left = world.left_by_the_death();
                world = left.swap_remove(random.below(left.len()));
                rest(&world, random).await;
            }
        }
        1 => _ = world.run_for(random.ticks(200), None).await,
        _ => {}
    }
    world.assert_resumes().await;
    world
}

/// A run for every number of steps, until one ends by itself, and after each the runs that
/// `go_on` lets follow. The world compares the mirrors after every save, and the copies after
/// every transaction and every flush.
///
/// A few faults of step 2 show in only one of these 60. So after a change to it, in
/// `engine::catch_up`, `engine::rows`, or `state::mirrors`, run many more, which takes 9 minutes:
/// `SLIP_STREAM_TEST_HISTORIES=20000 cargo test --release --lib match_any_history`
#[test]
fn mirrors_and_copies_match_any_history() {
    let test = "mirrors_and_copies_match_any_history";
    over_histories(test, 60, &Met::EVERY, |seed| async move {
        let history = Arc::new(History::random(seed));
        let mut random = Random(!seed);
        let mut outcome = Outcome::default();
        for steps in 0.. {
            let world = World::new(&history);
            if world.run(Some(Fuse::Steps(steps))).await {
                world.assert_current();
                outcome.add(&world, 0);
                break;
            }
            outcome.runs += 1;
            for world in world.left_by_the_death() {
                outcome.add(&go_on(world, &mut random).await, 1);
            }
        }
        outcome
    });
}

/// The destination knows what it holds, and refuses any other delete. The same histories, with
/// a few deaths at random in each.
#[test]
fn a_delete_names_a_row_the_copy_has() {
    let test = "a_delete_names_a_row_the_copy_has";
    let every = [Met::LargeRowDeleted, Met::NothingToDelete];
    over_histories(test, 200, &every, |seed| async move {
        let history = Arc::new(History::random(seed));
        let mut random = Random(!seed);
        let mut outcome = Outcome::default();
        for _ in 0..3 {
            let mut world = World::new(&history);
            let fuse = Fuse::Steps(random.below(60));
            if !world.run(Some(fuse)).await {
                let mut left = world.left_by_the_death();
                world = left.swap_remove(random.below(left.len()));
                world = go_on(world, &mut random).await;
            }
            world.assert_current();
            outcome.add(&world, 0);
        }
        outcome
    });
}

/// The rows of each copy after each transaction, written out by hand: ids, and the `n` that
/// is also their `big`.
#[test]
fn the_copies_of_the_history_written_by_hand() {
    let expected: [[&[(i64, i64)]; 3]; 6] = [
        [
            &[(8, 80), (9, 90)],
            &[(3, 30), (5, 50), (6, 60), (9, 90)],
            &[(1, 10), (2, 20), (3, 30), (5, 50), (6, 60), (9, 90)],
        ],
        [
            &[(4, 40), (8, 80), (9, 90)],
            &[(1, 100), (3, 30), (6, 60), (9, 90)],
            &[(1, 100), (3, 30), (5, 5), (6, 60), (9, 90)],
        ],
        [
            &[(4, 40), (8, 80), (9, 90), (10, 100)],
            &[(1, 100), (6, 60), (9, 90)],
            &[(1, 100), (3, 3), (5, 5), (6, 60), (9, 90), (10, 10)],
        ],
        [
            &[(4, 40), (9, 90), (10, 100)],
            &[(1, 100), (6, 61)],
            &[(1, 100), (3, 3), (5, 5), (6, 61)],
        ],
        [&[(4, 40), (9, 90), (10, 100)], &[(7, 70)], &[(7, 70)]],
        [
            &[(4, 40), (9, 91), (10, 100)],
            &[(7, 70)],
            &[(7, 70), (8, 8)],
        ],
    ];
    for (transaction, expected) in BY_HAND.transactions.iter().zip(expected) {
        let [a_all, b_large, b_whole] = expected;
        let all = |(id, n): &(i64, i64)| (*id, vec![Some(*n); 3]);
        let whole = |(id, n): &(i64, i64)| (*id, vec![Some(*n), Some(1)]);
        let expected: [CopyRows; 3] = [
            a_all.iter().map(all).collect(),
            b_large.iter().map(all).collect(),
            b_whole.iter().map(whole).collect(),
        ];
        assert_eq!(*BY_HAND.copies_at(at(transaction.end)), expected);
    }
}
