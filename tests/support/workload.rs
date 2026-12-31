//! A random workload on tables of one shape: batches of SQL transactions made
//! from a seed, with an account of what each changes.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;

use super::stream::Rng;

/// A table's columns, in table order.
pub const COLUMNS: &str = "id, n, s, amount, flag, stamp";
/// The marker row's id, which the workload never uses.
pub const MARKER_ID: i64 = -1;
/// The fewest characters of a text that is stored apart. The others have up to 20.
pub const LARGE: i64 = 3000;
/// Characters for text values: quotes and a backslash for the SQL and JSON
/// escapes, a newline, and characters of two and three bytes.
const CHARS: &str = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789 '\"\\\né€";

/// The two statements a checkpoint runs to move slip-stream's position.
pub struct Marker {
    /// Inserts the marker row unless it is there.
    pub ensure: String,
    /// Updates it to the values it has.
    pub touch: String,
}

/// What a statement did to its table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Change {
    Insert(i64),
    Update(i64),
    Delete(i64),
    Rekey { from: i64, to: i64 },
    Truncate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Insert,
    Update,
    Delete,
}

/// Updates of a row whose text is stored apart that do not set it, so that what Postgres
/// sends of the new row leaves it out.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LeftOut {
    pub same_key: usize,
    pub new_key: usize,
}

#[derive(Default)]
pub struct Batch {
    /// Each transaction's SQL, sent in one round trip.
    pub sql: Vec<String>,
    /// What each committed transaction that changes a table does, in commit
    /// order, each change with its table's place among the workload's.
    pub changes: Vec<Vec<(usize, Change)>>,
    /// The place in `sql` of each of these.
    pub places: Vec<usize>,
    /// How many of the changes are such updates.
    pub left_out: LeftOut,
}

impl Batch {
    /// Adds a batch that was made after this one.
    pub fn append(&mut self, later: Batch) {
        let before = self.sql.len();
        self.sql.extend(later.sql);
        self.changes.extend(later.changes);
        let places = later.places.into_iter().map(|place| before + place);
        self.places.extend(places);
        self.left_out.same_key += later.left_out.same_key;
        self.left_out.new_key += later.left_out.new_key;
    }

    /// Adds a transaction of one statement, with what it changes in its table, as
    /// `Workload::update` gives it.
    fn add(&mut self, table: usize, (sql, change): (String, Option<(Change, bool)>)) {
        let change = change.map(|(change, leaves_out)| (table, change, leaves_out));
        self.commit(change.into_iter().collect());
        self.sql.push(sql);
    }

    /// Adds a transaction that commits these changes, each with its table and whether it
    /// leaves out a text that is stored apart.
    fn commit(&mut self, changes: Vec<(usize, Change, bool)>) {
        if changes.is_empty() {
            return;
        }
        for (_, change, _) in changes.iter().filter(|(_, _, leaves_out)| *leaves_out) {
            match change {
                Change::Rekey { .. } => self.left_out.new_key += 1,
                _ => self.left_out.same_key += 1,
            }
        }
        let changes = changes
            .into_iter()
            .map(|(table, change, _)| (table, change));
        self.changes.push(changes.collect());
        self.places.push(self.sql.len());
    }

    /// The ids of `table` changed exactly once in the batch, and by `kind`, in
    /// order. A key change counts as a change of both its ids, and is none of
    /// the kinds. Panics if the batch truncates the table.
    pub fn changed_once(&self, table: usize, kind: Kind) -> Vec<i64> {
        // the kind of each id's only change; `None` for any other
        let mut only: BTreeMap<i64, Option<Kind>> = BTreeMap::new();
        let mut record = |id: i64, kind: Option<Kind>| {
            only.entry(id)
                .and_modify(|kind| *kind = None)
                .or_insert(kind);
        };
        let changes = self.changes.iter().flatten();
        for (_, change) in changes.filter(|(of, _)| *of == table) {
            match *change {
                Change::Insert(id) => record(id, Some(Kind::Insert)),
                Change::Update(id) => record(id, Some(Kind::Update)),
                Change::Delete(id) => record(id, Some(Kind::Delete)),
                Change::Rekey { from, to } => {
                    record(from, None);
                    record(to, None);
                }
                Change::Truncate => panic!("a truncate changes every id"),
            }
        }
        only.into_iter()
            .filter(|(_, only)| *only == Some(kind))
            .map(|(id, _)| id)
            .collect()
    }
}

/// What an update sets, beside the key and the stamp.
#[derive(Debug, Clone, Default)]
pub struct Sets {
    /// Such as `n = 1`. None of them is the text.
    pub columns: Vec<String>,
    /// The text, as an SQL literal, and whether it is stored apart. `None` when the update
    /// does not set it, and so leaves it out if the row's is stored apart.
    pub text: Option<(String, bool)>,
}

/// The replica identity of a workload's tables: what Postgres sends of the old row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Identity {
    /// The primary key.
    Default,
    /// Every column, so that no large value is ever left out.
    Full,
    /// The columns of a unique index. The tables then have no primary key.
    Index,
}

/// Makes the batches, and follows what they leave in the tables.
pub struct Workload {
    /// The tables the transactions change, each with the same columns. The
    /// first has the marker.
    tables: Vec<Table>,
    identity: Identity,
    /// How many ids the statements pick from.
    picks: i64,
    /// How far apart those ids are.
    step: i64,
    /// The last statement's stamp. It never goes back, so that no two writes
    /// leave the same row.
    stamp: i64,
    /// Whether a batch has been made.
    started: bool,
    chars: Vec<char>,
}

/// One of the workload's tables, whose ids are its own.
struct Table {
    name: String,
    rows: Ids,
    /// The last id handed out above the first rows' and the picked ones.
    fresh: i64,
}

/// The rows of a table as the workload goes, as Postgres has them.
#[derive(Clone, Default)]
struct Ids {
    all: BTreeSet<i64>,
    /// Those whose text is stored apart.
    large: BTreeSet<i64>,
}

impl Ids {
    /// Puts in the row `id`, with a text that is stored apart or not. Gives whether it is
    /// new.
    fn put(&mut self, id: i64, large: bool) -> bool {
        match large {
            true => self.large.insert(id),
            false => self.large.remove(&id),
        };
        self.all.insert(id)
    }

    fn remove(&mut self, id: i64) -> bool {
        self.large.remove(&id);
        self.all.remove(&id)
    }
}

impl Workload {
    /// Changes the ids 1 to `ids` of each of `tables`, each of which starts
    /// with a row one time in two.
    pub fn half_full(rng: &mut Rng, tables: &[&str], identity: Identity, ids: i64) -> Workload {
        let first = tables
            .iter()
            .map(|_| (1..=ids).filter(|_| rng.one_in(2)).collect())
            .collect();
        Workload::new(tables, identity, first, ids, 1)
    }

    /// Starts each of `tables` with the rows 1 to `rows`, and changes `ids` of
    /// them, spread evenly. A fourth of these start with a text that is stored apart, so
    /// that a change can leave out a text of the first copy. More would only take time.
    pub fn full(tables: &[&str], identity: Identity, rows: i64, ids: i64) -> Workload {
        let first = tables.iter().map(|_| (1..=rows).collect()).collect();
        let step = rows / ids;
        let mut workload = Workload::new(tables, identity, first, ids, step);
        for table in &mut workload.tables {
            table.rows.large = (1..=ids / 4).map(|pick| 4 * pick * step).collect();
        }
        workload
    }

    fn new(
        tables: &[&str],
        identity: Identity,
        first: Vec<BTreeSet<i64>>,
        picks: i64,
        step: i64,
    ) -> Workload {
        let table = |(name, ids): (&&str, BTreeSet<i64>)| Table {
            name: name.to_string(),
            fresh: ids.last().copied().unwrap_or(0).max(picks * step),
            rows: Ids {
                all: ids,
                large: BTreeSet::new(),
            },
        };
        Workload {
            tables: tables.iter().zip(first).map(table).collect(),
            identity,
            picks,
            step,
            stamp: 0,
            started: false,
            chars: CHARS.chars().collect(),
        }
    }

    /// Makes the tables with their first rows, and one publication of them
    /// all, named after the first. Panics once a batch has been made.
    pub fn setup_sql(&self) -> String {
        assert!(!self.started, "the first rows are no longer known");
        let mut sql = String::new();
        for Table { name, rows, .. } in &self.tables {
            let list = |ids: &mut dyn Iterator<Item = &i64>| {
                let ids: Vec<String> = ids.map(i64::to_string).collect();
                ids.join(",")
            };
            let small = list(&mut rows.all.difference(&rows.large));
            let large = list(&mut rows.large.iter());
            let (key, identity) = match self.identity {
                Identity::Default => ("primary key", String::new()),
                Identity::Full => (
                    "primary key",
                    format!("alter table {name} replica identity full;"),
                ),
                Identity::Index => (
                    "not null",
                    format!(
                        "create unique index {name}_id on {name} (id);
                         alter table {name} replica identity using index {name}_id;"
                    ),
                ),
            };
            write!(
                sql,
                "create table {name} (id bigint {key}, n int, s text, amount numeric, flag bool, stamp bigint not null);
                 {identity}
                 alter table {name} alter column s set storage external;
                 insert into {name} select g, g, 'seed ' || g, g / 100.0, g % 2 = 0, 0
                   from unnest('{{{small}}}'::bigint[]) g;
                 insert into {name} select g, g, rpad('seed ' || g, {LARGE}, 'x'), g / 100.0, g % 2 = 0, 0
                   from unnest('{{{large}}}'::bigint[]) g;"
            )
            .unwrap();
        }
        let names: Vec<&str> = self.tables.iter().map(|t| t.name.as_str()).collect();
        write!(
            sql,
            "create publication {} for table {};",
            names[0],
            names.join(", ")
        )
        .unwrap();
        sql
    }

    /// The next `transactions` transactions, of 1 to 20 statements each. With
    /// `truncates`, one in a hundred truncates one of the tables.
    pub fn batch(&mut self, rng: &mut Rng, transactions: usize, truncates: bool) -> Batch {
        self.started = true;
        let mut batch = Batch::default();
        for _ in 0..transactions {
            self.transaction(rng, truncates, &mut batch);
        }
        batch
    }

    /// Two transactions on each table: an update that leaves out a text that is stored apart,
    /// and one that does so and changes the key. A short run may have none by chance. They are
    /// about a row that has such a text already, which is written first if there is none.
    pub fn leave_out(&mut self, rng: &mut Rng) -> Batch {
        self.started = true;
        let mut batch = Batch::default();
        for table in 0..self.tables.len() {
            let large = self.tables[table].rows.large.first().copied();
            let id = large.unwrap_or_else(|| self.insert(rng, table, true, &mut batch));
            let sets = Sets {
                columns: vec!["n = 1".to_string()],
                text: None,
            };
            batch.add(table, self.update(table, id, None, sets));
            let to = self.unused_id(rng, table);
            batch.add(table, self.update(table, id, Some(to), Sets::default()));
        }
        batch
    }

    /// Adds a transaction to `batch` that writes a new row to `table`, with a text that is
    /// stored apart or not. Gives the row's id.
    fn insert(&mut self, rng: &mut Rng, table: usize, large: bool, batch: &mut Batch) -> i64 {
        let (id, stamp) = (self.unused_id(rng, table), self.next_stamp());
        let Table { name, rows, .. } = &mut self.tables[table];
        rows.put(id, large);
        let text = if large { "repeat('L', 4000)" } else { "'new'" };
        let insert = format!("insert into {name} values ({id}, 1, {text}, 1, true, {stamp})");
        batch.add(table, (insert, Some((Change::Insert(id), false))));
        id
    }

    /// Four transactions that move one row of `table` out of a filter and into it, and another
    /// one into it and out. `out` and `into` say what to set, whatever the row has: chance
    /// alone may give a short run no row that moves. The first row is one whose text is stored
    /// apart, if there is one: then the update that takes it out leaves the text out too. After
    /// a truncate the table can have fewer than two rows, and the ones it lacks are written
    /// first.
    pub fn move_across(&mut self, rng: &mut Rng, table: usize, out: &Sets, into: &Sets) -> Batch {
        let mut batch = Batch::default();
        while self.tables[table].rows.all.len() < 2 {
            self.insert(rng, table, false, &mut batch);
        }
        let Ids { all, large } = &self.tables[table].rows;
        let first = *large.first().or(all.first()).expect("a row");
        let second = *all.iter().find(|&&id| id != first).expect("another row");
        for (id, sets) in [(first, out), (first, into), (second, into), (second, out)] {
            batch.add(table, self.update(table, id, None, sets.clone()));
        }
        batch
    }

    /// The SQL that updates the row `id`, which gets the key `to` if there is one, and what
    /// that changes: nothing, when there is no such row. Whether it leaves out a text that is
    /// stored apart is known here alone, so every update of a run is to come from here, but
    /// for the upsert in `statement`, which sets all columns, and the one of the marker, whose
    /// text is short.
    fn update(
        &mut self,
        table: usize,
        id: i64,
        to: Option<i64>,
        sets: Sets,
    ) -> (String, Option<(Change, bool)>) {
        let Sets { mut columns, text } = sets;
        columns.extend(to.map(|to| format!("id = {to}")));
        columns.extend(text.as_ref().map(|(text, _)| format!("s = {text}")));
        columns.push(format!("stamp = {}", self.next_stamp()));
        let Table { name, rows, .. } = &mut self.tables[table];
        let sql = format!("update {name} set {} where id = {id};", columns.join(", "));
        if !rows.all.contains(&id) {
            return (sql, None);
        }
        let had = rows.large.contains(&id);
        let leaves_out = had && text.is_none();
        rows.remove(id);
        rows.put(to.unwrap_or(id), text.map_or(had, |(_, large)| large));
        let change = match to {
            Some(to) => Change::Rekey { from: id, to },
            None => Change::Update(id),
        };
        (sql, Some((change, leaves_out)))
    }

    /// The ids in `table` after the batches so far, without the marker.
    pub fn ids(&self, table: usize) -> &BTreeSet<i64> {
        &self.tables[table].rows.all
    }

    /// On the first table: one position covers them all.
    pub fn marker(&self) -> Marker {
        let table = &self.tables[0].name;
        Marker {
            ensure: format!(
                "insert into {table} values ({MARKER_ID}, 0, 'marker', 0, true, 0) on conflict (id) do nothing"
            ),
            touch: format!("update {table} set n = n where id = {MARKER_ID}"),
        }
    }

    /// Inserts, updates, and deletes, each on one of the tables; one time in a
    /// hundred a truncate, if it may; one time in twenty rolled back.
    fn transaction(&mut self, rng: &mut Rng, may_truncate: bool, batch: &mut Batch) {
        let statements = rng.range(1, 20);
        let truncate_at = (may_truncate && rng.one_in(100)).then(|| rng.range(1, statements));
        let rolled_back = rng.one_in(20);
        let before: Option<Vec<Ids>> =
            rolled_back.then(|| self.tables.iter().map(|t| t.rows.clone()).collect());
        let mut sql = String::from("begin;\n");
        let mut changes = Vec::new();
        for i in 1..=statements {
            let table = rng.below(self.tables.len() as u64) as usize;
            if Some(i) == truncate_at {
                writeln!(sql, "truncate {};", self.tables[table].name).unwrap();
                self.tables[table].rows = Ids::default();
                changes.push((table, Change::Truncate, false));
            } else {
                let change = self.statement(rng, table, &mut sql);
                changes.extend(change.map(|(change, leaves_out)| (table, change, leaves_out)));
            }
        }
        if let Some(before) = before {
            sql.push_str("rollback;");
            for (table, rows) in self.tables.iter_mut().zip(before) {
                table.rows = rows;
            }
        } else {
            sql.push_str("commit;");
            batch.commit(changes);
        }
        batch.sql.push(sql);
    }

    /// An insert half the time, which updates an existing row; an update
    /// three times in ten, one in ten of them changing the key to an unused
    /// id; else a delete. An update or a delete of an id not in the table
    /// changes nothing. Gives the change, and whether it leaves out a text that is stored
    /// apart.
    fn statement(
        &mut self,
        rng: &mut Rng,
        table: usize,
        sql: &mut String,
    ) -> Option<(Change, bool)> {
        let id = rng.range(1, self.picks) * self.step;
        match rng.below(10) {
            0..5 => {
                let (n, (s, large)) = (int(rng), self.text(rng));
                let (amount, flag) = (amount(rng), flag(rng));
                let stamp = self.next_stamp();
                writeln!(
                    sql,
                    "insert into {} values ({id}, {n}, {s}, {amount}, {flag}, {stamp}) on conflict (id) do update set n = excluded.n, s = excluded.s, amount = excluded.amount, flag = excluded.flag, stamp = excluded.stamp;",
                    self.tables[table].name
                )
                .unwrap();
                let change = match self.tables[table].rows.put(id, large) {
                    true => Change::Insert(id),
                    false => Change::Update(id),
                };
                Some((change, false))
            }
            5..8 => {
                let to = rng.one_in(10).then(|| self.unused_id(rng, table));
                let mut sets = Sets::default();
                if rng.one_in(2) {
                    sets.columns.push(format!("n = {}", int(rng)));
                }
                if rng.one_in(2) {
                    sets.text = Some(self.text(rng));
                }
                if rng.one_in(2) {
                    sets.columns.push(format!("amount = {}", amount(rng)));
                }
                if rng.one_in(2) {
                    sets.columns.push(format!("flag = {}", flag(rng)));
                }
                let (update, change) = self.update(table, id, to, sets);
                writeln!(sql, "{update}").unwrap();
                change
            }
            _ => {
                let Table { name, rows, .. } = &mut self.tables[table];
                writeln!(sql, "delete from {name} where id = {id};").unwrap();
                rows.remove(id).then_some((Change::Delete(id), false))
            }
        }
    }

    fn next_stamp(&mut self) -> i64 {
        self.stamp += 1;
        self.stamp
    }

    /// An id not in `table`: one of the ids the statements pick from while
    /// there is one, else a new one above them all.
    fn unused_id(&mut self, rng: &mut Rng, table: usize) -> i64 {
        let table = &mut self.tables[table];
        let unused: Vec<i64> = (1..=self.picks)
            .map(|pick| pick * self.step)
            .filter(|id| !table.rows.all.contains(id))
            .collect();
        if unused.is_empty() {
            table.fresh += 1;
            return table.fresh;
        }
        unused[rng.below(unused.len() as u64) as usize]
    }

    /// A `text` literal, and whether it is stored apart: one time in ten 3000 to 6000
    /// characters, which are; else NULL one time in ten; else `x`, which a model filters
    /// out, one time in ten; else up to 20 characters.
    fn text(&self, rng: &mut Rng) -> (String, bool) {
        let large = rng.one_in(10);
        let len = if large {
            rng.range(LARGE, 6000)
        } else if rng.one_in(10) {
            return ("null".to_string(), false);
        } else if rng.one_in(10) {
            return ("'x'".to_string(), false);
        } else {
            rng.range(0, 20)
        };
        let mut literal = String::from("'");
        for _ in 0..len {
            match self.chars[rng.below(self.chars.len() as u64) as usize] {
                '\'' => literal.push_str("''"),
                c => literal.push(c),
            }
        }
        literal.push('\'');
        (literal, large)
    }
}

/// An `int`, NULL one time in ten.
fn int(rng: &mut Rng) -> String {
    if rng.one_in(10) {
        return "null".to_string();
    }
    rng.range(-1_000_000, 1_000_000).to_string()
}

/// A `numeric` with two decimals, NULL one time in ten.
fn amount(rng: &mut Rng) -> String {
    if rng.one_in(10) {
        return "null".to_string();
    }
    format!("{}.{:02}", rng.range(-100_000, 100_000), rng.below(100))
}

/// A `bool`, NULL one time in ten.
fn flag(rng: &mut Rng) -> String {
    let flag = if rng.one_in(10) {
        "null"
    } else if rng.one_in(2) {
        "true"
    } else {
        "false"
    };
    flag.to_string()
}
