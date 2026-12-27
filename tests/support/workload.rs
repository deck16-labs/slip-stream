//! A random workload on one table: batches of SQL transactions made from a
//! seed, with an account of what each changes.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;

use super::stream::Rng;

/// The table's columns, in table order.
pub const COLUMNS: &str = "id, n, s, amount, flag, stamp";
/// The marker row's id, which the workload never uses.
pub const MARKER_ID: i64 = -1;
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

/// What a statement did to the table.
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

pub struct Batch {
    /// Each transaction's SQL, sent in one round trip.
    pub sql: Vec<String>,
    /// What each committed transaction that changes the table does, in commit
    /// order.
    pub changes: Vec<Vec<Change>>,
}

impl Batch {
    /// The ids changed exactly once in the batch, and by `kind`, in order. A
    /// key change counts as a change of both its ids, and is none of the
    /// kinds. Panics if the batch truncates.
    pub fn changed_once(&self, kind: Kind) -> Vec<i64> {
        // the kind of each id's only change; `None` for any other
        let mut only: BTreeMap<i64, Option<Kind>> = BTreeMap::new();
        let mut record = |id: i64, kind: Option<Kind>| {
            only.entry(id)
                .and_modify(|kind| *kind = None)
                .or_insert(kind);
        };
        for change in self.changes.iter().flatten() {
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

/// Makes the batches, and follows what they leave in the table.
pub struct Workload {
    /// The table the transactions change.
    table: String,
    /// The ids in the table as the workload goes, as Postgres has them.
    ids: BTreeSet<i64>,
    /// How many ids the statements pick from.
    picks: i64,
    /// How far apart those ids are.
    step: i64,
    /// The last id handed out above the first rows' and the picked ones.
    fresh: i64,
    /// The last statement's stamp. It never goes back, so that no two writes
    /// leave the same row.
    stamp: i64,
    /// Whether a batch has been made.
    started: bool,
    chars: Vec<char>,
}

impl Workload {
    /// Changes the ids 1 to `ids`, each of which starts with a row one time in
    /// two.
    pub fn half_full(rng: &mut Rng, table: &str, ids: i64) -> Workload {
        let first = (1..=ids).filter(|_| rng.one_in(2)).collect();
        Workload::new(table, first, ids, 1)
    }

    /// Starts with the rows 1 to `rows`, and changes `ids` of them, spread
    /// evenly.
    pub fn full(table: &str, rows: i64, ids: i64) -> Workload {
        Workload::new(table, (1..=rows).collect(), ids, rows / ids)
    }

    fn new(table: &str, first: BTreeSet<i64>, picks: i64, step: i64) -> Workload {
        let highest = first.last().copied().unwrap_or(0).max(picks * step);
        Workload {
            table: table.to_string(),
            ids: first,
            picks,
            step,
            fresh: highest,
            stamp: 0,
            started: false,
            chars: CHARS.chars().collect(),
        }
    }

    /// Makes the table with its first rows, and a publication of the same
    /// name. Panics once a batch has been made.
    pub fn setup_sql(&self) -> String {
        assert!(!self.started, "the first rows are no longer known");
        let table = &self.table;
        let ids: Vec<String> = self.ids.iter().map(i64::to_string).collect();
        format!(
            "create table {table} (id bigint primary key, n int, s text, amount numeric, flag bool, stamp bigint not null);
             alter table {table} replica identity full;
             alter table {table} alter column s set storage external;
             insert into {table} select g, g, 'seed ' || g, g / 100.0, g % 2 = 0, 0
               from unnest('{{{}}}'::bigint[]) g;
             create publication {table} for table {table};",
            ids.join(",")
        )
    }

    /// The next `transactions` transactions, of 1 to 20 statements each. With
    /// `truncates`, one in a hundred truncates the table.
    pub fn batch(&mut self, rng: &mut Rng, transactions: usize, truncates: bool) -> Batch {
        self.started = true;
        let mut batch = Batch {
            sql: Vec::new(),
            changes: Vec::new(),
        };
        for _ in 0..transactions {
            self.transaction(rng, truncates, &mut batch);
        }
        batch
    }

    /// The ids in the table after the batches so far, without the marker.
    pub fn ids(&self) -> &BTreeSet<i64> {
        &self.ids
    }

    pub fn marker(&self) -> Marker {
        let table = &self.table;
        Marker {
            ensure: format!(
                "insert into {table} values ({MARKER_ID}, 0, 'marker', 0, true, 0) on conflict (id) do nothing"
            ),
            touch: format!("update {table} set n = n where id = {MARKER_ID}"),
        }
    }

    /// Inserts, updates, and deletes; one time in a hundred a truncate, if it
    /// may; one time in twenty rolled back.
    fn transaction(&mut self, rng: &mut Rng, may_truncate: bool, batch: &mut Batch) {
        let statements = rng.range(1, 20);
        let truncate_at = (may_truncate && rng.one_in(100)).then(|| rng.range(1, statements));
        let rolled_back = rng.one_in(20);
        let before = rolled_back.then(|| self.ids.clone());
        let mut sql = String::from("begin;\n");
        let mut changes = Vec::new();
        for i in 1..=statements {
            if Some(i) == truncate_at {
                writeln!(sql, "truncate {};", self.table).unwrap();
                self.ids.clear();
                changes.push(Change::Truncate);
            } else {
                changes.extend(self.statement(rng, &mut sql));
            }
        }
        if let Some(before) = before {
            sql.push_str("rollback;");
            self.ids = before;
        } else {
            sql.push_str("commit;");
            if !changes.is_empty() {
                batch.changes.push(changes);
            }
        }
        batch.sql.push(sql);
    }

    /// An insert half the time, which updates an existing row; an update
    /// three times in ten, one in ten of them changing the key to an unused
    /// id; else a delete. An update or a delete of an id not in the table
    /// changes nothing.
    fn statement(&mut self, rng: &mut Rng, sql: &mut String) -> Option<Change> {
        let id = rng.range(1, self.picks) * self.step;
        match rng.below(10) {
            0..5 => {
                let (n, s, amount, flag) = (int(rng), self.text(rng), amount(rng), flag(rng));
                let stamp = self.next_stamp();
                writeln!(
                    sql,
                    "insert into {} values ({id}, {n}, {s}, {amount}, {flag}, {stamp}) on conflict (id) do update set n = excluded.n, s = excluded.s, amount = excluded.amount, flag = excluded.flag, stamp = excluded.stamp;",
                    self.table
                )
                .unwrap();
                Some(if self.ids.insert(id) {
                    Change::Insert(id)
                } else {
                    Change::Update(id)
                })
            }
            5..8 => {
                let new_id = rng.one_in(10).then(|| self.unused_id(rng));
                let mut sets: Vec<String> =
                    new_id.iter().map(|new| format!("id = {new}")).collect();
                if rng.one_in(2) {
                    sets.push(format!("n = {}", int(rng)));
                }
                if rng.one_in(2) {
                    sets.push(format!("s = {}", self.text(rng)));
                }
                if rng.one_in(2) {
                    sets.push(format!("amount = {}", amount(rng)));
                }
                if rng.one_in(2) {
                    sets.push(format!("flag = {}", flag(rng)));
                }
                sets.push(format!("stamp = {}", self.next_stamp()));
                writeln!(
                    sql,
                    "update {} set {} where id = {id};",
                    self.table,
                    sets.join(", ")
                )
                .unwrap();
                if !self.ids.contains(&id) {
                    return None;
                }
                Some(match new_id {
                    Some(new_id) => {
                        self.ids.remove(&id);
                        self.ids.insert(new_id);
                        Change::Rekey {
                            from: id,
                            to: new_id,
                        }
                    }
                    None => Change::Update(id),
                })
            }
            _ => {
                writeln!(sql, "delete from {} where id = {id};", self.table).unwrap();
                self.ids.remove(&id).then_some(Change::Delete(id))
            }
        }
    }

    fn next_stamp(&mut self) -> i64 {
        self.stamp += 1;
        self.stamp
    }

    /// An id not in the table: one of the ids the statements pick from while
    /// there is one, else a new one above them all.
    fn unused_id(&mut self, rng: &mut Rng) -> i64 {
        let unused: Vec<i64> = (1..=self.picks)
            .map(|pick| pick * self.step)
            .filter(|id| !self.ids.contains(id))
            .collect();
        if unused.is_empty() {
            self.fresh += 1;
            return self.fresh;
        }
        unused[rng.below(unused.len() as u64) as usize]
    }

    /// A `text` literal: one time in ten 3000 to 6000 characters, which is
    /// stored out of line; else NULL one time in ten; else up to 20
    /// characters.
    fn text(&self, rng: &mut Rng) -> String {
        let len = if rng.one_in(10) {
            rng.range(3000, 6000)
        } else if rng.one_in(10) {
            return "null".to_string();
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
        literal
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
