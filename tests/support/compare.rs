//! Compares the rows of two queries, matched by key, as Postgres's text form.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use slip_stream::config::names::quote_ident;

/// How many differences a message shows.
const SHOWN: usize = 10;
/// How many characters of a value a message shows.
const SHOWN_CHARS: usize = 40;

/// A row's values as Postgres's text form, `None` for NULL, in column order.
pub type Row = Vec<Option<String>>;

#[derive(Debug, Clone)]
pub struct Table {
    pub columns: Vec<String>,
    pub rows: Vec<Row>,
}

/// The rows of `query`, every value cast to text.
pub fn read(client: &mut postgres::Client, query: &str) -> Table {
    let statement = client
        .prepare(&format!("select * from ({query}) q"))
        .unwrap();
    let columns: Vec<String> = statement
        .columns()
        .iter()
        .map(|column| column.name().to_string())
        .collect();
    let casts: Vec<String> = columns
        .iter()
        .map(|column| format!("q.{}::text", quote_ident(column)))
        .collect();
    let rows = client
        .query(
            &format!("select {} from ({query}) q", casts.join(", ")),
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| (0..columns.len()).map(|i| row.get(i)).collect())
        .collect();
    Table { columns, rows }
}

/// A key whose rows are not exactly one equal row on each side.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Difference {
    pub key: Row,
    pub copy: Vec<Row>,
    pub source: Vec<Row>,
}

/// In key order.
#[derive(Debug, Clone)]
pub struct Differences {
    /// What is compared with the source: a copy, unless whoever compares says otherwise.
    pub what: &'static str,
    /// The key's column names.
    pub key: Vec<String>,
    pub rows: Vec<Difference>,
}

/// Matches rows by the columns `key` names, which both tables have.
pub fn compare(copy: &Table, source: &Table, key: &[&str]) -> Differences {
    let (mut copy, mut source) = (by_key(copy, key), by_key(source, key));
    let keys: BTreeSet<Row> = copy.keys().chain(source.keys()).cloned().collect();
    let rows = keys
        .into_iter()
        .map(|key| Difference {
            copy: copy.remove(&key).unwrap_or_default(),
            source: source.remove(&key).unwrap_or_default(),
            key,
        })
        .filter(|found| found.copy.len() != 1 || found.copy != found.source)
        .collect();
    Differences {
        what: "copy",
        key: key.iter().map(|name| name.to_string()).collect(),
        rows,
    }
}

/// The table's rows by their values in the columns `key` names.
fn by_key(table: &Table, key: &[&str]) -> BTreeMap<Row, Vec<Row>> {
    let indexes: Vec<usize> = key
        .iter()
        .map(|name| {
            let index = table.columns.iter().position(|column| column == name);
            index.unwrap_or_else(|| panic!("no key column {name} in {:?}", table.columns))
        })
        .collect();
    let mut rows: BTreeMap<Row, Vec<Row>> = BTreeMap::new();
    for row in &table.rows {
        let key = indexes.iter().map(|&i| row[i].clone()).collect();
        rows.entry(key).or_default().push(row.clone());
    }
    rows
}

impl Differences {
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }
}

impl fmt::Display for Differences {
    /// The first rows that differ, with long values cut.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.rows.len() {
            1 => write!(f, "1 row differs")?,
            n if n <= SHOWN => write!(f, "{n} rows differ")?,
            n => write!(f, "{n} rows differ; the first {SHOWN}:")?,
        }
        for found in self.rows.iter().take(SHOWN) {
            let key: Vec<String> = self
                .key
                .iter()
                .zip(&found.key)
                .map(|(name, value)| {
                    format!("{name} {}", value.as_deref().map_or("null".into(), cut))
                })
                .collect();
            write!(
                f,
                "\n  {}: the {} has {}; the source has {}",
                key.join(", "),
                self.what,
                show(&found.copy),
                show(&found.source)
            )?;
        }
        Ok(())
    }
}

/// What one side has for a key.
fn show(rows: &[Row]) -> String {
    let texts: Vec<String> = rows.iter().map(show_row).collect();
    match texts.len() {
        0 => "no row".to_string(),
        1 => texts.concat(),
        n => format!("{n} rows: {}", texts.join(" and ")),
    }
}

/// The row's values, quoted so that a NULL is not taken for the text `null`.
fn show_row(row: &Row) -> String {
    let values: Vec<String> = row
        .iter()
        .map(|value| match value {
            None => "null".to_string(),
            Some(text) => format!("{:?}", cut(text)),
        })
        .collect();
    values.join(", ")
}

/// The first characters of `text`.
fn cut(text: &str) -> String {
    text.chars().take(SHOWN_CHARS).collect()
}
