//! Reading a Postgres destination's copies and its progress row, as another connection
//! sees them.

use std::collections::BTreeMap;
use std::thread;
use std::time::{Duration, Instant};

use slip_stream::dest::postgres::sql::hidden_name;
use slip_stream::position::Position;

use super::pg::PgServer;

/// Rows as text, keyed by the first selected column's text.
pub type Rows = BTreeMap<String, Vec<Option<String>>>;

fn rows_of(client: &mut postgres::Client, from: &str, columns: &str) -> Rows {
    let count = columns.split(',').count();
    let casts: Vec<String> = columns
        .split(',')
        .map(|c| format!("({})::text", c.trim()))
        .collect();
    let sql = format!("select {} from {from}", casts.join(", "));
    client
        .query(&sql, &[])
        .unwrap()
        .iter()
        .map(|row| {
            let values: Vec<Option<String>> = (0..count).map(|i| row.get(i)).collect();
            (values[0].clone().unwrap_or_default(), values)
        })
        .collect()
}

/// `select {columns} from {from}` in `database`, each column as text.
pub fn copy_rows(server: &PgServer, database: &str, from: &str, columns: &str) -> Rows {
    rows_of(&mut server.admin_db(database), from, columns)
}

/// The same in the source database, `slip`.
pub fn source_rows(server: &PgServer, from: &str, columns: &str) -> Rows {
    copy_rows(server, "slip", from, columns)
}

#[derive(Debug, PartialEq, Eq)]
pub struct Progress {
    pub position: Option<Position>,
    /// UTC, as `YYYY-MM-DDTHH:MM:SS.UUUUUU`.
    pub last_commit_at: Option<String>,
    /// Whether the copies have their names.
    pub live: bool,
    /// The last flush of the first copy.
    pub fill_flush: i64,
}

/// The table a model's copy is in until it is live. For names that need no
/// quotes.
pub fn hidden(schema: &str, model: &str) -> String {
    format!("{schema}.{}", hidden_name(model))
}

/// The progress row of the copies in `schema` (database `slip_dest`), or `None`
/// when the table is missing.
pub fn progress(server: &PgServer, schema: &str) -> Option<Progress> {
    read_progress(&mut server.admin_db("slip_dest"), schema)
}

/// `progress`, on a session that is already open.
pub fn read_progress(client: &mut postgres::Client, schema: &str) -> Option<Progress> {
    let table = format!("{schema}._slip_stream_progress");
    let exists: bool = client
        .query_one("select to_regclass($1) is not null", &[&table])
        .unwrap()
        .get(0);
    if !exists {
        return None;
    }
    let row = client
        .query_one(
            &format!(
                "select position, to_char(last_commit_at at time zone 'UTC', \
                 'YYYY-MM-DD\"T\"HH24:MI:SS.US'), live, fill_flush from {table}"
            ),
            &[],
        )
        .unwrap();
    let position: Option<String> = row.get(0);
    Some(Progress {
        position: position.map(|text| Position::from_hex(&text).expect("a position")),
        last_commit_at: row.get(1),
        live: row.get(2),
        fill_flush: row.get(3),
    })
}

/// Polls until the copies in `schema` (database `slip_dest`) are live: they have their
/// names, and everything up to the fill's end. Panics on timeout.
pub fn wait_live(server: &PgServer, schema: &str, timeout: Duration) -> Progress {
    let deadline = Instant::now() + timeout;
    loop {
        match progress(server, schema) {
            Some(progress) if progress.live => return progress,
            found => assert!(
                Instant::now() < deadline,
                "the copies in {schema} were not live within {timeout:?}: {found:?}"
            ),
        }
        thread::sleep(Duration::from_millis(5));
    }
}

/// Polls `read` every 20 ms until it equals `expected`; panics with the
/// differences on timeout.
pub fn wait_rows(read: impl Fn() -> Rows, expected: &Rows, timeout: Duration) -> Rows {
    let deadline = Instant::now() + timeout;
    loop {
        let rows = read();
        if &rows == expected {
            return rows;
        }
        if Instant::now() >= deadline {
            let missing: Vec<_> = expected
                .iter()
                .filter(|(k, v)| rows.get(*k) != Some(v))
                .collect();
            let extra: Vec<_> = rows
                .iter()
                .filter(|(k, _)| !expected.contains_key(*k))
                .collect();
            panic!(
                "rows did not match within {timeout:?}\n  expected but different or missing: {missing:?}\n  unexpected: {extra:?}"
            );
        }
        thread::sleep(Duration::from_millis(20));
    }
}
