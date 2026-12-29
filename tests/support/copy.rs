//! Reading a Postgres destination's copies, its progress row, and its models'
//! status rows, as another connection sees them.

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
    /// `filling`, `catching up`, or `current`.
    pub phase: String,
    pub fill_end: Option<Position>,
}

/// The table a model's copy is in until it is current. For names that need no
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
                 'YYYY-MM-DD\"T\"HH24:MI:SS.US'), phase, fill_end from {table}"
            ),
            &[],
        )
        .unwrap();
    let position = |i: usize| -> Option<Position> {
        let text: Option<String> = row.get(i);
        text.map(|text| Position::from_hex(&text).expect("a position"))
    };
    Some(Progress {
        position: position(0),
        last_commit_at: row.get(1),
        phase: row.get(2),
        fill_end: position(3),
    })
}

/// Each model whose copy is in `schema` (database `slip_dest`), its phase, and
/// how many rows of its table were read, by name.
pub fn model_status(server: &PgServer, schema: &str) -> Vec<(String, String, i64)> {
    let rows = server
        .admin_db("slip_dest")
        .query(
            &format!(
                "select model, phase, rows_read from {schema}._slip_stream_models \
                 order by model collate \"C\""
            ),
            &[],
        )
        .unwrap();
    rows.iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect()
}

/// Polls until the copies in `schema` (database `slip_dest`) are in `phase`:
/// `filling`, `catching up`, or `current`, when they have their names. Panics
/// on timeout.
pub fn wait_phase(server: &PgServer, schema: &str, phase: &str, timeout: Duration) -> Progress {
    let deadline = Instant::now() + timeout;
    loop {
        let found = progress(server, schema);
        if let Some(progress) = &found
            && progress.phase == phase
        {
            return found.unwrap();
        }
        assert!(
            Instant::now() < deadline,
            "the copy in {schema} was not {phase} within {timeout:?}: {found:?}"
        );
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
