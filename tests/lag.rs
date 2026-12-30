//! The lag of the stream: how long after a row's commit on the source its copy is
//! committed, for a table of small rows and one with large values, at a light load and at
//! a steady one. Both databases are on one server, so both times are from one clock.
//! It measures, and only fails when the numbers would mean nothing. Run it with nothing
//! beside it:
//!
//! ```text
//! docker compose run --rm -e SLIP_STREAM_LAG_FULL=1 pg18 \
//!     cargo test --release --locked --test lag -- --ignored --nocapture
//! ```
//!
//! `SLIP_STREAM_LAG_FULL=1` makes the table with large values `REPLICA IDENTITY FULL`.

mod support;

use std::collections::BTreeMap;
use std::env;
use std::thread;
use std::time::{Duration, Instant};

use support::assert_no_secrets;
use support::copy::wait_live;
use support::pg::PgServer;
use support::stream::{Slot, StreamFixture};

/// The rows of each table, with the ids 1 to this.
const ROWS: u64 = 200_000;
/// How far apart in the table two updates in a row are. It has no factor in common with
/// `ROWS`, so no row comes twice.
const STRIDE: u64 = 123_457;
/// The sessions that share a load.
const SESSIONS: u64 = 8;
/// The most the first copy may take, and the last changes of a load.
const TIMEOUT: Duration = Duration::from_secs(120);

/// Updates of one row each, every one a transaction of its own, spread evenly over time.
struct Load {
    name: &'static str,
    per_second: u64,
    seconds: u64,
    /// What it sets `n` to, which tells its rows from all others.
    n: i32,
}

const LOADS: [Load; 2] = [
    Load {
        name: "light",
        per_second: 20,
        seconds: 10,
        n: 1,
    },
    Load {
        name: "steady",
        per_second: 2000,
        seconds: 20,
        n: 2,
    },
];

impl Load {
    fn updates(&self) -> u64 {
        self.per_second * self.seconds
    }

    /// Updates rows of `table`, from the `first` of its order of updates on. Each update
    /// has its time by the clock, so one that is late does not make the next ones late.
    fn run(&self, server: &PgServer, table: &str, first: u64) {
        let sessions: Vec<_> = (0..SESSIONS)
            .map(|_| {
                let mut session = server.admin();
                let update = session
                    .prepare(&format!("update {table} set n = $1 where id = $2"))
                    .unwrap();
                (session, update)
            })
            .collect();
        let start = Instant::now();
        thread::scope(|scope| {
            for (own, (mut session, update)) in (0..).zip(sessions) {
                scope.spawn(move || {
                    for i in (own..self.updates()).step_by(SESSIONS as usize) {
                        let due = start + Duration::from_secs(i) / self.per_second as u32;
                        thread::sleep(due.saturating_duration_since(Instant::now()));
                        let id = ((first + i) * STRIDE % ROWS + 1) as i64;
                        let updated = session.execute(&update, &[&self.n, &id]).unwrap();
                        assert_eq!(updated, 1, "row {id} of {table}");
                    }
                });
            }
        });
    }
}

/// When the rows of `table` that have this `n` were committed, by id, in microseconds.
fn commit_times(client: &mut postgres::Client, table: &str, n: i32) -> BTreeMap<i64, i64> {
    let sql = format!(
        "select id, (extract(epoch from pg_xact_commit_timestamp(xmin)) * 1000000)::bigint \
         from {table} where n = $1"
    );
    let rows = client.query(&sql, &[&n]).unwrap();
    rows.iter().map(|row| (row.get(0), row.get(1))).collect()
}

/// Runs `load` on `table`, waits until the copy has all of it, and prints the lag.
fn measure(server: &PgServer, table: &str, load: &Load, first: u64) {
    load.run(server, table, first);
    let source = commit_times(&mut server.admin(), table, load.n);
    assert_eq!(source.len() as u64, load.updates(), "rows of {table}");

    let mut dest = server.admin_db("slip_dest");
    let deadline = Instant::now() + TIMEOUT;
    let copy = loop {
        // first, so that no look is beside the last changes
        thread::sleep(Duration::from_secs(1));
        let copy = commit_times(&mut dest, &format!("lag.{table}"), load.n);
        if copy.len() == source.len() {
            break copy;
        }
        assert!(
            Instant::now() < deadline,
            "{table}, {}: the copy has {} of {} updated rows after {TIMEOUT:?}",
            load.name,
            copy.len(),
            source.len()
        );
    };

    let took = source.values().max().unwrap() - source.values().min().unwrap();
    let rate = (source.len() - 1) as f64 * 1e6 / took as f64;
    let mut lags: Vec<i64> = source.iter().map(|(id, at)| copy[id] - at).collect();
    lags.sort_unstable();
    // where the slowest one in `of` rows begin
    let slowest = |of: usize| lags[lags.len() - lags.len() / of] as f64 / 1e3;
    println!(
        "{table}, {}: {} rows at {rate:.0} a second; lag in ms: median {:.1}, \
         slowest tenth {:.1}, slowest hundredth {:.1}, most {:.1}",
        load.name,
        lags.len(),
        slowest(2),
        slowest(10),
        slowest(100),
        lags[lags.len() - 1] as f64 / 1e3,
    );
    assert!(
        rate > 0.95 * load.per_second as f64,
        "the updates did not come at {} a second, so the lag says nothing",
        load.per_second
    );
}

#[test]
#[ignore = "measures for more than a minute, and needs the machine for itself"]
fn the_lag_from_commit_to_commit() {
    let full = env::var_os("SLIP_STREAM_LAG_FULL").is_some_and(|value| value == "1");
    let server = PgServer::start(&[], &[("track_commit_timestamp", "on")]);
    let mut source = server.admin();
    // `note` is stored plain only so that a slip-stream from before the mirrors can be
    // measured too: with the type's own storage it took the column for one with large values,
    // and refused the table
    source
        .batch_execute(&format!(
            "create table plain (id bigint primary key, n int, note varchar(20));
             alter table plain alter note set storage plain;
             create table large (id bigint primary key, n int, body text);
             alter table large alter body set storage external;
             insert into plain select g, 0, 'note ' || g from generate_series(1, {ROWS}) g;
             insert into large select g, 0,
               (select left(string_agg(encode(sha512((g || ' ' || part)::bytea), 'hex'), ''), 3000)
                from generate_series(1, 24) part)
               from generate_series(1, {ROWS}) g;"
        ))
        .unwrap();
    if full {
        source
            .batch_execute("alter table large replica identity full")
            .unwrap();
    }
    source
        .batch_execute("create publication lag for table plain, large")
        .unwrap();
    let _slot = Slot::logical(&server, "lag");
    let mut f = StreamFixture::postgres(&server, "public.plain", "lag", "lag", "lag");
    f.with_models(&[
        ("plain", "select * from public.plain"),
        ("large", "select * from public.large"),
    ]);
    let run = f.spawn();
    wait_live(&server, "lag", TIMEOUT);
    // what the server still owes for the new rows, so that it does not do it during a load
    for database in ["slip", "slip_dest"] {
        let mut admin = server.admin_db(database);
        admin.batch_execute("vacuum analyze").unwrap();
        admin.batch_execute("checkpoint").unwrap();
    }

    for table in ["plain", "large"] {
        let mut first = 0;
        for load in &LOADS {
            measure(&server, table, load, first);
            first += load.updates();
        }
    }

    let out = run.stop();
    assert_no_secrets(&out);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.code() == Some(0) && !stderr.contains("error:"),
        "slip-stream did not stop cleanly: {}; stderr:\n{stderr}",
        out.status
    );
}
