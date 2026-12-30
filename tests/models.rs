//! Models end to end: runs of the binary with several models over several
//! tables, into a change file and into a Postgres destination. Each test has its
//! own tables, publications, slots, and schemas on the shared server.

mod support;

use std::process::Output;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use serde_json::Value;
use support::copy::{Rows, copy_rows, hidden, progress, source_rows, wait_live, wait_rows};
use support::pg::PgServer;
use support::stream::{
    HeldReads, Rng, Running, Slot, StreamFixture, complete_lines, one_at_a_time, replay, run_sql,
    wait_for, wait_schema_unlocked, wait_slot_inactive,
};
use support::*;

/// The schema of the shared server's `citext` in both databases, which no role's own
/// `search_path` has. A database holds one, so the tests share it.
fn citext() {
    static MADE: std::sync::Once = std::sync::Once::new();
    MADE.call_once(|| {
        let server = PgServer::shared();
        for database in ["slip", "slip_dest"] {
            let mut client = server.admin_db(database);
            let make = "create schema ext; create extension citext schema ext";
            run_sql(&mut client, make).unwrap();
        }
    });
}

/// The most any wait takes; a passing test is done long before.
const TIMEOUT: Duration = Duration::from_secs(30);

fn sql(server: &PgServer, text: &str) {
    run_sql(&mut server.admin(), text).unwrap();
}

/// Where a pipeline writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum To {
    File,
    Postgres,
}

const BOTH: [To; 2] = [To::File, To::Postgres];

/// A pipeline over tables of its own.
struct Pipe {
    server: &'static PgServer,
    to: To,
    /// Its publication's and slot's name, and its schema's in `slip_dest`. In
    /// the SQL a test gives, `{t}` stands for it, so that a test can run once for
    /// each destination.
    name: String,
    f: StreamFixture,
    _slot: Slot,
}

impl Pipe {
    /// Runs `setup`, then publishes `tables` and makes the slot.
    fn new(to: To, name: &str, setup: &str, tables: &str, models: &[(&str, &str)]) -> Pipe {
        let server = PgServer::shared();
        let name = match to {
            To::File => format!("{name}_f"),
            To::Postgres => format!("{name}_p"),
        };
        let fill_in = |text: &str| text.replace("{t}", &name);
        sql(server, &fill_in(setup));
        sql(
            server,
            &fill_in(&format!("create publication {{t}} for table {tables}")),
        );
        let slot = Slot::logical(server, &name);
        let mut f = match to {
            To::File => StreamFixture::new(server, &name, &name, &name),
            To::Postgres => StreamFixture::postgres(server, &name, &name, &name, &name),
        };
        let models: Vec<(&str, String)> = models.iter().map(|(m, s)| (*m, fill_in(s))).collect();
        let models: Vec<(&str, &str)> = models.iter().map(|(m, s)| (*m, s.as_str())).collect();
        f.with_models(&models);
        Pipe {
            server,
            to,
            name,
            f,
            _slot: slot,
        }
    }

    /// Replaces the model files.
    fn with_models(&mut self, models: &[(&str, &str)]) {
        let models: Vec<(&str, String)> = models
            .iter()
            .map(|(model, sql)| (*model, sql.replace("{t}", &self.name)))
            .collect();
        let models: Vec<(&str, &str)> = models.iter().map(|(m, s)| (*m, s.as_str())).collect();
        self.f.with_models(&models);
    }

    /// Runs `text` on the source, as one transaction.
    fn sql(&self, text: &str) {
        sql(self.server, &text.replace("{t}", &self.name));
    }

    /// Starts slip-stream and waits until the stream has taken over.
    fn live(&self) -> Running {
        let running = self.f.spawn();
        self.wait_live();
        running
    }

    fn wait_live(&self) {
        match self.to {
            To::File => {
                let filled = |lines: &[Value]| lines.iter().any(|line| line["fill"] == "done");
                wait_for(&self.f, filled, TIMEOUT);
            }
            To::Postgres => {
                wait_live(self.server, &self.name, TIMEOUT);
            }
        }
    }

    /// What the destination holds of `model`, whose columns are `columns`, by
    /// the first one, which must be its key.
    fn rows(&self, model: &str, columns: &str) -> Rows {
        match self.to {
            To::File => replay(&self.f.changes_path(), model).0,
            To::Postgres => {
                let copy = format!("{}.{model}", self.name);
                copy_rows(self.server, "slip_dest", &copy, columns)
            }
        }
    }

    /// What `query` gives on the source.
    fn source(&self, query: &str, columns: &str) -> Rows {
        let query = query.replace("{t}", &self.name);
        source_rows(self.server, &format!("({query}) q"), columns)
    }

    /// Waits until the destination holds of `model` what `query` gives on the
    /// source.
    fn wait_equal(&self, model: &str, query: &str, columns: &str) -> Rows {
        let expected = self.source(query, columns);
        wait_rows(|| self.rows(model, columns), &expected, TIMEOUT)
    }

    /// Stops a run that is meant to be going on still.
    fn stop(&self, running: Running) -> String {
        let out = running.stop();
        assert_no_secrets(&out);
        let stderr = String::from_utf8(out.stderr).unwrap();
        assert_eq!(out.status.code(), Some(0), "stderr: {stderr}");
        assert!(!stderr.contains("error:"), "{stderr}");
        wait_slot_inactive(self.server, &self.name);
        stderr
    }

    /// Waits for a run to end with an error, and gives that, from `error: ` on.
    fn error(&self, running: Running) -> String {
        let error = error_of(&running.wait(TIMEOUT));
        wait_slot_inactive(self.server, &self.name);
        error
    }

    /// How a message ends that says to start over, for a copy of `models`.
    fn start_over(&self, models: &[&str]) -> String {
        let Pipe { name, to, .. } = self;
        let destination = match to {
            To::File => self.f.move_aside(),
            To::Postgres => {
                let copies = models
                    .iter()
                    .map(|model| format!("{name}.{model}, {}, ", hidden(name, model)));
                format!(
                    "in the destination:\n    DROP TABLE IF EXISTS {}{name}._slip_stream_progress, {name}._slip_stream_copies, {name}._slip_stream_types;",
                    copies.collect::<String>()
                )
            }
        };
        format!("{}\n", self.f.start_over(&destination, name))
    }
}

/// Asserts exit code 1 and no secrets; returns stderr from `error: ` on.
fn error_of(out: &Output) -> String {
    assert_no_secrets(out);
    let stderr = String::from_utf8(out.stderr.clone()).unwrap();
    assert_eq!(out.status.code(), Some(1), "stderr: {stderr}");
    let at = stderr.find("error: ").unwrap_or_else(|| panic!("{stderr}"));
    stderr[at..].to_string()
}

/// The change file's lines after the fill's, one list for each commit marker.
fn transactions(f: &StreamFixture) -> Vec<Vec<String>> {
    let lines = complete_lines(&f.changes_path());
    let done = lines
        .iter()
        .position(|l| l.starts_with(r#"{"fill":"done""#));
    let mut found = Vec::new();
    let mut open = Vec::new();
    for line in &lines[done.expect("the fill is done") + 1..] {
        if line.starts_with(r#"{"commit":"#) {
            found.push(std::mem::take(&mut open));
        } else if !line.starts_with(r#"{"progress":"#) {
            open.push(line.clone());
        }
    }
    found
}

#[test]
fn rows_move_into_and_out_of_a_filter() {
    let pipe = Pipe::new(
        To::File,
        "mdl_filter",
        "create table {t} (id bigint primary key, n int)",
        "{t}",
        &[("kept", "select id, n * 2 as doubled from {t} where n > 0")],
    );
    let running = pipe.live();
    for change in [
        "insert into {t} values (1, -5)",
        "update {t} set n = 5 where id = 1",
        "update {t} set n = -1 where id = 1",
        "update {t} set n = -2 where id = 1",
        "insert into {t} values (2, 3)",
        "update {t} set id = 3 where id = 2",
        "delete from {t} where id = 3",
        // rows that never pass, and one that does only under its new key
        "insert into {t} values (4, -4)",
        "delete from {t} where id = 4",
        "insert into {t} values (5, -5)",
        "update {t} set id = 6, n = 6 where id = 5",
    ] {
        pipe.sql(change);
    }
    let commits = |lines: &[Value]| lines.iter().filter(|l| l.get("commit").is_some()).count();
    wait_for(&pipe.f, |lines| commits(lines) == 11, TIMEOUT);
    pipe.stop(running);

    let upsert = |id: i64, doubled: i64| {
        format!(
            r#"{{"model":"kept","op":"upsert","key":{{"id":{id}}},"row":{{"id":{id},"doubled":{doubled}}}}}"#
        )
    };
    let delete = |id: i64| format!(r#"{{"model":"kept","op":"delete","key":{{"id":{id}}}}}"#);
    assert_eq!(
        transactions(&pipe.f),
        [
            vec![],
            vec![upsert(1, 10)],
            vec![delete(1)],
            // it has left already
            vec![],
            vec![upsert(2, 6)],
            vec![delete(2), upsert(3, 6)],
            vec![delete(3)],
            vec![],
            vec![],
            vec![],
            vec![upsert(6, 12)],
        ]
    );
}

#[test]
fn several_models_over_two_tables_reach_postgres() {
    // each with its columns, the key first
    const MODELS: [(&str, &str, &str); 5] = [
        ("whole", "select * from {t}", "id, n, flag, note"),
        (
            "kept",
            "select id, note from {t} where flag and n > 0",
            "id, note",
        ),
        (
            "shaped",
            "select n * 2 as doubled, id as order_id, coalesce(n, 0) % 7 as bucket, \
             case when flag then note else 'none' end as label from {t}_b",
            "order_id, doubled, bucket, label",
        ),
        (
            "dbt",
            "with source as (select * from \"slip\".\"public\".\"{t}_b\"), \
             renamed as (select id as key, note, flag from source where n is not null) \
             select * from renamed where note is distinct from 'x'",
            "key, note, flag",
        ),
        ("nobody", "select id from {t}_b where false", "id"),
    ];
    let models = MODELS.map(|(name, sql, _)| (name, sql));
    let pipe = Pipe::new(
        To::Postgres,
        "mdl_several",
        "create table {t} (id bigint primary key, n int, flag boolean, note text);
         create table {t}_b (id bigint primary key, n int, flag boolean, note text);
         insert into {t} select g, g % 5 - 2, g % 3 = 0, 'a' || g from generate_series(1, 1500) g;
         insert into {t}_b select g, nullif(g % 9, 0), g % 2 = 0, nullif('x', repeat('x', g % 3))
           from generate_series(1, 20) g",
        "{t}, {t}_b",
        &models,
    );
    let equal = || {
        for (model, query, columns) in MODELS {
            pipe.wait_equal(model, query, columns);
        }
    };
    let running = pipe.live();
    equal();
    for change in [
        "update {t} set n = -n, flag = not flag where id < 40",
        "insert into {t}_b values (100, 5, true, 'x'), (101, null, null, null)",
        // both tables in one transaction, with keys that change
        "update {t} set id = id + 5000 where id < 10; update {t}_b set note = 'y' where note = 'x';
         delete from {t} where id between 100 and 200; update {t}_b set id = -id where id > 15",
        // one table is emptied while the other has changes pending
        "insert into {t} values (9000, 1, true, 'before'); insert into {t}_b values (9000, 1, true, 'gone');
         truncate {t}_b; insert into {t} values (9001, 1, true, 'after'); insert into {t}_b values (9001, 2, true, 'z')",
    ] {
        pipe.sql(change);
        equal();
    }
    let stderr = pipe.stop(running);
    assert!(
        stderr.contains(
            "\ninfo: source checks passed for public.mdl_several_p, public.mdl_several_p_b, publication mdl_several_p, slot mdl_several_p\n"
        ),
        "{stderr}"
    );
    // every row of both tables was read, once for all the models of each
    assert!(stderr.contains("\ninfo: read 1520 rows in "), "{stderr}");
    assert!(stderr.contains("\ninfo: wrote 1520 rows in "), "{stderr}");

    // the recorded source names no table
    let recorded = copy_rows(
        pipe.server,
        "slip_dest",
        "mdl_several_p._slip_stream_progress, jsonb_object_keys(source) name",
        "name",
    );
    let names: Vec<&String> = recorded.keys().collect();
    assert_eq!(names, ["database", "slot", "system_id"]);
}

/// Which of the copies `models` in `schema` have their names. One query on one
/// snapshot: `to_regclass` of each could see the commit that names them happen
/// between two of them.
fn named(copy: &mut ::postgres::Client, schema: &str, models: &[&str]) -> Vec<String> {
    copy.query(
        "select c.relname::text from pg_class c join pg_namespace n on n.oid = c.relnamespace \
         where n.nspname = $1 and c.relname = any($2) order by 1",
        &[&schema, &models],
    )
    .unwrap()
    .iter()
    .map(|row| row.get(0))
    .collect()
}

#[test]
fn all_models_go_live_in_one_commit() {
    const MODELS: [&str; 4] = ["a", "a_kept", "b", "b_kept"];
    let pipe = Pipe::new(
        To::Postgres,
        "mdl_live",
        "create table {t} (id bigint primary key, n int);
         create table {t}_b (id bigint primary key, n int);
         insert into {t} select g, g from generate_series(1, 3000) g;
         insert into {t}_b select g, g from generate_series(1, 3000) g",
        "{t}, {t}_b",
        &[
            ("a", "select id, n from {t}"),
            ("a_kept", "select id from {t} where n > 10"),
            ("b", "select id, n from {t}_b"),
            ("b_kept", "select id from {t}_b where n > 10"),
        ],
    );
    let (schema, server) = (pipe.name.clone(), pipe.server);
    let (looked, first_look) = mpsc::channel();
    let watcher = thread::spawn(move || {
        let mut copy = server.admin_db("slip_dest");
        let deadline = Instant::now() + TIMEOUT;
        let mut looked = Some(looked);
        loop {
            let found = named(&mut copy, &schema, &MODELS);
            if let Some(looked) = looked.take() {
                looked.send(found.len()).unwrap();
            }
            if found.len() == MODELS.len() {
                return;
            }
            assert!(found.is_empty(), "only some copies went live: {found:?}");
            assert!(Instant::now() < deadline, "no copy went live");
        }
    });
    assert_eq!(first_look.recv_timeout(TIMEOUT), Ok(0));
    let running = pipe.f.spawn();
    watcher.join().unwrap();
    // and it was one transaction that named them, however quick the watcher
    let xmins: i64 = server
        .admin_db("slip_dest")
        .query_one(
            "select count(distinct c.xmin::text) from pg_class c join pg_namespace n \
             on n.oid = c.relnamespace where n.nspname = $1 and c.relname = any($2)",
            &[&pipe.name, &&MODELS[..]],
        )
        .unwrap()
        .get(0);
    assert_eq!(xmins, 1);
    pipe.stop(running);
}

/// Amounts move while the two tables are read, one after the other, then while the changes
/// since then are applied, and then while the copies are written, which waits for a lock.
#[test]
fn an_amount_moved_between_tables_never_goes_missing() {
    const TOTAL: i64 = 2 * 100 * 1000;
    let pipe = Pipe::new(
        To::Postgres,
        "mdl_amount",
        "create table {t} (id bigint primary key, amount int not null);
         create table {t}_b (id bigint primary key, amount int not null);
         insert into {t} select g, 1000 from generate_series(1, 100) g;
         insert into {t}_b select g, 1000 from generate_series(1, 100) g",
        "{t}, {t}_b",
        &[
            ("a", "select id, amount from {t}"),
            ("b", "select id, amount from {t}_b"),
        ],
    );
    let (mut rng, _seed) = Rng::from_env();
    let name = pipe.name.clone();
    let transfers: Vec<String> = (0..2000)
        .map(|_| {
            let (mut from, mut to) = (name.clone(), format!("{name}_b"));
            if rng.one_in(2) {
                (from, to) = (to, from);
            }
            let (amount, x, y) = (rng.range(1, 50), rng.range(1, 100), rng.range(1, 100));
            format!(
                "begin;
                 update {from} set amount = amount - {amount} where id = {x};
                 update {to} set amount = amount + {amount} where id = {y};
                 commit"
            )
        })
        .collect();
    let mut transfers = transfers.iter();

    // hold the source, so that the destination's tables can be held before they are written
    let mut held = HeldReads::of(pipe.server, &format!("public.{name}"));
    let running = pipe.f.spawn();
    held.wait_for_the_fill(TIMEOUT);
    let first = hidden(&name, "a");
    let mut holder = pipe.server.admin_db("slip_dest");
    holder
        .batch_execute(&format!("begin; lock table {first} in share mode"))
        .unwrap();
    held.release();
    let mut watch = pipe.server.admin_db("slip_dest");
    let deadline = Instant::now() + TIMEOUT;
    while !watch
        .query_one(
            "select exists (select 1 from pg_locks where not granted \
             and relation = $1::text::regclass)",
            &[&first],
        )
        .unwrap()
        .get::<_, bool>(0)
    {
        assert!(Instant::now() < deadline, "nothing wrote to {first}");
        if let Some(transfer) = transfers.next() {
            pipe.sql(transfer);
        }
    }
    for transfer in transfers.by_ref().take(500) {
        pipe.sql(transfer);
    }
    assert!(named(&mut watch, &name, &["a", "b"]).is_empty());

    let done = AtomicBool::new(false);
    let (schema, server) = (name.clone(), pipe.server);
    let seen = thread::scope(|scope| {
        let watcher = scope.spawn(|| {
            let mut copy = server.admin_db("slip_dest");
            let deadline = Instant::now() + TIMEOUT;
            while named(&mut copy, &schema, &["a", "b"]).len() < 2 {
                assert!(Instant::now() < deadline, "no copy went live");
                thread::sleep(Duration::from_millis(1));
            }
            // each look is one statement, and so one snapshot
            let query = format!(
                "select (select sum(amount) from {schema}.a)::bigint, \
                 (select sum(amount) from {schema}.b)::bigint"
            );
            let mut seen = std::collections::BTreeSet::new();
            // the main thread tells it to end, unless that one panics
            let deadline = Instant::now() + 2 * TIMEOUT;
            loop {
                assert!(Instant::now() < deadline, "the watcher was not told to end");
                // read before the look, so that there is one after the end
                let last = done.load(Ordering::Relaxed);
                let row = copy.query_one(&query, &[]).unwrap();
                let (a, b): (i64, i64) = (row.get(0), row.get(1));
                assert_eq!(a + b, TOTAL, "a holds {a} and b holds {b}");
                seen.insert(a);
                if last {
                    return seen.len();
                }
            }
        });
        holder.batch_execute("rollback").unwrap();
        for transfer in transfers {
            pipe.sql(transfer);
        }
        // wait without panicking: the watcher must be told to end
        let equal = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            pipe.wait_equal("a", "select id, amount from {t}", "id, amount");
            pipe.wait_equal("b", "select id, amount from {t}_b", "id, amount");
        }));
        done.store(true, Ordering::Relaxed);
        let seen = watcher.join().unwrap();
        equal.unwrap_or_else(|panic| std::panic::resume_unwind(panic));
        seen
    });
    // the looks came while amounts were still moving
    assert!(seen > 1, "the watcher saw one state of a alone");
    pipe.stop(running);
}

#[test]
fn a_kill_in_the_second_tables_fill_does_not_read_the_first_again() {
    for to in BOTH {
        let pipe = Pipe::new(
            to,
            "mdl_kill_second",
            "create table {t} (id bigint primary key, n int);
             create table {t}_b (id bigint primary key, n int);
             insert into {t} select g, g % 5 from generate_series(1, 3000) g;
             insert into {t}_b select g, g % 7 from generate_series(1, 3000) g",
            "{t}, {t}_b",
            &[
                ("a", "select id, n from {t}"),
                ("a_kept", "select id from {t} where n > 2"),
                ("b", "select id, n * 2 as doubled from {t}_b"),
            ],
        );
        let mut held = HeldReads::of(pipe.server, &format!("public.{}_b", pipe.name));
        let running = pipe.f.spawn();
        held.wait_for_the_fill(TIMEOUT);
        // The end of the first table was the last save. After a second, a read
        // is followed by one, so the kill finds the second table's record.
        thread::sleep(Duration::from_secs(1));
        let mut held = held.release_one_read();
        held.wait_for_the_fill(TIMEOUT);
        running.kill();
        held.release();
        wait_slot_inactive(pipe.server, &pipe.name);
        if to == To::Postgres {
            wait_schema_unlocked(pipe.server, &pipe.name);
        }

        let running = pipe.live();
        for (model, query, columns) in [
            ("a", "select id, n from {t}", "id, n"),
            ("a_kept", "select id from {t} where n > 2", "id"),
            ("b", "select id, n * 2 as doubled from {t}_b", "id, doubled"),
        ] {
            pipe.wait_equal(model, query, columns);
        }
        let stderr = pipe.stop(running);
        let name = &pipe.name;
        assert!(
            stderr.contains(&format!(
                "info: reading the rows of public.{name}_b, table 2 of 2"
            )),
            "{to:?}: {stderr}"
        );
        assert!(!stderr.contains("table 1 of 2"), "{to:?}: {stderr}");
        // recorded: the first table's 3000 rows and one read of 1024 of the
        // second's, which leaves 3000 - 1024 to read
        assert!(
            stderr.contains("info: resuming the first copy after 4024 rows read\n"),
            "{to:?}: {stderr}"
        );
        for line in ["info: read 1976 rows in ", "info: wrote 6000 rows in "] {
            assert!(stderr.contains(line), "{to:?}: {stderr}");
        }
    }
}

/// The change file has one stream of lines, so a truncate there must not reach
/// another model's rows either.
#[test]
fn a_truncate_empties_the_models_of_its_table_only() {
    for to in BOTH {
        let pipe = Pipe::new(
            to,
            "mdl_truncate",
            "create table {t} (id bigint primary key);
             create table {t}_b (id bigint primary key);
             insert into {t} values (1); insert into {t}_b values (1)",
            "{t}, {t}_b",
            &[
                ("a", "select id from {t}"),
                ("b", "select id from {t}_b"),
                ("b_too", "select id from {t}_b"),
            ],
        );
        let running = pipe.live();
        pipe.sql(
            "insert into {t} values (2); insert into {t}_b values (2); truncate {t}_b;
             insert into {t} values (3); insert into {t}_b values (3)",
        );
        assert_eq!(pipe.wait_equal("a", "select id from {t}", "id").len(), 3);
        for model in ["b", "b_too"] {
            let rows = pipe.wait_equal(model, "select id from {t}_b", "id");
            assert_eq!(rows.len(), 1, "{to:?} {model}");
        }
        pipe.stop(running);
    }
}

#[test]
fn tables_of_one_name_in_two_schemas_stay_apart() {
    for to in BOTH {
        let pipe = Pipe::new(
            to,
            "mdl_o",
            // the same ids, with other values, and the columns the other way round
            "create schema {t}2;
             create table {t} (id bigint primary key, n int);
             create table {t}2.{t} (n int, id bigint primary key);
             insert into {t} values (1, 10), (2, 20);
             insert into {t}2.{t} values (-1, 1), (-3, 3)",
            "{t}, {t}2.{t}",
            &[
                ("here", "select id, n from {t}"),
                ("there", "select id, n from {t}2.{t}"),
            ],
        );
        let equal = |rows: [usize; 2]| {
            let here = pipe.wait_equal("here", "select id, n from {t}", "id, n");
            let there = pipe.wait_equal("there", "select id, n from {t}2.{t}", "id, n");
            assert_eq!([here.len(), there.len()], rows, "{to:?}");
        };
        let running = pipe.live();
        equal([2, 2]);
        pipe.sql(
            "insert into {t} values (3, 30), (4, 40); insert into {t}2.{t} values (-4, 4);
             update {t} set n = 11 where id = 1; delete from {t}2.{t} where id = 1",
        );
        equal([4, 2]);
        pipe.sql("truncate {t}2.{t}");
        equal([4, 0]);
        pipe.stop(running);
    }
}

#[test]
fn a_filter_that_keeps_nothing_still_fills_resumes_and_goes_live() {
    let pipe = Pipe::new(
        To::Postgres,
        "mdl_nothing",
        "create table {t} (id bigint primary key, n int);
         insert into {t} select g, g from generate_series(1, 5000) g",
        "{t}",
        &[("nothing", "select id from {t} where n < 0")],
    );
    let table = format!("public.{}", pipe.name);
    let mut held = HeldReads::of(pipe.server, &table);
    let running = pipe.f.spawn();
    held.wait_for_the_fill(TIMEOUT);
    let mut held = held.release_one_read();
    held.wait_for_the_fill(TIMEOUT);
    let stderr = pipe.stop(running);
    assert!(
        stderr.ends_with("\ninfo: stopped during the first copy; the next start resumes it\n"),
        "{stderr}"
    );
    assert!(!progress(pipe.server, &pipe.name).unwrap().live);
    held.release();

    let running = pipe.live();
    assert!(pipe.rows("nothing", "id").is_empty());
    // and the first row it keeps arrives
    pipe.sql("update {t} set n = -1 where id = 7");
    let rows = pipe.wait_equal("nothing", "select id from {t} where n < 0", "id");
    assert_eq!(rows.len(), 1);
    let stderr = pipe.stop(running);
    assert!(
        stderr.contains("\ninfo: resuming the first copy after 1024 rows read\n"),
        "{stderr}"
    );
    assert!(stderr.contains("\ninfo: read 3976 rows in "), "{stderr}");
    // the ones that no model keeps, too
    assert!(stderr.contains("\ninfo: wrote 5000 rows in "), "{stderr}");
}

#[test]
fn a_generated_column_nothing_publishes_is_refused() {
    let mut pipe = Pipe::new(
        To::File,
        "mdl_generated",
        "create table {t} (id bigint primary key, n int,
           twice int generated always as (n * 2) stored);
         insert into {t} (id, n) values (1, 5)",
        "{t}",
        &[
            ("by_name", "select id,\n  twice + 1 as more\nfrom {t}"),
            ("by_filter", "select id, n from {t} where\ntwice > 0"),
            ("star", "select\n*\nfrom {t}"),
        ],
    );
    let version = pipe.server.version_num;
    let models = pipe.f.path("models").display().to_string();
    let mut why = "`twice` is a generated column that publication mdl_generated_f does not publish; leave it out"
        .to_string();
    let mut leave_out = why.clone();
    if version >= 180000 {
        why += ", or publish it: ALTER PUBLICATION mdl_generated_f SET (publish_generated_columns = stored)";
    }
    assert_eq!(
        error_of(&pipe.f.run_binary(TIMEOUT)),
        format!(
            "error: 3 models have problems\n  {models}/by_filter.sql line 2: {why}\n  {models}/by_name.sql line 2: {why}\n  {models}/star.sql line 2: {why}\n"
        )
    );

    // it is in the CTE's `*`, and nothing takes it from there
    let unused = "with s as (select * from {t}) select id, n from s where n > 0";
    pipe.with_models(&[("unused", unused)]);
    let running = pipe.live();
    pipe.sql("insert into {t} (id, n) values (2, 6), (3, -6)");
    assert_eq!(pipe.wait_equal("unused", unused, "id, n").len(), 2);
    pipe.stop(running);

    // The step publishes it, on servers that can.
    if version >= 180000 {
        pipe.sql("alter publication {t} set (publish_generated_columns = stored)");
        pipe.sql("alter table {t} add never int generated always as (n * 3) virtual");
        pipe.with_models(&[("all_of_it", "select * from {t}")]);
        leave_out = leave_out.replace("twice", "never");
        assert_eq!(
            error_of(&pipe.f.run_binary(TIMEOUT)),
            format!("error: 1 model has problems\n  {models}/all_of_it.sql line 1: {leave_out}\n")
        );
    }
}

/// From Postgres 18 a publication can publish stored generated columns, and a
/// model then computes with one like any other.
#[test]
fn a_published_generated_column_is_followed() {
    let pipe_setup = "create table {t} (id bigint primary key, n int,
           twice int generated always as (n * 2) stored);
         insert into {t} (id, n) values (1, 5), (2, -5)";
    if PgServer::shared().version_num < 180000 {
        return;
    }
    let query = "select id, twice + 1 as more from {t} where twice > 0";
    let pipe = Pipe::new(
        To::Postgres,
        "mdl_published",
        pipe_setup,
        "{t} with (publish_generated_columns = stored)",
        &[("m", query)],
    );
    let running = pipe.live();
    assert_eq!(pipe.wait_equal("m", query, "id, more").len(), 1);
    pipe.sql("update {t} set n = -n; insert into {t} (id, n) values (3, 1)");
    assert_eq!(pipe.wait_equal("m", query, "id, more").len(), 2);
    pipe.stop(running);
}

#[test]
fn a_restart_with_other_models_is_refused_and_names_them() {
    for to in BOTH {
        let made = [
            ("edited", "select id, n from {t} where n > 0"),
            ("gone", "select id from {t}"),
            ("same", "select id, n + 1 as more from {t}"),
        ];
        let mut pipe = Pipe::new(
            to,
            "mdl_restart",
            "create table {t} (id bigint primary key, n int); insert into {t} values (1, 5)",
            "{t}",
            &made,
        );
        let running = pipe.live();
        pipe.stop(running);

        pipe.with_models(&[
            ("edited", "select id, n from {t} where n >= 0"),
            ("new", "select id from {t}"),
            ("same", "select id, n + 1 as more from {t}"),
        ]);
        let place = match to {
            To::File => pipe.f.changes_path().display().to_string(),
            To::Postgres => format!("schema {}", pipe.name),
        };
        assert_eq!(
            pipe.error(pipe.f.spawn()),
            format!(
                "error: the models are not the ones the copies in {place} were made from:\n  edited: edited\n  added: new\n  removed: gone\n  Put the model files back as they were, or start over.{}",
                pipe.start_over(&["edited", "gone", "same"])
            ),
            "{to:?}"
        );

        // the same models, written another way
        pipe.with_models(&[
            (
                "edited",
                "-- what is in stock\nSELECT ID,\n  N\nFROM {t} /* all of it */\nWHERE N > 0;\n",
            ),
            ("gone", "select id from public.{t}"),
            ("same", "select {t}.id, (n + 1) AS more from {t}"),
        ]);
        let running = pipe.f.spawn();
        pipe.sql("insert into {t} values (2, 6), (3, -6)");
        for ((model, query), columns) in made.into_iter().zip(["id, n", "id", "id, more"]) {
            pipe.wait_equal(model, query, columns);
        }
        let stderr = pipe.stop(running);
        assert!(stderr.contains("\ninfo: resuming after "), "{stderr}");
    }
}

/// The copy has no trace of a column its model only filters by, so what it holds
/// looks as it did.
#[test]
fn a_filter_column_retyped_while_stopped_is_refused() {
    for to in BOTH {
        let pipe = Pipe::new(
            to,
            "mdl_retyped",
            "create table {t} (id bigint primary key, n int); insert into {t} values (1, 5), (2, -5)",
            "{t}",
            &[("kept", "select id from {t} where n > 0")],
        );
        let running = pipe.live();
        pipe.stop(running);
        pipe.sql("alter table {t} alter column n type bigint using -n");
        assert_eq!(
            pipe.error(pipe.f.spawn()),
            format!(
                "error: public.{} changed on the source since the copies were made: column `n` was integer and is now bigint. The copies may hold rows that no longer match.{}",
                pipe.name,
                pipe.start_over(&["kept"])
            ),
            "{to:?}"
        );
    }
}

#[test]
fn a_guarded_division_keeps_running() {
    for to in BOTH {
        let models = [
            ("filter", "select id, 10 / n as x from {t} where n <> 0"),
            ("after", "select id from {t} where 10 / n > 1 and n <> 0"),
            ("inside", "select id, 10 / nullif(n, 0) as x from {t}"),
        ];
        let pipe = Pipe::new(
            to,
            "mdl_guarded",
            "create table {t} (id bigint primary key, n int);
             insert into {t} values (1, 5), (2, 0), (3, null)",
            "{t}",
            &models,
        );
        let running = pipe.live();
        pipe.sql("insert into {t} values (77123, 0), (4, 3); update {t} set n = 0 where id = 1");
        pipe.sql("update {t} set n = 2 where id = 2");
        for ((model, query), columns) in models.into_iter().zip(["id, x", "id", "id, x"]) {
            // slip-stream's reading of the second one, which Postgres plans
            // its own way
            let query = query.replace("10 / n > 1 and n <> 0", "10 / nullif(n, 0) > 1");
            pipe.wait_equal(model, &query, columns);
        }
        pipe.stop(running);
    }
}

#[test]
fn an_unguarded_one_stops_without_the_value() {
    for to in BOTH {
        let pipe = Pipe::new(
            to,
            "mdl_unguarded",
            "create table {t} (id bigint primary key, n int); insert into {t} values (1, 5)",
            "{t}",
            &[
                ("fine", "select id, n from {t}"),
                ("tenths", "select id, 10 / n as x from {t}"),
            ],
        );
        let running = pipe.live();
        pipe.sql("insert into {t} values (2, 2)");
        let before = pipe.wait_equal("tenths", "select id, 10 / n as x from {t}", "id, x");
        let fine = pipe.wait_equal("fine", "select * from {t}", "id, n");
        // more than a batch before the row, so that some of it goes to the
        // destination before the commit
        pipe.sql(
            "insert into {t} select g, 1 from generate_series(10, 2000) g;
             insert into {t} values (77123, 0); insert into {t} values (3, 1)",
        );
        let stderr = pipe.error(running);
        let end = stderr
            .split_once("in the transaction that ends at ")
            .and_then(|(_, rest)| rest.split_once(". "))
            .unwrap_or_else(|| panic!("{stderr}"))
            .0;
        let expected = format!(
            "error: model tenths cannot compute `x` for a row of public.{}: division by zero, in the transaction that ends at {end}. A restart meets the same row again. Make the model guard against it, for example with a / nullif(b, 0), or fix the row on the source. Then start over.{}",
            pipe.name,
            pipe.start_over(&["fine", "tenths"])
        );
        assert_eq!(stderr, expected, "{to:?}");
        assert!(!stderr.contains("77123"), "{stderr}");

        // a second start stops the same way, and nothing of the transaction is
        // there after either
        let holds = || {
            assert_eq!(pipe.rows("tenths", "id, x"), before, "{to:?}");
            assert_eq!(pipe.rows("fine", "id, n"), fine, "{to:?}");
        };
        holds();
        assert_eq!(pipe.error(pipe.f.spawn()), expected, "{to:?}");
        holds();
    }
}

/// Nobody could read the version with 0 on the source.
#[test]
fn a_row_fixed_in_its_transaction_keeps_running() {
    let query = "select id, 10 / n as x from {t}";
    let pipe = Pipe::new(
        To::File,
        "mdl_fixed",
        "create table {t} (id bigint primary key, n int)",
        "{t}",
        &[("tenths", query)],
    );
    let running = pipe.live();
    pipe.sql("insert into {t} values (1, 0); update {t} set n = 5 where id = 1");
    let rows = pipe.wait_equal("tenths", query, "id, x");
    assert_eq!(rows["1"], [Some("1".to_string()), Some("2".to_string())]);
    pipe.stop(running);
    assert_eq!(
        transactions(&pipe.f),
        [[r#"{"model":"tenths","op":"upsert","key":{"id":1},"row":{"id":1,"x":2}}"#]]
    );
}

/// The old row of `REPLICA IDENTITY FULL` has every column, and the plan reads
/// only some, with one it does not read between them.
#[test]
fn a_full_old_row_fills_in_large_values_for_a_narrower_model() {
    let query = "select id, note, n from {t}";
    for to in BOTH {
        let pipe = Pipe::new(
            to,
            "mdl_narrow",
            "create table {t} (id bigint primary key, unread text, note text, other text, n int);
             alter table {t} replica identity full;
             alter table {t} alter unread set storage external, alter note set storage external;
             insert into {t} values (1, repeat('u', 5000), repeat('n', 5000), 'o', 1)",
            "{t}",
            &[("m", query)],
        );
        let running = pipe.live();
        for change in [
            // both large values are left out of the new row
            "update {t} set n = 2",
            // only the unread one
            "update {t} set note = repeat('m', 5000)",
            // with a new key
            "update {t} set id = 2, n = 3",
            "update {t} set unread = 'short', other = null",
        ] {
            pipe.sql(change);
            assert_eq!(pipe.wait_equal("m", query, "id, note, n").len(), 1);
        }
        pipe.stop(running);
    }
}

#[test]
fn keys_from_an_index_and_of_several_columns_are_followed_as_they_change() {
    let pipe = Pipe::new(
        To::Postgres,
        "mdl_keys",
        // the index's column is not the table's primary key, and the pair's
        // order is not the table's
        "create table {t} (id int primary key, n int, ref int not null);
         create unique index {t}_ref on {t} (ref);
         alter table {t} replica identity using index {t}_ref;
         create table {t}_b (n int, code int, region int, primary key (region, code));
         insert into {t} values (1, 10, 101), (2, 20, 102), (3, 30, 103);
         insert into {t}_b values (1, 1, 1), (2, 2, 1), (3, 1, 2), (4, 11, 1), (5, 1, 11)",
        "{t}, {t}_b",
        &[
            ("by_index", "select ref, n from {t}"),
            ("by_pair", "select code, n, region from {t}_b"),
        ],
    );
    let equal = || {
        pipe.wait_equal("by_index", "select ref, n from {t}", "ref, n");
        // rows are told apart by their first column, so it holds the whole key
        let columns = "region || '/' || code, region, code, n";
        pipe.wait_equal("by_pair", "select * from {t}_b", columns);
    };
    let running = pipe.live();
    equal();
    for change in [
        "insert into {t} values (4, 40, 104); insert into {t}_b values (6, 2, 2)",
        "update {t} set n = n + 1; update {t}_b set n = n + 1",
        // the key changes, and in the first the primary key too
        "update {t} set ref = ref + 100, id = id + 10 where ref < 103",
        "update {t} set id = id + 100",
        "update {t}_b set code = code + 100 where region = 1; update {t}_b set region = 7 where region = 2",
        "delete from {t} where ref = 201; delete from {t}_b where region = 1 and code = 101",
    ] {
        pipe.sql(change);
        equal();
    }
    pipe.stop(running);
}

/// R6 for column `a` of the pipeline's table.
fn r6(pipe: &Pipe) -> String {
    let name = &pipe.name;
    format!(
        "error: public.{name}: column a, which a model reads, was added, dropped, renamed, or given another type, and slot {name} holds changes from before and after that. slip-stream follows column changes from slice 4.7.{}",
        pipe.start_over(&["m"])
    )
}

/// A migration to a new column that takes the old one's name. The stream names
/// columns and their types, and both stay as they were.
#[test]
fn a_read_column_replaced_while_running_is_r6() {
    let query = "select id, a from {t}";
    for to in BOTH {
        let pipe = Pipe::new(
            to,
            "mdl_replaced",
            "create table {t} (id bigint primary key, a int, z int); insert into {t} values (1, 5)",
            "{t}",
            &[("m", query)],
        );
        let running = pipe.live();
        // another column nobody reads is no reason to stop
        pipe.sql("alter table {t} add a_new int");
        pipe.sql("update {t} set a_new = -a");
        pipe.sql("insert into {t} values (2, 6, 0, -6)");
        let before = pipe.wait_equal("m", query, "id, a");
        assert_eq!(before.len(), 2);

        pipe.sql("alter table {t} drop a");
        pipe.sql("alter table {t} rename a_new to a");
        pipe.sql("insert into {t} values (3, 0, -7)");
        assert_eq!(pipe.error(running), r6(&pipe), "{to:?}");
        assert_eq!(pipe.rows("m", "id, a"), before, "{to:?}");
    }
}

/// The same with nothing written in between, and the column the table's last:
/// then Postgres describes the table after it exactly as it did before.
#[test]
fn a_read_column_replaced_by_one_that_looks_the_same_is_r6() {
    let query = "select id, a from {t}";
    for to in BOTH {
        let pipe = Pipe::new(
            to,
            "mdl_alike",
            "create table {t} (id bigint primary key, a int); insert into {t} values (1, 5)",
            "{t}",
            &[("m", query)],
        );
        let running = pipe.live();
        pipe.sql("insert into {t} values (2, 6)");
        let before = pipe.wait_equal("m", query, "id, a");
        pipe.sql(
            "alter table {t} add a_new int default 7; alter table {t} drop a;
             alter table {t} rename a_new to a",
        );
        pipe.sql("insert into {t} values (3, 8)");
        assert_eq!(pipe.error(running), r6(&pipe), "{to:?}");
        assert_eq!(pipe.rows("m", "id, a"), before, "{to:?}");
    }
}

#[test]
fn a_read_and_an_unread_column_that_swap_names_while_running_are_r6() {
    let query = "select id, a from {t}";
    for to in BOTH {
        let pipe = Pipe::new(
            to,
            "mdl_swapped",
            "create table {t} (id bigint primary key, a int, b int); insert into {t} values (1, 5, 50)",
            "{t}",
            &[("m", query)],
        );
        let running = pipe.live();
        pipe.sql("insert into {t} values (2, 6, 60)");
        let before = pipe.wait_equal("m", query, "id, a");
        pipe.sql(
            "alter table {t} rename a to spare; alter table {t} rename b to a;
             alter table {t} rename spare to b; insert into {t} values (3, 70, 7)",
        );
        assert_eq!(pipe.error(running), r6(&pipe), "{to:?}");
        assert_eq!(pipe.rows("m", "id, a"), before, "{to:?}");
    }
}

#[test]
fn an_unread_column_replaced_while_running_does_nothing() {
    let query = "select id, n from {t}";
    for to in BOTH {
        let pipe = Pipe::new(
            to,
            "mdl_unread",
            "create table {t} (id bigint primary key, a int, n int, b int);
             insert into {t} values (1, 5, 10, 50)",
            "{t}",
            &[("m", query)],
        );
        let running = pipe.live();
        for change in [
            "alter table {t} add a_new int",
            "update {t} set a_new = -a, n = 11",
            "alter table {t} drop a; alter table {t} rename a_new to a",
            "insert into {t} (id, a, n) values (2, 1, 20)",
            "alter table {t} rename a to spare; alter table {t} rename b to a;
             alter table {t} rename spare to b; insert into {t} (id, a, n) values (3, 1, 30)",
        ] {
            pipe.sql(change);
            pipe.wait_equal("m", query, "id, n");
        }
        assert_eq!(pipe.rows("m", "id, n").len(), 3);
        pipe.stop(running);

        // nor does it matter to the next start
        let running = pipe.f.spawn();
        pipe.sql("delete from {t} where id = 1");
        pipe.wait_equal("m", query, "id, n");
        pipe.stop(running);
    }
}

/// R4 for the pipeline's table, whose key was `(id)` and is now `now`.
fn r4(pipe: &Pipe, now: &str) -> String {
    let name = &pipe.name;
    format!(
        "error: public.{name}: its key was (id) and is now {now}, and slot {name} holds changes from before and after that. slip-stream cannot follow a change of a table's key.{}",
        pipe.start_over(&["m"])
    )
}

/// With `FULL`, Postgres flags every column as the replica identity's, so its
/// messages say nothing of a primary key that changed; without it, they say
/// nothing of one that grew. The copy would keep one of the two rows with id 2.
#[test]
fn another_primary_key_while_running_is_r4() {
    let query = "select id, region, n from {t}";
    for to in BOTH {
        for (name, identity) in [("mdl_key_full", "full"), ("mdl_key_default", "default")] {
            let pipe = Pipe::new(
                to,
                name,
                &format!(
                    "create table {{t}} (id bigint primary key, region int not null, n int);
                     alter table {{t}} replica identity {identity};
                     insert into {{t}} values (1, 1, 10)"
                ),
                "{t}",
                &[("m", query)],
            );
            let running = pipe.live();
            pipe.sql("insert into {t} values (2, 1, 20)");
            let before = pipe.wait_equal("m", query, "id, region, n");
            assert_eq!(before.len(), 2);
            pipe.sql(
                "alter table {t} drop constraint {t}_pkey, add primary key (id, region);
                 insert into {t} values (2, 2, 21)",
            );
            assert_eq!(
                pipe.error(running),
                r4(&pipe, "(id, region)"),
                "{to:?} {name}"
            );
            let after = pipe.rows("m", "id, region, n");
            assert_eq!(after, before, "{to:?} {name}");

            let again = pipe.error(pipe.f.spawn());
            let expected = format!(
                "error: public.{} changed on the source since the copies were made: its key was (id) and is now (id, region). ",
                pipe.name
            );
            assert!(again.starts_with(&expected), "{to:?}: {again}");
        }
    }
}

/// Postgres describes the table again after each of these, and its key is still
/// the same one.
#[test]
fn a_key_index_made_again_while_running_does_nothing() {
    let query = "select id, n from {t}";
    for to in BOTH {
        for (name, identity) in [
            ("mdl_rekey_full", "full"),
            ("mdl_rekey_default", "default"),
            ("mdl_rekey_index", "using index {t}_ref"),
        ] {
            let pipe = Pipe::new(
                to,
                name,
                &format!(
                    "create table {{t}} (id bigint primary key, n int);
                     create unique index {{t}}_ref on {{t}} (id);
                     alter table {{t}} replica identity {identity};
                     insert into {{t}} values (1, 10)"
                ),
                "{t}",
                &[("m", query)],
            );
            let running = pipe.live();
            for (i, change) in [
                "reindex table {t}",
                "reindex table concurrently {t}",
                "alter index {t}_ref rename to {t}_other",
                "alter table {t} drop constraint {t}_pkey, add primary key (id)",
                "create unique index {t}_new on {t} (id) include (n);
                 alter table {t} drop constraint {t}_pkey, add constraint {t}_pk primary key using index {t}_new",
            ]
            .into_iter()
            .enumerate()
            {
                pipe.sql(change);
                pipe.sql(&format!("insert into {{t}} values ({}, {i})", i + 2));
                pipe.sql("update {t} set n = n + 1");
                pipe.wait_equal("m", query, "id, n");
            }
            pipe.stop(running);
            // nor does it matter to the next start
            let running = pipe.f.spawn();
            pipe.sql("delete from {t} where id = 1");
            assert_eq!(pipe.wait_equal("m", query, "id, n").len(), 5);
            pipe.stop(running);
        }
    }
}

/// R7 for the pipeline's table.
fn r7(pipe: &Pipe) -> String {
    let name = &pipe.name;
    format!(
        "error: public.{name}: it was renamed, or another table took its name, and slot {name} holds changes from before and after that. slip-stream cannot follow that.{}",
        pipe.start_over(&["m"])
    )
}

/// A migration to a new table that takes the old one's name. Every change from
/// then on is another table's, and the copy would go stale without a word.
#[test]
fn a_table_replaced_by_another_while_running_is_r7() {
    let query = "select id, n from {t}";
    for to in BOTH {
        for (name, change) in [
            ("mdl_taken", "insert into {t} values (3, 30)"),
            // a last change to the old table is enough too
            ("mdl_given_up", "insert into {t}_old values (3, 30)"),
        ] {
            let pipe = Pipe::new(
                to,
                name,
                "create table {t} (id bigint primary key, n int); insert into {t} values (1, 10);
                 create table {t}_new (id bigint primary key, n int)",
                "{t}, {t}_new",
                &[("m", query)],
            );
            let running = pipe.live();
            pipe.sql("insert into {t} values (2, 20)");
            // what the other table gets before it has the name is ignored
            pipe.sql("insert into {t}_new select id, -n from {t}");
            let before = pipe.wait_equal("m", query, "id, n");
            pipe.sql("alter table {t} rename to {t}_old; alter table {t}_new rename to {t}");
            pipe.sql(change);
            assert_eq!(pipe.error(running), r7(&pipe), "{to:?} {name}");
            assert_eq!(pipe.rows("m", "id, n"), before, "{to:?} {name}");
        }
    }
}

/// The first copy reads by name, for hours at times. What is replaced meanwhile is read
/// on without a word, and if no row changes after that, the stream has nothing to
/// tell either.
#[test]
fn what_is_replaced_while_it_is_read_stops_the_run_before_the_copies_are_written() {
    let changes = [
        (
            "mdl_fill_column",
            "alter table {t} add a_new int default 7; alter table {t} drop a;
             alter table {t} rename a_new to a",
            r6 as fn(&Pipe) -> String,
            "column `a` was replaced by another column of that name",
        ),
        (
            "mdl_fill_type",
            "alter table {t} alter a type bigint using -a",
            r6,
            "column `a` was integer and is now bigint",
        ),
        (
            "mdl_fill_key",
            "alter table {t} drop constraint {t}_pkey, add primary key (id, a)",
            |pipe| r4(pipe, "(id, a)"),
            "its key was (id) and is now (id, a)",
        ),
        (
            "mdl_fill_table",
            "alter table {t} rename to {t}_old; alter table {t}_new rename to {t}",
            r7,
            "it was dropped and created again",
        ),
    ];
    for to in BOTH {
        for (name, change, error, refused) in changes {
            let pipe = Pipe::new(
                to,
                name,
                "create table {t} (id bigint primary key, a int);
                 insert into {t} select g, g from generate_series(1, 5000) g;
                 create table {t}_new (id bigint primary key, a int);
                 insert into {t}_new select g, -g from generate_series(1, 5000) g",
                "{t}, {t}_new",
                &[("m", "select id, a from {t}")],
            );
            let alone = one_at_a_time();
            let mut held = HeldReads::of(pipe.server, &format!("public.{}", pipe.name));
            let running = pipe.f.spawn();
            held.wait_for_the_fill(TIMEOUT);
            held.release_to(&change.replace("{t}", &pipe.name));
            drop(alone);
            assert_eq!(pipe.error(running), error(&pipe), "{to:?} {name}");
            match to {
                To::File => {
                    let lines = complete_lines(&pipe.f.changes_path());
                    assert_eq!(lines, Vec::<String>::new(), "{name}");
                }
                To::Postgres => {
                    let progress = progress(pipe.server, &pipe.name).unwrap();
                    assert!(!progress.live, "{name}");
                    assert_eq!(progress.fill_flush, 0, "{name}");
                }
            }
            let again = pipe.error(pipe.f.spawn());
            let expected = format!(
                "error: public.{} changed on the source since the copies were made: {refused}. ",
                pipe.name
            );
            assert!(again.starts_with(&expected), "{to:?}: {again}");
        }
    }
}

// What Postgres reads each model as, asked before anything is written.

/// Our parser reads all of these, and Postgres none.
#[test]
fn what_only_postgres_refuses_is_reported_with_its_line() {
    let refused = [
        (
            "a_equals",
            "select id,\n  n = 1 = true as x from {t}",
            2,
            r#"syntax error at or near "=""#,
        ),
        (
            "b_cte_twice",
            "with x as (select id from {t}),\n  x as (select id from {t}) select id from x",
            2,
            r#"WITH query name "x" specified more than once"#,
        ),
        (
            "c_alias_twice",
            "select a as id,\n  b from {t} o(a, a, b)",
            1,
            r#"column reference "a" is ambiguous"#,
        ),
        (
            "d_less_less",
            "select id,\n  n < 1 < true as x from {t}",
            2,
            r#"syntax error at or near "<""#,
        ),
        (
            "e_not_null",
            "select id,\n  n not null as x from {t}",
            2,
            r#"syntax error at or near "null""#,
        ),
        // Postgres reads `!=-` as one operator
        (
            "f_not_equal_minus",
            "select id,\n  n!=-1 as x from {t}",
            2,
            "operator does not exist: integer !=- integer",
        ),
        // the line is counted in characters, and these take more than one byte
        (
            "g_after_two_bytes",
            "-- ééééééééééééé\nselect id, n = 1 = true as x\nfrom {t}\n-- the end",
            2,
            r#"syntax error at or near "=""#,
        ),
    ];
    let models = refused.map(|(name, sql, _, _)| (name, sql));
    let pipe = Pipe::new(
        To::File,
        "mdl_pg_refuses",
        "create table {t} (id bigint primary key, n int, flag boolean)",
        "{t}",
        &models,
    );
    let folder = pipe.f.path("models").display().to_string();
    let mut expected = "error: 7 models have problems\n".to_string();
    for (name, _, line, message) in refused {
        expected += &format!("  {folder}/{name}.sql line {line}: Postgres refuses it: {message}\n");
    }
    assert_eq!(error_of(&pipe.f.run_binary(TIMEOUT)), expected);
    // nothing was written
    assert_eq!(
        std::fs::read_to_string(pipe.f.changes_path()).unwrap_or_default(),
        ""
    );
}

/// The server cannot store the character, not even in a comment.
#[test]
fn a_character_the_servers_encoding_lacks_is_the_models_problem() {
    let server = PgServer::start(&["--encoding=LATIN1", "--locale=C"], &[]);
    let name = "mdl_latin1";
    sql(
        &server,
        &format!(
            "create table {name} (id bigint primary key); create publication {name} for table {name}"
        ),
    );
    let _slot = Slot::logical(&server, name);
    let mut f = StreamFixture::new(&server, name, name, name);
    let fine = format!("select id from {name}");
    let euro = format!("select id from {name}\n-- in €");
    f.with_models(&[("fine", &fine), ("priced", &euro)]);
    let folder = f.path("models").display().to_string();
    assert_eq!(
        error_of(&f.run_binary(TIMEOUT)),
        format!(
            "error: 1 model has problems\n  {folder}/priced.sql line 1: Postgres refuses it: character with byte sequence 0xe2 0x82 0xac in encoding \"UTF8\" has no equivalent in encoding \"LATIN1\"\n"
        )
    );
}

/// Logs the pipeline in as a role of its own, with `settings` set on it.
fn as_own_role(pipe: &mut Pipe, settings: &[&str]) {
    let role = format!("{}_role", pipe.name);
    pipe.sql(&format!(
        "create role {role} login replication password '{}';
         grant select on {{t}} to {role}",
        support::pg::PG_PASSWORD
    ));
    for setting in settings {
        pipe.sql(&format!("alter role {role} set {setting}"));
    }
    pipe.f
        .replace("user = \"postgres\"", &format!("user = \"{role}\""));
}

/// Holds `pipe`'s table locked against every read while it runs, and gives the
/// error the run ends with.
fn error_while_locked(pipe: &Pipe) -> String {
    let mut other = pipe.server.admin();
    let mut locked = other.transaction().unwrap();
    locked
        .batch_execute(&format!(
            "lock table {} in access exclusive mode",
            pipe.name
        ))
        .unwrap();
    error_of(&pipe.f.run_binary(TIMEOUT))
}

#[test]
fn a_table_that_stays_locked_is_s25() {
    let pipe = Pipe::new(
        To::File,
        "mdl_locked",
        "create table {t} (id bigint primary key)",
        "{t}",
        &[("m", "select id from {t}")],
    );
    let error = error_while_locked(&pipe);
    let expected = format!(
        "error: model m: another session holds a lock on public.{name}, as ALTER TABLE and TRUNCATE do, so Postgres could not say what the model means within 10 s. Wait until that session is done. To see which session it is and what it runs, on the source:\n  SELECT a.pid, a.application_name, a.state, a.wait_event, l.mode, l.granted, a.query FROM pg_catalog.pg_locks l JOIN pg_catalog.pg_stat_activity a USING (pid) WHERE l.relation = 'public.{name}'::regclass;\n",
        name = pipe.name
    );
    assert!(error.starts_with(&expected), "{error}");
}

#[test]
fn a_failure_that_is_not_the_models_is_not_reported_as_its_problem() {
    let mut pipe = Pipe::new(
        To::File,
        "mdl_cancelled",
        "create table {t} (id bigint primary key)",
        "{t}",
        &[("m", "select id from {t}")],
    );
    // shorter than slip-stream waits for the lock
    as_own_role(&mut pipe, &["statement_timeout = '2s'"]);
    assert_eq!(
        error_while_locked(&pipe),
        "error: cannot check the models: server error: canceling statement due to statement timeout (SQLSTATE 57014)\n"
    );
}

/// The model means `public`'s table, whatever the role would find by its name.
#[test]
fn the_roles_own_search_path_does_not_matter() {
    let query = "select id, n from {t}";
    let mut pipe = Pipe::new(
        To::File,
        "mdl_path",
        "create schema {t}_other;
         create table {t}_other.{t} (id int, n text);
         create table {t} (id bigint primary key, n int);
         insert into {t} values (1, 5)",
        "{t}",
        &[("m", query)],
    );
    let other = format!("search_path = {}_other", pipe.name);
    let schema = format!("grant usage on schema {}_other to public", pipe.name);
    pipe.sql(&schema);
    as_own_role(&mut pipe, &[&other]);
    let running = pipe.live();
    pipe.sql("insert into {t} values (2, 6)");
    assert_eq!(pipe.wait_equal("m", query, "id, n").len(), 2);
    pipe.stop(running);
}

#[test]
fn computed_columns_get_the_types_postgres_reports() {
    let query = "select id, n + 1 as more, case when flag then code end as picked, \
                 coalesce(s, 1) as or_one, \
                 case when flag then code else code end as kept, note = 'x' as is_x, coalesce(note, code) as label from {t}";
    let columns = "id, more, picked, or_one, kept, is_x, label";
    for to in BOTH {
        let pipe = Pipe::new(
            to,
            "mdl_types",
            "create table {t} (id bigint primary key, n int, flag boolean, code varchar(10),
               s smallint, note text);
             insert into {t} values (1, 5, true, 'a', 2, 'x'), (2, null, false, 'b', null, null)",
            "{t}",
            &[("m", query)],
        );
        let running = pipe.live();
        pipe.sql("insert into {t} values (3, 7, true, 'c', 4, 'y')");
        assert_eq!(pipe.wait_equal("m", query, columns).len(), 3);
        pipe.stop(running);
        if to == To::Postgres {
            let types: Vec<String> = pipe
                .server
                .admin_db("slip_dest")
                .query(
                    "select pg_catalog.format_type(atttypid, atttypmod) from pg_catalog.pg_attribute \
                     where attrelid = $1::text::regclass and attnum > 0 order by attnum",
                    &[&format!("{}.m", pipe.name)],
                )
                .unwrap()
                .iter()
                .map(|row| row.get(0))
                .collect();
            assert_eq!(
                types,
                [
                    "bigint",
                    "integer",
                    // without an `ELSE` there is a NULL of no length
                    "character varying",
                    "integer",
                    "character varying(10)",
                    "boolean",
                    "text"
                ]
            );
        }

        // the types the server gave are no change to the models
        let running = pipe.f.spawn();
        pipe.sql("update {t} set n = n + 1, flag = not flag");
        pipe.wait_equal("m", query, columns);
        let stderr = pipe.stop(running);
        assert!(stderr.contains("\ninfo: resuming after "), "{stderr}");
    }
}

/// Postgres reports a domain as the type under it, and ours is the domain.
#[test]
fn a_domain_column_passes_through() {
    let query = "select id, d, d is null as unset from {t} where d is not null or id > 2";
    for to in BOTH {
        let pipe = Pipe::new(
            to,
            "mdl_domain",
            "create domain {t}_d as int check (value > 0);
             create table {t} (id bigint primary key, d {t}_d);
             insert into {t} values (1, 5), (2, null)",
            "{t}",
            &[("m", query)],
        );
        let running = pipe.live();
        pipe.sql("insert into {t} values (3, null), (4, 8); update {t} set d = 6 where id = 2");
        assert_eq!(pipe.wait_equal("m", query, "id, d, unset").len(), 4);
        pipe.stop(running);
    }
}

/// The models are asked about under `public` alone, which lacks this key's type.
/// The fill names the type's operators, so it reads every row all the same: by
/// name alone it would compare the texts by byte and leave rows out without a
/// word.
#[test]
fn a_key_of_a_type_outside_public_is_filled_whole() {
    citext();
    let query = "select id, n from {t}";
    let mut pipe = Pipe::new(
        To::Postgres,
        "mdl_key_type",
        // by byte every `B` comes before every `a`, and by the type after it
        "create table {t} (id ext.citext primary key, n int);
         insert into {t} select case when g % 2 = 0 then 'a' else 'B' end || lpad(g::text, 5, '0'), g
           from generate_series(1, 3000) g",
        "{t}",
        &[("m", query)],
    );
    as_own_role(&mut pipe, &["search_path = public, ext"]);
    pipe.sql("grant usage on schema ext to {t}_role");
    let running = pipe.live();
    assert_eq!(pipe.wait_equal("m", query, "id, n").len(), 3000);
    pipe.stop(running);
}

/// The role need not find the key type's operators by name: the fill names them.
#[test]
fn a_key_type_the_roles_search_path_lacks_is_filled_whole() {
    citext();
    let query = "select id, n from {t}";
    let pipe = Pipe::new(
        To::Postgres,
        "mdl_hidden_key",
        "create table {t} (id ext.citext primary key, n int);
         insert into {t} select case when g % 2 = 0 then 'a' else 'B' end || lpad(g::text, 5, '0'), g
           from generate_series(1, 3000) g",
        "{t}",
        &[("m", query)],
    );
    let running = pipe.live();
    assert_eq!(pipe.wait_equal("m", query, "id, n").len(), 3000);
    pipe.stop(running);
}

/// S31, which refuses a table whose identity index tells keys apart that its type calls
/// equal: the copy would have one of each two such rows. Its steps are followed as printed.
#[test]
fn a_key_that_an_index_compared_differently_is_copied_whole_after_the_steps() {
    citext();
    for to in BOTH {
        // the key is the primary key from then on, and else the index's column
        for (name, id, key) in [
            ("mdl_apart", "", "k"),
            ("mdl_apart_pk", "primary key", "id"),
        ] {
            let query = "select id, k, n from {t}";
            let pipe = Pipe::new(
                to,
                name,
                &format!(
                    "create table {{t}} (id int {id}, k ext.citext not null, n int);
                     create unique index {{t}}_k on {{t}} (k text_ops);
                     alter table {{t}} replica identity using index {{t}}_k;
                     insert into {{t}} values (1, 'a', 1), (2, 'A', 2), (3, 'b', 3)"
                ),
                "{t}",
                &[("m", query)],
            );
            // the slot has a change from before
            pipe.sql("update {t} set n = 30 where n = 3");
            let error = pipe.error(pipe.f.spawn());
            let what = format!("the index {}_k, which tells values of k apart", pipe.name);
            assert!(error.contains(&what), "{error}");
            if key == "k" {
                pipe.sql("update {t} set k = 'c' where n = 2");
            }
            for step in error.lines().filter(|line| line.ends_with(';')) {
                pipe.sql(step);
            }
            if error.contains("drop and recreate it after this change") {
                pipe.sql(
                    "select pg_drop_replication_slot('{t}');
                     select pg_create_logical_replication_slot('{t}', 'pgoutput')",
                );
            }
            let running = pipe.live();
            // the key first: `rows` tells the rows of a table apart by it
            let columns = match (to, key) {
                (To::Postgres, "k") => "k, id, n",
                _ => "id, k, n",
            };
            let equal = |rows: usize| {
                let expected = match (to, key) {
                    // the file's rows are by their key
                    (To::File, "k") => {
                        let by_key = |row: Vec<Option<String>>| (row[1].clone().unwrap(), row);
                        let rows = pipe.source(query, columns).into_values();
                        rows.map(by_key).collect()
                    }
                    _ => pipe.source(query, columns),
                };
                assert_eq!(expected.len(), rows, "{to:?} {name}");
                wait_rows(|| pipe.rows("m", columns), &expected, TIMEOUT);
            };
            equal(3);
            pipe.sql("insert into {t} values (4, 'd', 4); update {t} set n = -n; delete from {t} where id = 1");
            equal(3);
            pipe.stop(running);
        }
    }
}

/// The same for a `WITHOUT OVERLAPS` constraint, which compares a `citext` as text: as a
/// replica identity, and as the primary key, whose place a plain unique index takes.
#[test]
fn a_key_without_overlaps_is_copied_whole_after_the_steps() {
    if PgServer::shared().version_num < 180000 {
        return;
    }
    citext();
    sql(PgServer::shared(), "create extension btree_gist schema ext");
    for to in BOTH {
        for (name, constraint, identity) in [
            ("mdl_periods", "unique", "using index {t}_k"),
            ("mdl_periods_pk", "primary key", "default"),
            ("mdl_periods_full", "primary key", "full"),
        ] {
            let query = "select k, r, n from {t}";
            let pipe = Pipe::new(
                to,
                name,
                &format!(
                    "create table {{t}} (k ext.citext not null, r daterange not null, n int,
                       constraint {{t}}_k {constraint} (k, r without overlaps));
                     alter table {{t}} replica identity {identity};
                     insert into {{t}} select v.k, '[2026-01-01,2026-02-01)', v.n
                       from (values ('a', 1), ('A', 2), ('b', 3)) v (k, n)"
                ),
                "{t}",
                &[("m", query)],
            );
            // the slot has changes from before
            pipe.sql("update {t} set n = 30 where n = 3");
            let error = pipe.error(pipe.f.spawn());
            let what = format!("the index {}_k, which tells values of k apart", pipe.name);
            assert!(error.contains(&what), "{error}");
            assert!(!error.contains("drop and recreate it"), "{error}");
            pipe.sql("update {t} set k = 'c' where n = 2");
            for step in error.lines().filter(|line| line.ends_with(';')) {
                pipe.sql(step);
            }
            let running = pipe.live();
            // by `k` alone, which is enough here
            let equal = |rows: usize| {
                let expected = pipe.source(query, "k, r, n");
                assert_eq!(expected.len(), rows, "{to:?} {name}");
                let copied = || {
                    let rows = pipe.rows("m", "k, r, n").into_values();
                    rows.map(|row| (row[0].clone().unwrap(), row)).collect()
                };
                wait_rows(copied, &expected, TIMEOUT);
            };
            equal(3);
            pipe.sql("insert into {t} values ('d', '[2026-01-01,2026-02-01)', 4); update {t} set n = -n; delete from {t} where k = 'a'");
            equal(3);
            pipe.stop(running);
        }
    }
}

/// From 18 on, a generated column can be virtual. The stream never has it, and an update
/// that leaves out a large value beside it is filled from the mirror as any other.
#[test]
fn a_large_value_beside_a_virtual_column_is_filled() {
    if PgServer::shared().version_num < 180000 {
        return;
    }
    for to in BOTH {
        let query = "select id, n, big from {t}";
        let pipe = Pipe::new(
            to,
            "mdl_beside_virtual",
            "create table {t} (id int primary key, n int, v int generated always as (n * 2) virtual, big text);
             alter table {t} alter column big set storage external;
             insert into {t} (id, n, big) select g, g, repeat('x', 4000 + g) from generate_series(1, 3) g",
            "{t}",
            &[("m", query)],
        );
        let running = pipe.live();
        pipe.sql("update {t} set n = -n where id < 3");
        pipe.sql("update {t} set id = 10 where id = 2");
        let rows = pipe.wait_equal("m", query, "id, n, big");
        assert_eq!(rows["1"][1].as_deref(), Some("-1"));
        assert_eq!(rows["10"][2].as_ref().unwrap().len(), 4002);
        pipe.stop(running);
    }
}

/// Each finds its class another way, and a key of several columns mixes them:
/// its own type's (`citext`, `uuid`), a type it is stored as (`varchar`), one
/// for every enum or array, the type under a domain, and two columns whose
/// operators are in different schemas, or in one.
#[test]
fn keys_of_every_kind_of_type_are_filled_whole() {
    citext();
    // each with its columns, its key, and the key of row `g`
    const TABLES: [(&str, &str, &str, &str); 7] = [
        (
            "vc",
            "k varchar(20)",
            "k",
            "case when g % 2 = 0 then 'a' else 'B' end || g",
        ),
        (
            "en",
            "k {t}_types.colour",
            "k, n",
            "(array['red', 'green', 'blue'])[g % 3 + 1]::{t}_types.colour",
        ),
        ("arr", "k int[]", "k", "array[g % 7, g]"),
        (
            "dom",
            "k {t}_types.code",
            "k",
            "case when g % 2 = 0 then 'a' else 'B' end || g",
        ),
        ("uid", "k uuid", "k", "md5(g::text)::uuid"),
        (
            "mixed",
            "k ext.citext",
            "k, n",
            "case when g % 2 = 0 then 'a' else 'B' end",
        ),
        (
            "same",
            "k ext.citext, j ext.citext",
            "k, j",
            "case when g % 2 = 0 then 'a' else 'B' end || (g % 40), 'J' || g",
        ),
    ];
    let mut setup = "create schema {t}_types;
         create type {t}_types.colour as enum ('red', 'green', 'blue');
         create domain {t}_types.code as ext.citext;"
        .to_string();
    let mut published = Vec::new();
    let mut models = Vec::new();
    for (name, columns, key, values) in TABLES {
        setup += &format!(
            "create table {{t}}_{name} ({columns}, n int, primary key ({key}));
             insert into {{t}}_{name} select {values}, g from generate_series(1, 2500) g;"
        );
        published.push(format!("{{t}}_{name}"));
        models.push((name, format!("select * from {{t}}_{name}")));
    }
    let models: Vec<(&str, &str)> = models.iter().map(|(m, s)| (*m, s.as_str())).collect();
    let pipe = Pipe::new(
        To::Postgres,
        "mdl_key_kinds",
        &setup,
        &published.join(", "),
        &models,
    );
    let running = pipe.live();
    for (name, ..) in TABLES {
        // `n` tells the rows apart
        let columns = match name {
            "same" => "n, k, j",
            _ => "n, k",
        };
        let query = format!("select * from {{t}}_{name}");
        assert_eq!(pipe.wait_equal(name, &query, columns).len(), 2500, "{name}");
    }
    pipe.stop(running);
}

/// Comparing a key needs `USAGE` on the schema of its type's operators, which
/// selecting it does not: the startup says so, before a read fails for it.
#[test]
fn a_role_that_may_not_use_a_key_operators_schema_is_s26() {
    citext();
    let mut pipe = Pipe::new(
        To::Postgres,
        "mdl_usage",
        // two key columns over the schema are one report, of the key's first
        "create table {t} (a ext.citext, b ext.citext, n int, primary key (b, a));
         create table {t}_b (id ext.citext primary key, n int);
         insert into {t} select 'a' || g, case when g % 2 = 0 then 'b' else 'C' end || g, g
           from generate_series(1, 3000) g;
         insert into {t}_b select case when g % 2 = 0 then 'a' else 'B' end || g, g
           from generate_series(1, 3000) g",
        "{t}, {t}_b",
        &[
            ("pairs", "select * from {t}"),
            ("singles", "select * from {t}_b"),
        ],
    );
    as_own_role(&mut pipe, &[]);
    pipe.sql("grant select on {t}_b to {t}_role");
    let name = pipe.name.clone();
    let report = |column: &str, table: &str| {
        format!(
            "  {name}_role may not use schema ext, which holds the operators that compare key column {column} of public.{table}\n    GRANT USAGE ON SCHEMA ext TO {name}_role;\n"
        )
    };
    let error = error_of(&pipe.f.run_binary(TIMEOUT));
    assert_eq!(
        error,
        format!(
            "error: 2 tables have problems\n{}{}",
            report("b", &name),
            report("id", &format!("{name}_b"))
        )
    );

    for line in error.lines().filter(|line| line.contains("GRANT ")) {
        pipe.sql(line.trim());
    }
    let running = pipe.live();
    for (model, query, columns) in [
        ("pairs", "select * from {t}", "n, a, b"),
        ("singles", "select * from {t}_b", "n, id"),
    ] {
        assert_eq!(pipe.wait_equal(model, query, columns).len(), 3000);
    }
    pipe.stop(running);
}
