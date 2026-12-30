//! Restarts, run through the binary for both kinds of destination: whether the state
//! file, the copies, and the source's slot still belong together, what is said when they
//! do not, that the steps to start over work as they are printed, and where a start goes on
//! in each step of the first copy.

mod support;

use std::fs;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::task::Poll;
use std::thread;
use std::time::{Duration, Instant};

use bytes::Bytes;
use serde_json::{Value, json};
use slip_stream::engine::Timings;
use slip_stream::position::Position;
use slip_stream::run::run_pipeline;
use slip_stream::source::postgres::lsn;
use slip_stream::state::redb::RedbStores;
use slip_stream::state::store::{Stores, Table, Write};
use slip_stream::state::{FirstCopy, Progress, Saved};
use support::copy::{Rows, copy_rows, hidden, read_progress, source_rows, wait_rows};
use support::pg::{PgServer, wait_until};
use support::stream::{
    HeldReads, Running, Slot, StreamFixture, complete_lines, confirmed_flush_lsn, dest_url,
    is_read_after, is_read_again, open_state, position_in, replay, run_sql, state_left,
    wait_confirmed, wait_schema_unlocked, wait_slot_inactive, written_at,
};
use support::*;

/// The most any wait takes; a passing test is done long before.
const TIMEOUT: Duration = Duration::from_secs(30);

/// Where a pipeline writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum To {
    File,
    Postgres,
}

const BOTH: [To; 2] = [To::File, To::Postgres];

/// How a test ends a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum How {
    /// By SIGTERM.
    Stopped,
    /// By SIGKILL.
    Killed,
}

/// A pipeline of one table with the columns `id`, its key, and `note`. The table, its
/// model, the publication, the slot, and the schema of the copy are all called `name`.
struct Pipe<'a> {
    server: &'a PgServer,
    to: To,
    name: String,
    /// The destination's database.
    database: String,
    f: StreamFixture,
}

/// Runs `text` in the source database.
fn sql(server: &PgServer, text: &str) {
    run_sql(&mut server.admin(), text).unwrap();
}

impl<'a> Pipe<'a> {
    /// `name` gets an ending for each kind of destination. The slot is not made.
    fn new(server: &'a PgServer, to: To, name: &str) -> Pipe<'a> {
        let table = "create table {t} (id bigint primary key, note text);
             insert into {t} values (1, 'one'), (2, 'two');";
        Pipe::over(server, to, name, table)
    }

    /// The same with this table, whose name is `{t}`.
    fn over(server: &'a PgServer, to: To, name: &str, table: &str) -> Pipe<'a> {
        let name = match to {
            To::File => format!("{name}_f"),
            To::Postgres => format!("{name}_p"),
        };
        sql(server, &table.replace("{t}", &name));
        sql(
            server,
            &format!("create publication {name} for table {name}"),
        );
        let f = match to {
            To::File => StreamFixture::new(server, &name, &name, &name),
            To::Postgres => StreamFixture::postgres(server, &name, &name, &name, &name),
        };
        Pipe {
            server,
            to,
            name,
            database: "slip_dest".to_string(),
            f,
        }
    }

    fn slot(&self) -> Slot {
        Slot::logical(self.server, &self.name)
    }

    fn insert(&self, id: i64) {
        let name = &self.name;
        sql(
            self.server,
            &format!("insert into {name} values ({id}, 'row {id}')"),
        );
    }

    /// What the destination holds. Nothing before the copy is live.
    fn rows(&self) -> Rows {
        self.rows_of(&self.name)
    }

    /// The same of the copy of another model, with the same columns.
    fn rows_of(&self, model: &str) -> Rows {
        match self.to {
            To::File => match self.f.changes_path().exists() {
                true => replay(&self.f.changes_path(), model).0,
                false => Rows::new(),
            },
            To::Postgres => {
                let copy = format!("{}.{model}", self.name);
                let mut client = self.server.admin_db(&self.database);
                let live = client.query_one("select to_regclass($1) is not null", &[&copy]);
                match live.unwrap().get(0) {
                    true => copy_rows(self.server, &self.database, &copy, "id, note"),
                    false => Rows::new(),
                }
            }
        }
    }

    /// Waits until the destination holds what the source does.
    fn wait_equal(&self) {
        let expected = source_rows(self.server, &self.name, "id, note");
        wait_rows(|| self.rows(), &expected, TIMEOUT);
    }

    /// Runs until the destination holds what the source does and that is confirmed, and
    /// stops. Gives what the run wrote to stderr.
    fn run(&self) -> String {
        let running = self.f.spawn();
        self.copied_and_confirmed();
        self.stop(running)
    }

    /// Stops a run that is meant to be going on still.
    fn stop(&self, running: Running) -> String {
        let out = running.stop();
        assert_no_secrets(&out);
        let stderr = String::from_utf8(out.stderr).unwrap();
        assert_eq!(out.status.code(), Some(0), "stderr: {stderr}");
        assert!(!stderr.contains("error:"), "{stderr}");
        self.wait_free();
        stderr
    }

    /// Ends a run that waits for a lock, and only then lets go of that with `release`. Gives
    /// what the run wrote to stderr.
    fn end(&self, running: Running, how: How, release: impl FnOnce()) -> String {
        let stderr = match how {
            How::Stopped => clean_exit(&running.stop()),
            How::Killed => {
                let out = running.kill();
                assert_no_secrets(&out);
                String::from_utf8(out.stderr).unwrap()
            }
        };
        release();
        self.wait_free();
        stderr
    }

    /// Waits until nothing holds the slot and the schema.
    fn wait_free(&self) {
        wait_slot_inactive(self.server, &self.name);
        if self.to == To::Postgres {
            wait_schema_unlocked(self.server, &self.name);
        }
    }

    /// All that the destination has beside the rows: the change file's bytes, or the
    /// progress row. `None` when there is none, and for an empty file, which holds nothing.
    fn recorded(&self) -> Option<Vec<u8>> {
        match self.to {
            To::File => {
                let bytes = fs::read(self.f.changes_path()).ok()?;
                Some(bytes).filter(|bytes| !bytes.is_empty())
            }
            To::Postgres => {
                let progress = format!("{}._slip_stream_progress", self.name);
                let mut client = self.server.admin_db(&self.database);
                let there = client.query_one("select to_regclass($1) is not null", &[&progress]);
                if !there.unwrap().get::<_, bool>(0) {
                    return None;
                }
                let query = format!("select to_jsonb(p)::text from {progress} p");
                let row: String = client.query_one(&query, &[]).unwrap().get(0);
                Some(row.into_bytes())
            }
        }
    }

    /// The error a run ends with, and that it changed neither the state nor what the
    /// destination has.
    fn refused(&self) -> String {
        let before = (self.entries(), self.rows(), self.recorded());
        let error = error_of(&self.f.run_binary(TIMEOUT));
        let after = (self.entries(), self.rows(), self.recorded());
        assert!(
            after == before,
            "{:?}: it changed something: {error}",
            self.to
        );
        error
    }

    /// Runs until one more batch of the table is read into its mirror, and stops there. Gives
    /// what the run wrote to stderr.
    fn read_one_batch(&self) -> String {
        let mut held = HeldReads::of(self.server, &format!("public.{}", self.name));
        let running = self.f.spawn();
        held.wait_for_the_fill(TIMEOUT);
        let mut held = held.release_one_read();
        held.wait_for_the_fill(TIMEOUT);
        let stderr = self.stop(running);
        // The read that waits still does, and would be taken for the next run's.
        held.release();
        stderr
    }

    /// Runs in this process until the first copy has flushed the destination for the
    /// `number`th time, which it does after each page of a mirror, at its end, and once every
    /// copy is written. Stops there.
    fn write_until_flush(&self, number: u64) {
        let pipeline = self.f.load().unwrap();
        let timings = Timings {
            fill_flush_every: Duration::ZERO,
            ..Timings::default()
        };
        let mut client = self.server.admin_db(&self.database);
        let mut flush = || match self.to {
            To::File => {
                let lines = complete_lines(&self.f.changes_path());
                let last = lines.last().map_or("{}", |line| line);
                let last: Value = serde_json::from_str(last).unwrap();
                last["flush"].as_u64().unwrap_or(0)
            }
            To::Postgres => read_progress(&mut client, &self.name)
                .map_or(0, |progress| progress.fill_flush.try_into().unwrap()),
        };
        // It is asked before each page and before the stream starts, so nothing has to wake it.
        let stop =
            std::future::poll_fn(
                |_| match tokio::task::block_in_place(&mut flush) >= number {
                    true => Poll::Ready(()),
                    false => Poll::Pending,
                },
            );
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let run = run_pipeline(&pipeline, timings, stop);
        let limited = async { tokio::time::timeout(TIMEOUT, run).await };
        let ended = runtime.block_on(limited).expect("the run stops in time");
        assert!(ended.is_ok(), "{ended:?}");
        // Ends its sessions.
        drop(runtime);
        self.wait_free();
        assert_eq!(flush(), number);
    }

    /// Gives it a database of its own, for `back_up` and `put_back`.
    fn in_database(mut self, database: &str) -> Pipe<'a> {
        if self.to == To::Postgres {
            on_databases(self.server, &format!("create database {database}"));
            self.database = database.to_string();
            let url = dest_url(self.server, "postgres", database);
            self.f = self.f.with_dest_url(&url);
        }
        self
    }

    /// Keeps a copy of the destination as it is.
    fn back_up(&self) {
        match self.to {
            To::File => {
                fs::copy(self.f.changes_path(), self.f.path("backup.jsonl")).unwrap();
            }
            To::Postgres => on_databases(
                self.server,
                &format!("create database {0}_backup template {0}", self.database),
            ),
        }
    }

    /// Puts that copy in the destination's place.
    fn put_back(&self) {
        match self.to {
            To::File => {
                fs::copy(self.f.path("backup.jsonl"), self.f.changes_path()).unwrap();
            }
            To::Postgres => {
                let database = &self.database;
                on_databases(self.server, &format!("drop database {database}"));
                on_databases(
                    self.server,
                    &format!("alter database {database}_backup rename to {database}"),
                );
            }
        }
    }

    /// What a message calls the place of the copies.
    fn place(&self) -> String {
        match self.to {
            To::File => self.f.changes_path().display().to_string(),
            To::Postgres => format!("schema {}", self.name),
        }
    }

    fn state_dir(&self) -> PathBuf {
        self.f.path("state")
    }

    /// How a message ends that says to start over.
    fn steps(&self) -> String {
        let name = &self.name;
        let destination = match self.to {
            To::File => self.f.move_aside(),
            To::Postgres => format!(
                "in the destination:\n    DROP TABLE IF EXISTS {name}.{name}, {}, {name}._slip_stream_progress, {name}._slip_stream_copies, {name}._slip_stream_types;",
                hidden(name, name)
            ),
        };
        format!("{}\n", self.f.start_over(&destination, name))
    }

    /// What the state file says, if there is one. Only while nothing runs.
    fn state(&self) -> Option<Saved> {
        open_state(&self.state_dir()).map(|state| state.saved().clone())
    }

    /// Every entry of the state file, whatever its format. Only while nothing runs.
    fn entries(&self) -> Vec<(Table, Bytes, Bytes)> {
        let Some(store) = RedbStores.open(&self.f.state_path()).unwrap() else {
            return Vec::new();
        };
        let entries = |table: Table| {
            let page = store.page(table, b"", usize::MAX).unwrap().into_iter();
            page.map(move |(key, value)| (table, key, value))
        };
        [
            "meta", "models", "tables", "read", "written", "source", "mirrors", "missing", "again",
            // of format 1
            "fill",
        ]
        .into_iter()
        .flat_map(entries)
        .collect()
    }

    /// Puts a state file of format 1 in the place of this one, with all that the
    /// slip-stream of that time had in it.
    fn write_format_1(&self) {
        let saved = self.state().expect("there is a state file");
        let (model, table) = (&saved.models[0], &saved.tables[0]);
        let model_json = format!(
            r#"{{"table":{},"sql":{}}}"#,
            json!(model.table),
            json!(model.sql)
        );
        let table_json = format!(
            r#"{{"id":{},"key":["id"],"columns":[{{"name":"id","type":"bigint","id":1}},{{"name":"note","type":"text","id":2}}]}}"#,
            table.id
        );
        let fill_json = r#"{"after":{"id":2},"rows_read":2,"done":true}"#;
        let position = Bytes::copy_from_slice(&saved.position.to_bytes());

        // These, and what the source remembers, were as they are now.
        let mut entries = self.entries();
        entries.retain(|(table, key, _)| match *table {
            "meta" => ["names", "pairing", "position"].contains(&str::from_utf8(key).unwrap()),
            table => table == "source",
        });
        assert!(entries.len() > 3, "the source remembers nothing");
        entries.extend([
            ("meta", "version".into(), Bytes::from_static(&[0, 0, 0, 1])),
            ("meta", "made".into(), Bytes::from_static(&[1])),
            (
                "meta",
                "flush".into(),
                Bytes::from_static(&[0, 0, 0, 0, 0, 0, 0, 2]),
            ),
            ("meta", "first".into(), position.clone()),
            ("meta", "fill_end".into(), position),
            ("models", model.name.clone().into(), model_json.into()),
            ("tables", table.table.clone().into(), table_json.into()),
            ("fill", table.table.clone().into(), fill_json.into()),
        ]);
        let put = |(table, key, value)| Write::Put { table, key, value };
        let writes: Vec<Write> = entries.into_iter().map(put).collect();
        fs::remove_file(self.f.state_path()).unwrap();
        drop(RedbStores.make(&self.f.state_path(), &writes).unwrap());
    }

    /// The saved position. Only while nothing runs.
    fn saved(&self) -> Position {
        self.state().expect("there is a state file").position
    }

    /// The destination's position, if it has one yet.
    fn position(&self) -> Option<Position> {
        match self.to {
            To::File => {
                let lines = complete_lines(&self.f.changes_path());
                let position = |line: &String| {
                    let line: Value = serde_json::from_str(line).unwrap();
                    position_in(&line, "commit").or_else(|| position_in(&line, "progress"))
                };
                lines.iter().rev().find_map(position)
            }
            To::Postgres => {
                let query = format!("select position from {}._slip_stream_progress", self.name);
                let mut client = self.server.admin_db(&self.database);
                let text: Option<String> = client.query_one(&query, &[]).unwrap().get(0);
                text.map(|text| Position::from_hex(&text).unwrap())
            }
        }
    }

    /// Waits until the destination holds what the source does and the slot is where the
    /// destination is, and gives that position.
    fn copied_and_confirmed(&self) -> Position {
        self.wait_equal();
        let deadline = Instant::now() + TIMEOUT;
        loop {
            let position = self.position();
            let confirmed = confirmed_flush_lsn(self.server, &self.name);
            if position == Some(confirmed) {
                return confirmed;
            }
            assert!(
                Instant::now() < deadline,
                "the slot is at {}, and the destination at {:?}",
                lsn::show(confirmed),
                position.map(lsn::show)
            );
            thread::sleep(Duration::from_millis(20));
        }
    }

    /// Removes the copies, as somebody who does not know of the state would.
    fn drop_copies(&self) {
        match self.to {
            To::File => fs::remove_file(self.f.changes_path()).unwrap(),
            To::Postgres => {
                let drop = format!("drop schema {} cascade", self.name);
                let mut client = self.server.admin_db(&self.database);
                client.batch_execute(&drop).unwrap();
            }
        }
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

/// No step that deletes anything.
fn assert_no_steps(error: &str) {
    for step in ["rm ", "mv ", "DROP", "drop_replication_slot"] {
        assert!(!error.contains(step), "{step}: {error}");
    }
}

/// Runs the steps to start over at the end of `error` as they are printed: each command
/// is on a line of its own, under a line that says where it goes.
fn follow_steps(pipe: &Pipe<'_>, error: &str) {
    let (_, steps) = error.split_once("\n  To start over, ").unwrap();
    let mut heading = "";
    let mut commands = 0;
    for line in steps.lines() {
        let Some(command) = line.strip_prefix("    ") else {
            heading = line;
            continue;
        };
        commands += 1;
        if heading.contains("on the source") {
            sql(pipe.server, command);
        } else if heading.contains("in the destination") {
            let mut client = pipe.server.admin_db(&pipe.database);
            client.batch_execute(command).unwrap();
        } else {
            let status = Command::new("sh").args(["-c", command]).status().unwrap();
            assert!(status.success(), "{command}");
        }
    }
    // the state file, the copies, and the slot, which is dropped and made
    assert_eq!(commands, 4, "{error}");
}

#[test]
fn a_lost_state_folder_is_t4_and_its_steps_work() {
    let server = PgServer::shared();
    for to in BOTH {
        let pipe = Pipe::new(server, to, "rs_t4");
        let _slot = pipe.slot();
        pipe.run();
        fs::remove_dir_all(pipe.state_dir()).unwrap();
        pipe.insert(3);

        let error = pipe.refused();
        assert_eq!(
            error,
            format!(
                "error: {} has copies slip-stream made, but {} has no state for them. If the state folder was moved, point `state_dir` at it. Otherwise start over.{}",
                pipe.place(),
                pipe.state_dir().display(),
                pipe.steps()
            )
        );
        follow_steps(&pipe, &error);
        let stderr = pipe.run();
        assert!(stderr.contains("\ninfo: starting at "), "{stderr}");
        // and that pipeline goes on
        pipe.insert(4);
        let saved = pipe.saved();
        let stderr = pipe.run();
        let resuming = format!("\ninfo: resuming after {}\n", lsn::show(saved));
        assert!(stderr.contains(&resuming), "{stderr}");
    }
}

#[test]
fn an_older_state_file_gives_the_steps_and_they_work() {
    let server = PgServer::shared();
    for to in BOTH {
        let pipe = Pipe::new(server, to, "rs_t3");
        let _slot = pipe.slot();
        pipe.run();
        pipe.write_format_1();
        pipe.insert(3);

        let error = pipe.refused();
        assert_eq!(
            error,
            format!(
                "error: the state file {} was written by an earlier slip-stream (format 1), which kept no mirrors of the source's tables. Start over.{}",
                pipe.f.state_path().display(),
                pipe.steps()
            )
        );
        follow_steps(&pipe, &error);
        let stderr = pipe.run();
        assert!(stderr.contains("\ninfo: starting at "), "{stderr}");
        // and that pipeline goes on
        pipe.insert(4);
        let stderr = pipe.run();
        assert!(stderr.contains("\ninfo: resuming after "), "{stderr}");
    }
}

#[test]
fn dropped_copies_are_t6() {
    let server = PgServer::shared();
    for to in BOTH {
        let pipe = Pipe::new(server, to, "rs_t6");
        let _slot = pipe.slot();
        pipe.run();
        pipe.drop_copies();
        // Nothing is there, so slip-stream's own tables are not named.
        let name = &pipe.name;
        let own = format!(
            ", {name}._slip_stream_progress, {name}._slip_stream_copies, {name}._slip_stream_types"
        );
        assert_eq!(
            pipe.refused(),
            format!(
                "error: {} has the state of copies that are not in {}. If the destination's settings changed, put them back. Otherwise start over.{}",
                pipe.state_dir().display(),
                pipe.place(),
                pipe.steps().replace(&own, "")
            )
        );
    }
}

/// Both are this pipeline's, from before and after it started over.
#[test]
fn the_state_of_another_run_is_t5() {
    let server = PgServer::shared();
    for to in BOTH {
        let pipe = Pipe::new(server, to, "rs_t5");
        let _slot = pipe.slot();
        pipe.run();
        let before = pipe.f.path("before.redb");
        fs::rename(pipe.f.state_path(), &before).unwrap();
        pipe.drop_copies();
        pipe.run();
        fs::rename(&before, pipe.f.state_path()).unwrap();

        let error = pipe.refused();
        assert_eq!(
            error,
            format!(
                "error: the state in {} belongs to other copies than the ones in {}. Correct `state_dir` or the destination's settings. If both are this pipeline's, start over as \"Starting over\" in docs/postgres-destination-setup.md says.\n",
                pipe.state_dir().display(),
                pipe.place()
            )
        );
        assert_no_steps(&error);
    }
}

/// An earlier slip-stream kept no state, so this one belongs to other copies. It can be
/// another pipeline's, and is not to be deleted.
#[test]
fn a_state_beside_earlier_copies_is_t5_and_they_alone_have_steps() {
    let server = PgServer::shared();
    for to in BOTH {
        let pipe = Pipe::new(server, to, "rs_earlier");
        let _slot = pipe.slot();
        pipe.run();
        let lacks = match to {
            To::File => {
                let path = pipe.f.changes_path();
                let written = fs::read_to_string(&path).unwrap();
                fs::write(&path, written.replacen("\"version\":4", "\"version\":3", 1)).unwrap();
                format!(
                    "{} was written by an earlier slip-stream (format version 3), which kept no state file, so slip-stream does not know how to go on from the file.",
                    path.display()
                )
            }
            To::Postgres => {
                let progress = format!("{}._slip_stream_progress", pipe.name);
                let mut client = server.admin_db(&pipe.database);
                client
                    .batch_execute(&format!("update {progress} set version = 4"))
                    .unwrap();
                format!(
                    "{progress} was written by an earlier slip-stream (format version 4), which kept no state file, so slip-stream does not know how to go on from its copies."
                )
            }
        };
        let error = pipe.refused();
        assert_eq!(
            error,
            format!(
                "error: the state in {} belongs to other copies than the ones in {}. Correct `state_dir` or the destination's settings. If both are this pipeline's, start over as \"Starting over\" in docs/postgres-destination-setup.md says.\n",
                pipe.state_dir().display(),
                pipe.place()
            )
        );
        assert_no_steps(&error);

        fs::remove_dir_all(pipe.state_dir()).unwrap();
        assert_eq!(pipe.refused(), format!("error: {lacks}{}", pipe.steps()));
    }
}

/// Points `pipe`'s config at the change file or the schema of `other`.
fn write_where(pipe: &mut Pipe<'_>, other: &Pipe<'_>) {
    let (from, to) = match pipe.to {
        To::File => {
            let path = |pipe: &Pipe<'_>| format!("path = \"{}\"", pipe.f.changes_path().display());
            (path(pipe), path(other))
        }
        To::Postgres => {
            let schema = |pipe: &Pipe<'_>| format!("schema = \"{}\"", pipe.name);
            (schema(pipe), schema(other))
        }
    };
    pipe.f.replace(&from, &to);
}

/// Points `pipe`'s config at the state folder of `other`.
fn keep_state_where(pipe: &mut Pipe<'_>, other: &Pipe<'_>) {
    let folder = format!("state_dir  = \"{}\"", other.state_dir().display());
    pipe.f.replace("state_dir  = \"./state\"", &folder);
}

#[test]
fn a_config_copied_from_another_pipeline_is_refused_without_steps() {
    let server = PgServer::shared();
    for to in BOTH {
        let first = Pipe::new(server, to, "rs_t8");
        let _slot = first.slot();
        first.run();
        let saved = first.saved();

        let of = |what: &str, name: &str| {
            format!(
                "error: {what} of a stream with slot {}, but the source has slot {name}. Each pipeline needs its own `state_dir` and destination.\n",
                first.name
            )
        };
        let state = format!("the state in {} is", first.state_dir().display());
        let copies = format!("the copies in {} are", first.place());

        // with its state_dir, with its destination, and with both
        let mut second = Pipe::new(server, to, "rs_t8_state");
        let _slot = second.slot();
        keep_state_where(&mut second, &first);
        let error = error_of(&second.f.run_binary(TIMEOUT));
        assert_eq!(error, of(&state, &second.name));
        assert_no_steps(&error);
        second.wait_free();
        write_where(&mut second, &first);
        let error = error_of(&second.f.run_binary(TIMEOUT));
        assert_eq!(error, of(&state, &second.name));
        assert_no_steps(&error);

        let mut third = Pipe::new(server, to, "rs_t8_dest");
        let _slot = third.slot();
        write_where(&mut third, &first);
        let error = error_of(&third.f.run_binary(TIMEOUT));
        assert_eq!(error, of(&copies, &third.name));
        assert_no_steps(&error);

        // Neither the state nor the copies were touched.
        assert_eq!(first.saved(), saved);
        first.wait_free();
        first.insert(3);
        first.run();
    }
}

/// A server that keeps little WAL for its slots, for `lose_slots`.
fn forgetful_server() -> PgServer {
    PgServer::start(&["--wal-segsize=1"], &[("max_slot_wal_keep_size", "1MB")])
}

/// Writes WAL until `server`, a `forgetful_server`, has invalidated all of its slots.
fn lose_slots(server: &PgServer) {
    sql(server, "create table lose_slots (x text)");
    let deadline = Instant::now() + TIMEOUT;
    let kept = "select exists (select 1 from pg_replication_slots where wal_status <> 'lost')";
    while server.admin().query_one(kept, &[]).unwrap().get(0) {
        assert!(Instant::now() < deadline, "the slots are not lost");
        // about 8 MB of WAL
        sql(
            server,
            "insert into lose_slots select repeat('x', 1000) from generate_series(1, 8000)",
        );
        sql(server, "select pg_switch_wal()");
        sql(server, "checkpoint");
    }
}

/// S17, up to the steps.
fn lost(slot: &str) -> String {
    format!(
        "error: replication slot {slot} has been invalidated, so the changes it held are lost. The usual cause is max_slot_wal_keep_size. Start over with a new slot."
    )
}

/// Connecting to the source fails before anything is paired, so whose the state and the
/// copies are has to be asked for the steps alone.
#[test]
fn a_lost_slot_prints_the_steps_for_its_own_copies_only() {
    let server = forgetful_server();
    let mut pipes = BOTH.map(|to| Pipe::new(&server, to, "rs_s17"));
    for pipe in &pipes {
        for slot in [pipe.name.clone(), format!("{}_other", pipe.name)] {
            let make = format!("select pg_create_logical_replication_slot('{slot}', 'pgoutput')");
            sql(&server, &make);
        }
        pipe.run();
    }
    lose_slots(&server);

    for pipe in &mut pipes {
        let expected = format!("{}{}", lost(&pipe.name), pipe.steps());
        assert_eq!(pipe.refused(), expected);
        pipe.wait_free();

        // The same state and copies, under a config with another slot.
        let (slot, other) = (pipe.name.clone(), format!("{}_other", pipe.name));
        pipe.f.replace(
            &format!("slot = \"{slot}\""),
            &format!("slot = \"{other}\""),
        );
        let without_steps = format!("{}\n", lost(&other));
        assert_eq!(pipe.refused(), without_steps);
        // The copies alone, and the state alone.
        let aside = pipe.f.path("aside.redb");
        fs::rename(pipe.f.state_path(), &aside).unwrap();
        assert_eq!(pipe.refused(), without_steps);
        fs::rename(&aside, pipe.f.state_path()).unwrap();
        pipe.drop_copies();
        assert_eq!(pipe.refused(), without_steps);
    }
}

/// A config that was copied from staging to production, where the database, the slot,
/// and the tables have the same names. Only the server tells the two apart.
#[test]
fn a_lost_slot_prints_no_steps_for_another_servers_copies() {
    let staging = PgServer::shared();
    let production = forgetful_server();
    let pipes = BOTH.map(|to| {
        let theirs = Pipe::new(staging, to, "rs_server");
        let slot = theirs.slot();
        theirs.run();
        let ours = Pipe::new(&production, to, "rs_server");
        let make = format!(
            "select pg_create_logical_replication_slot('{}', 'pgoutput')",
            ours.name
        );
        sql(&production, &make);
        (theirs, slot, ours)
    });
    lose_slots(&production);

    for (theirs, _slot, mut ours) in pipes {
        let before = (theirs.state(), theirs.rows());
        let refused = |ours: &Pipe<'_>, what: &str| {
            let error = error_of(&ours.f.run_binary(TIMEOUT));
            assert_no_steps(&error);
            assert_eq!(error, format!("{}\n", lost(&ours.name)), "{what}");
            assert_eq!((theirs.state(), theirs.rows()), before, "{what}");
        };
        // staging's state, beside a destination without copies
        let own_state = "state_dir  = \"./state\"";
        keep_state_where(&mut ours, &theirs);
        refused(&ours, "the state alone");

        write_where(&mut ours, &theirs);
        if ours.to == To::Postgres {
            ours.f = ours
                .f
                .with_dest_url(&dest_url(staging, "postgres", &theirs.database));
        }
        refused(&ours, "both");

        let its_state = format!("state_dir  = \"{}\"", theirs.state_dir().display());
        ours.f.replace(&its_state, own_state);
        refused(&ours, "the copies alone");
    }
}

#[test]
fn a_second_process_with_the_same_state_dir_is_t2() {
    let server = PgServer::shared();
    for to in BOTH {
        let pipe = Pipe::new(server, to, "rs_t2");
        let _slot = pipe.slot();
        let first = pipe.f.spawn();
        pipe.wait_equal();
        // before it looks at the destination, which the first holds too
        assert_eq!(
            error_of(&pipe.f.run_binary(TIMEOUT)),
            format!(
                "error: the state file {} is in use by another slip-stream process. Each pipeline needs its own `state_dir`.\n",
                pipe.f.state_path().display()
            )
        );
        pipe.insert(3);
        pipe.wait_equal();
        pipe.stop(first);
    }
}

/// Runs `text` as soon as nobody is connected to a database it needs alone.
fn on_databases(server: &PgServer, text: &str) {
    let mut client = server.admin_db("postgres");
    let deadline = Instant::now() + TIMEOUT;
    while let Err(error) = client.batch_execute(text) {
        let in_use = error
            .to_string()
            .contains("is being accessed by other users")
            || error.code() == Some(&::postgres::error::SqlState::OBJECT_IN_USE);
        assert!(in_use && Instant::now() < deadline, "{text}: {error}");
        thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn a_destination_put_back_after_the_fill_is_t7() {
    let server = PgServer::shared();
    for to in BOTH {
        let pipe = Pipe::new(server, to, "rs_t7").in_database("rs_t7");
        let _slot = pipe.slot();
        pipe.run();
        pipe.back_up();
        let position = pipe.position().unwrap();
        pipe.insert(3);
        pipe.run();
        let saved = pipe.saved();
        assert!(position < saved, "{position:?} is not before {saved:?}");
        pipe.put_back();
        assert_eq!(
            pipe.refused(),
            format!(
                "error: {} is behind the state in {}: it is at {position}, and the state at {saved}, for example after a restore of the destination. The changes in between are missing from it. Start over.{}",
                pipe.place(),
                pipe.state_dir().display(),
                pipe.steps(),
                position = lsn::show(position),
                saved = lsn::show(saved)
            )
        );
    }
}

/// The state has the destination without a position only where the copies were written.
#[test]
fn a_destination_put_back_after_the_writing_is_t7() {
    let server = PgServer::shared();
    for to in BOTH {
        let pipe = Pipe::new(server, to, "rs_t7_written").in_database("rs_t7_written");
        let _slot = pipe.slot();
        // The rows, the table's end, and the end of the copies.
        pipe.write_until_flush(3);
        assert_eq!(pipe.position(), None);
        let written_at = written_at(&pipe.state_dir());
        assert_eq!(pipe.saved(), written_at);
        pipe.back_up();
        pipe.insert(3);
        pipe.run();
        let saved = pipe.saved();
        assert!(written_at < saved, "{written_at:?} is not before {saved:?}");
        pipe.put_back();

        let error = pipe.refused();
        assert_eq!(
            error,
            format!(
                "error: {} is behind the state in {}: it has no position, and the state at {}, for example after a restore of the destination. The changes in between are missing from it. Start over.{}",
                pipe.place(),
                pipe.state_dir().display(),
                lsn::show(saved),
                pipe.steps()
            )
        );
        follow_steps(&pipe, &error);
        pipe.run();
        assert_eq!(pipe.rows().len(), 3);
    }
}

/// A table that takes the first copy several reads and pages, for `Pipe::over`.
const MANY_ROWS: &str = "create table {t} (id bigint primary key, note text);
     insert into {t} select g, 'row ' || g from generate_series(1, 4000) g;";

/// Without the flush's number the writing would go on after rows that the copy does not have.
#[test]
fn a_destination_put_back_during_the_writing_is_t7() {
    let server = PgServer::shared();
    for to in BOTH {
        let pipe = Pipe::over(server, to, "rs_t7_writing", MANY_ROWS).in_database("rs_t7_writing");
        let _slot = pipe.slot();
        for flush in [1, 2] {
            pipe.write_until_flush(flush);
            let saved = pipe.state().unwrap();
            assert_eq!((saved.flush, saved.written[0].rows), (flush, flush * 1024));
            if flush == 1 {
                pipe.back_up();
            }
        }
        pipe.put_back();

        let error = pipe.refused();
        assert_eq!(
            error,
            format!(
                "error: {} is behind the state in {}: it has flush 1 of the first copy, and the state flush 2, for example after a restore of the destination. Rows are missing from it. Start over.{}",
                pipe.place(),
                pipe.state_dir().display(),
                pipe.steps()
            )
        );
        // the copy is still hidden, and the steps drop it all the same
        follow_steps(&pipe, &error);
        pipe.run();
        assert_eq!(pipe.rows().len(), 4000);
    }
}

#[test]
fn edited_models_are_t9() {
    let server = PgServer::shared();
    for to in BOTH {
        let mut pipe = Pipe::new(server, to, "rs_t9");
        let _slot = pipe.slot();
        pipe.run();
        let name = pipe.name.clone();
        let filtered = format!("select * from {name} where id > 1");
        let ids = format!("select id from {name}");
        pipe.f.with_models(&[(&name, &filtered), ("more", &ids)]);
        assert_eq!(
            pipe.refused(),
            format!(
                "error: the models are not the ones the copies in {} were made from:\n  edited: {name}\n  added: more\n  Put the model files back as they were, or start over.{}",
                pipe.place(),
                // the copy that is there, and not the ones asked for now
                pipe.steps()
            )
        );

        // comments, spacing, and the case of keywords are not an edit
        let reworded = format!("SELECT *\nFROM public.{name}; -- all of it");
        pipe.f.with_models(&[(&name, &reworded)]);
        pipe.insert(3);
        pipe.run();
    }
}

/// Every name and type is as it was, so only the state can tell.
#[test]
fn a_changed_source_table_is_t10() {
    let server = PgServer::shared();
    for to in BOTH {
        for (name, change, difference) in [
            (
                // two columns of one type swap their names
                "rs_t10_swapped",
                "alter table {t} rename note to spare;
                 alter table {t} rename other to note;
                 alter table {t} rename spare to other;",
                "column `note` was replaced by another column of that name",
            ),
            (
                // the publication has to be told of the new one
                "rs_t10_again",
                "drop table {t};
                 create table {t} (id bigint primary key, note text, other text);
                 alter publication {t} add table {t};",
                "it was dropped and created again",
            ),
        ] {
            let table = "create table {t} (id bigint primary key, note text, other text);
                 insert into {t} values (1, 'one', 'eins')";
            let mut pipe = Pipe::over(server, to, name, table);
            let _slot = pipe.slot();
            let name = pipe.name.clone();
            let model = format!("select id, note from {name}");
            pipe.f.with_models(&[(&name, &model)]);
            pipe.run();
            sql(server, &change.replace("{t}", &name));
            assert_eq!(
                pipe.refused(),
                format!(
                    "error: public.{name} changed on the source since the copies were made: {difference}. The copies may hold rows that no longer match.{}",
                    pipe.steps()
                )
            );
        }
    }
}

/// The key keeps its column, so nothing that is compared with the state has changed. A copy
/// in Postgres could already lack a row by then: 'A' takes the place of 'a' there. So the
/// message says to start over, which works after its steps.
#[test]
fn an_identity_index_that_is_replaced_under_a_pipeline_is_s31() {
    let server = PgServer::shared();
    sql(
        server,
        "create schema rs_loose; create extension citext schema rs_loose",
    );
    // where the copy goes, which has the key's type too
    server
        .admin_db("slip_dest")
        .batch_execute("create schema rs_loose; create extension citext schema rs_loose")
        .unwrap();
    for to in BOTH {
        let table = "create table {t} (id rs_loose.citext not null, note text);
             create unique index {t}_id on {t} (id);
             alter table {t} replica identity using index {t}_id;
             insert into {t} values ('a', 'one')";
        let pipe = Pipe::over(server, to, "rs_loose_key", table);
        let _slot = pipe.slot();
        pipe.run();
        let name = &pipe.name;
        sql(
            server,
            &format!(
                "create unique index {name}_k on {name} (id text_ops);
                 alter table {name} replica identity using index {name}_k;
                 drop index {name}_id;
                 insert into {name} values ('A', 'two')"
            ),
        );
        let error = pipe.refused();
        assert_eq!(
            error,
            format!(
                "error: public.{name} takes its key from the index {name}_k, which tells values of id apart that Postgres calls equal: the copy could miss rows\n  ALTER TABLE public.{name} ADD PRIMARY KEY (id), REPLICA IDENTITY DEFAULT;\n  Postgres refuses this while two rows have values there that it calls equal: change these first.\n  From then on, it refuses to write a row whose values there it calls equal to another row's: check first that no application does.\n  ADD PRIMARY KEY builds an index, and locks the table meanwhile.\n  If slip-stream has copied the table already, start over after these steps (docs/postgres-destination-setup.md, \"Starting over\"): rows may be missing from the copy.\n"
            )
        );
        sql(
            server,
            &format!("update {name} set id = 'b' where note = 'two'"),
        );
        for step in error.lines().filter(|line| line.ends_with(';')) {
            sql(server, step);
        }
        follow_steps(&pipe, &pipe.steps());
        pipe.run();
        assert_eq!(pipe.rows().len(), 2);
    }
}

/// The state file has the last key that was read, and that is a customer's value.
#[test]
fn no_output_has_a_key_value() {
    const SECRET: &str = "s3cret";
    let server = PgServer::shared();
    for to in BOTH {
        let table = "create table {t} (id text primary key, note text);
             insert into {t} select 's3cret ' || lpad(g::text, 5, '0'), 'n' from generate_series(1, 4000) g;";
        let pipe = Pipe::over(server, to, "rs_secret", table);
        let _slot = pipe.slot();
        let stopped = pipe.read_one_batch();
        let resumed = pipe.read_one_batch();
        let resuming = "\ninfo: resuming the first copy after 1024 rows read\n";
        assert!(resumed.contains(resuming), "{resumed}");

        // a key that is cut short
        let backup = pipe.f.path("backup.redb");
        fs::copy(pipe.f.state_path(), &backup).unwrap();
        let mut state = open_state(&pipe.state_dir()).unwrap();
        let read = state.saved().read[0].clone();
        let key = read.after.unwrap();
        assert!(key.starts_with(format!("{SECRET} 02048").as_bytes()));
        let altered = Progress {
            after: Some(key.slice(..key.len() - 1)),
            ..read
        };
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(state.rows_read(0, altered)).unwrap();
        drop(state);
        let error = pipe.refused();
        assert_eq!(
            error,
            format!(
                "error: the state file {} is damaged: its entry `read` cannot be read. If it is this pipeline's, delete it and start slip-stream again: it then gives the steps to start over.\n",
                pipe.f.state_path().display()
            )
        );

        fs::copy(&backup, pipe.f.state_path()).unwrap();
        pipe.wait_free();
        let ended = pipe.run();
        assert!(ended.contains("\ninfo: read 1952 rows in "), "{ended}");
        for output in [stopped, resumed, error, ended] {
            assert!(!output.contains(SECRET), "{to:?}: {output}");
        }
    }
}

/// Makes slot `to` a copy of slot `from`, at the same position.
fn copy_slot(server: &PgServer, from: &str, to: &str) {
    let copy = format!("select pg_copy_logical_replication_slot('{from}', '{to}')");
    sql(server, &copy);
}

fn drop_slot(server: &PgServer, slot: &str) {
    sql(
        server,
        &format!("select pg_drop_replication_slot('{slot}')"),
    );
}

/// As after a kill between the destination's commit and the save, but with more in
/// between: the state and the slot are put back to where they were before a run.
#[test]
fn what_the_destination_has_is_not_written_again() {
    let server = PgServer::shared();
    for to in BOTH {
        let pipe = Pipe::new(server, to, "rs_ahead");
        let _slot = pipe.slot();
        pipe.run();
        let (name, saved) = (&pipe.name, pipe.saved());
        let backup = pipe.f.path("backup.redb");
        fs::copy(pipe.f.state_path(), &backup).unwrap();
        let before = format!("{name}_before");
        copy_slot(server, name, &before);
        pipe.insert(3);
        pipe.insert(4);
        pipe.run();
        let held = pipe.position().unwrap();
        fs::copy(&backup, pipe.f.state_path()).unwrap();
        drop_slot(server, name);
        copy_slot(server, &before, name);
        drop_slot(server, &before);
        assert_eq!(confirmed_flush_lsn(server, name), saved);

        // A row that is written again loses this.
        if to == To::Postgres {
            let touch = format!("update {name}.{name} set note = 'touched' where id in (3, 4)");
            let mut client = server.admin_db(&pipe.database);
            client.batch_execute(&touch).unwrap();
        }
        let running = pipe.f.spawn();
        let resuming = format!(
            "\ninfo: resuming after {}; the destination already has everything up to {}\n",
            lsn::show(saved),
            lsn::show(held)
        );
        running.wait_stderr(|stderr| stderr.contains(&resuming), TIMEOUT);
        pipe.insert(5);
        let deadline = Instant::now() + TIMEOUT;
        while !pipe.rows().contains_key("5") {
            assert!(Instant::now() < deadline, "{to:?}: row 5 did not arrive");
            thread::sleep(Duration::from_millis(20));
        }
        pipe.stop(running);
        match to {
            To::File => {
                let lines = complete_lines(&pipe.f.changes_path());
                let upserts = |id: i64| {
                    let start = format!(r#"{{"model":"{name}","op":"upsert","key":{{"id":{id}}}"#);
                    let lines = lines.iter().filter(|line| line.starts_with(&start));
                    lines.count()
                };
                assert_eq!([1, 2, 3, 4, 5].map(upserts), [1; 5]);
            }
            To::Postgres => {
                let rows = pipe.rows();
                for id in ["3", "4"] {
                    assert_eq!(rows[id][1].as_deref(), Some("touched"));
                }
            }
        }
        // The state went through them all the same, and beyond.
        assert_eq!(pipe.position(), Some(pipe.saved()));
        assert!(pipe.saved() > held);
    }
}

/// S29, for a slot that is at `confirmed` with the state at `saved`.
fn slot_past(pipe: &Pipe<'_>, confirmed: Position, saved: Position) -> String {
    assert!(saved < confirmed, "{confirmed:?} is not past {saved:?}");
    format!(
        "error: the source's slot has confirmed position {confirmed}, past the state's position {saved}: the changes in between are missing from the copies. Another program may have read from the slot, or the state folder is an older copy.{}",
        pipe.steps(),
        confirmed = lsn::show(confirmed),
        saved = lsn::show(saved)
    )
}

#[test]
fn an_older_state_file_is_s29() {
    let server = PgServer::shared();
    for to in BOTH {
        let pipe = Pipe::new(server, to, "rs_older");
        let _slot = pipe.slot();
        pipe.run();
        let saved = pipe.saved();
        let backup = pipe.f.path("backup.redb");
        fs::copy(pipe.f.state_path(), &backup).unwrap();
        pipe.insert(3);
        pipe.run();
        let confirmed = wait_confirmed(server, &pipe.name, pipe.saved());
        fs::copy(&backup, pipe.f.state_path()).unwrap();
        assert_eq!(pipe.refused(), slot_past(&pipe, confirmed, saved));
    }
}

#[test]
fn a_moved_slot_is_s29() {
    let server = PgServer::shared();
    for to in BOTH {
        let pipe = Pipe::new(server, to, "rs_moved");
        let _slot = pipe.slot();
        pipe.run();
        pipe.insert(3);
        let advance = format!(
            "select pg_replication_slot_advance('{}', pg_current_wal_flush_lsn())",
            pipe.name
        );
        sql(server, &advance);
        let confirmed = confirmed_flush_lsn(server, &pipe.name);
        assert_eq!(pipe.refused(), slot_past(&pipe, confirmed, pipe.saved()));
    }
}

/// A slot of the same name, at a position between two that slip-stream confirmed. Only
/// a copy of another slot can be there: a new one is at the end of the WAL, which is S29.
#[test]
fn a_replaced_slot_is_s30() {
    let server = PgServer::shared();
    for to in BOTH {
        let pipe = Pipe::new(server, to, "rs_replaced");
        let _slot = pipe.slot();
        pipe.run();
        sql(server, "select pg_logical_emit_message(true, '', 'x')");
        let between = Slot::logical(server, &format!("{}_between", pipe.name));
        pipe.insert(3);
        pipe.run();
        let name = &pipe.name;
        drop_slot(server, name);
        copy_slot(server, &between.name, name);
        let (confirmed, saved) = (confirmed_flush_lsn(server, name), pipe.saved());
        assert!(confirmed < saved, "{confirmed:?} is not before {saved:?}");
        assert_eq!(
            pipe.refused(),
            format!(
                "error: the source's slot has confirmed position {confirmed}, behind the state's position {saved}, at a position slip-stream never confirmed: the slot was most likely replaced, and continuing could skip changes.{}",
                pipe.steps(),
                confirmed = lsn::show(confirmed),
                saved = lsn::show(saved)
            )
        );
    }
}

/// A crash puts a slot back at the position Postgres last saved for it.
/// Postgres saves a logical slot when a confirmation moves its catalog_xmin
/// or restart_lsn, which only a RUNNING_XACTS record the slot has decoded
/// allows. Here that is the checkpoint's: the confirmation after it saves
/// the slot, and the later ones save nothing, since a new server's bgwriter
/// writes its first RUNNING_XACTS 15 s after it starts. The crash then puts
/// the slot behind the state, at a position slip-stream confirmed.
#[test]
fn a_source_crash_stops_neither_destination() {
    thread::scope(|scope| {
        for to in BOTH {
            scope.spawn(move || a_source_crash_does_not_stop(to));
        }
    });
}

fn a_source_crash_does_not_stop(to: To) {
    let mut server = PgServer::start(&[], &[]);
    let pipe = Pipe::new(&server, to, "rs_crash");
    // no Slot guard: the crash would end its session, and the server goes
    // with the test anyway
    let name = pipe.name.clone();
    sql(
        &server,
        &format!("select pg_create_logical_replication_slot('{name}', 'pgoutput')"),
    );
    let first = confirmed_flush_lsn(&server, &name);
    let running = pipe.f.spawn();
    // a transaction before the checkpoint, or its record has no newer catalog_xmin
    pipe.insert(3);
    pipe.copied_and_confirmed();
    sql(&server, "checkpoint");
    pipe.insert(4);
    pipe.copied_and_confirmed();
    pipe.insert(5);
    pipe.copied_and_confirmed();
    pipe.stop(running);
    let saved = pipe.saved();
    let Pipe { database, f, .. } = pipe;

    server.restart_immediately();
    let after = confirmed_flush_lsn(&server, &name);
    // the crash must have put the slot behind the state, or S30 never had a
    // chance to fire, and past its first position, so only the source's records
    // keep it quiet
    assert!(
        after < saved,
        "{to:?}: slot {after:?} not behind the state {saved:?}"
    );
    assert!(
        after > first,
        "{to:?}: slot {after:?} not past its first position {first:?}"
    );
    let pipe = Pipe {
        server: &server,
        to,
        name,
        database,
        f,
    };
    pipe.insert(6);
    let stderr = pipe.run();
    let resuming = format!("\ninfo: resuming after {}\n", lsn::show(saved));
    assert!(stderr.contains(&resuming), "{stderr}");
    assert_eq!(pipe.rows().len(), 6);
}

/// The reads of tables in schema public that a server's `log` has, in order. Each is a table
/// with the key that a read of the whole table goes on after, or the keys of the rows that are
/// read again.
fn reads_in(log: &str) -> Vec<String> {
    let statements = log
        .lines()
        .filter_map(|line| line.split_once("statement: "));
    let reads = statements.filter(|(_, sql)| sql.starts_with("SELECT "));
    let reads = reads.filter_map(|(_, sql)| sql.split_once(" FROM ONLY public."));
    let read = |(_, sql): (&str, &str)| {
        let table = sql.split(' ').next().unwrap();
        let keys: Vec<&str> = sql.split('\'').skip(1).step_by(2).collect();
        match (sql.contains(" LIMIT "), &keys[..]) {
            (true, []) => format!("{table} from its start"),
            (true, keys) => format!("{table} after {}", keys.join(", ")),
            (false, keys) => format!("{table} again {}", keys.join(", ")),
        }
    };
    reads.map(read).collect()
}

/// Each run of a pipeline begins in the step that the one before it ended in, and ends in the
/// next one: while the second table is read, while a row is read again, while the copies are
/// written, and before they are live. What the runs read is in the server's log.
#[test]
fn a_start_in_every_step_goes_on_there() {
    thread::scope(|scope| {
        for to in BOTH {
            for how in [How::Stopped, How::Killed] {
                scope.spawn(move || a_start_goes_on(to, how));
            }
        }
    });
}

fn a_start_goes_on(to: To, how: How) {
    let server = PgServer::start(&[], &[("log_statement", "all")]);
    let table = "create table {t} (id bigint primary key, note text);
         alter table {t} alter note set storage external;
         insert into {t} select g, 'row ' || g from generate_series(1, 2000) g;
         insert into {t} values (2001, repeat('x', 3000));
         create table {t}_b (id bigint primary key, note text);
         insert into {t}_b select g, 'row ' || g from generate_series(1, 2000) g;";
    let mut pipe = Pipe::over(&server, to, "rs_steps", table);
    let first = pipe.name.clone();
    let second = format!("{first}_b");
    let add = format!("alter publication {first} add table {second}");
    sql(&server, &add);
    let models = [&first, &second].map(|table| format!("select * from {table}"));
    pipe.f
        .with_models(&[(&first, &models[0]), (&second, &models[1])]);
    let _slot = pipe.slot();
    let mut logged = 0;
    let mut reads = || {
        let log = fs::read_to_string(server.dir.join("log")).unwrap();
        let reads = reads_in(&log).split_off(logged);
        logged += reads.len();
        reads
    };
    let says = |stderr: &str, line: &str| {
        let line = format!("\ninfo: {line}\n");
        assert!(stderr.contains(&line), "{to:?}, {how:?}: no {line}{stderr}");
    };

    // Ends in step 1, with the first table read and a part of the second.
    let mut held = HeldReads::of(&server, &second);
    let running = pipe.f.spawn();
    held.wait_for(is_read_after(1024), TIMEOUT);
    pipe.end(running, how, || held.release());
    assert_eq!(
        reads(),
        [
            format!("{first} from its start"),
            format!("{first} after 1024"),
            format!("{first} after 2001"),
            format!("{second} from its start"),
            format!("{second} after 1024"),
        ]
    );
    let saved = state_left(&pipe.f);
    assert_eq!(saved.first_copy, FirstCopy::Read);
    assert!(saved.read[0].done && !saved.read[1].done, "{saved:?}");
    // A stop saves what was read. Before a kill that may not have been due yet.
    let of_second = saved.read[1].rows;
    let is_saved = of_second == 1024;
    assert!(is_saved || how == How::Killed && of_second == 0);

    // Ends in step 2, while the source waits to read the moved row again.
    let moves = format!("update {first} set id = 0 where id = 2001");
    sql(&server, &moves);
    let mut held = HeldReads::of(&server, &first);
    let running = pipe.f.spawn();
    held.wait_for(is_read_again, TIMEOUT);
    let stderr = pipe.end(running, how, || held.release());
    let read = 2001 + of_second;
    says(
        &stderr,
        &format!("resuming the first copy after {read} rows read"),
    );
    let mut expected = vec![
        format!("{second} after 1024"),
        format!("{second} after 2000"),
        format!("{first} again 0"),
    ];
    if !is_saved {
        expected.insert(0, format!("{second} from its start"));
    }
    assert_eq!(reads(), expected);
    let saved = state_left(&pipe.f);
    let FirstCopy::CatchUp { end, .. } = saved.first_copy else {
        panic!("{saved:?}");
    };

    // Ends in step 3: a stop before the first row is written, and a kill between the two
    // tables. Nothing can hold a change file there, so that kill comes after the last row.
    let mut held = HeldReads::of(&server, "pg_catalog.pg_settings");
    let running = pipe.f.spawn();
    held.wait_for(|query| query.contains("max_slot_wal_keep_size"), TIMEOUT);
    let stderr = if (to, how) == (To::Postgres, How::Killed) {
        let copy = hidden(&first, &second);
        let mut holder = server.admin_db(&pipe.database);
        let lock = format!("begin; lock table {copy} in share mode");
        holder.batch_execute(&lock).unwrap();
        let oid = format!("select '{copy}'::regclass::oid");
        let oid: u32 = holder.query_one(&oid, &[]).unwrap().get(0);
        held.release();
        let waits = "select exists (select 1 from pg_locks where not granted and relation";
        let otherwise = "nothing was written to the second copy";
        wait_until(&server, &format!("{waits} = {oid})"), otherwise);
        pipe.end(running, how, || holder.batch_execute("commit").unwrap())
    } else {
        if how == How::Killed {
            held.wait_for(|query| query.contains("wal_segment_size"), TIMEOUT);
        }
        pipe.end(running, how, || held.release())
    };
    let at = lsn::show(saved.position);
    let end = lsn::show(end);
    says(
        &stderr,
        &format!("resuming the first copy at {at}; catching up to {end}"),
    );
    assert_eq!(reads(), [format!("{first} again 0")]);
    if how == How::Stopped {
        // And once more in the middle. Its start is not seen, for it runs in this process.
        pipe.write_until_flush(1);
    }
    let saved = state_left(&pipe.f);
    assert_eq!(saved.first_copy, FirstCopy::Write);
    let written: u64 = saved.written.iter().map(|table| table.rows).sum();
    let expected = match (to, how) {
        (_, How::Stopped) => 1024,
        (To::Postgres, How::Killed) => 2001,
        (To::File, How::Killed) => 4001,
    };
    assert_eq!(written, expected, "{to:?}, {how:?}");

    // Ends in step 4, in which the server cannot decode the first change: the copies are
    // written, and not live.
    pipe.insert(3000);
    let mut held = HeldReads::of(&server, "pg_catalog.pg_publication");
    let running = pipe.f.spawn();
    held.wait_for(|query| query.starts_with("START_REPLICATION"), TIMEOUT);
    let stderr = pipe.end(running, how, || held.release());
    says(
        &stderr,
        &format!("resuming the first copy after {written} rows written"),
    );
    let rest = format!("\ninfo: wrote {} rows in ", 4001 - written);
    assert!(stderr.contains(&rest), "{to:?}, {how:?}: {stderr}");
    let saved = state_left(&pipe.f);
    let FirstCopy::Written { end, .. } = saved.first_copy else {
        panic!("{saved:?}");
    };
    assert!(saved.position < end, "{saved:?}");

    let stderr = pipe.run();
    let at = lsn::show(saved.position);
    let end = lsn::show(end);
    says(
        &stderr,
        &format!("resuming after {at}; catching up to the fill end {end}"),
    );
    let expected = source_rows(&server, &second, "id, note");
    assert_eq!(pipe.rows_of(&second), expected);
    assert_eq!(reads(), Vec::<String>::new());
}
