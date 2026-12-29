//! Restarts, run through the binary for both kinds of destination: whether the state
//! file, the copies, and the source's slot still belong together, what is said when they
//! do not, and that the steps to start over work as they are printed.

mod support;

use std::fs;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::Value;
use slip_stream::position::Position;
use slip_stream::state::{Saved, State, StateDir};
use support::copy::{Rows, copy_rows, hidden, source_rows, wait_rows};
use support::pg::PgServer;
use support::stream::{
    Running, Slot, StreamFixture, complete_lines, confirmed_flush_lsn, dest_url, position_in,
    replay, wait_confirmed, wait_schema_unlocked, wait_slot_inactive,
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

/// A pipeline of one table, `(id bigint primary key, note text)`. The table, its model,
/// the publication, the slot, and the schema of the copy are all called `name`.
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
    server.admin().batch_execute(text).unwrap();
}

impl<'a> Pipe<'a> {
    /// `name` gets an ending for each kind of destination. The slot is not made.
    fn new(server: &'a PgServer, to: To, name: &str) -> Pipe<'a> {
        let name = match to {
            To::File => format!("{name}_f"),
            To::Postgres => format!("{name}_p"),
        };
        sql(
            server,
            &format!(
                "create table {name} (id bigint primary key, note text);
                 alter table {name} replica identity full;
                 insert into {name} values (1, 'one'), (2, 'two');
                 create publication {name} for table {name};"
            ),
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
        match self.to {
            To::File => match self.f.changes_path().exists() {
                true => replay(&self.f.changes_path(), &self.name).0,
                false => Rows::new(),
            },
            To::Postgres => {
                let copy = format!("{0}.{0}", self.name);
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

    /// Waits until nothing holds the slot and the schema.
    fn wait_free(&self) {
        wait_slot_inactive(self.server, &self.name);
        if self.to == To::Postgres {
            wait_schema_unlocked(self.server, &self.name);
        }
    }

    /// The error a run ends with, and that it changed neither the state nor the copies.
    fn refused(&self) -> String {
        let before = (self.state(), self.rows());
        let error = error_of(&self.f.run_binary(TIMEOUT));
        assert_eq!(
            (self.state(), self.rows()),
            before,
            "{:?}: {error}",
            self.to
        );
        error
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
                "in the destination:\n    DROP TABLE IF EXISTS {name}.{name}, {}, {name}._slip_stream_progress, {name}._slip_stream_tables, {name}._slip_stream_models, {name}._slip_stream_types;",
                hidden(name, name)
            ),
        };
        format!("{}\n", self.f.start_over(&destination, name))
    }

    /// What the state file says, if there is one. Only while nothing runs.
    fn state(&self) -> Option<Saved> {
        let state = State::open(&StateDir::new(&self.state_dir())).unwrap();
        state.map(|state| state.saved().clone())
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
                "the slot is at {confirmed}, and the destination at {position:?}"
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
        let resuming = format!("\ninfo: resuming after {saved}\n");
        assert!(stderr.contains(&resuming), "{stderr}");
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
        assert_eq!(
            pipe.refused(),
            format!(
                "error: {} has the state of copies that are not in {}. If the destination's settings changed, put them back. Otherwise start over.{}",
                pipe.state_dir().display(),
                pipe.place(),
                pipe.steps()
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
        let mut pipe = Pipe::new(server, to, "rs_t7");
        let _slot = pipe.slot();
        if to == To::Postgres {
            on_databases(server, "create database rs_t7");
            pipe.database = "rs_t7".to_string();
            pipe.f = pipe.f.with_dest_url(&dest_url(server, "postgres", "rs_t7"));
        }
        pipe.run();
        let backup = pipe.f.path("backup.jsonl");
        match to {
            To::File => {
                fs::copy(pipe.f.changes_path(), &backup).unwrap();
            }
            To::Postgres => on_databases(server, "create database rs_t7_backup template rs_t7"),
        }
        let position = pipe.position().unwrap();
        pipe.insert(3);
        pipe.run();
        let saved = pipe.saved();
        assert!(position < saved, "{position} is not before {saved}");
        match to {
            To::File => {
                fs::copy(&backup, pipe.f.changes_path()).unwrap();
            }
            To::Postgres => {
                on_databases(server, "drop database rs_t7");
                on_databases(server, "alter database rs_t7_backup rename to rs_t7");
            }
        }
        assert_eq!(
            pipe.refused(),
            format!(
                "error: {} is behind the state in {}: it is at {position}, and the state at {saved}, for example after a restore of the destination. The changes in between are missing from it. Start over.{}",
                pipe.place(),
                pipe.state_dir().display(),
                pipe.steps()
            )
        );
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
            "\ninfo: resuming after {saved}; the destination already has everything up to {held}\n"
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
    assert!(saved < confirmed, "{confirmed} is not past {saved}");
    format!(
        "error: the source's slot has confirmed position {confirmed}, past the state's position {saved}: the changes in between are missing from the copies. Another program may have read from the slot, or the state folder is an older copy.{}",
        pipe.steps()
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
        assert!(confirmed < saved, "{confirmed} is not before {saved}");
        assert_eq!(
            pipe.refused(),
            format!(
                "error: the source's slot has confirmed position {confirmed}, behind the state's position {saved}, at a position slip-stream never confirmed: the slot was most likely replaced, and continuing could skip changes.{}",
                pipe.steps()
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
        "{to:?}: slot {after} not behind the state {saved}"
    );
    assert!(
        after > first,
        "{to:?}: slot {after} not past its first position {first}"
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
    let resuming = format!("\ninfo: resuming after {saved}\n");
    assert!(stderr.contains(&resuming), "{stderr}");
    assert_eq!(pipe.rows().len(), 6);
}
