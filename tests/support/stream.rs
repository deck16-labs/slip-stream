//! A pipeline folder whose source is a throwaway server, ways to run the
//! binary on it, ways to watch its change file and replication slot, a replay
//! of the change file, and a seeded random number generator.

use std::collections::{BTreeMap, HashMap};
use std::env;
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom};
use std::ops::{Deref, DerefMut};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::Value;
use slip_stream::dest::postgres::checks::lock_key;
use slip_stream::engine::Timings;
use slip_stream::pairing::PairingId;
use slip_stream::position::Position;
use slip_stream::run::{RunError, run_pipeline};
use slip_stream::source::postgres::lsn;
use slip_stream::source::{Source, StreamNames};
use slip_stream::state::{FirstCopy, NewPipeline, Opened, Saved, State, StateDir};

use super::pg::{PG_PASSWORD, PgServer, signal};
use super::{Fixture, TableName, names::is_valid_name};

/// A destination URL for `user` (with the test password) in `database` on
/// `server`, over TCP without TLS.
pub fn dest_url(server: &PgServer, user: &str, database: &str) -> String {
    format!(
        "postgres://{user}:{PG_PASSWORD}@127.0.0.1:{}/{database}?sslmode=disable",
        server.port
    )
}

/// How long a process gets to exit after SIGTERM before it is killed.
const TERM_GRACE: Duration = Duration::from_secs(10);

/// How often the file and the slot are looked at while waiting.
const POLL: Duration = Duration::from_millis(20);

/// A `Fixture` whose source is `server` and whose destination is
/// `changes.jsonl` in the fixture's folder. Its one model copies a whole table,
/// until `with_models` replaces it. The source lines read `key = value`, so
/// tests can `replace` one.
pub struct StreamFixture {
    fixture: Fixture,
}

/// The name of the model that copies `table`: the table's, or `changes` when
/// that is no model name.
fn model_name(table: &TableName) -> &str {
    match is_valid_name(&table.name) {
        true => &table.name,
        false => "changes",
    }
}

impl StreamFixture {
    /// `table` is `table` or `schema.table`, as they are and without quotes.
    pub fn new(server: &PgServer, table: &str, publication: &str, slot: &str) -> StreamFixture {
        let tmp = tempfile::tempdir().unwrap();
        let dir = fs::canonicalize(tmp.path()).unwrap();
        let mut fixture = Fixture {
            env: HashMap::from([("SLIP_TEST_PG_PASSWORD".to_string(), PG_PASSWORD.into())]),
            config: String::new(),
            dir,
            _tmp: tmp,
        };
        let config = format!(
            r#"state_dir  = "./state"
models_dir = "./models"

[source.app]
kind = "postgres"
host = "127.0.0.1"
port = {port}
database = "slip"
user = "postgres"
password_env = "SLIP_TEST_PG_PASSWORD"
sslmode = "disable"
publication = "{publication}"
slot = "{slot}"

[destination.out]
kind = "jsonl"
path = "{changes}"
"#,
            port = server.port,
            changes = fixture.path("changes.jsonl").display(),
        );
        fixture.set_config(&config);
        let table = TableName::parse(table).unwrap();
        let sql = format!("select * from {}", table.sql());
        fixture.write(&format!("models/{}.sql", model_name(&table)), sql);
        StreamFixture { fixture }
    }

    /// Replaces the model files with `models`, each a name and its SQL.
    pub fn with_models(&mut self, models: &[(&str, &str)]) {
        fs::remove_dir_all(self.path("models")).unwrap();
        for (name, sql) in models {
            self.write(&format!("models/{name}.sql"), sql);
        }
    }

    /// Like `new`, but the destination is a Postgres schema `schema` in
    /// database `slip_dest` on `server`, reached as the superuser through
    /// `SLIP_TEST_DEST_URL`.
    pub fn postgres(
        server: &PgServer,
        table: &str,
        publication: &str,
        slot: &str,
        schema: &str,
    ) -> StreamFixture {
        let mut f = StreamFixture::new(server, table, publication, slot);
        let jsonl = format!(
            "kind = \"jsonl\"\npath = \"{}\"\n",
            f.changes_path().display()
        );
        f.replace(
            &jsonl,
            &format!(
                "kind = \"postgres\"\nurl_env = \"SLIP_TEST_DEST_URL\"\nschema = \"{schema}\"\n"
            ),
        );
        f.with_dest_url(&dest_url(server, "postgres", "slip_dest"))
    }

    /// Points `SLIP_TEST_DEST_URL` at `url`.
    pub fn with_dest_url(mut self, url: &str) -> StreamFixture {
        self.fixture.set_env("SLIP_TEST_DEST_URL", url);
        self
    }

    pub fn config_path(&self) -> PathBuf {
        self.fixture.config_path()
    }

    /// The change file the config names.
    pub fn changes_path(&self) -> PathBuf {
        self.fixture.path("changes.jsonl")
    }

    /// The state file, which the first start makes.
    pub fn state_path(&self) -> PathBuf {
        self.fixture.path("state/state.redb")
    }

    /// What ends a message that says to start over: the state file's step, then
    /// `destination`, then the source's, which makes `slot` anew.
    pub fn start_over(&self, destination: &str, slot: &str) -> String {
        format!(
            "\n  To start over, delete the state file, if it is there:\n    rm -f {}\n  then {destination}\n  and on the source:\n    SELECT pg_drop_replication_slot('{slot}');\n    SELECT pg_create_logical_replication_slot('{slot}', 'pgoutput');",
            self.state_path().display()
        )
    }

    /// The destination's part of those steps for the change file.
    pub fn move_aside(&self) -> String {
        let path = self.changes_path();
        format!(
            "move the change file aside:\n    mv {path} {path}.old",
            path = path.display()
        )
    }

    /// `slip-stream run` on this fixture, with only the fixture's
    /// environment, from its folder.
    pub fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_slip-stream"));
        command
            .env_clear()
            .envs(&self.fixture.env)
            .current_dir(self.fixture.dir())
            .arg("run")
            .arg("--config")
            .arg(self.config_path());
        command
    }

    /// Starts the binary. It is killed if the result is dropped while it
    /// still runs, so a failed assertion never leaves it behind.
    pub fn spawn(&self) -> Running {
        let mut child = self
            .command()
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        // read while it runs, so a full pipe never stalls it
        let stdout = Arc::new(Mutex::new(Vec::new()));
        let stderr = Arc::new(Mutex::new(Vec::new()));
        let readers = vec![
            read_all(child.stdout.take().unwrap(), stdout.clone()),
            read_all(child.stderr.take().unwrap(), stderr.clone()),
        ];
        Running {
            child,
            stdout,
            stderr,
            readers,
        }
    }

    /// Runs the binary until it exits or `timeout` passes; then sends SIGTERM,
    /// and SIGKILL if it is still running after a grace period.
    pub fn run_binary(&self, timeout: Duration) -> Output {
        self.spawn().wait(timeout)
    }
}

/// Runs the steps to start over at the end of `error` as they are printed: each command
/// is on a line of its own, under a line that says where it goes. `database` is the
/// destination's, on `server` too.
pub fn follow_steps(server: &PgServer, database: &str, error: &str) {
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
            run_sql(&mut server.admin(), command).unwrap();
        } else if heading.contains("in the destination") {
            server.admin_db(database).batch_execute(command).unwrap();
        } else {
            let status = Command::new("sh").args(["-c", command]).status().unwrap();
            assert!(status.success(), "{command}");
        }
    }
    // the state file, the copies, and the slot, which is dropped and made
    assert_eq!(commands, 4, "{error}");
}

/// Runs `f`'s pipeline in this process with `timings`, for as long as `limit`;
/// gives the error that ends it. `meanwhile` runs beside it.
pub fn error_within(
    f: &StreamFixture,
    timings: Timings,
    limit: Duration,
    meanwhile: impl FnOnce(),
) -> Option<RunError> {
    let pipeline = f.load().unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let run = runtime.spawn(async move {
        let run = run_pipeline(&pipeline, timings, std::future::pending());
        tokio::time::timeout(limit, run).await
    });
    meanwhile();
    let ended = runtime.block_on(run).unwrap().ok()?;
    Some(ended.unwrap_err())
}

impl Deref for StreamFixture {
    type Target = Fixture;

    fn deref(&self) -> &Fixture {
        &self.fixture
    }
}

impl DerefMut for StreamFixture {
    fn deref_mut(&mut self) -> &mut Fixture {
        &mut self.fixture
    }
}

/// A running `slip-stream`, with its output collected as it runs. Dropping
/// it kills and reaps the process; during a panic it also prints what the
/// process wrote to stderr.
pub struct Running {
    child: Child,
    stdout: Arc<Mutex<Vec<u8>>>,
    stderr: Arc<Mutex<Vec<u8>>>,
    readers: Vec<JoinHandle<()>>,
}

impl Running {
    pub fn id(&self) -> u32 {
        self.child.id()
    }

    /// Polls what the process has written to stdout until `pred` holds;
    /// panics, showing it, after `timeout`.
    pub fn wait_stdout(&self, pred: impl Fn(&str) -> bool, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        loop {
            let stdout = String::from_utf8_lossy(&self.stdout.lock().unwrap()).into_owned();
            if pred(&stdout) {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "stdout did not get what was expected within {timeout:?}:\n{stdout}"
            );
            thread::sleep(POLL);
        }
    }

    /// Polls what the process has written to stderr until `pred` holds;
    /// panics, showing it, after `timeout`.
    pub fn wait_stderr(&self, pred: impl Fn(&str) -> bool, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        loop {
            let stderr = String::from_utf8_lossy(&self.stderr.lock().unwrap()).into_owned();
            if pred(&stderr) {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "stderr did not get what was expected within {timeout:?}:\n{stderr}"
            );
            thread::sleep(POLL);
        }
    }

    /// How the process ended, if it has. Joins the output readers first, so
    /// that the stderr a panic prints is complete.
    pub fn exited(&mut self) -> Option<ExitStatus> {
        let status = self.child.try_wait().unwrap()?;
        self.join_readers();
        Some(status)
    }

    /// Kills the process with SIGKILL, as a crash would, reaps it, and returns
    /// what it wrote. Panics, showing its stderr, if it had already exited by
    /// itself.
    pub fn kill(mut self) -> Output {
        if let Some(status) = self.child.try_wait().unwrap() {
            panic!(
                "slip-stream (pid {}) exited by itself, {status}, before it was killed",
                self.child.id()
            );
        }
        self.child.kill().unwrap();
        self.finish()
    }

    /// Sends SIGTERM and waits for the process to exit.
    pub fn stop(mut self) -> Output {
        if self.child.try_wait().unwrap().is_none() {
            terminate(&self.child);
        }
        self.finish()
    }

    /// Waits up to `timeout` for the process to exit by itself, then stops it
    /// as `stop` does.
    pub fn wait(mut self, timeout: Duration) -> Output {
        if !wait_until_exit(&mut self.child, timeout) {
            terminate(&self.child);
        }
        self.finish()
    }

    /// Waits for the exit, killing the process after a grace period, and
    /// collects its output.
    fn finish(&mut self) -> Output {
        if !wait_until_exit(&mut self.child, TERM_GRACE) {
            self.child.kill().unwrap();
        }
        let status = self.child.wait().unwrap();
        self.join_readers();
        Output {
            status,
            stdout: self.stdout.lock().unwrap().clone(),
            stderr: self.stderr.lock().unwrap().clone(),
        }
    }

    /// Waits until the output of a process that has ended is all read.
    fn join_readers(&mut self) {
        for reader in self.readers.drain(..) {
            reader.join().unwrap();
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        if thread::panicking() {
            let stderr = self.stderr.lock().map(|e| e.clone()).unwrap_or_default();
            eprintln!(
                "slip-stream (pid {}) wrote to stderr:\n{}",
                self.child.id(),
                String::from_utf8_lossy(&stderr)
            );
        }
    }
}

/// Sends SIGTERM to `child`.
pub fn terminate(child: &Child) {
    let status = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(status.success(), "kill -TERM {} failed", child.id());
}

/// Reads `pipe` to its end into `into`, on another thread.
fn read_all(mut pipe: impl Read + Send + 'static, into: Arc<Mutex<Vec<u8>>>) -> JoinHandle<()> {
    thread::spawn(move || {
        let mut chunk = [0; 4096];
        loop {
            match pipe.read(&mut chunk) {
                Ok(0) | Err(_) => return,
                Ok(n) => into.lock().unwrap().extend_from_slice(&chunk[..n]),
            }
        }
    })
}

/// Whether `child` exited within `timeout`.
fn wait_until_exit(child: &mut Child, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if child.try_wait().unwrap().is_some() {
            return true;
        }
        thread::sleep(POLL);
    }
    child.try_wait().unwrap().is_some()
}

/// Polls the fixture's change file until `pred` holds for its lines after
/// the header, parsed as JSON, and returns them; only complete lines count,
/// and nothing counts before the header is complete. Panics, showing the last
/// lines, after `timeout`.
pub fn wait_for(
    fixture: &StreamFixture,
    pred: impl Fn(&[Value]) -> bool,
    timeout: Duration,
) -> Vec<Value> {
    let path = fixture.changes_path();
    let deadline = Instant::now() + timeout;
    // Lines are parsed once: `read` is where the unparsed part starts.
    let mut read = 0;
    let mut header = false;
    let mut lines = Vec::new();
    let mut bytes = Vec::new();
    loop {
        if let Ok(mut file) = File::open(&path) {
            if file.metadata().unwrap().len() < read {
                // cut back by a restart's recovery: read it all again
                (read, header) = (0, false);
                lines.clear();
            }
            bytes.clear();
            file.seek(SeekFrom::Start(read)).unwrap();
            file.read_to_end(&mut bytes).unwrap();
            let complete = bytes.iter().rposition(|&b| b == b'\n').map_or(0, |i| i + 1);
            for line in bytes[..complete].split_inclusive(|&b| b == b'\n') {
                if header {
                    let value = serde_json::from_slice(line).unwrap_or_else(|error| {
                        // A correct restart rewrites a tail it cut with the
                        // same lines, so the offset stays at a line's start.
                        panic!(
                            "{} has a line that is not JSON ({error}), or a restart cut lines already read and wrote others in their place: {}",
                            path.display(),
                            String::from_utf8_lossy(line)
                        )
                    });
                    lines.push(value);
                }
                header = true;
            }
            read += complete as u64;
        }
        if header && pred(&lines) {
            return lines;
        }
        if Instant::now() >= deadline {
            let last: Vec<String> = lines.iter().rev().take(10).map(Value::to_string).collect();
            panic!(
                "{} did not get the lines expected within {timeout:?}; it has a header: {header}, then {} lines, the last ones (newest first):\n{}",
                path.display(),
                lines.len(),
                last.join("\n")
            );
        }
        thread::sleep(POLL);
    }
}

/// Polls until `slot` is not in use, for up to 10 s: the server notices a
/// closed connection a moment after the client exits. Call it before every
/// restart, or the restart can fail with S16.
pub fn wait_slot_inactive(server: &PgServer, slot: &str) {
    let mut admin = server.admin();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let active: bool = admin
            .query_one(
                "select active from pg_replication_slots where slot_name = $1",
                &[&slot],
            )
            .unwrap()
            .get(0);
        if !active {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "replication slot {slot} is still in use after 10 s"
        );
        thread::sleep(POLL);
    }
}

/// Whether slip-stream's `query` reads a table on after the row with this id.
pub fn is_read_after(id: i64) -> impl Fn(&str) -> bool {
    move |query| is_read(query) && query.contains(&format!(" '{id}' ORDER BY "))
}

/// Whether slip-stream's `query` reads rows again by their keys.
pub fn is_read_again(query: &str) -> bool {
    is_read(query) && !query.contains(" LIMIT ")
}

/// Whether slip-stream's `query` reads rows of a source's table.
fn is_read(query: &str) -> bool {
    query.starts_with("SELECT ") && query.contains(" FROM ONLY ")
}

/// Holds a table of the source locked against every read, so that the first step of the
/// first copy waits at its next one. Nothing is written to the destination before every
/// table is read. Dropping it lets the reads go on.
pub struct HeldReads<'a> {
    /// Where the table is locked.
    server: &'a PgServer,
    /// Where slip-stream reads, if that is a standby of it.
    standby: Option<&'a PgServer>,
    table: String,
    session: postgres::Client,
}

impl<'a> HeldReads<'a> {
    pub fn of(server: &'a PgServer, table: &str) -> HeldReads<'a> {
        HeldReads {
            server,
            standby: None,
            table: table.to_string(),
            session: locking(server, table),
        }
    }

    /// Holds the reads on `standby`, which gets the lock from `primary` with the WAL: nobody
    /// can take it there.
    pub fn on_standby(primary: &'a PgServer, standby: &'a PgServer, table: &str) -> HeldReads<'a> {
        let held = HeldReads {
            standby: Some(standby),
            ..HeldReads::of(primary, table)
        };
        wait_replayed(standby, primary);
        held
    }

    /// Polls until slip-stream's fill waits to read the table.
    pub fn wait_for_the_fill(&mut self, timeout: Duration) {
        self.wait_for(is_read, timeout);
    }

    /// Polls until a statement of slip-stream waits for the table that `is_meant` picks.
    /// Others wait there too, such as the startup, which asks what a model means: each is let
    /// through, and the table held again behind it.
    pub fn wait_for(&mut self, is_meant: impl Fn(&str) -> bool, timeout: Duration) {
        let mut admin = self.standby.unwrap_or(self.server).admin();
        let deadline = Instant::now() + timeout;
        // The two views are not read at the same moment, so a statement that has just begun
        // to wait can be shown as the one before it. What still waits at the next look is
        // shown as it is.
        let mut seen: Option<String> = None;
        loop {
            let waiting: Option<String> = admin
                .query_opt(
                    "select a.query from pg_locks l \
                     join pg_stat_activity a using (pid) \
                     where not l.granted and l.relation = $1::text::regclass \
                     and a.application_name = 'slip-stream'",
                    &[&self.table],
                )
                .unwrap()
                .map(|row| row.get(0));
            match waiting {
                Some(query) if seen.as_ref() == Some(&query) => {
                    if is_meant(&query) {
                        return;
                    }
                    self.let_one_through();
                    seen = None;
                }
                waiting => seen = waiting,
            }
            assert!(
                Instant::now() < deadline,
                "what was expected to wait for {} did not within {timeout:?}",
                self.table
            );
            thread::sleep(POLL);
        }
    }

    /// Changes rows of the table in the transaction that holds it: a read that waits finds
    /// them changed, and so does every one after it.
    pub fn change(&mut self, sql: &str) {
        self.session.batch_execute(sql).unwrap();
    }

    /// Lets the read that waits go on, once `wait_for_the_fill` has seen it, and
    /// holds the one after it: a fill then has read one batch.
    pub fn release_one_read(mut self) -> HeldReads<'a> {
        self.let_one_through();
        self
    }

    fn let_one_through(&mut self) {
        let (server, table) = (self.server, self.table.clone());
        self.session = self.release_before(|| locking(server, &table));
    }

    /// Lets the read that waits go on, once `wait_for_the_fill` has seen it, and
    /// runs `sql` before the one after it. `sql` must start by altering the table.
    /// On a shared server, hold `one_at_a_time` from before the table is held: a slot
    /// made meanwhile waits for that, and `sql` would run while it is made.
    pub fn release_to(mut self, sql: &str) {
        let server = self.server;
        self.release_before(|| server.admin().batch_execute(sql).unwrap());
    }

    /// Releases the table once `next` has asked for it. Postgres gives a lock in the order it
    /// was asked for: `next`, which asks for it for itself, gets it after what waits now, and
    /// before anything that asks later. A standby asks for the lock of `next` only once it has
    /// replayed the end of this one. So what waits there stands still until then.
    fn release_before<T: Send>(&mut self, next: impl FnOnce() -> T + Send) -> T {
        let waiting = self
            .standby
            .map(|standby| Stopped::waiting_for(&self.table, standby));
        let done = thread::scope(|scope| {
            let next = scope.spawn(next);
            let in_time = is_asked_for(&self.table, self.server);
            // In any case: the scope waits for `next`, which waits for this.
            self.session.batch_execute("commit").unwrap();
            let done = next.join().unwrap();
            assert!(in_time, "the lock on {} was not asked for", self.table);
            done
        });
        if let Some(standby) = self.standby {
            let in_time = is_asked_for(&self.table, standby);
            assert!(in_time, "the standby did not ask for {}", self.table);
        }
        drop(waiting);
        done
    }

    pub fn release(mut self) {
        self.session.batch_execute("commit").unwrap();
    }
}

/// The server process of a statement of slip-stream, which does nothing until this is dropped.
struct Stopped(i32);

impl Stopped {
    /// The one that waits for `table` on `server`.
    fn waiting_for(table: &str, server: &PgServer) -> Stopped {
        let waiting = "select l.pid from pg_locks l join pg_stat_activity a using (pid) \
                       where not l.granted and l.relation = $1::text::regclass \
                       and a.application_name = 'slip-stream'";
        let pid = server.admin().query_one(waiting, &[&table]).unwrap().get(0);
        signal(pid, "-STOP");
        Stopped(pid)
    }
}

impl Drop for Stopped {
    fn drop(&mut self) {
        // It may be gone, and a panic during another one ends every test of this binary.
        let id = self.0.to_string();
        let sent = Command::new("kill").args(["-CONT", &id]).status();
        if !sent.as_ref().is_ok_and(ExitStatus::success) {
            eprintln!("process {id} may be stopped still: {sent:?}");
        }
    }
}

/// Polls until something waits for the lock on `table` that `locking` takes, for up to 10 s.
/// Gives whether it does.
fn is_asked_for(table: &str, server: &PgServer) -> bool {
    let mut admin = server.admin();
    let deadline = Instant::now() + Duration::from_secs(10);
    let asked = "select exists (select 1 from pg_locks where not granted \
                 and relation = $1::text::regclass and mode = 'AccessExclusiveLock')";
    while !admin.query_one(asked, &[&table]).unwrap().get::<_, bool>(0) {
        if Instant::now() >= deadline {
            return false;
        }
        thread::sleep(POLL);
    }
    true
}

/// A session with a transaction that holds `table` locked against every read.
fn locking(server: &PgServer, table: &str) -> postgres::Client {
    let mut session = server.admin();
    let lock = format!("begin; lock table {table} in access exclusive mode");
    session.batch_execute(&lock).unwrap();
    // The lock has a record in the WAL. On a server where nothing else happens, only the next
    // commit writes that out, and until then no stream and no standby gets there.
    let commit = "select pg_logical_emit_message(true, '', '')";
    server.admin().batch_execute(commit).unwrap();
    session
}

/// Makes some hundred tables, and gives the SQL that drops them all. A standby that replays a
/// commit which did takes some milliseconds to remove their files, and shows everything that
/// the transaction changed by then.
pub fn make_many_tables(client: &mut postgres::Client) -> String {
    let names: Vec<String> = (0..500).map(|i| format!("dropped_{i}")).collect();
    let make = |name: &String| format!("create table {name} (id int);");
    run_sql(client, &names.iter().map(make).collect::<String>()).unwrap();
    format!("drop table {};", names.join(", "))
}

/// Waits until `standby` has replayed everything `primary` has written.
pub fn wait_replayed(standby: &PgServer, primary: &PgServer) {
    let written = wal_position(&mut primary.admin());
    let mut admin = standby.admin();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let replayed = "select pg_last_wal_replay_lsn()::text";
        let replayed: String = admin.query_one(replayed, &[]).unwrap().get(0);
        let replayed = lsn::parse(&replayed).unwrap();
        if replayed >= written {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the standby replayed up to {}, not {}, within 30 s",
            lsn::show(replayed),
            lsn::show(written)
        );
        thread::sleep(POLL);
    }
}

/// Changes a source table from its own session, one row at a time: inserts,
/// updates, updates of the key, and deletes.
pub struct Writer {
    finish: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl Writer {
    /// Starts changing `table`, `(id bigint, note text)` with the rows 1 to
    /// `rows`. With `truncate`, one of the first changes empties the table and
    /// inserts 500 rows.
    pub fn start(server: &PgServer, table: &str, rows: i64, truncate: bool) -> Writer {
        let finish = Arc::new(AtomicBool::new(false));
        let (table, finishing) = (table.to_string(), finish.clone());
        let mut admin = server.admin();
        let thread = thread::spawn(move || {
            let mut rng = Rng::new(14);
            let mut run = |sql: String| run_sql(&mut admin, &sql).unwrap();
            let mut new_id = 10_000;
            // some changes after `finish`, however soon it comes
            let mut last = 0;
            for i in 0.. {
                if finishing.load(Ordering::Relaxed) {
                    last += 1;
                }
                if last > 20 && i > 100 {
                    break;
                }
                if truncate && i == 50 {
                    run(format!("truncate {table}"));
                    run(format!(
                        "insert into {table} select g, 'again ' || g from generate_series(1, 500) g"
                    ));
                }
                let id = rng.range(1, rows);
                new_id += 1;
                run(match rng.below(4) {
                    0 => format!("insert into {table} values ({new_id}, 'new {i}')"),
                    1 => format!("update {table} set note = 'changed {i}' where id = {id}"),
                    2 => format!("update {table} set id = {new_id} where id = {id}"),
                    _ => format!("delete from {table} where id = {id}"),
                });
            }
            run(format!("insert into {table} values (-1, 'last')"));
        });
        Writer {
            finish,
            thread: Some(thread),
        }
    }

    /// Makes a few more changes, then a last one that inserts id -1, and
    /// returns once it is committed.
    pub fn finish(mut self) {
        self.finish.store(true, Ordering::Relaxed);
        self.thread.take().unwrap().join().unwrap();
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        self.finish.store(true, Ordering::Relaxed);
    }
}

/// Polls until no session holds slip-stream's lock on the destination schema
/// `schema`, for up to 10 s: the server ends a killed process's session only
/// once it has finished what that session was running. Call it before every
/// restart after a kill, or the restart can fail with D5.
pub fn wait_schema_unlocked(server: &PgServer, schema: &str) {
    let mut admin = server.admin();
    // pg_locks shows the key's two halves as oids, which are unsigned
    let (key1, key2) = lock_key(schema);
    let (key1, key2) = (key1 as u32, key2 as u32);
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let locked: bool = admin
            .query_one(
                "select exists (select 1 from pg_locks \
                 where locktype = 'advisory' and classid = $1 and objid = $2 and objsubid = 2)",
                &[&key1, &key2],
            )
            .unwrap()
            .get(0);
        if !locked {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "destination schema {schema} is still locked after 10 s"
        );
        thread::sleep(POLL);
    }
}

/// The position of the marker `line` is, in its member `name`.
pub fn position_in(line: &Value, name: &str) -> Option<Position> {
    let text = line.get(name)?.as_str();
    let position = text.and_then(Position::from_hex);
    Some(position.unwrap_or_else(|| panic!("a marker without a position: {line}")))
}

/// The slot's `confirmed_flush_lsn`.
pub fn confirmed_flush_lsn(server: &PgServer, slot: &str) -> Position {
    let text: String = server
        .admin()
        .query_one(
            "select confirmed_flush_lsn::text from pg_replication_slots where slot_name = $1",
            &[&slot],
        )
        .unwrap()
        .get(0);
    lsn::parse(&text).unwrap()
}

/// Polls until the slot's `confirmed_flush_lsn` is `position`, for up to
/// 5 s, and returns it as it last was: the server applies a confirmation a
/// moment after the client sends it.
pub fn wait_confirmed(server: &PgServer, slot: &str, position: Position) -> Position {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let confirmed = confirmed_flush_lsn(server, slot);
        if confirmed == position || Instant::now() >= deadline {
            return confirmed;
        }
        thread::sleep(POLL);
    }
}

/// Held while a test changes the source's catalog or makes a slot. Postgres, up to 19
/// at least, can make a slot that does not know of a table committed while it was made
/// beside other transactions, short ones too. Such a slot fails at the next change to that
/// table, with `could not map filenumber`. `run_sql` and `Slot::logical` take it themselves,
/// so whoever holds it must not call them.
pub fn one_at_a_time() -> MutexGuard<'static, ()> {
    static LOCK: Mutex<()> = Mutex::new(());
    LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Runs `text` in `client`'s session, and holds `one_at_a_time` meanwhile if that changes the
/// catalog or makes a slot. A test must not do either while it has a transaction open that
/// writes or locks a table against reads: a slot that another test makes waits for that one,
/// and this waits for the slot.
pub fn run_sql(client: &mut postgres::Client, text: &str) -> Result<(), postgres::Error> {
    // A value that has one of these words costs a needless wait, and nothing else.
    const WORDS: [&str; 6] = [
        "create ",
        "alter ",
        "drop ",
        "truncate ",
        "reindex ",
        "_replication_slot(",
    ];
    let lower = text.to_lowercase();
    let alone = WORDS.iter().any(|word| lower.contains(word));
    let _alone = alone.then(one_at_a_time);
    client.batch_execute(text)
}

/// A pgoutput replication slot in database `slip`, dropped when this goes
/// out of scope, even when the test fails, so the server does not keep WAL
/// for it.
pub struct Slot {
    admin: postgres::Client,
    pub name: String,
}

impl Slot {
    pub fn logical(server: &PgServer, name: &str) -> Slot {
        let _alone = one_at_a_time();
        let mut admin = server.admin();
        // making a slot waits for the transactions running, and on a standby
        // for its primary: fail rather than hang
        admin
            .batch_execute("set statement_timeout = '30s'")
            .unwrap();
        admin
            .execute(
                "select pg_create_logical_replication_slot($1, 'pgoutput')",
                &[&name],
            )
            .unwrap();
        Slot {
            admin,
            name: name.to_string(),
        }
    }

    /// Makes slot `name` on `standby`. That waits until the standby has replayed
    /// a snapshot of the running transactions, which a quiet primary seldom
    /// writes by itself.
    pub fn on_standby(standby: &PgServer, primary: &PgServer, name: &str) -> Slot {
        let mut admin = primary.admin();
        // more than its statement may take
        let deadline = Instant::now() + Duration::from_secs(60);
        thread::scope(|scope| {
            let making = scope.spawn(|| Slot::logical(standby, name));
            while !making.is_finished() {
                assert!(
                    Instant::now() < deadline,
                    "slot {name} was not made on the standby within 60 s"
                );
                admin
                    .batch_execute("select pg_log_standby_snapshot()")
                    .unwrap();
                thread::sleep(Duration::from_millis(50));
            }
            making.join().unwrap()
        })
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        // a process that just let go of the slot may hold it a moment longer
        for _ in 0..100 {
            let dropped = self
                .admin
                .execute("select pg_drop_replication_slot($1)", &[&self.name]);
            // after a crash of the server its session is gone
            if dropped.is_ok() || self.admin.is_closed() {
                return;
            }
            thread::sleep(Duration::from_millis(50));
        }
    }
}

/// The state file of a new pipeline of `source`, in `dir`. It has no models and no tables.
pub async fn new_state(source: &mut impl Source, dir: &Path) -> State {
    let (position, records) = source.begin();
    let new = NewPipeline {
        pairing: PairingId::random().unwrap(),
        names: StreamNames(Vec::new()),
        models: Vec::new(),
        tables: Vec::new(),
        position,
        records,
    };
    State::make(&StateDir::new(dir), new).await.unwrap()
}

/// The state in `dir`, if there is one. Only while nothing runs.
pub fn open_state(dir: &Path) -> Option<State> {
    match State::open(&StateDir::new(dir)).unwrap()? {
        Opened::State(state) => Some(state),
        Opened::Older(older) => panic!("the state file has format {}", older.format),
    }
}

/// The state that the last run of `f` left, from a copy of its file. After a kill, opening the
/// file repairs it, and that is for the next run to do.
pub fn state_left(f: &StreamFixture) -> Saved {
    let dir = tempfile::tempdir().unwrap();
    fs::copy(f.state_path(), dir.path().join("state.redb")).unwrap();
    let state = open_state(dir.path()).expect("the run made its state file");
    state.saved().clone()
}

/// Where the copies were written, which the state in `dir` has to know. Only while nothing
/// runs.
pub fn written_at(dir: &Path) -> Position {
    let state = open_state(dir).expect("there is a state file");
    match state.saved().first_copy {
        FirstCopy::Written { at, .. } => at,
        step => panic!("the copies are not written: {step:?}"),
    }
}

/// How far the source's WAL is written.
pub fn wal_position(client: &mut postgres::Client) -> Position {
    let row = client.query_one("select pg_current_wal_lsn()::text", &[]);
    lsn::parse(row.unwrap().get(0)).unwrap()
}

/// How many of a writer's transactions are in the copies as they were written, at `at`: all
/// but the last `streamed`, which the change file has. `notes` holds the `wal_position` before
/// and after each transaction, in order. Panics if one that began at or past `at` is not in
/// the file, or one that was over by `at` is.
pub fn copied_before(notes: &[(Position, Position)], at: Position, streamed: usize) -> usize {
    let copied = notes.len().checked_sub(streamed);
    let copied = copied.expect("the file has transactions that nobody made");
    for (i, &(before, after)) in notes.iter().enumerate() {
        let is_right = match i < copied {
            true => before < at,
            false => at < after,
        };
        assert!(
            is_right,
            "the file has the transactions from {copied} on, and the copies are as of {}, but transaction {i} was made between {} and {}",
            lsn::show(at),
            lsn::show(before),
            lsn::show(after)
        );
    }
    copied
}

/// The change file's lines after the header, up to and including its last
/// marker: the rows the fill copied and its complete transactions. What
/// follows the last marker was cut short by a stop or a crash, and the next
/// start removes it. A line counts only once its `\n` is written. Markers are told
/// by how slip-stream starts them, which is quicker than parsing each line.
pub fn complete_lines(path: &Path) -> Vec<String> {
    let bytes =
        fs::read(path).unwrap_or_else(|error| panic!("cannot read {}: {error}", path.display()));
    let mut lines = Vec::new();
    let mut end = 0;
    for line in bytes.split_inclusive(|&b| b == b'\n').skip(1) {
        let Some(line) = line.strip_suffix(b"\n") else {
            break;
        };
        let line = String::from_utf8(line.to_vec())
            .unwrap_or_else(|_| panic!("{} has a line that is not UTF-8", path.display()));
        let marker = [r#"{"commit":"#, r#"{"progress":"#, r#"{"fill":"#]
            .iter()
            .any(|start| line.starts_with(start));
        lines.push(line);
        if marker {
            end = lines.len();
        }
    }
    lines.truncate(end);
    lines
}

/// Whether a line of the change file is a change to `model`'s rows. Told by
/// how slip-stream starts it, as `complete_lines` tells a marker.
pub fn is_change_of(line: &str, model: &str) -> bool {
    line.strip_prefix(r#"{"model":""#)
        .and_then(|rest| rest.strip_prefix(model))
        .is_some_and(|rest| rest.starts_with('"'))
}

fn is_change(line: &str) -> bool {
    line.starts_with(r#"{"model":"#)
}

/// Replays `model`'s copied rows and complete transactions in the change file
/// onto an empty table.
/// Returns the rows by key, and the commit markers' positions in file order. Panics if a
/// line deletes a row that is not there.
/// A row's values are in table order, each as `::text` gives it, `None` for
/// NULL; a key is its columns' values joined by `,`.
pub fn replay(path: &Path, model: &str) -> (BTreeMap<String, Vec<Option<String>>>, Vec<Position>) {
    let mut rows = BTreeMap::new();
    let mut commits = Vec::new();
    let other = |line: &String| is_change(line) && !is_change_of(line, model);
    for line in complete_lines(path).into_iter().filter(|line| !other(line)) {
        let value: Value = serde_json::from_str(&line).unwrap_or_else(|error| {
            panic!(
                "{} has a line that is not JSON ({error}): {line}",
                path.display()
            )
        });
        if let Some(position) = position_in(&value, "commit") {
            commits.push(position);
            continue;
        }
        if value.get("progress").is_some() || value.get("fill").is_some() {
            continue;
        }
        assert!(is_change(&line), "a change line without its model: {line}");
        let fields = members(&line);
        let field = |name: &str| {
            fields
                .iter()
                .find(|(field, _)| field == name)
                .map(|(_, text)| *text)
                .unwrap_or_else(|| panic!("a change line without {name}: {line}"))
        };
        match value["op"].as_str() {
            Some("upsert") => {
                rows.insert(key_text(field("key")), values(field("row")));
            }
            Some("delete") => {
                let deleted = rows.remove(&key_text(field("key")));
                assert!(deleted.is_some(), "there is no such row: {line}");
            }
            Some("truncate") => rows.clear(),
            _ => panic!(
                "{} has a line that is neither a change nor a marker: {line}",
                path.display()
            ),
        }
    }
    (rows, commits)
}

/// The ids of the rows of `model` that the fill copied, in the file's order,
/// by the model's key column `key`.
pub fn filled_ids(path: &Path, model: &str, key: &str) -> Vec<i64> {
    let lines = complete_lines(path);
    let end = lines
        .iter()
        .rposition(|line| line.starts_with(r#"{"fill":"#))
        .expect("the file has a fill marker");
    lines[..end]
        .iter()
        .filter(|line| is_change_of(line, model))
        .map(|line| {
            let line: Value = serde_json::from_str(line).unwrap();
            line["key"][key].as_i64().unwrap()
        })
        .collect()
}

/// The file's complete transactions, each as its change lines in file order:
/// the model, and `upsert 5`, `delete 5`, or `truncate`. The rows the fill
/// copied are left out. Panics if a progress marker comes inside a
/// transaction.
pub fn transactions(path: &Path) -> Vec<Vec<(String, String)>> {
    let mut out = Vec::new();
    let mut current = Vec::new();
    for line in complete_lines(path) {
        let line: Value = serde_json::from_str(&line).unwrap();
        if line.get("commit").is_some() {
            out.push(std::mem::take(&mut current));
        } else if line.get("fill").is_some() {
            // the rows before it are the fill's
            current.clear();
        } else if line.get("progress").is_some() {
            assert!(
                current.is_empty(),
                "a progress marker inside a transaction: {line}"
            );
        } else {
            let model = line["model"].as_str().unwrap().to_string();
            // each model has one key column
            let id = || {
                let key = line["key"].as_object().unwrap();
                key.values().next().unwrap().to_string()
            };
            current.push((
                model,
                match line["op"].as_str().unwrap() {
                    "truncate" => "truncate".to_string(),
                    op => format!("{op} {}", id()),
                },
            ));
        }
    }
    out
}

/// A key object's values as text, joined by `,`.
fn key_text(object: &str) -> String {
    let values: Vec<String> = values(object)
        .into_iter()
        .map(|value| value.unwrap_or_else(|| panic!("a key with a null: {object}")))
        .collect();
    values.join(",")
}

/// An object's values in the order written, each as `::text` gives it:
/// numbers as written, `true` and `false`, strings as they are, and `None`
/// for `null`.
fn values(object: &str) -> Vec<Option<String>> {
    members(object)
        .into_iter()
        .map(|(_, text)| match serde_json::from_str(text).unwrap() {
            Value::Null => None,
            Value::Bool(b) => Some(b.to_string()),
            Value::Number(n) => Some(n.to_string()),
            Value::String(s) => Some(s),
            other => panic!("{other} is not a column's value, in {object}"),
        })
        .collect()
}

/// The members of a JSON object in the order written, each with its value's
/// text. `serde_json`'s maps sort members by name, but a row's columns are
/// in table order. The object must be valid JSON.
fn members(object: &str) -> Vec<(String, &str)> {
    // The length of the JSON value `text` starts with.
    fn value_len(text: &str) -> usize {
        let mut values = serde_json::Deserializer::from_str(text).into_iter::<Value>();
        match values.next() {
            Some(Ok(_)) => values.byte_offset(),
            _ => panic!("not a JSON value: {text}"),
        }
    }
    fn not_object(object: &str) -> ! {
        panic!("not a JSON object: {object}")
    }
    let mut rest = object
        .strip_prefix('{')
        .unwrap_or_else(|| not_object(object))
        .trim_start();
    let mut out = Vec::new();
    while !rest.starts_with('}') {
        let len = value_len(rest);
        let name: String =
            serde_json::from_str(&rest[..len]).unwrap_or_else(|_| not_object(object));
        rest = rest[len..]
            .trim_start()
            .strip_prefix(':')
            .unwrap_or_else(|| not_object(object))
            .trim_start();
        let len = value_len(rest);
        out.push((name, &rest[..len]));
        rest = rest[len..].trim_start();
        rest = rest.strip_prefix(',').unwrap_or(rest).trim_start();
    }
    out
}

/// xorshift64*: a small random number generator whose seed is printed, so a
/// failing run can be repeated with `SLIP_STREAM_TEST_SEED`.
pub struct Rng(u64);

impl Rng {
    /// Seeded from `SLIP_STREAM_TEST_SEED`, else from the time. Prints the
    /// seed, and returns it too, for failure messages.
    pub fn from_env() -> (Rng, u64) {
        let seed = match env::var("SLIP_STREAM_TEST_SEED") {
            Ok(text) => text
                .parse()
                .unwrap_or_else(|_| panic!("SLIP_STREAM_TEST_SEED is not a whole number")),
            Err(_) => SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos() as u64,
        };
        eprintln!("seed {seed}: set SLIP_STREAM_TEST_SEED={seed} to repeat this run");
        (Rng::new(seed), seed)
    }

    pub fn new(seed: u64) -> Rng {
        // One splitmix64 step spreads the seed's bits, so nearby seeds give
        // unrelated runs. xorshift never leaves a zero state.
        let mut z = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        Rng((z ^ (z >> 31)).max(1))
    }

    pub fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    /// A number in `0..n`.
    pub fn below(&mut self, n: u64) -> u64 {
        self.next_u64() % n
    }

    /// A number in `low..=high`.
    pub fn range(&mut self, low: i64, high: i64) -> i64 {
        low + self.below((high - low + 1) as u64) as i64
    }

    /// True one time in `n`.
    pub fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }
}
