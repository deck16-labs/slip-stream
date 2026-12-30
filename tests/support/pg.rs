//! Throwaway Postgres servers for tests. Each lives in its own temporary
//! folder and listens on a free port. A shell wrapper stops the server and
//! deletes the folder once the pipe on its stdin closes: when a dedicated
//! server is dropped, or when the test process exits.

use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, OnceLock, PoisonError, mpsc};
use std::time::{Duration, Instant};
use std::{env, fs, thread};

use slip_stream::pg::OPTIONS;

/// The superuser's password, used for TCP logins.
pub const PG_PASSWORD: &str = "pw-pg-5e1d";

const READY_TIMEOUT: Duration = Duration::from_secs(30);

/// Stops Postgres and deletes the folder once stdin closes. It ignores
/// SIGINT, so a Ctrl-C of the test run, which reaches the whole process
/// group, does not end it before it deletes the folder.
const WRAPPER: &str = r#"bin=$0; dir=$1; shift; "$bin/postgres" -D "$dir/data" "$@" >"$dir/log" 2>&1 & pg=$!; trap '' INT; read _; kill -INT $pg; wait $pg; rm -rf "$dir""#;

pub struct PgServer {
    pub port: u16,
    pub dir: PathBuf,
    pub version_num: u32,
    bin: PathBuf,
    /// The wrapper's stdin; dropping it stops the server.
    stdin: Option<ChildStdin>,
    wrapper: Child,
    /// The server settings, each as `-c` and `key=value`, reused by
    /// `restart_immediately` and `standby_of`.
    settings: Vec<String>,
    /// The server started by `restart_immediately`, stopped before the
    /// wrapper deletes the folder.
    restarted: Mutex<Option<Child>>,
}

impl PgServer {
    /// The server every test in this binary shares, started on first use.
    pub fn shared() -> &'static PgServer {
        static SHARED: OnceLock<PgServer> = OnceLock::new();
        SHARED.get_or_init(|| PgServer::start(&[], &[]))
    }

    /// A dedicated server, stopped when dropped. `initdb_args` go to
    /// `initdb`; `settings` are `-c key=value` server settings. The cluster
    /// is UTF8 with the C locale unless `initdb_args` choose an encoding or
    /// a locale.
    pub fn start(initdb_args: &[&str], settings: &[(&str, &str)]) -> PgServer {
        let bin = bindir();
        let dir = tempfile::tempdir().unwrap().keep();
        fs::write(dir.join("pw"), PG_PASSWORD).unwrap();
        let out = Command::new(bin.join("initdb"))
            .arg("--no-sync")
            .arg("-D")
            .arg(dir.join("data"))
            .args(["-U", "postgres", "--auth-local=trust"])
            .arg("--auth-host=scram-sha-256")
            .arg(format!("--pwfile={}", dir.join("pw").display()))
            .args(default_encoding(initdb_args))
            .args(initdb_args)
            .output()
            .unwrap();
        if !out.status.success() {
            let _ = fs::remove_dir_all(&dir);
            panic!(
                "initdb failed: {}\n{}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
        }

        let mut args = Vec::new();
        for setting in [
            "listen_addresses=127.0.0.1",
            "wal_level=logical",
            "max_replication_slots=64",
            "max_wal_senders=64",
            "wal_sender_timeout=6s",
            // the tests crash processes, never the machine, and what a
            // process has written outlives it: waiting for the disk would
            // only slow them down
            "fsync=off",
        ] {
            args.extend(["-c".to_string(), setting.to_string()]);
        }
        for (key, value) in settings {
            args.extend(["-c".to_string(), format!("{key}={value}")]);
        }
        let server = PgServer::launch(bin, dir, args);
        let mut admin = server.admin_db("postgres");
        admin.batch_execute("create database slip").unwrap();
        // its own statement: CREATE DATABASE cannot share a batch
        admin.batch_execute("create database slip_dest").unwrap();
        server
    }

    /// A physical standby of this server, with its settings, that streams
    /// from it through the physical slot `physical_slot`, made here. It is
    /// stopped when dropped; drop it before this server. Its databases are
    /// this server's.
    pub fn standby_of(&self, physical_slot: &str) -> PgServer {
        let dir = tempfile::tempdir().unwrap().keep();
        let out = Command::new(self.bin("pg_basebackup"))
            .arg("-h")
            .arg(&self.dir)
            .args(["-p", &self.port.to_string(), "-U", "postgres"])
            .arg("-D")
            .arg(dir.join("data"))
            // -R makes it a standby of the server it copies
            .args(["-R", "-X", "stream", "-C", "-S", physical_slot])
            .args(["--checkpoint=fast", "--no-sync"])
            .output();
        let failed = match out {
            Ok(out) if out.status.success() => None,
            Ok(out) => Some(String::from_utf8_lossy(&out.stderr).into_owned()),
            Err(error) => Some(error.to_string()),
        };
        if let Some(error) = failed {
            let _ = fs::remove_dir_all(&dir);
            panic!("pg_basebackup failed: {error}");
        }
        let mut settings = self.settings.clone();
        // the feedback keeps the rows its reads need, and what its logical
        // slots need, on the primary
        for setting in ["hot_standby=on", "hot_standby_feedback=on"] {
            settings.extend(["-c".to_string(), setting.to_string()]);
        }
        PgServer::launch(self.bin.clone(), dir, settings)
    }

    /// Starts Postgres on the cluster in `dir`, on a free port, and waits
    /// until it accepts connections.
    fn launch(bin: PathBuf, dir: PathBuf, settings: Vec<String>) -> PgServer {
        let port = free_port();
        let mut wrapper = Command::new("sh")
            .args(["-c", WRAPPER])
            .arg(&bin)
            .arg(&dir)
            .args(place(port, &dir))
            .args(&settings)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let stdin = wrapper.stdin.take();
        let mut server = PgServer {
            port,
            dir,
            version_num: 0,
            bin,
            stdin,
            wrapper,
            settings,
            restarted: Mutex::new(None),
        };
        let version: String = server
            .wait_until_ready()
            .query_one("show server_version_num", &[])
            .unwrap()
            .get(0);
        server.version_num = version.parse().unwrap();
        server
    }

    /// Writes WAL until its last record ends where a page does, and waits
    /// until all of it is flushed. Only on a server nothing else writes to.
    pub fn end_wal_at_a_page_boundary(&self) {
        let mut admin = self.admin();
        // a message's record is about 56 bytes longer than its text; the
        // tries differ by a byte, and a record is padded to 8
        admin
            .batch_execute(
                "do $$ declare used bigint; begin
                   for i in 0..400 loop
                     used := (pg_current_wal_insert_lsn() - '0/0'::pg_lsn)::bigint % 8192;
                     exit when used = 24;
                     perform pg_logical_emit_message(false, '',
                       repeat('x', case when used < 8000 then 8192 - used::int - 60 + i % 9 else 4000 end));
                   end loop;
                 end $$",
            )
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let past_flushed: i64 = admin
                .query_one(
                    "select (pg_current_wal_insert_lsn() - pg_current_wal_flush_lsn())::bigint",
                    &[],
                )
                .unwrap()
                .get(0);
            // the header of the page the next record goes to
            if past_flushed == 24 {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "the WAL did not end at a page boundary: {past_flushed} bytes are not flushed"
            );
            thread::sleep(Duration::from_millis(20));
        }
    }

    /// Makes commits wait for the standbys `names`, written as
    /// `synchronous_standby_names` takes them, and returns once they do. A
    /// session with `synchronous_commit = local` never waits.
    pub fn commits_wait_for(&self, names: &str) {
        self.set_synchronous_standbys(&format!("set synchronous_standby_names = '{names}'"))
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        let waited = AtomicBool::new(false);
        thread::scope(|scope| {
            // the setting takes a moment to hold: until one of these waits
            let trying = scope.spawn(|| {
                let mut session = self.admin();
                session
                    .batch_execute("set synchronous_commit = on")
                    .unwrap();
                while !waited.load(Ordering::Relaxed) && Instant::now() < deadline {
                    session
                        .batch_execute("select pg_logical_emit_message(true, '', '')")
                        .unwrap();
                }
            });
            let mut admin = self.admin();
            let cancel = "select pg_cancel_backend(pid) from pg_stat_activity \
                          where wait_event = 'SyncRep'";
            // it may wait once more after the first
            while !trying.is_finished() {
                if admin.execute(cancel, &[]).unwrap() > 0 {
                    waited.store(true, Ordering::Relaxed);
                }
                thread::sleep(Duration::from_millis(5));
            }
        });
        assert!(waited.into_inner(), "commits do not wait");
    }

    /// `commits_wait_for`, until what it gives goes out of scope, even when the test fails.
    pub fn while_commits_wait_for(&self, names: &str) -> CommitsWait<'_> {
        let waits = CommitsWait(self);
        self.commits_wait_for(names);
        waits
    }

    /// Ends every wait `commits_wait_for` made, and makes no more.
    pub fn commits_wait_no_more(&self) {
        self.end_waits().unwrap();
    }

    fn end_waits(&self) -> Result<(), postgres::Error> {
        self.set_synchronous_standbys("reset synchronous_standby_names")
    }

    fn set_synchronous_standbys(&self, how: &str) -> Result<(), postgres::Error> {
        let mut admin = self.connect("slip")?;
        admin.batch_execute(&format!("alter system {how}"))?;
        admin.batch_execute("select pg_reload_conf()")
    }

    /// Stops the server in immediate mode (SIGQUIT, as in a crash), then
    /// starts it again on the same port with the same arguments, as this
    /// test's own child, and waits until it accepts connections.
    pub fn restart_immediately(&self) {
        let mut restarted = self
            .restarted
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let pid_file = self.dir.join("data/postmaster.pid");
        let pid = fs::read_to_string(&pid_file)
            .unwrap()
            .lines()
            .next()
            .unwrap()
            .trim()
            .to_string();
        let status = Command::new("kill").args(["-QUIT", &pid]).status().unwrap();
        assert!(status.success(), "kill -QUIT {pid} failed");
        let deadline = Instant::now() + READY_TIMEOUT;
        while pid_file.exists() {
            assert!(Instant::now() < deadline, "Postgres did not stop");
            thread::sleep(Duration::from_millis(20));
        }
        if let Some(mut old) = restarted.take() {
            let _ = old.wait();
        }
        let log = fs::OpenOptions::new()
            .append(true)
            .open(self.dir.join("log"))
            .unwrap();
        let child = Command::new(self.bin.join("postgres"))
            .arg("-D")
            .arg(self.dir.join("data"))
            .args(place(self.port, &self.dir))
            .args(&self.settings)
            .stdin(Stdio::null())
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap();
        *restarted = Some(child);
        self.wait_until_ready();
    }

    /// Superuser `postgres` over the Unix socket, database `slip`.
    pub fn admin(&self) -> postgres::Client {
        self.admin_db("slip")
    }

    pub fn admin_db(&self, db: &str) -> postgres::Client {
        self.connect(db).unwrap()
    }

    /// Like `admin_db`, with the settings slip-stream's own sessions have, so
    /// that both sides of a comparison print values alike.
    pub fn pinned(&self, db: &str) -> postgres::Client {
        self.config(db)
            .options(OPTIONS)
            .connect(postgres::NoTls)
            .unwrap()
    }

    /// The path of one of the Postgres programs.
    pub fn bin(&self, program: &str) -> PathBuf {
        self.bin.join(program)
    }

    /// The cluster's system identifier, as Postgres prints it.
    pub fn system_id(&self) -> String {
        self.admin()
            .query_one(
                "select system_identifier::text from pg_control_system()",
                &[],
            )
            .unwrap()
            .get(0)
    }

    fn connect(&self, db: &str) -> Result<postgres::Client, postgres::Error> {
        self.config(db).connect(postgres::NoTls)
    }

    fn config(&self, db: &str) -> postgres::Config {
        let mut config = postgres::Config::new();
        config
            .host_path(&self.dir)
            .port(self.port)
            .user("postgres")
            .dbname(db);
        config
    }

    /// Retries an admin connection to database `postgres` until the server
    /// accepts it; on a timeout, panics with the server's log.
    fn wait_until_ready(&self) -> postgres::Client {
        let deadline = Instant::now() + READY_TIMEOUT;
        loop {
            match self.connect("postgres") {
                Ok(client) => return client,
                Err(error) if Instant::now() >= deadline => {
                    let log = fs::read_to_string(self.dir.join("log")).unwrap_or_default();
                    panic!(
                        "Postgres in {} did not accept connections within {READY_TIMEOUT:?}: {error}\nits log:\n{log}",
                        self.dir.display()
                    );
                }
                Err(_) => thread::sleep(Duration::from_millis(50)),
            }
        }
    }
}

impl Drop for PgServer {
    fn drop(&mut self) {
        let restarted = self.restarted.get_mut();
        if let Some(mut child) = restarted.unwrap_or_else(PoisonError::into_inner).take() {
            let _ = Command::new("kill")
                .args(["-INT", &child.id().to_string()])
                .status();
            let _ = child.wait();
        }
        drop(self.stdin.take());
        let _ = self.wrapper.wait();
    }
}

/// Sends `signal` to process `pid`.
pub fn signal(pid: i32, signal: &str) {
    let sent = Command::new("kill")
        .args([signal, &pid.to_string()])
        .status()
        .unwrap();
    assert!(sent.success());
}

/// Lets commits go on when it is dropped.
pub struct CommitsWait<'a>(&'a PgServer);

impl Drop for CommitsWait<'_> {
    fn drop(&mut self) {
        // the server may be gone, and that be why the test failed
        let _ = self.0.end_waits();
    }
}

/// Whether some commit waits for a synchronous standby.
pub const COMMIT_WAITS: &str =
    "select exists (select 1 from pg_stat_activity where wait_event = 'SyncRep')";

/// Runs `text` in a session of its own; what it returns gets a message once the
/// commit is through.
pub fn committing(server: &PgServer, text: &str) -> mpsc::Receiver<()> {
    let (done, through) = mpsc::channel();
    let (mut session, text) = (server.admin(), text.to_string());
    thread::spawn(move || {
        // the test may be over, and the server gone, before the commit is through
        if session.batch_execute(&text).is_ok() {
            let _ = done.send(());
        }
    });
    through
}

/// Polls until `query` gives true; panics with `otherwise` after 30 s.
pub fn wait_until(server: &PgServer, query: &str, otherwise: &str) {
    let mut admin = server.admin();
    let deadline = Instant::now() + Duration::from_secs(30);
    while !admin.query_one(query, &[]).unwrap().get::<_, bool>(0) {
        assert!(Instant::now() < deadline, "{otherwise}");
        thread::sleep(Duration::from_millis(10));
    }
}

/// `initdb`'s encoding and locale, unless `initdb_args` choose either. Without
/// them, initdb takes both from the environment, and a machine with no UTF-8
/// locale (such as the test containers) gets a SQL_ASCII cluster, which
/// cannot store most non-ASCII text.
fn default_encoding(initdb_args: &[&str]) -> &'static [&'static str] {
    const CHOOSERS: &[&str] = &["-E", "--encoding", "--locale", "--no-locale", "--lc-"];
    let chosen = initdb_args
        .iter()
        .any(|arg| CHOOSERS.iter().any(|prefix| arg.starts_with(prefix)));
    if chosen {
        &[]
    } else {
        &["--encoding=UTF8", "--no-locale"]
    }
}

/// The `postgres` arguments for its port and for its socket's folder.
fn place(port: u16, dir: &Path) -> [String; 4] {
    let dir = dir.display().to_string();
    ["-p".to_string(), port.to_string(), "-k".to_string(), dir]
}

/// A port that nothing listens on, as far as anyone can tell.
pub fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// The folder holding `postgres` and `initdb`: `SLIP_STREAM_PG_BIN`, else
/// `pg_config --bindir`. Panics, naming `SLIP_STREAM_PG_BIN`, when neither
/// gives a folder with a `postgres` program.
fn bindir() -> PathBuf {
    static BINDIR: OnceLock<PathBuf> = OnceLock::new();
    BINDIR.get_or_init(find_bindir).clone()
}

fn find_bindir() -> PathBuf {
    const HELP: &str = "set SLIP_STREAM_PG_BIN to the folder holding the Postgres server programs (postgres, initdb), such as /opt/homebrew/opt/postgresql@14/bin";
    if let Some(dir) = env::var_os("SLIP_STREAM_PG_BIN") {
        let dir = PathBuf::from(dir);
        if let Some(program) = missing_program(&dir) {
            panic!(
                "SLIP_STREAM_PG_BIN is {}, which has no {program} program: {HELP}",
                dir.display()
            );
        }
        return dir;
    }
    let found = Command::new("pg_config")
        .arg("--bindir")
        .stderr(Stdio::null())
        .output();
    let out = match found {
        Ok(out) if out.status.success() => out,
        _ => panic!("SLIP_STREAM_PG_BIN is not set, and pg_config is not on the PATH: {HELP}"),
    };
    let dir = PathBuf::from(String::from_utf8_lossy(&out.stdout).trim());
    if let Some(program) = missing_program(&dir) {
        panic!(
            "SLIP_STREAM_PG_BIN is not set, and pg_config --bindir gives {}, which has no {program} program: {HELP}",
            dir.display()
        );
    }
    dir
}

/// The first server program `dir` lacks, if any.
fn missing_program(dir: &Path) -> Option<&'static str> {
    ["postgres", "initdb"]
        .into_iter()
        .find(|program| !dir.join(program).is_file())
}
