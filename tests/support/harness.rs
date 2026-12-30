//! Runs slip-stream on a source that changes, and compares the copy with the
//! source at checkpoints: it commits a batch, waits until the copy's recorded
//! position is past it, and compares once. It is given the SQL, the models, and
//! the marker, and knows nothing else of the tables. A checkpoint can kill
//! slip-stream on the way, and start it again. Between two of them it can compare the
//! mirrors in the state file with the source's tables.

use std::fmt;
use std::process::ExitStatus;
use std::thread;
use std::time::{Duration, Instant};

use slip_stream::change::{ColumnSpec, ValueKind};
use slip_stream::config::names::quote_ident;
use slip_stream::position::Position;
use slip_stream::source::postgres::{PostgresSource, lsn};
use slip_stream::source::{Source, TableShape};

use super::compare::{Differences, compare, read};
use super::copy::{Progress, read_progress};
use super::mirror::read_mirror;
use super::pg::PgServer;
use super::stream::{Running, StreamFixture, run_sql, wait_schema_unlocked, wait_slot_inactive};
use super::workload::Marker;
use super::{SourceKind, assert_no_secrets};

/// The most a checkpoint waits for the copy.
pub const TIMEOUT: Duration = Duration::from_secs(30);

/// How often the copy's progress is looked at while waiting.
const POLL: Duration = Duration::from_millis(5);

/// A model: its name, which its copy's table has too, the SQL its copy should
/// equal on the source, and the columns that tell its rows apart.
pub struct Side {
    pub model: String,
    pub sql: String,
    pub key: Vec<String>,
}

/// The models of the tables `t` and `{t}_b`: a whole table, a filter beside it
/// on the same table, one reshaped, and one as dbt compiles it.
pub fn models(t: &str) -> Vec<Side> {
    let side = |model: String, sql: String, key: &str| Side {
        model,
        sql,
        key: vec![key.to_string()],
    };
    vec![
        side(t.to_string(), format!("select * from {t}"), "id"),
        side(
            format!("{t}_kept"),
            format!("select id, n, flag from {t} where flag and n > 0"),
            "id",
        ),
        side(
            format!("{t}_shaped"),
            format!(
                "select n * 2 as doubled, id as order_id, coalesce(n, 0) % 7 as bucket, \
                 case when flag then s else 'none' end as label, amount from {t}_b"
            ),
            "order_id",
        ),
        side(
            format!("{t}_dbt"),
            format!(
                "with source as (select * from \"slip\".\"public\".\"{t}_b\"), \
                 renamed as (select id as key, s as note, flag from source where n is not null) \
                 select * from renamed where note is distinct from 'x'"
            ),
            "key",
        ),
    ]
}

/// The models' names and SQL, for `StreamFixture::with_models`.
pub fn model_files(models: &[Side]) -> Vec<(&str, &str)> {
    models
        .iter()
        .map(|side| (side.model.as_str(), side.sql.as_str()))
        .collect()
}

/// The models and their copies, with a session on each side.
pub struct Sides {
    source: postgres::Client,
    copy: postgres::Client,
    schema: String,
    models: Vec<Side>,
}

impl Sides {
    /// Each model's SQL runs in database `slip`; its copy is `schema.model` in
    /// `slip_dest`, with the SQL's columns.
    pub fn new(server: &PgServer, schema: &str, models: Vec<Side>) -> Sides {
        Sides {
            source: server.pinned("slip"),
            copy: server.pinned("slip_dest"),
            schema: schema.to_string(),
            models,
        }
    }

    /// Waits until the copy has everything committed to the source before this
    /// call. Does not look at the rows, so a wrong copy is not taken for a
    /// late one.
    pub fn catch_up(
        &mut self,
        marker: &Marker,
        running: &mut Running,
        timeout: Duration,
    ) -> Result<(), Failure> {
        // a truncate may have removed the marker
        self.source.batch_execute(&marker.ensure).unwrap();
        let past: String = self
            .source
            .query_one("select pg_current_wal_lsn()::text", &[])
            .unwrap()
            .get(0);
        let past = lsn::parse(&past).unwrap();
        // everything so far is at or before `past`, so a position greater than
        // it has all of it; without this, a quiet source may never give one
        self.source.batch_execute(&marker.touch).unwrap();

        let deadline = Instant::now() + timeout;
        loop {
            let found = read_progress(&mut self.copy, &self.schema);
            if let Some(progress) = &found
                && progress.live
                && progress.position > Some(past)
            {
                return Ok(());
            }
            if let Some(status) = running.exited() {
                return Err(Failure::Exited(status));
            }
            if Instant::now() >= deadline {
                return Err(Failure::Late {
                    past,
                    found: found.map(Box::new),
                    timeout,
                });
            }
            thread::sleep(POLL);
        }
    }

    /// Compares each model once, in order, and stops at the first that differs.
    /// Gives the number of source rows of them all, the marker's included.
    pub fn compare(&mut self) -> Result<usize, Failure> {
        let mut rows = 0;
        for Side { model, sql, key } in &self.models {
            let source = read(&mut self.source, sql);
            let columns: Vec<String> = source.columns.iter().map(|c| quote_ident(c)).collect();
            let copy = read(
                &mut self.copy,
                &format!(
                    "select {} from {}.{}",
                    columns.join(", "),
                    quote_ident(&self.schema),
                    quote_ident(model)
                ),
            );
            let key: Vec<&str> = key.iter().map(String::as_str).collect();
            let differences = compare(&copy, &source, &key);
            if !differences.is_empty() {
                return Err(Failure::Differs {
                    model: model.clone(),
                    differences: Box::new(differences),
                });
            }
            rows += source.rows.len();
        }
        Ok(rows)
    }
}

/// The tables that the models of `f` read, each with the columns and the key of its mirror.
/// Asks the source, whose slot nothing may use meanwhile.
pub fn mirrored_tables(f: &StreamFixture) -> Vec<TableShape> {
    let pipeline = f.load().unwrap();
    let SourceKind::Postgres(config) = &pipeline.source.kind;
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let source = runtime.block_on(PostgresSource::connect(config, &pipeline.models));
    source.unwrap().plan().tables.clone()
}

/// Compares the mirrors in the state file of `f`, which no run has open, with `tables`, by
/// their keys and in every column, and stops at the first that differs. Gives the number of
/// rows of them all. They are only equal while nothing has changed a table since the position
/// that was saved. `seed` is for messages.
pub fn compare_mirrors(
    f: &StreamFixture,
    tables: &[TableShape],
    source: &mut postgres::Client,
    seed: u64,
) -> Result<usize, Failure> {
    let mut rows = 0;
    for shape in tables {
        let name = shape.table.recorded();
        let mirror = read_mirror(&f.state_path(), &name, &shape.columns, &shape.key);
        let columns: Vec<String> = shape.columns.iter().map(as_sent).collect();
        let query = format!("select {} from {}", columns.join(", "), shape.table.sql());
        let key = shape.key_names();
        let key: Vec<&str> = key.iter().map(String::as_str).collect();
        let mut differences = compare(&mirror, &read(source, &query), &key);
        differences.what = "mirror";
        if !differences.is_empty() {
            return Err(Failure::MirrorDiffers {
                table: name,
                differences: Box::new(differences),
                seed,
            });
        }
        rows += mirror.rows.len();
    }
    Ok(rows)
}

/// A column in the text form that a mirror gives for it. That is what the source sends, which
/// `::text` is not for every type: it cuts the spaces that end a `char(5)`, for one.
fn as_sent(column: &ColumnSpec) -> String {
    let name = quote_ident(&column.name);
    match column.kind {
        ValueKind::Boolean => name,
        // `is not null` says no to a composite value that has a NULL in it
        _ => format!(
            "case when {name} is distinct from null then format('%s', {name}) end as {name}"
        ),
    }
}

/// Why a copy or a mirror did not pass.
#[derive(Debug)]
pub enum Failure {
    /// The copy was not live and past `past` in time.
    Late {
        past: Position,
        /// Boxed to keep the error small.
        found: Option<Box<Progress>>,
        timeout: Duration,
    },
    /// slip-stream ended by itself.
    Exited(ExitStatus),
    Differs {
        model: String,
        /// Boxed to keep the error small.
        differences: Box<Differences>,
    },
    MirrorDiffers {
        /// As the state names it.
        table: String,
        /// What it calls the copy is the mirror.
        differences: Box<Differences>,
        seed: u64,
    },
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Failure::Late {
                past,
                found,
                timeout,
            } => {
                write!(
                    f,
                    "did not catch up within {} s: it ",
                    timeout.as_secs_f64()
                )?;
                match found {
                    None => write!(f, "has no progress row")?,
                    Some(found) => {
                        let live = if found.live { "live" } else { "hidden" };
                        write!(f, "is {live} ")?;
                        match found.position {
                            None => write!(f, "with no position")?,
                            Some(position) => write!(f, "at {}", lsn::show(position))?,
                        }
                    }
                }
                write!(f, ", and should be live and past {}", lsn::show(*past))
            }
            Failure::Exited(status) => write!(f, "slip-stream exited by itself: {status}"),
            Failure::Differs { model, differences } => {
                write!(f, "model {model}: {differences}")
            }
            Failure::MirrorDiffers {
                table,
                differences,
                seed,
            } => write!(
                f,
                "seed {seed}: the mirror of {table}: {differences}\nrepeat with SLIP_STREAM_TEST_SEED={seed}"
            ),
        }
    }
}

/// Where a checkpoint kills slip-stream with SIGKILL, and when it starts it
/// again.
#[derive(Clone, Copy, Debug)]
pub enum Kill {
    /// Before the batch's first transaction; started again after its first
    /// half.
    BeforeTheBatch,
    /// After the first half; started again after the rest.
    DuringTheBatch,
    /// This long after the batch's last transaction; started again at once.
    WhileCatchingUp(Duration),
}

impl fmt::Display for Kill {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Kill::BeforeTheBatch => write!(f, "killed before the batch"),
            Kill::DuringTheBatch => write!(f, "killed during the batch"),
            Kill::WhileCatchingUp(delay) => write!(f, "killed {delay:?} after the batch"),
        }
    }
}

/// Drives slip-stream one checkpoint at a time, so that a test can act in
/// between.
pub struct Harness {
    /// `None` until the first checkpoint starts it. Declared first, so that it
    /// is killed before the fixture's folder goes.
    pub running: Option<Running>,
    /// `TIMEOUT`, unless a test changes it.
    pub timeout: Duration,
    /// The source's server and the name of its slot, which tells when a run is over.
    slot: (&'static PgServer, String),
    pub fixture: StreamFixture,
    sides: Sides,
    /// Those that the mirrors are of, once they were compared.
    tables: Option<Vec<TableShape>>,
    marker: Marker,
    seed: u64,
    checkpoints: usize,
    /// The checkpoints begun so far.
    checkpoint: usize,
    /// The transactions committed so far.
    transactions: usize,
}

impl Harness {
    /// `checkpoints` is how many the test will run, for messages.
    pub fn new(
        fixture: StreamFixture,
        sides: Sides,
        marker: Marker,
        (server, slot): (&'static PgServer, &str),
        seed: u64,
        checkpoints: usize,
    ) -> Harness {
        Harness {
            running: None,
            timeout: TIMEOUT,
            slot: (server, slot.to_string()),
            fixture,
            sides,
            tables: None,
            marker,
            seed,
            checkpoints,
            checkpoint: 0,
            transactions: 0,
        }
    }

    /// Commits `sql`, one transaction each, waits for the copy, and compares.
    /// When slip-stream does not run, it starts after the first half of them,
    /// so that the first batch begins before it does and may go on during its
    /// fill.
    pub fn checkpoint(&mut self, sql: &[String]) -> Result<usize, FailedCheckpoint> {
        self.checkpoint_with(sql, None)
    }

    /// Like `checkpoint`, with slip-stream killed and started again on the way.
    /// A kill needs a run to kill: before the first checkpoint's batch there is
    /// none.
    pub fn checkpoint_with(
        &mut self,
        sql: &[String],
        kill: Option<Kill>,
    ) -> Result<usize, FailedCheckpoint> {
        self.checkpoint += 1;
        let first = self.transactions + 1;
        self.commit_batch(sql, kill)
            .and_then(|()| {
                let running = self.running.as_mut().unwrap();
                self.sides.catch_up(&self.marker, running, self.timeout)
            })
            .and_then(|()| self.sides.compare())
            .map_err(|why| FailedCheckpoint {
                why,
                seed: self.seed,
                checkpoint: self.checkpoint,
                checkpoints: self.checkpoints,
                first,
                last: self.transactions,
                kill,
            })
    }

    /// Commits `sql`, with slip-stream killed and started where `kill` says.
    /// It runs afterwards.
    fn commit_batch(&mut self, sql: &[String], kill: Option<Kill>) -> Result<(), Failure> {
        let (before, after) = sql.split_at(sql.len().div_ceil(2));
        match kill {
            None => {
                self.commit(before);
                self.start();
                self.commit(after);
            }
            Some(Kill::BeforeTheBatch) => {
                self.kill()?;
                self.commit(before);
                self.start();
                self.commit(after);
            }
            Some(Kill::DuringTheBatch) => {
                self.commit(before);
                self.kill()?;
                self.commit(after);
                self.start();
            }
            Some(Kill::WhileCatchingUp(delay)) => {
                self.commit(before);
                self.start();
                self.commit(after);
                thread::sleep(delay);
                self.kill()?;
                self.start();
            }
        }
        Ok(())
    }

    /// Starts slip-stream, unless it runs.
    fn start(&mut self) {
        let fixture = &self.fixture;
        self.running.get_or_insert_with(|| fixture.spawn());
    }

    /// Kills slip-stream, and waits until the next run can have the slot and
    /// the destination's schema. A run that has ended by itself is a failure,
    /// not a kill.
    fn kill(&mut self) -> Result<(), Failure> {
        let running = self.running.as_mut().expect("a run to kill");
        if let Some(status) = running.exited() {
            return Err(Failure::Exited(status));
        }
        assert_no_secrets(&self.running.take().unwrap().kill());
        self.wait_free();
        Ok(())
    }

    /// Waits until nothing has the slot and the destination's schema.
    fn wait_free(&self) {
        let (server, slot) = &self.slot;
        wait_slot_inactive(server, slot);
        wait_schema_unlocked(server, &self.sides.schema);
    }

    /// Compares each mirror with its table, and gives the rows of them all. Call it between
    /// two checkpoints: the copy has everything then, and nothing else is written. The file
    /// can be read only while slip-stream does not run. So this stops it, which saves all that
    /// the copy has, and starts it again once every mirror is right. It waits until the new
    /// run has taken over: a kill may come next, and is to hit one that streams.
    pub fn compare_mirrors(&mut self) -> Result<usize, Failure> {
        self.end_run();
        let rows = self.compare_saved()?;
        self.start();
        let resumed = |stderr: &str| stderr.contains("info: resuming after ");
        let running = self.running.as_ref().unwrap();
        running.wait_stderr(resumed, self.timeout);
        Ok(rows)
    }

    /// Compares the mirrors that the last run left. Only while none is going on.
    pub fn compare_saved(&mut self) -> Result<usize, Failure> {
        self.wait_free();
        let fixture = &self.fixture;
        let tables = self.tables.get_or_insert_with(|| mirrored_tables(fixture));
        compare_mirrors(fixture, tables, &mut self.sides.source, self.seed)
    }

    /// A transaction that fails is a mistake in the test.
    fn commit(&mut self, sql: &[String]) {
        for sql in sql {
            self.transactions += 1;
            if let Err(error) = run_sql(&mut self.sides.source, sql) {
                panic!(
                    "seed {}: transaction {} failed: {error}",
                    self.seed, self.transactions
                );
            }
        }
    }

    /// Stops slip-stream after the last checkpoint, as `end_run` does, and compares the
    /// mirrors once more. They are right also when the test has made a copy wrong. Gives
    /// their rows.
    pub fn stop(mut self) -> usize {
        self.end_run();
        let compared = self.compare_saved();
        compared.unwrap_or_else(|failure| panic!("{failure}"))
    }

    /// Stops slip-stream. Panics unless it exits with 0, no `error:`, and no
    /// secret.
    pub fn end_run(&mut self) {
        let running = self.running.take();
        let out = running.expect("a checkpoint starts slip-stream").stop();
        assert_no_secrets(&out);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            out.status.code() == Some(0) && !stderr.contains("error:"),
            "seed {}: slip-stream did not stop cleanly: {}; stderr:\n{stderr}",
            self.seed,
            out.status
        );
    }
}

/// Which checkpoint failed, and why.
#[derive(Debug)]
pub struct FailedCheckpoint {
    pub why: Failure,
    seed: u64,
    checkpoint: usize,
    checkpoints: usize,
    /// The batch's first and last transaction, counted from the run's start.
    first: usize,
    last: usize,
    kill: Option<Kill>,
}

impl fmt::Display for FailedCheckpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let FailedCheckpoint {
            why,
            seed,
            checkpoint,
            checkpoints,
            first,
            last,
            kill,
        } = self;
        write!(f, "seed {seed}: checkpoint {checkpoint} of {checkpoints} ")?;
        if first == last {
            write!(f, "(transaction {first})")?;
        } else {
            write!(f, "(transactions {first} to {last})")?;
        }
        if let Some(kill) = kill {
            write!(f, ", with slip-stream {kill}")?;
        }
        write!(f, ": {why}\nrepeat with SLIP_STREAM_TEST_SEED={seed}")
    }
}
