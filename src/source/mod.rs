//! Sources of changes.

pub mod postgres;

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use crate::change::{ChangeBatch, ColumnSpec, SourceChanges};
use crate::config::TableName;
use crate::fill::{FillReport, FillStage, RowKey};
use crate::model::Plan;
use crate::position::Position;
use crate::start_over::StartsOver;
use crate::state::StateError;

/// Stands for a name that was not recorded.
const NO_VALUE: &str = "(none)";

/// How long a source goes on asking for what it must know before it gives another
/// event, unless it is told otherwise. Then its stream ends with an error. A destination
/// that is asked whether it is still there has as long.
pub const ANSWER_LIMIT: Duration = Duration::from_secs(30);

/// The most keys that `Source::read_again` takes.
pub const READ_AGAIN: usize = 100;

/// What a stream is called. For Postgres: `system_id`, `database`, and `slot`, in that
/// order. The state and the copies keep it, so that neither is ever used for another
/// stream. The tables are the models' matter, and recorded with them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamNames(pub Vec<(String, String)>);

impl StreamNames {
    /// The first of these names that `recorded` has another value for: the name, the
    /// recorded value or `(none)`, and this one. Names only it has do not count.
    pub fn difference(&self, recorded: &StreamNames) -> Option<(String, String, String)> {
        self.0.iter().find_map(|(name, value)| {
            let mut names = recorded.0.iter();
            let before = names.find(|(recorded, _)| recorded == name);
            let before = before.map_or(NO_VALUE, |(_, value)| value);
            (before != value).then(|| (name.clone(), before.to_string(), value.clone()))
        })
    }
}

/// A change to the source's own records.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecordChange {
    Put {
        key: Vec<u8>,
        value: Vec<u8>,
    },
    /// Every record from `from` on, up to `to` and without it.
    DeleteRange {
        from: Vec<u8>,
        to: Vec<u8>,
    },
}

/// A record's key and its value.
pub type Record = (Vec<u8>, Vec<u8>);

/// The source's own records, as the state file has them.
pub trait Records: Sync {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StateError>;
    /// The first record at or after `from`.
    fn next(&self, from: &[u8]) -> Result<Option<Record>, StateError>;
    /// The error for a record that is missing, or not as the source writes it.
    fn unreadable(&self) -> StateError;
}

/// Where a stream is to go on, and what the source remembers of it.
#[derive(Clone, Copy)]
pub struct Resume<'a> {
    /// The saved position.
    pub saved: Position,
    /// The destination's position. `None` when it has none yet.
    pub destination: Option<Position>,
    pub records: &'a dyn Records,
}

/// Why a stream cannot go on, or why that is not known.
#[derive(Debug)]
pub enum ResumeError<E> {
    Source(E),
    /// The source's records cannot be read.
    State(StateError),
}

/// The columns a table's changes will carry, in table order, as the source's
/// catalog has them at startup. `key` holds column indices, in key order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableShape {
    pub table: TableName,
    pub columns: Vec<ColumnSpec>,
    pub key: Vec<usize>,
}

impl TableShape {
    /// The names of the key's columns, in key order.
    pub fn key_names(&self) -> Vec<String> {
        self.key
            .iter()
            .map(|&column| self.columns[column].name.clone())
            .collect()
    }
}

/// What a source calls one of its transactions. Only the source reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransactionId(pub Vec<u8>);

/// One step of a source's stream. Transactions arrive whole and in commit order:
/// `Begin`, then any number of `Changes` and `Truncate`, then `Commit`.
#[derive(Debug, Clone)]
pub enum SourceEvent {
    /// A transaction's first event. `commit` places the transaction: at or after the
    /// previous transaction's `Commit.end`, and strictly before this transaction's own
    /// `Commit.end`. The engine skips a transaction whose `commit` is below the saved
    /// position, and does not write one whose `commit` is below the destination's, so
    /// `commit` must never be the transaction's own end: the last transaction written
    /// would then be written again after every restart.
    Begin {
        commit: Position,
        committed_at: SystemTime,
        id: TransactionId,
    },
    /// Rows of one of the plan's tables, at most `BATCH_ROWS`, in the columns the plan
    /// has for it. Changes to one table keep their order.
    Changes(SourceChanges),
    /// One of the plan's tables was emptied. Its rows sent earlier in the transaction
    /// come first.
    Truncate { table: TableName },
    /// A transaction's last event. `end` values strictly increase, and `end` is the
    /// position the engine saves and then confirms once the destination holds the
    /// transaction.
    Commit {
        end: Position,
        committed_at: SystemTime,
    },
    /// Only between transactions: every transaction still to come has a `Begin.commit`
    /// at or after `position`. Values below the last `Commit.end` are allowed and ignored.
    Progress { position: Position },
}

/// A source of committed changes to the tables its plan's models read.
pub trait Source {
    type Error: StartsOver + std::error::Error + Send + Sync + 'static;
    /// This side's part of the steps, as `StartOver` holds it.
    fn start_over(&self) -> String;
    /// What this stream is called.
    fn names(&self) -> &StreamNames;
    /// The position as a person knows it.
    fn show(&self, position: Position) -> String;
    /// For a new pipeline: where its stream begins, and what to remember with it.
    fn begin(&mut self) -> (Position, Vec<RecordChange>);
    /// What to save together with `saved`. The source is told that position once it is
    /// saved, and can be asked for more events until then.
    fn remember(&mut self, saved: Position) -> Vec<RecordChange>;
    /// Whether its stream can go on from there. Only before `start`. It may wait for a
    /// source that is only behind, up to its answer limit, and as long again for the
    /// last answer. Must be cancel-safe: a stop drops it.
    fn check_resume(
        &mut self,
        resume: &Resume<'_>,
    ) -> impl Future<Output = Result<(), ResumeError<Self::Error>>> + Send;
    /// The models to run, and the tables this source follows for them. `table` below is
    /// an index into its tables.
    fn plan(&self) -> &Arc<Plan>;
    /// About how many rows a table holds; `None` when the source cannot say.
    fn estimated_rows(&self, table: usize) -> Option<u64>;
    /// Before a run first reads its tables, with `Reading`, and before it first writes the
    /// copies, with `Writing`: the source's stream is closed meanwhile. The stage counts what
    /// earlier runs did, for the source's messages.
    fn begin_fill(
        &mut self,
        stage: FillStage,
    ) -> impl Future<Output = Result<FillReport, Self::Error>> + Send;
    /// Up to `BATCH_ROWS` rows of a table after `after`, or from the start, in key order:
    /// one batch of inserts with the plan's columns for it; `None` when none are left.
    /// Each call is its own short read. The engine drops it only to stop.
    fn read_rows(
        &mut self,
        table: usize,
        after: Option<&RowKey>,
    ) -> impl Future<Output = Result<Option<ChangeBatch>, Self::Error>> + Send;
    /// The rows with these keys, each as it is once the transaction beside it is over: one
    /// batch of inserts, without the keys that have no row, or `None` when none has. At most
    /// `READ_AGAIN` keys. The engine drops it only to stop.
    fn read_again(
        &mut self,
        table: usize,
        rows: &[(RowKey, TransactionId)],
    ) -> impl Future<Output = Result<Option<ChangeBatch>, Self::Error>> + Send;
    /// Where the source is now, if it can later show less than it does now, as a standby does
    /// that has crashed: at or past the commit of every change that an earlier read could have
    /// seen. `None` for a source that keeps all that it has shown. Unlike `fill_end` it waits
    /// for nothing, so it can miss a change that such a source shows before it is past it. Only
    /// before `start`, and also after a read that was dropped. The engine drops it only to stop.
    fn shown(&mut self) -> impl Future<Output = Result<Option<Position>, Self::Error>> + Send;
    /// Where the source is now: at or past the commit of every change that an earlier read of
    /// this run could have seen. It may take some seconds to know that. The engine drops it
    /// only to stop.
    fn fill_end(&mut self) -> impl Future<Output = Result<Position, Self::Error>> + Send;
    /// At each progress line of the first copy; an error stops the run.
    fn check_fill(
        &mut self,
        stage: FillStage,
    ) -> impl Future<Output = Result<FillReport, Self::Error>> + Send;
    /// Starts the stream after `after`, the saved position. The source may still yield
    /// transactions at or before it; the engine skips them. Fails if the source can no
    /// longer stream from there, as when another consumer has read past it.
    fn start(&mut self, after: Position) -> impl Future<Output = Result<(), Self::Error>> + Send;
    /// Ends the stream that `start` began, once the last confirmation has gone out. What it had
    /// not given yet comes again: `start` may then be called again.
    fn stop(&mut self) -> impl Future<Output = Result<(), Self::Error>> + Send;
    /// The next event, or `None` when the stream has ended for good. Must be
    /// cancel-safe: the engine polls it in `select!` and drops it when a timer fires.
    fn next(&mut self) -> impl Future<Output = Result<Option<SourceEvent>, Self::Error>> + Send;
    /// The state is saved at `position`, with what `remember` gave for it, and has everything
    /// up to there: in its mirrors, and once the copies are written, the destination holds it
    /// too. The source treats nothing after it as consumed. It may send the confirmation later.
    fn confirm(&mut self, position: Position);
    /// Delivers the last confirmation, if it has not gone out yet, then closes. Errors
    /// are dropped: what was confirmed is saved, and the next `start` tells the source again.
    fn shutdown(self) -> impl Future<Output = ()> + Send;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(names: &[(&str, &str)]) -> StreamNames {
        let names = names.iter();
        StreamNames(
            names
                .map(|(name, value)| (name.to_string(), value.to_string()))
                .collect(),
        )
    }

    #[test]
    fn the_first_other_name_is_told() {
        let now = names(&[("system_id", "7555"), ("database", "app"), ("slot", "a")]);
        let told = |recorded: &[(&str, &str)]| now.difference(&names(recorded));
        let difference = |name: &str, recorded: &str, now: &str| {
            Some((name.to_string(), recorded.to_string(), now.to_string()))
        };
        assert_eq!(now.difference(&now), None);
        // In these names' order, whatever the recorded ones' is.
        assert_eq!(
            told(&[("slot", "b"), ("database", "shop"), ("system_id", "7555")]),
            difference("database", "shop", "app")
        );
        assert_eq!(
            told(&[("system_id", "7555"), ("database", "app")]),
            difference("slot", "(none)", "a")
        );
        // A name that an earlier slip-stream recorded, and this one does not know.
        assert_eq!(
            told(&[
                ("publication", "p"),
                ("system_id", "7555"),
                ("database", "app"),
                ("slot", "a"),
            ]),
            None
        );
    }
}
