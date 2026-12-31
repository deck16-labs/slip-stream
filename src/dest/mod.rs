//! Destinations: where a stream's changes are written.

pub mod jsonl;
pub mod postgres;

use std::future::Future;
use std::sync::Arc;
use std::time::SystemTime;

use crate::change::{ChangeBatch, ColumnSpec};
use crate::pairing::PairingId;
use crate::position::Position;
use crate::source::StreamNames;
use crate::start_over::StartsOver;
use crate::types::TypeTree;

/// One of the copies a destination holds. How its rows come about is not the
/// destination's matter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopyShape {
    pub name: String,
    pub columns: Vec<CopyField>,
    /// Indices into `columns`, in key order.
    pub key: Vec<usize>,
}

/// A column of a copy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopyField {
    pub spec: ColumnSpec,
    /// What its type is made of, when it is one of the source's own.
    pub own_type: Option<Arc<TypeTree>>,
    /// Its type for a reader: the source's name for it, or its kind's.
    pub type_name: String,
}

/// Whose copies a destination holds.
#[derive(Debug)]
pub struct Found<E> {
    pub names: StreamNames,
    /// The error is that nothing pairs with them, most likely because an earlier
    /// slip-stream made them.
    pub pairing: Result<PairingId, E>,
}

/// Where the state stands. A destination that is behind it has lost something. What it
/// has beyond it is written again, or cut, or shows that the state is an older one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Standing {
    /// The copies are still to be made.
    New,
    /// The first copy is not over. The state has the copies' rows up to this flush, 0 for
    /// none.
    Filling { flush: u64 },
    /// The rows are copied; `flush` was the last one of them. The copies go live at the
    /// first flush at or past `fill_end`, unless they are. `saved` is the saved position.
    Filled {
        flush: u64,
        fill_end: Position,
        saved: Position,
    },
}

/// What a destination is opened for.
#[derive(Debug, Clone, Copy)]
pub struct Opening<'a> {
    /// The destination keeps this and the names with its copies.
    pub pairing: PairingId,
    pub names: &'a StreamNames,
    /// Its copies. Whatever is written later names one by its index here.
    pub copies: &'a [CopyShape],
    pub standing: Standing,
}

/// How far a destination is by itself. New copies have reached nothing.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Reached {
    pub position: Option<Position>,
    /// The number of its last fill flush, also when it drops the rows of that one because
    /// the state does not have it: the engine counts on from there. `None` when it can only
    /// tell that it has them all.
    pub flush: Option<u64>,
    /// Whether it drops all that it has beyond the state while the first copy is not over. One
    /// that keeps that cannot go on with a state from before it was written.
    pub cuts_back: bool,
}

/// Why a destination cannot be opened for its copies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OpenError<E> {
    Column(ColumnRefused),
    Other(E),
}

impl<E> From<E> for OpenError<E> {
    fn from(error: E) -> OpenError<E> {
        OpenError::Other(error)
    }
}

/// A column it cannot hold as it is. Whoever knows how the column is made says what else
/// can be done.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnRefused {
    /// Indices into the copies, and into its columns.
    pub copy: usize,
    pub column: usize,
    /// The rest of a sentence that starts with the column.
    pub reason: String,
    /// What to do at the destination.
    pub step: String,
}

/// Is asked first, in this order, whose copies it has (`look`), whether they fit
/// (`check`), and to make or take up its copies (`open`). The source is then read, for hours
/// at times. Meanwhile `look` may come again, now and then, to see that the destination is
/// still there: only an error counts then.
///
/// Then receives the rows of the first copy, unless the state has them all: `fill_rows`
/// as often as there are some, a `fill_flush` now and then, and `fill_end` once. Then a
/// stream's changes in order: change batches and truncates, each transaction ended by
/// `commit`, and `progress` between transactions. `copy` is an index into the copies it
/// was opened for.
pub trait Destination {
    type Error: StartsOver + std::error::Error + Send + Sync + 'static;
    /// Whose copies are here; `None` when there are none. Changes nothing. An error says
    /// that this cannot be told, also when nothing answers for long: the engine waits for
    /// this, and does nothing else meanwhile.
    fn look(
        &mut self,
    ) -> impl Future<Output = Result<Option<Found<Self::Error>>, Self::Error>> + Send;
    /// Checks its copies for `opening`, and says how far it is. Changes nothing.
    fn check(
        &mut self,
        opening: &Opening<'_>,
    ) -> impl Future<Output = Result<Reached, OpenError<Self::Error>>> + Send;
    /// Makes the copies, or makes the ones it has ready for more. Only after `check`.
    /// What `check` gave is durable when it returns.
    fn open(
        &mut self,
        opening: &Opening<'_>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
    /// Rows for the copies, by their index. The same row may come again after a restart.
    fn fill_rows(
        &mut self,
        writes: &[(usize, ChangeBatch)],
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
    /// Makes the rows received durable, together with `number`. The numbers only grow.
    fn fill_flush(&mut self, number: u64) -> impl Future<Output = Result<(), Self::Error>> + Send;
    /// Every row is there. Durable when it returns, with `number`.
    fn fill_end(
        &mut self,
        number: u64,
        end: Position,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
    /// A copy's upserts and deletes, in its columns.
    fn changes(
        &mut self,
        copy: usize,
        batch: &ChangeBatch,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
    /// The copy is to be emptied.
    fn truncate(&mut self, copy: usize) -> impl Future<Output = Result<(), Self::Error>> + Send;
    fn commit(
        &mut self,
        end: Position,
        committed_at: SystemTime,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
    fn progress(
        &mut self,
        position: Position,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
    /// Only between transactions, after the fill. Makes everything received durable, and
    /// returns the last position now durable.
    fn flush(&mut self) -> impl Future<Output = Result<Option<Position>, Self::Error>> + Send;
    /// Instead of a flush, on a stop inside a transaction: nothing received since the last
    /// flush may become durable as a whole transaction.
    fn discard(&mut self) -> impl Future<Output = Result<(), Self::Error>> + Send;
    /// What a message calls the place of its copies: `schema search`, or a file's path.
    fn place(&self) -> String;
    /// This side's part of the steps, as `StartOver` holds it.
    fn start_over(&self) -> String;
}
