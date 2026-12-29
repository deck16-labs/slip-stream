//! Destinations: where a stream's changes are written.

pub mod jsonl;
pub mod postgres;

use std::future::Future;
use std::sync::Arc;
use std::time::SystemTime;

use crate::change::ChangeBatch;
use crate::fill::{FillRows, Opened};
use crate::model::Plan;
use crate::pairing::PairingId;
use crate::position::Position;
use crate::source::StreamNames;
use crate::start_over::StartsOver;

/// Whose copies a destination holds.
#[derive(Debug)]
pub struct Found<E> {
    pub names: StreamNames,
    /// The error is that nothing pairs with them, most likely because an earlier
    /// slip-stream made them.
    pub pairing: Result<PairingId, E>,
}

/// What a destination is opened for.
#[derive(Debug, Clone, Copy)]
pub struct Opening<'a> {
    /// The destination keeps this and the names with its copies.
    pub pairing: PairingId,
    pub names: &'a StreamNames,
    pub plan: &'a Arc<Plan>,
    /// Whether the copies are still to be made.
    pub new: bool,
    /// The saved position. The destination has had everything up to it.
    pub saved: Position,
}

/// Is asked first, in this order, whose copies it has (`look`), whether they fit
/// (`check`), and to make or take up its copies (`open`).
///
/// Then receives the models' rows, when `check` gave `Filling`: for each source table
/// in the plan's order `fill_rows`, then `table_filled`, and after the last one
/// `fill_end`. Then a stream's changes in order: change batches and truncates, each
/// transaction ended by `commit`, and `progress` between transactions. `table` and
/// `model` are indices into the plan's tables and models.
pub trait Destination {
    type Error: StartsOver + std::error::Error + Send + Sync + 'static;
    /// Whose copies are here; `None` when there are none. Changes nothing. An error says
    /// that this cannot be told.
    fn look(
        &mut self,
    ) -> impl Future<Output = Result<Option<Found<Self::Error>>, Self::Error>> + Send;
    /// Checks its copies for `opening`, and says where they stand. Changes nothing.
    fn check(
        &mut self,
        opening: &Opening<'_>,
    ) -> impl Future<Output = Result<Opened, Self::Error>> + Send;
    /// Makes the copies, or makes the ones it has ready for more. Only after `check`.
    /// The position `check` gave is durable when it returns.
    fn open(
        &mut self,
        opening: &Opening<'_>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
    /// One read of the table being filled: its models' upserts, and how far it has come.
    /// A flush makes them durable together.
    fn fill_rows(
        &mut self,
        rows: &FillRows<'_>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
    /// Every row of the table is read. Durable when it returns, with what `fill_rows` sent.
    fn table_filled(
        &mut self,
        table: usize,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
    /// Every table is filled. Records the fill end durably.
    fn fill_end(&mut self, end: Position) -> impl Future<Output = Result<(), Self::Error>> + Send;
    /// A model's upserts and deletes, in its columns.
    fn changes(
        &mut self,
        model: usize,
        batch: &ChangeBatch,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
    /// The model's source table was emptied.
    fn truncate(&mut self, model: usize) -> impl Future<Output = Result<(), Self::Error>> + Send;
    fn commit(
        &mut self,
        end: Position,
        committed_at: SystemTime,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
    fn progress(
        &mut self,
        position: Position,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
    /// Only between transactions, or during the fill. Makes everything received durable,
    /// and returns the last position now durable.
    fn flush(&mut self) -> impl Future<Output = Result<Option<Position>, Self::Error>> + Send;
    /// Instead of a flush, on a stop inside a transaction: nothing received since the last
    /// flush may become durable as a whole transaction.
    fn discard(&mut self) -> impl Future<Output = Result<(), Self::Error>> + Send;
    /// What a message calls the place of its copies: `schema search`, or a file's path.
    fn place(&self) -> String;
    /// This side's part of the steps, as `StartOver` holds it.
    fn start_over(&self) -> String;
}
