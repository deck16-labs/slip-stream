//! Destinations: where a stream's changes are written.

pub mod jsonl;
pub mod postgres;

use std::future::Future;
use std::sync::Arc;
use std::time::SystemTime;

use crate::change::ChangeBatch;
use crate::fill::{FillRows, Opened};
use crate::model::Plan;
use crate::position::Position;
use crate::source::StreamIdentity;

/// Receives the models' rows first, when `open` reports `Filling`: for each source table
/// in the plan's order `fill_rows`, then `table_filled`, and after the last one
/// `fill_end`. Then a stream's changes in order: change batches and truncates, each
/// transaction ended by `commit`, and `progress` between transactions. `table` and
/// `model` are indices into the plan's tables and models.
pub trait Destination {
    type Error: std::error::Error + Send + Sync + 'static;
    /// Checks the destination against the source's stream and the plan, creates what it
    /// needs, and returns where it stands, with the last position it durably holds. The
    /// engine may confirm that position to the source at once.
    fn open(
        &mut self,
        identity: &StreamIdentity,
        plan: &Arc<Plan>,
    ) -> impl Future<Output = Result<Opened, Self::Error>> + Send;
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
    /// Only between transactions, or during the fill. Makes everything received durable
    /// and returns the last marker position now durable. When `confirm` is true, the
    /// engine will confirm that position to the source, so the destination records it
    /// durably first.
    fn flush(
        &mut self,
        confirm: bool,
    ) -> impl Future<Output = Result<Option<Position>, Self::Error>> + Send;
    /// Instead of a flush, on a stop inside a transaction: nothing received since the last
    /// flush may become durable as a whole transaction.
    fn discard(&mut self) -> impl Future<Output = Result<(), Self::Error>> + Send;
    /// How to start over, as the end of a message that has not said so yet: from the
    /// space before " Then start over" on. Only after `open`, which says what stream it
    /// belongs to.
    fn start_over(&self) -> String;
}
