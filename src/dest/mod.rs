//! Destinations: where a stream's changes are written.

pub mod jsonl;
pub mod postgres;

use std::future::Future;
use std::time::SystemTime;

use crate::change::ChangeBatch;
use crate::config::TableName;
use crate::fill::{Opened, RowKey};
use crate::position::Position;
use crate::source::{StreamIdentity, TableShape};

/// Receives the table's rows first, when `open` reports `Filling`: `fill_rows`, then
/// `fill_end`. Then a stream's changes in order: change batches and truncates, each
/// transaction ended by `commit`, and `progress` between transactions.
pub trait Destination {
    type Error: std::error::Error + Send + Sync + 'static;
    /// Checks the destination against the source's stream and table, creates what it
    /// needs, and returns where it stands, with the last position it durably holds. The
    /// engine may confirm that position to the source at once.
    fn open(
        &mut self,
        identity: &StreamIdentity,
        table: &TableShape,
    ) -> impl Future<Output = Result<Opened, Self::Error>> + Send;
    /// During the fill: upserts, and `after`, the key of the batch's last row. A flush
    /// makes them durable together.
    fn fill_rows(
        &mut self,
        batch: &ChangeBatch,
        after: &RowKey,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
    /// Records the fill end durably, after what `fill_rows` sent.
    fn fill_end(&mut self, end: Position) -> impl Future<Output = Result<(), Self::Error>> + Send;
    fn changes(
        &mut self,
        batch: &ChangeBatch,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
    fn truncate(
        &mut self,
        table: &TableName,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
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
}
