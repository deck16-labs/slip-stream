//! What the state needs of the thing that keeps it: named tables of byte keys and
//! values, read by key and in key order, and saved together.

use std::io;
use std::path::Path;

pub type Table = &'static str;

/// A key and its value.
pub type Entry = (Vec<u8>, Vec<u8>);

/// One of the changes that a save makes, in order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Write {
    Put {
        table: Table,
        key: Vec<u8>,
        value: Vec<u8>,
    },
    /// Every entry from `from` on, up to `to` and without it, or to the table's end when
    /// it is `None`.
    DeleteRange {
        table: Table,
        from: Vec<u8>,
        to: Option<Vec<u8>>,
    },
}

#[derive(Debug)]
pub enum StoreError {
    /// Another store has the file.
    InUse,
    /// The file is no store, or was altered. This says how, without a value from it.
    Damaged(String),
    Io(io::Error),
}

/// An open file. Nobody else can open it as long as this lives.
pub trait Store: Send {
    fn get(&self, table: Table, key: &[u8]) -> Result<Option<Vec<u8>>, StoreError>;
    /// The first entry at or after `from`.
    fn next(&self, table: Table, from: &[u8]) -> Result<Option<Entry>, StoreError>;
    /// Durable together when it returns, or not at all. An error can also come after
    /// they are durable, and the store may then refuse every later save.
    fn save(&mut self, writes: &[Write]) -> Result<(), StoreError>;
}

/// What makes and opens stores, so that a test can put its own in place.
pub trait Stores: Send + Sync {
    /// `None` when there is no file.
    fn open(&self, path: &Path) -> Result<Option<Box<dyn Store>>, StoreError>;
    /// A new file that holds `first` from the moment it has its name. `InUse` when there
    /// is a file already.
    fn make(&self, path: &Path, first: &[Write]) -> Result<Box<dyn Store>, StoreError>;
}
