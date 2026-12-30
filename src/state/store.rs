//! What the state needs of the thing that keeps it: named tables of byte keys and
//! values, read by key and in key order, and saved together.

use std::io;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;

pub type Table = &'static str;

/// A key and its value.
pub type Entry = (Bytes, Bytes);

/// One of the changes that a save makes, in order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Write {
    Put {
        table: Table,
        key: Bytes,
        value: Bytes,
    },
    /// Nothing happens when the key is not there.
    Delete { table: Table, key: Bytes },
    /// Every entry from `from` on, up to `to` and without it, or to the table's end when
    /// it is `None`.
    DeleteRange {
        table: Table,
        from: Bytes,
        to: Option<Bytes>,
    },
}

impl Write {
    /// The table it changes.
    pub fn table(&self) -> Table {
        match self {
            Write::Put { table, .. }
            | Write::Delete { table, .. }
            | Write::DeleteRange { table, .. } => table,
        }
    }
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
pub trait Store: Send + Sync {
    /// What each of `keys` has, all as of the same save.
    fn get(&self, table: Table, keys: &[Bytes]) -> Result<Vec<Option<Bytes>>, StoreError>;
    /// At most `limit` entries from `from` on, in key order.
    fn page(&self, table: Table, from: &[u8], limit: usize) -> Result<Vec<Entry>, StoreError>;
    /// Durable together when it returns, or not at all. Others may read meanwhile, and find
    /// what was there before. An error can also come after they are durable, and the store
    /// may then refuse every later save.
    fn save(&self, writes: &[Write]) -> Result<(), StoreError>;
}

/// What makes and opens stores, so that a test can put its own in place.
pub trait Stores: Send + Sync {
    /// `None` when there is no file.
    fn open(&self, path: &Path) -> Result<Option<Arc<dyn Store>>, StoreError>;
    /// A new file that holds `first` from the moment it has its name. `InUse` when there
    /// is a file already.
    fn make(&self, path: &Path, first: &[Write]) -> Result<Arc<dyn Store>, StoreError>;
}
