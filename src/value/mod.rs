//! Values of Postgres's types, computed with as Postgres does. Nothing here knows
//! of batches or models.

pub mod float;
pub mod numeric;
pub mod text;
pub mod time;

/// Why a value could not be computed or read. It holds no value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueError {
    DivisionByZero,
    /// Its type cannot hold it.
    OutOfRange,
    /// Any other error, such as a text that is not of the type.
    Other,
}

impl std::fmt::Display for ValueError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            ValueError::DivisionByZero => "division by zero",
            ValueError::OutOfRange => "out of range",
            ValueError::Other => "a value that cannot be computed",
        })
    }
}

impl std::error::Error for ValueError {}
