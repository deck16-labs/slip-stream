//! An opaque, ordered position in a source's change stream. For Postgres it is
//! the WAL location (LSN), printed the way Postgres writes it.

use std::fmt;
use std::str::FromStr;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Position(pub u64);

impl Position {
    /// Bytes that sort as positions do. The LSN is in the last 8, big-endian, and the
    /// first 8 are 0: another source may need more room.
    pub fn to_bytes(self) -> [u8; 16] {
        u128::from(self.0).to_be_bytes()
    }

    /// Reads `to_bytes`' form.
    pub fn from_bytes(bytes: [u8; 16]) -> Position {
        Position(u128::from_be_bytes(bytes) as u64)
    }

    /// Those bytes as 32 lowercase digits, which sort as positions do.
    pub fn to_hex(self) -> String {
        hex(self.to_bytes())
    }

    /// Reads `to_hex`'s form.
    pub fn from_hex(text: &str) -> Option<Position> {
        from_hex(text).map(Position::from_bytes)
    }
}

/// 32 lowercase digits, which sort as the bytes do.
pub(crate) fn hex(bytes: [u8; 16]) -> String {
    format!("{:032x}", u128::from_be_bytes(bytes))
}

/// Reads `hex`'s form and no other.
pub(crate) fn from_hex(text: &str) -> Option<[u8; 16]> {
    let is_digit = |b| matches!(b, b'0'..=b'9' | b'a'..=b'f');
    if text.len() != 32 || !text.bytes().all(is_digit) {
        return None;
    }
    Some(u128::from_str_radix(text, 16).ok()?.to_be_bytes())
}

impl fmt::Display for Position {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:X}/{:X}", self.0 >> 32, self.0 & 0xFFFF_FFFF)
    }
}

/// The text is not a position such as `0/16B3748`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsePositionError;

impl fmt::Display for ParsePositionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("not a position; expected two hex numbers separated by '/', like 0/16B3748")
    }
}

impl std::error::Error for ParsePositionError {}

impl FromStr for Position {
    type Err = ParsePositionError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let (high, low) = text.split_once('/').ok_or(ParsePositionError)?;
        let part = |s: &str| {
            if s.is_empty() || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err(ParsePositionError);
            }
            u32::from_str_radix(s, 16).map_err(|_| ParsePositionError)
        };
        Ok(Position(
            (u64::from(part(high)?) << 32) | u64::from(part(low)?),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn positions_print_and_parse_like_postgres_lsns() {
        assert_eq!(Position(0x16B3748).to_string(), "0/16B3748");
        assert_eq!(Position((0x1 << 32) | 0xA).to_string(), "1/A");
        assert_eq!(
            "0/16b3748".parse::<Position>().unwrap(),
            Position(0x16B3748)
        );
        assert!("16B3748".parse::<Position>().is_err() && "0/".parse::<Position>().is_err());
        assert!(Position(1) < Position(2));
    }
    #[test]
    fn positions_travel_as_bytes_and_text() {
        let position = Position(0x16B3748);
        assert_eq!(position.to_hex(), "000000000000000000000000016b3748");
        assert_eq!(
            position.to_bytes(),
            [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x01, 0x6B, 0x37, 0x48]
        );
        for position in [Position(0), position, Position(u64::MAX)] {
            assert_eq!(Position::from_bytes(position.to_bytes()), position);
            assert_eq!(Position::from_hex(&position.to_hex()), Some(position));
        }
        for text in [
            "",
            "00000000000000000000000016b3748",
            "0000000000000000000000000016b3748",
            "000000000000000000000000016B3748",
            "+00000000000000000000000016b3748",
            "00000000000000000000000001é3748",
            "0/16B3748",
        ] {
            assert_eq!(Position::from_hex(text), None, "{text}");
        }
    }

    #[test]
    fn the_text_sorts_as_the_positions_do() {
        let positions = [0, 9, 0xA, 0x10, 0xFF, 0x100, 0x1_0000_0000, u64::MAX].map(Position);
        assert!(positions.is_sorted());
        assert!(positions.map(Position::to_hex).is_sorted());
        assert!(positions.map(Position::to_bytes).is_sorted());
    }
}
