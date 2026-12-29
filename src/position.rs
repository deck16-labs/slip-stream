//! A position in a source's change stream: 16 bytes that sort in stream order. Only the
//! source makes one from what it knows, reads that back out of it, and shows it to a
//! person. Everyone else may copy, compare, and store it, and read it back.

use std::fmt;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Position([u8; 16]);

impl Position {
    /// Bytes that sort as positions do.
    pub fn to_bytes(self) -> [u8; 16] {
        self.0
    }

    /// Reads `to_bytes`' form.
    pub fn from_bytes(bytes: [u8; 16]) -> Position {
        Position(bytes)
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

/// As `to_hex` writes it: what it stands for only its source knows.
impl fmt::Debug for Position {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Position({})", self.to_hex())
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

/// A position for the tests that have no source to make one: a greater `n` is a later one.
#[cfg(test)]
pub(crate) fn at(n: u64) -> Position {
    Position(u128::from(n).to_be_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn positions_travel_as_bytes_and_text() {
        let position = at(0x16B3748);
        assert_eq!(position.to_hex(), "000000000000000000000000016b3748");
        assert_eq!(
            position.to_bytes(),
            [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x01, 0x6B, 0x37, 0x48]
        );
        for position in [at(0), position, at(u64::MAX)] {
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

    /// All 16 bytes, also those that no source of today uses.
    #[test]
    fn what_is_written_is_what_is_read() {
        let bytes = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 0xFF];
        let position = Position::from_bytes(bytes);
        assert_eq!(position.to_bytes(), bytes);
        assert_eq!(position.to_hex(), "0102030405060708090a0b0c0d0e0fff");
        assert_eq!(Position::from_hex(&position.to_hex()), Some(position));
    }

    #[test]
    fn the_text_sorts_as_the_positions_do() {
        let mut positions = [0, 9, 0xA, 0x10, 0xFF, 0x100, 0x1_0000_0000, u64::MAX]
            .map(at)
            .to_vec();
        positions.push(Position([1; 16]));
        assert!(positions.is_sorted());
        assert!(positions.iter().map(|p| p.to_hex()).is_sorted());
        assert!(positions.iter().map(|p| p.to_bytes()).is_sorted());
    }
}
