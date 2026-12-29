//! A position of a Postgres source is a WAL location (LSN): in the last 8 of its bytes,
//! big-endian, with the first 8 at 0. Positions so sort as their LSNs do.

use crate::position::Position;

/// The position that stands for `lsn`.
pub fn position(lsn: u64) -> Position {
    Position::from_bytes(u128::from(lsn).to_be_bytes())
}

/// The LSN a position stands for. One past every LSN, which only a damaged file or table
/// gives, reads as the last one.
pub fn lsn(position: Position) -> u64 {
    u64::try_from(u128::from_be_bytes(position.to_bytes())).unwrap_or(u64::MAX)
}

/// Reads an LSN as Postgres writes it, such as `0/16B3748`.
pub fn parse(text: &str) -> Option<Position> {
    let (high, low) = text.split_once('/')?;
    let part = |s: &str| {
        let is_hex = !s.is_empty() && s.bytes().all(|b| b.is_ascii_hexdigit());
        is_hex.then(|| u32::from_str_radix(s, 16).ok()).flatten()
    };
    Some(position(
        (u64::from(part(high)?) << 32) | u64::from(part(low)?),
    ))
}

/// Writes a position as Postgres writes its LSN.
pub fn show(position: Position) -> String {
    let lsn = lsn(position);
    format!("{:X}/{:X}", lsn >> 32, lsn & 0xFFFF_FFFF)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lsns_read_and_write_as_postgres_writes_them() {
        assert_eq!(show(position(0x16B3748)), "0/16B3748");
        assert_eq!(show(position((0x1 << 32) | 0xA)), "1/A");
        assert_eq!(parse("0/16b3748"), Some(position(0x16B3748)));
        for text in ["16B3748", "0/", "/0", "0/+1", "0/100000000", "0/1/2"] {
            assert_eq!(parse(text), None, "{text}");
        }
        assert_eq!(lsn(position(u64::MAX)), u64::MAX);
        assert_eq!(
            position(0x16B3748).to_hex(),
            "000000000000000000000000016b3748"
        );
    }

    #[test]
    fn positions_sort_as_lsns_do() {
        let lsns = [0, 9, 0xA, 0x10, 0xFF, 0x100, 0x1_0000_0000, u64::MAX];
        assert!(lsns.map(position).is_sorted());
        assert_eq!(lsns.map(position).map(lsn), lsns);
    }

    /// Only a damaged file or table gives one: it reads as the last LSN, so that it is
    /// still not before any.
    #[test]
    fn a_position_past_every_lsn_reads_as_the_last_one() {
        let past = Position::from_hex("00000000000000010000000000000005").unwrap();
        assert!(past > position(u64::MAX));
        assert_eq!(lsn(past), u64::MAX);
        assert_eq!(show(past), "FFFFFFFF/FFFFFFFF");
    }
}
