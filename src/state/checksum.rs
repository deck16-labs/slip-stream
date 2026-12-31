//! The checksum that the file has beside each row of a mirror, so that a damaged row is
//! refused: redb does not notice all damage itself.

use bytes::Bytes;

/// That of CRC-32C (Castagnoli), its highest power in the lowest bit.
const POLYNOMIAL: u32 = 0x82F6_3B78;

/// `TABLES[n][byte]` is what `byte` adds to the checksum when `n` more bytes come after it.
static TABLES: [[u32; 256]; 8] = tables();

/// What the file has for a row: the row's bytes, as `crate::row` writes them, and then its
/// checksum in 4 bytes, little-endian. That is the CRC-32C of three things, one after the other:
/// the length of the row's name (4 bytes, little-endian), the name, and the row's bytes. `name`
/// is what `Mirrors::key` gave.
///
/// The name is in it so that a row which is found under another row's name is refused. The
/// length is in it because damage can move the border between name and row: the two together
/// then have the same bytes as before, and only the length tells.
pub fn with_checksum(name: &[u8], row: &[u8]) -> Bytes {
    [row, &checksum(name, row).to_le_bytes()].concat().into()
}

/// The row in what the file has under `name`. `None` for anything that `with_checksum` does not
/// give.
pub fn without_checksum(name: &[u8], value: &Bytes) -> Option<Bytes> {
    let (row, found) = value.split_last_chunk()?;
    let is_right = checksum(name, row) == u32::from_le_bytes(*found);
    is_right.then(|| value.slice_ref(row))
}

fn checksum(name: &[u8], row: &[u8]) -> u32 {
    // redb takes no name that is longer than 4 bytes can say.
    let length = (name.len() as u32).to_le_bytes();
    crc32c(&[&length, name, row])
}

/// The CRC-32C of `parts`, one after the other.
fn crc32c(parts: &[&[u8]]) -> u32 {
    !parts.iter().fold(!0, |crc, part| go_on(crc, part))
}

/// Takes `bytes` into the checksum so far, eight at a time.
fn go_on(mut crc: u32, bytes: &[u8]) -> u32 {
    let (eights, rest) = bytes.as_chunks();
    for eight in eights {
        let [a, b, c, d, e, f, g, h] = (u64::from_le_bytes(*eight) ^ u64::from(crc)).to_le_bytes();
        crc = TABLES[7][usize::from(a)]
            ^ TABLES[6][usize::from(b)]
            ^ TABLES[5][usize::from(c)]
            ^ TABLES[4][usize::from(d)]
            ^ TABLES[3][usize::from(e)]
            ^ TABLES[2][usize::from(f)]
            ^ TABLES[1][usize::from(g)]
            ^ TABLES[0][usize::from(h)];
    }
    for byte in rest {
        let [low, ..] = crc.to_le_bytes();
        crc = TABLES[0][usize::from(low ^ byte)] ^ (crc >> 8);
    }
    crc
}

const fn tables() -> [[u32; 256]; 8] {
    let mut tables = [[0; 256]; 8];
    let mut byte = 0;
    while byte < 256 {
        let mut crc = byte as u32;
        let mut n = 0;
        while n < 8 {
            let mut bit = 0;
            while bit < 8 {
                crc = (crc >> 1) ^ ((crc & 1) * POLYNOMIAL);
                bit += 1;
            }
            tables[n][byte] = crc;
            n += 1;
        }
        byte += 1;
    }
    tables
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The same, one bit at a time.
    fn bit_by_bit(bytes: &[u8]) -> u32 {
        let mut crc = !0;
        for byte in bytes {
            crc ^= u32::from(*byte);
            for _ in 0..8 {
                let is_set = crc & 1 == 1;
                crc >>= 1;
                if is_set {
                    crc ^= POLYNOMIAL;
                }
            }
        }
        !crc
    }

    /// The check value of the CRC catalogues, and the examples of RFC 3720, B.4.
    #[test]
    fn it_is_the_published_crc() {
        assert_eq!(crc32c(&[b"123456789"]), 0xE306_9283);
        assert_eq!(crc32c(&[]), 0);

        let up: Vec<u8> = (0..32).collect();
        let down: Vec<u8> = (0..32).rev().collect();
        // An iSCSI read command.
        let mut command = [0; 48];
        for (at, byte) in [
            (0, 0x01),
            (1, 0xC0),
            (16, 0x14),
            (22, 0x04),
            (27, 0x14),
            (31, 0x18),
            (32, 0x28),
            (40, 0x02),
        ] {
            command[at] = byte;
        }
        // As the RFC prints them, which is how the file has them.
        for (bytes, expected) in [
            (&[0; 32][..], [0xAA, 0x36, 0x91, 0x8A]),
            (&[0xFF; 32], [0x43, 0xAB, 0xA8, 0x62]),
            (&up, [0x4E, 0x79, 0xDD, 0x46]),
            (&down, [0x5C, 0xDB, 0x3F, 0x11]),
            (&command, [0x56, 0x3A, 0x96, 0xD9]),
        ] {
            assert_eq!(crc32c(&[bytes]).to_le_bytes(), expected);
        }
    }

    #[test]
    fn it_is_the_same_bit_by_bit_however_it_is_split() {
        // No byte is like the one before it, and every byte is there.
        let bytes: Vec<u8> = (0..=255).map(|n: u8| n.wrapping_mul(167) ^ 0x5A).collect();
        for length in (0..=100).chain([255, 256]) {
            let bytes = &bytes[..length];
            let expected = bit_by_bit(bytes);
            for split in 0..=length {
                let (one, two) = bytes.split_at(split);
                assert_eq!(crc32c(&[one, two]), expected, "{split} of {length} bytes");
            }
        }
    }

    #[test]
    fn a_row_comes_back_only_as_it_was() {
        let long = vec![7; 1000];
        for row in [&b""[..], b"\0", b"a row", &long] {
            let value = with_checksum(b"name", row);
            let covered = [b"\x04\0\0\0name", row].concat();
            let checksum = bit_by_bit(&covered).to_le_bytes();
            assert_eq!(value, [row, &checksum].concat());
            assert_eq!(without_checksum(b"name", &value).as_deref(), Some(row));
            assert_eq!(without_checksum(b"nam", &value), None);
            for length in 0..value.len() {
                assert_eq!(without_checksum(b"name", &value.slice(..length)), None);
            }
        }
    }
}
