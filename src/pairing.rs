//! What ties a state file to the copies it belongs to.

use std::fs::File;
use std::io::{self, Read};

use crate::position::{from_hex, hex};

/// Drawn at random for each new pipeline. Its state file and its destination both keep
/// it, so that neither is ever used with another pipeline's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PairingId([u8; 16]);

impl PairingId {
    pub fn random() -> io::Result<PairingId> {
        random_bytes().map(PairingId)
    }

    /// 32 lowercase digits.
    pub fn to_hex(self) -> String {
        hex(self.0)
    }

    /// Reads `to_hex`'s form.
    pub fn from_hex(text: &str) -> Option<PairingId> {
        from_hex(text).map(PairingId)
    }

    pub(crate) fn to_bytes(self) -> [u8; 16] {
        self.0
    }

    pub(crate) const fn from_bytes(bytes: [u8; 16]) -> PairingId {
        PairingId(bytes)
    }
}

/// From the operating system, so that two machines started from one image differ too.
pub(crate) fn random_bytes<const N: usize>() -> io::Result<[u8; N]> {
    let mut bytes = [0; N];
    File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_travel_as_text_and_differ() {
        let id = PairingId([0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 0xa, 0xb, 0xc, 0xd, 0xe, 0xff]);
        assert_eq!(id.to_hex(), "000102030405060708090a0b0c0d0eff");
        assert_eq!(PairingId::from_hex(&id.to_hex()), Some(id));
        for text in [
            "",
            "000102030405060708090a0b0c0d0ef",
            &id.to_hex().to_uppercase(),
        ] {
            assert_eq!(PairingId::from_hex(text), None, "{text}");
        }
        assert_ne!(PairingId::random().unwrap(), PairingId::random().unwrap());
    }
}
