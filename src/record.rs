//! The format of one log entry:
//!
//! ```text
//! crc32 (4) | expires, ms since 1970, 0 = never (8) | key length (4) | value length (4) | key | value
//! ```
//!
//! Numbers are little-endian. A value length of `u32::MAX` marks a deletion. The
//! checksum covers everything after itself.

pub const HEADER: usize = 20;
pub const MAX_KEY: usize = 64 * 1024;
pub const MAX_VALUE: usize = 64 * 1024 * 1024;
const DELETED: u32 = u32::MAX;

const TABLE: [u32; 256] = {
    let mut table = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut c = i as u32;
        let mut bit = 0;
        while bit < 8 {
            c = if c & 1 == 1 { 0xEDB8_8320 ^ (c >> 1) } else { c >> 1 };
            bit += 1;
        }
        table[i] = c;
        i += 1;
    }
    table
};

/// The CRC-32 that zip and PNG files use.
pub fn crc32(bytes: &[u8]) -> u32 {
    !bytes.iter().fold(!0, |c, b| TABLE[((c ^ u32::from(*b)) & 0xFF) as usize] ^ (c >> 8))
}

/// Encodes a value, or a deletion when `value` is `None`.
pub fn encode(key: &[u8], value: Option<&[u8]>, expires: u64) -> Vec<u8> {
    let body = value.unwrap_or_default();
    let mut out = Vec::with_capacity(HEADER + key.len() + body.len());
    out.extend([0; 4]);
    out.extend(expires.to_le_bytes());
    out.extend((key.len() as u32).to_le_bytes());
    out.extend(value.map_or(DELETED, |v| v.len() as u32).to_le_bytes());
    out.extend(key);
    out.extend(body);
    let crc = crc32(&out[4..]);
    out[..4].copy_from_slice(&crc.to_le_bytes());
    out
}

#[derive(Debug, PartialEq, Eq)]
pub struct Record<'a> {
    pub key: &'a [u8],
    /// `None` for a deletion.
    pub value: Option<&'a [u8]>,
    pub expires: u64,
    /// Bytes the entry takes up in the log.
    pub size: usize,
}

/// Decodes the entry at the start of `bytes`. `None` means there isn't a whole,
/// undamaged one there.
pub fn decode(bytes: &[u8]) -> Option<Record<'_>> {
    let u32_at = |at: usize| Some(u32::from_le_bytes(bytes.get(at..at + 4)?.try_into().ok()?));
    let crc = u32_at(0)?;
    let expires = u64::from_le_bytes(bytes.get(4..12)?.try_into().ok()?);
    let (key_len, value_len) = (u32_at(12)? as usize, u32_at(16)?);
    let deleted = value_len == DELETED;
    let value_len = if deleted { 0 } else { value_len as usize };
    if key_len > MAX_KEY || value_len > MAX_VALUE {
        return None;
    }
    let size = HEADER + key_len + value_len;
    let body = bytes.get(4..size)?;
    if crc32(body) != crc {
        return None;
    }
    let (key, value) = bytes[HEADER..size].split_at(key_len);
    Some(Record { key, value: (!deleted).then_some(value), expires, size })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc_matches_the_standard_check_value() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
    }

    #[test]
    fn round_trip() {
        for (k, v, e) in [(&b"name"[..], Some(&b"Achieng"[..]), 0), (b"", Some(b""), 7), (b"gone", None, 0), (b"\0\r\n", Some(&[255; 300]), u64::MAX)] {
            let bytes = encode(k, v, e);
            assert_eq!(decode(&bytes), Some(Record { key: k, value: v, expires: e, size: bytes.len() }));
        }
    }

    #[test]
    fn any_flipped_bit_or_missing_byte_is_noticed() {
        let good = encode(b"key", Some(b"value"), 12345);
        for i in 0..good.len() * 8 {
            let mut bad = good.clone();
            bad[i / 8] ^= 1 << (i % 8);
            assert_eq!(decode(&bad), None, "bit {i}");
        }
        for n in 0..good.len() {
            assert_eq!(decode(&good[..n]), None, "{n} bytes");
        }
    }
}
