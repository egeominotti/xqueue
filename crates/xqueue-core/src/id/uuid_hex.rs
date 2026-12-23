//! Fast canonical lowercase hyphenated UUID parser and encoder (`0196a1b2-c3d4-7e5f-...`).
//! Avoids `uuid::Uuid::parse_str` multi-format checks and round-trip re-encoding on hot paths.

const HEX_LOWER: &[u8; 16] = b"0123456789abcdef";

const HEX_VAL: [u8; 256] = {
    let mut t = [0xffu8; 256];
    let mut i = 0u8;
    while i < 10 {
        t[(b'0' + i) as usize] = i;
        i += 1;
    }
    let mut j = 0u8;
    while j < 6 {
        t[(b'a' + j) as usize] = 10 + j;
        j += 1;
    }
    t
};

const BYTE_POS: [usize; 16] = [
    0, 2, 4, 6, 9, 11, 14, 16, 19, 21, 24, 26, 28, 30, 32, 34,
];

/// Parse a strictly canonical lowercase hyphenated 36-byte UUID into `[u8; 16]`.
/// Returns `None` on any uppercase, non-hex, wrong length, or misplaced hyphen.
#[inline]
pub(crate) fn parse_canonical_lower_uuid(s: &str) -> Option<[u8; 16]> {
    let b = s.as_bytes();
    if b.len() != 36 || b[8] != b'-' || b[13] != b'-' || b[18] != b'-' || b[23] != b'-' {
        return None;
    }
    let mut out = [0u8; 16];
    let mut bad = 0u8;
    for (idx, &p) in BYTE_POS.iter().enumerate() {
        let hi = HEX_VAL[b[p] as usize];
        let lo = HEX_VAL[b[p + 1] as usize];
        bad |= hi | lo;
        out[idx] = (hi << 4) | lo;
    }
    if (bad & 0xf0) != 0 {
        return None;
    }
    Some(out)
}

/// Encode `[u8; 16]` as canonical lowercase hyphenated UUID into a 36-byte stack buffer.
#[inline]
pub(crate) fn encode_canonical_lower_uuid<'a>(bytes: &[u8; 16], out: &'a mut [u8; 36]) -> &'a str {
    out[8] = b'-';
    out[13] = b'-';
    out[18] = b'-';
    out[23] = b'-';
    for (idx, &p) in BYTE_POS.iter().enumerate() {
        let v = bytes[idx];
        out[p] = HEX_LOWER[(v >> 4) as usize];
        out[p + 1] = HEX_LOWER[(v & 0x0f) as usize];
    }
    // SAFETY: Every byte written is ASCII (`0-9`, `a-f`, `-`), which is valid UTF-8.
    unsafe { std::str::from_utf8_unchecked(out) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    #[test]
    fn canonical_uuid_hex_matches_uuid_crate() {
        let raw: [u8; 16] = [
            0x01, 0x96, 0xa1, 0xb2, 0xc3, 0xd4, 0x7e, 0x5f, 0x80, 0x01, 0x23, 0x45, 0x67, 0x89,
            0xab, 0xef,
        ];
        let mut buf = [0u8; 36];
        let fast = encode_canonical_lower_uuid(&raw, &mut buf);
        let ref_s = Uuid::from_bytes(raw).hyphenated().to_string();
        assert_eq!(fast, ref_s);
        assert_eq!(parse_canonical_lower_uuid(fast), Some(raw));
        assert_eq!(parse_canonical_lower_uuid(&ref_s.to_uppercase()), None);
        assert_eq!(parse_canonical_lower_uuid("not-a-uuid"), None);
    }
}
