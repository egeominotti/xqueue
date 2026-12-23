//! Strict RFC 5280 ASN.1 DER X.509 leaf certificate parser and validity window checker.
//!
//! Replaces `x509-parser` (which pulled `oid-registry`, `der-parser`, `asn1-rs`, `nom`, and `time`)
//! with a compact, zero-extra-dependency validator verifying DER structure and `notBefore..=notAfter`.

use chrono::{DateTime, NaiveDate, Utc};

const TAG_INTEGER: u8 = 0x02;
const TAG_BIT_STRING: u8 = 0x03;
const TAG_UTC_TIME: u8 = 0x17;
const TAG_GENERALIZED_TIME: u8 = 0x18;
const TAG_SEQUENCE: u8 = 0x30;
const TAG_EXPLICIT_VERSION: u8 = 0xA0;

fn read_tlv(input: &[u8]) -> Result<(u8, &[u8], &[u8]), ()> {
    if input.len() < 2 {
        return Err(());
    }
    let tag = input[0];
    let len_byte = input[1];
    let (len, rest) = if len_byte < 0x80 {
        (len_byte as usize, &input[2..])
    } else if len_byte == 0x80 || len_byte == 0xFF {
        return Err(());
    } else {
        let octets = (len_byte & 0x7f) as usize;
        if octets == 0 || octets > 4 || input.len() < 2 + octets {
            return Err(());
        }
        // DER requires minimal length encoding (no leading zero byte, length >= 128).
        if input[2] == 0 {
            return Err(());
        }
        let mut len = 0usize;
        for &b in &input[2..2 + octets] {
            len = (len << 8) | (b as usize);
        }
        if len < 0x80 {
            return Err(());
        }
        (len, &input[2 + octets..])
    };
    if rest.len() < len {
        return Err(());
    }
    Ok((tag, &rest[..len], &rest[len..]))
}

fn expect_tag(input: &[u8], expected: u8) -> Result<(&[u8], &[u8]), ()> {
    let (tag, val, rest) = read_tlv(input)?;
    if tag != expected {
        return Err(());
    }
    Ok((val, rest))
}

fn parse_digits(bytes: &[u8]) -> Result<u32, ()> {
    let mut acc = 0u32;
    for &b in bytes {
        if !b.is_ascii_digit() {
            return Err(());
        }
        acc = acc * 10 + (b - b'0') as u32;
    }
    Ok(acc)
}

fn parse_x509_time(tag: u8, bytes: &[u8]) -> Result<DateTime<Utc>, ()> {
    let (year, tail) = match tag {
        TAG_UTC_TIME => {
            if bytes.len() != 13 || bytes[12] != b'Z' {
                return Err(());
            }
            let yy = parse_digits(&bytes[0..2])? as i32;
            let year = if yy >= 50 { 1900 + yy } else { 2000 + yy };
            (year, &bytes[2..12])
        }
        TAG_GENERALIZED_TIME => {
            if bytes.len() != 15 || bytes[14] != b'Z' {
                return Err(());
            }
            let year = parse_digits(&bytes[0..4])? as i32;
            (year, &bytes[4..14])
        }
        _ => return Err(()),
    };
    let month = parse_digits(&tail[0..2])?;
    let day = parse_digits(&tail[2..4])?;
    let hour = parse_digits(&tail[4..6])?;
    let min = parse_digits(&tail[6..8])?;
    let sec = parse_digits(&tail[8..10])?;
    let date = NaiveDate::from_ymd_opt(year, month, day).ok_or(())?;
    let dt = date.and_hms_opt(hour, min, sec).ok_or(())?;
    Ok(dt.and_utc())
}

fn extract_validity(der: &[u8]) -> Result<(DateTime<Utc>, DateTime<Utc>), ()> {
    let (cert_body, outer_tail) = expect_tag(der, TAG_SEQUENCE)?;
    if !outer_tail.is_empty() {
        return Err(());
    }
    let (tbs, rest) = expect_tag(cert_body, TAG_SEQUENCE)?;
    let (_, rest) = expect_tag(rest, TAG_SEQUENCE)?; // signatureAlgorithm
    let (_, cert_tail) = expect_tag(rest, TAG_BIT_STRING)?; // signatureValue
    if !cert_tail.is_empty() {
        return Err(());
    }

    let mut cur = tbs;
    if cur.first() == Some(&TAG_EXPLICIT_VERSION) {
        let (ver_wrap, next) = expect_tag(cur, TAG_EXPLICIT_VERSION)?;
        let (_, ver_tail) = expect_tag(ver_wrap, TAG_INTEGER)?;
        if !ver_tail.is_empty() {
            return Err(());
        }
        cur = next;
    }
    let (_, cur) = expect_tag(cur, TAG_INTEGER)?; // serialNumber
    let (_, cur) = expect_tag(cur, TAG_SEQUENCE)?; // signature
    let (_, cur) = expect_tag(cur, TAG_SEQUENCE)?; // issuer
    let (validity, cur) = expect_tag(cur, TAG_SEQUENCE)?; // validity
    let (_, cur) = expect_tag(cur, TAG_SEQUENCE)?; // subject
    let (_, _) = expect_tag(cur, TAG_SEQUENCE)?; // subjectPublicKeyInfo

    let (t1, v1, v_rest) = read_tlv(validity)?;
    let (t2, v2, v_tail) = read_tlv(v_rest)?;
    if !v_tail.is_empty() {
        return Err(());
    }
    Ok((parse_x509_time(t1, v1)?, parse_x509_time(t2, v2)?))
}

/// Validate DER-encoded X.509 leaf certificate structure and `notBefore <= now <= notAfter`.
pub(super) fn validate_x509_leaf_der(der: &[u8], now: DateTime<Utc>) -> Result<(), &'static str> {
    let (not_before, not_after) =
        extract_validity(der).map_err(|()| "TLS leaf certificate failed X.509 parsing")?;
    if now < not_before || now > not_after {
        return Err("TLS leaf certificate is expired or not yet valid");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;

    #[test]
    fn validates_rcgen_cert_and_rejects_expired_or_malformed() {
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let der = cert.cert.der().as_ref();
        assert!(validate_x509_leaf_der(der, Utc::now()).is_ok());

        let (nb, na) = extract_validity(der).unwrap();
        assert_eq!(
            validate_x509_leaf_der(der, nb - Duration::seconds(1)),
            Err("TLS leaf certificate is expired or not yet valid")
        );
        assert_eq!(
            validate_x509_leaf_der(der, na + Duration::seconds(1)),
            Err("TLS leaf certificate is expired or not yet valid")
        );
        assert_eq!(
            validate_x509_leaf_der(&der[..der.len() / 2], Utc::now()),
            Err("TLS leaf certificate failed X.509 parsing")
        );
        assert_eq!(
            validate_x509_leaf_der(b"not-a-der-cert", Utc::now()),
            Err("TLS leaf certificate failed X.509 parsing")
        );
    }
}
