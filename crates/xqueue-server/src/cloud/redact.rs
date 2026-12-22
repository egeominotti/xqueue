//! HMAC-SHA256 signing and recursive sensitive-field JSON redaction for CloudAgent (`redact.ts`).

use hmac::{Hmac, Mac};
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;
const MAX_REDACT_DEPTH: usize = 32;

pub fn compute_hmac_hex(secret: &[u8], data: &[u8]) -> String {
    let mut mac = HmacSha256::new_from_slice(secret).expect("HMAC accepts any key size");
    mac.update(data);
    hex::encode(mac.finalize().into_bytes())
}

fn redact_inner(val: &mut serde_json::Value, redact_fields: &[String], depth: usize) {
    if depth >= MAX_REDACT_DEPTH || redact_fields.is_empty() {
        return;
    }
    match val {
        serde_json::Value::Object(map) => {
            for (k, v) in map.iter_mut() {
                if redact_fields.iter().any(|r| r.eq_ignore_ascii_case(k)) {
                    *v = serde_json::Value::String("[REDACTED]".into());
                } else {
                    redact_inner(v, redact_fields, depth + 1);
                }
            }
        }
        serde_json::Value::Array(arr) => {
            for item in arr.iter_mut() {
                redact_inner(item, redact_fields, depth + 1);
            }
        }
        _ => {}
    }
}

/// Redact sensitive object keys recursively before exporting payloads to Cloud.
pub fn redact_json_value(val: &mut serde_json::Value, redact_fields: &[String]) {
    redact_inner(val, redact_fields, 0);
}

/// Gate and redact a payload according to `include_job_data` and `redact_fields` (`filterCloudPayload`).
pub(super) fn filter_cloud_payload(
    mut val: serde_json::Value,
    include_job_data: bool,
    redact_fields: &[String],
) -> Option<serde_json::Value> {
    if !include_job_data {
        return None;
    }
    redact_json_value(&mut val, redact_fields);
    Some(val)
}
