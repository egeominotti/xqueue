use super::types::{MAX_RELAY_ID_LENGTH, MAX_RELAY_TOPIC_BYTES, MAX_RELAY_TOPIC_SEGMENTS};
use crate::error::{RelayError, RelayErrorCode};

/// Validate Relay identifier (`namespace`, `nodeId`, `endpointId`) without allocating.
#[inline]
pub fn validate_relay_id_ref<'a>(value: &'a str, label: &str) -> Result<&'a str, RelayError> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(RelayError::new(
            RelayErrorCode::InvalidId,
            format!("{label} cannot be empty"),
        ));
    }
    if trimmed.len() > MAX_RELAY_ID_LENGTH {
        return Err(RelayError::new(
            RelayErrorCode::InvalidId,
            format!("{label} exceeds {MAX_RELAY_ID_LENGTH} characters"),
        ));
    }
    if trimmed.chars().any(|c| c.is_control()) {
        return Err(RelayError::new(
            RelayErrorCode::InvalidId,
            format!("{label} contains control characters"),
        ));
    }
    Ok(trimmed)
}

/// Validate Relay identifier (`namespace`, `nodeId`, `endpointId`).
pub fn validate_relay_id(value: &str, label: &str) -> Result<String, RelayError> {
    Ok(validate_relay_id_ref(value, label)?.to_string())
}

fn validate_segments(value: &str, allow_wildcards: bool) -> Result<(), RelayError> {
    let code = if allow_wildcards {
        RelayErrorCode::InvalidPattern
    } else {
        RelayErrorCode::InvalidTopic
    };
    if value.is_empty() {
        return Err(RelayError::new(code, "cannot be empty"));
    }
    if value.len() > MAX_RELAY_TOPIC_BYTES {
        return Err(RelayError::new(
            code,
            format!("exceeds {MAX_RELAY_TOPIC_BYTES} UTF-8 bytes"),
        ));
    }
    if value.starts_with('.') || value.ends_with('.') {
        return Err(RelayError::new(code, "cannot have leading or trailing '.'"));
    }
    if value.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(RelayError::new(
            code,
            "cannot contain whitespace or control characters",
        ));
    }
    let mut seg_count = 0usize;
    let mut saw_gt = false;
    for seg in value.split('.') {
        seg_count += 1;
        if seg_count > MAX_RELAY_TOPIC_SEGMENTS {
            return Err(RelayError::new(
                code,
                format!("exceeds {MAX_RELAY_TOPIC_SEGMENTS} segments"),
            ));
        }
        if saw_gt {
            return Err(RelayError::new(
                RelayErrorCode::InvalidPattern,
                "'>' is only allowed as the final segment",
            ));
        }
        if seg.is_empty() {
            return Err(RelayError::new(code, "cannot contain empty segments"));
        }
        let has_star = seg.contains('*');
        let has_gt = seg.contains('>');
        if !allow_wildcards && (has_star || has_gt) {
            return Err(RelayError::new(
                RelayErrorCode::InvalidTopic,
                "concrete topic cannot contain wildcards '*' or '>'",
            ));
        }
        if allow_wildcards {
            if has_star && seg != "*" {
                return Err(RelayError::new(
                    RelayErrorCode::InvalidPattern,
                    "'*' must occupy an entire segment",
                ));
            }
            if has_gt {
                if seg != ">" {
                    return Err(RelayError::new(
                        RelayErrorCode::InvalidPattern,
                        "'>' must occupy an entire segment",
                    ));
                }
                saw_gt = true;
            }
        }
    }
    Ok(())
}

pub fn validate_relay_topic(topic: &str) -> Result<(), RelayError> {
    validate_segments(topic, false)
}

pub fn validate_relay_pattern(pattern: &str) -> Result<(), RelayError> {
    validate_segments(pattern, true)
}

/// Match a validated concrete topic against a validated subscription pattern (`*` = 1 segment, `>` = 1+ trailing segments).
pub fn topic_matches_pattern(topic: &str, pattern: &str) -> bool {
    let mut t_iter = topic.split('.');
    let mut p_iter = pattern.split('.');
    loop {
        match (p_iter.next(), t_iter.next()) {
            (Some(">"), Some(_)) => return true, // '>' matches 1 or more trailing segments
            (Some(">"), None) => return false,   // 'a.>' does NOT match 'a'
            (Some("*"), Some(_)) => continue,
            (Some(p), Some(t)) if p == t => continue,
            (None, None) => return true,
            _ => return false,
        }
    }
}

/// Inclusive Redis-style `[start, end]` slice bounds (where `end < 0` counts from end, `-1` = last).
pub fn slice_inclusive<T: Clone>(items: &[T], start: i64, end: i64) -> Vec<T> {
    let len = items.len() as i64;
    if len == 0 {
        return Vec::new();
    }
    let s = if start < 0 {
        (len + start).max(0)
    } else {
        start
    };
    let e = if end < 0 {
        len + end
    } else {
        end.min(len - 1)
    };
    if s >= len || e < s || e < 0 {
        return Vec::new();
    }
    items[s as usize..=e as usize].to_vec()
}
