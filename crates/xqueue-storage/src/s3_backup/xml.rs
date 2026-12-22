//! Minimal dependency-free XML parser and URL encoder for S3 ListObjectsV2.

use super::config::S3BackupObject;

pub(crate) fn urlencoding_minimal(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Minimal dependency-free XML `<Contents>` parser for S3 ListObjectsV2.
pub(crate) fn parse_list_bucket_xml(xml: &str) -> Vec<S3BackupObject> {
    let mut out = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find("<Contents>") {
        rest = &rest[start + 10..];
        let Some(end) = rest.find("</Contents>") else {
            break;
        };
        let block = &rest[..end];
        let key = extract_xml_tag(block, "Key").unwrap_or_default();
        let size = extract_xml_tag(block, "Size")
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);
        let last_modified = extract_xml_tag(block, "LastModified").unwrap_or_default();
        if !key.is_empty() {
            out.push(S3BackupObject {
                key,
                size,
                last_modified,
            });
        }
        rest = &rest[end + 11..];
    }
    out
}

fn extract_xml_tag(block: &str, tag: &str) -> Option<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let s = block.find(&open)? + open.len();
    let e = block[s..].find(&close)? + s;
    Some(block[s..e].to_string())
}
