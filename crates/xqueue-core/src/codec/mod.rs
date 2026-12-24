//! Protocol v3 MessagePack framing, zero-copy validation, JS-safe encoding,
//! and direct `BytesMut` Job wire serialization.

pub mod job_encode;
pub mod js_safe;
pub mod msgpack_to_json;
pub mod validate;

pub use job_encode::{
    dlq_entry_to_json_value, encode_dlq_entry_into, encode_job_into, encode_job_record_into,
    encode_job_record_with_batch_hints_into, encode_job_record_with_hints_into, job_to_json_value,
    parse_job_input_from_map, parse_keep_jobs_policy,
};
pub use js_safe::{
    decode_wire_value, encode_frame, encode_js_safe_value, encode_js_safe_value_into,
    encode_json_js_safe_into, json_to_msgpack_bytes, json_to_rmpv, msgpack_bytes_to_json,
    rmpv_to_json, write_js_safe_i64, write_js_safe_u64,
};
pub use msgpack_to_json::msgpack_slice_to_json_bytes;
pub use validate::{
    FastFrame, FastPushExtracted, extract_fast_push_data_slice, scan_msgpack_value,
    try_scan_fast_frame, validate_msgpack_frame,
};
