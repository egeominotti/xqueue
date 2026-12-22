//! Iterative (non-recursive) MessagePack security validator & zero-copy raw-slice scanner.
//!
//! Defeats deeply nested payloads (>128), container expansion bombs, invalid opcodes (0xc1),
//! banned extension types (0x62/0x69/0x70/0x72), invalid UTF-8, and trailing garbage.

mod fast_push;
mod scanner;

pub use fast_push::{FastPushExtracted, extract_fast_push_data_slice};
pub use scanner::{scan_msgpack_value, validate_msgpack_frame};
