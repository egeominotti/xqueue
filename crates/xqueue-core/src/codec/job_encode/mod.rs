//! Direct `BytesMut` wire encoder for `Job` and `DlqEntry` (zero intermediate Map AST,
//! verbatim raw MessagePack splice for `data`, exact 47+11 xqueue wire keys)
//! plus canonical `JobInput` parser handling `PUSH` (`jobId`) & `PUSHB` (`customId`) & legacy envelope.

mod encode_job;
mod encode_record;
mod parse_extras;
mod parse_input;
mod parse_policy;
mod plain_blocks;
mod writers;

pub use encode_job::encode_job_into;
pub use encode_record::{
    encode_job_record_into, encode_job_record_with_batch_hints_into,
    encode_job_record_with_hints_into,
};
pub use parse_input::parse_job_input_from_map;
pub use parse_policy::{as_f64_strict, as_i64_strict, parse_keep_jobs_policy};
pub use writers::{dlq_entry_to_json_value, encode_dlq_entry_into, job_to_json_value};
