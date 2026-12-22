//! PostgreSQL 17–19 Schema v31 DDL (`POSTGRES_SCHEMA_VERSION = 31`), sequences,
//! commit-ordered event triggers, 1-RTT linearizable PL/pgSQL log helpers,
//! and expand-and-contract compatibility gate.

pub mod functions;
pub mod tables_aux;
pub mod tables_core;

use xqueue_core::error::{XQueueError, XResult};

pub const POSTGRES_SCHEMA_VERSION: i32 = 31;
pub const POSTGRES_MIN_COMPATIBLE_SCHEMA_VERSION: i32 = 31;

/// Ordered PostgreSQL 17-19 schema v31 DDL segments matching bunqueue's `schema.ts` + `relaySchema.ts`.
pub const POSTGRES_SCHEMA_V31_PARTS: &[&str] = &[
    tables_core::TABLES_CORE_DDL,
    tables_aux::TABLES_AUX_DDL,
    functions::FUNCTIONS_DDL,
];

/// Full concatenated PostgreSQL schema v31 DDL string.
pub fn postgres_schema_v31_ddl() -> String {
    POSTGRES_SCHEMA_V31_PARTS.concat()
}

/// Apply all schema v31 DDL segments sequentially within the active transaction.
pub async fn apply_schema(tx: &tokio_postgres::Transaction<'_>) -> XResult<()> {
    for part in POSTGRES_SCHEMA_V31_PARTS {
        tx.batch_execute(part)
            .await
            .map_err(|e| XQueueError::Storage(format!("PG schema v31 DDL failed: {e}")))?;
    }
    Ok(())
}
