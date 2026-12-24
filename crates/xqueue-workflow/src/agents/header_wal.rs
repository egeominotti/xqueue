//! Fail-closed OS-level SQLite header/WAL validation and schema bootstrap for `AgentJournal`.

use super::types::{
    AGENT_JOURNAL_APPLICATION_ID, AGENT_JOURNAL_VERSION, AgentJournalError, AgentResult,
};
use rusqlite::Connection;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom};
#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

fn open_read_nofollow(path: &Path) -> std::io::Result<File> {
    #[cfg(unix)]
    {
        OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(path)
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::{MetadataExt, OpenOptionsExt};
        const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)?;
        if file.metadata()?.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "Refusing to follow reparse point for agent journal",
            ));
        }
        Ok(file)
    }
    #[cfg(not(any(unix, windows)))]
    {
        if std::fs::symlink_metadata(path)?.file_type().is_symlink() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "Refusing to follow symlink for agent journal",
            ));
        }
        OpenOptions::new().read(true).open(path)
    }
}

fn create_new_private(path: &Path) -> std::io::Result<File> {
    let mut opts = OpenOptions::new();
    opts.create_new(true).write(true);
    #[cfg(unix)]
    opts.mode(0o600);
    opts.open(path)
}

const AGENT_JOURNAL_SCHEMA: &str = "
CREATE TABLE sessions (
    execution_id TEXT NOT NULL,
    step_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    PRIMARY KEY (execution_id, step_id)
);
CREATE TABLE events (
    cursor INTEGER PRIMARY KEY AUTOINCREMENT,
    execution_id TEXT NOT NULL,
    step_id TEXT NOT NULL,
    payload TEXT NOT NULL
);
CREATE INDEX events_run_cursor ON events(execution_id, cursor);
CREATE TABLE retention (
    execution_id TEXT PRIMARY KEY,
    dropped_through INTEGER NOT NULL
);
CREATE TABLE effects (
    execution_id TEXT NOT NULL,
    step_id TEXT NOT NULL,
    call_id TEXT NOT NULL,
    token TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('pending', 'completed')),
    result TEXT,
    PRIMARY KEY (execution_id, step_id, call_id)
);
";

/// Fail-closed raw OS-level validation of SQLite main header + committed page-1 WAL frames
/// BEFORE SQLite is allowed to open or recover the file (matches `journal-database.ts`).
pub(super) fn validate_header_and_wal(path: &Path) -> AgentResult<()> {
    let mut f = open_read_nofollow(path)
        .map_err(|e| AgentJournalError::InvalidFile(format!("Cannot open journal file: {e}")))?;

    let mut header = [0u8; 100];
    let n = f
        .read(&mut header)
        .map_err(|e| AgentJournalError::InvalidFile(e.to_string()))?;
    if n != 100 || &header[0..16] != b"SQLite format 3\0" {
        return Err(AgentJournalError::InvalidFile(
            "Existing file is not an agent journal".into(),
        ));
    }
    let app_id = u32::from_be_bytes([header[68], header[69], header[70], header[71]]);
    if app_id != AGENT_JOURNAL_APPLICATION_ID {
        return Err(AgentJournalError::InvalidFile(
            "Existing file is not an agent journal".into(),
        ));
    }
    let ver = u32::from_be_bytes([header[60], header[61], header[62], header[63]]);
    if ver != AGENT_JOURNAL_VERSION {
        return Err(AgentJournalError::InvalidFile(
            "Unsupported agent journal version".into(),
        ));
    }

    // Validate WAL committed page-1 frames if `{path}-wal` exists
    let mut wal_os = path.as_os_str().to_os_string();
    wal_os.push("-wal");
    let wal_path = PathBuf::from(wal_os);
    let wal_file = match open_read_nofollow(&wal_path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(AgentJournalError::InvalidFile(e.to_string())),
    };
    validate_wal_file(wal_file)
}

fn validate_wal_file(mut wal: File) -> AgentResult<()> {
    let file_len = wal
        .metadata()
        .map_err(|e| AgentJournalError::InvalidFile(e.to_string()))?
        .len();
    if file_len < 32 {
        return Ok(());
    }
    let mut hdr = [0u8; 32];
    if wal.read(&mut hdr).unwrap_or(0) < 32 {
        return Ok(());
    }
    let magic = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]);
    if magic != 0x377f_0682 && magic != 0x377f_0683 {
        return Err(AgentJournalError::InvalidFile(
            "Invalid agent journal WAL".into(),
        ));
    }
    let page_size = u32::from_be_bytes([hdr[8], hdr[9], hdr[10], hdr[11]]) as u64;
    if !(512..=65_536).contains(&page_size) || (page_size & (page_size - 1)) != 0 {
        return Err(AgentJournalError::InvalidFile(
            "Invalid agent journal WAL page size".into(),
        ));
    }
    let salt = &hdr[16..24];
    let mut offset = 32u64;
    let mut frame_hdr = [0u8; 24];
    let mut page_hdr = [0u8; 100];
    let mut pending: Option<(u32, u32)> = None;
    let mut committed: Option<(u32, u32)> = None;

    while offset + 24 + page_size <= file_len {
        wal.seek(SeekFrom::Start(offset))
            .map_err(|e| AgentJournalError::InvalidFile(e.to_string()))?;
        wal.read_exact(&mut frame_hdr)
            .map_err(|e| AgentJournalError::InvalidFile(e.to_string()))?;
        if &frame_hdr[8..16] != salt {
            break;
        }
        let page_no = u32::from_be_bytes([frame_hdr[0], frame_hdr[1], frame_hdr[2], frame_hdr[3]]);
        let db_size_after =
            u32::from_be_bytes([frame_hdr[4], frame_hdr[5], frame_hdr[6], frame_hdr[7]]);
        if page_no == 1 {
            wal.read_exact(&mut page_hdr)
                .map_err(|e| AgentJournalError::InvalidFile(e.to_string()))?;
            let owner =
                u32::from_be_bytes([page_hdr[68], page_hdr[69], page_hdr[70], page_hdr[71]]);
            let version =
                u32::from_be_bytes([page_hdr[60], page_hdr[61], page_hdr[62], page_hdr[63]]);
            pending = Some((owner, version));
        }
        if db_size_after != 0
            && let Some(p) = pending.take() {
                committed = Some(p);
            }
        offset += 24 + page_size;
    }

    if let Some((owner, version)) = committed {
        if owner != AGENT_JOURNAL_APPLICATION_ID {
            return Err(AgentJournalError::InvalidFile(
                "Existing WAL is not an agent journal".into(),
            ));
        }
        if version != AGENT_JOURNAL_VERSION {
            return Err(AgentJournalError::InvalidFile(
                "Unsupported agent journal version in WAL".into(),
            ));
        }
    }
    Ok(())
}

/// Create (if absent), fail-closed validate header/WAL, verify schema, and open SQLite connection.
pub(super) fn open_journal_connection(path: &Path) -> AgentResult<Connection> {
    let created = match create_new_private(path) {
        Ok(_) => true,
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => false,
        Err(e) => return Err(AgentJournalError::Storage(e.to_string())),
    };

    if created {
        let init_res = (|| -> AgentResult<()> {
            let conn = Connection::open(path)
                .map_err(|e| AgentJournalError::Storage(e.to_string()))?;
            conn.execute_batch(&format!(
                "BEGIN IMMEDIATE;
                 PRAGMA application_id = {AGENT_JOURNAL_APPLICATION_ID};
                 PRAGMA user_version = {AGENT_JOURNAL_VERSION};
                 {AGENT_JOURNAL_SCHEMA}
                 COMMIT;"
            ))
            .map_err(|e| AgentJournalError::Storage(e.to_string()))?;
            Ok(())
        })();
        if let Err(e) = init_res {
            let _ = std::fs::remove_file(path);
            return Err(e);
        }
    }

    validate_header_and_wal(path)?;

    let conn =
        Connection::open(path).map_err(|e| AgentJournalError::Storage(e.to_string()))?;
    let app_id: u32 = conn
        .query_row("PRAGMA application_id", [], |r| r.get(0))
        .map_err(|e| AgentJournalError::Storage(e.to_string()))?;
    let ver: u32 = conn
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .map_err(|e| AgentJournalError::Storage(e.to_string()))?;
    if app_id != AGENT_JOURNAL_APPLICATION_ID || ver != AGENT_JOURNAL_VERSION {
        return Err(AgentJournalError::InvalidFile(
            "Unsupported agent journal version or ownership".into(),
        ));
    }

    for check in [
        "SELECT execution_id, step_id, session_id FROM sessions LIMIT 0",
        "SELECT cursor, execution_id, step_id, payload FROM events LIMIT 0",
        "SELECT execution_id, dropped_through FROM retention LIMIT 0",
        "SELECT execution_id, step_id, call_id, token, status, result FROM effects LIMIT 0",
    ] {
        conn.execute_batch(check)
            .map_err(|e| AgentJournalError::InvalidFile(format!("Schema check failed: {e}")))?;
    }

    conn.execute_batch(
        "PRAGMA busy_timeout=5000;
         PRAGMA journal_mode=WAL;
         PRAGMA synchronous=FULL;
         PRAGMA cache_size=-16000;
         PRAGMA temp_store=MEMORY;
         PRAGMA mmap_size=67108864;",
    )
    .map_err(|e| AgentJournalError::Storage(e.to_string()))?;

    Ok(conn)
}
