//! Domain, protocol, Relay, and configuration errors matching bunqueue semantics.

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// BullMQ v6 numeric error codes matching `src/domain/types/errors.ts`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(i32)]
pub enum ErrorCode {
    JobNotExist = -1,
    JobLockNotExist = -2,
    JobNotInState = -3,
    JobPendingChildren = -4,
    ParentJobNotExist = -5,
    JobLockMismatch = -6,
    ParentJobCannotBeReplaced = -7,
    JobBelongsToJobScheduler = -8,
    JobHasFailedChildren = -9,
    SchedulerJobIdCollision = -10,
    SchedulerJobSlotsBusy = -11,
}

/// Relay numeric wire error codes matching `src/domain/types/relay.ts`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(i32)]
pub enum RelayErrorCode {
    InvalidTopic = -1,
    InvalidPattern = -2,
    NodeNotRegistered = -3,
    DataTooLarge = -4,
    InvalidId = -5,
    IncompatibleLayout = -6,
}

impl RelayErrorCode {
    pub fn label(self) -> &'static str {
        match self {
            Self::InvalidTopic => "Invalid relay topic",
            Self::InvalidPattern => "Invalid relay pattern",
            Self::NodeNotRegistered => "Relay node not registered",
            Self::DataTooLarge => "Relay message data too large",
            Self::InvalidId => "Invalid relay identifier",
            Self::IncompatibleLayout => "Incompatible relay storage layout",
        }
    }

    pub fn from_i32(v: i32) -> Option<Self> {
        match v {
            -1 => Some(Self::InvalidTopic),
            -2 => Some(Self::InvalidPattern),
            -3 => Some(Self::NodeNotRegistered),
            -4 => Some(Self::DataTooLarge),
            -5 => Some(Self::InvalidId),
            -6 => Some(Self::IncompatibleLayout),
            _ => None,
        }
    }
}

/// Relay domain error formatted identically to bunqueue's `RelayError`.
#[derive(Debug, Clone, Error)]
#[error("{} ({}): {detail}", code.label(), *code as i32)]
pub struct RelayError {
    pub code: RelayErrorCode,
    pub detail: String,
}

impl RelayError {
    pub fn new(code: RelayErrorCode, detail: impl Into<String>) -> Self {
        Self {
            code,
            detail: detail.into(),
        }
    }
}

/// Configuration startup validation error aggregating all detected problems.
#[derive(Debug, Clone, Error)]
#[error("Configuration error:\n{}", problems.join("\n"))]
pub struct ConfigError {
    pub problems: Vec<String>,
}

impl ConfigError {
    pub fn single(msg: impl Into<String>) -> Self {
        Self {
            problems: vec![msg.into()],
        }
    }

    pub fn new(problems: Vec<String>) -> Self {
        Self { problems }
    }
}

/// Unified domain/engine/protocol error type.
#[derive(Debug, Error)]
pub enum XQueueError {
    #[error("{0}")]
    Validation(String),

    #[error("{message}")]
    Domain {
        message: String,
        code: Option<ErrorCode>,
    },

    #[error("{0}")]
    NotFound(String),

    #[error("{0}")]
    GroupMaxSizeExceeded(String),

    #[error("{0}")]
    LockMismatch(String),

    #[error("{0}")]
    Auth(String),

    #[error("Frame too large: {requested} bytes exceeds maximum {max}")]
    FrameTooLarge { requested: usize, max: usize },

    #[error("Invalid command format")]
    InvalidFrame(String),

    #[error(transparent)]
    Relay(#[from] RelayError),

    #[error("Storage error: {0}")]
    Storage(String),

    #[error("Storage unavailable")]
    StorageUnavailable,

    #[error("Internal server error")]
    Internal(String),
}

impl XQueueError {
    pub fn domain(message: impl Into<String>, code: Option<ErrorCode>) -> Self {
        Self::Domain {
            message: message.into(),
            code,
        }
    }

    pub fn validation(msg: impl Into<String>) -> Self {
        Self::Validation(msg.into())
    }

    pub fn not_found(msg: impl Into<String>) -> Self {
        Self::NotFound(msg.into())
    }

    pub fn lock_mismatch(msg: impl Into<String>) -> Self {
        Self::LockMismatch(msg.into())
    }

    pub fn relay_code(&self) -> Option<RelayErrorCode> {
        match self {
            Self::Relay(r) => Some(r.code),
            _ => None,
        }
    }

    /// Sanitized wire error string (never leaks SQLSTATE, host/port, or driver internals).
    pub fn wire_message(&self) -> String {
        match self {
            Self::Storage(_) | Self::Internal(_) => "Internal server error".to_string(),
            other => other.to_string(),
        }
    }
}

pub type XResult<T> = Result<T, XQueueError>;
