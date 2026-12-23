use crate::ids::{CommandSeq, DlqEntryId, OutboxId, TaskToken, WorkflowId};
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Error)]
#[error("non-determinism at command seq {seq}: expected {expected}, got {actual}")]
pub struct NonDeterminismError {
    pub seq: CommandSeq,
    pub expected: String,
    pub actual: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Error)]
#[error("{error_type}: {message}")]
pub struct ActivityError {
    pub error_type: String,
    pub message: String,
    pub retryable: bool,
}

impl ActivityError {
    pub fn retryable(error_type: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            error_type: error_type.into(),
            message: message.into(),
            retryable: true,
        }
    }

    pub fn non_retryable(error_type: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            error_type: error_type.into(),
            message: message.into(),
            retryable: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Error)]
#[error("{error_type}: {message}")]
pub struct WorkflowError {
    pub error_type: String,
    pub message: String,
}

impl WorkflowError {
    pub fn new(error_type: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            error_type: error_type.into(),
            message: message.into(),
        }
    }
}

impl From<serde_json::Error> for WorkflowError {
    fn from(value: serde_json::Error) -> Self {
        Self::new("SerializationError", value.to_string())
    }
}

impl From<NonDeterminismError> for WorkflowError {
    fn from(value: NonDeterminismError) -> Self {
        Self::new("NonDeterminismError", value.to_string())
    }
}

#[derive(Debug, Error)]
pub enum ChronicleError {
    #[error("workflow already exists: {0}")]
    WorkflowAlreadyExists(WorkflowId),

    #[error("workflow not found: {0}")]
    WorkflowNotFound(WorkflowId),

    #[error("workflow {0} is not running")]
    WorkflowNotRunning(WorkflowId),

    #[error("task not found or expired: {0}")]
    TaskNotFound(TaskToken),

    #[error("task lease owned by another worker")]
    LeaseOwnershipMismatch,

    #[error("outbox message not found: {0}")]
    OutboxNotFound(OutboxId),

    #[error("outbox message is not dead-lettered: {0}")]
    OutboxNotDeadLettered(OutboxId),

    #[error("DLQ entry not found: {0}")]
    DlqEntryNotFound(DlqEntryId),

    #[error("DLQ entry was already redriven: {0}")]
    DlqEntryAlreadyRedriven(DlqEntryId),

    #[error("non-determinism detected: {0}")]
    NonDeterminism(#[from] NonDeterminismError),

    #[error("storage error: {0}")]
    Storage(String),

    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("timeout: {0}")]
    Timeout(String),

    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    #[error("internal error: {0}")]
    Internal(String),
}
