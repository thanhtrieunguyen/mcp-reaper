use std::time::Duration;

use thiserror::Error;

use crate::fsm::ProcessState;

/// Structured error taxonomy for `mcp-reaper-core`.
#[derive(Debug, Error)]
pub enum ReaperError {
    /// Invalid configuration supplied by the caller.
    #[error("invalid configuration: {0}")]
    InvalidConfig(String),

    /// Attempted an illegal process lifecycle state transition.
    #[error("invalid state transition from {from:?} to {to:?}")]
    InvalidStateTransition {
        /// Current state at the time of the attempted transition.
        from: ProcessState,
        /// Requested target state.
        to: ProcessState,
    },

    /// Spawning the OS process or attaching it to its containment boundary failed.
    #[error("failed to spawn process `{command}`: {source}")]
    SpawnFailed {
        /// Command that failed to spawn.
        command: String,
        /// Underlying I/O or OS error.
        #[source]
        source: std::io::Error,
    },

    /// Assigning the spawned process to an OS containment boundary failed.
    #[error("failed to attach process {pid} to OS containment boundary: {reason}")]
    ContainmentFailed {
        /// Process identifier if known.
        pid: u32,
        /// Human-readable OS failure reason.
        reason: String,
    },

    /// A `stdout` frame exceeded `ServerSpec::max_frame_bytes`.
    #[error("stdout frame exceeded maximum limit of {limit} bytes")]
    FrameTooLarge {
        /// Configured maximum frame byte limit.
        limit: usize,
    },

    /// A non-JSON-RPC line was received on `stdout` under `StdoutNoisePolicy::Strict`.
    #[error("malformed JSON-RPC frame on stdout: {reason}")]
    MalformedFrame {
        /// Deserialization or validation reason.
        reason: String,
        /// Truncated preview of the offending line.
        preview: String,
    },

    /// The process terminated unexpectedly or closed its stdio stream.
    #[error("process closed unexpectedly (exit_code={exit_code:?})")]
    ProcessExited {
        /// Process exit code if available.
        exit_code: Option<i32>,
    },

    /// Writing to or reading from process stdio failed.
    #[error("stdio I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// A health probe or operation timed out.
    #[error("operation timed out after {0:?}")]
    Timeout(Duration),

    /// Pool acquire waited longer than `PoolConfig::acquire_timeout`.
    #[error("timed out waiting for pool capacity after {0:?}")]
    AcquireTimeout(Duration),

    /// The pool has been shut down and no longer accepts acquire requests.
    #[error("process pool is closed")]
    PoolClosed,

    /// Circuit breaker is currently open due to repeated failures.
    #[error("circuit breaker open; retry after {retry_after:?}")]
    CircuitBreakerOpen {
        /// Remaining cooldown before half-open retry is permitted.
        retry_after: Duration,
    },

    /// Internal synchronization channel or worker closed unexpectedly.
    #[error("internal supervisor channel closed: {0}")]
    InternalChannelClosed(&'static str),
}

/// Convenience result alias for `mcp-reaper-core`.
pub type Result<T> = std::result::Result<T, ReaperError>;
