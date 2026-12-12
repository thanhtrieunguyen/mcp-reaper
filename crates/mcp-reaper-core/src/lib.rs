//! `mcp-reaper-core` — Zero-leak, cross-platform Stdio MCP process supervisor,
//! orphan reaper, and connection pool.

#![deny(clippy::unwrap_used, clippy::expect_used)]

pub mod config;
pub mod error;
pub mod framing;
pub mod fsm;
pub mod mcp_config;
pub mod os;
pub mod pool;
pub mod supervisor;

pub use config::{
    BackoffPolicy, DEFAULT_MAX_FRAME_BYTES, DEFAULT_STDERR_BUFFER_BYTES, PoolConfig, ServerSpec,
    ShutdownPolicy, StdoutNoisePolicy,
};
pub use error::{ReaperError, Result};
pub use framing::{StderrRingBuffer, validate_json_rpc_frame};
pub use fsm::{ProcessState, StateMachine};
pub use mcp_config::{
    McpJsonServerEntry, McpServersFile, load_mcp_servers_file, parse_mcp_servers_json,
};
pub use os::{
    ChildStdio, ExitReport, ExitStatusInfo, OsProcessBackend, OsProcessHandle, SpawnedProcess,
    default_backend, pid_exists, teardown_tree,
};
pub use pool::{
    PoolMetricsSnapshot, PrewarmReport, ProcessLease, ProcessPool, SharedProcessLease,
    ShutdownSummary,
};
pub use supervisor::{CircuitBreaker, ManagedProcess};
