use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Default maximum size of a single JSON-RPC NDJSON frame (16 MiB).
pub const DEFAULT_MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;

/// Default maximum capacity of the per-process stderr ring buffer (64 KiB).
pub const DEFAULT_STDERR_BUFFER_BYTES: usize = 64 * 1024;

/// Policy governing how non-JSON-RPC lines printed to `stdout` are handled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub enum StdoutNoisePolicy {
    /// Fail the connection immediately with `ReaperError::MalformedFrame`.
    Strict,
    /// Log a truncated preview via `tracing` and drop the non-JSON line.
    #[default]
    LogAndDrop,
}

/// Complete specification of an MCP stdio server process.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerSpec {
    /// Executable path or name on `PATH` (e.g. `"npx"`, `"uvx"`, `"/usr/bin/node"`).
    pub command: String,
    /// Positional arguments passed to the command.
    #[serde(default)]
    pub args: Vec<String>,
    /// Additional environment variables (sorted deterministically for pool keying).
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// Whether to inherit the parent process's environment before applying `env`.
    #[serde(default = "default_true")]
    pub inherit_env: bool,
    /// Optional working directory for the child process.
    #[serde(default)]
    pub cwd: Option<PathBuf>,
    /// Hard upper bound on a single NDJSON `stdout` frame in bytes.
    #[serde(default = "default_max_frame_bytes")]
    pub max_frame_bytes: usize,
    /// Hard upper bound on retained `stderr` tail bytes in the ring buffer.
    #[serde(default = "default_stderr_buffer_bytes")]
    pub stderr_buffer_bytes: usize,
    /// Handling policy for non-JSON-RPC noise written to `stdout`.
    #[serde(default)]
    pub noise_policy: StdoutNoisePolicy,
}

const fn default_true() -> bool {
    true
}

const fn default_max_frame_bytes() -> usize {
    DEFAULT_MAX_FRAME_BYTES
}

const fn default_stderr_buffer_bytes() -> usize {
    DEFAULT_STDERR_BUFFER_BYTES
}

impl ServerSpec {
    /// Constructs a new `ServerSpec` with sensible production defaults.
    #[must_use]
    pub fn new(command: impl Into<String>) -> Self {
        Self {
            command: command.into(),
            args: Vec::new(),
            env: BTreeMap::new(),
            inherit_env: true,
            cwd: None,
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            stderr_buffer_bytes: DEFAULT_STDERR_BUFFER_BYTES,
            noise_policy: StdoutNoisePolicy::LogAndDrop,
        }
    }

    /// Appends arguments to the command specification.
    #[must_use]
    pub fn with_args<I, S>(mut self, args: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.args = args.into_iter().map(Into::into).collect();
        self
    }

    /// Inserts an environment variable override.
    #[must_use]
    pub fn with_env(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.env.insert(key.into(), value.into());
        self
    }

    /// Sets the working directory.
    #[must_use]
    pub fn with_cwd(mut self, cwd: impl Into<PathBuf>) -> Self {
        self.cwd = Some(cwd.into());
        self
    }

    /// Sets the maximum frame size in bytes.
    #[must_use]
    pub fn with_max_frame_bytes(mut self, max_frame_bytes: usize) -> Self {
        self.max_frame_bytes = max_frame_bytes;
        self
    }

    /// Sets the stderr ring buffer size in bytes.
    #[must_use]
    pub fn with_stderr_buffer_bytes(mut self, stderr_buffer_bytes: usize) -> Self {
        self.stderr_buffer_bytes = stderr_buffer_bytes;
        self
    }

    /// Sets the stdout noise policy.
    #[must_use]
    pub fn with_noise_policy(mut self, noise_policy: StdoutNoisePolicy) -> Self {
        self.noise_policy = noise_policy;
        self
    }

    /// Computes a deterministic SHA-256 key for all process and framing settings.
    #[must_use]
    pub fn canonical_hash(&self) -> [u8; 32] {
        let mut hasher = Sha256::new();
        let write_str = |h: &mut Sha256, s: &str| {
            h.update((s.len() as u64).to_le_bytes());
            h.update(s.as_bytes());
        };

        write_str(&mut hasher, &self.command);

        hasher.update((self.args.len() as u64).to_le_bytes());
        for arg in &self.args {
            write_str(&mut hasher, arg);
        }

        hasher.update([u8::from(self.inherit_env)]);

        hasher.update((self.env.len() as u64).to_le_bytes());
        for (k, v) in &self.env {
            write_str(&mut hasher, k);
            write_str(&mut hasher, v);
        }

        match &self.cwd {
            Some(path) => {
                hasher.update([1u8]);
                let lossy = path.to_string_lossy();
                write_str(&mut hasher, &lossy);
            }
            None => {
                hasher.update([0u8]);
            }
        }

        hasher.update((self.max_frame_bytes as u64).to_le_bytes());
        hasher.update((self.stderr_buffer_bytes as u64).to_le_bytes());
        hasher.update([match self.noise_policy {
            StdoutNoisePolicy::Strict => 0,
            StdoutNoisePolicy::LogAndDrop => 1,
        }]);

        let digest = hasher.finalize();
        let mut out = [0u8; 32];
        out.copy_from_slice(&digest);
        out
    }
}

/// Escalating shutdown timing policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShutdownPolicy {
    /// Time to wait for the child to exit cleanly after closing `stdin`.
    pub eof_grace: Duration,
    /// Time to wait after sending `SIGTERM` (Unix) before escalating to `SIGKILL`.
    pub term_grace: Duration,
}

impl Default for ShutdownPolicy {
    fn default() -> Self {
        Self {
            eof_grace: Duration::from_millis(1000),
            term_grace: Duration::from_millis(3000),
        }
    }
}

/// Truncated exponential backoff with full jitter and circuit breaker thresholds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackoffPolicy {
    /// Initial backoff delay on first failure.
    pub base_delay: Duration,
    /// Upper bound on backoff delay.
    pub max_delay: Duration,
    /// Number of failures within `failure_window` that trips the circuit breaker.
    pub max_failures: u32,
    /// Rolling window for counting recent failures.
    pub failure_window: Duration,
    /// Cooldown period during which the circuit breaker stays open.
    pub circuit_cooldown: Duration,
}

impl Default for BackoffPolicy {
    fn default() -> Self {
        Self {
            base_delay: Duration::from_millis(100),
            max_delay: Duration::from_secs(10),
            max_failures: 5,
            failure_window: Duration::from_secs(60),
            circuit_cooldown: Duration::from_secs(30),
        }
    }
}

impl BackoffPolicy {
    /// Computes the upper bound for truncated exponential backoff on `attempt` (1-indexed).
    #[must_use]
    pub fn ceiling_for_attempt(&self, attempt: u32) -> Duration {
        let exp = attempt.saturating_sub(1).min(20);
        let mult = 1u32.checked_shl(exp).unwrap_or(u32::MAX);
        let raw = self.base_delay.saturating_mul(mult);
        raw.min(self.max_delay)
    }

    /// Computes a full-jitter backoff delay in `[0, ceiling_for_attempt(attempt)]`.
    #[must_use]
    pub fn jittered_delay(&self, attempt: u32) -> Duration {
        let cap_ms = self.ceiling_for_attempt(attempt).as_millis() as u64;
        if cap_ms == 0 {
            return Duration::ZERO;
        }
        let jitter_ms = rand::random::<u64>() % (cap_ms.saturating_add(1));
        Duration::from_millis(jitter_ms)
    }
}

/// Configuration for `ProcessPool`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolConfig {
    /// Maximum concurrent instances per distinct `ServerSpec`.
    pub max_instances_per_key: usize,
    /// Global maximum concurrent instances across all keys.
    pub max_total_instances: usize,
    /// Maximum time to wait for a semaphore permit during `acquire()`.
    pub acquire_timeout: Duration,
    /// Maximum time allowed for an idle-process health probe on checkout.
    pub probe_timeout: Duration,
    /// Time an idle process may remain unused before background eviction.
    pub idle_ttl: Duration,
    /// Shutdown escalation policy applied to all pooled processes.
    pub shutdown_policy: ShutdownPolicy,
    /// Restart backoff and circuit breaker policy per pool key.
    pub backoff_policy: BackoffPolicy,
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            max_instances_per_key: 4,
            max_total_instances: 32,
            acquire_timeout: Duration::from_secs(10),
            probe_timeout: Duration::from_millis(250),
            idle_ttl: Duration::from_secs(60),
            shutdown_policy: ShutdownPolicy::default(),
            backoff_policy: BackoffPolicy::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_hash_is_deterministic_and_env_order_independent() {
        let a = ServerSpec::new("node")
            .with_args(["server.js", "--stdio"])
            .with_env("B", "2")
            .with_env("A", "1");
        let b = ServerSpec::new("node")
            .with_args(["server.js", "--stdio"])
            .with_env("A", "1")
            .with_env("B", "2");
        assert_eq!(a.canonical_hash(), b.canonical_hash());

        let c = ServerSpec::new("node")
            .with_args(["server.js", "--http"])
            .with_env("A", "1")
            .with_env("B", "2");
        assert_ne!(a.canonical_hash(), c.canonical_hash());
    }

    #[test]
    fn backoff_ceiling_truncates_at_max_delay() {
        let policy = BackoffPolicy {
            base_delay: Duration::from_millis(100),
            max_delay: Duration::from_millis(500),
            ..BackoffPolicy::default()
        };
        assert_eq!(policy.ceiling_for_attempt(1), Duration::from_millis(100));
        assert_eq!(policy.ceiling_for_attempt(2), Duration::from_millis(200));
        assert_eq!(policy.ceiling_for_attempt(3), Duration::from_millis(400));
        assert_eq!(policy.ceiling_for_attempt(4), Duration::from_millis(500));
        assert_eq!(policy.ceiling_for_attempt(25), Duration::from_millis(500));
    }
}
