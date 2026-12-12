//! Process supervisor (`ManagedProcess`), idempotent shutdown, `Drop` emergency
//! kill safety net, and rolling-window circuit breaker.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::sync::{Mutex as AsyncMutex, OnceCell, mpsc, watch};
use tokio::task::JoinHandle;

use crate::config::{BackoffPolicy, ServerSpec, ShutdownPolicy};
use crate::error::{ReaperError, Result};
use crate::framing::{StderrRingBuffer, run_stderr_pump, run_stdout_pump};
use crate::fsm::{ProcessState, StateMachine};
use crate::os::{ExitReport, OsProcessBackend, OsProcessHandle, default_backend, teardown_tree};

/// Supervised MCP child process with bounded stdio pumps, atomic lifecycle FSM,
/// idempotent escalating shutdown, and emergency `Drop` tree-kill.
pub struct ManagedProcess {
    handle: Box<dyn OsProcessHandle>,
    policy: ShutdownPolicy,
    fsm: StateMachine,
    stdin: AsyncMutex<Option<Box<dyn AsyncWrite + Send + Unpin>>>,
    outbound_rx: AsyncMutex<mpsc::Receiver<Result<serde_json::Value>>>,
    stderr_ring: Arc<Mutex<StderrRingBuffer>>,
    dropped_noise_lines: Arc<AtomicU64>,
    stdout_task: Mutex<Option<JoinHandle<()>>>,
    stderr_task: Mutex<Option<JoinHandle<()>>>,
    shutdown_started: watch::Sender<bool>,
    shutdown_result: OnceCell<ExitReport>,
}

impl ManagedProcess {
    /// Spawns a supervised MCP process using the default OS containment backend.
    pub async fn spawn(spec: &ServerSpec, policy: ShutdownPolicy) -> Result<Self> {
        let backend = default_backend();
        Self::spawn_with_backend(spec, policy, backend.as_ref()).await
    }

    /// Spawns a supervised MCP process using an explicit `OsProcessBackend`.
    pub async fn spawn_with_backend(
        spec: &ServerSpec,
        policy: ShutdownPolicy,
        backend: &dyn OsProcessBackend,
    ) -> Result<Self> {
        if spec.command.trim().is_empty() {
            return Err(ReaperError::InvalidConfig(
                "ServerSpec::command must not be empty".to_string(),
            ));
        }
        if spec.max_frame_bytes == 0 {
            return Err(ReaperError::InvalidConfig(
                "ServerSpec::max_frame_bytes must be > 0".to_string(),
            ));
        }

        let fsm = StateMachine::new(ProcessState::Idle);
        fsm.transition(ProcessState::Spawning)?;

        let spawned = match backend.spawn_contained(spec, policy).await {
            Ok(s) => s,
            Err(err) => {
                let _ = fsm.transition(ProcessState::Dead);
                return Err(err);
            }
        };

        let (outbound_tx, outbound_rx) = mpsc::channel(256);
        let stderr_ring = Arc::new(Mutex::new(StderrRingBuffer::new(spec.stderr_buffer_bytes)));
        let dropped_noise_lines = Arc::new(AtomicU64::new(0));

        let stdout_task = tokio::spawn(run_stdout_pump(
            spawned.stdio.stdout,
            spec.max_frame_bytes,
            spec.noise_policy,
            outbound_tx,
            Arc::clone(&dropped_noise_lines),
        ));
        let stderr_task = tokio::spawn(run_stderr_pump(
            spawned.stdio.stderr,
            Arc::clone(&stderr_ring),
        ));

        fsm.transition(ProcessState::Ready)?;

        Ok(Self {
            handle: spawned.handle,
            policy,
            fsm,
            stdin: AsyncMutex::new(Some(spawned.stdio.stdin)),
            outbound_rx: AsyncMutex::new(outbound_rx),
            stderr_ring,
            dropped_noise_lines,
            stdout_task: Mutex::new(Some(stdout_task)),
            stderr_task: Mutex::new(Some(stderr_task)),
            shutdown_started: watch::channel(false).0,
            shutdown_result: OnceCell::new(),
        })
    }

    /// Returns the OS process identifier of the supervised process.
    #[must_use]
    pub fn pid(&self) -> u32 {
        self.handle.pid()
    }

    /// Returns the current FSM lifecycle state.
    #[must_use]
    pub fn state(&self) -> ProcessState {
        self.fsm.current()
    }

    /// Returns `true` if the underlying OS process is still alive and the FSM is not terminal.
    #[must_use]
    pub fn is_alive(&self) -> bool {
        !matches!(
            self.fsm.current(),
            ProcessState::Draining | ProcessState::Terminating | ProcessState::Dead
        ) && self.handle.is_alive()
    }

    /// Transitions `Ready -> Busy` for exclusive pool checkout.
    pub(crate) fn mark_busy(&self) -> Result<()> {
        self.fsm
            .compare_and_transition(ProcessState::Ready, ProcessState::Busy)
    }

    /// Transitions `Busy -> Ready` when returned healthy to the pool.
    pub(crate) fn mark_ready(&self) -> Result<()> {
        self.fsm
            .compare_and_transition(ProcessState::Busy, ProcessState::Ready)
    }

    /// Serializes a JSON-RPC message as NDJSON and flushes it to the child's `stdin`.
    pub async fn send_message(&self, message: &serde_json::Value) -> Result<()> {
        let mut encoded =
            serde_json::to_vec(message).map_err(|err| ReaperError::MalformedFrame {
                reason: err.to_string(),
                preview: "<outbound json>".to_string(),
            })?;
        encoded.push(b'\n');
        self.send_raw_bytes(&encoded).await
    }

    /// Writes a pre-serialized NDJSON line (appending `\n` if absent) to the child's `stdin`.
    pub async fn send_raw_line(&self, line: &str) -> Result<()> {
        let mut bytes = line.as_bytes().to_vec();
        if !bytes.ends_with(b"\n") {
            bytes.push(b'\n');
        }
        self.send_raw_bytes(&bytes).await
    }

    async fn send_raw_bytes(&self, bytes: &[u8]) -> Result<()> {
        let mut shutdown = self.shutdown_started.subscribe();
        tokio::select! {
            biased;
            _ = shutdown.wait_for(|started| *started) => {
                let exit_code = self.handle.try_wait().ok().flatten().and_then(|s| s.code);
                Err(ReaperError::ProcessExited { exit_code })
            }
            result = async {
                let mut guard = self.stdin.lock().await;
                let Some(writer) = guard.as_mut() else {
                    let exit_code = self.handle.try_wait().ok().flatten().and_then(|s| s.code);
                    return Err(ReaperError::ProcessExited { exit_code });
                };
                writer.write_all(bytes).await?;
                writer.flush().await?;
                Ok(())
            } => result,
        }
    }

    /// Receives the next validated JSON-RPC 2.0 frame from `stdout`.
    pub async fn recv_message(&self) -> Result<serde_json::Value> {
        let mut guard = self.outbound_rx.lock().await;
        match guard.recv().await {
            Some(Ok(frame)) => Ok(frame),
            Some(Err(err)) => Err(err),
            None => {
                let exit_code = self.handle.try_wait().ok().flatten().and_then(|s| s.code);
                Err(ReaperError::ProcessExited { exit_code })
            }
        }
    }

    /// Returns a copy of the bounded `stderr` tail bytes.
    #[must_use]
    pub fn stderr_tail(&self) -> Vec<u8> {
        self.stderr_ring
            .lock()
            .map(|g| g.snapshot())
            .unwrap_or_default()
    }

    /// Returns the bounded `stderr` tail decoded as lossy UTF-8.
    #[must_use]
    pub fn stderr_tail_string(&self) -> String {
        String::from_utf8_lossy(&self.stderr_tail()).into_owned()
    }

    /// Returns how many non-JSON `stdout` lines were dropped under `LogAndDrop`.
    #[must_use]
    pub fn dropped_noise_count(&self) -> u64 {
        self.dropped_noise_lines.load(Ordering::Relaxed)
    }

    /// Performs idempotent escalating graceful-to-hard tree teardown.
    ///
    /// Concurrent callers share and await the exact same completion result.
    pub async fn shutdown(&self) -> ExitReport {
        *self
            .shutdown_result
            .get_or_init(|| async {
                let _ = self.fsm.transition(ProcessState::Draining);
                self.shutdown_started.send_replace(true);
                let stdin_writer = {
                    let mut guard = self.stdin.lock().await;
                    guard.take()
                };

                let _ = self.fsm.transition(ProcessState::Terminating);
                let report = teardown_tree(self.handle.as_ref(), stdin_writer, self.policy).await;

                if let Ok(mut task) = self.stdout_task.lock() {
                    if let Some(h) = task.take() {
                        h.abort();
                    }
                }
                if let Ok(mut task) = self.stderr_task.lock() {
                    if let Some(h) = task.take() {
                        h.abort();
                    }
                }

                let _ = self.fsm.transition(ProcessState::Dead);
                report
            })
            .await
    }
}

impl Drop for ManagedProcess {
    fn drop(&mut self) {
        if let Ok(mut task) = self.stdout_task.lock() {
            if let Some(h) = task.take() {
                h.abort();
            }
        }
        if let Ok(mut task) = self.stderr_task.lock() {
            if let Some(h) = task.take() {
                h.abort();
            }
        }
        if self.fsm.current() != ProcessState::Dead {
            // Emergency synchronous non-blocking tree kill so no child or grandchild survives.
            let _ = self.handle.force_kill_and_reap();
            let _ = self.fsm.transition(ProcessState::Terminating);
            let _ = self.fsm.transition(ProcessState::Dead);
        }
    }
}

/// Per-key rolling-window circuit breaker with truncated exponential backoff.
#[derive(Debug)]
pub struct CircuitBreaker {
    policy: BackoffPolicy,
    recent_failures: VecDeque<Instant>,
    consecutive_failures: u32,
    open_until: Option<Instant>,
}

impl CircuitBreaker {
    /// Creates a new `CircuitBreaker` configured by `policy`.
    #[must_use]
    pub fn new(policy: BackoffPolicy) -> Self {
        Self {
            policy,
            recent_failures: VecDeque::new(),
            consecutive_failures: 0,
            open_until: None,
        }
    }

    /// Returns `Some(remaining_cooldown)` if the breaker is currently open, or `None` if closed/half-open.
    #[must_use]
    pub fn open_remaining(&self, now: Instant) -> Option<Duration> {
        self.open_until.and_then(|until| {
            if now < until {
                Some(until.saturating_duration_since(now))
            } else {
                None
            }
        })
    }

    /// Resets failure counters after a successful spawn / health check.
    pub fn record_success(&mut self) {
        self.consecutive_failures = 0;
        self.recent_failures.clear();
        self.open_until = None;
    }

    /// Records a failure at `now`, returning `(consecutive_failures, tripped_open, backoff_delay)`.
    pub fn record_failure(&mut self, now: Instant) -> (u32, bool, Duration) {
        while let Some(&front) = self.recent_failures.front() {
            if now.saturating_duration_since(front) > self.policy.failure_window {
                self.recent_failures.pop_front();
            } else {
                break;
            }
        }

        self.recent_failures.push_back(now);
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);

        let tripped = self.recent_failures.len() as u32 >= self.policy.max_failures;
        if tripped {
            self.open_until = Some(now + self.policy.circuit_cooldown);
        }

        let delay = self.policy.jittered_delay(self.consecutive_failures);
        (self.consecutive_failures, tripped, delay)
    }

    /// Returns the number of consecutive failures recorded since the last success.
    #[must_use]
    pub const fn consecutive_failures(&self) -> u32 {
        self.consecutive_failures
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn circuit_breaker_opens_after_max_failures_and_resets_on_success() {
        let policy = BackoffPolicy {
            base_delay: Duration::from_millis(50),
            max_delay: Duration::from_millis(400),
            max_failures: 3,
            failure_window: Duration::from_secs(10),
            circuit_cooldown: Duration::from_secs(5),
        };
        let mut cb = CircuitBreaker::new(policy);
        let t0 = Instant::now();

        assert!(cb.open_remaining(t0).is_none());
        let (n1, tripped1, _) = cb.record_failure(t0);
        assert_eq!(n1, 1);
        assert!(!tripped1);

        let (n2, tripped2, _) = cb.record_failure(t0 + Duration::from_millis(10));
        assert_eq!(n2, 2);
        assert!(!tripped2);

        let (n3, tripped3, _) = cb.record_failure(t0 + Duration::from_millis(20));
        assert_eq!(n3, 3);
        assert!(tripped3);
        assert!(cb.open_remaining(t0 + Duration::from_millis(30)).is_some());
        assert!(cb.open_remaining(t0 + Duration::from_secs(6)).is_none());

        cb.record_success();
        assert_eq!(cb.consecutive_failures(), 0);
        assert!(cb.open_remaining(t0 + Duration::from_millis(30)).is_none());
    }
}
