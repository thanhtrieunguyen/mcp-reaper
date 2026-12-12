//! Cross-platform OS process containment and tree teardown backends.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite};

use crate::config::{ServerSpec, ShutdownPolicy};
use crate::error::Result;

#[cfg(target_os = "linux")]
pub mod linux;
#[cfg(target_os = "macos")]
pub mod macos;
#[cfg(target_os = "windows")]
pub mod windows;

/// Async stdio pipe handles owned by the supervisor I/O pump tasks.
pub struct ChildStdio {
    /// Non-blocking async writer connected to child's `stdin`.
    pub stdin: Box<dyn AsyncWrite + Send + Unpin>,
    /// Non-blocking async reader connected to child's `stdout`.
    pub stdout: Box<dyn AsyncRead + Send + Unpin>,
    /// Non-blocking async reader connected to child's `stderr`.
    pub stderr: Box<dyn AsyncRead + Send + Unpin>,
}

/// Platform-neutral exit status description.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExitStatusInfo {
    /// Process exit code if terminated normally.
    pub code: Option<i32>,
    /// Terminating Unix signal if killed by a signal.
    pub signal: Option<i32>,
}

impl ExitStatusInfo {
    /// Returns `true` if the process exited cleanly with status code `0`.
    #[must_use]
    pub const fn success(self) -> bool {
        matches!(self.code, Some(0)) && self.signal.is_none()
    }
}

/// Outcome of an escalating tree teardown.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExitReport {
    /// Process exited cleanly after `stdin` EOF within `eof_grace`.
    GracefulEof(ExitStatusInfo),
    /// Process exited after soft termination signal (`SIGTERM`) within `term_grace`.
    GracefulTerm(ExitStatusInfo),
    /// Process tree was forcibly terminated (`SIGKILL` / `TerminateJobObject`).
    ForceKilled(ExitStatusInfo),
    /// Process had already exited and been reaped prior to teardown.
    AlreadyExited(ExitStatusInfo),
}

/// Abstract OS handle representing a spawned process inside its containment boundary.
///
/// Implementations MUST enforce emergency synchronous tree kill in `Drop` so that
/// dropping a handle without awaiting `teardown_tree` never leaks child processes
/// or OS descriptors.
pub trait OsProcessHandle: Send + Sync {
    /// Primary OS process identifier.
    fn pid(&self) -> u32;

    /// Non-blocking check whether the primary process has already exited.
    /// Returns `Ok(Some(status))` once reaped, or `Ok(None)` if still alive.
    fn try_wait(&self) -> Result<Option<ExitStatusInfo>>;

    /// Returns `true` if the primary process appears alive in the OS process table.
    fn is_alive(&self) -> bool {
        matches!(self.try_wait(), Ok(None))
    }

    /// Sends a soft termination signal (`SIGTERM` on Unix) to the entire process tree.
    fn signal_term_tree(&self) -> Result<()>;

    /// Sends a hard non-catchable kill (`SIGKILL` / `TerminateJobObject`) to the entire
    /// process tree, sweeps any straggler descendants, and reaps the child synchronously.
    fn force_kill_and_reap(&self) -> ExitStatusInfo;
}

/// Result of spawning a contained OS process.
pub struct SpawnedProcess {
    /// Platform containment handle (with `Drop` emergency kill).
    pub handle: Box<dyn OsProcessHandle>,
    /// Async stdio streams.
    pub stdio: ChildStdio,
}

/// Cross-platform backend interface for race-free process spawning and containment.
pub trait OsProcessBackend: Send + Sync {
    /// Spawns the process specified by `spec` inside an OS-enforced containment boundary.
    fn spawn_contained(
        &self,
        spec: &ServerSpec,
        policy: ShutdownPolicy,
    ) -> Pin<Box<dyn Future<Output = Result<SpawnedProcess>> + Send + '_>>;
}

/// Returns the platform-appropriate default `OsProcessBackend`.
#[must_use]
pub fn default_backend() -> Box<dyn OsProcessBackend> {
    #[cfg(target_os = "linux")]
    {
        Box::new(linux::LinuxBackend::new())
    }
    #[cfg(target_os = "macos")]
    {
        Box::new(macos::MacOsBackend::new())
    }
    #[cfg(target_os = "windows")]
    {
        Box::new(windows::WindowsBackend::new())
    }
}

/// Executes Algorithm 2: Escalating Graceful-to-Hard Tree Teardown.
///
/// The caller should drop the child's `stdin` writer BEFORE calling this function
/// (or pass it in `stdin_to_drop`) so EOF is signaled immediately at Step 1.
pub async fn teardown_tree(
    handle: &dyn OsProcessHandle,
    stdin_to_drop: Option<Box<dyn AsyncWrite + Send + Unpin>>,
    policy: ShutdownPolicy,
) -> ExitReport {
    // Check if already exited before starting escalation.
    if let Ok(Some(status)) = handle.try_wait() {
        drop(stdin_to_drop);
        // Still sweep any backgrounded grandchildren that outlived the wrapper.
        let _ = handle.force_kill_and_reap();
        return ExitReport::AlreadyExited(status);
    }

    // Step 1: Close stdin to signal graceful EOF.
    drop(stdin_to_drop);
    if let Some(status) = wait_exit_with_timeout(handle, policy.eof_grace).await {
        // Sweep any straggler grandchildren still alive in the process group / job.
        let _ = handle.force_kill_and_reap();
        return ExitReport::GracefulEof(status);
    }

    // Step 2: Soft termination signal to entire process group (Unix).
    #[cfg(unix)]
    {
        let _ = handle.signal_term_tree();
        if let Some(status) = wait_exit_with_timeout(handle, policy.term_grace).await {
            let _ = handle.force_kill_and_reap();
            return ExitReport::GracefulTerm(status);
        }
    }

    // Step 3: Hard non-catchable kill + descendant sweep + synchronous reap.
    let status = handle.force_kill_and_reap();
    ExitReport::ForceKilled(status)
}

async fn wait_exit_with_timeout(
    handle: &dyn OsProcessHandle,
    timeout: Duration,
) -> Option<ExitStatusInfo> {
    if timeout.is_zero() {
        return handle.try_wait().ok().flatten();
    }
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Ok(Some(status)) = handle.try_wait() {
            return Some(status);
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return handle.try_wait().ok().flatten();
        }
        let remaining = deadline.saturating_duration_since(now);
        tokio::time::sleep(remaining.min(Duration::from_millis(15))).await;
    }
}

/// Checks whether a given PID currently exists in the OS process table.
/// Useful for diagnostics and chaos verification tests.
#[must_use]
pub fn pid_exists(pid: u32) -> bool {
    #[cfg(unix)]
    {
        let raw_pid = pid as libc::pid_t;
        if raw_pid <= 0 {
            return false;
        }
        // SAFETY: `kill(pid, 0)` probes process existence without delivering a signal.
        let rc = unsafe { libc::kill(raw_pid, 0) };
        if rc == 0 {
            // On Linux, also check if it's a zombie ('Z') in /proc/<pid>/stat.
            #[cfg(target_os = "linux")]
            {
                if is_linux_zombie(pid) {
                    return false;
                }
            }
            true
        } else {
            let err = std::io::Error::last_os_error().raw_os_error();
            // EPERM means the process exists even though we cannot signal it.
            err == Some(libc::EPERM)
        }
    }
    #[cfg(windows)]
    {
        use windows_sys::Win32::Foundation::{CloseHandle, STILL_ACTIVE};
        use windows_sys::Win32::System::Threading::{
            GetExitCodeProcess, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION,
        };
        // SAFETY: `OpenProcess` with `PROCESS_QUERY_LIMITED_INFORMATION` is read-only.
        let handle = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
        if handle.is_null() {
            return false;
        }
        let mut exit_code: u32 = 0;
        // SAFETY: `handle` is valid and `exit_code` points to a stack `u32`.
        let ok = unsafe { GetExitCodeProcess(handle, &mut exit_code) };
        // SAFETY: `handle` was successfully opened above and is closed once.
        unsafe { CloseHandle(handle) };
        ok != 0 && exit_code == STILL_ACTIVE as u32
    }
}

#[cfg(target_os = "linux")]
fn is_linux_zombie(pid: u32) -> bool {
    let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) else {
        return false;
    };
    if let Some(rparen) = stat.rfind(')') {
        let after = stat[rparen + 1..].trim_start();
        return after.starts_with('Z');
    }
    false
}
