//! macOS process containment backend:
//! - Places child in its own process group (`setpgid(0, 0)`).
//! - Creates an anonymous death pipe `(death_r, death_w)` where `death_w` stays in the
//!   parent (`FD_CLOEXEC`) and `death_r` is inherited by `mcp-reaper-watchdog`.
//! - If the parent dies by `SIGKILL`, the kernel closes `death_w`, the watchdog reads EOF
//!   and kills `-pgid` (SIGTERM -> grace -> SIGKILL).
//! - Sweeps escaped descendants via `libproc` (`proc_listallpids` + `proc_pidinfo`).

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::pin::Pin;
use std::process::{Command, Stdio};
use std::sync::Mutex;
use std::thread;

use tokio::net::unix::pipe;

use crate::config::{ServerSpec, ShutdownPolicy};
use crate::error::{ReaperError, Result};
use crate::os::{ChildStdio, ExitStatusInfo, OsProcessBackend, OsProcessHandle, SpawnedProcess};

/// macOS implementation of `OsProcessBackend`.
#[derive(Debug, Default)]
pub struct MacOsBackend;

impl MacOsBackend {
    /// Creates a new `MacOsBackend`.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl OsProcessBackend for MacOsBackend {
    fn spawn_contained(
        &self,
        spec: &ServerSpec,
        policy: ShutdownPolicy,
    ) -> Pin<Box<dyn Future<Output = Result<SpawnedProcess>> + Send + '_>> {
        let spec = spec.clone();
        Box::pin(async move {
            let (stdin_r, stdin_w) = create_pipe_cloexec()?;
            let (stdout_r, stdout_w) = create_pipe_cloexec()?;
            let (stderr_r, stderr_w) = create_pipe_cloexec()?;

            let (death_r, death_w) = create_pipe_cloexec()?;
            let death_r_raw = death_r.as_raw_fd();
            let death_w_raw = death_w.as_raw_fd();

            let pid = {
                let mut cmd = Command::new(&spec.command);
                cmd.args(&spec.args);
                if !spec.inherit_env {
                    cmd.env_clear();
                }
                for (k, v) in &spec.env {
                    cmd.env(k, v);
                }
                if let Some(cwd) = &spec.cwd {
                    cmd.current_dir(cwd);
                }
                cmd.stdin(Stdio::from(stdin_r))
                    .stdout(Stdio::from(stdout_w))
                    .stderr(Stdio::from(stderr_w));

                // SAFETY: `pre_exec` runs in the forked child before `exec` and invokes only
                // async-signal-safe POSIX syscalls (`close`, `setpgid`).
                unsafe {
                    cmd.pre_exec(move || {
                        let _ = libc::close(death_r_raw);
                        let _ = libc::close(death_w_raw);
                        if libc::setpgid(0, 0) != 0 {
                            return Err(io::Error::last_os_error());
                        }
                        Ok(())
                    });
                }

                let child = cmd.spawn().map_err(|source| ReaperError::SpawnFailed {
                    command: spec.command.clone(),
                    source,
                })?;
                let pid = child.id() as libc::pid_t;
                drop(child);
                // Drop `cmd` here so child stdio ends close in parent before spawning watchdog.
                pid
            };
            let pgid = pid;

            let (death_w_opt, watchdog_pid) =
                spawn_macos_watchdog(pgid, policy.term_grace.as_millis() as u64, death_r, death_w);

            set_nonblocking(stdin_w.as_raw_fd())?;
            set_nonblocking(stdout_r.as_raw_fd())?;
            set_nonblocking(stderr_r.as_raw_fd())?;

            let stdin = pipe::Sender::from_owned_fd(stdin_w)?;
            let stdout = pipe::Receiver::from_owned_fd(stdout_r)?;
            let stderr = pipe::Receiver::from_owned_fd(stderr_r)?;

            let handle = MacOsProcessHandle {
                pid,
                pgid,
                state: Mutex::new(MacOsHandleState {
                    reaped: None,
                    death_w: death_w_opt,
                    watchdog_pid,
                    captured_descendants: Vec::new(),
                }),
            };

            Ok(SpawnedProcess {
                handle: Box::new(handle),
                stdio: ChildStdio {
                    stdin: Box::new(stdin),
                    stdout: Box::new(stdout),
                    stderr: Box::new(stderr),
                },
            })
        })
    }
}

struct MacOsHandleState {
    reaped: Option<ExitStatusInfo>,
    death_w: Option<OwnedFd>,
    watchdog_pid: Option<libc::pid_t>,
    captured_descendants: Vec<(libc::pid_t, u64)>,
}

/// Active macOS process handle with `Drop` emergency tree-kill safety net.
pub struct MacOsProcessHandle {
    pid: libc::pid_t,
    pgid: libc::pid_t,
    state: Mutex<MacOsHandleState>,
}

impl MacOsProcessHandle {
    fn disarm_and_reap_watchdog(state: &mut MacOsHandleState) {
        if let Some(death_w) = state.death_w.take() {
            let disarm = *b"D";
            // SAFETY: `death_w` is an owned write-end pipe FD; writing 1 byte disarms watchdog.
            let _ = unsafe {
                libc::write(
                    death_w.as_raw_fd(),
                    disarm.as_ptr().cast::<libc::c_void>(),
                    1,
                )
            };
            drop(death_w);
        }
        if let Some(wd_pid) = state.watchdog_pid.take() {
            let mut status: libc::c_int = 0;
            for _ in 0..100 {
                // SAFETY: `wd_pid` is a child process spawned by this process.
                let rc = unsafe { libc::waitpid(wd_pid, &mut status, libc::WNOHANG) };
                if rc == wd_pid || rc < 0 {
                    return;
                }
                thread::sleep(std::time::Duration::from_millis(5));
            }
            // SAFETY: `wd_pid` is our own watchdog child process.
            let _ = unsafe { libc::kill(wd_pid, libc::SIGKILL) };
            // SAFETY: Reap the killed watchdog to avoid zombies.
            let _ = unsafe { libc::waitpid(wd_pid, &mut status, 0) };
        }
    }
}

impl OsProcessHandle for MacOsProcessHandle {
    fn pid(&self) -> u32 {
        self.pid as u32
    }

    fn try_wait(&self) -> Result<Option<ExitStatusInfo>> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| ReaperError::InternalChannelClosed("macos handle mutex"))?;
        if let Some(status) = guard.reaped {
            return Ok(Some(status));
        }
        let mut raw_status: libc::c_int = 0;
        // SAFETY: `self.pid` is a direct child PID and `raw_status` is a valid stack int.
        let rc = unsafe { libc::waitpid(self.pid, &mut raw_status, libc::WNOHANG) };
        if rc == 0 {
            return Ok(None);
        }
        if rc == self.pid {
            let info = decode_wait_status(raw_status);
            guard.reaped = Some(info);
            return Ok(Some(info));
        }
        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::ECHILD) {
            let info = ExitStatusInfo {
                code: None,
                signal: None,
            };
            guard.reaped = Some(info);
            return Ok(Some(info));
        }
        Err(ReaperError::Io(err))
    }

    fn signal_term_tree(&self) -> Result<()> {
        // SAFETY: `self.pgid > 0` is the child's dedicated process group.
        let rc = unsafe { libc::kill(-self.pgid, libc::SIGTERM) };
        if rc != 0 {
            let err = io::Error::last_os_error();
            if err.raw_os_error() != Some(libc::ESRCH) {
                return Err(ReaperError::Io(err));
            }
        }
        sweep_libproc_descendants(self.pid, libc::SIGTERM);
        Ok(())
    }

    fn snapshot_descendants(&self) {
        let collected = collect_libproc_descendants(self.pid);
        if let Ok(mut guard) = self.state.lock() {
            guard.captured_descendants = collected;
        }
    }

    fn force_kill_and_reap(&self) -> ExitStatusInfo {
        // SAFETY: `self.pgid > 0` is the child's dedicated process group.
        let _ = unsafe { libc::kill(-self.pgid, libc::SIGKILL) };
        sweep_libproc_descendants(self.pid, libc::SIGKILL);

        let Ok(mut guard) = self.state.lock() else {
            return ExitStatusInfo {
                code: None,
                signal: Some(libc::SIGKILL),
            };
        };

        let status = if let Some(existing) = guard.reaped {
            existing
        } else {
            let mut raw_status: libc::c_int = 0;
            loop {
                // SAFETY: `self.pid` is a direct child PID and `raw_status` is a valid stack int.
                let rc = unsafe { libc::waitpid(self.pid, &mut raw_status, 0) };
                if rc == self.pid {
                    let info = decode_wait_status(raw_status);
                    guard.reaped = Some(info);
                    break info;
                }
                if rc < 0 && io::Error::last_os_error().raw_os_error() == Some(libc::EINTR) {
                    continue;
                }
                let info = ExitStatusInfo {
                    code: None,
                    signal: Some(libc::SIGKILL),
                };
                guard.reaped = Some(info);
                break info;
            }
        };

        // SAFETY: Final kill sweep on the process group before disarming watchdog.
        let _ = unsafe { libc::kill(-self.pgid, libc::SIGKILL) };
        for (pid, expected_start) in guard.captured_descendants.drain(..) {
            if pid > 1 && proc_start_tvsec(pid) == Some(expected_start) {
                // SAFETY: `pid` was a descendant of `self.pid` with matching `pbi_start_tvsec`.
                let _ = unsafe { libc::kill(pid, libc::SIGKILL) };
            }
        }
        Self::disarm_and_reap_watchdog(&mut guard);
        status
    }
}

impl Drop for MacOsProcessHandle {
    fn drop(&mut self) {
        let _ = self.force_kill_and_reap();
    }
}

fn spawn_macos_watchdog(
    pgid: libc::pid_t,
    grace_ms: u64,
    death_r: OwnedFd,
    death_w: OwnedFd,
) -> (Option<OwnedFd>, Option<libc::pid_t>) {
    if let Some(watchdog_bin) = locate_watchdog_binary() {
        if clear_cloexec(death_r.as_raw_fd()).is_ok() {
            let mut wd_cmd = Command::new(watchdog_bin);
            wd_cmd
                .arg(pgid.to_string())
                .arg(grace_ms.to_string())
                .arg(death_r.as_raw_fd().to_string())
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null());
            if let Ok(wd_child) = wd_cmd.spawn() {
                let wd_pid = wd_child.id() as libc::pid_t;
                drop(wd_child);
                drop(death_r);
                return (Some(death_w), Some(wd_pid));
            }
        }
    }

    // Async-signal-safe fallback if `mcp-reaper-watchdog` binary is not colocated.
    let r_fd = death_r.as_raw_fd();
    // SAFETY: `sysconf(_SC_OPEN_MAX)` is read-only.
    let max_fd = unsafe { libc::sysconf(libc::_SC_OPEN_MAX) };
    let close_limit = if max_fd > 0 && max_fd < 65536 {
        max_fd as RawFd
    } else {
        4096
    };

    // SAFETY: Child closes all FDs except `r_fd`, calls `setsid`, blocks on `read(r_fd)`,
    // escalates SIGTERM -> nanosleep(grace_ms) -> SIGKILL, and exits via `_exit(0)` —
    // strictly POSIX async-signal-safe syscalls with zero heap allocations.
    let fork_rc = unsafe { libc::fork() };
    if fork_rc == 0 {
        // SAFETY: Only async-signal-safe syscalls run in the forked child before `_exit(0)`.
        unsafe { run_raw_watchdog(r_fd, pgid, grace_ms, close_limit) };
    } else if fork_rc > 0 {
        drop(death_r);
        (Some(death_w), Some(fork_rc))
    } else {
        drop(death_r);
        drop(death_w);
        (None, None)
    }
}

/// Strictly POSIX async-signal-safe watchdog loop executed in the forked child on macOS.
///
/// # Safety
/// Must only be called in the child process immediately after `fork()`, before any
/// heap allocation, lock acquisition, or Rust runtime interaction.
unsafe fn run_raw_watchdog(
    death_r_fd: RawFd,
    target_pgid: libc::pid_t,
    grace_ms: u64,
    close_limit: RawFd,
) -> ! {
    unsafe {
        for fd in 0..close_limit {
            if fd != death_r_fd {
                libc::close(fd);
            }
        }
        libc::setsid();

        let mut buf = [0u8; 1];
        loop {
            let n = libc::read(death_r_fd, buf.as_mut_ptr().cast::<libc::c_void>(), 1);
            if n < 0 && *libc::__error() == libc::EINTR {
                continue;
            }
            if n == 1 && buf[0] == b'D' {
                libc::close(death_r_fd);
                libc::_exit(0);
            }
            if n > 0 {
                continue;
            }
            // n == 0 (EOF -> parent died/SIGKILL) or unexpected read error -> REAP.
            break;
        }

        libc::close(death_r_fd);

        let mut descendants = [0 as libc::pid_t; 256];
        let desc_count = collect_libproc_descendants_raw(target_pgid, &mut descendants);

        libc::kill(-target_pgid, libc::SIGTERM);
        for &pid in &descendants[..desc_count] {
            if pid > 1 {
                libc::kill(pid, libc::SIGTERM);
            }
        }
        if grace_ms > 0 {
            sleep_uninterrupted_nanosleep(grace_ms, target_pgid);
        }
        libc::kill(-target_pgid, libc::SIGKILL);
        for &pid in &descendants[..desc_count] {
            if pid > 1 {
                libc::kill(pid, libc::SIGKILL);
            }
        }
        libc::_exit(0);
    }
}

/// Async-signal-safe `libproc` descendant collector using fixed stack buffers.
unsafe fn collect_libproc_descendants_raw(
    root_pid: libc::pid_t,
    out: &mut [libc::pid_t; 256],
) -> usize {
    let mut pids = [0 as libc::pid_t; 1024];
    let buf_size = std::mem::size_of_val(&pids) as libc::c_int;
    let filled_bytes =
        unsafe { libc::proc_listallpids(pids.as_mut_ptr().cast::<libc::c_void>(), buf_size) };
    if filled_bytes <= 0 {
        return 0;
    }
    let filled_count =
        ((filled_bytes as usize) / std::mem::size_of::<libc::pid_t>()).min(pids.len());

    let mut pairs = [(0 as libc::pid_t, 0 as libc::pid_t); 1024];
    let mut pair_count = 0usize;
    let info_size = std::mem::size_of::<libc::proc_bsdinfo>() as libc::c_int;

    for &pid in &pids[..filled_count] {
        if pid <= 1 || pair_count >= pairs.len() {
            continue;
        }
        let mut info: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
        let rc = unsafe {
            libc::proc_pidinfo(
                pid,
                libc::PROC_PIDTBSDINFO,
                0,
                (&mut info as *mut libc::proc_bsdinfo).cast::<libc::c_void>(),
                info_size,
            )
        };
        if rc == info_size {
            pairs[pair_count] = (pid, info.pbi_ppid as libc::pid_t);
            pair_count += 1;
        }
    }

    let mut queue = [0 as libc::pid_t; 256];
    queue[0] = root_pid;
    let mut q_head = 0usize;
    let mut q_tail = 1usize;
    let mut out_count = 0usize;

    while q_head < q_tail {
        let curr = queue[q_head];
        q_head += 1;
        for &(pid, ppid) in &pairs[..pair_count] {
            if ppid == curr && pid > 1 {
                let already = out[..out_count].contains(&pid);
                if !already && out_count < out.len() {
                    out[out_count] = pid;
                    out_count += 1;
                    if q_tail < queue.len() {
                        queue[q_tail] = pid;
                        q_tail += 1;
                    }
                }
            }
        }
    }

    out_count
}

/// Sleeps up to `grace_ms` via async-signal-safe `nanosleep`, retrying on `EINTR`
/// and returning early if `-target_pgid` has already exited (`ESRCH`).
unsafe fn sleep_uninterrupted_nanosleep(grace_ms: u64, target_pgid: libc::pid_t) {
    let mut remaining_ms = grace_ms;
    while remaining_ms > 0 {
        // SAFETY: signal 0 probes process group existence without sending a signal.
        let probe = unsafe { libc::kill(-target_pgid, 0) };
        if probe != 0 && unsafe { *libc::__error() } == libc::ESRCH {
            return;
        }
        let step_ms = remaining_ms.min(20);
        let mut req = libc::timespec {
            tv_sec: (step_ms / 1000) as libc::time_t,
            tv_nsec: ((step_ms % 1000) * 1_000_000) as libc::c_long,
        };
        let mut rem = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        while unsafe { libc::nanosleep(&req, &mut rem) } != 0 {
            if unsafe { *libc::__error() } == libc::EINTR {
                req = rem;
                rem = libc::timespec {
                    tv_sec: 0,
                    tv_nsec: 0,
                };
            } else {
                break;
            }
        }
        remaining_ms -= step_ms;
    }
}

fn locate_watchdog_binary() -> Option<PathBuf> {
    if let Some(explicit) = std::env::var_os("MCP_REAPER_WATCHDOG_PATH") {
        if !explicit.is_empty() {
            let p = PathBuf::from(explicit);
            if p.is_file() {
                return Some(p);
            }
        }
        return None;
    }
    if let Ok(exe) = std::env::current_exe() {
        let mut dir = exe.parent();
        for _ in 0..5 {
            if let Some(d) = dir {
                let candidate = d.join("mcp-reaper-watchdog");
                if candidate.is_file() {
                    return Some(candidate);
                }
                dir = d.parent();
            } else {
                break;
            }
        }
    }
    None
}

static PIPE_CLOEXEC_LOCK: Mutex<()> = Mutex::new(());

fn create_pipe_cloexec() -> Result<(OwnedFd, OwnedFd)> {
    let _guard = PIPE_CLOEXEC_LOCK
        .lock()
        .map_err(|_| ReaperError::InternalChannelClosed("macos pipe cloexec mutex"))?;
    let mut fds = [0 as RawFd; 2];
    // SAFETY: `fds` is a valid 2-element array for `pipe()`.
    if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
        return Err(ReaperError::Io(io::Error::last_os_error()));
    }
    // SAFETY: `pipe()` succeeded and returned two newly created, uniquely owned FDs.
    let r = unsafe { OwnedFd::from_raw_fd(fds[0]) };
    // SAFETY: `pipe()` succeeded and returned two newly created, uniquely owned FDs.
    let w = unsafe { OwnedFd::from_raw_fd(fds[1]) };
    set_cloexec(r.as_raw_fd())?;
    set_cloexec(w.as_raw_fd())?;
    Ok((r, w))
}

fn set_cloexec(fd: RawFd) -> Result<()> {
    // SAFETY: `fd` is a valid open file descriptor.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
    if flags < 0 {
        return Err(ReaperError::Io(io::Error::last_os_error()));
    }
    // SAFETY: `fd` is valid and we set `FD_CLOEXEC`.
    if unsafe { libc::fcntl(fd, libc::F_SETFD, flags | libc::FD_CLOEXEC) } < 0 {
        return Err(ReaperError::Io(io::Error::last_os_error()));
    }
    Ok(())
}

fn clear_cloexec(fd: RawFd) -> Result<()> {
    // SAFETY: `fd` is a valid open file descriptor.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
    if flags < 0 {
        return Err(ReaperError::Io(io::Error::last_os_error()));
    }
    // SAFETY: `fd` is valid and we clear `FD_CLOEXEC`.
    if unsafe { libc::fcntl(fd, libc::F_SETFD, flags & !libc::FD_CLOEXEC) } < 0 {
        return Err(ReaperError::Io(io::Error::last_os_error()));
    }
    Ok(())
}

fn set_nonblocking(fd: RawFd) -> Result<()> {
    // SAFETY: `fd` is a valid open file descriptor.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags < 0 {
        return Err(ReaperError::Io(io::Error::last_os_error()));
    }
    // SAFETY: `fd` is valid and we add `O_NONBLOCK`.
    if unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
        return Err(ReaperError::Io(io::Error::last_os_error()));
    }
    Ok(())
}

fn decode_wait_status(raw: libc::c_int) -> ExitStatusInfo {
    if libc::WIFEXITED(raw) {
        ExitStatusInfo {
            code: Some(libc::WEXITSTATUS(raw)),
            signal: None,
        }
    } else if libc::WIFSIGNALED(raw) {
        ExitStatusInfo {
            code: None,
            signal: Some(libc::WTERMSIG(raw)),
        }
    } else {
        ExitStatusInfo {
            code: None,
            signal: None,
        }
    }
}

fn proc_start_tvsec(pid: libc::pid_t) -> Option<u64> {
    // SAFETY: `proc_bsdinfo` is a POD struct zero-initialized before `proc_pidinfo`.
    let mut info: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
    let info_size = std::mem::size_of::<libc::proc_bsdinfo>() as libc::c_int;
    // SAFETY: `info` points to a valid `proc_bsdinfo` struct of `info_size` bytes.
    let rc = unsafe {
        libc::proc_pidinfo(
            pid,
            libc::PROC_PIDTBSDINFO,
            0,
            (&mut info as *mut libc::proc_bsdinfo).cast::<libc::c_void>(),
            info_size,
        )
    };
    if rc == info_size {
        Some(info.pbi_start_tvsec)
    } else {
        None
    }
}

/// Collects macOS descendant `(pid, pbi_start_tvsec)` pairs of `root_pid` using `libproc`,
/// retrying `proc_listallpids` if the PID table grows and guarding against PID reuse via `pbi_start_tvsec`.
fn collect_libproc_descendants(root_pid: libc::pid_t) -> Vec<(libc::pid_t, u64)> {
    // SAFETY: `proc_listallpids(null, 0)` returns the required buffer size in bytes.
    let estimated_bytes = unsafe { libc::proc_listallpids(std::ptr::null_mut(), 0) };
    if estimated_bytes <= 0 {
        return Vec::new();
    }
    let mut count = ((estimated_bytes as usize) / std::mem::size_of::<libc::pid_t>()) + 64;
    let mut pids = Vec::new();
    let mut filled_count = 0usize;

    for _ in 0..4 {
        pids.resize(count, 0 as libc::pid_t);
        let buf_size = (pids.len() * std::mem::size_of::<libc::pid_t>()) as libc::c_int;
        // SAFETY: `pids` is a valid writable buffer of `buf_size` bytes.
        let filled_bytes =
            unsafe { libc::proc_listallpids(pids.as_mut_ptr().cast::<libc::c_void>(), buf_size) };
        if filled_bytes <= 0 {
            return Vec::new();
        }
        filled_count = (filled_bytes as usize) / std::mem::size_of::<libc::pid_t>();
        if filled_count < pids.len() {
            break;
        }
        count = count.saturating_mul(2);
    }

    let mut children_map: HashMap<libc::pid_t, Vec<(libc::pid_t, u64)>> = HashMap::new();
    let mut start_times: HashMap<libc::pid_t, u64> = HashMap::new();
    for &pid in &pids[..filled_count.min(pids.len())] {
        if pid <= 1 {
            continue;
        }
        // SAFETY: `proc_bsdinfo` is a POD struct zero-initialized before `proc_pidinfo`.
        let mut info: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
        let info_size = std::mem::size_of::<libc::proc_bsdinfo>() as libc::c_int;
        // SAFETY: `info` points to a valid `proc_bsdinfo` struct of `info_size` bytes.
        let rc = unsafe {
            libc::proc_pidinfo(
                pid,
                libc::PROC_PIDTBSDINFO,
                0,
                (&mut info as *mut libc::proc_bsdinfo).cast::<libc::c_void>(),
                info_size,
            )
        };
        if rc == info_size {
            let ppid = info.pbi_ppid as libc::pid_t;
            let start_sec = info.pbi_start_tvsec;
            start_times.insert(pid, start_sec);
            children_map.entry(ppid).or_default().push((pid, start_sec));
        }
    }

    let root_start = start_times.get(&root_pid).copied().unwrap_or(0);
    let mut queue = vec![(root_pid, root_start)];
    let mut visited = HashSet::new();
    visited.insert(root_pid);
    let mut descendants = Vec::new();

    while let Some((curr, curr_start)) = queue.pop() {
        if let Some(kids) = children_map.get(&curr) {
            for &(kid, kid_start) in kids {
                if kid <= 1 || kid_start < curr_start {
                    continue;
                }
                if visited.insert(kid) {
                    descendants.push((kid, kid_start));
                    queue.push((kid, kid_start));
                }
            }
        }
    }

    descendants
}

fn sweep_libproc_descendants(root_pid: libc::pid_t, signal: libc::c_int) {
    for (pid, _) in collect_libproc_descendants(root_pid) {
        if pid > 1 {
            // SAFETY: `pid` was confirmed to be a descendant of `root_pid` via `libproc`.
            let _ = unsafe { libc::kill(pid, signal) };
        }
    }
}
