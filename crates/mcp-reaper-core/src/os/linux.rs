//! Linux process containment backend:
//! - Dedicated persistent OS spawner thread (`reaper-spawner`) so `PR_SET_PDEATHSIG`
//!   never misfires on Tokio worker thread teardown.
//! - `setpgid(0, 0)` places the child in its own process group (`pgid == child_pid`).
//! - `prctl(PR_SET_PDEATHSIG, SIGKILL)` + `getppid() == 1` race check.
//! - Death-pipe watchdog guarantees entire grandchild process trees die immediately
//!   even if the host process is killed with `SIGKILL`.
//! - `/proc` descendant sweep catches any child that called `setsid()` to escape `pgid`.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::future::Future;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::pin::Pin;
use std::process::{Command, Stdio};
use std::sync::{Mutex, OnceLock, mpsc};
use std::thread;

use tokio::net::unix::pipe;

use crate::config::{ServerSpec, ShutdownPolicy};
use crate::error::{ReaperError, Result};
use crate::os::{ChildStdio, ExitStatusInfo, OsProcessBackend, OsProcessHandle, SpawnedProcess};

/// Request dispatched to the dedicated persistent `reaper-spawner` OS thread.
struct SpawnRequest {
    spec: ServerSpec,
    policy: ShutdownPolicy,
    reply: tokio::sync::oneshot::Sender<Result<RawLinuxSpawn>>,
}

struct RawLinuxSpawn {
    pid: libc::pid_t,
    pgid: libc::pid_t,
    pidfd: Option<OwnedFd>,
    death_w: Option<OwnedFd>,
    watchdog_pid: Option<libc::pid_t>,
    stdin_w: OwnedFd,
    stdout_r: OwnedFd,
    stderr_r: OwnedFd,
}

static SPAWNER_TX: OnceLock<Mutex<mpsc::Sender<SpawnRequest>>> = OnceLock::new();

fn spawner_channel() -> Result<&'static Mutex<mpsc::Sender<SpawnRequest>>> {
    if let Some(tx) = SPAWNER_TX.get() {
        return Ok(tx);
    }

    let (tx, rx) = mpsc::channel::<SpawnRequest>();
    thread::Builder::new()
        .name("reaper-spawner".to_string())
        .spawn(move || {
            while let Ok(req) = rx.recv() {
                let res = spawn_on_dedicated_thread(&req.spec, req.policy);
                let _ = req.reply.send(res);
            }
        })
        .map_err(|source| ReaperError::SpawnFailed {
            command: "reaper-spawner-thread".to_string(),
            source,
        })?;

    Ok(SPAWNER_TX.get_or_init(|| Mutex::new(tx)))
}

/// Linux implementation of `OsProcessBackend`.
#[derive(Debug, Default)]
pub struct LinuxBackend;

impl LinuxBackend {
    /// Creates a new `LinuxBackend`.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl OsProcessBackend for LinuxBackend {
    fn spawn_contained(
        &self,
        spec: &ServerSpec,
        policy: ShutdownPolicy,
    ) -> Pin<Box<dyn Future<Output = Result<SpawnedProcess>> + Send + '_>> {
        let spec = spec.clone();
        Box::pin(async move {
            let spawner = spawner_channel()?;
            let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
            {
                let guard = spawner
                    .lock()
                    .map_err(|_| ReaperError::InternalChannelClosed("reaper-spawner mutex"))?;
                guard
                    .send(SpawnRequest {
                        spec,
                        policy,
                        reply: reply_tx,
                    })
                    .map_err(|_| ReaperError::InternalChannelClosed("reaper-spawner channel"))?;
            }

            let raw = reply_rx
                .await
                .map_err(|_| ReaperError::InternalChannelClosed("reaper-spawner reply"))??;

            set_nonblocking(raw.stdin_w.as_raw_fd())?;
            set_nonblocking(raw.stdout_r.as_raw_fd())?;
            set_nonblocking(raw.stderr_r.as_raw_fd())?;

            let stdin = pipe::Sender::from_owned_fd(raw.stdin_w)?;
            let stdout = pipe::Receiver::from_owned_fd(raw.stdout_r)?;
            let stderr = pipe::Receiver::from_owned_fd(raw.stderr_r)?;

            let handle = LinuxProcessHandle {
                pid: raw.pid,
                pgid: raw.pgid,
                _pidfd: raw.pidfd,
                state: Mutex::new(LinuxHandleState {
                    reaped: None,
                    death_w: raw.death_w,
                    watchdog_pid: raw.watchdog_pid,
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

struct LinuxHandleState {
    reaped: Option<ExitStatusInfo>,
    death_w: Option<OwnedFd>,
    watchdog_pid: Option<libc::pid_t>,
    captured_descendants: Vec<(libc::pid_t, u64)>,
}

/// Active Linux process handle with `Drop` emergency tree-kill safety net.
pub struct LinuxProcessHandle {
    pid: libc::pid_t,
    pgid: libc::pid_t,
    _pidfd: Option<OwnedFd>,
    state: Mutex<LinuxHandleState>,
}

impl LinuxProcessHandle {
    fn disarm_and_reap_watchdog(state: &mut LinuxHandleState) {
        if let Some(death_w) = state.death_w.take() {
            let disarm = *b"D";
            // SAFETY: `death_w` is a valid owned write-end pipe FD; writing 1 byte is non-blocking
            // on a fresh empty pipe buffer and signals the watchdog to exit without killing.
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
            // SAFETY: Reap the killed watchdog to avoid leaving a zombie.
            let _ = unsafe { libc::waitpid(wd_pid, &mut status, 0) };
        }
    }
}

impl OsProcessHandle for LinuxProcessHandle {
    fn pid(&self) -> u32 {
        self.pid as u32
    }

    fn try_wait(&self) -> Result<Option<ExitStatusInfo>> {
        let mut guard = self
            .state
            .lock()
            .map_err(|_| ReaperError::InternalChannelClosed("linux handle mutex"))?;
        if let Some(status) = guard.reaped {
            return Ok(Some(status));
        }
        let mut raw_status: libc::c_int = 0;
        // SAFETY: `self.pid` is a valid direct child PID and `raw_status` is a valid stack int.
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
        // SAFETY: `self.pgid > 0` is the child's dedicated process group created via `setpgid(0, 0)`.
        let rc = unsafe { libc::kill(-self.pgid, libc::SIGTERM) };
        if rc != 0 {
            let err = io::Error::last_os_error();
            if err.raw_os_error() != Some(libc::ESRCH) {
                return Err(ReaperError::Io(err));
            }
        }
        sweep_procfs_descendants(self.pid, libc::SIGTERM);
        Ok(())
    }

    fn snapshot_descendants(&self) {
        let collected = collect_procfs_descendants(self.pid);
        if let Ok(mut guard) = self.state.lock() {
            guard.captured_descendants = collected;
        }
    }

    fn force_kill_and_reap(&self) -> ExitStatusInfo {
        // SAFETY: `self.pgid > 0` is the child's dedicated process group.
        let _ = unsafe { libc::kill(-self.pgid, libc::SIGKILL) };

        sweep_procfs_descendants(self.pid, libc::SIGKILL);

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
                // SAFETY: `self.pid` is a direct child and `raw_status` is a valid stack int.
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
            if pid > 1
                && read_ppid_and_starttime_from_proc(pid).is_some_and(|(_, s)| s == expected_start)
            {
                // SAFETY: `pid` was a descendant of `self.pid` with matching `/proc` start time.
                let _ = unsafe { libc::kill(pid, libc::SIGKILL) };
            }
        }
        Self::disarm_and_reap_watchdog(&mut guard);
        status
    }
}

impl Drop for LinuxProcessHandle {
    fn drop(&mut self) {
        let _ = self.force_kill_and_reap();
    }
}

fn spawn_on_dedicated_thread(spec: &ServerSpec, policy: ShutdownPolicy) -> Result<RawLinuxSpawn> {
    let (stdin_r, stdin_w) = create_pipe_cloexec()?;
    let (stdout_r, stdout_w) = create_pipe_cloexec()?;
    let (stderr_r, stderr_w) = create_pipe_cloexec()?;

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

        // SAFETY: The `pre_exec` closure runs in the forked child before `exec` and invokes only
        // async-signal-safe POSIX/Linux syscalls (`setpgid`, `prctl`, `getppid`, `_exit`).
        unsafe {
            cmd.pre_exec(|| {
                if libc::setpgid(0, 0) != 0 {
                    return Err(io::Error::last_os_error());
                }
                if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) != 0 {
                    return Err(io::Error::last_os_error());
                }
                if libc::getppid() == 1 {
                    libc::_exit(127);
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
        // `cmd` is dropped at the end of this block, closing child ends (`stdin_r`, `stdout_w`, `stderr_w`)
        // in the parent BEFORE spawning the death-pipe watchdog so the watchdog never inherits them.
        pid
    };

    let pgid = pid;
    let pidfd = open_pidfd(pid);

    let (death_w, watchdog_pid) =
        spawn_death_pipe_watchdog(pgid, policy.term_grace.as_millis() as u64);

    Ok(RawLinuxSpawn {
        pid,
        pgid,
        pidfd,
        death_w,
        watchdog_pid,
        stdin_w,
        stdout_r,
        stderr_r,
    })
}

/// Spawns a death-pipe watchdog that kills `-pgid` if this parent dies by `SIGKILL`.
/// Prefers the `mcp-reaper-watchdog` sidecar binary if located; otherwise falls back to
/// an async-signal-safe minimal forked watchdog that closes all FDs except `death_r`.
fn spawn_death_pipe_watchdog(
    pgid: libc::pid_t,
    grace_ms: u64,
) -> (Option<OwnedFd>, Option<libc::pid_t>) {
    let Ok((death_r, death_w)) = create_pipe_cloexec() else {
        return (None, None);
    };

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

    // Fallback: async-signal-safe forked watchdog.
    let r_fd = death_r.as_raw_fd();
    // Query max open FD limit before fork (not async-signal-safe if called after).
    // SAFETY: `sysconf(_SC_OPEN_MAX)` is read-only and returns the FD table ceiling.
    let max_fd = unsafe { libc::sysconf(libc::_SC_OPEN_MAX) };
    let close_limit = if max_fd > 0 && max_fd < 65536 {
        max_fd as RawFd
    } else {
        4096
    };

    // SAFETY: In the child branch we close every inherited FD except `r_fd`, call `setsid`,
    // block on `read(r_fd)`, escalate SIGTERM -> nanosleep(grace_ms) -> SIGKILL, and terminate
    // via `_exit(0)` — strictly POSIX async-signal-safe syscalls with zero heap allocations.
    let fork_rc = unsafe { libc::fork() };
    if fork_rc == 0 {
        // SAFETY: Strictly async-signal-safe syscalls in the forked child.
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

/// Strictly POSIX async-signal-safe watchdog loop executed in the forked child.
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
        close_all_fds_except(death_r_fd, close_limit);
        libc::setsid();

        let mut buf = [0u8; 1];
        loop {
            let n = libc::read(death_r_fd, buf.as_mut_ptr().cast::<libc::c_void>(), 1);
            if n < 0 && *libc::__errno_location() == libc::EINTR {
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
        let desc_count = collect_procfs_descendants_raw(target_pgid, &mut descendants);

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

/// Async-signal-safe `/proc` descendant collector using raw syscalls and fixed stack buffers.
unsafe fn collect_procfs_descendants_raw(
    root_pid: libc::pid_t,
    out: &mut [libc::pid_t; 256],
) -> usize {
    let dir_fd = unsafe {
        libc::open(
            c"/proc".as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
        )
    };
    if dir_fd < 0 {
        return 0;
    }

    let mut pairs = [(0 as libc::pid_t, 0 as libc::pid_t); 1024];
    let mut pair_count = 0usize;
    let mut dirent_buf = [0u8; 4096];

    loop {
        let nread = unsafe {
            libc::syscall(
                libc::SYS_getdents64,
                dir_fd,
                dirent_buf.as_mut_ptr(),
                dirent_buf.len(),
            )
        };
        if nread <= 0 {
            break;
        }
        let mut pos = 0usize;
        let limit = nread as usize;
        while pos + 19 <= limit {
            let reclen = u16::from_ne_bytes([dirent_buf[pos + 16], dirent_buf[pos + 17]]) as usize;
            if reclen == 0 || pos + reclen > limit {
                break;
            }
            let name_start = pos + 19;
            let name_slice = &dirent_buf[name_start..pos + reclen];
            let name_len = name_slice
                .iter()
                .position(|&b| b == 0)
                .unwrap_or(name_slice.len());
            if let Some(pid) = parse_ascii_pid(&name_slice[..name_len]) {
                if pair_count < pairs.len() {
                    if let Some(ppid) = unsafe { read_ppid_raw(dir_fd, &name_slice[..name_len]) } {
                        pairs[pair_count] = (pid, ppid);
                        pair_count += 1;
                    }
                }
            }
            pos += reclen;
        }
    }
    unsafe { libc::close(dir_fd) };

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

fn parse_ascii_pid(bytes: &[u8]) -> Option<libc::pid_t> {
    if bytes.is_empty() {
        return None;
    }
    let mut val: libc::pid_t = 0;
    for &b in bytes {
        if !b.is_ascii_digit() {
            return None;
        }
        val = val
            .checked_mul(10)?
            .checked_add((b - b'0') as libc::pid_t)?;
    }
    if val > 0 { Some(val) } else { None }
}

unsafe fn read_ppid_raw(proc_dir_fd: libc::c_int, pid_bytes: &[u8]) -> Option<libc::pid_t> {
    if pid_bytes.len() > 16 {
        return None;
    }
    let mut rel_path = [0u8; 24];
    let mut idx = 0usize;
    rel_path[..pid_bytes.len()].copy_from_slice(pid_bytes);
    idx += pid_bytes.len();
    rel_path[idx..idx + 6].copy_from_slice(b"/stat\0");

    let fd = unsafe {
        libc::openat(
            proc_dir_fd,
            rel_path.as_ptr().cast::<libc::c_char>(),
            libc::O_RDONLY | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        return None;
    }
    let mut buf = [0u8; 512];
    let n = unsafe { libc::read(fd, buf.as_mut_ptr().cast::<libc::c_void>(), buf.len()) };
    unsafe { libc::close(fd) };
    if n <= 0 {
        return None;
    }
    let slice = &buf[..n as usize];
    let rparen = slice.iter().rposition(|&b| b == b')')?;
    let mut i = rparen + 1;
    while i < slice.len() && slice[i] == b' ' {
        i += 1;
    }
    // Skip state char
    if i >= slice.len() {
        return None;
    }
    i += 1;
    while i < slice.len() && slice[i] == b' ' {
        i += 1;
    }
    let start = i;
    while i < slice.len() && slice[i].is_ascii_digit() {
        i += 1;
    }
    parse_ascii_pid(&slice[start..i])
}

/// Closes all file descriptors except `keep_fd`, preferring Linux >= 5.9 `close_range`
/// and falling back to `0..close_limit` `close()` on older kernels.
unsafe fn close_all_fds_except(keep_fd: RawFd, close_limit: RawFd) {
    // `SYS_close_range` is 436 across modern Linux architectures (since Linux 5.9).
    const SYS_CLOSE_RANGE: libc::c_long = 436;

    let mut used_close_range = true;
    if keep_fd > 0 {
        // SAFETY: Raw `close_range` syscall is async-signal-safe.
        let rc = unsafe {
            libc::syscall(
                SYS_CLOSE_RANGE,
                0 as libc::c_uint,
                (keep_fd as libc::c_uint) - 1,
                0 as libc::c_uint,
            )
        };
        if rc != 0 {
            used_close_range = false;
        }
    }
    if used_close_range && keep_fd >= 0 {
        // SAFETY: Raw `close_range` syscall is async-signal-safe.
        let rc = unsafe {
            libc::syscall(
                SYS_CLOSE_RANGE,
                (keep_fd as libc::c_uint) + 1,
                libc::c_uint::MAX,
                0 as libc::c_uint,
            )
        };
        if rc != 0 {
            used_close_range = false;
        }
    } else if keep_fd < 0 {
        // SAFETY: Raw `close_range` syscall is async-signal-safe.
        let rc = unsafe {
            libc::syscall(
                SYS_CLOSE_RANGE,
                0 as libc::c_uint,
                libc::c_uint::MAX,
                0 as libc::c_uint,
            )
        };
        if rc != 0 {
            used_close_range = false;
        }
    }

    if !used_close_range {
        for fd in 0..close_limit {
            if fd != keep_fd {
                // SAFETY: `close()` is async-signal-safe.
                unsafe { libc::close(fd) };
            }
        }
    }
}

/// Sleeps up to `grace_ms` via async-signal-safe `nanosleep`, retrying on `EINTR`
/// and returning early if `-target_pgid` has already exited (`ESRCH`).
unsafe fn sleep_uninterrupted_nanosleep(grace_ms: u64, target_pgid: libc::pid_t) {
    let mut remaining_ms = grace_ms;
    while remaining_ms > 0 {
        // SAFETY: signal 0 probes process group existence without sending a signal.
        let probe = unsafe { libc::kill(-target_pgid, 0) };
        if probe != 0 && unsafe { *libc::__errno_location() } == libc::ESRCH {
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
            if unsafe { *libc::__errno_location() } == libc::EINTR {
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

fn create_pipe_cloexec() -> Result<(OwnedFd, OwnedFd)> {
    let mut fds = [0 as RawFd; 2];
    // SAFETY: `fds` is a valid 2-element `c_int` array; `pipe2(..., O_CLOEXEC)` atomically
    // sets close-on-exec on both descriptors without a race window.
    let rc = unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) };
    if rc != 0 {
        return Err(ReaperError::Io(io::Error::last_os_error()));
    }
    // SAFETY: `pipe2` succeeded and returned two newly created, uniquely owned descriptors.
    let read_end = unsafe { OwnedFd::from_raw_fd(fds[0]) };
    // SAFETY: `pipe2` succeeded and returned two newly created, uniquely owned descriptors.
    let write_end = unsafe { OwnedFd::from_raw_fd(fds[1]) };
    Ok((read_end, write_end))
}

fn clear_cloexec(fd: RawFd) -> Result<()> {
    // SAFETY: `fd` is a valid open file descriptor.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
    if flags < 0 {
        return Err(ReaperError::Io(io::Error::last_os_error()));
    }
    // SAFETY: `fd` is valid and `flags & !FD_CLOEXEC` clears only the CLOEXEC bit.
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
    // SAFETY: `fd` is valid and we only OR `O_NONBLOCK` into its existing status flags.
    if unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
        return Err(ReaperError::Io(io::Error::last_os_error()));
    }
    Ok(())
}

fn open_pidfd(pid: libc::pid_t) -> Option<OwnedFd> {
    // SAFETY: `SYS_pidfd_open` is a read-only kernel syscall returning a new FD or -1 on older kernels.
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0 as libc::c_uint) } as RawFd;
    if fd >= 0 {
        // SAFETY: `SYS_pidfd_open` returned a newly allocated, uniquely owned file descriptor.
        Some(unsafe { OwnedFd::from_raw_fd(fd) })
    } else {
        None
    }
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

fn collect_procfs_descendants(root_pid: libc::pid_t) -> Vec<(libc::pid_t, u64)> {
    let Ok(entries) = fs::read_dir("/proc") else {
        return Vec::new();
    };

    let mut children_map: HashMap<libc::pid_t, Vec<(libc::pid_t, u64)>> = HashMap::new();
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        let Ok(pid) = name_str.parse::<libc::pid_t>() else {
            continue;
        };
        if let Some((ppid, starttime)) = read_ppid_and_starttime_from_proc(pid) {
            children_map.entry(ppid).or_default().push((pid, starttime));
        }
    }

    let mut queue = vec![root_pid];
    let mut visited = HashSet::new();
    visited.insert(root_pid);
    let mut descendants = Vec::new();

    while let Some(curr) = queue.pop() {
        if let Some(kids) = children_map.get(&curr) {
            for &(kid, starttime) in kids {
                if visited.insert(kid) {
                    descendants.push((kid, starttime));
                    queue.push(kid);
                }
            }
        }
    }

    descendants
}

/// Walks `/proc` to find all descendants of `root_pid` (catching processes that called `setsid()`)
/// and sends `signal` to each descendant.
fn sweep_procfs_descendants(root_pid: libc::pid_t, signal: libc::c_int) {
    for (pid, _) in collect_procfs_descendants(root_pid) {
        if pid > 1 {
            // SAFETY: `pid` was observed as a descendant of `root_pid` in `/proc`.
            let _ = unsafe { libc::kill(pid, signal) };
        }
    }
}

fn read_ppid_and_starttime_from_proc(pid: libc::pid_t) -> Option<(libc::pid_t, u64)> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let rparen = stat.rfind(')')?;
    let mut fields = stat[rparen + 1..].split_whitespace();
    let _state = fields.next()?;
    let ppid = fields.next()?.parse::<libc::pid_t>().ok()?;
    let starttime = fields.nth(17)?.parse::<u64>().ok()?;
    Some((ppid, starttime))
}
