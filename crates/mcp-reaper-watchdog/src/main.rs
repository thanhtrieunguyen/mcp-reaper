//! `mcp-reaper-watchdog` — Tiny death-pipe sidecar binary for orphan-free process
//! supervision when the parent process dies abruptly (e.g. `SIGKILL`).
//!
//! Usage: `mcp-reaper-watchdog <pgid> <grace_ms> <death_fd>`

#![deny(clippy::unwrap_used, clippy::expect_used)]

#[cfg(unix)]
fn main() {
    use std::env;
    use std::process::ExitCode;
    use std::thread;
    use std::time::{Duration, Instant};

    let args: Vec<String> = env::args().collect();
    if args.len() != 4 {
        std::process::exit(2);
    }

    let pgid: libc::pid_t = match args[1].parse() {
        Ok(v) if v > 0 => v,
        _ => std::process::exit(2),
    };
    let grace_ms: u64 = match args[2].parse() {
        Ok(v) => v,
        Err(_) => std::process::exit(2),
    };
    let death_fd: libc::c_int = match args[3].parse() {
        Ok(v) if v >= 0 => v,
        _ => std::process::exit(2),
    };

    // Detach into our own session so signals to the parent's or target's process
    // group do not prematurely terminate the watchdog.
    // SAFETY: `setsid()` takes no pointers and is safe to invoke on a child process.
    let _ = unsafe { libc::setsid() };

    let mut byte = [0u8; 1];
    loop {
        // SAFETY: `death_fd` is a valid inherited read-end pipe descriptor and `byte`
        // points to a valid 1-byte writable stack buffer.
        let n = unsafe { libc::read(death_fd, byte.as_mut_ptr().cast::<libc::c_void>(), 1) };
        if n == 0 {
            // Parent closed the write end without disarming (e.g. parent received SIGKILL).
            break;
        }
        if n > 0 {
            if byte[0] == b'D' {
                // Parent explicitly disarmed the watchdog during clean teardown.
                // SAFETY: `death_fd` is owned by this process and closed once before exit.
                let _ = unsafe { libc::close(death_fd) };
                let _ = ExitCode::SUCCESS;
                std::process::exit(0);
            }
            continue;
        }
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::EINTR) {
            continue;
        }
        // Unrecoverable read error: treat as parent death.
        break;
    }

    // SAFETY: `death_fd` is closed once after exiting the read loop.
    let _ = unsafe { libc::close(death_fd) };

    // Escalate: SIGTERM to the entire process group, wait up to `grace_ms`, then SIGKILL.
    // SAFETY: `pgid > 0` was validated above; `-pgid` targets that process group only.
    let _ = unsafe { libc::kill(-pgid, libc::SIGTERM) };

    if grace_ms > 0 {
        let deadline = Instant::now() + Duration::from_millis(grace_ms);
        while Instant::now() < deadline {
            // Probe whether any process remains in the group.
            // SAFETY: signal 0 checks process group existence without sending a signal.
            let probe = unsafe { libc::kill(-pgid, 0) };
            if probe != 0 && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH) {
                std::process::exit(0);
            }
            thread::sleep(Duration::from_millis(20));
        }
    }

    // SAFETY: `pgid > 0` was validated above; `-pgid` sends non-catchable SIGKILL to the group.
    let _ = unsafe { libc::kill(-pgid, libc::SIGKILL) };
    std::process::exit(0);
}

#[cfg(not(unix))]
fn main() {
    // Watchdog sidecar is only required on Unix platforms; Windows uses Job Objects.
}
