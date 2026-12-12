//! `mcp-reaper-watchdog` — Tiny death-pipe sidecar binary for orphan-free process
//! supervision when the parent process dies abruptly (e.g. `SIGKILL`).
//!
//! Usage: `mcp-reaper-watchdog <pgid> <grace_ms> <death_fd>`

#![deny(clippy::unwrap_used, clippy::expect_used)]

#[cfg(unix)]
fn main() {
    use std::env;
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

    // Capture descendants before terminating the group: detached children can be
    // reparented as soon as their parent exits.
    let descendants = collect_descendants(pgid);
    // Escalate: SIGTERM to the entire process group and detached descendants.
    let mut group_present = signal_group(pgid, libc::SIGTERM);
    signal_descendants(&descendants, libc::SIGTERM);

    if grace_ms > 0 {
        let deadline = Instant::now() + Duration::from_millis(grace_ms);
        while Instant::now() < deadline {
            // Once the original group disappears, only track captured descendants.
            group_present = group_present && signal_group(pgid, 0);
            if !group_present
                && !descendants.iter().any(|&(pid, start)| {
                    process_info(pid).is_some_and(|(_, actual)| actual == start)
                })
            {
                break;
            }
            thread::sleep(Duration::from_millis(20));
        }
    }

    if group_present {
        signal_group(pgid, libc::SIGKILL);
    }
    signal_descendants(&descendants, libc::SIGKILL);
    std::process::exit(0);
}

#[cfg(unix)]
fn signal_group(pgid: libc::pid_t, signal: libc::c_int) -> bool {
    // SAFETY: The positive PGID was validated on startup. A zero signal only probes existence.
    let result = unsafe { libc::kill(-pgid, signal) };
    result == 0 || std::io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH)
}

#[cfg(unix)]
fn signal_descendants(descendants: &[(libc::pid_t, (u64, u64))], signal: libc::c_int) {
    for &(pid, start) in descendants {
        if process_info(pid).is_some_and(|(_, actual)| actual == start) {
            // SAFETY: PID and start time still identify a captured descendant.
            let _ = unsafe { libc::kill(pid, signal) };
        }
    }
}

#[cfg(unix)]
fn collect_descendants(root: libc::pid_t) -> Vec<(libc::pid_t, (u64, u64))> {
    use std::collections::{HashMap, HashSet};
    let mut children = HashMap::<libc::pid_t, Vec<(libc::pid_t, (u64, u64))>>::new();
    for pid in all_pids() {
        if let Some((parent, start)) = process_info(pid) {
            children.entry(parent).or_default().push((pid, start));
        }
    }
    let mut queue = vec![root];
    let mut seen = HashSet::from([root]);
    let mut result = Vec::new();
    while let Some(parent) = queue.pop() {
        if let Some(entries) = children.get(&parent) {
            for &(pid, start) in entries {
                if pid > 1 && seen.insert(pid) {
                    result.push((pid, start));
                    queue.push(pid);
                }
            }
        }
    }
    result
}

#[cfg(target_os = "linux")]
fn all_pids() -> Vec<libc::pid_t> {
    std::fs::read_dir("/proc")
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|entry| entry.file_name().to_str()?.parse().ok())
        .collect()
}

#[cfg(target_os = "linux")]
fn process_info(pid: libc::pid_t) -> Option<(libc::pid_t, (u64, u64))> {
    let stat = std::fs::read(format!("/proc/{pid}/stat")).ok()?;
    parse_proc_stat(&stat)
}

#[cfg(target_os = "linux")]
fn parse_proc_stat(stat: &[u8]) -> Option<(libc::pid_t, (u64, u64))> {
    let end = stat.iter().rposition(|&byte| byte == b')')?;
    let mut fields = std::str::from_utf8(&stat[end + 1..])
        .ok()?
        .split_whitespace();
    fields.next()?;
    let parent = fields.next()?.parse().ok()?;
    let start = fields.nth(17)?.parse().ok()?;
    Some((parent, (start, 0)))
}

#[cfg(target_os = "macos")]
fn all_pids() -> Vec<libc::pid_t> {
    // SAFETY: A null buffer requests the number of processes.
    let count = unsafe { libc::proc_listallpids(std::ptr::null_mut(), 0) };
    if count <= 0 {
        return Vec::new();
    }
    let mut pids = vec![0; count as usize + 128];
    loop {
        // SAFETY: pids is writable and its byte length is passed to libproc.
        let count = unsafe {
            libc::proc_listallpids(
                pids.as_mut_ptr().cast(),
                (pids.len() * std::mem::size_of::<libc::pid_t>()) as libc::c_int,
            )
        };
        if count <= 0 {
            return Vec::new();
        }
        if (count as usize) < pids.len() {
            pids.truncate(count as usize);
            return pids;
        }
        pids.resize(pids.len().saturating_mul(2), 0);
    }
}

#[cfg(target_os = "macos")]
fn process_info(pid: libc::pid_t) -> Option<(libc::pid_t, (u64, u64))> {
    // SAFETY: proc_bsdinfo is a plain C structure; proc_pidinfo fills it.
    let mut info: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of::<libc::proc_bsdinfo>() as libc::c_int;
    // SAFETY: info points to a writable buffer of the specified size.
    let result = unsafe {
        libc::proc_pidinfo(
            pid,
            libc::PROC_PIDTBSDINFO,
            0,
            (&mut info as *mut libc::proc_bsdinfo).cast(),
            size,
        )
    };
    (result == size).then_some((
        info.pbi_ppid as libc::pid_t,
        (info.pbi_start_tvsec, info.pbi_start_tvusec),
    ))
}

#[cfg(not(unix))]
fn main() {
    // Watchdog sidecar is only required on Unix platforms; Windows uses Job Objects.
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    #[test]
    fn proc_stat_only_requires_utf8_after_process_name() {
        let mut stat = b"123 (name)\xc3) S 42".to_vec();
        for _ in 0..17 {
            stat.extend_from_slice(b" 0");
        }
        stat.extend_from_slice(b" 987");
        assert_eq!(super::parse_proc_stat(&stat), Some((42, (987, 0))));
    }
}
