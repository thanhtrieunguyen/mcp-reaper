//! Chaos tests verifying zero orphan or zombie processes on graceful shutdown
//! AND on abrupt parent crash (`SIGKILL` / `TerminateProcess`).

use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use mcp_reaper_core::{ManagedProcess, ServerSpec, ShutdownPolicy, pid_exists};

async fn assert_pids_dead_within(pids: &[u32], timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
        let alive: Vec<u32> = pids.iter().copied().filter(|&p| pid_exists(p)).collect();
        if alive.is_empty() {
            return;
        }
        if Instant::now() >= deadline {
            panic!("Orphan PIDs still alive after {timeout:?}: {alive:?}");
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test]
async fn test_grandchild_tree_cleanup() {
    #[cfg(unix)]
    let spec = ServerSpec::new("sh").with_args([
        "-c",
        "sleep 60 & g1=$!; sleep 60 & g2=$!; \
         printf '{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"child\":%d,\"g1\":%d,\"g2\":%d}}\\n' $$ $g1 $g2; \
         wait",
    ]);

    #[cfg(windows)]
    let spec = ServerSpec::new("powershell").with_args([
        "-NoProfile",
        "-Command",
        "$g1 = Start-Process -FilePath powershell -ArgumentList '-NoProfile','-Command','Start-Sleep -Seconds 60' -PassThru; \
         $g2 = Start-Process -FilePath powershell -ArgumentList '-NoProfile','-Command','Start-Sleep -Seconds 60' -PassThru; \
         $obj = @{ jsonrpc='2.0'; id=1; result=@{ child=$PID; g1=$g1.Id; g2=$g2.Id } }; \
         [Console]::WriteLine(($obj | ConvertTo-Json -Compress)); \
         Start-Sleep -Seconds 60",
    ]);

    let policy = ShutdownPolicy {
        eof_grace: Duration::from_millis(100),
        term_grace: Duration::from_millis(150),
    };

    let proc = ManagedProcess::spawn(&spec, policy)
        .await
        .expect("spawn wrapper");

    let msg = tokio::time::timeout(Duration::from_secs(15), proc.recv_message())
        .await
        .expect("recv timeout")
        .expect("recv pids json");

    let child_pid = msg["result"]["child"].as_u64().expect("child pid") as u32;
    let g1_pid = msg["result"]["g1"].as_u64().expect("g1 pid") as u32;
    let g2_pid = msg["result"]["g2"].as_u64().expect("g2 pid") as u32;

    assert!(pid_exists(child_pid), "child must be alive before shutdown");
    assert!(
        pid_exists(g1_pid),
        "grandchild 1 must be alive before shutdown"
    );
    assert!(
        pid_exists(g2_pid),
        "grandchild 2 must be alive before shutdown"
    );

    let _report = proc.shutdown().await;

    assert_pids_dead_within(&[child_pid, g1_pid, g2_pid], Duration::from_millis(500)).await;
}

#[tokio::test]
async fn test_parent_sigkill_zero_orphans() {
    let harness_bin = env!("CARGO_BIN_EXE_reaper-sigkill-harness");

    let mut harness = Command::new(harness_bin)
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn sigkill harness");

    let stdout = harness.stdout.take().expect("harness stdout");
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    reader.read_line(&mut line).expect("read harness line");

    let info: serde_json::Value =
        serde_json::from_str(line.trim()).expect("parse harness pids JSON");
    let supervisor_pid = info["supervisor_pid"].as_u64().expect("supervisor_pid") as u32;
    let child_pid = info["child_pid"].as_u64().expect("child_pid") as u32;
    let grandchild_pid = info["grandchild_pid"].as_u64().expect("grandchild_pid") as u32;

    assert!(pid_exists(supervisor_pid), "supervisor must be alive");
    assert!(pid_exists(child_pid), "child must be alive");
    assert!(pid_exists(grandchild_pid), "grandchild must be alive");

    // Hard non-catchable kill of the supervisor process (SIGKILL on Unix / TerminateProcess on Windows).
    #[cfg(unix)]
    {
        // SAFETY: `supervisor_pid` is our own test harness child process.
        let rc = unsafe { libc::kill(supervisor_pid as libc::pid_t, libc::SIGKILL) };
        assert_eq!(rc, 0, "SIGKILL to supervisor failed");
    }
    #[cfg(windows)]
    {
        harness.kill().expect("TerminateProcess on harness");
    }

    let _ = harness.wait();

    // Poll up to 2000ms and assert both child_pid and grandchild_pid are completely dead.
    assert_pids_dead_within(&[child_pid, grandchild_pid], Duration::from_millis(2000)).await;
}

#[tokio::test]
async fn test_sigkill_without_watchdog_binary() {
    let harness_src = std::path::Path::new(env!("CARGO_BIN_EXE_reaper-sigkill-harness"));
    let tmp_dir = std::env::temp_dir().join(format!(
        "mcp-reaper-no-wd-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    std::fs::create_dir_all(&tmp_dir).expect("create isolated temp dir");

    let exe_name = harness_src
        .file_name()
        .expect("harness executable file name");
    let isolated_harness = tmp_dir.join(exe_name);
    std::fs::copy(harness_src, &isolated_harness).expect("copy sigkill harness");

    let mut cmd = Command::new(&isolated_harness);
    cmd.env_remove("MCP_REAPER_WATCHDOG_PATH")
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());
    #[cfg(unix)]
    {
        cmd.env("PATH", "/usr/bin:/bin");
    }

    let mut harness = cmd.spawn().expect("spawn isolated sigkill harness");

    let stdout = harness.stdout.take().expect("harness stdout");
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    reader.read_line(&mut line).expect("read harness line");

    let info: serde_json::Value =
        serde_json::from_str(line.trim()).expect("parse harness pids JSON");
    let supervisor_pid = info["supervisor_pid"].as_u64().expect("supervisor_pid") as u32;
    let child_pid = info["child_pid"].as_u64().expect("child_pid") as u32;
    let grandchild_pid = info["grandchild_pid"].as_u64().expect("grandchild_pid") as u32;

    assert!(pid_exists(supervisor_pid), "supervisor must be alive");
    assert!(pid_exists(child_pid), "child must be alive");
    assert!(pid_exists(grandchild_pid), "grandchild must be alive");

    #[cfg(unix)]
    {
        // SAFETY: `supervisor_pid` is our own isolated test harness child process.
        let rc = unsafe { libc::kill(supervisor_pid as libc::pid_t, libc::SIGKILL) };
        assert_eq!(rc, 0, "SIGKILL to isolated supervisor failed");
    }
    #[cfg(windows)]
    {
        harness
            .kill()
            .expect("TerminateProcess on isolated harness");
    }

    let _ = harness.wait();
    assert_pids_dead_within(&[child_pid, grandchild_pid], Duration::from_millis(2000)).await;
    let _ = std::fs::remove_dir_all(&tmp_dir);
}
