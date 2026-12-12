//! Compiled helper binary for `test_parent_sigkill_zero_orphans`.
//! Spawns a `ManagedProcess` that forks a grandchild, prints
//! `{"supervisor_pid":...,"child_pid":...,"grandchild_pid":...}` to stdout,
//! and sleeps until killed by the test runner with SIGKILL / TerminateProcess.

use std::io::Write;
use std::time::Duration;

use mcp_reaper_core::{ManagedProcess, ServerSpec, ShutdownPolicy};

#[tokio::main]
async fn main() {
    #[cfg(unix)]
    let spec = ServerSpec::new("sh").with_args([
        "-c",
        "sleep 60 & g=$!; printf '{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"child\":%d,\"grandchild\":%d}}\\n' $$ $g; wait",
    ]);

    #[cfg(windows)]
    let spec = ServerSpec::new("powershell").with_args([
        "-NoProfile",
        "-Command",
        "$g = Start-Process -FilePath powershell -ArgumentList '-NoProfile','-Command','Start-Sleep -Seconds 60' -PassThru; \
         $obj = @{ jsonrpc='2.0'; id=1; result=@{ child=$PID; grandchild=$g.Id } }; \
         [Console]::WriteLine(($obj | ConvertTo-Json -Compress)); \
         Start-Sleep -Seconds 60",
    ]);

    let policy = ShutdownPolicy {
        eof_grace: Duration::from_millis(100),
        term_grace: Duration::from_millis(200),
    };

    let proc = match ManagedProcess::spawn(&spec, policy).await {
        Ok(p) => p,
        Err(e) => {
            eprintln!("harness spawn failed: {e}");
            std::process::exit(1);
        }
    };

    let msg = match tokio::time::timeout(Duration::from_secs(15), proc.recv_message()).await {
        Ok(Ok(v)) => v,
        other => {
            eprintln!("harness recv failed: {other:?}");
            std::process::exit(1);
        }
    };

    let supervisor_pid = std::process::id();
    let child_pid = msg["result"]["child"].as_u64().unwrap_or(proc.pid() as u64);
    let grandchild_pid = msg["result"]["grandchild"].as_u64().unwrap_or(0);

    println!(
        "{{\"supervisor_pid\":{supervisor_pid},\"child_pid\":{child_pid},\"grandchild_pid\":{grandchild_pid}}}"
    );
    let _ = std::io::stdout().flush();

    // Wait indefinitely until the test runner sends hard SIGKILL / TerminateProcess.
    tokio::time::sleep(Duration::from_secs(60)).await;
    let _ = proc.shutdown().await;
}
