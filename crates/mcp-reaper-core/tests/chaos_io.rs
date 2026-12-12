//! Chaos I/O tests:
//! - 10 MiB stderr flood while echoing 100 JSON-RPC messages (zero deadlock, bounded ring buffer).
//! - Stdout non-JSON noise dropping (`LogAndDrop`) and oversized frame rejection (`FrameTooLarge`).

use std::time::Duration;

use mcp_reaper_core::{ManagedProcess, ReaperError, ServerSpec, ShutdownPolicy, StdoutNoisePolicy};

#[cfg(windows)]
const PYTHON_CMD: &str = "python";
#[cfg(not(windows))]
const PYTHON_CMD: &str = "python3";

#[tokio::test]
async fn test_stderr_flood_no_deadlock() {
    let script = r#"
import sys, json, threading

def flood():
    chunk = b"E" * 65536
    # Write 10 MiB continuously to stderr
    for _ in range(160):
        sys.stderr.buffer.write(chunk)
        sys.stderr.buffer.flush()

t = threading.Thread(target=flood, daemon=True)
t.start()

for line in sys.stdin:
    msg = json.loads(line)
    resp = {"jsonrpc": "2.0", "id": msg["id"], "result": {"echo": msg["id"]}}
    sys.stdout.write(json.dumps(resp) + "\n")
    sys.stdout.flush()

t.join()
"#;

    let stderr_cap = 32 * 1024;
    let spec = ServerSpec::new(PYTHON_CMD)
        .with_args(["-u", "-c", script])
        .with_stderr_buffer_bytes(stderr_cap);

    let proc = ManagedProcess::spawn(&spec, ShutdownPolicy::default())
        .await
        .expect("spawn stderr flood mock server");

    for i in 1..=100 {
        let req = serde_json::json!({
            "jsonrpc": "2.0",
            "id": i,
            "method": "ping"
        });
        tokio::time::timeout(Duration::from_secs(5), proc.send_message(&req))
            .await
            .expect("send timeout")
            .expect("send failed");

        let resp = tokio::time::timeout(Duration::from_secs(5), proc.recv_message())
            .await
            .expect("recv timeout (possible stderr deadlock!)")
            .expect("recv failed");

        assert_eq!(resp["id"], i);
        assert_eq!(resp["result"]["echo"], i);
    }

    // Give the stderr pump a moment to finish draining remaining bytes.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let tail = proc.stderr_tail();
    assert!(
        tail.len() <= stderr_cap,
        "stderr tail {} exceeded cap {}",
        tail.len(),
        stderr_cap
    );
    assert!(
        !tail.is_empty(),
        "expected drained stderr bytes in ring buffer"
    );

    let _ = proc.shutdown().await;
}

#[tokio::test]
async fn test_stdout_noise_and_oversized_frame() {
    let noise_script = r#"
import sys
sys.stdout.write("Server ready\n")
sys.stdout.write("DEBUG: loading plugins...\n")
sys.stdout.write('{"jsonrpc":"2.0","id":7,"result":{"ok":true}}\n')
sys.stdout.flush()
"#;
    let noise_spec = ServerSpec::new(PYTHON_CMD)
        .with_args(["-u", "-c", noise_script])
        .with_noise_policy(StdoutNoisePolicy::LogAndDrop);

    let proc = ManagedProcess::spawn(&noise_spec, ShutdownPolicy::default())
        .await
        .expect("spawn noise server");

    let msg = tokio::time::timeout(Duration::from_secs(5), proc.recv_message())
        .await
        .expect("recv timeout")
        .expect("expected valid JSON-RPC frame after noise");
    assert_eq!(msg["id"], 7);
    assert_eq!(msg["result"]["ok"], true);
    assert_eq!(proc.dropped_noise_count(), 2);
    let _ = proc.shutdown().await;

    let limit = 4096usize;
    let oversized_script = r#"
import sys
sys.stdout.write('{"jsonrpc":"2.0","id":1,"result":{"blob":"' + ('A' * 32768) + '"}}\n')
sys.stdout.flush()
"#;
    let oversized_spec = ServerSpec::new(PYTHON_CMD)
        .with_args(["-u", "-c", oversized_script])
        .with_max_frame_bytes(limit)
        .with_noise_policy(StdoutNoisePolicy::LogAndDrop);

    let proc2 = ManagedProcess::spawn(&oversized_spec, ShutdownPolicy::default())
        .await
        .expect("spawn oversized server");

    let err = tokio::time::timeout(Duration::from_secs(5), proc2.recv_message())
        .await
        .expect("recv timeout")
        .expect_err("expected FrameTooLarge error");

    assert!(
        matches!(err, ReaperError::FrameTooLarge { limit: l } if l == limit),
        "expected FrameTooLarge({limit}), got {err:?}"
    );
    let _ = proc2.shutdown().await;
}

#[tokio::test]
async fn shutdown_cancels_a_pending_stdin_write() {
    let spec = ServerSpec::new(PYTHON_CMD).with_args(["-u", "-c", "import time; time.sleep(60)"]);
    let proc = ManagedProcess::spawn(
        &spec,
        ShutdownPolicy {
            eof_grace: Duration::from_millis(50),
            term_grace: Duration::from_millis(50),
        },
    )
    .await
    .expect("spawn");
    let line = " ".repeat(2 * 1024 * 1024);
    let mut write = std::pin::pin!(proc.send_raw_line(&line));
    tokio::select! {
        biased;
        _ = &mut write => panic!("write should wait on the pipe"),
        _ = std::future::ready(()) => {}
    }
    let (send, _) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(&mut write, proc.shutdown())
    })
    .await
    .expect("shutdown must complete even if stdin is backlogged");
    assert!(matches!(send, Err(ReaperError::ProcessExited { .. })));
    assert!(!proc.is_alive());
}
