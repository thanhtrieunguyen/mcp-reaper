//! High-concurrency pool checkout, idle TTL eviction, and crash-loop circuit breaker tests.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use tokio::sync::Mutex;

use mcp_reaper_core::{
    BackoffPolicy, PoolConfig, ProcessPool, ReaperError, ServerSpec, ShutdownPolicy, pid_exists,
};

#[tokio::test]
async fn test_crash_loop_circuit_breaker() {
    let config = PoolConfig {
        max_instances_per_key: 2,
        max_total_instances: 4,
        acquire_timeout: Duration::from_secs(5),
        probe_timeout: Duration::from_millis(100),
        idle_ttl: Duration::from_secs(10),
        shutdown_policy: ShutdownPolicy {
            eof_grace: Duration::from_millis(50),
            term_grace: Duration::from_millis(100),
        },
        backoff_policy: BackoffPolicy {
            base_delay: Duration::from_millis(40),
            max_delay: Duration::from_millis(320),
            max_failures: 3,
            failure_window: Duration::from_secs(30),
            circuit_cooldown: Duration::from_secs(10),
        },
    };

    let pool = ProcessPool::new(config).expect("create pool");

    #[cfg(unix)]
    let crash_spec = ServerSpec::new("sh").with_args(["-c", "exit 1"]);
    #[cfg(windows)]
    let crash_spec = ServerSpec::new("cmd").with_args(["/C", "exit 1"]);

    let mut attempt_durations = Vec::new();

    // 3 crash attempts should apply growing backoff delays and trip the circuit breaker.
    for attempt in 1..=3 {
        let start = Instant::now();
        let lease = pool
            .acquire(&crash_spec)
            .await
            .unwrap_or_else(|e| panic!("attempt {attempt} should spawn before exiting: {e}"));
        attempt_durations.push(start.elapsed());

        // Reading from the crashing binary yields ProcessExited(Some(1)).
        let err = lease.recv_message().await.expect_err("expected crash EOF");
        assert!(
            matches!(err, ReaperError::ProcessExited { .. }),
            "expected ProcessExited, got {err:?}"
        );
        // Wait briefly so OS marks process exited before LeaseGuard::drop records the failure.
        tokio::time::sleep(Duration::from_millis(20)).await;
        drop(lease);
    }

    // Attempt 2 waited >= base_delay/2 (20ms), Attempt 3 waited >= 2*base_delay/2 (40ms).
    assert!(
        attempt_durations[1] >= Duration::from_millis(18),
        "expected backoff delay on attempt 2, got {:?}",
        attempt_durations[1]
    );
    assert!(
        attempt_durations[2] >= Duration::from_millis(36),
        "expected exponential backoff delay on attempt 3, got {:?}",
        attempt_durations[2]
    );

    // Attempt 4 must be rejected immediately by the open circuit breaker.
    let err = pool
        .acquire(&crash_spec)
        .await
        .err()
        .expect("expected CircuitBreakerOpen on attempt 4");
    assert!(
        matches!(err, ReaperError::CircuitBreakerOpen { retry_after } if !retry_after.is_zero()),
        "expected CircuitBreakerOpen, got {err:?}"
    );

    let metrics = pool.metrics();
    assert!(metrics.total_failures >= 3);
    assert_eq!(metrics.circuit_breaker_rejections, 1);

    let _ = pool.shutdown_all().await;
}

#[tokio::test]
async fn test_pool_concurrency_and_idle_eviction() {
    let echo_script = r#"
import sys, json
for line in sys.stdin:
    msg = json.loads(line)
    resp = {"jsonrpc": "2.0", "id": msg["id"], "result": {"ok": True}}
    sys.stdout.write(json.dumps(resp) + "\n")
    sys.stdout.flush()
"#;

    #[cfg(windows)]
    let python_cmd = "python";
    #[cfg(not(windows))]
    let python_cmd = "python3";
    let spec = ServerSpec::new(python_cmd).with_args(["-u", "-c", echo_script]);

    let config = PoolConfig {
        max_instances_per_key: 4,
        max_total_instances: 8,
        acquire_timeout: Duration::from_secs(10),
        probe_timeout: Duration::from_millis(200),
        idle_ttl: Duration::from_millis(300),
        shutdown_policy: ShutdownPolicy {
            eof_grace: Duration::from_millis(150),
            term_grace: Duration::from_millis(200),
        },
        backoff_policy: BackoffPolicy::default(),
    };

    let pool = ProcessPool::new(config).expect("create pool");

    let in_use_pids = Arc::new(Mutex::new(HashSet::<u32>::new()));
    let all_seen_pids = Arc::new(Mutex::new(HashSet::<u32>::new()));
    let max_concurrent = Arc::new(AtomicUsize::new(0));
    let current_concurrent = Arc::new(AtomicUsize::new(0));

    let mut handles = Vec::new();
    for task_id in 0..50u64 {
        let pool = pool.clone();
        let spec = spec.clone();
        let in_use = Arc::clone(&in_use_pids);
        let all_seen = Arc::clone(&all_seen_pids);
        let max_c = Arc::clone(&max_concurrent);
        let curr_c = Arc::clone(&current_concurrent);

        handles.push(tokio::spawn(async move {
            let lease = pool.acquire(&spec).await.expect("acquire lease");
            let pid = lease.pid();

            // Verify zero double-leases and concurrency cap <= 4.
            {
                let mut set = in_use.lock().await;
                assert!(
                    set.insert(pid),
                    "DOUBLE LEASE DETECTED for PID {pid} on task {task_id}"
                );
            }
            {
                let mut seen = all_seen.lock().await;
                seen.insert(pid);
            }

            let c = curr_c.fetch_add(1, Ordering::AcqRel) + 1;
            max_c.fetch_max(c, Ordering::AcqRel);
            assert!(c <= 4, "concurrency {c} exceeded max_instances_per_key=4");

            // Execute a real JSON-RPC round-trip over the pooled process.
            let req = serde_json::json!({
                "jsonrpc": "2.0",
                "id": task_id,
                "method": "echo"
            });
            lease.send_message(&req).await.expect("send echo");
            let resp = lease.recv_message().await.expect("recv echo");
            assert_eq!(resp["id"], task_id);

            tokio::time::sleep(Duration::from_millis(10)).await;

            curr_c.fetch_sub(1, Ordering::AcqRel);
            {
                let mut set = in_use.lock().await;
                set.remove(&pid);
            }
            drop(lease);
        }));
    }

    for h in handles {
        h.await.expect("worker task panicked");
    }

    let seen_pids: Vec<u32> = all_seen_pids.lock().await.iter().copied().collect();
    assert!(
        seen_pids.len() <= 4,
        "expected at most 4 OS PIDs spawned, saw {}: {seen_pids:?}",
        seen_pids.len()
    );
    assert!(
        max_concurrent.load(Ordering::Acquire) <= 4,
        "max concurrent exceeded 4"
    );

    let m = pool.metrics();
    assert_eq!(m.active_leases, 0);
    assert!(
        m.pool_hits >= 46,
        "expected heavy pool reuse, hits={}",
        m.pool_hits
    );

    // Wait past idle_ttl (300ms) + evictor interval (~75ms) + shutdown grace.
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let alive: Vec<u32> = seen_pids
            .iter()
            .copied()
            .filter(|&p| pid_exists(p))
            .collect();
        if alive.is_empty() && pool.metrics().idle_instances == 0 {
            break;
        }
        if Instant::now() >= deadline {
            panic!(
                "Idle PIDs were not evicted/reaped after idle_ttl: alive={alive:?}, metrics={:?}",
                pool.metrics()
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    assert!(
        pool.metrics().idle_evictions >= seen_pids.len() as u64,
        "expected idle_evictions >= {}, got {}",
        seen_pids.len(),
        pool.metrics().idle_evictions
    );

    let _ = pool.shutdown_all().await;
}

#[tokio::test]
async fn test_prewarm_from_mcp_config_bounded_concurrency() {
    #[cfg(windows)]
    let python_cmd = "python";
    #[cfg(not(windows))]
    let python_cmd = "python3";

    let cfg_path = std::env::temp_dir().join(format!(
        "mcp_reaper_prewarm_{}_{}.json",
        std::process::id(),
        rand::random::<u32>()
    ));
    let payload = serde_json::json!({
        "mcpServers": {
            "alpha": {
                "command": python_cmd,
                "args": ["-u", "-c", "import sys\nfor l in sys.stdin: pass"],
                "env": { "MCP_SERVER": "alpha" }
            },
            "beta": {
                "command": python_cmd,
                "args": ["-u", "-c", "import sys\nfor l in sys.stdin: pass"],
                "env": { "MCP_SERVER": "beta" }
            },
            "disabled-one": {
                "command": python_cmd,
                "args": ["-c", "pass"],
                "disabled": true
            },
            "remote-one": {
                "type": "sse",
                "url": "https://example.com/sse"
            },
            "broken": {
                "command": "nonexistent_mcp_reaper_test_binary_xyz_999"
            }
        }
    });
    std::fs::write(&cfg_path, payload.to_string()).expect("write temp mcp.json");

    let pool = ProcessPool::new(PoolConfig {
        max_instances_per_key: 2,
        max_total_instances: 8,
        idle_ttl: Duration::from_secs(10),
        ..PoolConfig::default()
    })
    .expect("create pool");

    let report = pool
        .prewarm_from_file(&cfg_path, 2)
        .await
        .expect("prewarm should execute");
    let _ = std::fs::remove_file(&cfg_path);

    assert_eq!(report.warmed, vec!["alpha".to_string(), "beta".to_string()]);
    assert!(report.failed.contains_key("broken"));
    assert_eq!(report.failed.len(), 1);
    assert_eq!(pool.metrics().idle_instances, 2);

    let specs = mcp_reaper_core::parse_mcp_servers_json(&payload.to_string()).expect("parse json");
    let lease = pool
        .acquire(specs.get("alpha").expect("alpha spec"))
        .await
        .expect("acquire prewarmed server");
    drop(lease);
    assert!(pool.metrics().pool_hits >= 1);

    let _ = pool.shutdown_all().await;
}

#[tokio::test]
async fn pool_counts_idle_processes_against_global_capacity() {
    #[cfg(windows)]
    let python = "python";
    #[cfg(not(windows))]
    let python = "python3";
    let pool = ProcessPool::new(PoolConfig {
        max_instances_per_key: 1,
        max_total_instances: 1,
        shutdown_policy: ShutdownPolicy {
            eof_grace: Duration::from_millis(30),
            term_grace: Duration::from_millis(30),
        },
        ..PoolConfig::default()
    })
    .expect("pool");
    let spec_a =
        ServerSpec::new(python).with_args(["-u", "-c", "import time; time.sleep(60)", "a"]);
    let spec_b =
        ServerSpec::new(python).with_args(["-u", "-c", "import time; time.sleep(60)", "b"]);
    let first = pool.acquire(&spec_a).await.expect("first");
    let first_pid = first.pid();
    drop(first);
    let second = pool.acquire(&spec_b).await.expect("second");
    assert!(!pid_exists(first_pid));
    assert_eq!(
        pool.metrics().active_leases + pool.metrics().idle_instances,
        1
    );
    drop(second);
    pool.shutdown_all().await;
}

#[tokio::test]
async fn pool_does_not_reuse_different_framing_configuration() {
    use mcp_reaper_core::StdoutNoisePolicy;
    #[cfg(windows)]
    let python = "python";
    #[cfg(not(windows))]
    let python = "python3";
    let pool = ProcessPool::new(PoolConfig {
        max_instances_per_key: 1,
        max_total_instances: 2,
        ..PoolConfig::default()
    })
    .expect("pool");
    let spec =
        ServerSpec::new(python).with_args(["-u", "-c", "import sys; [None for _ in sys.stdin]"]);
    let first = pool.acquire(&spec).await.expect("first");
    let first_pid = first.pid();
    drop(first);
    let changed = spec
        .with_max_frame_bytes(123)
        .with_stderr_buffer_bytes(128)
        .with_noise_policy(StdoutNoisePolicy::Strict);
    let second = pool.acquire(&changed).await.expect("second");
    assert_ne!(first_pid, second.pid());
    drop(second);
    pool.shutdown_all().await;
}

#[tokio::test]
async fn shared_lease_allows_send_while_receiving_and_release_cancels_read() {
    use mcp_reaper_core::SharedProcessLease;
    #[cfg(windows)]
    let python = "python";
    #[cfg(not(windows))]
    let python = "python3";
    let pool = ProcessPool::new(PoolConfig::default()).expect("pool");
    let spec = ServerSpec::new(python).with_args(["-u", "-c", "import sys,json\nfor line in sys.stdin: print(json.dumps({'jsonrpc':'2.0','id':1,'result':True}),flush=True)"]);
    let lease = Arc::new(SharedProcessLease::new(
        pool.acquire(&spec).await.expect("lease"),
    ));
    let reader = {
        let lease = Arc::clone(&lease);
        tokio::spawn(async move { lease.recv_message().await })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    tokio::time::timeout(
        Duration::from_secs(2),
        lease.send_raw_line("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}"),
    )
    .await
    .expect("send timeout")
    .expect("send");
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), reader)
            .await
            .expect("read timeout")
            .expect("task")
            .expect("reply")["id"],
        1
    );
    let reader = {
        let lease = Arc::clone(&lease);
        tokio::spawn(async move { lease.recv_message().await })
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    tokio::time::timeout(Duration::from_secs(2), lease.release())
        .await
        .expect("release timeout");
    assert!(reader.await.expect("task").is_err());
    pool.shutdown_all().await;
}

#[tokio::test]
async fn idle_eviction_keeps_capacity_reserved_after_acquire_timeout() {
    let python = if cfg!(windows) { "python" } else { "python3" };
    let pool = ProcessPool::new(PoolConfig {
        max_instances_per_key: 1,
        max_total_instances: 1,
        acquire_timeout: Duration::from_millis(50),
        shutdown_policy: ShutdownPolicy {
            eof_grace: Duration::from_secs(2),
            term_grace: Duration::from_millis(20),
        },
        ..PoolConfig::default()
    })
    .expect("pool");
    let slow = ServerSpec::new(python).with_args(["-u", "-c", "import time; time.sleep(60)"]);
    let next = ServerSpec::new(python).with_args(["-u", "-c", "import sys; sys.stdin.read()"]);
    let idle = pool.acquire(&slow).await.expect("initial acquire");
    let pid = idle.pid();
    drop(idle);
    for _ in 0..2 {
        let result = tokio::time::timeout(Duration::from_secs(1), pool.acquire(&next))
            .await
            .expect("acquire should respect its deadline");
        assert!(matches!(result, Err(ReaperError::AcquireTimeout(_))));
        assert!(
            pid_exists(pid),
            "eviction should still hold the slot during EOF grace"
        );
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        while pid_exists(pid) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("eviction should finish in the background");
    drop(pool.acquire(&next).await.expect("slot is available again"));
    pool.shutdown_all().await;
}

#[tokio::test]
async fn cancelled_release_discards_interrupted_stream_without_tripping_breaker() {
    use mcp_reaper_core::SharedProcessLease;
    use std::future::ready;
    let python = if cfg!(windows) { "python" } else { "python3" };
    let pool = ProcessPool::new(PoolConfig {
        max_instances_per_key: 1,
        max_total_instances: 1,
        backoff_policy: BackoffPolicy {
            max_failures: 1,
            ..BackoffPolicy::default()
        },
        ..PoolConfig::default()
    })
    .expect("pool");
    let spec = ServerSpec::new(python).with_args(["-u", "-c", "import sys; sys.stdin.read()"]);
    let initial_pid;
    {
        let shared = SharedProcessLease::new(pool.acquire(&spec).await.expect("initial lease"));
        initial_pid = shared.pid().await.expect("pid");
        let mut read = std::pin::pin!(shared.recv_message());
        tokio::select! {
            biased;
            _ = &mut read => panic!("read should wait"),
            _ = ready(()) => {}
        }
        tokio::select! {
            biased;
            _ = shared.release() => panic!("release should wait for the reader"),
            _ = ready(()) => {}
        }
        assert!(read.await.is_err());
        // Dropping the shared lease must preserve the cancellation even though release never completed.
    }
    let replacement = pool
        .acquire(&spec)
        .await
        .expect("breaker must remain closed");
    assert_ne!(replacement.pid(), initial_pid);
    assert_eq!(pool.metrics().total_failures, 0);
    drop(replacement);
    pool.shutdown_all().await;
}

#[tokio::test]
async fn dropped_pending_io_invalidates_shared_lease() {
    use mcp_reaper_core::SharedProcessLease;
    let python = if cfg!(windows) { "python" } else { "python3" };
    let pool = ProcessPool::new(PoolConfig {
        max_instances_per_key: 1,
        max_total_instances: 1,
        shutdown_policy: ShutdownPolicy {
            eof_grace: Duration::from_millis(20),
            term_grace: Duration::from_millis(20),
        },
        ..PoolConfig::default()
    })
    .expect("pool");
    let spec = ServerSpec::new(python).with_args(["-u", "-c", "import time; time.sleep(60)"]);
    for pending_send in [false, true] {
        let lease = SharedProcessLease::new(pool.acquire(&spec).await.expect("lease"));
        let pid = lease.pid().await.expect("pid");
        let line = " ".repeat(2 * 1024 * 1024);
        let io = async {
            if pending_send {
                lease.send_raw_line(&line).await
            } else {
                lease.recv_message().await.map(|_| ())
            }
        };
        tokio::select! {
            biased;
            _ = io => panic!("operation should be pending"),
            _ = std::future::ready(()) => {}
        }
        assert!(lease.send_raw_line(" ").await.is_err());
        lease.release().await;
        let replacement = pool.acquire(&spec).await.expect("replacement");
        assert_ne!(replacement.pid(), pid);
        assert_eq!(pool.metrics().total_failures, 0);
        drop(replacement);
    }
    pool.shutdown_all().await;
}
