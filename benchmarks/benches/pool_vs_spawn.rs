use std::time::Duration;

use criterion::{Criterion, criterion_group, criterion_main};
use mcp_reaper_core::{ManagedProcess, PoolConfig, ProcessPool, ServerSpec, ShutdownPolicy};

const ECHO_SCRIPT: &str = r#"
import sys, json
for line in sys.stdin:
    msg = json.loads(line)
    resp = {"jsonrpc": "2.0", "id": msg["id"], "result": {"ok": True}}
    sys.stdout.write(json.dumps(resp) + "\n")
    sys.stdout.flush()
"#;

fn bench_cold_spawn_vs_pooled_checkout(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("build benchmark runtime");

    #[cfg(windows)]
    let python_cmd = "python";
    #[cfg(not(windows))]
    let python_cmd = "python3";
    let spec = ServerSpec::new(python_cmd).with_args(["-u", "-c", ECHO_SCRIPT]);
    let req = serde_json::json!({"jsonrpc": "2.0", "id": 1, "method": "ping"});

    let pool = rt.block_on(async {
        let p = ProcessPool::new(PoolConfig {
            max_instances_per_key: 4,
            max_total_instances: 8,
            idle_ttl: Duration::from_secs(60),
            ..PoolConfig::default()
        })
        .expect("create pool");
        // Warm up 1 pooled instance before benchmarking checkout.
        let lease = p.acquire(&spec).await.expect("warmup acquire");
        lease.send_message(&req).await.expect("warmup send");
        let _ = lease.recv_message().await.expect("warmup recv");
        drop(lease);
        p
    });

    let mut group = c.benchmark_group("mcp_stdio_rpc_roundtrip");
    group.sample_size(20);

    group.bench_function("cold_spawn_per_turn", |b| {
        b.to_async(&rt).iter(|| async {
            let proc = ManagedProcess::spawn(&spec, ShutdownPolicy::default())
                .await
                .expect("cold spawn");
            proc.send_message(&req).await.expect("send");
            let _ = proc.recv_message().await.expect("recv");
            let _ = proc.shutdown().await;
        });
    });

    group.bench_function("pooled_checkout_reuse", |b| {
        b.to_async(&rt).iter(|| async {
            let lease = pool.acquire(&spec).await.expect("pool acquire");
            lease.send_message(&req).await.expect("send");
            let _ = lease.recv_message().await.expect("recv");
            drop(lease);
        });
    });

    group.finish();

    rt.block_on(async {
        let _ = pool.shutdown_all().await;
    });
}

criterion_group!(benches, bench_cold_spawn_vs_pooled_checkout);
criterion_main!(benches);
