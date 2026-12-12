# `mcp-reaper`

Stdio MCP servers routinely leak orphan grandchild processes, deadlock on full `stderr` pipes, and burn hundreds of milliseconds on cold spawns.
`mcp-reaper` is a zero-leak **Stdio MCP Process Supervisor, Orphan Reaper, and Connection Pool** written in Rust (`mcp-reaper-core`) with prebuilt native bindings for **Node.js / TypeScript** (`@mcp-reaper/core`) and **Python** (`mcp-reaper`).
Zero local Rust toolchain required for npm or PyPI installs.

---

## Leak vs Reaper Comparison

Measured with [`examples/leak_comparison/demo_node.mjs`](examples/leak_comparison/demo_node.mjs) (killing the Node.js MCP host with `SIGKILL` while a detached grandchild is running):

| Transport | Host Crash (`SIGKILL`) | Surviving Orphans | Memory Leaked (RSS) |
|---|---|---|---|
| `StdioClientTransport` (`@modelcontextprotocol/sdk`) | Parent dies abruptly | 1+ detached grandchildren survive | ~37,196 KiB (36.3 MiB) |
| `SupervisedStdioTransport` (`@mcp-reaper/core`) | Kernel / watchdog reaps full tree | **0** | **0 KiB** |

## Benchmark: Cold Spawn vs Pooled Checkout

Measured via `cargo bench -p mcp-reaper-benchmarks --bench pool_vs_spawn` (Windows x86_64, Python MCP echo server, 20 samples):

| Mode | Latency (median) | Range | Speedup |
|---|---|---|---|
| `cold_spawn_per_turn` | **117.15 ms** | 109.03 ms – 127.46 ms | 1x |
| `pooled_checkout_reuse` | **215.93 µs** | 207.94 µs – 223.81 µs | **~542x** |

---

## Drop-In Usage

### TypeScript / Node.js (`@mcp-reaper/core`)

```typescript
import { SupervisedStdioTransport } from "@mcp-reaper/core";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";

const transport = new SupervisedStdioTransport({ command: "npx", args: ["-y", "@modelcontextprotocol/server-filesystem", "/tmp"] });
await new Client({ name: "agent", version: "1.0.0" }).connect(transport);
```

### Python (`mcp-reaper`)

```python
from mcp import ClientSession
from mcp_reaper import ServerSpec, supervised_stdio_client

async with supervised_stdio_client(ServerSpec(command="uvx", args=["mcp-server-git"])) as (read_stream, write_stream):
    async with ClientSession(read_stream, write_stream) as session:
        await session.initialize()
```

### Rust (`mcp-reaper-core`)

```rust
let pool = ProcessPool::new(PoolConfig::default())?;
let lease = pool.acquire(&ServerSpec::new("npx").with_args(["-y", "@modelcontextprotocol/server-filesystem", "/tmp"])).await?;
```

---

## Architecture: Cross-Platform Containment

```text
+-----------------------------------------------------------------------------+
| Host Process (Node.js / Python / Rust)                                      |
|  - ProcessPool (SHA-256 keyed, semaphore caps, idle TTL, circuit breaker)   |
|  - Bounded NDJSON framing (16 MiB max) + 64 KiB stderr ring-buffer drain    |
+-----------------------------------------------------------------------------+
        |                       |                       |
        v (Linux)               v (macOS)               v (Windows)
+-------------------+   +-------------------+   +-----------------------------+
| reaper-spawner    |   | setpgid(0, 0)     |   | CreateJobObjectW            |
| setpgid(0, 0)     |   | pipe + fcntl      |   | KILL_ON_JOB_CLOSE           |
| PR_SET_PDEATHSIG  |   |   FD_CLOEXEC lock |   | CREATE_SUSPENDED            |
| pipe2(O_CLOEXEC)  |   | Async-signal-safe |   | STARTUPINFOEXW +            |
| Async-signal-safe |   |   fork() watchdog |   |   PROC_THREAD_ATTRIBUTE_    |
|   fork() watchdog |   |   (SIGTERM->KILL) |   |   HANDLE_LIST whitelist     |
| close_range() +   |   | libproc           |   | AssignProcessToJobObject -> |
| /proc tree sweep  |   |   pbi_start_tvsec |   | ResumeThread                |
+-------------------+   +-------------------+   +-----------------------------+
```

---

## Verification

```bash
# 1. Lint & cross-platform compile checks
cargo clippy --workspace --all-targets -- -D warnings
cargo check -p mcp-reaper-core --target aarch64-apple-darwin
cargo check -p mcp-reaper-core --target x86_64-pc-windows-msvc

# 2. Zero-external-binary unit + chaos + SIGKILL orphan suite
cargo test -p mcp-reaper-core

# 3. Node.js TypeScript check, smoke, E2E, and leak comparison
cd bindings/node && npm test && npm run typecheck && npm run test:e2e
node examples/leak_comparison/demo_node.mjs

# 4. Python abi3 wheel + official MCP SDK E2E
cd bindings/python && maturin build --release && pytest -v tests/test_e2e_official_sdk.py
```

## License

Dual-licensed under **MIT OR Apache-2.0**.
