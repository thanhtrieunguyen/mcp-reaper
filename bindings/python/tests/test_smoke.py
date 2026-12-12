import asyncio
import json
import os
import sys
import tempfile
from pathlib import Path

from mcp_reaper import (
    ProcessPool,
    ServerSpec,
    ShutdownPolicy,
    load_mcp_servers_config,
    supervised_stdio_client,
)

ECHO_SCRIPT = """
import sys, json
sys.stdout.write("Server ready (noise)\\n")
sys.stderr.write("python mcp stderr ready\\n")
sys.stdout.flush()
sys.stderr.flush()
for line in sys.stdin:
    msg = json.loads(line)
    resp = {"jsonrpc": "2.0", "id": msg["id"], "result": {"echo": msg["id"]}}
    sys.stdout.write(json.dumps(resp) + "\\n")
    sys.stdout.flush()
"""


async def main() -> None:
    spec = ServerSpec(
        command=sys.executable,
        args=["-u", "-c", ECHO_SCRIPT],
        noise_policy="log_and_drop",
    )

    child_pid = 0
    async with supervised_stdio_client(
        spec, ShutdownPolicy(eof_grace_ms=200, term_grace_ms=300)
    ) as (read_stream, write_stream):
        child_pid = read_stream.pid
        assert child_pid > 0
        await write_stream.send({"jsonrpc": "2.0", "id": 7, "method": "ping"})
        reply = await read_stream.receive()
        assert reply is not None
        assert reply["id"] == 7
        assert reply["result"]["echo"] == 7
        for _ in range(20):
            if "python mcp stderr ready" in read_stream.stderr_tail():
                break
            await asyncio.sleep(0.01)
        assert "python mcp stderr ready" in read_stream.stderr_tail()

    try:
        os.kill(child_pid, 0)
        raise AssertionError(f"PID {child_pid} survived context manager exit")
    except (ProcessLookupError, OSError):
        pass

    pool = ProcessPool(max_instances_per_key=2, idle_ttl_ms=2000)
    async with pool.lease(spec) as lease:
        await asyncio.to_thread(
            lease.send_line, json.dumps({"jsonrpc": "2.0", "id": 11, "method": "ping"})
        )
        raw = await asyncio.to_thread(lease.recv_line)
        assert raw is not None
        assert json.loads(raw)["id"] == 11

    async with pool.lease(spec) as lease:
        pending = asyncio.create_task(asyncio.to_thread(lease.recv_line))
        await asyncio.sleep(0.05)
        await asyncio.wait_for(
            asyncio.to_thread(lease.send_line, json.dumps({"jsonrpc": "2.0", "id": 12, "method": "ping"})),
            timeout=3,
        )
        raw = await asyncio.wait_for(pending, timeout=3)
        assert raw is not None and json.loads(raw)["id"] == 12
        pending = asyncio.create_task(asyncio.to_thread(lease.recv_line))
        await asyncio.sleep(0.05)
        await asyncio.wait_for(asyncio.to_thread(lease.release), timeout=3)
        try:
            await asyncio.wait_for(pending, timeout=3)
        except RuntimeError:
            pass
        else:
            raise AssertionError("releasing a pending read should cancel it")

    with tempfile.NamedTemporaryFile(
        mode="w", suffix=".json", encoding="utf-8", delete=False
    ) as tmp:
        json.dump(
            {
                "mcpServers": {
                    "echo": {"command": sys.executable, "args": ["-u", "-c", ECHO_SCRIPT]},
                    "skipped": {"command": sys.executable, "disabled": True},
                }
            },
            tmp,
        )
        cfg_path = Path(tmp.name)
    try:
        parsed = load_mcp_servers_config(cfg_path)
        assert list(parsed.keys()) == ["echo"]
        report = await pool.prewarm_from_config(cfg_path, max_concurrency=2)
        assert report.warmed == ["echo"]
        assert report.failed == {}
    finally:
        cfg_path.unlink(missing_ok=True)

    await pool.shutdown_all()

    print("Python mcp_reaper smoke test PASSED")


if __name__ == "__main__":
    asyncio.run(main())
