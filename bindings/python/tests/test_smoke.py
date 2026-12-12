import asyncio
import json
import os
import sys

from mcp_reaper import ProcessPool, ServerSpec, ShutdownPolicy, supervised_stdio_client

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

    # Process must be completely dead after context manager exits
    try:
        os.kill(child_pid, 0)
        raise AssertionError(f"PID {child_pid} survived context manager exit")
    except (ProcessLookupError, OSError):
        pass

    # ProcessPool smoke test
    pool = ProcessPool(max_instances_per_key=2, idle_ttl_ms=2000)
    async with pool.lease(spec) as lease:
        await asyncio.to_thread(
            lease.send_line, json.dumps({"jsonrpc": "2.0", "id": 11, "method": "ping"})
        )
        raw = await asyncio.to_thread(lease.recv_line)
        assert raw is not None
        assert json.loads(raw)["id"] == 11
    await pool.shutdown_all()

    print("Python mcp_reaper smoke test PASSED")


if __name__ == "__main__":
    asyncio.run(main())
