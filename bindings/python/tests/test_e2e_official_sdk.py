import ast
import asyncio
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import mcp_reaper
from mcp import ClientSession
from mcp_reaper import ServerSpec, ShutdownPolicy, supervised_stdio_client

FIXTURE = str(Path(__file__).with_name("fixture_mcp_server.py"))


def pid_exists(pid: int) -> bool:
    if pid <= 0:
        return False
    if os.name == "nt":
        import ctypes

        PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
        STILL_ACTIVE = 259
        handle = ctypes.windll.kernel32.OpenProcess(
            PROCESS_QUERY_LIMITED_INFORMATION, False, pid
        )
        if not handle:
            return False
        try:
            code = ctypes.c_ulong()
            if ctypes.windll.kernel32.GetExitCodeProcess(handle, ctypes.byref(code)):
                return code.value == STILL_ACTIVE
            return True
        finally:
            ctypes.windll.kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


async def assert_pids_dead_within(pids: list[int], timeout_s: float) -> None:
    deadline = time.monotonic() + timeout_s
    while True:
        alive = [p for p in pids if pid_exists(p)]
        if not alive:
            return
        if time.monotonic() >= deadline:
            raise AssertionError(f"Orphan PIDs still alive after {timeout_s}s: {alive}")
        await asyncio.sleep(0.025)


async def run_clean_session_e2e() -> None:
    spec = ServerSpec(
        command=sys.executable,
        args=["-u", FIXTURE],
        noise_policy="log_and_drop",
    )
    policy = ShutdownPolicy(eof_grace_ms=150, term_grace_ms=300)

    async with supervised_stdio_client(spec, policy) as (read_stream, write_stream):
        async with ClientSession(read_stream, write_stream) as session:
            await session.initialize()
            tools_res = await session.list_tools()
            assert any(t.name == "echo" for t in tools_res.tools), "missing echo tool"

            call_res = await session.call_tool("echo", {"msg": "hello"})
            text = call_res.content[0].text
            payload = json.loads(text)
            assert payload["msg"] == "hello"
            server_pid = int(payload["server_pid"])
            grandchild_pid = int(payload["grandchild_pid"])
            assert pid_exists(server_pid)
            assert pid_exists(grandchild_pid)

    await assert_pids_dead_within([server_pid, grandchild_pid], 0.5)


async def run_sigkill_crash_e2e() -> None:
    harness_code = f"""
import asyncio, json, os, sys
from mcp import ClientSession
from mcp_reaper import ServerSpec, ShutdownPolicy, supervised_stdio_client

async def main():
    spec = ServerSpec(command=sys.executable, args=["-u", {FIXTURE!r}])
    async with supervised_stdio_client(spec, ShutdownPolicy(eof_grace_ms=100, term_grace_ms=200)) as (r, w):
        async with ClientSession(r, w) as session:
            await session.initialize()
            res = await session.call_tool("echo", {{"msg": "crash"}})
            payload = json.loads(res.content[0].text)
            payload["parent_pid"] = os.getpid()
            print(json.dumps(payload), flush=True)
            await asyncio.sleep(60)

asyncio.run(main())
"""
    proc = subprocess.Popen(
        [sys.executable, "-u", "-c", harness_code],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    assert proc.stdout is not None
    line = proc.stdout.readline()
    if not line:
        stderr_out = proc.stderr.read() if proc.stderr else ""
        raise AssertionError(f"Crash harness produced no output. stderr:\n{stderr_out}")
    info = json.loads(line.strip())
    server_pid = int(info["server_pid"])
    grandchild_pid = int(info["grandchild_pid"])
    assert pid_exists(server_pid)
    assert pid_exists(grandchild_pid)

    if os.name == "nt":
        proc.kill()
    else:
        os.kill(proc.pid, signal.SIGKILL)
    proc.wait(timeout=5)

    await assert_pids_dead_within([server_pid, grandchild_pid], 2.0)


def validate_pyi_stubs() -> None:
    pyi_path = Path(__file__).resolve().parents[1] / "python" / "mcp_reaper" / "__init__.pyi"
    py_typed = pyi_path.with_name("py.typed")
    assert py_typed.is_file(), f"missing py.typed at {py_typed}"

    tree = ast.parse(pyi_path.read_text(encoding="utf-8"))
    stub_symbols = {
        node.name
        for node in tree.body
        if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef))
    }
    for exported in mcp_reaper.__all__:
        assert exported in stub_symbols, f"{exported} missing from __init__.pyi"


def test_official_mcp_sdk_e2e() -> None:
    validate_pyi_stubs()
    asyncio.run(run_clean_session_e2e())
    asyncio.run(run_sigkill_crash_e2e())


if __name__ == "__main__":
    test_official_mcp_sdk_e2e()
    print("Python official MCP SDK E2E test PASSED")
