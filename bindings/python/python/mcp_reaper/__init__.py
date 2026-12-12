"""Python bindings for `mcp-reaper` — drop-in zero-leak Stdio MCP process supervisor."""

from __future__ import annotations

import asyncio
import json
import os
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, AsyncIterator, Dict, List, Optional, Tuple, Union

from mcp_reaper._native import (
    NativeManagedProcess,
    NativeProcessLease,
    NativeProcessPool,
    parse_mcp_servers_config as _native_parse_mcp_servers_config,
)


@dataclass
class ShutdownPolicy:
    eof_grace_ms: int = 1000
    term_grace_ms: int = 3000


@dataclass
class ServerSpec:
    command: str
    args: List[str] = field(default_factory=list)
    env: Dict[str, str] = field(default_factory=dict)
    inherit_env: bool = True
    cwd: Optional[str] = None
    max_frame_bytes: int = 16 * 1024 * 1024
    stderr_buffer_bytes: int = 64 * 1024
    noise_policy: str = "log_and_drop"


@dataclass
class PrewarmReport:
    warmed: List[str] = field(default_factory=list)
    failed: Dict[str, str] = field(default_factory=dict)


def parse_mcp_servers_config(raw_json: str) -> Dict[str, ServerSpec]:
    """Parse a `claude_desktop_config.json` / `mcp.json` payload into `ServerSpec` objects."""
    raw = _native_parse_mcp_servers_config(raw_json)
    return {
        name: ServerSpec(command=cmd, args=args, env=env, cwd=cwd)
        for name, (cmd, args, env, cwd) in raw.items()
    }


def load_mcp_servers_config(path: Union[str, os.PathLike[str]]) -> Dict[str, ServerSpec]:
    """Load and parse a `claude_desktop_config.json` / `mcp.json` file from disk."""
    raw_json = Path(path).read_text(encoding="utf-8")
    return parse_mcp_servers_config(raw_json)


class SupervisedReadStream:
    """Async read stream yielding parsed JSON-RPC 2.0 messages (mirrors mcp stdio read_stream)."""

    def __init__(self, proc: NativeManagedProcess) -> None:
        self._proc = proc
        self._closed = False

    async def receive(self) -> Optional[Dict[str, Any]]:
        if self._closed:
            return None
        line = await asyncio.to_thread(self._proc.recv_line)
        if line is None:
            return None
        return json.loads(line)

    def __aiter__(self) -> AsyncIterator[Any]:
        return self._iter()

    async def _iter(self) -> AsyncIterator[Any]:
        session_msg_cls = None
        validate_msg = None
        try:
            from mcp.shared.message import SessionMessage  # type: ignore[import-not-found]
            import mcp.types as mcp_types  # type: ignore[import-not-found]

            session_msg_cls = SessionMessage
            adapter = getattr(mcp_types, "jsonrpc_message_adapter", None)
            if adapter is not None:
                validate_msg = lambda data: adapter.validate_python(data, by_name=False)  # noqa: E731
            else:
                validate_msg = mcp_types.JSONRPCMessage.model_validate
        except ImportError:
            pass

        while not self._closed:
            msg = await self.receive()
            if msg is None:
                break
            if session_msg_cls is not None and validate_msg is not None:
                try:
                    yield session_msg_cls(message=validate_msg(msg))
                except Exception as exc:  # noqa: BLE001
                    yield exc
            else:
                yield msg

    def close(self) -> None:
        self._closed = True

    async def aclose(self) -> None:
        self._closed = True

    async def __aenter__(self) -> SupervisedReadStream:
        return self

    async def __aexit__(self, *_args: Any) -> None:
        await self.aclose()

    @property
    def pid(self) -> int:
        return self._proc.pid

    def stderr_tail(self) -> str:
        return self._proc.stderr_tail()


class SupervisedWriteStream:
    """Async write stream sending JSON-RPC 2.0 messages (mirrors mcp stdio write_stream)."""

    def __init__(self, proc: NativeManagedProcess) -> None:
        self._proc = proc
        self._closed = False

    async def send(self, message: Any) -> None:
        if self._closed:
            raise RuntimeError("SupervisedWriteStream is closed")
        inner = getattr(message, "message", None)
        if inner is not None and hasattr(inner, "model_dump_json"):
            payload = inner.model_dump_json(by_alias=True, exclude_none=True)
        elif hasattr(message, "model_dump_json"):
            payload = message.model_dump_json(by_alias=True, exclude_none=True)
        elif isinstance(message, str):
            payload = message
        else:
            payload = json.dumps(message)
        await asyncio.to_thread(self._proc.send_line, payload)

    def close(self) -> None:
        self._closed = True

    async def aclose(self) -> None:
        self._closed = True

    async def __aenter__(self) -> SupervisedWriteStream:
        return self

    async def __aexit__(self, *_args: Any) -> None:
        await self.aclose()


@asynccontextmanager
async def supervised_stdio_client(
    spec: ServerSpec,
    shutdown_policy: Optional[ShutdownPolicy] = None,
) -> AsyncIterator[Tuple[SupervisedReadStream, SupervisedWriteStream]]:
    """Drop-in async context manager mirroring `mcp.client.stdio.stdio_client`.

    Guarantees full OS process-tree termination on exit, cancellation, or abrupt host crash.
    """
    policy = shutdown_policy or ShutdownPolicy()
    proc = await asyncio.to_thread(
        NativeManagedProcess.spawn,
        spec.command,
        list(spec.args),
        dict(spec.env),
        spec.inherit_env,
        spec.cwd,
        spec.max_frame_bytes,
        spec.stderr_buffer_bytes,
        spec.noise_policy,
        policy.eof_grace_ms,
        policy.term_grace_ms,
    )
    read_stream = SupervisedReadStream(proc)
    write_stream = SupervisedWriteStream(proc)
    try:
        yield read_stream, write_stream
    finally:
        await asyncio.to_thread(proc.shutdown)


class ProcessPool:
    """Async-friendly keyed MCP process pool backed by `mcp-reaper-core`."""

    def __init__(
        self,
        max_instances_per_key: int = 4,
        max_total_instances: int = 32,
        acquire_timeout_ms: int = 10_000,
        probe_timeout_ms: int = 250,
        idle_ttl_ms: int = 60_000,
        shutdown_policy: Optional[ShutdownPolicy] = None,
    ) -> None:
        policy = shutdown_policy or ShutdownPolicy()
        self._native = NativeProcessPool(
            max_instances_per_key=max_instances_per_key,
            max_total_instances=max_total_instances,
            acquire_timeout_ms=acquire_timeout_ms,
            probe_timeout_ms=probe_timeout_ms,
            idle_ttl_ms=idle_ttl_ms,
            eof_grace_ms=policy.eof_grace_ms,
            term_grace_ms=policy.term_grace_ms,
        )

    @asynccontextmanager
    async def lease(self, spec: ServerSpec) -> AsyncIterator[NativeProcessLease]:
        handle = await asyncio.to_thread(
            self._native.acquire,
            spec.command,
            list(spec.args),
            dict(spec.env),
            spec.inherit_env,
            spec.cwd,
            spec.max_frame_bytes,
            spec.stderr_buffer_bytes,
            spec.noise_policy,
        )
        try:
            yield handle
        finally:
            await asyncio.to_thread(handle.release)

    def metrics(self) -> Dict[str, int]:
        return dict(self._native.metrics())

    async def prewarm(
        self,
        servers: Dict[str, ServerSpec],
        max_concurrency: int = 4,
    ) -> PrewarmReport:
        if max_concurrency <= 0:
            raise ValueError("max_concurrency must be > 0")
        sem = asyncio.Semaphore(max_concurrency)
        warmed: List[str] = []
        failed: Dict[str, str] = {}

        async def _warm_one(name: str, spec: ServerSpec) -> None:
            async with sem:
                try:
                    async with self.lease(spec):
                        pass
                    warmed.append(name)
                except Exception as exc:  # noqa: BLE001
                    failed[name] = str(exc)

        await asyncio.gather(*(_warm_one(name, spec) for name, spec in servers.items()))
        warmed.sort()
        return PrewarmReport(warmed=warmed, failed=failed)

    async def prewarm_from_config(
        self,
        path: Union[str, os.PathLike[str]],
        max_concurrency: int = 4,
    ) -> PrewarmReport:
        warmed, failed = await asyncio.to_thread(
            self._native.prewarm_from_file, os.fspath(path), max_concurrency
        )
        return PrewarmReport(warmed=warmed, failed=failed)

    async def shutdown_all(self) -> int:
        return await asyncio.to_thread(self._native.shutdown_all)


__all__ = [
    "PrewarmReport",
    "ServerSpec",
    "ShutdownPolicy",
    "SupervisedReadStream",
    "SupervisedWriteStream",
    "ProcessPool",
    "load_mcp_servers_config",
    "parse_mcp_servers_config",
    "supervised_stdio_client",
]
