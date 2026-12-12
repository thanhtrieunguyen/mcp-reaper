from __future__ import annotations

import os
from contextlib import AbstractAsyncContextManager
from typing import Any, AsyncIterator, Dict, List, Optional, Tuple, Union

class ShutdownPolicy:
    eof_grace_ms: int
    term_grace_ms: int
    def __init__(self, eof_grace_ms: int = 1000, term_grace_ms: int = 3000) -> None: ...

class ServerSpec:
    command: str
    args: List[str]
    env: Dict[str, str]
    inherit_env: bool
    cwd: Optional[str]
    max_frame_bytes: int
    stderr_buffer_bytes: int
    noise_policy: str
    def __init__(
        self,
        command: str,
        args: List[str] = ...,
        env: Dict[str, str] = ...,
        inherit_env: bool = True,
        cwd: Optional[str] = None,
        max_frame_bytes: int = 16777216,
        stderr_buffer_bytes: int = 65536,
        noise_policy: str = "log_and_drop",
    ) -> None: ...

class SupervisedReadStream:
    @property
    def pid(self) -> int: ...
    def stderr_tail(self) -> str: ...
    async def receive(self) -> Optional[Dict[str, Any]]: ...
    def __aiter__(self) -> AsyncIterator[Any]: ...
    def close(self) -> None: ...
    async def aclose(self) -> None: ...
    async def __aenter__(self) -> SupervisedReadStream: ...
    async def __aexit__(self, *args: Any) -> None: ...

class SupervisedWriteStream:
    async def send(self, message: Any) -> None: ...
    def close(self) -> None: ...
    async def aclose(self) -> None: ...
    async def __aenter__(self) -> SupervisedWriteStream: ...
    async def __aexit__(self, *args: Any) -> None: ...

class PrewarmReport:
    warmed: List[str]
    failed: Dict[str, str]
    def __init__(
        self,
        warmed: List[str] = ...,
        failed: Dict[str, str] = ...,
    ) -> None: ...

def parse_mcp_servers_config(raw_json: str) -> Dict[str, ServerSpec]: ...

def load_mcp_servers_config(path: Union[str, os.PathLike[str]]) -> Dict[str, ServerSpec]: ...

def supervised_stdio_client(
    spec: ServerSpec,
    shutdown_policy: Optional[ShutdownPolicy] = None,
) -> AbstractAsyncContextManager[Tuple[SupervisedReadStream, SupervisedWriteStream]]: ...

class ProcessPool:
    def __init__(
        self,
        max_instances_per_key: int = 4,
        max_total_instances: int = 32,
        acquire_timeout_ms: int = 10000,
        probe_timeout_ms: int = 250,
        idle_ttl_ms: int = 60000,
        shutdown_policy: Optional[ShutdownPolicy] = None,
    ) -> None: ...
    def lease(self, spec: ServerSpec) -> AbstractAsyncContextManager[Any]: ...
    def metrics(self) -> Dict[str, int]: ...
    async def prewarm(
        self,
        servers: Dict[str, ServerSpec],
        max_concurrency: int = 4,
    ) -> PrewarmReport: ...
    async def prewarm_from_config(
        self,
        path: Union[str, os.PathLike[str]],
        max_concurrency: int = 4,
    ) -> PrewarmReport: ...
    async def shutdown_all(self) -> int: ...
