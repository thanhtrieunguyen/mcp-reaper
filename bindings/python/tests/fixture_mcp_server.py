import json
import os
import subprocess
import sys

from mcp.server import MCPServer

creation_flags = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0) | getattr(
    subprocess, "DETACHED_PROCESS", 0
)
grandchild = subprocess.Popen(
    [sys.executable, "-c", "import time; time.sleep(60)"],
    stdin=subprocess.DEVNULL,
    stdout=subprocess.DEVNULL,
    stderr=subprocess.DEVNULL,
    creationflags=creation_flags,
    start_new_session=(os.name != "nt"),
)

mcp = MCPServer("reaper-py-e2e-fixture")


@mcp.tool()
def echo(msg: str) -> str:
    """Echoes a message and reports server + grandchild PIDs."""
    return json.dumps(
        {
            "msg": msg,
            "server_pid": os.getpid(),
            "grandchild_pid": grandchild.pid,
        }
    )


if __name__ == "__main__":
    mcp.run(transport="stdio")
