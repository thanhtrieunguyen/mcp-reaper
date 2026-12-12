# Leak vs Reaper Comparison

Reproduces the orphan grandchild leak when a Node.js MCP host crashes (`SIGKILL` / `TerminateProcess`) using standard `StdioClientTransport` vs `SupervisedStdioTransport` (`@mcp-reaper/core`).

## Run

```bash
# From repo root (after building bindings/node and installing devDependencies)
node examples/leak_comparison/demo_node.mjs
```

The script:
1. Spawns a host using `@modelcontextprotocol/sdk`'s `StdioClientTransport`, connects to an MCP server that spawns a background `sleep` grandchild, kills the host with `SIGKILL`, and reports surviving orphan PIDs and leaked RSS memory (then cleans them up).
2. Repeats the exact same crash with `SupervisedStdioTransport`, reporting `0` surviving orphans and `0 KiB` leaked.
