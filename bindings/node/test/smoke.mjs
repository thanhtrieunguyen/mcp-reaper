import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import {
  SupervisedStdioTransport,
  ProcessPool,
  loadMcpServersConfig,
} from "../index.js";

const PYTHON_CMD = process.platform === "win32" ? "python" : "python3";

async function withTimeout(promise, ms = 3000) {
  let timer;
  try {
    return await Promise.race([
      promise,
      new Promise((_, reject) => { timer = setTimeout(() => reject(new Error("timed out")), ms); }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

const echoScript = `
import sys, json
sys.stdout.write("Server ready (noise)\\n")
sys.stderr.write("booting mcp server\\n")
sys.stdout.flush()
sys.stderr.flush()
for line in sys.stdin:
    msg = json.loads(line)
    resp = {"jsonrpc": "2.0", "id": msg["id"], "result": {"pong": msg["id"]}}
    sys.stdout.write(json.dumps(resp) + "\\n")
    sys.stdout.flush()
`;

async function main() {
  const transport = new SupervisedStdioTransport({
    command: PYTHON_CMD,
    args: ["-u", "-c", echoScript],
    noisePolicy: "log-and-drop",
    shutdownPolicy: { eofGraceMs: 200, termGraceMs: 300 },
  });

  const unstarted = new SupervisedStdioTransport({ command: PYTHON_CMD });
  let closeCalls = 0;
  let nestedClose;
  unstarted.onclose = () => {
    if (++closeCalls === 1) nestedClose = unstarted.close();
  };
  await unstarted.close();
  await nestedClose;
  assert.equal(closeCalls, 1);

  const received = [];
  let closed = false;
  transport.onmessage = (msg) => received.push(msg);
  transport.onclose = () => {
    closed = true;
  };
  transport.onerror = (err) => {
    throw err;
  };

  await transport.start();
  assert.ok(typeof transport.pid === "number" && transport.pid > 0, "expected valid pid");

  await transport.send({ jsonrpc: "2.0", id: 42, method: "ping" });

  const deadline = Date.now() + 3000;
  while (received.length < 1 && Date.now() < deadline) {
    await new Promise((r) => setTimeout(r, 20));
  }
  assert.equal(received.length, 1);
  assert.equal(received[0].id, 42);
  assert.equal(received[0].result.pong, 42);
  assert.ok(transport.stderrTail().includes("booting mcp server"));

  const pid = transport.pid;
  await transport.close();
  assert.equal(closed, true);

  let alive = true;
  try {
    process.kill(pid, 0);
  } catch {
    alive = false;
  }
  assert.equal(alive, false, `PID ${pid} should be dead after close()`);

  const pool = new ProcessPool({ maxInstancesPerKey: 2, idleTtlMs: 2000 });
  const lease = await pool.acquire({
    command: PYTHON_CMD,
    args: ["-u", "-c", echoScript],
    noisePolicy: "log-and-drop",
  });
  await lease.sendLine(JSON.stringify({ jsonrpc: "2.0", id: 99, method: "ping" }));
  const reply = JSON.parse(await lease.recvLine());
  assert.equal(reply.id, 99);
  await lease.release();

  // A pending read must not prevent a concurrent request from being sent.
  const concurrent = await pool.acquire({ command: PYTHON_CMD, args: ["-u", "-c", echoScript] });
  const pendingReply = concurrent.recvLine();
  await new Promise((r) => setTimeout(r, 30));
  await withTimeout(concurrent.sendLine(JSON.stringify({ jsonrpc: "2.0", id: 100, method: "ping" })));
  assert.equal(JSON.parse(await withTimeout(pendingReply)).id, 100);
  const pendingRead = concurrent.recvLine();
  await new Promise((r) => setTimeout(r, 30));
  const cancelledRead = assert.rejects(pendingRead);
  await withTimeout(concurrent.release());
  await withTimeout(cancelledRead);

  if (process.platform !== "win32") {
    const closesStdout = new SupervisedStdioTransport({
      command: PYTHON_CMD,
      args: ["-u", "-c", "import os,time; os.close(1); time.sleep(60)"],
      shutdownPolicy: { eofGraceMs: 20, termGraceMs: 20 },
    });
    let onclose;
    const closed = new Promise((resolve) => { onclose = resolve; });
    closesStdout.onclose = onclose;
    await closesStdout.start();
    const closingPid = closesStdout.pid;
    await withTimeout(closed);
    await withTimeout(closesStdout.close());
    assert.throws(() => process.kill(closingPid, 0), `PID ${closingPid} survived closed stdout`);
  }

  // Closing while spawn is pending must wait for and tear down the new process.
  const racingTransport = new SupervisedStdioTransport({
    command: PYTHON_CMD,
    args: ["-u", "-c", echoScript],
    shutdownPolicy: { eofGraceMs: 20, termGraceMs: 20 },
  });
  const starting = racingTransport.start();
  await withTimeout(Promise.all([starting, racingTransport.close()]));
  assert.throws(() => process.kill(racingTransport.pid, 0), "spawned PID survived concurrent close");

  const tmpCfg = path.join(os.tmpdir(), `mcp-reaper-node-${process.pid}.json`);
  fs.writeFileSync(
    tmpCfg,
    JSON.stringify({
      mcpServers: {
        echo: { command: PYTHON_CMD, args: ["-u", "-c", echoScript] },
        off: { command: PYTHON_CMD, args: ["-c", "pass"], disabled: true },
      },
    })
  );
  try {
    const parsed = loadMcpServersConfig(tmpCfg);
    assert.deepEqual(Object.keys(parsed), ["echo"]);
    const report = await pool.prewarmFromConfig(tmpCfg, 2);
    assert.deepEqual(report.warmed, ["echo"]);
    assert.deepEqual(report.failed, {});
  } finally {
    fs.rmSync(tmpCfg, { force: true });
  }

  await pool.shutdownAll();

  console.log("Node.js @mcp-reaper/core smoke test PASSED");
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
