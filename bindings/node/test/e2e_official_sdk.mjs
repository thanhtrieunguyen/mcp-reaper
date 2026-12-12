import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { SupervisedStdioTransport } from "../index.js";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const fixturePath = path.join(__dirname, "fixture_mcp_server.mjs");

function pidExists(pid) {
  if (!pid || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    return err && err.code === "EPERM";
  }
}

async function assertPidsDeadWithin(pids, timeoutMs) {
  const deadline = Date.now() + timeoutMs;
  while (true) {
    const alive = pids.filter((p) => pidExists(p));
    if (alive.length === 0) return;
    if (Date.now() >= deadline) {
      throw new Error(`Orphan PIDs still alive after ${timeoutMs}ms: ${alive.join(", ")}`);
    }
    await new Promise((r) => setTimeout(r, 25));
  }
}

async function testCleanClientClose() {
  const transport = new SupervisedStdioTransport({
    command: process.execPath,
    args: [fixturePath],
    noisePolicy: "log-and-drop",
    shutdownPolicy: { eofGraceMs: 150, termGraceMs: 250 },
  });

  const client = new Client({ name: "reaper-e2e-client", version: "0.1.0" });
  await client.connect(transport);

  const toolsResult = await client.listTools();
  assert.ok(
    toolsResult.tools.some((t) => t.name === "echo"),
    "expected echo tool in listTools()"
  );

  const callResult = await client.callTool({
    name: "echo",
    arguments: { msg: "hello" },
  });
  const text = callResult.content?.[0]?.text;
  assert.ok(text, "expected text content from echo tool");
  const payload = JSON.parse(text);
  assert.equal(payload.msg, "hello");
  assert.ok(payload.serverPid > 0);
  assert.ok(payload.grandchildPid > 0);
  assert.ok(pidExists(payload.serverPid), "serverPid should be alive");
  assert.ok(pidExists(payload.grandchildPid), "grandchildPid should be alive");

  await client.close();
  await assertPidsDeadWithin([payload.serverPid, payload.grandchildPid], 500);
}

async function testParentCrashSigkill() {
  const childHarness = `
    import { Client } from "@modelcontextprotocol/sdk/client/index.js";
    import { SupervisedStdioTransport } from ${JSON.stringify(pathToFileURL(path.join(__dirname, "..", "index.js")).href)};
    const transport = new SupervisedStdioTransport({
      command: ${JSON.stringify(process.execPath)},
      args: [${JSON.stringify(fixturePath)}],
      shutdownPolicy: { eofGraceMs: 100, termGraceMs: 200 },
    });
    const client = new Client({ name: "crash-harness", version: "0.1.0" });
    await client.connect(transport);
    const res = await client.callTool({ name: "echo", arguments: { msg: "crash" } });
    const payload = JSON.parse(res.content[0].text);
    console.log(JSON.stringify({ parentPid: process.pid, ...payload }));
    setInterval(() => {}, 1000);
  `;

  const proc = spawn(
    process.execPath,
    ["--input-type=module", "-e", childHarness],
    {
      cwd: path.join(__dirname, ".."),
      stdio: ["ignore", "pipe", "inherit"],
    }
  );

  let line = "";
  for await (const chunk of proc.stdout) {
    line += chunk.toString();
    if (line.includes("\n")) break;
  }

  const info = JSON.parse(line.trim());
  assert.ok(pidExists(info.parentPid), "harness parent must be alive");
  assert.ok(pidExists(info.serverPid), "serverPid must be alive");
  assert.ok(pidExists(info.grandchildPid), "grandchildPid must be alive");

  proc.kill("SIGKILL");
  await new Promise((resolve) => proc.once("exit", resolve));

  await assertPidsDeadWithin([info.serverPid, info.grandchildPid], 2000);
}

await testCleanClientClose();
await testParentCrashSigkill();
console.log("Node.js official MCP SDK E2E test PASSED");
