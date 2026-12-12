import { spawn } from "node:child_process";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(__dirname, "../..");
const fixturePath = path.join(repoRoot, "bindings/node/test/fixture_mcp_server.mjs");
const reaperIndexPath = path.join(repoRoot, "bindings/node/index.js");

function pidExists(pid) {
  if (!pid || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    return err && err.code === "EPERM";
  }
}

function getRssKb(pid) {
  // Best-effort RSS lookup without crashing on missing tools.
  return new Promise((resolve) => {
    const isWin = process.platform === "win32";
    const cmd = isWin ? "powershell" : "ps";
    const args = isWin
      ? [
          "-NoProfile",
          "-Command",
          `(Get-Process -Id ${pid} -ErrorAction SilentlyContinue).WorkingSet64 / 1KB`,
        ]
      : ["-o", "rss=", "-p", String(pid)];
    const p = spawn(cmd, args, { stdio: ["ignore", "pipe", "ignore"] });
    let out = "";
    p.stdout.on("data", (d) => (out += d.toString()));
    p.on("close", () => {
      const val = parseFloat(out.trim());
      resolve(Number.isFinite(val) ? Math.round(val) : 0);
    });
    p.on("error", () => resolve(0));
  });
}

function killPidBestEffort(pid) {
  try {
    process.kill(pid, "SIGKILL");
  } catch {
    // ignore
  }
}

async function runHostCrashScenario(useReaper) {
  const mode = useReaper ? "SupervisedStdioTransport (mcp-reaper)" : "StdioClientTransport (@modelcontextprotocol/sdk)";
  const hostCode = useReaper
    ? `
      import { Client } from "@modelcontextprotocol/sdk/client/index.js";
      import { SupervisedStdioTransport } from ${JSON.stringify(pathToFileURL(reaperIndexPath).href)};
      const transport = new SupervisedStdioTransport({
        command: ${JSON.stringify(process.execPath)},
        args: [${JSON.stringify(fixturePath)}],
      });
      const client = new Client({ name: "leak-demo", version: "0.1.0" });
      await client.connect(transport);
      const res = await client.callTool({ name: "echo", arguments: { msg: "ping" } });
      const payload = JSON.parse(res.content[0].text);
      console.log(JSON.stringify({ hostPid: process.pid, ...payload }));
      setInterval(() => {}, 1000);
    `
    : `
      import { Client } from "@modelcontextprotocol/sdk/client/index.js";
      import { StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js";
      const transport = new StdioClientTransport({
        command: ${JSON.stringify(process.execPath)},
        args: [${JSON.stringify(fixturePath)}],
      });
      const client = new Client({ name: "leak-demo", version: "0.1.0" });
      await client.connect(transport);
      const res = await client.callTool({ name: "echo", arguments: { msg: "ping" } });
      const payload = JSON.parse(res.content[0].text);
      console.log(JSON.stringify({ hostPid: process.pid, ...payload }));
      setInterval(() => {}, 1000);
    `;

  const host = spawn(process.execPath, ["--input-type=module", "-e", hostCode], {
    cwd: path.join(repoRoot, "bindings/node"),
    stdio: ["ignore", "pipe", "inherit"],
  });

  let line = "";
  for await (const chunk of host.stdout) {
    line += chunk.toString();
    if (line.includes("\n")) break;
  }

  const info = JSON.parse(line.trim());
  host.kill("SIGKILL");
  await new Promise((r) => host.once("exit", r));

  // Give OS reaper / watchdog up to 600ms to settle.
  await new Promise((r) => setTimeout(r, 600));

  const candidates = [info.serverPid, info.grandchildPid];
  const survivors = candidates.filter((p) => pidExists(p));
  let leakedRssKb = 0;
  for (const p of survivors) {
    leakedRssKb += await getRssKb(p);
    killPidBestEffort(p);
  }

  console.log(`\n=== ${mode} ===`);
  console.log(`Host PID killed (SIGKILL): ${info.hostPid}`);
  console.log(`Server PID: ${info.serverPid}, Grandchild PID: ${info.grandchildPid}`);
  console.log(
    `Surviving orphans: ${survivors.length}${survivors.length > 0 ? ` (${survivors.join(", ")})` : ""}`
  );
  console.log(`Memory leaked (RSS): ${leakedRssKb} KiB`);
}

await runHostCrashScenario(false);
await runHostCrashScenario(true);
