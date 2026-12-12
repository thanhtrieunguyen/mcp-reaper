"use strict";

const path = require("path");
const fs = require("fs");

function isMusl() {
  if (!process.report || typeof process.report.getReport !== "function") {
    try {
      const lddPath = require("child_process")
        .execSync("which ldd")
        .toString()
        .trim();
      return fs.readFileSync(lddPath, "utf8").includes("musl");
    } catch {
      return false;
    }
  }
  const { glibcVersionRuntime } = process.report.getReport().header;
  return !glibcVersionRuntime;
}

function platformTripleSuffix() {
  const { platform, arch } = process;
  if (platform === "win32" && arch === "x64") return "win32-x64-msvc";
  if (platform === "darwin" && arch === "arm64") return "darwin-arm64";
  if (platform === "darwin" && arch === "x64") return "darwin-x64";
  if (platform === "linux" && arch === "x64") {
    return isMusl() ? "linux-x64-musl" : "linux-x64-gnu";
  }
  if (platform === "linux" && arch === "arm64") return "linux-arm64-gnu";
  return null;
}

function loadNativeAddon() {
  const suffix = platformTripleSuffix();
  const localCandidates = [
    suffix ? path.join(__dirname, `mcp-reaper-node.${suffix}.node`) : null,
    path.join(__dirname, "mcp-reaper-node.node"),
    path.join(__dirname, "target", "release", "libmcp_reaper_node.so"),
    path.join(__dirname, "target", "debug", "libmcp_reaper_node.so"),
    path.join(__dirname, "target", "release", "libmcp_reaper_node.dylib"),
    path.join(__dirname, "target", "release", "mcp_reaper_node.dll"),
  ].filter(Boolean);

  for (const candidate of localCandidates) {
    if (fs.existsSync(candidate)) {
      return require(candidate);
    }
  }

  if (suffix) {
    const pkgName = `@mcp-reaper/core-${suffix}`;
    try {
      return require(pkgName);
    } catch (err) {
      throw new Error(
        `Failed to load native @mcp-reaper/core addon for ${process.platform}-${process.arch}. ` +
          `Tried local paths (${localCandidates.join(", ")}) and optionalDependency "${pkgName}": ${err.message}`
      );
    }
  }

  throw new Error(
    `Unsupported platform ${process.platform}-${process.arch} for @mcp-reaper/core. ` +
      `Supported targets: linux-x64-gnu, linux-arm64-gnu, linux-x64-musl, darwin-x64, darwin-arm64, win32-x64-msvc.`
  );
}

const native = loadNativeAddon();

/**
 * Drop-in replacement for `@modelcontextprotocol/sdk`'s `StdioClientTransport`
 * backed by `mcp-reaper`'s OS-contained Rust supervisor.
 */
class SupervisedStdioTransport {
  constructor(options) {
    this._options = options;
    this._proc = null;
    this._closed = false;
    this._pumpPromise = null;
    this._startPromise = null;
    this._closePromise = null;
    this.onmessage = undefined;
    this.onerror = undefined;
    this.onclose = undefined;
  }

  get pid() {
    return this._proc ? this._proc.pid : undefined;
  }

  stderrTail() {
    return this._proc ? this._proc.stderrTail() : "";
  }

  async start() {
    if (this._proc || this._startPromise || this._closed) {
      throw new Error("SupervisedStdioTransport already started");
    }
    const spec = {
      command: this._options.command,
      args: this._options.args,
      env: this._options.env,
      inheritEnv: this._options.inheritEnv,
      cwd: this._options.cwd,
      maxFrameBytes: this._options.maxFrameBytes,
      stderrBufferBytes: this._options.stderrBufferBytes,
      noisePolicy: this._options.noisePolicy,
    };
    this._startPromise = native.NativeManagedProcess.spawn(
      spec,
      this._options.shutdownPolicy
    );
    try {
      this._proc = await this._startPromise;
    } catch (err) {
      this._startPromise = null;
      throw err;
    }
    if (!this._closed) {
      this._pumpPromise = this._readLoop();
    }
  }

  async _readLoop() {
    try {
      while (!this._closed && this._proc) {
        const line = await this._proc.recvLine();
        if (line === null || line === undefined) {
          break;
        }
        const msg = JSON.parse(line);
        if (typeof this.onmessage === "function") {
          this.onmessage(msg);
        }
      }
    } catch (err) {
      if (!this._closed && typeof this.onerror === "function") {
        this.onerror(err instanceof Error ? err : new Error(String(err)));
      }
    } finally {
      if (!this._closed) {
        await this.close();
      }
    }
  }

  async send(message) {
    if (!this._proc || this._closed) {
      throw new Error("SupervisedStdioTransport is not started or already closed");
    }
    const serialized =
      typeof message === "string" ? message : JSON.stringify(message);
    await this._proc.sendLine(serialized);
  }

  async close() {
    if (this._closePromise) return this._closePromise;
    this._closed = true;
    this._closePromise = Promise.resolve().then(async () => {
      if (this._startPromise) {
        try { await this._startPromise; } catch { /* spawn failure is reported by start */ }
      }
      if (this._proc) await this._proc.shutdown();
      if (typeof this.onclose === "function") this.onclose();
    });
    return this._closePromise;
  }
}

class ProcessPool {
  constructor(config) {
    this._native = new native.NativeProcessPool(config);
  }

  acquire(spec) {
    return this._native.acquire(spec);
  }

  metrics() {
    return this._native.metrics();
  }

  prewarm(specs, maxConcurrency) {
    return this._native.prewarm(specs, maxConcurrency);
  }

  prewarmFromConfig(configPath, maxConcurrency) {
    return this._native.prewarmFromFile(configPath, maxConcurrency);
  }

  shutdownAll() {
    return this._native.shutdownAll();
  }
}

function loadMcpServersConfig(configPath) {
  return native.loadMcpServersConfig(configPath);
}

module.exports = {
  SupervisedStdioTransport,
  ProcessPool,
  loadMcpServersConfig,
};
