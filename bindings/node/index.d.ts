export interface ShutdownPolicy {
  eofGraceMs?: number;
  termGraceMs?: number;
}

export type StdoutNoisePolicy = "strict" | "log-and-drop";

export interface SupervisedStdioTransportOptions {
  command: string;
  args?: string[];
  env?: Record<string, string>;
  inheritEnv?: boolean;
  cwd?: string;
  maxFrameBytes?: number;
  stderrBufferBytes?: number;
  noisePolicy?: StdoutNoisePolicy;
  shutdownPolicy?: ShutdownPolicy;
}

export interface PoolConfig {
  maxInstancesPerKey?: number;
  maxTotalInstances?: number;
  acquireTimeoutMs?: number;
  probeTimeoutMs?: number;
  idleTtlMs?: number;
  shutdownPolicy?: ShutdownPolicy;
}

export interface PoolMetricsSnapshot {
  activeLeases: number;
  idleInstances: number;
  totalSpawns: number;
  poolHits: number;
  idleEvictions: number;
  totalFailures: number;
  circuitBreakerRejections: number;
}

export interface JSONRPCMessage {
  jsonrpc: "2.0";
  id?: string | number;
  method?: string;
  params?: unknown;
  result?: unknown;
  error?: { code: number; message: string; data?: unknown };
}

/**
 * Drop-in replacement for `@modelcontextprotocol/sdk`'s `StdioClientTransport`.
 */
export class SupervisedStdioTransport {
  constructor(options: SupervisedStdioTransportOptions);
  onmessage?: (message: JSONRPCMessage) => void;
  onerror?: (error: Error) => void;
  onclose?: () => void;
  readonly pid: number | undefined;
  start(): Promise<void>;
  send(message: JSONRPCMessage): Promise<void>;
  close(): Promise<void>;
  stderrTail(): string;
}

export class NativeProcessLease {
  pid(): Promise<number>;
  sendLine(line: string): Promise<void>;
  recvLine(): Promise<string | null>;
  release(): Promise<void>;
}

export interface PrewarmReport {
  warmed: string[];
  failed: Record<string, string>;
}

export class ProcessPool {
  constructor(config?: PoolConfig);
  acquire(spec: SupervisedStdioTransportOptions): Promise<NativeProcessLease>;
  metrics(): PoolMetricsSnapshot;
  prewarm(
    specs: Record<string, SupervisedStdioTransportOptions>,
    maxConcurrency?: number
  ): Promise<PrewarmReport>;
  prewarmFromConfig(configPath: string, maxConcurrency?: number): Promise<PrewarmReport>;
  shutdownAll(): Promise<number>;
}

export function loadMcpServersConfig(
  configPath: string
): Record<string, SupervisedStdioTransportOptions>;
