//! `napi-rs` native Node.js binding for `mcp-reaper-core`.

#![deny(clippy::unwrap_used, clippy::expect_used)]

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use napi::bindgen_prelude::*;
use napi_derive::napi;

use mcp_reaper_core::{
    BackoffPolicy, ManagedProcess, PoolConfig, ProcessLease, ProcessPool, ReaperError, ServerSpec,
    ShutdownPolicy, StdoutNoisePolicy, load_mcp_servers_file,
};

/// JavaScript-facing shutdown escalation policy.
#[napi(object)]
pub struct JsShutdownPolicy {
    pub eof_grace_ms: Option<u32>,
    pub term_grace_ms: Option<u32>,
}

/// JavaScript-facing MCP server specification.
#[napi(object)]
pub struct JsServerSpec {
    pub command: String,
    pub args: Option<Vec<String>>,
    pub env: Option<HashMap<String, String>>,
    pub inherit_env: Option<bool>,
    pub cwd: Option<String>,
    pub max_frame_bytes: Option<u32>,
    pub stderr_buffer_bytes: Option<u32>,
    /// `"strict"` or `"log-and-drop"` (default).
    pub noise_policy: Option<String>,
}

/// JavaScript-facing pool configuration.
#[napi(object)]
pub struct JsPoolConfig {
    pub max_instances_per_key: Option<u32>,
    pub max_total_instances: Option<u32>,
    pub acquire_timeout_ms: Option<u32>,
    pub probe_timeout_ms: Option<u32>,
    pub idle_ttl_ms: Option<u32>,
    pub shutdown_policy: Option<JsShutdownPolicy>,
}

/// JavaScript-facing pool metrics snapshot.
#[napi(object)]
pub struct JsPoolMetrics {
    pub active_leases: u32,
    pub idle_instances: u32,
    pub total_spawns: f64,
    pub pool_hits: f64,
    pub idle_evictions: f64,
    pub total_failures: f64,
    pub circuit_breaker_rejections: f64,
}

/// JavaScript-facing outcome of pre-warming named MCP servers.
#[napi(object)]
pub struct JsPrewarmReport {
    pub warmed: Vec<String>,
    pub failed: HashMap<String, String>,
}

fn to_napi_err(err: ReaperError) -> Error {
    Error::new(Status::GenericFailure, err.to_string())
}

fn convert_shutdown_policy(policy: Option<JsShutdownPolicy>) -> ShutdownPolicy {
    let mut out = ShutdownPolicy::default();
    if let Some(p) = policy {
        if let Some(ms) = p.eof_grace_ms {
            out.eof_grace = Duration::from_millis(u64::from(ms));
        }
        if let Some(ms) = p.term_grace_ms {
            out.term_grace = Duration::from_millis(u64::from(ms));
        }
    }
    out
}

fn convert_spec(spec: JsServerSpec) -> Result<ServerSpec> {
    let mut out = ServerSpec::new(spec.command);
    if let Some(args) = spec.args {
        out.args = args;
    }
    if let Some(env) = spec.env {
        out.env = env.into_iter().collect::<BTreeMap<String, String>>();
    }
    if let Some(inherit) = spec.inherit_env {
        out.inherit_env = inherit;
    }
    if let Some(cwd) = spec.cwd {
        out.cwd = Some(PathBuf::from(cwd));
    }
    if let Some(max_bytes) = spec.max_frame_bytes {
        out.max_frame_bytes = max_bytes as usize;
    }
    if let Some(stderr_bytes) = spec.stderr_buffer_bytes {
        out.stderr_buffer_bytes = stderr_bytes as usize;
    }
    if let Some(policy) = spec.noise_policy {
        out.noise_policy = match policy.as_str() {
            "strict" => StdoutNoisePolicy::Strict,
            "log-and-drop" | "log_and_drop" => StdoutNoisePolicy::LogAndDrop,
            other => {
                return Err(Error::new(
                    Status::InvalidArg,
                    format!("invalid noisePolicy `{other}` (expected 'strict' or 'log-and-drop')"),
                ));
            }
        };
    }
    Ok(out)
}

fn spec_to_js(spec: ServerSpec) -> JsServerSpec {
    JsServerSpec {
        command: spec.command,
        args: Some(spec.args),
        env: Some(spec.env.into_iter().collect()),
        inherit_env: Some(spec.inherit_env),
        cwd: spec.cwd.map(|p| p.to_string_lossy().into_owned()),
        max_frame_bytes: Some(spec.max_frame_bytes as u32),
        stderr_buffer_bytes: Some(spec.stderr_buffer_bytes as u32),
        noise_policy: Some(match spec.noise_policy {
            StdoutNoisePolicy::Strict => "strict".to_string(),
            StdoutNoisePolicy::LogAndDrop => "log-and-drop".to_string(),
        }),
    }
}

/// Parses a `claude_desktop_config.json` / `mcp.json` file into server specs.
#[napi]
pub fn load_mcp_servers_config(config_path: String) -> Result<HashMap<String, JsServerSpec>> {
    let parsed = load_mcp_servers_file(config_path).map_err(to_napi_err)?;
    Ok(parsed
        .into_iter()
        .map(|(k, v)| (k, spec_to_js(v)))
        .collect())
}

/// Native handle to a supervised MCP stdio child process.
#[napi]
pub struct NativeManagedProcess {
    inner: Arc<ManagedProcess>,
}

#[napi]
impl NativeManagedProcess {
    /// Spawns a new contained MCP process.
    #[napi(factory)]
    pub async fn spawn(
        spec: JsServerSpec,
        shutdown_policy: Option<JsShutdownPolicy>,
    ) -> Result<Self> {
        let rust_spec = convert_spec(spec)?;
        let rust_policy = convert_shutdown_policy(shutdown_policy);
        let proc = ManagedProcess::spawn(&rust_spec, rust_policy)
            .await
            .map_err(to_napi_err)?;
        Ok(Self {
            inner: Arc::new(proc),
        })
    }

    /// OS PID of the supervised process.
    #[napi(getter)]
    pub fn pid(&self) -> u32 {
        self.inner.pid()
    }

    /// Returns `true` if the child process is still running.
    #[napi(getter)]
    pub fn is_alive(&self) -> bool {
        self.inner.is_alive()
    }

    /// Writes a JSON-RPC NDJSON line to the process's `stdin`.
    #[napi]
    pub async fn send_line(&self, line: String) -> Result<()> {
        let inner = Arc::clone(&self.inner);
        inner.send_raw_line(&line).await.map_err(to_napi_err)
    }

    /// Reads the next validated JSON-RPC 2.0 frame as a serialized JSON string.
    /// Returns `null` when the process closes `stdout` cleanly.
    #[napi]
    pub async fn recv_line(&self) -> Result<Option<String>> {
        let inner = Arc::clone(&self.inner);
        match inner.recv_message().await {
            Ok(val) => serde_json::to_string(&val)
                .map(Some)
                .map_err(|e| Error::new(Status::GenericFailure, e.to_string())),
            Err(ReaperError::ProcessExited { .. }) => Ok(None),
            Err(err) => Err(to_napi_err(err)),
        }
    }

    /// Returns the bounded UTF-8 tail of `stderr`.
    #[napi]
    pub fn stderr_tail(&self) -> String {
        self.inner.stderr_tail_string()
    }

    /// Escalating graceful-to-hard shutdown of the entire process tree.
    #[napi]
    pub async fn shutdown(&self) -> Result<String> {
        let inner = Arc::clone(&self.inner);
        let report = inner.shutdown().await;
        Ok(format!("{report:?}"))
    }
}

/// Native keyed MCP process pool.
#[napi]
pub struct NativeProcessPool {
    inner: ProcessPool,
}

#[napi]
impl NativeProcessPool {
    #[napi(constructor)]
    pub fn new(config: Option<JsPoolConfig>) -> Result<Self> {
        let mut cfg = PoolConfig::default();
        if let Some(c) = config {
            if let Some(v) = c.max_instances_per_key {
                cfg.max_instances_per_key = v as usize;
            }
            if let Some(v) = c.max_total_instances {
                cfg.max_total_instances = v as usize;
            }
            if let Some(v) = c.acquire_timeout_ms {
                cfg.acquire_timeout = Duration::from_millis(u64::from(v));
            }
            if let Some(v) = c.probe_timeout_ms {
                cfg.probe_timeout = Duration::from_millis(u64::from(v));
            }
            if let Some(v) = c.idle_ttl_ms {
                cfg.idle_ttl = Duration::from_millis(u64::from(v));
            }
            cfg.shutdown_policy = convert_shutdown_policy(c.shutdown_policy);
            cfg.backoff_policy = BackoffPolicy::default();
        }
        let pool = ProcessPool::new(cfg).map_err(to_napi_err)?;
        Ok(Self { inner: pool })
    }

    #[napi]
    pub async fn acquire(&self, spec: JsServerSpec) -> Result<NativeProcessLease> {
        let rust_spec = convert_spec(spec)?;
        let lease = self.inner.acquire(&rust_spec).await.map_err(to_napi_err)?;
        Ok(NativeProcessLease {
            lease: Arc::new(tokio::sync::Mutex::new(Some(lease))),
        })
    }

    #[napi]
    pub fn metrics(&self) -> JsPoolMetrics {
        let m = self.inner.metrics();
        JsPoolMetrics {
            active_leases: m.active_leases as u32,
            idle_instances: m.idle_instances as u32,
            total_spawns: m.total_spawns as f64,
            pool_hits: m.pool_hits as f64,
            idle_evictions: m.idle_evictions as f64,
            total_failures: m.total_failures as f64,
            circuit_breaker_rejections: m.circuit_breaker_rejections as f64,
        }
    }

    #[napi]
    pub async fn prewarm(
        &self,
        specs: HashMap<String, JsServerSpec>,
        max_concurrency: Option<u32>,
    ) -> Result<JsPrewarmReport> {
        let mut rust_specs = Vec::with_capacity(specs.len());
        for (name, spec) in specs {
            rust_specs.push((name, convert_spec(spec)?));
        }
        let report = self
            .inner
            .prewarm(rust_specs, max_concurrency.unwrap_or(4) as usize)
            .await
            .map_err(to_napi_err)?;
        Ok(JsPrewarmReport {
            warmed: report.warmed,
            failed: report.failed.into_iter().collect(),
        })
    }

    #[napi]
    pub async fn prewarm_from_file(
        &self,
        config_path: String,
        max_concurrency: Option<u32>,
    ) -> Result<JsPrewarmReport> {
        let report = self
            .inner
            .prewarm_from_file(config_path, max_concurrency.unwrap_or(4) as usize)
            .await
            .map_err(to_napi_err)?;
        Ok(JsPrewarmReport {
            warmed: report.warmed,
            failed: report.failed.into_iter().collect(),
        })
    }

    #[napi]
    pub async fn shutdown_all(&self) -> Result<u32> {
        let summary = self.inner.shutdown_all().await;
        Ok(summary.processes_terminated as u32)
    }
}

/// Native RAII lease handle returned by `NativeProcessPool.acquire()`.
#[napi]
pub struct NativeProcessLease {
    lease: Arc<tokio::sync::Mutex<Option<ProcessLease>>>,
}

#[napi]
impl NativeProcessLease {
    #[napi]
    pub async fn pid(&self) -> Result<u32> {
        let guard = self.lease.lock().await;
        let lease = guard
            .as_ref()
            .ok_or_else(|| Error::new(Status::GenericFailure, "lease already released"))?;
        Ok(lease.pid())
    }

    #[napi]
    pub async fn send_line(&self, line: String) -> Result<()> {
        let guard = self.lease.lock().await;
        let lease = guard
            .as_ref()
            .ok_or_else(|| Error::new(Status::GenericFailure, "lease already released"))?;
        lease.send_raw_line(&line).await.map_err(to_napi_err)
    }

    #[napi]
    pub async fn recv_line(&self) -> Result<Option<String>> {
        let guard = self.lease.lock().await;
        let lease = guard
            .as_ref()
            .ok_or_else(|| Error::new(Status::GenericFailure, "lease already released"))?;
        match lease.recv_message().await {
            Ok(val) => serde_json::to_string(&val)
                .map(Some)
                .map_err(|e| Error::new(Status::GenericFailure, e.to_string())),
            Err(ReaperError::ProcessExited { .. }) => Ok(None),
            Err(err) => Err(to_napi_err(err)),
        }
    }

    #[napi]
    pub async fn release(&self) -> Result<()> {
        let mut guard = self.lease.lock().await;
        let _ = guard.take();
        Ok(())
    }
}
