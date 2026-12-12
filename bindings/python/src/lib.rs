//! `PyO3` native Python extension module (`mcp_reaper._native`) backed by `mcp-reaper-core`.

#![deny(clippy::unwrap_used, clippy::expect_used)]

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;

use mcp_reaper_core::{
    BackoffPolicy, ManagedProcess, PoolConfig, ProcessLease, ProcessPool, ReaperError, ServerSpec,
    ShutdownPolicy, StdoutNoisePolicy, parse_mcp_servers_json,
};

static TOKIO_RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();

fn runtime() -> PyResult<&'static tokio::runtime::Runtime> {
    if let Some(rt) = TOKIO_RT.get() {
        return Ok(rt);
    }
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_name("mcp-reaper-py")
        .build()
        .map_err(|e| PyRuntimeError::new_err(format!("failed to start Tokio runtime: {e}")))?;
    Ok(TOKIO_RT.get_or_init(|| rt))
}

fn to_py_err(err: ReaperError) -> PyErr {
    PyRuntimeError::new_err(err.to_string())
}

#[allow(clippy::too_many_arguments)]
fn build_spec(
    command: String,
    args: Vec<String>,
    env: HashMap<String, String>,
    inherit_env: bool,
    cwd: Option<String>,
    max_frame_bytes: usize,
    stderr_buffer_bytes: usize,
    noise_policy: &str,
) -> PyResult<ServerSpec> {
    let policy = match noise_policy {
        "strict" => StdoutNoisePolicy::Strict,
        "log_and_drop" | "log-and-drop" => StdoutNoisePolicy::LogAndDrop,
        other => {
            return Err(PyValueError::new_err(format!(
                "invalid noise_policy `{other}` (expected 'strict' or 'log_and_drop')"
            )));
        }
    };
    let mut spec = ServerSpec::new(command);
    spec.args = args;
    spec.env = env.into_iter().collect::<BTreeMap<String, String>>();
    spec.inherit_env = inherit_env;
    spec.cwd = cwd.map(PathBuf::from);
    spec.max_frame_bytes = max_frame_bytes;
    spec.stderr_buffer_bytes = stderr_buffer_bytes;
    spec.noise_policy = policy;
    Ok(spec)
}

/// Native handle to a supervised MCP process.
#[pyclass]
pub struct NativeManagedProcess {
    inner: Arc<ManagedProcess>,
}

#[pymethods]
impl NativeManagedProcess {
    #[staticmethod]
    #[pyo3(signature = (command, args=Vec::new(), env=HashMap::new(), inherit_env=true, cwd=None, max_frame_bytes=16777216, stderr_buffer_bytes=65536, noise_policy="log_and_drop", eof_grace_ms=1000, term_grace_ms=3000))]
    #[allow(clippy::too_many_arguments)]
    fn spawn(
        py: Python<'_>,
        command: String,
        args: Vec<String>,
        env: HashMap<String, String>,
        inherit_env: bool,
        cwd: Option<String>,
        max_frame_bytes: usize,
        stderr_buffer_bytes: usize,
        noise_policy: &str,
        eof_grace_ms: u64,
        term_grace_ms: u64,
    ) -> PyResult<Self> {
        let spec = build_spec(
            command,
            args,
            env,
            inherit_env,
            cwd,
            max_frame_bytes,
            stderr_buffer_bytes,
            noise_policy,
        )?;
        let policy = ShutdownPolicy {
            eof_grace: Duration::from_millis(eof_grace_ms),
            term_grace: Duration::from_millis(term_grace_ms),
        };
        let rt = runtime()?;
        let proc = py
            .allow_threads(|| rt.block_on(ManagedProcess::spawn(&spec, policy)))
            .map_err(to_py_err)?;
        Ok(Self {
            inner: Arc::new(proc),
        })
    }

    #[getter]
    fn pid(&self) -> u32 {
        self.inner.pid()
    }

    #[getter]
    fn is_alive(&self) -> bool {
        self.inner.is_alive()
    }

    fn send_line(&self, py: Python<'_>, line: String) -> PyResult<()> {
        let rt = runtime()?;
        let inner = Arc::clone(&self.inner);
        py.allow_threads(|| rt.block_on(inner.send_raw_line(&line)))
            .map_err(to_py_err)
    }

    fn recv_line(&self, py: Python<'_>) -> PyResult<Option<String>> {
        let rt = runtime()?;
        let inner = Arc::clone(&self.inner);
        let res = py.allow_threads(|| rt.block_on(inner.recv_message()));
        match res {
            Ok(val) => serde_json::to_string(&val)
                .map(Some)
                .map_err(|e| PyRuntimeError::new_err(e.to_string())),
            Err(ReaperError::ProcessExited { .. }) => Ok(None),
            Err(err) => Err(to_py_err(err)),
        }
    }

    fn stderr_tail(&self) -> String {
        self.inner.stderr_tail_string()
    }

    fn shutdown(&self, py: Python<'_>) -> PyResult<String> {
        let rt = runtime()?;
        let inner = Arc::clone(&self.inner);
        let report = py.allow_threads(|| rt.block_on(inner.shutdown()));
        Ok(format!("{report:?}"))
    }
}

/// Native keyed MCP process pool.
#[pyclass]
pub struct NativeProcessPool {
    inner: ProcessPool,
}

#[pymethods]
impl NativeProcessPool {
    #[new]
    #[pyo3(signature = (max_instances_per_key=4, max_total_instances=32, acquire_timeout_ms=10000, probe_timeout_ms=250, idle_ttl_ms=60000, eof_grace_ms=1000, term_grace_ms=3000))]
    fn new(
        max_instances_per_key: usize,
        max_total_instances: usize,
        acquire_timeout_ms: u64,
        probe_timeout_ms: u64,
        idle_ttl_ms: u64,
        eof_grace_ms: u64,
        term_grace_ms: u64,
    ) -> PyResult<Self> {
        let cfg = PoolConfig {
            max_instances_per_key,
            max_total_instances,
            acquire_timeout: Duration::from_millis(acquire_timeout_ms),
            probe_timeout: Duration::from_millis(probe_timeout_ms),
            idle_ttl: Duration::from_millis(idle_ttl_ms),
            shutdown_policy: ShutdownPolicy {
                eof_grace: Duration::from_millis(eof_grace_ms),
                term_grace: Duration::from_millis(term_grace_ms),
            },
            backoff_policy: BackoffPolicy::default(),
        };
        let rt = runtime()?;
        let _guard = rt.enter();
        let pool = ProcessPool::new(cfg).map_err(to_py_err)?;
        Ok(Self { inner: pool })
    }

    #[pyo3(signature = (command, args=Vec::new(), env=HashMap::new(), inherit_env=true, cwd=None, max_frame_bytes=16777216, stderr_buffer_bytes=65536, noise_policy="log_and_drop"))]
    #[allow(clippy::too_many_arguments)]
    fn acquire(
        &self,
        py: Python<'_>,
        command: String,
        args: Vec<String>,
        env: HashMap<String, String>,
        inherit_env: bool,
        cwd: Option<String>,
        max_frame_bytes: usize,
        stderr_buffer_bytes: usize,
        noise_policy: &str,
    ) -> PyResult<NativeProcessLease> {
        let spec = build_spec(
            command,
            args,
            env,
            inherit_env,
            cwd,
            max_frame_bytes,
            stderr_buffer_bytes,
            noise_policy,
        )?;
        let rt = runtime()?;
        let pool = self.inner.clone();
        let lease = py
            .allow_threads(|| rt.block_on(pool.acquire(&spec)))
            .map_err(to_py_err)?;
        Ok(NativeProcessLease {
            lease: Arc::new(tokio::sync::Mutex::new(Some(lease))),
        })
    }

    fn metrics(&self) -> HashMap<String, u64> {
        let m = self.inner.metrics();
        let mut out = HashMap::new();
        out.insert("active_leases".to_string(), m.active_leases as u64);
        out.insert("idle_instances".to_string(), m.idle_instances as u64);
        out.insert("total_spawns".to_string(), m.total_spawns);
        out.insert("pool_hits".to_string(), m.pool_hits);
        out.insert("idle_evictions".to_string(), m.idle_evictions);
        out.insert("total_failures".to_string(), m.total_failures);
        out.insert(
            "circuit_breaker_rejections".to_string(),
            m.circuit_breaker_rejections,
        );
        out
    }

    #[pyo3(signature = (config_path, max_concurrency=4))]
    fn prewarm_from_file(
        &self,
        py: Python<'_>,
        config_path: String,
        max_concurrency: usize,
    ) -> PyResult<(Vec<String>, HashMap<String, String>)> {
        let rt = runtime()?;
        let pool = self.inner.clone();
        let report = py
            .allow_threads(|| rt.block_on(pool.prewarm_from_file(config_path, max_concurrency)))
            .map_err(to_py_err)?;
        Ok((report.warmed, report.failed.into_iter().collect()))
    }

    fn shutdown_all(&self, py: Python<'_>) -> PyResult<usize> {
        let rt = runtime()?;
        let pool = self.inner.clone();
        let summary = py.allow_threads(|| rt.block_on(pool.shutdown_all()));
        Ok(summary.processes_terminated)
    }
}

/// Native RAII lease handle returned by `NativeProcessPool.acquire()`.
#[pyclass]
pub struct NativeProcessLease {
    lease: Arc<tokio::sync::Mutex<Option<ProcessLease>>>,
}

#[pymethods]
impl NativeProcessLease {
    fn pid(&self, py: Python<'_>) -> PyResult<u32> {
        let rt = runtime()?;
        let lease = Arc::clone(&self.lease);
        py.allow_threads(|| {
            rt.block_on(async move {
                let guard = lease.lock().await;
                guard
                    .as_ref()
                    .map(|l| l.pid())
                    .ok_or_else(|| PyRuntimeError::new_err("lease already released"))
            })
        })
    }

    fn send_line(&self, py: Python<'_>, line: String) -> PyResult<()> {
        let rt = runtime()?;
        let lease = Arc::clone(&self.lease);
        py.allow_threads(|| {
            rt.block_on(async move {
                let guard = lease.lock().await;
                let l = guard
                    .as_ref()
                    .ok_or_else(|| PyRuntimeError::new_err("lease already released"))?;
                l.send_raw_line(&line).await.map_err(to_py_err)
            })
        })
    }

    fn recv_line(&self, py: Python<'_>) -> PyResult<Option<String>> {
        let rt = runtime()?;
        let lease = Arc::clone(&self.lease);
        py.allow_threads(|| {
            rt.block_on(async move {
                let guard = lease.lock().await;
                let l = guard
                    .as_ref()
                    .ok_or_else(|| PyRuntimeError::new_err("lease already released"))?;
                match l.recv_message().await {
                    Ok(val) => serde_json::to_string(&val)
                        .map(Some)
                        .map_err(|e| PyRuntimeError::new_err(e.to_string())),
                    Err(ReaperError::ProcessExited { .. }) => Ok(None),
                    Err(err) => Err(to_py_err(err)),
                }
            })
        })
    }

    fn release(&self, py: Python<'_>) -> PyResult<()> {
        let rt = runtime()?;
        let lease = Arc::clone(&self.lease);
        py.allow_threads(|| {
            rt.block_on(async move {
                let mut guard = lease.lock().await;
                let _ = guard.take();
            })
        });
        Ok(())
    }
}

#[pyfunction]
fn parse_mcp_servers_config(
    raw_json: &str,
) -> PyResult<HashMap<String, (String, Vec<String>, HashMap<String, String>, Option<String>)>> {
    let parsed = parse_mcp_servers_json(raw_json).map_err(to_py_err)?;
    Ok(parsed
        .into_iter()
        .map(|(name, spec)| {
            (
                name,
                (
                    spec.command,
                    spec.args,
                    spec.env.into_iter().collect(),
                    spec.cwd.map(|p| p.to_string_lossy().into_owned()),
                ),
            )
        })
        .collect())
}

#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<NativeManagedProcess>()?;
    m.add_class::<NativeProcessPool>()?;
    m.add_class::<NativeProcessLease>()?;
    m.add_function(wrap_pyfunction!(parse_mcp_servers_config, m)?)?;
    Ok(())
}
