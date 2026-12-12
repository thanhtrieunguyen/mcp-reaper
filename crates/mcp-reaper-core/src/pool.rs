//! Keyed MCP process pool with RAII `ProcessLease` guards, semaphore concurrency
//! bounds, idle TTL eviction, circuit breaker protection, and live metrics.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::ops::Deref;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::{OwnedSemaphorePermit, RwLock, Semaphore, watch};
use tokio::task::{JoinHandle, JoinSet};

use crate::config::{PoolConfig, ServerSpec};
use crate::error::{ReaperError, Result};
use crate::mcp_config::load_mcp_servers_file;
use crate::os::{ExitReport, OsProcessBackend, default_backend};
use crate::supervisor::{CircuitBreaker, ManagedProcess};

/// Summary returned by `ProcessPool::shutdown_all`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ShutdownSummary {
    /// Number of pooled idle processes torn down.
    pub processes_terminated: usize,
    /// Number of processes that exited gracefully via EOF or SIGTERM.
    pub graceful_exits: usize,
    /// Number of processes that required hard force-kill.
    pub force_killed: usize,
}

/// Outcome of pre-warming named MCP server definitions into a `ProcessPool`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PrewarmReport {
    /// Server names whose initial process spawned cleanly and moved into the idle queue.
    pub warmed: Vec<String>,
    /// Server names that failed to pre-warm paired with their error messages.
    pub failed: BTreeMap<String, String>,
}

/// Point-in-time metrics snapshot for observability and telemetry.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PoolMetricsSnapshot {
    /// Currently checked-out leases across all keys.
    pub active_leases: usize,
    /// Currently idle processes sitting in pool queues.
    pub idle_instances: usize,
    /// Total cold spawns completed since pool creation.
    pub total_spawns: u64,
    /// Total acquisitions served from warm idle instances.
    pub pool_hits: u64,
    /// Total idle instances evicted after exceeding `idle_ttl`.
    pub idle_evictions: u64,
    /// Total failed spawns or crashed leases recorded by circuit breakers.
    pub total_failures: u64,
    /// Total acquisitions rejected while a circuit breaker was open.
    pub circuit_breaker_rejections: u64,
}

struct IdleInstance {
    process: ManagedProcess,
    last_returned_at: Instant,
    key_slot: OwnedSemaphorePermit,
    global_slot: OwnedSemaphorePermit,
}

struct PoolEntry {
    semaphore: Arc<Semaphore>,
    process_slots: Arc<Semaphore>,
    idle_queue: Mutex<VecDeque<IdleInstance>>,
    circuit_breaker: Mutex<CircuitBreaker>,
}

struct PoolInner {
    config: PoolConfig,
    backend: Box<dyn OsProcessBackend>,
    global_semaphore: Arc<Semaphore>,
    process_slots: Arc<Semaphore>,
    changes: watch::Sender<u64>,
    entries: Mutex<HashMap<[u8; 32], Arc<PoolEntry>>>,
    closed: AtomicBool,
    evictor_started: AtomicBool,
    evictor_handle: Mutex<Option<JoinHandle<()>>>,
    active_leases: AtomicUsize,
    idle_instances: AtomicUsize,
    total_spawns: AtomicU64,
    pool_hits: AtomicU64,
    idle_evictions: AtomicU64,
    total_failures: AtomicU64,
    circuit_breaker_rejections: AtomicU64,
}

/// Thread-safe, cloneable keyed pool of supervised MCP stdio processes.
#[derive(Clone)]
pub struct ProcessPool {
    inner: Arc<PoolInner>,
}

impl ProcessPool {
    /// Creates a new `ProcessPool` with the default OS containment backend.
    pub fn new(config: PoolConfig) -> Result<Self> {
        Self::with_backend(config, default_backend())
    }

    /// Creates a new `ProcessPool` with an explicit `OsProcessBackend`.
    pub fn with_backend(config: PoolConfig, backend: Box<dyn OsProcessBackend>) -> Result<Self> {
        if config.max_instances_per_key == 0 {
            return Err(ReaperError::InvalidConfig(
                "PoolConfig::max_instances_per_key must be > 0".to_string(),
            ));
        }
        if config.max_total_instances < config.max_instances_per_key {
            return Err(ReaperError::InvalidConfig(
                "PoolConfig::max_total_instances must be >= max_instances_per_key".to_string(),
            ));
        }

        let inner = Arc::new(PoolInner {
            global_semaphore: Arc::new(Semaphore::new(config.max_total_instances)),
            process_slots: Arc::new(Semaphore::new(config.max_total_instances)),
            changes: watch::channel(0).0,
            config,
            backend,
            entries: Mutex::new(HashMap::new()),
            closed: AtomicBool::new(false),
            evictor_started: AtomicBool::new(false),
            evictor_handle: Mutex::new(None),
            active_leases: AtomicUsize::new(0),
            idle_instances: AtomicUsize::new(0),
            total_spawns: AtomicU64::new(0),
            pool_hits: AtomicU64::new(0),
            idle_evictions: AtomicU64::new(0),
            total_failures: AtomicU64::new(0),
            circuit_breaker_rejections: AtomicU64::new(0),
        });

        let pool = Self { inner };
        pool.ensure_evictor_started();
        Ok(pool)
    }

    fn ensure_evictor_started(&self) {
        if self.inner.config.idle_ttl.is_zero() {
            return;
        }
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        if self
            .inner
            .evictor_started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }

        let weak = Arc::downgrade(&self.inner);
        let interval = (self.inner.config.idle_ttl / 4).max(Duration::from_millis(20));

        let handle = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
                let Some(inner) = weak.upgrade() else {
                    break;
                };
                if inner.closed.load(Ordering::Acquire) {
                    break;
                }
                evict_expired_idle(&inner).await;
            }
        });

        if let Ok(mut guard) = self.inner.evictor_handle.lock() {
            *guard = Some(handle);
        }
    }

    fn entry_for_key(&self, key: [u8; 32]) -> Result<Arc<PoolEntry>> {
        let mut map = self
            .inner
            .entries
            .lock()
            .map_err(|_| ReaperError::InternalChannelClosed("pool entries mutex"))?;
        Ok(Arc::clone(map.entry(key).or_insert_with(|| {
            Arc::new(PoolEntry {
                semaphore: Arc::new(Semaphore::new(self.inner.config.max_instances_per_key)),
                process_slots: Arc::new(Semaphore::new(self.inner.config.max_instances_per_key)),
                idle_queue: Mutex::new(VecDeque::new()),
                circuit_breaker: Mutex::new(CircuitBreaker::new(self.inner.config.backoff_policy)),
            })
        })))
    }

    /// Acquires an exclusive `ProcessLease` for `spec`, reusing a healthy idle instance
    /// when available or cold-spawning a new contained process otherwise.
    pub async fn acquire(&self, spec: &ServerSpec) -> Result<ProcessLease> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(ReaperError::PoolClosed);
        }
        self.ensure_evictor_started();

        let key = spec.canonical_hash();
        let entry = self.entry_for_key(key)?;

        let backoff_delay = {
            let cb = entry
                .circuit_breaker
                .lock()
                .map_err(|_| ReaperError::InternalChannelClosed("circuit breaker mutex"))?;
            let now = Instant::now();
            if let Some(retry_after) = cb.open_remaining(now) {
                self.inner
                    .circuit_breaker_rejections
                    .fetch_add(1, Ordering::Relaxed);
                return Err(ReaperError::CircuitBreakerOpen { retry_after });
            }
            let failures = cb.consecutive_failures();
            if failures > 0 {
                // Use equal-jitter truncated exponential backoff within [cap/2, cap]
                // so repeated crash-loop attempts always back off measurably.
                let cap = self
                    .inner
                    .config
                    .backoff_policy
                    .ceiling_for_attempt(failures);
                let half = cap / 2;
                let jitter = self.inner.config.backoff_policy.jittered_delay(failures) / 2;
                Some(half + jitter)
            } else {
                None
            }
        };

        if let Some(delay) = backoff_delay {
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
        }

        let acquire_deadline = tokio::time::Instant::now() + self.inner.config.acquire_timeout;

        let key_permit = tokio::time::timeout_at(
            acquire_deadline,
            Arc::clone(&entry.semaphore).acquire_owned(),
        )
        .await
        .map_err(|_| ReaperError::AcquireTimeout(self.inner.config.acquire_timeout))?
        .map_err(|_| ReaperError::PoolClosed)?;

        let global_permit = tokio::time::timeout_at(
            acquire_deadline,
            Arc::clone(&self.inner.global_semaphore).acquire_owned(),
        )
        .await
        .map_err(|_| ReaperError::AcquireTimeout(self.inner.config.acquire_timeout))?
        .map_err(|_| ReaperError::PoolClosed)?;

        if self.inner.closed.load(Ordering::Acquire) {
            return Err(ReaperError::PoolClosed);
        }

        // Lifetime slots remain attached to idle processes, so the limits count
        // actual processes rather than only the currently checked-out leases.
        let mut changes = self.inner.changes.subscribe();
        let key_slot = loop {
            if self.inner.closed.load(Ordering::Acquire) {
                return Err(ReaperError::PoolClosed);
            }
            if let Some(idle) = pop_idle(&entry) {
                self.inner.idle_instances.fetch_sub(1, Ordering::AcqRel);
                if idle.process.is_alive()
                    && idle.last_returned_at.elapsed() <= self.inner.config.idle_ttl
                    && health_probe(&idle.process, self.inner.config.probe_timeout).await
                    && idle.process.mark_busy().is_ok()
                {
                    self.inner.pool_hits.fetch_add(1, Ordering::Relaxed);
                    self.inner.active_leases.fetch_add(1, Ordering::AcqRel);
                    return Ok(ProcessLease {
                        process: Some(idle.process),
                        tainted: false,
                        discard: false,
                        _key_permit: key_permit,
                        _global_permit: global_permit,
                        key_slot: Some(idle.key_slot),
                        global_slot: Some(idle.global_slot),
                        entry,
                        pool: Arc::clone(&self.inner),
                    });
                }
                self.evict_for_acquire(idle, acquire_deadline).await?;
                continue;
            }
            if let Ok(slot) = Arc::clone(&entry.process_slots).try_acquire_owned() {
                break slot;
            }
            tokio::select! {
                result = Arc::clone(&entry.process_slots).acquire_owned() => {
                    break result.map_err(|_| ReaperError::PoolClosed)?;
                }
                _ = changes.changed() => {}
                _ = tokio::time::sleep_until(acquire_deadline) => return Err(ReaperError::AcquireTimeout(self.inner.config.acquire_timeout)),
            }
        };
        let global_slot = loop {
            if self.inner.closed.load(Ordering::Acquire) {
                return Err(ReaperError::PoolClosed);
            }
            if let Ok(slot) = Arc::clone(&self.inner.process_slots).try_acquire_owned() {
                break slot;
            }
            if let Some(idle) = pop_any_idle(&self.inner) {
                self.inner.idle_instances.fetch_sub(1, Ordering::AcqRel);
                self.evict_for_acquire(idle, acquire_deadline).await?;
                continue;
            }
            tokio::select! {
                result = Arc::clone(&self.inner.process_slots).acquire_owned() => {
                    break result.map_err(|_| ReaperError::PoolClosed)?;
                }
                _ = changes.changed() => {}
                _ = tokio::time::sleep_until(acquire_deadline) => return Err(ReaperError::AcquireTimeout(self.inner.config.acquire_timeout)),
            }
        };
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(ReaperError::PoolClosed);
        }

        match ManagedProcess::spawn_with_backend(
            spec,
            self.inner.config.shutdown_policy,
            self.inner.backend.as_ref(),
        )
        .await
        {
            Ok(proc) => {
                // Do NOT reset circuit breaker until the process survives and returns healthy,
                // otherwise crash-looping binaries that exit immediately after exec reset the breaker.
                proc.mark_busy()?;
                self.inner.total_spawns.fetch_add(1, Ordering::Relaxed);
                self.inner.active_leases.fetch_add(1, Ordering::AcqRel);
                Ok(ProcessLease {
                    process: Some(proc),
                    tainted: false,
                    discard: false,
                    _key_permit: key_permit,
                    _global_permit: global_permit,
                    key_slot: Some(key_slot),
                    global_slot: Some(global_slot),
                    entry,
                    pool: Arc::clone(&self.inner),
                })
            }
            Err(err) => {
                self.inner.total_failures.fetch_add(1, Ordering::Relaxed);
                if let Ok(mut cb) = entry.circuit_breaker.lock() {
                    let _ = cb.record_failure(Instant::now());
                }
                Err(err)
            }
        }
    }

    async fn evict_for_acquire(
        &self,
        idle: IdleInstance,
        deadline: tokio::time::Instant,
    ) -> Result<()> {
        // Cleanup must outlive an acquiring caller that times out or is cancelled.
        let cleanup = tokio::spawn(async move {
            let _ = idle.process.shutdown().await;
            drop(idle);
        });
        tokio::time::timeout_at(deadline, cleanup)
            .await
            .map_err(|_| ReaperError::AcquireTimeout(self.inner.config.acquire_timeout))?
            .map_err(|_| ReaperError::InternalChannelClosed("idle eviction task"))?;
        if tokio::time::Instant::now() >= deadline {
            return Err(ReaperError::AcquireTimeout(
                self.inner.config.acquire_timeout,
            ));
        }
        Ok(())
    }

    /// Shuts down all idle processes across every key and prevents new acquisitions.
    pub async fn shutdown_all(&self) -> ShutdownSummary {
        self.inner.closed.store(true, Ordering::Release);
        if let Ok(mut h) = self.inner.evictor_handle.lock() {
            if let Some(handle) = h.take() {
                handle.abort();
            }
        }

        let entries: Vec<Arc<PoolEntry>> = self
            .inner
            .entries
            .lock()
            .map(|m| m.values().cloned().collect())
            .unwrap_or_default();

        let mut to_shutdown = Vec::new();
        for entry in entries {
            if let Ok(mut queue) = entry.idle_queue.lock() {
                while let Some(idle) = queue.pop_front() {
                    self.inner.idle_instances.fetch_sub(1, Ordering::AcqRel);
                    to_shutdown.push(idle);
                }
            }
        }

        let mut summary = ShutdownSummary::default();
        for idle in to_shutdown {
            let report = idle.process.shutdown().await;
            summary.processes_terminated += 1;
            match report {
                ExitReport::GracefulEof(_)
                | ExitReport::GracefulTerm(_)
                | ExitReport::AlreadyExited(_) => summary.graceful_exits += 1,
                ExitReport::ForceKilled(_) => summary.force_killed += 1,
            }
        }
        summary
    }

    /// Pre-warms named MCP servers with bounded startup concurrency (`max_concurrency`).
    ///
    /// Each successfully spawned lease is immediately returned to the pool's idle queue so
    /// subsequent `acquire()` calls hit a warm process. Per-server startup errors are captured
    /// in `PrewarmReport::failed` rather than aborting sibling servers.
    pub async fn prewarm<I, S>(&self, specs: I, max_concurrency: usize) -> Result<PrewarmReport>
    where
        I: IntoIterator<Item = (S, ServerSpec)>,
        S: Into<String>,
    {
        if max_concurrency == 0 {
            return Err(ReaperError::InvalidConfig(
                "prewarm max_concurrency must be > 0".to_string(),
            ));
        }
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(ReaperError::PoolClosed);
        }

        let sem = Arc::new(Semaphore::new(max_concurrency));
        let mut join_set = JoinSet::new();

        for (name, spec) in specs {
            let name = name.into();
            let pool = self.clone();
            let sem = Arc::clone(&sem);
            join_set.spawn(async move {
                let _permit = sem
                    .acquire_owned()
                    .await
                    .map_err(|_| ReaperError::InternalChannelClosed("prewarm semaphore"));
                match _permit {
                    Ok(_guard) => match pool.acquire(&spec).await {
                        Ok(lease) => {
                            drop(lease);
                            (name, Ok(()))
                        }
                        Err(err) => (name, Err(err.to_string())),
                    },
                    Err(err) => (name, Err(err.to_string())),
                }
            });
        }

        let mut report = PrewarmReport::default();
        while let Some(res) = join_set.join_next().await {
            match res {
                Ok((name, Ok(()))) => report.warmed.push(name),
                Ok((name, Err(err))) => {
                    report.failed.insert(name, err);
                }
                Err(join_err) => {
                    report
                        .failed
                        .insert("<task>".to_string(), join_err.to_string());
                }
            }
        }
        report.warmed.sort();
        Ok(report)
    }

    /// Loads `claude_desktop_config.json` / `mcp.json` and pre-warms its stdio servers.
    pub async fn prewarm_from_file(
        &self,
        path: impl AsRef<Path>,
        max_concurrency: usize,
    ) -> Result<PrewarmReport> {
        let specs = load_mcp_servers_file(path)?;
        self.prewarm(specs, max_concurrency).await
    }

    /// Returns a point-in-time snapshot of pool metrics.
    #[must_use]
    pub fn metrics(&self) -> PoolMetricsSnapshot {
        PoolMetricsSnapshot {
            active_leases: self.inner.active_leases.load(Ordering::Acquire),
            idle_instances: self.inner.idle_instances.load(Ordering::Acquire),
            total_spawns: self.inner.total_spawns.load(Ordering::Relaxed),
            pool_hits: self.inner.pool_hits.load(Ordering::Relaxed),
            idle_evictions: self.inner.idle_evictions.load(Ordering::Relaxed),
            total_failures: self.inner.total_failures.load(Ordering::Relaxed),
            circuit_breaker_rejections: self
                .inner
                .circuit_breaker_rejections
                .load(Ordering::Relaxed),
        }
    }
}

/// Exclusive RAII lease for a pooled `ManagedProcess`.
///
/// Dropping a healthy `ProcessLease` returns the process to the pool's idle queue.
/// Dropping a tainted or crashed `ProcessLease` records a failure on the key's
/// circuit breaker and tears down the process tree asynchronously.
pub struct ProcessLease {
    process: Option<ManagedProcess>,
    tainted: bool,
    discard: bool,
    _key_permit: OwnedSemaphorePermit,
    _global_permit: OwnedSemaphorePermit,
    key_slot: Option<OwnedSemaphorePermit>,
    global_slot: Option<OwnedSemaphorePermit>,
    entry: Arc<PoolEntry>,
    pool: Arc<PoolInner>,
}

impl ProcessLease {
    /// Marks this lease as tainted so it will be torn down rather than returned to the idle pool.
    pub fn taint(&mut self) {
        self.tainted = true;
    }

    /// Returns the underlying `ManagedProcess` reference.
    #[must_use]
    pub fn process(&self) -> Option<&ManagedProcess> {
        self.process.as_ref()
    }

    /// Explicitly shuts down the leased process instead of returning it to the idle queue.
    pub async fn terminate(mut self) -> Option<ExitReport> {
        self.tainted = true;
        if let Some(proc) = self.process.take() {
            self.pool.active_leases.fetch_sub(1, Ordering::AcqRel);
            return Some(proc.shutdown().await);
        }
        None
    }
}

impl Deref for ProcessLease {
    type Target = ManagedProcess;

    fn deref(&self) -> &Self::Target {
        // `process` is always `Some` until `terminate()` or `Drop` consumes `self`.
        match self.process.as_ref() {
            Some(p) => p,
            None => unreachable!("ProcessLease dereferenced after consumption"),
        }
    }
}

impl Drop for ProcessLease {
    fn drop(&mut self) {
        let Some(proc) = self.process.take() else {
            return;
        };
        self.pool.active_leases.fetch_sub(1, Ordering::AcqRel);

        let key_slot = self.key_slot.take();
        let global_slot = self.global_slot.take();
        let alive = proc.is_alive();
        let closed = self.pool.closed.load(Ordering::Acquire);

        if !alive || self.tainted {
            self.pool.total_failures.fetch_add(1, Ordering::Relaxed);
            if let Ok(mut cb) = self.entry.circuit_breaker.lock() {
                let _ = cb.record_failure(Instant::now());
            }
        }

        if !alive || self.tainted || self.discard || closed || proc.mark_ready().is_err() {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    let _ = proc.shutdown().await;
                    drop((key_slot, global_slot));
                });
            } else {
                drop(proc);
                drop((key_slot, global_slot));
            }
            return;
        }

        // Process survived its lease healthy: reset the key's circuit breaker.
        if let Ok(mut cb) = self.entry.circuit_breaker.lock() {
            cb.record_success();
        }
        if let Ok(mut queue) = self.entry.idle_queue.lock() {
            if !self.pool.closed.load(Ordering::Acquire) {
                if let (Some(key_slot), Some(global_slot)) = (key_slot, global_slot) {
                    queue.push_back(IdleInstance {
                        process: proc,
                        last_returned_at: Instant::now(),
                        key_slot,
                        global_slot,
                    });
                    self.pool.idle_instances.fetch_add(1, Ordering::AcqRel);
                    self.pool.changes.send_modify(|v| *v = v.wrapping_add(1));
                    return;
                }
            }
        }
        drop(proc);
    }
}

/// A lease shared by language bindings, allowing simultaneous reads and writes.
/// Releasing cancels outstanding I/O before returning or discarding the process.
/// Dropping a pending I/O future invalidates the stream and prevents reuse.
pub struct SharedProcessLease {
    lease: RwLock<Option<ProcessLease>>,
    released: watch::Sender<bool>,
    cancelled_io: AtomicBool,
}

// Drop this before the read lock so release observes an interrupted operation.
struct PendingLeaseIo<'a>(Option<&'a SharedProcessLease>);

impl Drop for PendingLeaseIo<'_> {
    fn drop(&mut self) {
        if let Some(lease) = self.0 {
            if !lease.cancelled_io.swap(true, Ordering::AcqRel) {
                lease.released.send_replace(true);
            }
        }
    }
}

impl SharedProcessLease {
    #[must_use]
    pub fn new(lease: ProcessLease) -> Self {
        let (released, _) = watch::channel(false);
        Self {
            lease: RwLock::new(Some(lease)),
            released,
            cancelled_io: AtomicBool::new(false),
        }
    }

    pub async fn pid(&self) -> Result<u32> {
        let guard = self.lease.read().await;
        guard
            .as_ref()
            .map(|lease| lease.pid())
            .ok_or(ReaperError::InternalChannelClosed("lease already released"))
    }

    pub async fn send_raw_line(&self, line: &str) -> Result<()> {
        let guard = self.lease.read().await;
        let lease = guard
            .as_ref()
            .ok_or(ReaperError::InternalChannelClosed("lease already released"))?;
        let mut released = self.released.subscribe();
        let mut pending = PendingLeaseIo(Some(self));
        tokio::select! {
            biased;
            _ = released.wait_for(|closed| *closed) => {
                Err(ReaperError::InternalChannelClosed("lease closed or I/O interrupted"))
            }
            result = lease.send_raw_line(line) => {
                pending.0 = None;
                result
            }
        }
    }

    pub async fn recv_message(&self) -> Result<serde_json::Value> {
        let guard = self.lease.read().await;
        let lease = guard
            .as_ref()
            .ok_or(ReaperError::InternalChannelClosed("lease already released"))?;
        let mut released = self.released.subscribe();
        let mut pending = PendingLeaseIo(Some(self));
        tokio::select! {
            biased;
            _ = released.wait_for(|closed| *closed) => {
                Err(ReaperError::InternalChannelClosed("lease closed or I/O interrupted"))
            }
            result = lease.recv_message() => {
                pending.0 = None;
                result
            }
        }
    }

    pub async fn release(&self) {
        self.released.send_replace(true);
        let mut guard = self.lease.write().await;
        if let Some(mut lease) = guard.take() {
            if self.cancelled_io.load(Ordering::Acquire) {
                lease.discard = true;
            }
            drop(lease);
        }
    }
}

impl Drop for SharedProcessLease {
    fn drop(&mut self) {
        if *self.cancelled_io.get_mut() {
            if let Some(lease) = self.lease.get_mut().as_mut() {
                lease.discard = true;
            }
        }
    }
}

fn pop_any_idle(inner: &PoolInner) -> Option<IdleInstance> {
    let entries = inner.entries.lock().ok()?;
    for entry in entries.values() {
        if let Some(idle) = pop_idle(entry) {
            return Some(idle);
        }
    }
    None
}

fn pop_idle(entry: &PoolEntry) -> Option<IdleInstance> {
    entry.idle_queue.lock().ok()?.pop_front()
}

async fn health_probe(proc: &ManagedProcess, timeout: Duration) -> bool {
    let check = async { proc.is_alive() };
    matches!(tokio::time::timeout(timeout, check).await, Ok(true))
}

async fn evict_expired_idle(inner: &PoolInner) {
    let entries: Vec<Arc<PoolEntry>> = inner
        .entries
        .lock()
        .map(|m| m.values().cloned().collect())
        .unwrap_or_default();

    let now = Instant::now();
    let mut expired = Vec::new();

    for entry in entries {
        if let Ok(mut queue) = entry.idle_queue.lock() {
            let mut retained = VecDeque::with_capacity(queue.len());
            while let Some(idle) = queue.pop_front() {
                if now.saturating_duration_since(idle.last_returned_at) >= inner.config.idle_ttl
                    || !idle.process.is_alive()
                {
                    inner.idle_instances.fetch_sub(1, Ordering::AcqRel);
                    inner.idle_evictions.fetch_add(1, Ordering::Relaxed);
                    expired.push(idle);
                } else {
                    retained.push_back(idle);
                }
            }
            *queue = retained;
        }
    }

    for idle in expired {
        let _ = idle.process.shutdown().await;
    }
}
