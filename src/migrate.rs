//! The copy job: SCAN the old Redis, copy every key to Valkey, save a checkpoint
//! after each SCAN page so the job can be stopped and resumed at any time.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures::StreamExt;
use redis::aio::MultiplexedConnection;
use redis::{RedisError, RedisResult};
use serde::{Deserialize, Serialize};
use tokio::sync::Semaphore;

use crate::config::Config;
use crate::conn::{self, Conn, SourceNode};

/// Checkpoint stored in Valkey, so a new container can resume.
pub const STATE_KEY: &str = "__migrator:state";
/// Stops two instances (or two clicks) from migrating at once.
const LOCK_KEY: &str = "__migrator:lock";
const LOCK_TTL_MS: u64 = 30_000;
const MAX_ERRORS_SHOWN: usize = 20;
const CHUNK_ITEMS: usize = 500;
const STRING_CHUNK: usize = 1024 * 1024;
const MAX_RETRIES: u32 = 6;

#[derive(Clone, Serialize, Deserialize, Default)]
pub struct NodeCursor {
    pub addr: String,
    /// SCAN cursors are 64-bit; kept as a string so JavaScript doesn't round them.
    pub cursor: String,
    pub done: bool,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Progress {
    /// idle | running | stopping | stopped | done | error
    pub state: String,
    pub message: String,
    /// "dump/restore" or "type-by-type"
    pub mode: String,
    pub total_keys: u64,
    pub scanned: u64,
    pub copied: u64,
    pub skipped: u64,
    pub failed: u64,
    pub bytes: u64,
    pub nodes: Vec<NodeCursor>,
    pub started_at: Option<u64>,
    pub finished_at: Option<u64>,
    /// Seconds spent actually running, across all resumes.
    pub run_secs: f64,
    pub errors: VecDeque<String>,
    /// Set while the job is slowing down to protect the old Redis.
    pub throttle: Option<String>,
    // Filled in by `snapshot()` only.
    #[serde(default)]
    pub keys_per_sec: f64,
    #[serde(default)]
    pub mb_per_sec: f64,
    #[serde(default)]
    pub eta_secs: Option<f64>,
}

impl Default for Progress {
    fn default() -> Self {
        Progress {
            state: "idle".into(),
            message: "Not started.".into(),
            mode: "dump/restore".into(),
            total_keys: 0,
            scanned: 0,
            copied: 0,
            skipped: 0,
            failed: 0,
            bytes: 0,
            nodes: vec![],
            started_at: None,
            finished_at: None,
            run_secs: 0.0,
            errors: VecDeque::new(),
            throttle: None,
            keys_per_sec: 0.0,
            mb_per_sec: 0.0,
            eta_secs: None,
        }
    }
}

/// Counters for the current run, used for speed and ETA.
struct RunClock {
    start: Instant,
    run_secs_before: f64,
    scanned_before: u64,
    bytes_before: u64,
}

pub struct Migrator {
    cfg: Config,
    progress: Mutex<Progress>,
    clock: Mutex<Option<RunClock>>,
    running: AtomicBool,
    stop: AtomicBool,
    instance_id: String,
}

fn now_secs() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0)
}

fn lossy(key: &[u8]) -> String {
    let s = String::from_utf8_lossy(key);
    if s.chars().count() > 80 {
        format!("{}…", s.chars().take(80).collect::<String>())
    } else {
        s.into_owned()
    }
}

/// Errors that mean "the connection is gone", as opposed to "this key is bad".
fn is_connection_error(e: &RedisError) -> bool {
    e.is_io_error() || e.is_timeout() || e.is_connection_dropped() || e.is_connection_refusal()
}

/// RESTORE is blocked or missing on the target: switch to type-by-type copy.
fn is_restore_unsupported(e: &RedisError) -> bool {
    let m = e.to_string().to_ascii_lowercase();
    m.contains("unknown command") || m.contains("noperm") || m.contains("not allowed")
        || m.contains("disabled") || m.contains("not supported") || m.contains("unsupported")
}

/// The target cannot read this DUMP payload (e.g. newer RDB version): copy this key by type.
fn is_payload_incompatible(e: &RedisError) -> bool {
    let m = e.to_string().to_ascii_lowercase();
    m.contains("payload version") || m.contains("bad data format") || m.contains("checksum")
}

enum Outcome {
    Copied(u64),
    Skipped,
    Failed(String),
}

/// Paces the copy to `max_bytes_per_sec`.
struct Throttle {
    start: Instant,
    bytes: u64,
    max_per_sec: u64,
}

impl Throttle {
    fn delay_after(&mut self, bytes: u64) -> Option<Duration> {
        if self.max_per_sec == 0 {
            return None;
        }
        self.bytes += bytes;
        let should_take = Duration::from_secs_f64(self.bytes as f64 / self.max_per_sec as f64);
        should_take.checked_sub(self.start.elapsed()).filter(|d| !d.is_zero())
    }
}

/// Shared state for one run.
struct Run {
    cfg: Config,
    target: Conn,
    memory_usage: bool,
    restore_blocked: AtomicBool,
    budget: Semaphore,
    budget_kb: u32,
    throttle: Mutex<Throttle>,
}

impl Migrator {
    pub fn new(cfg: Config) -> Arc<Migrator> {
        let instance_id = format!("{}-{}", std::process::id(), now_secs());
        Arc::new(Migrator {
            cfg,
            progress: Mutex::new(Progress::default()),
            clock: Mutex::new(None),
            running: AtomicBool::new(false),
            stop: AtomicBool::new(false),
            instance_id,
        })
    }

    /// Loads a saved checkpoint so the page shows where an earlier container stopped.
    pub async fn load_checkpoint(&self) {
        let Ok(Some(saved)) = self.read_checkpoint().await else { return };
        if !self.running.load(Ordering::SeqCst) {
            self.apply_saved(saved);
        }
    }

    /// Reads the checkpoint from Valkey. `Ok(None)` means there is none (never started, or reset).
    async fn read_checkpoint(&self) -> Result<Option<Progress>, String> {
        let (mut target, _) = conn::connect_target(&self.cfg.target).await.map_err(|e| e.to_string())?;
        let saved: Option<String> =
            redis::cmd("GET").arg(STATE_KEY).query_async(&mut target).await.map_err(|e| e.to_string())?;
        Ok(saved.and_then(|s| serde_json::from_str::<Progress>(&s).ok()))
    }

    fn apply_saved(&self, mut p: Progress) {
        if p.state == "running" || p.state == "stopping" {
            p.state = "stopped".into();
            p.message = "Interrupted (the app restarted). Press Resume to continue.".into();
        }
        p.throttle = None;
        *self.progress.lock().unwrap() = p;
    }

    pub fn snapshot(&self) -> Progress {
        let mut p = self.progress.lock().unwrap().clone();
        if let Some(c) = self.clock.lock().unwrap().as_ref() {
            let secs = c.start.elapsed().as_secs_f64();
            p.run_secs = c.run_secs_before + secs;
            if secs > 1.0 {
                let rate = (p.scanned.saturating_sub(c.scanned_before)) as f64 / secs;
                p.keys_per_sec = rate;
                p.mb_per_sec = (p.bytes.saturating_sub(c.bytes_before)) as f64 / secs / 1048576.0;
                if rate > 0.0 && p.total_keys > p.scanned {
                    p.eta_secs = Some((p.total_keys - p.scanned) as f64 / rate);
                }
            }
        }
        p
    }

    pub fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }

    pub async fn start(self: &Arc<Self>) -> Result<(), String> {
        if self.running.swap(true, Ordering::SeqCst) {
            return Err("Already running.".into());
        }
        // Valkey holds the truth: another container may have reset or advanced the job.
        match self.read_checkpoint().await {
            Ok(Some(saved)) => self.apply_saved(saved),
            Ok(None) => *self.progress.lock().unwrap() = Progress::default(),
            Err(e) => {
                self.running.store(false, Ordering::SeqCst);
                return Err(format!("Cannot read the checkpoint from Valkey: {e}"));
            }
        }
        {
            let p = self.progress.lock().unwrap();
            if p.state == "done" {
                self.running.store(false, Ordering::SeqCst);
                return Err("Already finished. Press Reset, then Start, to copy everything again.".into());
            }
        }
        self.stop.store(false, Ordering::SeqCst);
        let me = self.clone();
        tokio::spawn(async move {
            me.run().await;
            let secs = me.snapshot().run_secs;
            me.update(|p| p.run_secs = secs);
            *me.clock.lock().unwrap() = None;
            me.running.store(false, Ordering::SeqCst);
        });
        Ok(())
    }

    pub fn request_stop(&self) -> Result<(), String> {
        if !self.is_running() {
            return Err("Not running.".into());
        }
        self.stop.store(true, Ordering::SeqCst);
        let mut p = self.progress.lock().unwrap();
        p.state = "stopping".into();
        p.message = "Stopping after the current SCAN page…".into();
        Ok(())
    }

    pub async fn reset(&self) -> Result<(), String> {
        if self.is_running() {
            return Err("Stop the migration first.".into());
        }
        let (mut target, _) = conn::connect_target(&self.cfg.target).await.map_err(|e| e.to_string())?;
        redis::cmd("DEL").arg(STATE_KEY).query_async::<()>(&mut target).await.map_err(|e| e.to_string())?;
        *self.progress.lock().unwrap() = Progress::default();
        Ok(())
    }

    fn update(&self, f: impl FnOnce(&mut Progress)) {
        f(&mut self.progress.lock().unwrap());
    }

    fn push_error(&self, msg: String) {
        tracing::warn!("{msg}");
        self.update(|p| {
            p.errors.push_back(msg);
            while p.errors.len() > MAX_ERRORS_SHOWN {
                p.errors.pop_front();
            }
        });
    }

    async fn save_checkpoint(&self, target: &mut Conn) -> RedisResult<()> {
        let json = serde_json::to_string(&self.snapshot()).expect("progress serializes");
        redis::cmd("SET").arg(STATE_KEY).arg(json).query_async(target).await
    }

    async fn run(self: &Arc<Self>) {
        self.update(|p| {
            p.state = "running".into();
            p.message = "Connecting…".into();
            p.throttle = None;
            p.finished_at = None;
            if p.started_at.is_none() {
                p.started_at = Some(now_secs());
            }
        });
        {
            let p = self.progress.lock().unwrap();
            *self.clock.lock().unwrap() = Some(RunClock {
                start: Instant::now(),
                run_secs_before: p.run_secs,
                scanned_before: p.scanned,
                bytes_before: p.bytes,
            });
        }

        let mut attempt = 0u32;
        loop {
            match self.run_once().await {
                Ok(()) => return,
                Err(e) => {
                    attempt += 1;
                    if attempt > MAX_RETRIES || self.stop.load(Ordering::SeqCst) {
                        self.update(|p| {
                            p.state = "error".into();
                            p.message = format!("Stopped on error: {e}. Fix it, then press Resume.");
                            p.throttle = None;
                        });
                        return;
                    }
                    let wait = Duration::from_secs(2u64.pow(attempt.min(5)));
                    self.push_error(format!("connection problem, retry {attempt}/{MAX_RETRIES} in {}s: {e}", wait.as_secs()));
                    self.update(|p| p.message = format!("Connection problem; retrying in {}s…", wait.as_secs()));
                    tokio::time::sleep(wait).await;
                }
            }
        }
    }

    /// One connected pass. Returns Err only for connection-level problems (retryable).
    async fn run_once(self: &Arc<Self>) -> Result<(), String> {
        let cfg = &self.cfg;
        let (mut target, _) = conn::connect_target(&cfg.target).await.map_err(|e| format!("valkey: {e}"))?;
        let (mut nodes, _) = conn::connect_source(&cfg.source).await.map_err(|e| format!("redis: {e}"))?;

        // Lock, so only one copy job runs against this Valkey.
        let got: Option<String> = redis::cmd("SET")
            .arg(LOCK_KEY).arg(&self.instance_id).arg("NX").arg("PX").arg(LOCK_TTL_MS)
            .query_async(&mut target).await.map_err(|e| format!("valkey: {e}"))?;
        if got.is_none() {
            let holder: Option<String> = redis::cmd("GET").arg(LOCK_KEY).query_async(&mut target).await.unwrap_or(None);
            if holder.as_deref() != Some(self.instance_id.as_str()) {
                self.update(|p| {
                    p.state = "error".into();
                    p.message = format!(
                        "Another migrator holds the lock ({}). If it is gone, wait 30s and press Resume.",
                        holder.unwrap_or_default()
                    );
                });
                return Ok(());
            }
        }
        let lock_task = {
            let mut t = target.clone();
            let id = self.instance_id.clone();
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_millis(LOCK_TTL_MS / 3)).await;
                    let holder: Option<String> = redis::cmd("GET").arg(LOCK_KEY).query_async(&mut t).await.unwrap_or(None);
                    if holder.as_deref() == Some(id.as_str()) {
                        let _ = redis::cmd("PEXPIRE").arg(LOCK_KEY).arg(LOCK_TTL_MS).query_async::<()>(&mut t).await;
                    } else {
                        let _ = redis::cmd("SET").arg(LOCK_KEY).arg(&id).arg("NX").arg("PX").arg(LOCK_TTL_MS)
                            .query_async::<Option<String>>(&mut t).await;
                    }
                }
            })
        };

        let result = self.copy_all(&mut target, &mut nodes).await;

        lock_task.abort();
        let holder: Option<String> = redis::cmd("GET").arg(LOCK_KEY).query_async(&mut target).await.unwrap_or(None);
        if holder.as_deref() == Some(self.instance_id.as_str()) {
            let _ = redis::cmd("DEL").arg(LOCK_KEY).query_async::<()>(&mut target).await;
        }
        result
    }

    async fn copy_all(self: &Arc<Self>, target: &mut Conn, nodes: &mut [SourceNode]) -> Result<(), String> {
        let cfg = &self.cfg;

        // Match saved cursors to the current source nodes.
        self.update(|p| {
            let saved = std::mem::take(&mut p.nodes);
            p.nodes = nodes
                .iter()
                .map(|n| {
                    saved.iter().find(|s| s.addr == n.addr).cloned().unwrap_or(NodeCursor {
                        addr: n.addr.clone(),
                        cursor: "0".into(),
                        done: false,
                    })
                })
                .collect();
        });

        let mut total = 0u64;
        for n in nodes.iter_mut() {
            total += redis::cmd("DBSIZE").query_async::<u64>(&mut n.conn).await.map_err(|e| format!("redis {}: {e}", n.addr))?;
        }
        self.update(|p| p.total_keys = total);

        // MEMORY USAGE tells us a key's size before we DUMP it. Some hosts block it.
        let memory_usage = redis::cmd("MEMORY")
            .arg("USAGE").arg("__migrator:none")
            .query_async::<Option<u64>>(&mut nodes[0].conn).await.is_ok();

        // Baseline latency of the old Redis; we back off when it gets much slower.
        let mut baseline = f64::MAX;
        for _ in 0..3 {
            let ms = conn::source_ping(&mut nodes[0]).await.map_err(|e| format!("redis: {e}"))?;
            baseline = baseline.min(ms);
        }

        let budget_kb = (cfg.batch_bytes / 1024).clamp(1, u32::MAX as u64 / 2) as u32;
        let run = Arc::new(Run {
            cfg: cfg.clone(),
            target: target.clone(),
            memory_usage,
            restore_blocked: AtomicBool::new(self.progress.lock().unwrap().mode == "type-by-type"),
            budget: Semaphore::new(budget_kb as usize),
            budget_kb,
            throttle: Mutex::new(Throttle { start: Instant::now(), bytes: 0, max_per_sec: cfg.max_bytes_per_sec }),
        });

        self.update(|p| p.message = "Copying…".into());

        for (i, node) in nodes.iter_mut().enumerate() {
            loop {
                let (cursor, done) = {
                    let p = self.progress.lock().unwrap();
                    (p.nodes[i].cursor.clone(), p.nodes[i].done)
                };
                if done {
                    break;
                }
                if self.stop.load(Ordering::SeqCst) {
                    self.update(|p| {
                        p.state = "stopped".into();
                        p.message = "Stopped. Press Resume to continue where it left off.".into();
                        p.throttle = None;
                    });
                    self.save_checkpoint(target).await.map_err(|e| format!("valkey: {e}"))?;
                    return Ok(());
                }

                self.wait_for_quiet_source(node, baseline).await?;

                let (next, keys): (String, Vec<Vec<u8>>) = redis::cmd("SCAN")
                    .arg(&cursor).arg("COUNT").arg(cfg.scan_count)
                    .query_async(&mut node.conn).await
                    .map_err(|e| format!("redis {}: {e}", node.addr))?;

                let src = node.conn.clone();
                let outcomes: Vec<(Vec<u8>, RedisResult<Outcome>)> = futures::stream::iter(keys)
                    .map(|key| {
                        let run = run.clone();
                        let mut src = src.clone();
                        async move {
                            let r = copy_key(&run, &mut src, &key).await;
                            (key, r)
                        }
                    })
                    .buffer_unordered(cfg.concurrency)
                    .collect()
                    .await;

                // A dropped connection means retry the whole page after reconnecting.
                if let Some((_, Err(e))) = outcomes.iter().find(|(_, r)| matches!(r, Err(e) if is_connection_error(e))) {
                    return Err(e.to_string());
                }

                for (key, r) in outcomes {
                    let outcome = r.unwrap_or_else(|e| Outcome::Failed(e.to_string()));
                    match outcome {
                        Outcome::Copied(b) => self.update(|p| { p.scanned += 1; p.copied += 1; p.bytes += b }),
                        Outcome::Skipped => self.update(|p| { p.scanned += 1; p.skipped += 1 }),
                        Outcome::Failed(msg) => {
                            self.update(|p| { p.scanned += 1; p.failed += 1 });
                            self.push_error(format!("{}: {msg}", lossy(&key)));
                        }
                    }
                }

                let blocked = run.restore_blocked.load(Ordering::SeqCst);
                self.update(|p| {
                    p.nodes[i].cursor = next.clone();
                    p.nodes[i].done = next == "0";
                    p.mode = if blocked { "type-by-type".into() } else { "dump/restore".into() };
                });
                self.save_checkpoint(target).await.map_err(|e| format!("valkey: {e}"))?;
            }
        }

        self.update(|p| {
            p.state = "done".into();
            p.finished_at = Some(now_secs());
            p.throttle = None;
            p.message = if p.failed == 0 {
                "Done. Keys changed in the old Redis after they were copied are not updated: Reset + Start to copy again.".into()
            } else {
                format!("Done with {} failed keys (see errors). Reset + Start copies everything again.", p.failed)
            };
        });
        self.save_checkpoint(target).await.map_err(|e| format!("valkey: {e}"))?;
        Ok(())
    }

    /// Pauses while the old Redis answers much slower than normal.
    async fn wait_for_quiet_source(&self, node: &mut SourceNode, baseline: f64) -> Result<(), String> {
        let limit = baseline * 3.0 + 20.0;
        loop {
            let ms = conn::source_ping(node).await.map_err(|e| format!("redis {}: {e}", node.addr))?;
            if ms <= limit || self.stop.load(Ordering::SeqCst) {
                self.update(|p| p.throttle = None);
                return Ok(());
            }
            self.update(|p| {
                p.throttle = Some(format!(
                    "Old Redis is slow ({ms:.0} ms, normal {baseline:.0} ms). Pausing to let it breathe…"
                ))
            });
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }
}

/// Copies one key. `Err` is returned only for connection errors; key problems are `Outcome::Failed`.
async fn copy_key(run: &Run, src: &mut MultiplexedConnection, key: &[u8]) -> RedisResult<Outcome> {
    // Never copy this tool's own bookkeeping keys (they'd overwrite the checkpoint).
    if key.starts_with(b"__migrator:") {
        return Ok(Outcome::Skipped);
    }
    // One round trip for type, TTL and (when allowed) size.
    let mut pipe = redis::pipe();
    pipe.cmd("TYPE").arg(key).cmd("PTTL").arg(key);
    let (kind, pttl, mem): (String, i64, Option<u64>) = if run.memory_usage {
        pipe.cmd("MEMORY").arg("USAGE").arg(key);
        pipe.query_async(src).await?
    } else {
        let (k, t): (String, i64) = pipe.query_async(src).await?;
        (k, t, None)
    };
    if kind == "none" || pttl == -2 {
        return Ok(Outcome::Skipped); // expired or deleted since SCAN
    }
    let ttl_ms = if pttl > 0 { pttl as u64 } else { 0 };

    let size = match mem {
        Some(m) => m,
        None => estimate_size(src, key, &kind).await?,
    };
    let big = size > run.cfg.big_key_bytes;

    // Hold `size` worth of the memory budget while this key is in flight.
    // Big keys are streamed in chunks, so they only need a chunk's worth.
    let want_kb = if big { (STRING_CHUNK / 1024) as u64 } else { size / 1024 + 1 };
    let permits = want_kb.clamp(1, run.budget_kb as u64) as u32;
    let _permit = run.budget.acquire_many(permits).await.expect("semaphore never closed");

    let mut target = run.target.clone();
    let result = if !big && !run.restore_blocked.load(Ordering::SeqCst) {
        match dump_restore(src, &mut target, key, ttl_ms).await {
            Ok(Some(b)) => Ok(Outcome::Copied(b)),
            Ok(None) => Ok(Outcome::Skipped),
            Err(e) if is_connection_error(&e) => return Err(e),
            Err(e) if is_restore_unsupported(&e) => {
                if !run.restore_blocked.swap(true, Ordering::SeqCst) {
                    tracing::warn!("RESTORE not available on target ({e}); switching to type-by-type copy");
                }
                copy_by_type(src, &mut target, key, &kind, ttl_ms).await
            }
            Err(e) if is_payload_incompatible(&e) => copy_by_type(src, &mut target, key, &kind, ttl_ms).await,
            Err(e) => Ok(Outcome::Failed(e.to_string())),
        }
    } else {
        copy_by_type(src, &mut target, key, &kind, ttl_ms).await
    };
    let result = match result {
        Err(e) if !is_connection_error(&e) => Ok(Outcome::Failed(e.to_string())),
        other => other,
    };

    if let Ok(Outcome::Copied(bytes)) = &result {
        let delay = run.throttle.lock().unwrap().delay_after(*bytes);
        if let Some(d) = delay {
            tokio::time::sleep(d).await;
        }
    }
    result
}

/// Size guess from the element count, for hosts that block MEMORY USAGE.
async fn estimate_size(src: &mut MultiplexedConnection, key: &[u8], kind: &str) -> RedisResult<u64> {
    let len_cmd = match kind {
        "string" => "STRLEN",
        "hash" => "HLEN",
        "list" => "LLEN",
        "set" => "SCARD",
        "zset" => "ZCARD",
        "stream" => "XLEN",
        _ => return Ok(0),
    };
    let n: u64 = redis::cmd(len_cmd).arg(key).query_async(src).await?;
    // Strings report bytes; for collections assume ~100 bytes per element.
    Ok(if kind == "string" { n } else { n * 100 })
}

/// DUMP on the source, RESTORE ... REPLACE on the target. Keeps type, TTL and stream groups.
async fn dump_restore(src: &mut MultiplexedConnection, target: &mut Conn, key: &[u8], ttl_ms: u64) -> RedisResult<Option<u64>> {
    let payload: Option<Vec<u8>> = redis::cmd("DUMP").arg(key).query_async(src).await?;
    let Some(payload) = payload else { return Ok(None) };
    redis::cmd("RESTORE").arg(key).arg(ttl_ms).arg(&payload).arg("REPLACE").query_async::<()>(target).await?;
    Ok(Some(payload.len() as u64))
}

/// Copies a key with normal read/write commands, in chunks, so big keys never
/// block the old Redis and never sit fully in memory.
async fn copy_by_type(src: &mut MultiplexedConnection, target: &mut Conn, key: &[u8], kind: &str, ttl_ms: u64) -> RedisResult<Outcome> {
    let mut bytes = 0u64;
    redis::cmd("DEL").arg(key).query_async::<()>(target).await?;

    match kind {
        "string" => {
            let len: usize = redis::cmd("STRLEN").arg(key).query_async(src).await?;
            let mut off = 0usize;
            loop {
                let chunk: Vec<u8> = redis::cmd("GETRANGE").arg(key).arg(off).arg(off + STRING_CHUNK - 1).query_async(src).await?;
                let cmd = if off == 0 { "SET" } else { "APPEND" };
                redis::cmd(cmd).arg(key).arg(&chunk).query_async::<()>(target).await?;
                bytes += chunk.len() as u64;
                off += STRING_CHUNK;
                if chunk.len() < STRING_CHUNK || off >= len {
                    break;
                }
            }
        }
        "hash" | "set" | "zset" => {
            let (scan, write) = match kind {
                "hash" => ("HSCAN", "HSET"),
                "set" => ("SSCAN", "SADD"),
                _ => ("ZSCAN", "ZADD"),
            };
            let mut cursor = "0".to_string();
            loop {
                let (next, items): (String, Vec<Vec<u8>>) =
                    redis::cmd(scan).arg(key).arg(&cursor).arg("COUNT").arg(CHUNK_ITEMS).query_async(src).await?;
                if !items.is_empty() {
                    let mut c = redis::cmd(write);
                    c.arg(key);
                    if kind == "zset" {
                        // ZSCAN gives member,score; ZADD wants score,member.
                        for pair in items.chunks(2) {
                            c.arg(&pair[1]).arg(&pair[0]);
                        }
                    } else {
                        c.arg(&items);
                    }
                    c.query_async::<()>(target).await?;
                    bytes += items.iter().map(|i| i.len() as u64).sum::<u64>();
                }
                if next == "0" {
                    break;
                }
                cursor = next;
            }
        }
        "list" => {
            let len: usize = redis::cmd("LLEN").arg(key).query_async(src).await?;
            let mut start = 0usize;
            while start < len {
                let items: Vec<Vec<u8>> =
                    redis::cmd("LRANGE").arg(key).arg(start).arg(start + CHUNK_ITEMS - 1).query_async(src).await?;
                if items.is_empty() {
                    break;
                }
                redis::cmd("RPUSH").arg(key).arg(&items).query_async::<()>(target).await?;
                bytes += items.iter().map(|i| i.len() as u64).sum::<u64>();
                start += CHUNK_ITEMS;
            }
        }
        "stream" => {
            let mut from = "-".to_string();
            loop {
                let entries: Vec<(String, Vec<Vec<u8>>)> =
                    redis::cmd("XRANGE").arg(key).arg(&from).arg("+").arg("COUNT").arg(CHUNK_ITEMS).query_async(src).await?;
                let Some((last, _)) = entries.last() else { break };
                from = format!("({last}");
                let n = entries.len();
                let mut pipe = redis::pipe();
                for (id, fields) in &entries {
                    pipe.cmd("XADD").arg(key).arg(id).arg(fields).ignore();
                    bytes += fields.iter().map(|f| f.len() as u64).sum::<u64>();
                }
                pipe.query_async::<()>(target).await?;
                if n < CHUNK_ITEMS {
                    break;
                }
            }
        }
        other => {
            return Ok(Outcome::Failed(format!(
                "type '{other}' can only be copied with DUMP/RESTORE, which failed or is blocked"
            )));
        }
    }

    if ttl_ms > 0 {
        redis::cmd("PEXPIRE").arg(key).arg(ttl_ms).query_async::<()>(target).await?;
    }
    Ok(Outcome::Copied(bytes))
}
