// Rebuild trigger for embedded static UI assets
use crate::codec::{LivenCodec, LivenFrame};
use crate::error::{LivenError, WireError};
use crate::executor::{
    EngineBlockingGuard, PreparedSubscription, execute_query_for_access_cancellable,
    execute_query_stream_for_access, prepare_pipeline_subscription, prepare_tail_subscription,
    validate_live_pipeline,
};
use crate::parser::{parse_query, parse_tail_query};
use crate::security::{AUTH_SYSTEM_STREAM, AccessPolicy, StreamRule};
use crate::storage::StorageEngine;
use crate::types::{DataValue, ExportFormat, PipelineStage, Query, Record};
use axum::{
    Json, Router,
    body::Body,
    extract::{
        ConnectInfo, State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use futures_util::{sink::SinkExt, stream::StreamExt};
use serde::{Deserialize, Serialize};
use std::fs::File;
use std::io::{BufReader, IsTerminal};
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
#[cfg(feature = "test-hooks")]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tower_http::cors::CorsLayer;
use tracing::info;

#[derive(rust_embed::RustEmbed)]
#[folder = "ui/dist/"]
struct Assets;

use axum::extract::Query as AxumQuery;
use std::collections::HashMap;

use std::sync::Mutex;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthKeyRecord {
    pub key_id: String,
    pub role: String,
    pub auth_key: String,
    pub status: String,
    #[serde(default)]
    pub allowed_tags: Vec<u32>,
    #[serde(default)]
    pub stream_rules: Vec<StreamRule>,
}

pub struct SessionInfo {
    pub user_id: String,
    /// Role captured at login time. Not re-validated against the current
    /// auth_keys record on every request — a role change on an existing
    /// key (if that feature is ever added) won't take effect until the
    /// session is recreated.
    pub role: String,
    /// BLAKE3 hash of the auth key this session was created from. Connections
    /// opened with this session are registered against this hash so the
    /// revocation checker can find the underlying key.
    pub auth_key_hash: String,
    pub stream_rules: Vec<StreamRule>,
    pub last_seen: std::time::Instant,
    /// When the session was created; it expires 8 hours later regardless of
    /// activity.
    pub created_at: std::time::Instant,
}

use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_rustls::server::TlsStream;

pub enum LivenStream {
    Cleartext(TcpStream),
    Encrypted(TlsStream<TcpStream>),
}

impl AsyncRead for LivenStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            LivenStream::Cleartext(s) => Pin::new(s).poll_read(cx, buf),
            LivenStream::Encrypted(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for LivenStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            LivenStream::Cleartext(s) => Pin::new(s).poll_write(cx, buf),
            LivenStream::Encrypted(s) => Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            LivenStream::Cleartext(s) => Pin::new(s).poll_flush(cx),
            LivenStream::Encrypted(s) => Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            LivenStream::Cleartext(s) => Pin::new(s).poll_shutdown(cx),
            LivenStream::Encrypted(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientIdentity {
    pub client_cn: String,
    pub capabilities: u8,
    pub allowed_tags: Vec<u32>,
    pub auth_key_hash: String,
    pub stream_rules: Vec<StreamRule>,
}

pub struct ActiveNativeConnection {
    /// Unique per-connection registration id. Cleanup removes exactly the
    /// entry this connection registered, never another subscriber's entry.
    pub id: u64,
    pub auth_key_hash: String,
    pub role: String,
    pub stream_rules: Vec<StreamRule>,
    /// Set for web-dashboard sessions so cleanup can target one browser tab;
    /// None for native TCP clients, which are tracked by auth key hash.
    pub session_id: Option<String>,
    pub close_tx: Option<tokio::sync::oneshot::Sender<()>>,
}

static NEXT_CONNECTION_ID: AtomicU64 = AtomicU64::new(1);

fn next_connection_id() -> u64 {
    NEXT_CONNECTION_ID.fetch_add(1, Ordering::Relaxed)
}

fn remove_active_connection(state: &ServerState, id: u64) {
    let mut conns = state.active_connections.lock().unwrap();
    conns.retain(|c| c.id != id);
}

/// Removes this connection's `active_connections` entry on every exit path,
/// including cancellation while suspended at an await point.
struct ActiveConnectionGuard {
    state: Arc<ServerState>,
    id: Option<u64>,
}

impl ActiveConnectionGuard {
    fn new(state: Arc<ServerState>) -> Self {
        Self { state, id: None }
    }

    fn track(&mut self, id: u64) {
        self.clear();
        self.id = Some(id);
    }

    fn clear(&mut self) {
        if let Some(id) = self.id.take() {
            remove_active_connection(&self.state, id);
        }
    }
}

impl Drop for ActiveConnectionGuard {
    fn drop(&mut self) {
        self.clear();
    }
}

/// Aborts an owned background task when this guard is dropped. Dropping a
/// Tokio `JoinHandle` alone detaches the task; this covers exceptional exits
/// such as cancellation or unwinding of the parent connection future.
struct TaskGuard {
    handle: Option<tokio::task::JoinHandle<()>>,
}

impl TaskGuard {
    fn new(handle: tokio::task::JoinHandle<()>) -> Self {
        Self {
            handle: Some(handle),
        }
    }

    async fn abort_and_join(&mut self) {
        if let Some(handle) = self.handle.take() {
            handle.abort();
            let _ = handle.await;
        }
    }
}

impl Drop for TaskGuard {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

/// Maximum number of synchronous engine operations allowed to run on the
/// blocking pool at once for one server. Bounds queued work before submission;
/// permits remain owned by the blocking closure until it actually returns.
/// Read-only scans may use at most `SERVER_READ_BLOCKING_PERMITS`, leaving a
/// reserve so expensive queries cannot starve write/durability operations.
const SERVER_BLOCKING_PERMITS: usize = 16;
const SERVER_READ_BLOCKING_PERMITS: usize = 12;

#[cfg(feature = "test-hooks")]
static CANCEL_GUARDS_TRIGGERED: AtomicU64 = AtomicU64::new(0);
#[cfg(feature = "test-hooks")]
static GATE_WAITERS_ACTIVE: AtomicUsize = AtomicUsize::new(0);
#[cfg(feature = "test-hooks")]
static GATE_WAITS_TOTAL: AtomicU64 = AtomicU64::new(0);

struct GateWaitProbeGuard;

impl GateWaitProbeGuard {
    fn new() -> Self {
        #[cfg(feature = "test-hooks")]
        {
            GATE_WAITERS_ACTIVE.fetch_add(1, Ordering::SeqCst);
            GATE_WAITS_TOTAL.fetch_add(1, Ordering::SeqCst);
        }
        Self
    }
}

impl Drop for GateWaitProbeGuard {
    fn drop(&mut self) {
        #[cfg(feature = "test-hooks")]
        {
            GATE_WAITERS_ACTIVE.fetch_sub(1, Ordering::SeqCst);
        }
    }
}

/// Reset the test-only gate-waiter probe.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn reset_gate_wait_probe() {
    GATE_WAITERS_ACTIVE.store(0, Ordering::SeqCst);
    GATE_WAITS_TOTAL.store(0, Ordering::SeqCst);
}

/// `(currently waiting for a permit, total permit waits observed)` (test-hooks).
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn gate_wait_probe() -> (usize, u64) {
    (
        GATE_WAITERS_ACTIVE.load(Ordering::SeqCst),
        GATE_WAITS_TOTAL.load(Ordering::SeqCst),
    )
}

/// Reset the test-only gated-blocking probe.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn reset_server_blocking_probe() {
    crate::executor::reset_blocking_probe();
}

/// `(active blocking operations, peak active blocking operations)` (test-hooks).
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn server_blocking_probe() -> (usize, usize) {
    crate::executor::blocking_probe()
}

/// Configured maximum concurrent offloaded blocking operations (test-hooks).
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn server_blocking_limit() -> usize {
    SERVER_BLOCKING_PERMITS
}

/// Configured maximum concurrent read-only offloaded operations (test-hooks).
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn server_read_blocking_limit() -> usize {
    SERVER_READ_BLOCKING_PERMITS
}

/// Reset the test-only cancellation-guard probe.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn reset_server_cancel_probe() {
    CANCEL_GUARDS_TRIGGERED.store(0, Ordering::SeqCst);
}

/// Number of cancellation guards dropped (test-hooks).
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn server_cancel_probe() -> u64 {
    CANCEL_GUARDS_TRIGGERED.load(Ordering::SeqCst)
}

struct CancelGuard(Arc<AtomicBool>);

impl CancelGuard {
    fn new(flag: Arc<AtomicBool>) -> Self {
        Self(flag)
    }
}

impl Drop for CancelGuard {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
        #[cfg(feature = "test-hooks")]
        {
            CANCEL_GUARDS_TRIGGERED.fetch_add(1, Ordering::SeqCst);
        }
    }
}

/// Permits owned by one submitted blocking operation. Both the total gate and
/// the optional read-query gate stay owned until the closure actually exits.
struct GatePermits {
    _total: tokio::sync::OwnedSemaphorePermit,
    _read: Option<tokio::sync::OwnedSemaphorePermit>,
}

impl GatePermits {
    fn into_vec(self) -> Vec<tokio::sync::OwnedSemaphorePermit> {
        let GatePermits { _total, _read } = self;
        let mut permits = Vec::with_capacity(2);
        permits.push(_total);
        if let Some(permit) = _read {
            permits.push(permit);
        }
        permits
    }
}

fn spawn_gated<T: Send + 'static>(
    permits: GatePermits,
    f: impl FnOnce() -> T + Send + 'static,
) -> tokio::task::JoinHandle<T> {
    tokio::task::spawn_blocking(move || {
        let _permits = permits;
        let _probe = crate::executor::BlockingProbeGuard::new();
        let _ctx = EngineBlockingGuard::enter();
        f()
    })
}

/// Acquire the shared total gate, optionally under the read-query sub-gate.
/// Returns `waited = true` when either acquisition had to wait asynchronously.
async fn acquire_blocking_permits(
    total_gate: &Arc<tokio::sync::Semaphore>,
    read_gate: Option<&Arc<tokio::sync::Semaphore>>,
) -> Result<(GatePermits, bool), LivenError> {
    let mut waited = false;
    let read_permit = if let Some(gate) = read_gate {
        let permit = match gate.clone().try_acquire_owned() {
            Ok(permit) => permit,
            Err(tokio::sync::TryAcquireError::NoPermits) => {
                waited = true;
                let _wait = GateWaitProbeGuard::new();
                gate.clone().acquire_owned().await.map_err(|_| {
                    LivenError::Internal("server read blocking gate closed".to_string())
                })?
            }
            Err(tokio::sync::TryAcquireError::Closed) => {
                return Err(LivenError::Internal(
                    "server read blocking gate closed".to_string(),
                ));
            }
        };
        Some(permit)
    } else {
        None
    };
    let total_permit = match total_gate.clone().try_acquire_owned() {
        Ok(permit) => permit,
        Err(tokio::sync::TryAcquireError::NoPermits) => {
            waited = true;
            let _wait = GateWaitProbeGuard::new();
            total_gate
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| LivenError::Internal("server blocking gate closed".to_string()))?
        }
        Err(tokio::sync::TryAcquireError::Closed) => {
            return Err(LivenError::Internal(
                "server blocking gate closed".to_string(),
            ));
        }
    };
    Ok((
        GatePermits {
            _total: total_permit,
            _read: read_permit,
        },
        waited,
    ))
}

async fn acquire_state_permits(
    state: &ServerState,
    read_only: bool,
) -> Result<(GatePermits, bool), LivenError> {
    acquire_blocking_permits(&state.blocking_gate, read_only.then_some(&state.query_gate)).await
}

async fn spawn_gated_wait<T: Send + 'static>(
    permits: GatePermits,
    f: impl FnOnce() -> T + Send + 'static,
) -> Result<T, LivenError> {
    spawn_gated(permits, f)
        .await
        .map_err(|e| LivenError::Internal(format!("Blocking task failed: {e}")))
}

pub struct ServerState {
    dashboard: DashboardMetrics,
    pub engine: Arc<StorageEngine>,
    pub config: crate::config::AppConfig,
    pub sessions: Mutex<HashMap<String, SessionInfo>>,
    pub active_connections: Mutex<Vec<ActiveNativeConnection>>,
    pub identity_cache: std::sync::RwLock<HashMap<String, ClientIdentity>>,
    pub(crate) blocking_gate: Arc<tokio::sync::Semaphore>,
    pub(crate) query_gate: Arc<tokio::sync::Semaphore>,
    login_limiter: LoginRateLimiter,
}

#[derive(Debug)]
struct LoginAttempt {
    attempts: u32,
    window_start: Instant,
    last_seen: Instant,
}

/// Bounded per-peer-IP limiter for failed dashboard login attempts. Entries
/// expire after a short window and the map evicts the oldest entry at capacity.
struct LoginRateLimiter {
    entries: Mutex<HashMap<IpAddr, LoginAttempt>>,
    max_attempts: u32,
    window: Duration,
    max_entries: usize,
}

impl LoginRateLimiter {
    const MAX_ATTEMPTS: u32 = 5;
    const WINDOW: Duration = Duration::from_secs(60);
    const MAX_ENTRIES: usize = 1024;

    fn new() -> Self {
        Self::with_limits(Self::MAX_ATTEMPTS, Self::WINDOW, Self::MAX_ENTRIES)
    }

    fn with_limits(max_attempts: u32, window: Duration, max_entries: usize) -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
            max_attempts,
            window,
            max_entries: max_entries.max(1),
        }
    }

    /// Check and reserve one attempt for `ip`. Returns the remaining wait when
    /// the client is currently rate limited. Successful authentication clears
    /// the entry via [`Self::clear`].
    fn check_and_record(&self, ip: IpAddr, now: Instant) -> Result<(), Duration> {
        let mut entries = self.entries.lock().unwrap();
        if let Some(entry) = entries.get_mut(&ip) {
            if now.saturating_duration_since(entry.window_start) >= self.window {
                entry.attempts = 0;
                entry.window_start = now;
            }
            if entry.attempts >= self.max_attempts {
                return Err(self
                    .window
                    .saturating_sub(now.saturating_duration_since(entry.window_start)));
            }
            entry.attempts = entry.attempts.saturating_add(1);
            entry.last_seen = now;
            return Ok(());
        }

        if entries.len() >= self.max_entries {
            entries
                .retain(|_, entry| now.saturating_duration_since(entry.window_start) < self.window);
            if entries.len() >= self.max_entries {
                if let Some(oldest) = entries
                    .iter()
                    .min_by_key(|(_, entry)| entry.last_seen)
                    .map(|(ip, _)| *ip)
                {
                    entries.remove(&oldest);
                }
            }
        }
        entries.insert(
            ip,
            LoginAttempt {
                attempts: 1,
                window_start: now,
                last_seen: now,
            },
        );
        Ok(())
    }

    fn clear(&self, ip: IpAddr) {
        self.entries.lock().unwrap().remove(&ip);
    }

    #[cfg(test)]
    fn tracked_count(&self) -> usize {
        self.entries.lock().unwrap().len()
    }

    #[cfg(test)]
    fn contains(&self, ip: IpAddr) -> bool {
        self.entries.lock().unwrap().contains_key(&ip)
    }
}

impl ServerState {
    /// Get the number of active connections
    pub fn active_connection_count(&self) -> usize {
        self.active_connections.lock().unwrap().len()
    }

    /// Get the number of active broadcast subscribers
    pub fn broadcast_subscriber_count(&self) -> usize {
        self.engine.broadcast_subscriber_count()
    }

    /// Write current status to a file for CLI status command
    pub fn write_status_file(&self) -> std::io::Result<()> {
        use std::io::Write;

        let status_file = self.engine.data_dir_ref().join("liven.status");
        let mut file = std::fs::File::create(status_file)?;

        let status = format!(
            "connections={}\nsubscribers={}",
            self.active_connection_count(),
            self.broadcast_subscriber_count()
        );

        file.write_all(status.as_bytes())?;
        Ok(())
    }
}

fn read_auth_record_at_storage_key(
    engine: &StorageEngine,
    storage_key: &str,
) -> Option<AuthKeyRecord> {
    let rec = engine.get(AUTH_SYSTEM_STREAM, storage_key).ok()??;
    let DataValue::String(json_str) = rec.value else {
        return None;
    };
    serde_json::from_str::<AuthKeyRecord>(&json_str).ok()
}

pub fn lookup_key_by_hash(engine: &StorageEngine, incoming_hash: &str) -> Option<AuthKeyRecord> {
    let storage_key = engine.auth_storage_key_for_hash(incoming_hash)?;
    let auth_rec = read_auth_record_at_storage_key(engine, &storage_key)?;
    // Fail closed if a concurrent update changed the record between the index
    // read and the primary-index fetch.
    if auth_rec.auth_key != incoming_hash {
        return None;
    }
    Some(auth_rec)
}

pub fn lookup_auth_record_for_key_id(
    engine: &StorageEngine,
    key_id: &str,
) -> Option<AuthKeyRecord> {
    let storage_key = engine.auth_storage_key_for_key_id(key_id)?;
    let auth_rec = read_auth_record_at_storage_key(engine, &storage_key)?;
    if auth_rec.key_id != key_id {
        return None;
    }
    if auth_rec.status == "active" {
        Some(auth_rec)
    } else {
        None
    }
}

pub fn lookup_role_for_key_id(engine: &StorageEngine, key_id: &str) -> Option<String> {
    lookup_auth_record_for_key_id(engine, key_id).map(|rec| rec.role)
}

/// Resolves the auth-key hash a dashboard session was created from.
///
/// The revocation checker looks this hash up in `auth_keys`, so it must be the
/// hash of the auth key presented at login — never a hash of the session id,
/// which never appears in `auth_keys` and would make every dashboard connection
/// look revoked.
fn session_auth_key_hash(state: &ServerState, session_token: &str) -> Option<String> {
    state
        .sessions
        .lock()
        .unwrap()
        .get(session_token)
        .map(|s| s.auth_key_hash.clone())
}

pub fn kill_active_connections_for_hash(state: &ServerState, hash: &str) {
    let mut conns = state.active_connections.lock().unwrap();
    let before_len = conns.len();
    conns.retain_mut(|conn| {
        if conn.auth_key_hash == hash {
            if let Some(tx) = conn.close_tx.take() {
                let _ = tx.send(());
            }
            false
        } else {
            true
        }
    });
    let after_len = conns.len();
    if before_len > after_len {
        tracing::info!(
            "Killed {} active native connections for hash {}",
            before_len - after_len,
            hash
        );
    }
}

pub fn bootstrap_auth_keys_table(
    engine: &StorageEngine,
    config_master_key: Option<&str>,
) -> crate::error::Result<()> {
    bootstrap_admin(engine, config_master_key, true)
}

fn bootstrap_admin(
    engine: &StorageEngine,
    config_master_key: Option<&str>,
    allow_generation: bool,
) -> crate::error::Result<()> {
    bootstrap_admin_inner(engine, config_master_key, allow_generation, None)
}

fn root_admin_exists(engine: &StorageEngine) -> bool {
    for key_name in engine.list_keys(AUTH_SYSTEM_STREAM) {
        if let Ok(Some(record)) = engine.get(AUTH_SYSTEM_STREAM, &key_name)
            && let DataValue::String(json_str) = record.value
            && let Ok(auth_rec) = serde_json::from_str::<AuthKeyRecord>(&json_str)
            && auth_rec.role == "admin"
        {
            return true;
        }
    }
    false
}

/// Bootstrap the first administrator after validation and listener binding.
/// Authentication bootstrap key generation happens here (not during config
/// loading), only when authentication is enabled and no administrator exists.
/// A generated key file is removed again if persisting the administrator fails,
/// so a failed startup cannot leave a credential the user never saw.
fn bootstrap_admin_for_config(
    engine: &StorageEngine,
    config: &mut crate::config::AppConfig,
    generated_auth_key_path: Option<&Path>,
) -> crate::error::Result<()> {
    if config.security.mode == "none" {
        return Ok(());
    }
    let admin_exists = root_admin_exists(engine);
    let generated = config
        .ensure_auth_bootstrap_key(admin_exists)
        .map_err(LivenError::Config)?;
    let path = generated
        .as_ref()
        .map(|g| g.path.as_path())
        .or(generated_auth_key_path);
    let result = bootstrap_admin_inner(
        engine,
        config.security.master_key.as_deref(),
        config.security.allow_auth_generation(),
        path,
    );
    if let Err(e) = result {
        if let Some(generated) = generated {
            let _ = std::fs::remove_file(&generated.path);
        }
        return Err(e);
    }
    Ok(())
}

fn bootstrap_admin_inner(
    engine: &StorageEngine,
    config_master_key: Option<&str>,
    allow_generation: bool,
    generated_auth_key_path: Option<&Path>,
) -> crate::error::Result<()> {
    if root_admin_exists(engine) {
        // Complete the boot sequence completely silently regarding credentials.
        return Ok(());
    }

    // First-Time Initialization Only
    let raw_key = if let Some(mkey) = config_master_key {
        if mkey.trim().is_empty() {
            return Err(LivenError::Config(
                "authentication bootstrap key must not be empty".into(),
            ));
        }
        mkey.to_string()
    } else if !allow_generation {
        return Err(LivenError::Config(
            "security.auth_key.allow_local_auto_generation = false and no admin or bootstrap key exists; provision LIVEN_SECURITY_MASTER_KEY or a local liven.key".into(),
        ));
    } else {
        let mut raw_key_bytes = [0u8; 32];
        rand::RngCore::fill_bytes(&mut rand::thread_rng(), &mut raw_key_bytes);
        crate::security::hex_encode(&raw_key_bytes)
    };

    let hash = blake3::hash(raw_key.as_bytes());
    let hash_hex = crate::security::hex_encode(hash.as_bytes());

    let auth_rec = AuthKeyRecord {
        key_id: "default-admin".to_string(),
        role: "admin".to_string(),
        auth_key: hash_hex,
        status: "active".to_string(),
        allowed_tags: Vec::new(),
        stream_rules: Vec::new(),
    };

    let json_val = serde_json::to_string(&auth_rec).map_err(|e| e.to_string())?;
    engine.append(
        AUTH_SYSTEM_STREAM,
        "default-admin",
        DataValue::String(json_val),
        false,
    )?;

    // Only a key generated and persisted by this first-time startup may be
    // shown, and only in an interactive terminal. Never log the credential,
    // and never print supplied/existing credentials.
    if let Some(path) = generated_auth_key_path {
        tracing::info!(
            "Authentication bootstrap key generated at {} (separate from the at-rest encryption key)",
            path.display()
        );
        let interactive = std::io::stdin().is_terminal() && std::io::stdout().is_terminal();
        let mut out = std::io::stdout().lock();
        let _ = write_initial_admin_key_notice(&mut out, &raw_key, path, interactive);
    }

    Ok(())
}

fn initial_admin_key_notice(key: &str, path: &Path) -> String {
    let border = "─".repeat(key.len() + 2);
    format!(
        "Initial administrator key generated:\n  ┌{border}┐\n  │ {key} │\n  └{border}┘\n\nSaved to: {}\nKeep this key private. It will not be displayed again.\n",
        display_key_path(path)
    )
}

fn display_key_path(path: &Path) -> String {
    if let Ok(cwd) = std::env::current_dir()
        && let Ok(relative) = path.strip_prefix(&cwd)
    {
        let relative = relative.to_string_lossy();
        if relative.starts_with('.') {
            return relative.into_owned();
        }
        return format!("./{relative}");
    }
    path.display().to_string()
}

fn write_initial_admin_key_notice<W: std::io::Write>(
    out: &mut W,
    key: &str,
    path: &Path,
    interactive: bool,
) -> std::io::Result<bool> {
    if !interactive {
        return Ok(false);
    }
    out.write_all(initial_admin_key_notice(key, path).as_bytes())?;
    out.flush()?;
    Ok(true)
}

/// Print the actionable startup summary. Key material is never included.
fn log_startup_summary(
    config: &crate::config::AppConfig,
    db_addr: &str,
    ui_addr: &str,
    serve_ui: bool,
) {
    let environment = config.server.environment.trim();
    tracing::info!("LivenDB {} (environment: {})", config.version, environment);
    tracing::info!("Environment: {}", environment);
    tracing::info!("Data directory: {}", config.storage.data_directory);
    let authentication = if config.security.mode == "none" {
        "disabled (security.mode = none)".to_string()
    } else {
        format!("enabled (security.mode = {})", config.security.mode)
    };
    tracing::info!("Authentication: {}", authentication);
    let encryption_mode = config.effective_encryption_mode();
    let encryption = if encryption_mode == "off" {
        "disabled".to_string()
    } else {
        format!(
            "enabled (mode = {}, provider = {})",
            encryption_mode, config.security.encryption.provider
        )
    };
    tracing::info!("Encryption: {}", encryption);
    let integrity = if config.integrity.enabled {
        format!(
            "enabled (level = {}, external anchor = {})",
            config.integrity.level,
            config
                .integrity
                .external_anchor_path
                .as_deref()
                .unwrap_or("not configured")
        )
    } else {
        "disabled".to_string()
    };
    tracing::info!("Integrity: {}", integrity);
    tracing::info!("Native protocol: liven://{}", db_addr);
    if serve_ui {
        if config.server.allow_insecure_webui {
            tracing::info!(
                "Web UI: http://{} (trusted HTTPS reverse proxy mode; Secure cookies enabled)",
                ui_addr
            );
        } else {
            tracing::info!("Web UI: http://{}", ui_addr);
        }
    } else {
        tracing::info!("Web UI: disabled");
    }
}

fn load_certs(
    path: &str,
) -> Result<Vec<tokio_rustls::rustls::pki_types::CertificateDer<'static>>, String> {
    let file = File::open(path).map_err(|e| format!("Failed to open cert file {}: {}", path, e))?;
    let mut reader = BufReader::new(file);
    let certs = rustls_pemfile::certs(&mut reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("Failed to parse certificates: {}", e))?;
    Ok(certs)
}

fn load_private_key(
    path: &str,
) -> Result<tokio_rustls::rustls::pki_types::PrivateKeyDer<'static>, String> {
    let file = File::open(path).map_err(|e| format!("Failed to open key file {}: {}", path, e))?;
    let mut reader = BufReader::new(file);
    let key = rustls_pemfile::private_key(&mut reader)
        .map_err(|e| format!("Failed to parse private key: {}", e))?
        .ok_or_else(|| "Private key not found in PEM".to_string())?;
    Ok(key)
}

fn build_tls_config(
    cert_path: &str,
    key_path: &str,
    ca_path: &str,
) -> Result<Arc<tokio_rustls::rustls::ServerConfig>, String> {
    let certs = load_certs(cert_path)?;
    let key = load_private_key(key_path)?;

    // Load Client Root CAs
    let ca_file =
        File::open(ca_path).map_err(|e| format!("Failed to open CA file {}: {}", ca_path, e))?;
    let mut ca_reader = BufReader::new(ca_file);
    let ca_certs = rustls_pemfile::certs(&mut ca_reader)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("Failed to parse CA certificates: {}", e))?;

    let mut roots = tokio_rustls::rustls::RootCertStore::empty();
    for ca_cert in ca_certs {
        roots
            .add(ca_cert)
            .map_err(|e| format!("Failed to add root certificate: {}", e))?;
    }

    let client_verifier =
        tokio_rustls::rustls::server::WebPkiClientVerifier::builder(Arc::new(roots))
            .build()
            .map_err(|e| format!("Failed to build client verifier: {}", e))?;

    let config = tokio_rustls::rustls::ServerConfig::builder()
        .with_client_cert_verifier(client_verifier)
        .with_single_cert(certs, key)
        .map_err(|e| format!("Failed to configure TLS server: {}", e))?;

    Ok(Arc::new(config))
}

fn extract_cn_from_der(der: &[u8]) -> Option<String> {
    use x509_parser::prelude::FromDer;
    let (_, cert) = x509_parser::certificate::X509Certificate::from_der(der).ok()?;
    for rdn in cert.subject().iter_common_name() {
        if let Ok(cn) = rdn.as_str() {
            return Some(cn.to_string());
        }
    }
    None
}

pub async fn run_server(
    engine: Arc<StorageEngine>,
    config: crate::config::AppConfig,
    run_ui: bool,
) -> crate::error::Result<()> {
    run_server_with_generated_auth_key(engine, config, run_ui, None).await
}

/// Starts the server and, when `generated_auth_key_path` is set, displays a
/// newly generated first-time administrator key once after bootstrap creation
/// succeeds (interactive terminals only).
pub async fn run_server_with_generated_auth_key(
    engine: Arc<StorageEngine>,
    mut config: crate::config::AppConfig,
    run_ui: bool,
    generated_auth_key_path: Option<PathBuf>,
) -> crate::error::Result<()> {
    config
        .validate()
        .map_err(crate::error::LivenError::Config)?;
    let serve_ui = if run_ui {
        match config.validate_webui_transport() {
            Ok(()) => true,
            Err(reason) => {
                tracing::warn!(
                    "Web UI disabled: {}. The native server will continue; set server.allow_insecure_webui = true only behind a trusted HTTPS reverse proxy, or bind server.host to loopback for local HTTP administration.",
                    reason
                );
                false
            }
        }
    } else {
        false
    };
    let state = Arc::new(ServerState {
        engine: engine.clone(),
        config: config.clone(),
        dashboard: DashboardMetrics::new(),
        sessions: Mutex::new(HashMap::new()),
        active_connections: Mutex::new(Vec::new()),
        identity_cache: std::sync::RwLock::new(HashMap::new()),
        blocking_gate: Arc::new(tokio::sync::Semaphore::new(SERVER_BLOCKING_PERMITS)),
        query_gate: Arc::new(tokio::sync::Semaphore::new(SERVER_READ_BLOCKING_PERMITS)),
        login_limiter: LoginRateLimiter::new(),
    });

    // Background checker task to instantly locate and close connections when keys
    // are revoked or their role is changed.
    let engine_for_check = engine.clone();
    let state_for_check = state.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;

            let conns_snapshot: Vec<(String, String, Vec<StreamRule>)> = {
                let conns = state_for_check.active_connections.lock().unwrap();
                conns
                    .iter()
                    .map(|c| {
                        (
                            c.auth_key_hash.clone(),
                            c.role.clone(),
                            c.stream_rules.clone(),
                        )
                    })
                    .collect()
            };

            if state_for_check.config.security.mode == "none" {
                continue;
            }
            // One lookup per distinct key hash per pass; no persistent cache
            // and no change to the 500 ms revocation interval. Run the index /
            // record reads on the blocking pool so disk I/O cannot stall an
            // async worker (at most one pass is in flight at a time).
            let mut distinct_hashes: Vec<String> = Vec::new();
            for (hash, _, _) in &conns_snapshot {
                if !distinct_hashes.contains(hash) {
                    distinct_hashes.push(hash.clone());
                }
            }
            let lookup_engine = engine_for_check.clone();
            let lookups: HashMap<String, Option<AuthKeyRecord>> =
                match tokio::task::spawn_blocking(move || {
                    let mut lookups = HashMap::new();
                    for hash in distinct_hashes {
                        let rec = lookup_key_by_hash(&lookup_engine, &hash);
                        lookups.insert(hash, rec);
                    }
                    lookups
                })
                .await
                {
                    Ok(lookups) => lookups,
                    Err(e) => {
                        tracing::error!("Background auth check lookup failed: {e}");
                        continue;
                    }
                };

            for (hash, stored_role, stored_rules) in conns_snapshot {
                match lookups.get(&hash) {
                    Some(Some(rec)) => {
                        // Kill connection if key was revoked.
                        if rec.status != "active" {
                            kill_active_connections_for_hash(&state_for_check, &hash);
                            continue;
                        }
                        // Kill connection if role or stream rules changed.
                        if rec.role != stored_role || rec.stream_rules != stored_rules {
                            tracing::info!(
                                "Role or stream rules changed for key {} — closing connections",
                                rec.key_id
                            );
                            kill_active_connections_for_hash(&state_for_check, &hash);
                        }
                    }
                    Some(None) | None => {
                        // Key no longer exists in auth_keys — revoke.
                        kill_active_connections_for_hash(&state_for_check, &hash);
                    }
                }
            }
        }
    });

    // Auto-compaction background task — checks every 60 seconds
    let engine_compact = engine.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(60));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            if engine_compact.should_compact() {
                tracing::info!("Auto-compaction triggered");
                let eng = engine_compact.clone();
                if let Err(e) = tokio::task::spawn_blocking(move || eng.compact())
                    .await
                    .unwrap_or(Err(crate::error::LivenError::Internal(
                        "Compaction task panicked".to_string(),
                    )))
                {
                    tracing::warn!("Auto-compaction failed: {}", e);
                }
            }
        }
    });

    // Retention background task. Segment-level expiry only; the active segment
    // is left for rollover/compaction.
    let retention_engine = engine.clone();
    let retention_interval_secs = config.retention.check_interval_secs.max(1);
    tokio::spawn(async move {
        let mut interval =
            tokio::time::interval(tokio::time::Duration::from_secs(retention_interval_secs));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            let eng = retention_engine.clone();
            match tokio::task::spawn_blocking(move || {
                let report = eng.enforce_retention()?;
                let forgotten = crate::memory::forget_expired_all(&eng)?;
                Ok::<_, LivenError>((report, forgotten))
            })
            .await
            {
                Ok(Ok((report, forgotten))) => {
                    if report.deleted_segments > 0 {
                        tracing::info!(
                            "Retention deleted {} segment(s), {} key(s), {} bytes",
                            report.deleted_segments,
                            report.deleted_keys,
                            report.freed_bytes
                        );
                    }
                    if forgotten > 0 {
                        tracing::info!(
                            "Expired memory sweep deleted {} memory record(s)",
                            forgotten
                        );
                    }
                }
                Ok(Err(e)) => tracing::warn!("Retention pass failed: {}", e),
                Err(e) => tracing::warn!("Retention task panicked: {}", e),
            }
        }
    });

    // Status update background task — updates status file every 5 seconds
    let state_for_status = state.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(5));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            if let Err(e) = state_for_status.write_status_file() {
                tracing::debug!("Failed to write status file: {}", e);
            }
        }
    });

    // UI app router serving embedded SPA static assets AND Web API
    let ui_app = Router::new()
        .route("/ws", get(ws_handler))
        .route("/api/live/stream", get(ws_handler))
        .route("/api/health", get(health_handler))
        .route("/api/heartbeat", get(heartbeat_handler))
        .route("/api/system/config", get(system_config_handler))
        .route("/api/system/auth/status", get(system_auth_status_handler))
        .route("/api/system/auth/login", post(system_auth_login_handler))
        .route("/api/system/auth/logout", post(system_auth_logout_handler))
        .route(
            "/api/system/auth/keys",
            get(system_auth_list_keys_handler).post(system_auth_generate_key_handler),
        )
        .route(
            "/api/system/auth/keys/revoke",
            post(system_auth_revoke_key_handler),
        )
        .route(
            "/api/system/auth/keys/role",
            post(system_auth_update_role_handler),
        )
        .route("/api/ingest", post(ingest_handler))
        .route("/api/query", post(query_handler))
        .route("/api/streams", get(list_streams_handler))
        .fallback(static_handler)
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            http_guard,
        ))
        .with_state(state.clone());
    let ui_app = match cors_layer(&config.server.cors_allowed_origins) {
        Some(cors) => ui_app.layer(cors),
        None => ui_app,
    };

    let env = config.server.environment.trim().to_lowercase();
    let ztna_enabled = config.security.ztna.as_ref().is_some_and(|z| z.enabled);
    // TLS is a production+ZTNA feature. Production without ZTNA may still bind
    // externally, but only with auth_key mode (enforced by `validate`).
    let tls_enabled = env == "production" && ztna_enabled;
    let loopback_only = env == "development" || env == "test";

    let tls_acceptor = if tls_enabled {
        let ztna_config = config
            .security
            .ztna
            .clone()
            .ok_or_else(|| "ZTNA configuration is missing".to_string())?;
        let cert_path = ztna_config
            .cert_path
            .unwrap_or_else(|| "./certs/server.crt".to_string());
        let key_path = ztna_config
            .key_path
            .unwrap_or_else(|| "./certs/server.key".to_string());
        let ca_path = ztna_config
            .client_ca_path
            .unwrap_or_else(|| "./certs/ca.crt".to_string());

        let server_config = build_tls_config(&cert_path, &key_path, &ca_path)?;
        Some(tokio_rustls::TlsAcceptor::from(server_config))
    } else {
        None
    };

    let db_addr = if loopback_only {
        format!("127.0.0.1:{}", config.server.db_port)
    } else {
        format!("{}:{}", config.server.host, config.server.db_port)
    };
    let ui_addr = format!("{}:{}", config.server.host, config.server.webui_port);

    let db_listener = match tokio::net::TcpListener::bind(&db_addr).await {
        Ok(l) => l,
        Err(e) => {
            tracing::error!(
                "PORT COLLISION: Failed to bind DB protocol to {}: {}",
                db_addr,
                e
            );
            eprintln!(
                "PORT COLLISION: Failed to bind DB protocol to {}: {}",
                db_addr, e
            );
            std::process::exit(1);
        }
    };
    let ui_listener = if serve_ui {
        match tokio::net::TcpListener::bind(&ui_addr).await {
            Ok(l) => Some(l),
            Err(e) => {
                tracing::error!(
                    "PORT COLLISION: Failed to bind Web UI to {}: {}",
                    ui_addr,
                    e
                );
                eprintln!(
                    "PORT COLLISION: Failed to bind Web UI to {}: {}",
                    ui_addr, e
                );
                std::process::exit(1);
            }
        }
    } else {
        None
    };

    // Authentication bootstrap happens only after listeners have bound, so a
    // subsequent startup failure cannot lose a freshly generated credential.
    if config.security.mode == "none"
        && !loopback_only
        && !ztna_enabled
        && std::env::var("LIVEN_ALLOW_INSECURE").as_deref() != Ok("1")
    {
        tracing::warn!(
            "Authentication is disabled on non-loopback host '{}'; this configuration is unsafe",
            config.server.host
        );
    }
    bootstrap_admin_for_config(&engine, &mut config, generated_auth_key_path.as_deref())?;

    // Populate identity_cache from database stream keys after bootstrap.
    {
        let keys = engine.list_keys(AUTH_SYSTEM_STREAM);
        let mut identity_cache = state.identity_cache.write().unwrap();
        for k in keys {
            if let Ok(Some(rec)) = engine.get(AUTH_SYSTEM_STREAM, &k)
                && let DataValue::String(json_str) = rec.value
                && let Ok(auth_rec) = serde_json::from_str::<AuthKeyRecord>(&json_str)
                && auth_rec.status == "active"
            {
                let capabilities = crate::server::capabilities_for_role(&auth_rec.role);
                let client_cn = auth_rec.key_id.clone();
                identity_cache.insert(
                    client_cn.clone(),
                    ClientIdentity {
                        client_cn,
                        capabilities,
                        allowed_tags: auth_rec.allowed_tags.clone(),
                        auth_key_hash: auth_rec.auth_key.clone(),
                        stream_rules: auth_rec.stream_rules.clone(),
                    },
                );
            }
        }
    }

    log_startup_summary(&config, &db_addr, &ui_addr, serve_ui);
    let version_for_ready = config.version.clone();
    let state_for_tcp = state.clone();
    // Connections still authenticating hold one of these slots as well as a
    // connection slot, so unauthenticated clients cannot use up every slot.
    let pending_slots = Arc::new(tokio::sync::Semaphore::new(
        config.server.max_pending_connections.max(1),
    ));
    let auth_timeout = Duration::from_secs(config.server.auth_timeout_secs.max(1));
    let tcp_handle = tokio::spawn(async move {
        loop {
            match db_listener.accept().await {
                Ok((stream, peer)) => {
                    let state_clone = state_for_tcp.clone();
                    let acceptor_opt = tls_acceptor.clone();

                    // Never block the accept loop: when every slot is taken,
                    // close the new socket straight away.
                    let Ok(pending) = pending_slots.clone().try_acquire_owned() else {
                        tracing::warn!(
                            "closing connection from {peer}: too many connections waiting to authenticate"
                        );
                        continue;
                    };
                    match state_clone
                        .engine
                        .conn_semaphore
                        .clone()
                        .try_acquire_owned()
                    {
                        Ok(permit) => {
                            tokio::spawn(async move {
                                let _ = stream.set_nodelay(true);

                                if !tls_enabled {
                                    let liven_stream = LivenStream::Cleartext(stream);
                                    let is_auth_key =
                                        state_clone.config.security.mode == "auth_key";
                                    let access = if is_auth_key {
                                        AccessPolicy::from_caps(crate::security::CAP_NONE)
                                    } else {
                                        AccessPolicy::from_caps(crate::security::CAP_ROOT)
                                    };
                                    handle_connection(
                                        liven_stream,
                                        state_clone,
                                        access,
                                        Vec::new(),
                                        None,
                                        None,
                                        is_auth_key,
                                        permit,
                                        Some(pending),
                                    )
                                    .await;
                                } else if let Some(acceptor) = acceptor_opt {
                                    let handshake =
                                        tokio::time::timeout(auth_timeout, acceptor.accept(stream))
                                            .await;
                                    // The client certificate is the credential:
                                    // after the handshake it is no longer pending.
                                    drop(pending);
                                    let handshake = match handshake {
                                        Ok(result) => result,
                                        Err(_) => {
                                            tracing::warn!(
                                                "mTLS handshake from {peer} timed out after {}s",
                                                auth_timeout.as_secs()
                                            );
                                            return;
                                        }
                                    };
                                    match handshake {
                                        Ok(tls_stream) => {
                                            let cn_opt = {
                                                let (_, session) = tls_stream.get_ref();
                                                session
                                                    .peer_certificates()
                                                    .and_then(|certs| certs.first())
                                                    .and_then(|cert| {
                                                        extract_cn_from_der(cert.as_ref())
                                                    })
                                            };

                                            if let Some(cn) = cn_opt {
                                                let identity_opt = {
                                                    let cache =
                                                        state_clone.identity_cache.read().unwrap();
                                                    cache.get(&cn).cloned()
                                                };

                                                let liven_stream =
                                                    LivenStream::Encrypted(tls_stream);
                                                if let Some(identity) = identity_opt {
                                                    let (close_tx, close_rx) =
                                                        tokio::sync::oneshot::channel::<()>();
                                                    let live_rec = lookup_auth_record_for_key_id(
                                                        &state_clone.engine,
                                                        &identity.client_cn,
                                                    );
                                                    let connection_id = next_connection_id();
                                                    {
                                                        let mut conns = state_clone
                                                            .active_connections
                                                            .lock()
                                                            .unwrap();
                                                        conns.push(ActiveNativeConnection {
                                                            id: connection_id,
                                                            auth_key_hash: identity
                                                                .auth_key_hash
                                                                .clone(),
                                                            role: live_rec
                                                                .as_ref()
                                                                .map(|r| r.role.clone())
                                                                .unwrap_or_default(),
                                                            stream_rules: live_rec
                                                                .as_ref()
                                                                .map(|r| r.stream_rules.clone())
                                                                .unwrap_or_default(),
                                                            close_tx: Some(close_tx),
                                                            session_id: None,
                                                        });
                                                    }
                                                    handle_connection(
                                                        liven_stream,
                                                        state_clone,
                                                        AccessPolicy::new(
                                                            identity.capabilities,
                                                            identity.stream_rules.clone(),
                                                        ),
                                                        identity.allowed_tags,
                                                        Some(close_rx),
                                                        Some(connection_id),
                                                        false,
                                                        permit,
                                                        None,
                                                    )
                                                    .await;
                                                } else {
                                                    handle_connection(
                                                        liven_stream,
                                                        state_clone,
                                                        AccessPolicy::from_caps(
                                                            crate::security::CAP_NONE,
                                                        ),
                                                        Vec::new(),
                                                        None,
                                                        None,
                                                        false,
                                                        permit,
                                                        None,
                                                    )
                                                    .await;
                                                }
                                            } else {
                                                tracing::error!(
                                                    "mTLS handshake succeeded but no client CN was extracted. Terminating stream."
                                                );
                                            }
                                        }
                                        Err(e) => {
                                            tracing::error!("mTLS handshake failed: {}", e);
                                        }
                                    }
                                } else {
                                    tracing::error!(
                                        "Production mode but TLS acceptor is missing. Terminating stream."
                                    );
                                }
                            });
                        }
                        Err(_) => {
                            tracing::warn!(
                                "closing connection from {peer}: server.max_connections reached"
                            );
                        }
                    }
                }
                Err(e) => {
                    tracing::error!("TCP accept error: {}", e);
                }
            }
        }
    });

    async fn handle_connection<S>(
        stream: S,
        state: Arc<ServerState>,
        mut access: AccessPolicy,
        allowed_tags: Vec<u32>,
        close_rx: Option<tokio::sync::oneshot::Receiver<()>>,
        active_connection_id: Option<u64>,
        is_auth_key_mode: bool,
        _permit: tokio::sync::OwnedSemaphorePermit,
        pending: Option<tokio::sync::OwnedSemaphorePermit>,
    ) where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        let engine_client = state.engine.clone();
        let mut active_guard = ActiveConnectionGuard::new(state.clone());
        if let Some(id) = active_connection_id {
            active_guard.track(id);
        }
        let mut _keep_alive_tx = None;
        let mut close_rx_fused = match close_rx {
            Some(rx) => rx,
            None => {
                let (tx, rx) = tokio::sync::oneshot::channel();
                _keep_alive_tx = Some(tx);
                rx
            }
        };

        let max_frame = state
            .config
            .server
            .max_frame_mb
            .max(1)
            .saturating_mul(1024 * 1024);
        let framed = tokio_util::codec::Framed::new(
            stream,
            LivenCodec::default().with_max_frame_len(max_frame),
        );
        let (mut writer, mut reader) = framed.split();

        // In auth_key mode a connection must send `Connect` with a valid key
        // first, within `auth_timeout_secs`; nothing else is processed before.
        let mut authenticated = !is_auth_key_mode;
        let mut pending = if authenticated { None } else { pending };
        let auth_deadline = tokio::time::Instant::now()
            + Duration::from_secs(state.config.server.auth_timeout_secs.max(1));
        let idle_timeout = state.config.server.idle_timeout_secs;

        // P12: Warn on production connections with no security
        if state.config.server.environment == "production" && state.config.security.mode == "none" {
            tracing::warn!(
                "🚨 Production connection accepted with authentication disabled! Set security.mode = auth_key in liven.toml immediately!"
            );
        }

        loop {
            let deadline = if !authenticated {
                Some(auth_deadline)
            } else if idle_timeout > 0 {
                Some(tokio::time::Instant::now() + Duration::from_secs(idle_timeout))
            } else {
                None
            };
            tokio::select! {
                frame_res = next_frame(&mut reader, deadline) => {
                    let Some(frame_res) = frame_res else {
                        let err = if authenticated {
                            WireError::new("idle_timeout", "Connection closed after being idle")
                        } else {
                            WireError::new("auth_timeout", "Authentication timed out")
                        };
                        let _ = writer.send(crate::codec::LivenFrame::Err(err.into_message())).await;
                        break;
                    };
                    match frame_res {
                        Some(Ok(frame)) => {
                            if !authenticated && !matches!(frame, crate::codec::LivenFrame::Connect { .. }) {
                                let err = WireError::new(
                                    "auth_required",
                                    "Authenticate with Connect before sending requests",
                                );
                                let _ = writer.send(crate::codec::LivenFrame::Err(err.into_message())).await;
                                break;
                            }
                            match frame {
                                crate::codec::LivenFrame::Connect { client_id, .. } => {
                                    if is_auth_key_mode {
                                        let hash = blake3::hash(client_id.as_bytes());
                                        let hash_hex = crate::security::hex_encode(hash.as_bytes());
                                        if let Some(auth_rec) = lookup_key_by_hash(&state.engine, &hash_hex) {
                                            if auth_rec.status == "active" {
                                                access = AccessPolicy::from_role(
                                                    &auth_rec.role,
                                                    &auth_rec.stream_rules,
                                                );
                                                authenticated = true;
                                                // Authenticated: free the pending slot.
                                                drop(pending.take());
                                                    let (close_tx, new_close_rx) = tokio::sync::oneshot::channel::<()>();
                                                let connection_id = next_connection_id();
                                                {
                                                    let mut conns = state.active_connections.lock().unwrap();
                                                    conns.push(ActiveNativeConnection {
                                                        id: connection_id,
                                                        auth_key_hash: auth_rec.auth_key.clone(),
                                                        role: auth_rec.role.clone(),
                                                        stream_rules: auth_rec.stream_rules.clone(),
                                                        close_tx: Some(close_tx),
                                                        session_id: None,
                                                    });
                                                }
                                                active_guard.track(connection_id);
                                                close_rx_fused = new_close_rx;
                                                _keep_alive_tx = None;

                                                if writer.send(crate::codec::LivenFrame::Ok).await.is_err() {
                                                    break;
                                                }
                                            } else {
                                                let err = WireError::new(
                                                    "auth_revoked",
                                                    "Authentication failed: key has been revoked",
                                                );
                                                let _ = writer
                                                    .send(crate::codec::LivenFrame::Err(err.into_message()))
                                                    .await;
                                                break;
                                            }
                                        } else {
                                            let err = WireError::new(
                                                "auth_failed",
                                                "Authentication failed",
                                            );
                                            let _ = writer
                                                .send(crate::codec::LivenFrame::Err(err.into_message()))
                                                .await;
                                            break;
                                        }
                                    } else if writer.send(LivenFrame::Ok).await.is_err() {
                                        break;
                                    }
                                }
                                crate::codec::LivenFrame::Query(query_str) => {
                                    if let Err(e) = crate::executor::authorize_query_str(&query_str, &access) {
                                        let err = WireError::from_liven(&e);
                                        let frame = LivenFrame::Err(err.into_message());
                                        let sent = if parse_tail_query(&query_str).is_some()
                                            || matches!(parse_query(&query_str), Ok(Query::Listen { .. }))
                                        {
                                            send_native_subscription_frame(
                                                &mut writer, &mut reader, &mut close_rx_fused, frame,
                                            ).await
                                        } else {
                                            writer.send(frame).await.is_ok()
                                        };
                                        if !sent {
                                            break;
                                        }
                                        continue;
                                    }

                                    let parsed_query = parse_query(&query_str);
                                    if let Ok(Query::Listen {
                                        pipeline: pipeline_stages,
                                        after_sequence,
                                    }) = parsed_query
                                    {
                                        if let Err(e) = validate_live_pipeline(&pipeline_stages) {
                                            let err = WireError::from_liven(&e);
                                            if !send_native_subscription_frame(
                                                &mut writer, &mut reader, &mut close_rx_fused,
                                                LivenFrame::Err(err.into_message()),
                                            ).await {
                                                break;
                                            }
                                            continue;
                                        }
                                        // Historical replay can be large; keep it
                                        // off the connection future and cancel the scan
                                        // cooperatively if the client disconnects.
                                        let replay_engine = engine_client.clone();
                                        let replay_pipeline = pipeline_stages.clone();
                                        let replay_access = access.clone();
                                        let replay_tags = allowed_tags.clone();
                                        let query_permit = match state.query_gate.clone().try_acquire_owned() {
                                            Ok(permit) => permit,
                                            Err(tokio::sync::TryAcquireError::NoPermits) => {
                                                let _wait = GateWaitProbeGuard::new();
                                                tokio::select! {
                                                    biased;
                                                    _ = &mut close_rx_fused => break,
                                                    _ = next_frame(&mut reader, None) => break,
                                                    permit = state.query_gate.clone().acquire_owned() => {
                                                        match permit {
                                                            Ok(permit) => permit,
                                                            Err(_) => break,
                                                        }
                                                    }
                                                }
                                            }
                                            Err(_) => break,
                                        };
                                        let total_permit = match state.blocking_gate.clone().try_acquire_owned() {
                                            Ok(permit) => permit,
                                            Err(tokio::sync::TryAcquireError::NoPermits) => {
                                                let _wait = GateWaitProbeGuard::new();
                                                tokio::select! {
                                                    biased;
                                                    _ = &mut close_rx_fused => break,
                                                    _ = next_frame(&mut reader, None) => break,
                                                    permit = state.blocking_gate.clone().acquire_owned() => {
                                                        match permit {
                                                            Ok(permit) => permit,
                                                            Err(_) => break,
                                                        }
                                                    }
                                                }
                                            }
                                            Err(_) => break,
                                        };
                                        let permits = GatePermits {
                                            _total: total_permit,
                                            _read: Some(query_permit),
                                        };
                                        let cancel = Arc::new(AtomicBool::new(false));
                                        let cancel_guard = CancelGuard::new(cancel.clone());
                                        let replay_task = spawn_gated(permits, move || {
                                            if cancel.load(Ordering::Relaxed) {
                                                return Err(LivenError::Subscription(
                                                    "subscription cancelled".into(),
                                                ));
                                            }
                                            prepare_pipeline_subscription(
                                                replay_engine,
                                                replay_pipeline,
                                                Some(replay_access),
                                                replay_tags,
                                                after_sequence,
                                                Some(&cancel),
                                            )
                                        });
                                        let replay = tokio::select! {
                                            biased;
                                            _ = &mut close_rx_fused => break,
                                            _ = next_frame(&mut reader, None) => break,
                                            res = replay_task => res,
                                        };
                                        drop(cancel_guard);
                                        let prepared = replay.unwrap_or_else(|e| {
                                            Err(LivenError::Internal(format!("Historical replay task failed: {e}")))
                                        });
                                        if serve_native_subscription(
                                            &mut writer, &mut reader, &mut close_rx_fused,
                                            prepared, after_sequence.is_some(),
                                        ).await {
                                            break;
                                        }
                                        continue;
                                    }

                                    let parsed_tail = match parse_tail_query(&query_str) {
                                        Some(Ok(tail)) => Some(tail),
                                        Some(Err(e)) => {
                                            let err = WireError::new("parse_error", format!("Parser error: {e}"));
                                            if !send_native_subscription_frame(
                                                &mut writer, &mut reader, &mut close_rx_fused,
                                                LivenFrame::Err(err.into_message()),
                                            ).await {
                                                break;
                                            }
                                            continue;
                                        }
                                        None => None,
                                    };
                                    if let Some(tail) = parsed_tail {
                                        let prepared = if let Some(after) = tail.after_sequence {
                                            let permits = tokio::select! {
                                                biased;
                                                _ = &mut close_rx_fused => break,
                                                _ = next_frame(&mut reader, None) => break,
                                                res = acquire_blocking_permits(&state.blocking_gate, Some(&state.query_gate)) => res,
                                            };
                                            let permits = match permits {
                                                Ok((permits, _)) => permits,
                                                Err(e) => {
                                                    let err = WireError::from_liven(&e);
                                                    if !send_native_subscription_frame(
                                                        &mut writer, &mut reader, &mut close_rx_fused,
                                                        LivenFrame::Err(err.into_message()),
                                                    ).await {
                                                        break;
                                                    }
                                                    continue;
                                                }
                                            };
                                            let tail_engine = engine_client.clone();
                                            let tail_stream = tail.stream_name.clone();
                                            let tail_access = access.clone();
                                            let tail_tags = allowed_tags.clone();
                                            let cancel = Arc::new(AtomicBool::new(false));
                                            let cancel_guard = CancelGuard::new(cancel.clone());
                                            let task = spawn_gated(permits, move || {
                                                if cancel.load(Ordering::Relaxed) {
                                                    return Err(LivenError::Subscription(
                                                        "subscription cancelled".into(),
                                                    ));
                                                }
                                                prepare_tail_subscription(
                                                    tail_engine,
                                                    tail_stream,
                                                    Some(after),
                                                    Some(tail_access),
                                                    tail_tags,
                                                    Some(&cancel),
                                                )
                                            });
                                            let result = tokio::select! {
                                                biased;
                                                _ = &mut close_rx_fused => break,
                                                _ = next_frame(&mut reader, None) => break,
                                                res = task => res,
                                            };
                                            drop(cancel_guard);
                                            result.unwrap_or_else(|e| {
                                                Err(LivenError::Internal(format!("Historical replay task failed: {e}")))
                                            })
                                        } else {
                                            prepare_tail_subscription(
                                                engine_client.clone(),
                                                tail.stream_name.clone(),
                                                None,
                                                Some(access.clone()),
                                                allowed_tags.clone(),
                                                None,
                                            )
                                        };
                                        if serve_native_subscription(
                                            &mut writer, &mut reader, &mut close_rx_fused,
                                            prepared, tail.after_sequence.is_some(),
                                        ).await {
                                            break;
                                        }
                                        continue;
                                    } else {
                                        let query = match parsed_query {
                                            Ok(query) => query,
                                            Err(e) => {
                                                let err =
                                                    WireError::new("parse_error", format!("Parser error: {}", e));
                                                let _ = writer
                                                    .send(crate::codec::LivenFrame::Err(err.into_message()))
                                                    .await;
                                                continue;
                                            }
                                        };
                                        let result = if crate::executor::query_is_cheap(&query) {
                                            Ok(crate::executor::execute_query_for_access(
                                                &engine_client,
                                                &query,
                                                &access,
                                            ))
                                        } else {
                                            let read_only = !crate::executor::query_is_mutation(&query);
                                            let read_permit = if read_only {
                                                match state.query_gate.clone().try_acquire_owned() {
                                                    Ok(permit) => Some(permit),
                                                    Err(tokio::sync::TryAcquireError::NoPermits) => {
                                                        let _wait = GateWaitProbeGuard::new();
                                                        Some(tokio::select! {
                                                            biased;
                                                            _ = &mut close_rx_fused => break,
                                                            _ = next_frame(&mut reader, None) => break,
                                                            permit = state.query_gate.clone().acquire_owned() => {
                                                                match permit {
                                                                    Ok(permit) => permit,
                                                                    Err(_) => break,
                                                                }
                                                            }
                                                        })
                                                    }
                                                    Err(_) => break,
                                                }
                                            } else {
                                                None
                                            };
                                            let total_permit = match state.blocking_gate.clone().try_acquire_owned() {
                                                Ok(permit) => permit,
                                                Err(tokio::sync::TryAcquireError::NoPermits) => {
                                                    let _wait = GateWaitProbeGuard::new();
                                                    tokio::select! {
                                                        biased;
                                                        _ = &mut close_rx_fused => break,
                                                        _ = next_frame(&mut reader, None) => break,
                                                        permit = state.blocking_gate.clone().acquire_owned() => {
                                                            match permit {
                                                                Ok(permit) => permit,
                                                                Err(_) => break,
                                                            }
                                                        }
                                                    }
                                                }
                                                Err(_) => break,
                                            };
                                            let permits = GatePermits {
                                                _total: total_permit,
                                                _read: read_permit,
                                            };
                                            let query_engine = engine_client.clone();
                                            let query_access = access.clone();
                                            let cancel = Arc::new(AtomicBool::new(false));
                                            let cancel_guard = CancelGuard::new(cancel.clone());
                                            let query_task = spawn_gated(permits, move || {
                                                if cancel.load(Ordering::Relaxed) {
                                                    return Ok(Vec::new());
                                                }
                                                execute_query_for_access_cancellable(
                                                    &query_engine,
                                                    &query,
                                                    &query_access,
                                                    &cancel,
                                                )
                                            });
                                            let result = tokio::select! {
                                                biased;
                                                _ = &mut close_rx_fused => break,
                                                _ = next_frame(&mut reader, None) => break,
                                                res = query_task => res,
                                            };
                                            drop(cancel_guard);
                                            result
                                        };
                                        let records = match result {
                                            Ok(Ok(records)) => records
                                                .into_iter()
                                                .filter(|rec| {
                                                    allowed_tags.is_empty()
                                                        || allowed_tags
                                                            .contains(&(rec.type_tag as u32))
                                                })
                                                .collect(),
                                            Ok(Err(e)) => {
                                                let err = WireError::from_liven(&e);
                                                let _ = writer
                                                    .send(crate::codec::LivenFrame::Err(err.into_message()))
                                                    .await;
                                                continue;
                                            }
                                            Err(e) => {
                                                let err = WireError::from_liven(&LivenError::Internal(
                                                    format!("Query task failed: {e}"),
                                                ));
                                                let _ = writer
                                                    .send(crate::codec::LivenFrame::Err(err.into_message()))
                                                    .await;
                                                continue;
                                            }
                                        };
                                        if writer.send(crate::codec::LivenFrame::Records(records)).await.is_err() {
                                            break;
                                        }
                                    }
                                }
                                _ => {}
                            }
                        }
                        _ => break,
                    }
                }
                _ = &mut close_rx_fused => {
                    break;
                }
            }
        }
        active_guard.clear();
    }

    info!(
        "Server ready — LivenDB {} accepting connections",
        version_for_ready
    );

    if let Some(ui_listener) = ui_listener {
        let ui_server = axum::serve(
            ui_listener,
            ui_app.into_make_service_with_connect_info::<SocketAddr>(),
        );

        tokio::select! {
            // Scoped to this UI server: dropping run_server cancels the sampler.
            _ = state.dashboard.run(move || dashboard_sample(&engine)) => unreachable!(),
            res = ui_server => {
                if let Err(e) = res {
                    return Err(LivenError::Internal(format!("UI server error: {}", e)));
                }
            }
            res = tcp_handle => {
                let Err(e) = res;
                return Err(LivenError::Internal(format!("TCP server error: {}", e)));
            }
        }
    } else {
        let Err(e) = tcp_handle.await;
        return Err(LivenError::Internal(format!("TCP server error: {}", e)));
    }

    Ok(())
}

/// Map a role string to its capability bitmask.
///
/// Used throughout the server to convert the string role stored in
/// `AuthKeyRecord` (and replicated in `SessionInfo`) into a bitmask
/// suitable for `check_query_capabilities`.
pub fn capabilities_for_role(role: &str) -> u8 {
    crate::security::capabilities_for_role(role)
}

/// Next frame from `reader`, or `None` if `deadline` passes first.
async fn next_frame<St>(
    reader: &mut St,
    deadline: Option<tokio::time::Instant>,
) -> Option<Option<St::Item>>
where
    St: futures_util::Stream + Unpin,
{
    match deadline {
        Some(at) => tokio::time::timeout_at(at, reader.next()).await.ok(),
        None => Some(reader.next().await),
    }
}

async fn send_native_subscription_frame(
    writer: &mut (impl futures_util::Sink<LivenFrame> + Unpin),
    reader: &mut (impl futures_util::Stream + Unpin),
    close: &mut tokio::sync::oneshot::Receiver<()>,
    frame: LivenFrame,
) -> bool {
    // Any input ends the subscription, including EOF on a peer half-close.
    tokio::select! {
        biased;
        _ = close => false,
        _ = reader.next() => false,
        result = writer.send(frame) => result.is_ok(),
    }
}

// Returns true when the connection must close. Only a successfully reported
// preparation error leaves the connection available for another request.
async fn serve_native_subscription(
    writer: &mut (impl futures_util::Sink<LivenFrame> + Unpin),
    reader: &mut (impl futures_util::Stream + Unpin),
    close: &mut tokio::sync::oneshot::Receiver<()>,
    prepared: crate::error::Result<PreparedSubscription>,
    durable_replay: bool,
) -> bool {
    let (records, mut live) = match prepared {
        Ok(prepared) => prepared.into_parts(),
        Err(e) => {
            let frame = LivenFrame::Err(WireError::from_liven(&e).into_message());
            return !send_native_subscription_frame(writer, reader, close, frame).await;
        }
    };
    if durable_replay {
        // History can exceed the client's frame limit in aggregate.
        for record in records {
            if !send_native_subscription_frame(
                writer,
                reader,
                close,
                LivenFrame::Records(vec![record]),
            )
            .await
            {
                return true;
            }
        }
    } else if !records.is_empty()
        && !send_native_subscription_frame(writer, reader, close, LivenFrame::Records(records))
            .await
    {
        return true;
    }

    loop {
        let item = tokio::select! {
            biased;
            _ = &mut *close => break,
            _ = reader.next() => break,
            item = live.next() => item,
        };
        match item {
            Some(Ok(record)) => {
                if !send_native_subscription_frame(
                    writer,
                    reader,
                    close,
                    LivenFrame::Records(vec![record]),
                )
                .await
                {
                    break;
                }
            }
            Some(Err(e)) => {
                let frame = LivenFrame::Err(WireError::from_liven(&e).into_message());
                send_native_subscription_frame(writer, reader, close, frame).await;
                break;
            }
            None => break,
        }
    }
    true
}

pub fn check_query_capabilities(query_str: &str, capabilities: u8) -> bool {
    crate::executor::authorize_query_str(query_str, &AccessPolicy::from_caps(capabilities)).is_ok()
}

/// Map a `WireError` onto a REST response.
///
/// The status code and human-readable body keep the pre-existing shape so
/// current HTTP clients keep working; the stable machine code travels in
/// `x-liven-error-code`.
fn wire_error_response(
    status: StatusCode,
    err: WireError,
    mut headers: HeaderMap,
) -> axum::response::Response {
    if let Ok(code) = header::HeaderValue::from_str(&err.code) {
        headers.insert("x-liven-error-code", code);
    }
    (status, headers, err.message).into_response()
}

/// A strict `host[:port]` authority from a `Host` header or an `Origin` URL.
///
/// The host keeps its original spelling (including IPv6 brackets) so
/// comparisons stay exact apart from ASCII case; IP parsing is only used to
/// validate IP literals and decide whether one is loopback.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct HttpAuthority<'a> {
    host: &'a str,
    port: Option<&'a str>,
}

impl<'a> HttpAuthority<'a> {
    fn parse(authority: &'a str) -> Option<Self> {
        if authority.is_empty() || authority.contains('@') {
            return None;
        }
        // Reject anything that is not a valid HTTP authority: paths, queries,
        // fragments, whitespace/control bytes, malformed brackets or an
        // unbracketed IPv6 literal.
        authority.parse::<axum::http::uri::Authority>().ok()?;

        let (host, port) = if let Some(rest) = authority.strip_prefix('[') {
            let end = rest.find(']')?;
            let inner = &rest[..end];
            let suffix = &rest[end + 1..];
            if inner.parse::<std::net::Ipv6Addr>().is_err() {
                return None;
            }
            let port = if suffix.is_empty() {
                None
            } else {
                Some(parse_port(suffix.strip_prefix(':')?)?)
            };
            (&authority[..end + 2], port)
        } else {
            let (host, port) = match authority.split_once(':') {
                Some((host, port)) => (host, Some(parse_port(port)?)),
                None => (authority, None),
            };
            if !valid_hostname_or_ipv4(host) {
                return None;
            }
            (host, port)
        };
        Some(HttpAuthority { host, port })
    }

    fn is_loopback(&self) -> bool {
        if let Some(inner) = self
            .host
            .strip_prefix('[')
            .and_then(|h| h.strip_suffix(']'))
        {
            inner
                .parse::<std::net::Ipv6Addr>()
                .is_ok_and(|ip| ip.is_loopback())
        } else if self.host.eq_ignore_ascii_case("localhost") {
            true
        } else {
            self.host
                .parse::<std::net::Ipv4Addr>()
                .is_ok_and(|ip| ip.is_loopback())
        }
    }

    fn same_origin(&self, other: &HttpAuthority<'_>) -> bool {
        self.host.eq_ignore_ascii_case(other.host) && self.port == other.port
    }
}

fn parse_port(port: &str) -> Option<&str> {
    if port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    port.parse::<u16>().ok()?;
    Some(port)
}

fn valid_hostname_or_ipv4(host: &str) -> bool {
    if host.is_empty() {
        return false;
    }
    if host.bytes().all(|b| b.is_ascii_digit() || b == b'.') {
        return host.parse::<std::net::Ipv4Addr>().is_ok();
    }
    true
}

fn valid_origin_scheme(scheme: &str) -> bool {
    scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https")
}

/// `host[:port]` of an `Origin` value (`scheme://host[:port]`), validated with
/// the same strict authority rules as the `Host` header.
fn origin_authority(origin: &str) -> Option<HttpAuthority<'_>> {
    let (scheme, rest) = origin.split_once("://")?;
    if !valid_origin_scheme(scheme) {
        return None;
    }
    HttpAuthority::parse(rest)
}

fn configured_authority(host: &str, port: u16) -> String {
    let host = host.trim();
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

/// Browser-facing request checks for the HTTP API and dashboard, then
/// security headers on every response.
///
/// - With `security.mode = "none"` the `Host` must be loopback or the
///   configured host, so a page that rebinds its DNS name to 127.0.0.1 cannot
///   reach an unauthenticated development server.
/// - A request carrying an `Origin` (every browser fetch and WebSocket) must
///   come from this server's own origin or from `server.cors_allowed_origins`.
///   This stops other sites from driving the API or opening the WebSocket with
///   the user's session. Non-browser clients send no `Origin` and are
///   unaffected; they still need a session or auth key.
async fn http_guard(
    State(state): State<Arc<ServerState>>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let headers = request.headers();
    let mut host_values = headers.get_all(header::HOST).iter();
    let first_host = host_values.next();
    if host_values.next().is_some() {
        return (StatusCode::FORBIDDEN, "Host not allowed").into_response();
    }
    let host = match first_host {
        None => None,
        Some(value) => {
            let Ok(raw) = value.to_str() else {
                return (StatusCode::FORBIDDEN, "Host not allowed").into_response();
            };
            let Some(authority) = HttpAuthority::parse(raw) else {
                return (StatusCode::FORBIDDEN, "Host not allowed").into_response();
            };
            Some(authority)
        }
    };
    let server = &state.config.server;

    if state.config.security.mode == "none" {
        let configured_raw = configured_authority(&server.host, server.webui_port);
        let configured = HttpAuthority::parse(&configured_raw);
        let ok = host.as_ref().is_some_and(|h| {
            h.is_loopback() || configured.as_ref().is_some_and(|c| c.same_origin(h))
        });
        if !ok {
            return (StatusCode::FORBIDDEN, "Host not allowed").into_response();
        }
    }

    let mut origin_values = headers.get_all(header::ORIGIN).iter();
    let first_origin = origin_values.next();
    if origin_values.next().is_some() {
        return (StatusCode::FORBIDDEN, "Origin not allowed").into_response();
    }
    if let Some(origin_header) = first_origin {
        let Ok(origin) = origin_header.to_str() else {
            return (StatusCode::FORBIDDEN, "Origin not allowed").into_response();
        };
        let same_origin = origin_authority(origin)
            .is_some_and(|a| host.as_ref().is_some_and(|h| a.same_origin(h)));
        let listed = server
            .cors_allowed_origins
            .iter()
            .any(|allowed| allowed.trim_end_matches('/').eq_ignore_ascii_case(origin));
        if !same_origin && !listed {
            return (StatusCode::FORBIDDEN, "Origin not allowed").into_response();
        }
    }

    let mut response = next.run(request).await;
    let h = response.headers_mut();
    h.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        header::HeaderValue::from_static("nosniff"),
    );
    h.insert(
        header::X_FRAME_OPTIONS,
        header::HeaderValue::from_static("DENY"),
    );
    h.insert(
        header::REFERRER_POLICY,
        header::HeaderValue::from_static("no-referrer"),
    );
    h.insert(
        header::CONTENT_SECURITY_POLICY,
        header::HeaderValue::from_static(
            "default-src 'self'; script-src 'self'; \
             style-src 'self' 'unsafe-inline'; \
             font-src 'self'; img-src 'self' data: blob:; \
             connect-src 'self' ws: wss:; object-src 'none'; base-uri 'self'; \
             form-action 'self'; frame-ancestors 'none'",
        ),
    );
    response
}

/// CORS for `server.cors_allowed_origins`. Empty: no CORS headers at all, so
/// browsers only allow same-origin calls (all the bundled dashboard needs).
fn cors_layer(origins: &[String]) -> Option<CorsLayer> {
    let parsed: Vec<header::HeaderValue> = origins
        .iter()
        .filter_map(|o| header::HeaderValue::from_str(o.trim_end_matches('/')).ok())
        .collect();
    if parsed.is_empty() {
        return None;
    }
    Some(
        CorsLayer::new()
            .allow_origin(parsed)
            .allow_methods([axum::http::Method::GET, axum::http::Method::POST])
            .allow_headers([header::CONTENT_TYPE, header::AUTHORIZATION])
            .allow_credentials(true),
    )
}

// WebSocket handler. The session comes from the `liven_session` cookie (the
// dashboard) or an `Authorization: Bearer <session>` header (other clients),
// never from the URL, where it would end up in proxy and access logs.
async fn ws_handler(
    ws: WebSocketUpgrade,
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let (session_token, session_role, session_rules) = if state.config.security.mode == "auth_key" {
        // Same checks as every REST call: idle and absolute timeouts, and the
        // role re-read from auth_keys (a revoked key is refused).
        let Ok((_, role, rules, _)) = validate_session_and_slide(&state, &headers) else {
            return (StatusCode::UNAUTHORIZED, "Unauthorized").into_response();
        };
        (session_id_from_headers(&headers), role, rules)
    } else {
        (None, "admin".to_string(), Vec::new())
    };

    ws.on_upgrade(move |socket| {
        handle_socket(socket, state, session_token, session_role, session_rules)
    })
}

#[derive(Deserialize)]
#[serde(tag = "type")]
enum WsRequest {
    #[serde(rename = "query")]
    Query { query: String },
    #[serde(rename = "ping")]
    Ping,
}

#[derive(Serialize)]
#[serde(tag = "type")]
enum WsResponse {
    #[serde(rename = "query_result")]
    QueryResult { data: Record },
    #[serde(rename = "metrics")]
    Metrics {
        ram_usage: u64,
        disk_size: u64,
        segments: u64,
        sequence_id: u64,
        reads: u64,
        writes: u64,
        key_count: usize,
        total_streams: usize,
    },
    #[serde(rename = "pong")]
    Pong,
    #[serde(rename = "error")]
    Error {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<String>,
        message: String,
    },
}

type WsSender = tokio::sync::Mutex<futures_util::stream::SplitSink<WebSocket, Message>>;

async fn send_ws_subscription_response(sender: &WsSender, response: WsResponse) -> bool {
    let Ok(text) = serde_json::to_string(&response) else {
        return false;
    };
    // Include lock acquisition: another socket writer may also be backpressured.
    matches!(
        tokio::time::timeout(Duration::from_secs(5), async {
            sender.lock().await.send(Message::Text(text)).await
        })
        .await,
        Ok(Ok(()))
    )
}

fn ws_subscription_error(error: &LivenError) -> WsResponse {
    let wire_error = WireError::from_liven(error);
    WsResponse::Error {
        code: Some(wire_error.code),
        message: wire_error.message,
    }
}

async fn send_ws_subscription(
    sender: &WsSender,
    stream: impl futures_util::Stream<Item = crate::error::Result<Record>>,
) -> bool {
    tokio::pin!(stream);
    while let Some(item) = stream.next().await {
        match item {
            Ok(record) => {
                if !send_ws_subscription_response(sender, WsResponse::QueryResult { data: record })
                    .await
                {
                    return false;
                }
            }
            Err(e) => {
                return send_ws_subscription_response(sender, ws_subscription_error(&e)).await;
            }
        }
    }
    true
}

// Only server-wide values belong here. Session checks and delivery stay per socket.
struct DashboardMetrics {
    latest: tokio::sync::watch::Sender<Option<String>>,
    demand: tokio::sync::Notify,
}

impl DashboardMetrics {
    fn new() -> Self {
        Self {
            latest: tokio::sync::watch::channel(None).0,
            demand: tokio::sync::Notify::new(),
        }
    }

    fn subscribe(&self) -> tokio::sync::watch::Receiver<Option<String>> {
        let mut rx = self.latest.subscribe();
        rx.mark_changed(); // Deliver an already completed sample immediately.
        self.demand.notify_one();
        rx
    }

    async fn run(&self, collect: impl Fn() -> Option<String> + Clone + Send + 'static) {
        loop {
            if self.latest.receiver_count() == 0 {
                self.latest.send_replace(None);
                while self.latest.receiver_count() == 0 {
                    self.demand.notified().await;
                }
            }
            // One outstanding operation per server, independent of query permits.
            let next = tokio::time::Instant::now() + Duration::from_secs(1);
            match tokio::task::spawn_blocking(collect.clone()).await {
                Ok(Some(sample)) => {
                    self.latest.send_replace(Some(sample));
                }
                Ok(None) => (),
                Err(err) => tracing::warn!("Dashboard metrics task failed: {err}"),
            }
            // No queued ticks or catch-up burst if collection was slow.
            tokio::time::sleep_until(next).await;
        }
    }
}

fn dashboard_sample(engine: &StorageEngine) -> Option<String> {
    let (ram_usage, disk_size, segments, total_streams) = engine.metrics().unwrap_or_default();
    serde_json::to_string(&WsResponse::Metrics {
        ram_usage,
        disk_size,
        segments,
        sequence_id: engine.next_sequence_id(),
        reads: engine.frames_read.load(Ordering::Relaxed),
        writes: engine.next_sequence_id().saturating_sub(1),
        key_count: engine.live_key_count(),
        total_streams,
    })
    .ok()
}

async fn handle_socket(
    socket: WebSocket,
    state: Arc<ServerState>,
    session_token: Option<String>,
    session_role: String,
    session_stream_rules: Vec<StreamRule>,
) {
    let (sender, mut receiver) = socket.split();
    let sender = Arc::new(tokio::sync::Mutex::new(sender));
    let sender_for_stats = sender.clone();
    let sender_for_query = sender.clone();

    // Register this WebSocket connection in active_connections so the background
    // checker can evict it if the key is revoked or role changes. The checker
    // looks up the hash in `auth_keys`, so it must be the auth key hash the
    // session was created from — not a hash of the session id itself.
    let (close_tx, close_rx) = tokio::sync::oneshot::channel::<()>();
    let auth_key_hash_for_conn = session_token
        .as_deref()
        .and_then(|token| session_auth_key_hash(&state, token));
    let connection_id = auth_key_hash_for_conn
        .as_ref()
        .map(|_| next_connection_id());
    let mut active_conn_guard = ActiveConnectionGuard::new(state.clone());
    if let (Some(ref hash), Some(id)) = (auth_key_hash_for_conn.as_ref(), connection_id) {
        let mut conns = state.active_connections.lock().unwrap();
        conns.push(ActiveNativeConnection {
            id,
            auth_key_hash: hash.to_string(),
            role: session_role.clone(),
            stream_rules: session_stream_rules.clone(),
            session_id: session_token.clone(),
            close_tx: Some(close_tx),
        });
        drop(conns);
        active_conn_guard.track(id);
    }

    let mut samples = state.dashboard.subscribe();
    let mut stats_task = TaskGuard::new(tokio::spawn(async move {
        while samples.changed().await.is_ok() {
            let sample = samples.borrow_and_update().clone();
            if let Some(text) = sample
                && sender_for_stats
                    .lock()
                    .await
                    .send(Message::Text(text))
                    .await
                    .is_err()
            {
                break;
            }
        }
    }));

    let (query_tx, mut query_rx) = tokio::sync::mpsc::channel::<(String, AccessPolicy)>(5);
    let engine_query = state.engine.clone();
    let blocking_gate = state.blocking_gate.clone();
    let query_gate = state.query_gate.clone();

    let (query_running, query_stopped) = tokio::sync::oneshot::channel::<()>();
    let mut query_task = TaskGuard::new(tokio::spawn(async move {
        // A failed or timed-out subscription send ends the socket, even if
        // its reader is waiting for the same sender lock (e.g. to send a pong).
        let _query_running = query_running;
        while let Some((query_str, query_access)) = query_rx.recv().await {
            let parsed_tail = parse_tail_query(&query_str);
            if let Some(tail) = parsed_tail {
                let tail = match tail {
                    Ok(tail) => tail,
                    Err(e) => {
                        let resp = WsResponse::Error {
                            code: Some("parse_error".to_string()),
                            message: e,
                        };
                        if !send_ws_subscription_response(&sender_for_query, resp).await {
                            return;
                        }
                        continue;
                    }
                };
                let prepared = if let Some(after) = tail.after_sequence {
                    let (permits, _) =
                        match acquire_blocking_permits(&blocking_gate, Some(&query_gate)).await {
                            Ok(permits) => permits,
                            Err(e) => {
                                if !send_ws_subscription_response(
                                    &sender_for_query,
                                    ws_subscription_error(&e),
                                )
                                .await
                                {
                                    return;
                                }
                                continue;
                            }
                        };
                    let cancel = Arc::new(AtomicBool::new(false));
                    let _cancel_guard = CancelGuard::new(cancel.clone());
                    let tail_engine = engine_query.clone();
                    let tail_access = query_access.clone();
                    spawn_gated_wait(permits, move || {
                        if cancel.load(Ordering::Relaxed) {
                            return Err(LivenError::Subscription("subscription cancelled".into()));
                        }
                        prepare_tail_subscription(
                            tail_engine,
                            tail.stream_name,
                            Some(after),
                            Some(tail_access),
                            Vec::new(),
                            Some(&cancel),
                        )
                    })
                    .await
                    .and_then(|result| result)
                } else {
                    prepare_tail_subscription(
                        engine_query.clone(),
                        tail.stream_name,
                        None,
                        Some(query_access.clone()),
                        Vec::new(),
                        None,
                    )
                };
                let sent = match prepared {
                    Ok(prepared) => {
                        send_ws_subscription(&sender_for_query, prepared.into_stream()).await
                    }
                    Err(e) => {
                        send_ws_subscription_response(&sender_for_query, ws_subscription_error(&e))
                            .await
                    }
                };
                if !sent {
                    return;
                }
            } else {
                match parse_query(&query_str) {
                    Ok(query @ (Query::Listen { .. } | Query::Pipeline(_))) => {
                        let (pipeline, after_sequence) = match query {
                            Query::Listen {
                                pipeline,
                                after_sequence,
                            } => (pipeline, after_sequence),
                            Query::Pipeline(pipeline) => (pipeline, None),
                            _ => unreachable!(),
                        };
                        let stream = async {
                            validate_live_pipeline(&pipeline)?;
                            let (permits, _) =
                                acquire_blocking_permits(&blocking_gate, Some(&query_gate)).await?;
                            let cancel = Arc::new(AtomicBool::new(false));
                            let _cancel_guard = CancelGuard::new(cancel.clone());
                            execute_query_stream_for_access(
                                engine_query.clone(),
                                pipeline,
                                query_access,
                                permits.into_vec(),
                                cancel,
                                after_sequence,
                            )
                            .await
                        }
                        .await;
                        let sent = match stream {
                            Ok(stream) => send_ws_subscription(&sender_for_query, stream).await,
                            Err(e) => {
                                send_ws_subscription_response(
                                    &sender_for_query,
                                    ws_subscription_error(&e),
                                )
                                .await
                            }
                        };
                        if !sent {
                            return;
                        }
                    }
                    Ok(Query::ListStreams) => match crate::executor::execute_query_for_access(
                        &engine_query,
                        &Query::ListStreams,
                        &query_access,
                    ) {
                        Ok(records) => {
                            for record in records {
                                let resp = WsResponse::QueryResult { data: record };
                                if let Ok(msg_str) = serde_json::to_string(&resp) {
                                    let mut sender_guard = sender_for_query.lock().await;
                                    if sender_guard.send(Message::Text(msg_str)).await.is_err() {
                                        break;
                                    }
                                }
                            }
                        }
                        Err(e) => {
                            let wire_err = WireError::from_liven(&e);
                            let resp = WsResponse::Error {
                                code: Some(wire_err.code),
                                message: wire_err.message,
                            };
                            if let Ok(msg_str) = serde_json::to_string(&resp) {
                                let mut sender_guard = sender_for_query.lock().await;
                                let _ = sender_guard.send(Message::Text(msg_str)).await;
                            }
                        }
                    },
                    Ok(_) => {
                        let resp = WsResponse::Error {
                            code: Some("parse_error".to_string()),
                            message: "Expected a subscription pipeline".to_string(),
                        };
                        if let Ok(msg_str) = serde_json::to_string(&resp) {
                            let mut sender_guard = sender_for_query.lock().await;
                            let _ = sender_guard.send(Message::Text(msg_str)).await;
                        }
                    }
                    Err(e) => {
                        let resp = WsResponse::Error {
                            code: Some("parse_error".to_string()),
                            message: e,
                        };
                        if let Ok(msg_str) = serde_json::to_string(&resp) {
                            let mut sender_guard = sender_for_query.lock().await;
                            let _ = sender_guard.send(Message::Text(msg_str)).await;
                        }
                    }
                }
            }
        }
    }));

    // Per-query capability check: verify the session role and stream rules are
    // still valid before forwarding each WsRequest::Query to the processing task.
    let mut access = AccessPolicy::from_role(&session_role, &session_stream_rules);

    let close = async {
        tokio::select! {
            _ = close_rx => {},
            _ = query_stopped => {},
        }
    };
    tokio::pin!(close);
    let mut pending_message: Option<Result<Message, axum::Error>> = None;
    'socket: loop {
        let msg = if let Some(pending) = pending_message.take() {
            Some(pending)
        } else {
            tokio::select! {
                biased;
                _ = &mut close => break 'socket,
                msg = receiver.next() => msg,
            }
        };
        match msg {
            Some(Ok(Message::Text(txt))) => {
                if let Ok(req) = serde_json::from_str::<WsRequest>(&txt) {
                    match req {
                        WsRequest::Query { query } => {
                            // Re-validate session before every query.
                            if let Some(ref token) = session_token {
                                let sessions = state.sessions.lock().unwrap();
                                if let Some(session) = sessions.get(token) {
                                    let current_role = session.role.clone();
                                    let current_rules = session.stream_rules.clone();
                                    if current_role != session_role
                                        || current_rules != session_stream_rules
                                    {
                                        break 'socket;
                                    }
                                    access = AccessPolicy::from_role(&current_role, &current_rules);
                                } else {
                                    break 'socket;
                                }
                            }

                            if let Err(e) = crate::executor::authorize_query_str(&query, &access) {
                                let wire_err = WireError::from_liven(&e);
                                let resp = WsResponse::Error {
                                    code: Some(wire_err.code),
                                    message: wire_err.message,
                                };
                                if let Ok(msg_str) = serde_json::to_string(&resp) {
                                    let send_error = async {
                                        let mut sender_guard = sender.lock().await;
                                        let _ = sender_guard.send(Message::Text(msg_str)).await;
                                    };
                                    tokio::pin!(send_error);
                                    tokio::select! {
                                        biased;
                                        _ = &mut close => break 'socket,
                                        _ = &mut send_error => {}
                                    }
                                }
                            } else {
                                // Wait for query queue capacity while still watching
                                // for socket closure and revocation. One extra frame
                                // is retained at most, preserving backpressure.
                                let send_query = query_tx.send((query, access.clone()));
                                tokio::pin!(send_query);
                                loop {
                                    tokio::select! {
                                        biased;
                                        _ = &mut close => break 'socket,
                                        res = &mut send_query => {
                                            if res.is_err() {
                                                break 'socket;
                                            }
                                            break;
                                        }
                                        msg = receiver.next() => {
                                            match msg {
                                                Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break 'socket,
                                                Some(Ok(other)) if pending_message.is_none() => {
                                                    pending_message = Some(Ok(other));
                                                }
                                                Some(Ok(_)) => {
                                                    // Queue and the single buffered frame are
                                                    // both occupied: close instead of
                                                    // buffering an unbounded input stream.
                                                    break 'socket;
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        WsRequest::Ping => {
                            let resp = WsResponse::Pong;
                            if let Ok(msg_str) = serde_json::to_string(&resp) {
                                let send_pong = async {
                                    let mut sender_guard = sender.lock().await;
                                    sender_guard.send(Message::Text(msg_str)).await.is_ok()
                                };
                                tokio::pin!(send_pong);
                                let sent = tokio::select! {
                                    biased;
                                    _ = &mut close => false,
                                    ok = &mut send_pong => ok,
                                };
                                if !sent {
                                    break 'socket;
                                }
                            }
                        }
                    }
                }
            }
            Some(Ok(Message::Close(_))) => break 'socket,
            _ => break 'socket,
        }
    }

    // Stop background tasks so they cannot keep the socket alive or continue
    // delivering records after this connection is closed/evicted.
    stats_task.abort_and_join().await;
    query_task.abort_and_join().await;
    active_conn_guard.clear();
}

// REST endpoints
#[derive(Deserialize)]
struct RawIngestRecord {
    stream: String,
    key: String,
    value: serde_json::Value,
}

fn json_to_datavalue(val: serde_json::Value) -> DataValue {
    match val {
        serde_json::Value::Null => DataValue::Null,
        serde_json::Value::Bool(b) => DataValue::Bool(b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                DataValue::Int(i)
            } else if let Some(u) = n.as_u64() {
                DataValue::UInt(u)
            } else if let Some(f) = n.as_f64() {
                DataValue::Float(ordered_float::OrderedFloat(f))
            } else {
                DataValue::Null
            }
        }
        serde_json::Value::String(s) => DataValue::String(s),
        serde_json::Value::Array(arr) => {
            DataValue::String(serde_json::Value::Array(arr).to_string())
        }
        serde_json::Value::Object(obj) => {
            if let Some(v) = crate::types::vec_tag_to_vector(&obj) {
                DataValue::Vector(v)
            } else {
                DataValue::String(serde_json::Value::Object(obj).to_string())
            }
        }
    }
}

/// The session id from the `liven_session` cookie, else from an
/// `Authorization: Bearer <id>` header.
fn session_id_from_headers(headers: &HeaderMap) -> Option<String> {
    if let Some(cookie_val) = extract_session_cookie(headers) {
        return Some(cookie_val);
    }
    let auth_header = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let token = auth_header
        .strip_prefix("Bearer ")
        .unwrap_or(auth_header)
        .trim();
    (!token.is_empty()).then(|| token.to_string())
}

fn session_cookie_header(
    config: &crate::config::AppConfig,
    session_id: &str,
    max_age: u32,
) -> String {
    // The Web UI listener is plain HTTP. `allow_insecure_webui` is the
    // explicit assertion that a trusted reverse proxy terminates TLS; never
    // infer HTTPS from client-supplied forwarding headers.
    let secure = if config.server.allow_insecure_webui {
        "; Secure"
    } else {
        ""
    };
    format!(
        "liven_session={}; HttpOnly; SameSite=Lax; Max-Age={}; Path=/{}",
        session_id, max_age, secure
    )
}

fn extract_session_cookie(headers: &HeaderMap) -> Option<String> {
    let cookie_header = headers.get(header::COOKIE)?.to_str().ok()?;
    for cookie in cookie_header.split(';') {
        let parts: Vec<&str> = cookie.split('=').collect();
        if parts.len() == 2 && parts[0].trim() == "liven_session" {
            return Some(parts[1].trim().to_string());
        }
    }
    None
}

pub fn validate_session_and_slide(
    state: &ServerState,
    headers: &HeaderMap,
) -> Result<(String, String, Vec<StreamRule>, HeaderMap), StatusCode> {
    if state.config.security.mode == "none" {
        return Ok((
            "admin".to_string(),
            "admin".to_string(),
            Vec::new(),
            HeaderMap::new(),
        ));
    }

    let Some(session_id) = session_id_from_headers(headers) else {
        return Err(StatusCode::UNAUTHORIZED);
    };

    let mut sessions = state.sessions.lock().unwrap();
    if let Some(session) = sessions.get_mut(&session_id) {
        // 30 minutes idle timeout (1800 seconds)
        if session.last_seen.elapsed() > Duration::from_secs(1800) {
            sessions.remove(&session_id);
            return Err(StatusCode::UNAUTHORIZED);
        }

        // 8 hours absolute timeout (28800 seconds), counted from creation.
        if session.created_at.elapsed() > Duration::from_secs(28800) {
            sessions.remove(&session_id);
            return Err(StatusCode::UNAUTHORIZED);
        }

        // Re-validate role against the auth_keys stream on every request.
        // This ensures role downgrades/revocations take effect immediately
        // for Web UI sessions, not just native wire connections.
        if state.config.security.mode == "auth_key" {
            match lookup_auth_record_for_key_id(&state.engine, &session.user_id) {
                Some(rec) => {
                    if rec.role != session.role {
                        session.role = rec.role;
                    }
                    if rec.stream_rules != session.stream_rules {
                        session.stream_rules = rec.stream_rules;
                    }
                }
                None => {
                    // Key was revoked — session is no longer valid
                    sessions.remove(&session_id);
                    return Err(StatusCode::UNAUTHORIZED);
                }
            }
        }

        session.last_seen = std::time::Instant::now();
        let user_id = session.user_id.clone();
        let role = session.role.clone();
        let stream_rules = session.stream_rules.clone();

        let mut response_headers = HeaderMap::new();
        let cookie = session_cookie_header(&state.config, &session_id, 28800);
        if let Ok(val) = header::HeaderValue::from_str(&cookie) {
            response_headers.insert(header::SET_COOKIE, val);
        }
        Ok((user_id, role, stream_rules, response_headers))
    } else {
        Err(StatusCode::UNAUTHORIZED)
    }
}

/// Revalidate a REST session after a request waited for a blocking permit.
async fn revalidate_rest_session_after_wait(
    state: &Arc<ServerState>,
    headers: &HeaderMap,
) -> Result<AccessPolicy, Box<Response>> {
    match validate_session_and_slide(state, headers) {
        Ok((_, role, rules, _)) => Ok(AccessPolicy::from_role(&role, &rules)),
        Err(status) => Err(Box::new(status.into_response())),
    }
}

/// Revalidate administrator authorization after a request waited for a permit.
async fn revalidate_admin_after_wait(
    state: &Arc<ServerState>,
    headers: &HeaderMap,
) -> Result<(), Box<Response>> {
    match validate_session_and_slide(state, headers) {
        Ok((_, role, _, _)) if role == "admin" => Ok(()),
        Ok(_) => Err(Box::new(
            (StatusCode::FORBIDDEN, "Forbidden: Admin role required").into_response(),
        )),
        Err(status) => Err(Box::new(status.into_response())),
    }
}

#[derive(Deserialize)]
struct SystemLoginRequest {
    token: String,
}

async fn system_auth_login_handler(
    State(state): State<Arc<ServerState>>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    Json(payload): Json<SystemLoginRequest>,
) -> Response {
    let client_ip = peer.ip();
    if let Err(retry_after) = state
        .login_limiter
        .check_and_record(client_ip, Instant::now())
    {
        let mut response = (
            StatusCode::TOO_MANY_REQUESTS,
            "Too many authentication attempts. Try again later.",
        )
            .into_response();
        if let Ok(value) = header::HeaderValue::from_str(&retry_after.as_secs().max(1).to_string())
        {
            response.headers_mut().insert(header::RETRY_AFTER, value);
        }
        return response;
    }

    let token = payload.token.trim();
    if token.is_empty() {
        return (StatusCode::BAD_REQUEST, "Authorization key cannot be empty").into_response();
    }

    // Compute BLAKE3 hash of the pasted raw key
    let hash = blake3::hash(token.as_bytes());
    let hash_hex = crate::security::hex_encode(hash.as_bytes());

    // Look up key in `auth_keys` table/stream
    let opt_record = if state.config.security.mode == "none" {
        // In "none" mode, mock a default root admin record
        Some(AuthKeyRecord {
            key_id: "bypass_admin".to_string(),
            role: "admin".to_string(),
            auth_key: hash_hex.clone(),
            status: "active".to_string(),
            allowed_tags: Vec::new(),
            stream_rules: Vec::new(),
        })
    } else {
        lookup_key_by_hash(&state.engine, &hash_hex)
    };

    match opt_record {
        Some(auth_rec) => {
            if auth_rec.status != "active" {
                return (
                    StatusCode::UNAUTHORIZED,
                    "Authentication failed: This key has been revoked.",
                )
                    .into_response();
            }

            let user_id = auth_rec.key_id.clone();
            let role = auth_rec.role.clone();
            let permissions = if role == "admin" {
                "root".to_string()
            } else {
                role.clone()
            };

            // Generate a secure random session ID
            let mut session_bytes = [0u8; 32];
            rand::RngCore::fill_bytes(&mut rand::rngs::OsRng, &mut session_bytes);
            let session_id = crate::security::hex_encode(&session_bytes);

            {
                let mut sessions = state.sessions.lock().unwrap();
                sessions.insert(
                    session_id.clone(),
                    SessionInfo {
                        user_id: user_id.clone(),
                        role: role.clone(),
                        auth_key_hash: auth_rec.auth_key.clone(),
                        stream_rules: auth_rec.stream_rules.clone(),
                        last_seen: std::time::Instant::now(),
                        created_at: std::time::Instant::now(),
                    },
                );
            }

            state.login_limiter.clear(client_ip);
            let cookie = session_cookie_header(&state.config, &session_id, 28800);

            Response::builder()
                .status(StatusCode::OK)
                .header(header::SET_COOKIE, cookie)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::json!({
                        "status": "success",
                        "user_id": user_id,
                        "permissions": permissions,
                    })
                    .to_string(),
                ))
                .unwrap()
        }
        None => (
            StatusCode::UNAUTHORIZED,
            "Authentication failed: Invalid administrative auth key.",
        )
            .into_response(),
    }
}

#[derive(Serialize)]
struct SystemStatusResponse {
    authenticated: bool,
    user_id: Option<String>,
    role: Option<String>,
}

async fn system_auth_status_handler(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    match validate_session_and_slide(&state, &headers) {
        Ok((user_id, role, _rules, slide_headers)) => (
            StatusCode::OK,
            slide_headers,
            Json(SystemStatusResponse {
                authenticated: true,
                user_id: Some(user_id),
                role: Some(role),
            }),
        )
            .into_response(),
        Err(_) => (
            StatusCode::OK,
            Json(SystemStatusResponse {
                authenticated: false,
                user_id: None,
                role: None,
            }),
        )
            .into_response(),
    }
}

async fn system_auth_logout_handler(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if let Some(cookie_val) = extract_session_cookie(&headers) {
        {
            let mut sessions = state.sessions.lock().unwrap();
            sessions.remove(&cookie_val);
        }
        // Close WebSocket connections bound to this session so queued or
        // executing subscription queries cannot continue after invalidation.
        let mut conns = state.active_connections.lock().unwrap();
        conns.retain_mut(|conn| {
            if conn.session_id.as_deref() == Some(cookie_val.as_str()) {
                if let Some(tx) = conn.close_tx.take() {
                    let _ = tx.send(());
                }
                false
            } else {
                true
            }
        });
    }

    let cookie = session_cookie_header(&state.config, "", 0);

    Response::builder()
        .status(StatusCode::OK)
        .header(header::SET_COOKIE, cookie)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            serde_json::json!({
                "status": "success",
                "message": "Logged out successfully"
            })
            .to_string(),
        ))
        .unwrap()
}

#[derive(Deserialize)]
struct GenerateKeyRequest {
    key_id: String,
    role: String, // 'admin', 'read-only', 'write-only'
    #[serde(default)]
    stream_rules: Vec<StreamRule>,
}

#[derive(Serialize)]
struct GenerateKeyResponse {
    key_id: String,
    role: String,
    auth_key_hash: String,
    status: String,
    raw_key: String, // shown exactly once!
    stream_rules: Vec<StreamRule>,
}

#[derive(Deserialize)]
struct RevokeKeyRequest {
    key_id: String,
}

#[derive(Deserialize)]
struct UpdateRoleRequest {
    key_id: String,
    role: String,
    #[serde(default)]
    stream_rules: Option<Vec<StreamRule>>,
}

async fn system_auth_list_keys_handler(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let (_user_id, role, _rules, slide_headers) = match validate_session_and_slide(&state, &headers)
    {
        Ok(res) => res,
        Err(status) => return status.into_response(),
    };

    if role != "admin" {
        return (StatusCode::FORBIDDEN, "Forbidden: Admin role required").into_response();
    }

    let (permits, waited) = match acquire_state_permits(&state, true).await {
        Ok(value) => value,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    };
    if waited {
        if let Err(resp) = revalidate_admin_after_wait(&state, &headers).await {
            return *resp;
        }
    }
    let engine = state.engine.clone();
    let result = spawn_gated_wait(permits, move || {
        let keys = engine.list_keys(AUTH_SYSTEM_STREAM);
        let mut records = Vec::new();
        for k in keys {
            if let Ok(Some(rec)) = engine.get(AUTH_SYSTEM_STREAM, &k)
                && let DataValue::String(json_str) = rec.value
                && let Ok(auth_rec) = serde_json::from_str::<AuthKeyRecord>(&json_str)
            {
                records.push(auth_rec);
            }
        }
        records
    })
    .await;
    match result {
        Ok(records) => (StatusCode::OK, slide_headers, Json(records)).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn system_auth_generate_key_handler(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Json(payload): Json<GenerateKeyRequest>,
) -> impl IntoResponse {
    let (_user_id, role, _rules, slide_headers) = match validate_session_and_slide(&state, &headers)
    {
        Ok(res) => res,
        Err(status) => return status.into_response(),
    };

    if role != "admin" {
        return (StatusCode::FORBIDDEN, "Forbidden: Admin role required").into_response();
    }

    let payload_role = payload.role.trim().to_lowercase();
    if payload_role != "admin"
        && payload_role != "read-only"
        && payload_role != "write"
        && payload_role != "write-delete"
    {
        return (StatusCode::BAD_REQUEST, "Invalid role").into_response();
    }

    let trimmed_id = payload.key_id.trim();
    if trimmed_id.is_empty() {
        return (StatusCode::BAD_REQUEST, "Key ID cannot be empty").into_response();
    }

    let stream_rules = match crate::security::normalize_stream_rules_for_role(
        &payload_role,
        &payload.stream_rules,
    ) {
        Ok(rules) => rules,
        Err(e) => return (StatusCode::BAD_REQUEST, e).into_response(),
    };

    // Generate cryptographically secure 256-bit (32-byte) key
    let mut raw_key_bytes = [0u8; 32];
    rand::RngCore::fill_bytes(&mut rand::rngs::OsRng, &mut raw_key_bytes);
    let raw_key = crate::security::hex_encode(&raw_key_bytes);

    let hash = blake3::hash(raw_key.as_bytes());
    let hash_hex = crate::security::hex_encode(hash.as_bytes());

    let auth_rec = AuthKeyRecord {
        key_id: trimmed_id.to_string(),
        role: payload_role.clone(),
        auth_key: hash_hex.clone(),
        status: "active".to_string(),
        allowed_tags: Vec::new(),
        stream_rules: stream_rules.clone(),
    };

    let json_val = match serde_json::to_string(&auth_rec) {
        Ok(s) => s,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    };

    let (permits, waited) = match acquire_state_permits(&state, false).await {
        Ok(value) => value,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    };
    if waited {
        if let Err(resp) = revalidate_admin_after_wait(&state, &headers).await {
            return *resp;
        }
    }
    let state_for_write = state.clone();
    let write_id = trimmed_id.to_string();
    let write_role = payload_role.clone();
    let write_hash = hash_hex.clone();
    let write_allowed_tags = auth_rec.allowed_tags.clone();
    let write_rules = auth_rec.stream_rules.clone();
    let write_result = spawn_gated_wait(permits, move || {
        state_for_write.engine.insert_ns(
            &[],
            AUTH_SYSTEM_STREAM,
            &write_id,
            DataValue::String(json_val),
        )?;
        // Write-through to identity_cache, inside the blocking closure so a
        // cancelled HTTP future cannot skip it after the durable append.
        let capabilities = crate::server::capabilities_for_role(&write_role);
        let mut cache = state_for_write.identity_cache.write().unwrap();
        cache.insert(
            write_id.clone(),
            ClientIdentity {
                client_cn: write_id.clone(),
                capabilities,
                allowed_tags: write_allowed_tags,
                auth_key_hash: write_hash,
                stream_rules: write_rules,
            },
        );
        Ok::<(), LivenError>(())
    })
    .await;
    match write_result {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            let message = match &e {
                LivenError::KeyAlreadyExists { .. } => {
                    format!("Key ID '{}' already exists.", trimmed_id)
                }
                _ => format!("Failed to store key: {}", e),
            };
            return (StatusCode::BAD_REQUEST, message).into_response();
        }
        Err(e) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response();
        }
    }

    let response = GenerateKeyResponse {
        key_id: trimmed_id.to_string(),
        role: payload_role,
        auth_key_hash: hash_hex,
        status: "active".to_string(),
        raw_key,
        stream_rules,
    };

    (StatusCode::OK, slide_headers, Json(response)).into_response()
}

async fn system_auth_revoke_key_handler(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Json(payload): Json<RevokeKeyRequest>,
) -> impl IntoResponse {
    let (_user_id, role, _rules, slide_headers) = match validate_session_and_slide(&state, &headers)
    {
        Ok(res) => res,
        Err(status) => return status.into_response(),
    };

    if role != "admin" {
        return (StatusCode::FORBIDDEN, "Forbidden: Admin role required").into_response();
    }

    let trimmed_id = payload.key_id.trim();
    if trimmed_id.is_empty() {
        return (StatusCode::BAD_REQUEST, "Key ID cannot be empty").into_response();
    }

    let (permits, waited) = match acquire_state_permits(&state, false).await {
        Ok(value) => value,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    };
    if waited {
        if let Err(resp) = revalidate_admin_after_wait(&state, &headers).await {
            return *resp;
        }
    }
    let state_for_revoke = state.clone();
    let revoke_id = trimmed_id.to_string();
    let revoke_result = spawn_gated_wait(permits, move || {
        // Get current record
        let opt_record = match state_for_revoke.engine.get(AUTH_SYSTEM_STREAM, &revoke_id) {
            Ok(Some(rec)) => {
                if let DataValue::String(json_str) = rec.value {
                    serde_json::from_str::<AuthKeyRecord>(&json_str).ok()
                } else {
                    None
                }
            }
            _ => None,
        };
        let mut auth_rec = match opt_record {
            Some(rec) => rec,
            None => {
                return Err((StatusCode::NOT_FOUND, "Key not found".to_string()));
            }
        };
        auth_rec.status = "revoked".to_string();
        let json_val = serde_json::to_string(&auth_rec)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        state_for_revoke
            .engine
            .append(
                AUTH_SYSTEM_STREAM,
                &revoke_id,
                DataValue::String(json_val),
                false, // update existing key (do not delete as tombstone)
            )
            .map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("Failed to update storage: {}", e),
                )
            })?;
        // Evict and sever inside the blocking closure so a cancelled HTTP future
        // cannot skip revocation side effects after the durable append.
        {
            let mut cache = state_for_revoke.identity_cache.write().unwrap();
            cache.remove(&revoke_id);
        }
        {
            let mut sessions = state_for_revoke.sessions.lock().unwrap();
            sessions.retain(|_, s| s.user_id != revoke_id);
        }
        kill_active_connections_for_hash(&state_for_revoke, &auth_rec.auth_key);
        Ok::<(), (StatusCode, String)>(())
    })
    .await;
    match revoke_result {
        Ok(Ok(())) => {}
        Ok(Err((status, message))) => return (status, message).into_response(),
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }

    (
        StatusCode::OK,
        slide_headers,
        Json(serde_json::json!({ "status": "success" })),
    )
        .into_response()
}

async fn system_auth_update_role_handler(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Json(payload): Json<UpdateRoleRequest>,
) -> impl IntoResponse {
    let (_user_id, role, _rules, slide_headers) = match validate_session_and_slide(&state, &headers)
    {
        Ok(res) => res,
        Err(status) => return status.into_response(),
    };
    if role != "admin" {
        return (StatusCode::FORBIDDEN, "Forbidden: Admin role required").into_response();
    }

    let new_role = payload.role.trim().to_lowercase();
    if !["admin", "read-only", "write", "write-delete"].contains(&new_role.as_str()) {
        return (StatusCode::BAD_REQUEST, "Invalid role").into_response();
    }

    let trimmed_id = payload.key_id.trim();
    if trimmed_id.is_empty() {
        return (StatusCode::BAD_REQUEST, "Key ID cannot be empty").into_response();
    }

    let new_stream_rules = match payload.stream_rules {
        Some(ref rules) => {
            match crate::security::normalize_stream_rules_for_role(&new_role, rules) {
                Ok(rules) => Some(rules),
                Err(e) => return (StatusCode::BAD_REQUEST, e).into_response(),
            }
        }
        None => None,
    };

    enum RoleUpdateOutcome {
        Unchanged,
        Updated { stream_rules: Vec<StreamRule> },
    }
    let (permits, waited) = match acquire_state_permits(&state, false).await {
        Ok(value) => value,
        Err(e) => return (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    };
    if waited {
        if let Err(resp) = revalidate_admin_after_wait(&state, &headers).await {
            return *resp;
        }
    }
    let state_for_update = state.clone();
    let update_id = trimmed_id.to_string();
    let new_role_for_task = new_role.clone();
    let update_result = spawn_gated_wait(permits, move || {
        // Fetch existing record — same lookup pattern as revoke handler
        let opt_record = match state_for_update.engine.get(AUTH_SYSTEM_STREAM, &update_id) {
            Ok(Some(rec)) => {
                if let DataValue::String(json_str) = rec.value {
                    serde_json::from_str::<AuthKeyRecord>(&json_str).ok()
                } else {
                    None
                }
            }
            _ => None,
        };
        let mut auth_rec = match opt_record {
            Some(rec) => rec,
            None => {
                return Err((StatusCode::NOT_FOUND, "Key not found".to_string()));
            }
        };
        if new_stream_rules.is_none()
            && let Err(e) = crate::security::normalize_stream_rules_for_role(
                &new_role_for_task,
                &auth_rec.stream_rules,
            )
        {
            return Err((StatusCode::BAD_REQUEST, e));
        }
        let role_changed = auth_rec.role != new_role_for_task;
        let rules_changed = new_stream_rules
            .as_ref()
            .is_some_and(|rules| *rules != auth_rec.stream_rules);
        if !role_changed && !rules_changed {
            return Ok(RoleUpdateOutcome::Unchanged);
        }
        let old_hash = auth_rec.auth_key.clone();
        auth_rec.role = new_role_for_task.clone();
        if let Some(rules) = new_stream_rules {
            auth_rec.stream_rules = rules;
        }
        let json_val = serde_json::to_string(&auth_rec)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        state_for_update
            .engine
            .append(
                AUTH_SYSTEM_STREAM,
                &update_id,
                DataValue::String(json_val),
                false,
            )
            .map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("Failed to update storage: {}", e),
                )
            })?;
        // Apply cache/session/connection side effects in the blocking closure
        // so cancellation cannot leave them out of sync with the durable write.
        {
            let mut cache = state_for_update.identity_cache.write().unwrap();
            if let Some(identity) = cache.get_mut(&update_id) {
                identity.capabilities = crate::security::capabilities_for_role(&new_role_for_task);
                identity.stream_rules = auth_rec.stream_rules.clone();
            }
        }
        {
            let mut sessions = state_for_update.sessions.lock().unwrap();
            sessions.retain(|_, s| s.user_id != update_id);
        }
        kill_active_connections_for_hash(&state_for_update, &old_hash);
        Ok(RoleUpdateOutcome::Updated {
            stream_rules: auth_rec.stream_rules,
        })
    })
    .await;
    match update_result {
        Ok(Ok(RoleUpdateOutcome::Unchanged)) => (
            StatusCode::OK,
            slide_headers,
            Json(serde_json::json!({
                "status": "success",
                "message": "Role unchanged"
            })),
        )
            .into_response(),
        Ok(Ok(RoleUpdateOutcome::Updated { stream_rules })) => (
            StatusCode::OK,
            slide_headers,
            Json(serde_json::json!({
                "status": "success",
                "key_id": trimmed_id,
                "new_role": new_role,
                "new_stream_rules": stream_rules
            })),
        )
            .into_response(),
        Ok(Err((status, message))) => (status, message).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn ingest_handler(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> impl IntoResponse {
    let (_user_id, role, rules, slide_headers) = match validate_session_and_slide(&state, &headers)
    {
        Ok(res) => res,
        Err(status) => return status.into_response(),
    };

    let access = AccessPolicy::from_role(&role, &rules);
    if access.stream_rules.is_empty() && (access.capabilities & crate::security::CAP_INSERT) == 0 {
        return wire_error_response(
            StatusCode::FORBIDDEN,
            WireError::new(
                "insufficient_capabilities",
                "Insufficient capabilities: write access required",
            ),
            slide_headers,
        );
    }

    // Server only supports JSONL format for ingest (not MessagePack)
    let items: Vec<(String, String, DataValue)> =
        match serde_json::from_slice::<Vec<RawIngestRecord>>(&body) {
            Ok(recs) => rcs_to_batch(recs),
            Err(e) => {
                return wire_error_response(
                    StatusCode::BAD_REQUEST,
                    WireError::new("invalid_request", format!("JSON error: {}", e)),
                    slide_headers,
                );
            }
        };

    if items.is_empty() {
        return wire_error_response(
            StatusCode::BAD_REQUEST,
            WireError::new("invalid_request", "Empty ingestion batch"),
            slide_headers,
        );
    }

    let mut streams = Vec::new();
    for (stream, _, _) in &items {
        if !streams.contains(stream) {
            streams.push(stream.clone());
        }
    }
    for stream in &streams {
        if let Err(e) =
            crate::executor::authorize_stream(stream, crate::security::CAP_INSERT, &access)
        {
            let wire = match e {
                LivenError::InsufficientCapabilities => WireError::new(
                    "insufficient_capabilities",
                    "Insufficient capabilities: write access required",
                ),
                other => WireError::from_liven(&other),
            };
            return wire_error_response(StatusCode::FORBIDDEN, wire, slide_headers);
        }
    }

    let (permits, waited) = match acquire_state_permits(&state, false).await {
        Ok(value) => value,
        Err(e) => {
            return wire_error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                WireError::from_liven(&e),
                slide_headers,
            );
        }
    };
    if waited {
        let access = match revalidate_rest_session_after_wait(&state, &headers).await {
            Ok(access) => access,
            Err(resp) => return *resp,
        };
        if access.stream_rules.is_empty()
            && (access.capabilities & crate::security::CAP_INSERT) == 0
        {
            return wire_error_response(
                StatusCode::FORBIDDEN,
                WireError::new(
                    "insufficient_capabilities",
                    "Insufficient capabilities: write access required",
                ),
                slide_headers,
            );
        }
        for stream in &streams {
            if let Err(e) =
                crate::executor::authorize_stream(stream, crate::security::CAP_INSERT, &access)
            {
                let wire = match e {
                    LivenError::InsufficientCapabilities => WireError::new(
                        "insufficient_capabilities",
                        "Insufficient capabilities: write access required",
                    ),
                    other => WireError::from_liven(&other),
                };
                return wire_error_response(StatusCode::FORBIDDEN, wire, slide_headers);
            }
        }
    }
    let engine = state.engine.clone();
    let result = spawn_gated_wait(permits, move || engine.append_batch(items)).await;
    match result {
        Ok(Ok(recs)) => (StatusCode::OK, slide_headers, Json(recs)).into_response(),
        Ok(Err(e)) => wire_error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            WireError::from_liven(&e),
            slide_headers,
        ),
        Err(e) => wire_error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            WireError::from_liven(&e),
            slide_headers,
        ),
    }
}

fn rcs_to_batch(recs: Vec<RawIngestRecord>) -> Vec<(String, String, DataValue)> {
    recs.into_iter()
        .map(|r| (r.stream, r.key, json_to_datavalue(r.value)))
        .collect()
}

#[derive(Deserialize)]
struct QueryRequest {
    query: String,
}

async fn query_handler(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    Json(payload): Json<QueryRequest>,
) -> impl IntoResponse {
    let (_user_id, role, rules, slide_headers) = match validate_session_and_slide(&state, &headers)
    {
        Ok(res) => res,
        Err(status) => return status.into_response(),
    };

    let access = AccessPolicy::from_role(&role, &rules);
    if let Err(e) = crate::executor::authorize_query_str(&payload.query, &access) {
        let wire = match e {
            LivenError::InsufficientCapabilities => WireError::new(
                "insufficient_capabilities",
                "Insufficient capabilities for this query",
            ),
            other => WireError::from_liven(&other),
        };
        return wire_error_response(StatusCode::FORBIDDEN, wire, slide_headers);
    }

    // Server only supports JSON format (accept header ignored)

    match parse_query(&payload.query) {
        Ok(query) => {
            let mut export_format = None;
            if let Query::Pipeline(ref stages) = query {
                for stage in stages {
                    if let PipelineStage::Export { format } = stage {
                        export_format = Some(*format);
                        break;
                    }
                }
            }
            let result = if crate::executor::query_is_cheap(&query) {
                Ok(crate::executor::execute_query_for_access(
                    &state.engine,
                    &query,
                    &access,
                ))
            } else {
                let read_only = !crate::executor::query_is_mutation(&query);
                let (permits, waited) = match acquire_state_permits(&state, read_only).await {
                    Ok(value) => value,
                    Err(e) => {
                        return wire_error_response(
                            StatusCode::INTERNAL_SERVER_ERROR,
                            WireError::from_liven(&e),
                            slide_headers,
                        );
                    }
                };
                let access_for_query = if waited {
                    let access = match revalidate_rest_session_after_wait(&state, &headers).await {
                        Ok(access) => access,
                        Err(resp) => return *resp,
                    };
                    if let Err(e) = crate::executor::authorize_query_str(&payload.query, &access) {
                        let wire = match e {
                            LivenError::InsufficientCapabilities => WireError::new(
                                "insufficient_capabilities",
                                "Insufficient capabilities for this query",
                            ),
                            other => WireError::from_liven(&other),
                        };
                        return wire_error_response(StatusCode::FORBIDDEN, wire, slide_headers);
                    }
                    access
                } else {
                    access.clone()
                };
                let engine = state.engine.clone();
                let cancel = Arc::new(AtomicBool::new(false));
                let cancel_guard = CancelGuard::new(cancel.clone());
                let result = {
                    let cancel_for_query = cancel.clone();
                    spawn_gated_wait(permits, move || {
                        if cancel_for_query.load(Ordering::Relaxed) {
                            return Ok(Vec::new());
                        }
                        execute_query_for_access_cancellable(
                            &engine,
                            &query,
                            &access_for_query,
                            &cancel_for_query,
                        )
                    })
                    .await
                };
                drop(cancel_guard);
                result
            };
            match result {
                Ok(Ok(results)) => {
                    if let Some(fmt) = export_format {
                        // Server only supports JSONL format for exports
                        if fmt != ExportFormat::Jsonl {
                            return (
                                StatusCode::BAD_REQUEST,
                                slide_headers.clone(),
                                format!(
                                    "Server only supports JSONL export format, but got: {:?}",
                                    fmt
                                ),
                            )
                                .into_response();
                        }

                        let mut out = String::new();
                        for r in results {
                            if let Ok(s) = serde_json::to_string(&r) {
                                out.push_str(&s);
                                out.push('\n');
                            }
                        }
                        let mut res_headers = slide_headers.clone();
                        res_headers.insert(
                            header::CONTENT_TYPE,
                            header::HeaderValue::from_static("text/plain"),
                        );
                        return (StatusCode::OK, res_headers, out).into_response();
                    }

                    (StatusCode::OK, slide_headers, Json(results)).into_response()
                }
                Ok(Err(e)) => wire_error_response(
                    StatusCode::BAD_REQUEST,
                    WireError::from_liven(&e),
                    slide_headers,
                ),
                Err(e) => wire_error_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    WireError::from_liven(&e),
                    slide_headers,
                ),
            }
        }
        Err(e) => wire_error_response(
            StatusCode::BAD_REQUEST,
            WireError::new("parse_error", format!("Parser error: {}", e)),
            slide_headers,
        ),
    }
}

async fn list_streams_handler(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let (_user_id, role, rules, slide_headers) = match validate_session_and_slide(&state, &headers)
    {
        Ok(res) => res,
        Err(status) => return status.into_response(),
    };

    let access = AccessPolicy::from_role(&role, &rules);
    let capabilities = crate::server::capabilities_for_role(&role);
    if capabilities & crate::security::CAP_READ == 0 {
        return wire_error_response(
            StatusCode::FORBIDDEN,
            WireError::new(
                "insufficient_capabilities",
                "Insufficient capabilities: read access required",
            ),
            slide_headers,
        );
    }

    let streams: Vec<String> = state
        .engine
        .list_streams()
        .into_iter()
        .filter(|stream| access.allows_stream(stream, crate::security::CAP_READ))
        .collect();
    (StatusCode::OK, slide_headers, Json(streams)).into_response()
}

/// Query parameters for the health endpoint.
#[derive(Deserialize)]
struct HealthParams {
    /// "live" for liveness (always fast, no engine checks).
    /// "ready" (or omitted) for readiness (engine health checks).
    #[serde(default = "default_health_type")]
    r#type: String,
}

fn default_health_type() -> String {
    "ready".to_string()
}

async fn health_handler(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
    AxumQuery(params): AxumQuery<HealthParams>,
) -> impl IntoResponse {
    let status_body = serde_json::json!({"status": "healthy"});

    match params.r#type.as_str() {
        "live" => {
            // Liveness: always fast, just confirm the HTTP server is responsive.
            (StatusCode::OK, Json(status_body)).into_response()
        }
        _ => {
            // Readiness: check engine health. Failure reasons and recovery
            // counters are administrative diagnostics; public probes only
            // need the health status.
            let (show_details, slide_headers) = match validate_session_and_slide(&state, &headers) {
                Ok((_, role, _, slide)) if role == "admin" => (true, slide),
                _ => (false, HeaderMap::new()),
            };

            // 1. Flusher thread must be alive.
            if !state.engine.is_flusher_alive() {
                let body = if show_details {
                    serde_json::json!({
                        "status": "unhealthy",
                        "reason": "flusher thread is not running"
                    })
                } else {
                    serde_json::json!({"status": "unhealthy"})
                };
                return (StatusCode::SERVICE_UNAVAILABLE, slide_headers, Json(body))
                    .into_response();
            }

            // 2. Queued commits must be making progress (flusher not stuck).
            if let Err(reason) = state.engine.commit_queue_health(Duration::from_secs(5)) {
                let body = if show_details {
                    serde_json::json!({"status": "unhealthy", "reason": reason})
                } else {
                    serde_json::json!({"status": "unhealthy"})
                };
                return (StatusCode::SERVICE_UNAVAILABLE, slide_headers, Json(body))
                    .into_response();
            }

            // 3. If recovery had issues, surface them in the response body.
            //    The DB is still healthy (it recovered), but administrators
            //    should know.
            if show_details
                && let Some(report) = state.engine.recovery_report()
                && report.had_issues
            {
                return (
                    StatusCode::OK,
                    slide_headers,
                    Json(serde_json::json!({
                        "status": "healthy",
                        "recovery": {
                            "truncated_segments": report.truncated_segments.len(),
                            "skipped_segments": report.skipped_segments.len(),
                            "repair_backups": report.repair_backups.len(),
                        }
                    })),
                )
                    .into_response();
            }

            (StatusCode::OK, slide_headers, Json(status_body)).into_response()
        }
    }
}

async fn heartbeat_handler(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    // Validate the session and slide the timeout
    match validate_session_and_slide(&state, &headers) {
        Ok((_user_id, _role, _rules, slide_headers)) => {
            (
                StatusCode::OK,
                slide_headers,
                Json(serde_json::json!({ "status": "heartbeat_received", "message": "Session kept alive" })),
            )
                .into_response()
        }
        Err(status) => status.into_response(),
    }
}

async fn static_handler(uri: axum::http::Uri) -> impl IntoResponse {
    let mut path = uri.path().trim_start_matches('/').to_string();

    if path.is_empty() {
        path = "index.html".to_string();
    }

    match Assets::get(&path) {
        Some(content) => {
            let mime = mime_guess::from_path(&path).first_or_octet_stream();
            Response::builder()
                .header(header::CONTENT_TYPE, mime.as_ref())
                .body(Body::from(content.data))
                .unwrap()
        }
        None => match Assets::get("index.html") {
            Some(content) => Response::builder()
                .header(header::CONTENT_TYPE, "text/html")
                .body(Body::from(content.data))
                .unwrap(),
            None => Response::builder()
                .status(StatusCode::NOT_FOUND)
                .body(Body::from("404 Not Found"))
                .unwrap(),
        },
    }
}

async fn system_config_handler(
    State(state): State<Arc<ServerState>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    // Public: the dashboard reads the security mode here before logging in.
    // Browser requests from other origins are refused by `http_guard`.
    // The configured bind host is administrative metadata and is only
    // returned to an authenticated admin session.
    let config = state.config.clone();
    let (show_admin, slide_headers) = match validate_session_and_slide(&state, &headers) {
        Ok((_, role, _, slide)) if role == "admin" => (true, slide),
        _ => (false, HeaderMap::new()),
    };

    let mut response = serde_json::json!({
        "version": config.version,
        "webui_port": config.server.webui_port,
        "db_port": config.server.db_port,
        "security": {
            "mode": config.security.mode
        }
    });
    if show_admin {
        response["host"] = serde_json::Value::String(config.server.host);
    }

    (StatusCode::OK, slide_headers, Json(response)).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn initial_admin_notice_requires_an_interactive_terminal() {
        let mut output = Vec::new();
        let key = "disposable-generated-key";
        let path = Path::new("./data/liven.key");
        assert!(!write_initial_admin_key_notice(&mut output, key, path, false).unwrap());
        assert!(output.is_empty());
        assert!(write_initial_admin_key_notice(&mut output, key, path, true).unwrap());
        assert_eq!(
            String::from_utf8(output).unwrap(),
            concat!(
                "Initial administrator key generated:\n",
                "  ┌──────────────────────────┐\n",
                "  │ disposable-generated-key │\n",
                "  └──────────────────────────┘\n\n",
                "Saved to: ./data/liven.key\n",
                "Keep this key private. It will not be displayed again.\n",
            )
        );
    }

    #[tokio::test]
    async fn dashboard_demand_is_shared_serial_and_scoped() {
        let dashboard = DashboardMetrics::new();
        let other = DashboardMetrics::new();
        let calls = Arc::new(AtomicU64::new(0));
        let counter = calls.clone();
        let (release, wait) = std::sync::mpsc::channel();
        let wait = Arc::new(Mutex::new(wait));
        let entered = Arc::new(tokio::sync::Notify::new());
        let started = entered.clone();
        let worker = std::thread::current().id();
        let collect = move || {
            assert_ne!(std::thread::current().id(), worker);
            let n = counter.fetch_add(1, Ordering::SeqCst) + 1;
            if n == 1 {
                started.notify_one();
                wait.lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap();
            }
            Some(n.to_string())
        };
        let exercise = async {
            let mut fast = dashboard.subscribe();
            entered.notified().await;
            let mut slow = dashboard.subscribe();
            // Hold a real blocking call past the next tick. No second job may start.
            tokio::time::sleep(Duration::from_millis(1100)).await;
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            release.send(()).unwrap();
            fast.wait_for(|s| s.as_deref() == Some("2")).await.unwrap();
            assert!(other.latest.borrow().is_none());
            assert_eq!(slow.borrow_and_update().as_deref(), Some("2"));
            let mut late = dashboard.subscribe();
            late.changed().await.unwrap();
            assert_eq!(late.borrow().as_deref(), Some("2"));
            drop((late, slow));
            fast.changed().await.unwrap();
            assert_eq!(fast.borrow().as_deref(), Some("3"));
            drop(fast);
            while dashboard.latest.borrow().is_some() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(calls.load(Ordering::SeqCst), 3);
            let mut resumed = dashboard.subscribe();
            resumed.wait_for(Option::is_some).await.unwrap();
            assert_eq!(resumed.borrow().as_deref(), Some("4"));
            resumed
        };
        let _connected = tokio::select! {
            _ = dashboard.run(collect) => unreachable!(),
            result = tokio::time::timeout(Duration::from_secs(10), exercise) => result.unwrap(),
        };
        // Dropping the server's select branch drops the collector, even with demand.
        assert_eq!(Arc::strong_count(&calls), 1);
    }

    #[cfg(unix)]
    #[test]
    fn dashboard_directory_error_preserves_sequence_and_count() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("db");
        let moved = dir.path().join("moved");
        let engine = StorageEngine::new(&path, 1 << 20).unwrap();
        engine
            .append("test", "k", DataValue::Int(1), false)
            .unwrap();
        std::fs::rename(&path, &moved).unwrap();
        let sample = dashboard_sample(&engine).unwrap();
        std::fs::rename(&moved, &path).unwrap();
        let value: serde_json::Value = serde_json::from_str(&sample).unwrap();
        for field in ["ram_usage", "disk_size", "segments", "total_streams"] {
            assert_eq!(value[field], 0);
        }
        assert_eq!(value["sequence_id"], engine.next_sequence_id());
        assert_eq!(value["key_count"], 1);
    }

    #[test]
    fn bootstrap_policy_permits_supplied_secrets_and_existing_admins() {
        let dir = tempfile::tempdir().unwrap();
        let open = || StorageEngine::new(dir.path(), 1 << 20).unwrap();
        let engine = open();
        assert!(bootstrap_admin(&engine, Some("  "), false).is_err());
        assert!(engine.list_keys(AUTH_SYSTEM_STREAM).is_empty());
        let supplied = "isolated-bootstrap-test";
        bootstrap_admin(&engine, Some(supplied), false).unwrap();
        let hash = crate::security::hex_encode(blake3::hash(supplied.as_bytes()).as_bytes());
        let before = engine
            .get(AUTH_SYSTEM_STREAM, "default-admin")
            .unwrap()
            .unwrap();
        drop(engine);
        let engine = open();
        bootstrap_admin(&engine, None, false).unwrap();
        assert_eq!(
            lookup_key_by_hash(&engine, &hash).unwrap().key_id,
            "default-admin"
        );
        assert_eq!(
            engine
                .get(AUTH_SYSTEM_STREAM, "default-admin")
                .unwrap()
                .unwrap()
                .sequence_id,
            before.sequence_id
        );
    }

    #[test]
    fn loopback_authority_validation_is_strict() {
        for valid in [
            "localhost",
            "localhost:80",
            "LOCALHOST:65535",
            "127.0.0.1",
            "127.0.0.1:43120",
            "127.0.0.2:1",
            "127.255.255.254",
            "[::1]",
            "[::1]:43120",
            "[0:0:0:0:0:0:0:1]:80",
        ] {
            let parsed =
                HttpAuthority::parse(valid).unwrap_or_else(|| panic!("{valid:?} should parse"));
            assert!(parsed.is_loopback(), "{valid:?} should be loopback");
        }
        for valid_non_loopback in [
            "example.com",
            "example.com:80",
            "127.evil.example",
            "127.evil.example:80",
            "127.0.0.1.evil.example",
            "evil.127.0.0.1",
            "10.0.0.1",
            "0.0.0.0:80",
            "[::]:80",
            "[2001:db8::1]:80",
            "[::ffff:127.0.0.1]",
        ] {
            let parsed = HttpAuthority::parse(valid_non_loopback)
                .unwrap_or_else(|| panic!("{valid_non_loopback:?} should parse"));
            assert!(
                !parsed.is_loopback(),
                "{valid_non_loopback:?} must not be loopback"
            );
        }
        for invalid in [
            "",
            "127.0.0.256",
            "127.0.0",
            "127.0.0.1:",
            "127.0.0.1:65536",
            "127.0.0.1:abc",
            "127.0.0.1:+80",
            "127.0.0.1:80:90",
            "localhost:",
            "localhost:abc",
            "[::1",
            "::1",
            "[::1]:",
            "[::1]:65536",
            "[127.0.0.1]",
            "[localhost]",
            "user@127.0.0.1",
            "127.0.0.1/path",
            "127.0.0.1?x=1",
            "127.0.0.1#frag",
            "127.0.0.1 ",
            " 127.0.0.1",
            "127.0.0.1:80 ",
            ":80",
            "[fe80::1%25en0]:80",
        ] {
            assert!(
                HttpAuthority::parse(invalid).is_none(),
                "{invalid:?} must be rejected"
            );
        }
    }

    #[test]
    fn origin_authority_validation_matches_host_rules() {
        let cases = [
            ("http://127.0.0.1:43120", "127.0.0.1:43120", true),
            ("https://LOCALHOST:43120", "localhost:43120", true),
            ("HTTP://[::1]:43120", "[::1]:43120", true),
            ("ftp://127.0.0.1:43120", "127.0.0.1:43120", false),
            ("ws://[::1]:43120", "[::1]:43120", false),
            ("http://[0:0:0:0:0:0:0:1]:43120", "[::1]:43120", false),
            ("http://127.0.0.1:43120/", "127.0.0.1:43120", false),
            ("http://127.0.0.1:43120/path", "127.0.0.1:43120", false),
            ("http://127.0.0.1:43120?x=1", "127.0.0.1:43120", false),
            ("http://127.0.0.1:43120#frag", "127.0.0.1:43120", false),
            ("http://user@127.0.0.1:43120", "127.0.0.1:43120", false),
            ("http://127.0.0.1:43121", "127.0.0.1:43120", false),
            ("http://127.0.0.1", "127.0.0.1:43120", false),
            ("http://127.0.0.1:043120", "127.0.0.1:43120", false),
            ("null", "127.0.0.1:43120", false),
            ("://127.0.0.1:43120", "127.0.0.1:43120", false),
            ("1http://127.0.0.1:43120", "127.0.0.1:43120", false),
            ("http://[::1:43120", "[::1]:43120", false),
            (
                "http://127.evil.example:43120",
                "127.evil.example:43120",
                true,
            ),
        ];
        for (origin, host, expected) in cases {
            let parsed_origin = origin_authority(origin);
            let parsed_host = HttpAuthority::parse(host).unwrap();
            let same = parsed_origin.is_some_and(|o| o.same_origin(&parsed_host));
            assert_eq!(same, expected, "{origin:?} vs {host:?}");
        }
    }

    /// A dashboard session must register its connection under the hash of the
    /// auth key it was created from. Hashing the session id instead (the
    /// original bug) made `lookup_key_by_hash` return None, so the revocation
    /// checker killed the socket ~500 ms after login.
    #[test]
    fn session_connections_resolve_to_a_real_auth_key_hash() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(StorageEngine::new(dir.path(), 16 * 1024 * 1024).unwrap());

        let key_hash = "a".repeat(64);
        let record = AuthKeyRecord {
            key_id: "default-admin".to_string(),
            role: "admin".to_string(),
            auth_key: key_hash.clone(),
            status: "active".to_string(),
            allowed_tags: Vec::new(),
            stream_rules: Vec::new(),
        };
        engine
            .append(
                AUTH_SYSTEM_STREAM,
                "default-admin",
                DataValue::String(serde_json::to_string(&record).unwrap()),
                false,
            )
            .unwrap();

        let state = ServerState {
            engine: engine.clone(),
            config: crate::config::AppConfig::from_embedded(
                dir.path().to_str().unwrap(),
                32,
                16,
                16,
                64,
                4096,
            ),
            dashboard: DashboardMetrics::new(),
            sessions: Mutex::new(HashMap::new()),
            active_connections: Mutex::new(Vec::new()),
            identity_cache: std::sync::RwLock::new(HashMap::new()),
            blocking_gate: Arc::new(tokio::sync::Semaphore::new(SERVER_BLOCKING_PERMITS)),
            query_gate: Arc::new(tokio::sync::Semaphore::new(SERVER_READ_BLOCKING_PERMITS)),
            login_limiter: LoginRateLimiter::new(),
        };
        state.sessions.lock().unwrap().insert(
            "session-id-1".to_string(),
            SessionInfo {
                user_id: "default-admin".to_string(),
                role: "admin".to_string(),
                auth_key_hash: key_hash.clone(),
                stream_rules: Vec::new(),
                last_seen: std::time::Instant::now(),
                created_at: std::time::Instant::now(),
            },
        );

        let resolved = session_auth_key_hash(&state, "session-id-1")
            .expect("session should resolve to an auth key hash");
        assert_eq!(resolved, key_hash);
        assert!(
            lookup_key_by_hash(&engine, &resolved).is_some(),
            "revocation checker must find the key behind a session"
        );

        // The old behaviour registered blake3(session_id); that hash is never
        // present in auth_keys, which is what triggered the kills.
        let old_behaviour = crate::security::hex_encode(blake3::hash(b"session-id-1").as_bytes());
        assert!(lookup_key_by_hash(&engine, &old_behaviour).is_none());
    }

    #[test]
    fn login_limiter_blocks_and_recovers_after_window() {
        let limiter = LoginRateLimiter::with_limits(5, Duration::from_secs(60), 8);
        let ip: IpAddr = "127.0.0.2".parse().unwrap();
        let t0 = Instant::now();

        for _ in 0..5 {
            assert!(limiter.check_and_record(ip, t0).is_ok());
        }
        let wait = limiter
            .check_and_record(ip, t0 + Duration::from_secs(1))
            .unwrap_err();
        assert!(wait <= Duration::from_secs(59));
        assert!(!wait.is_zero());

        // Successful authentication clears the failure record.
        limiter.clear(ip);
        assert!(
            limiter
                .check_and_record(ip, t0 + Duration::from_secs(2))
                .is_ok()
        );

        // Without a success, the window itself also recovers access.
        let ip2: IpAddr = "127.0.0.3".parse().unwrap();
        for _ in 0..5 {
            assert!(limiter.check_and_record(ip2, t0).is_ok());
        }
        assert!(
            limiter
                .check_and_record(ip2, t0 + Duration::from_secs(1))
                .is_err()
        );
        assert!(
            limiter
                .check_and_record(ip2, t0 + Duration::from_secs(60))
                .is_ok()
        );
    }

    #[test]
    fn login_limiter_tracks_clients_separately_and_stays_bounded() {
        let limiter = LoginRateLimiter::with_limits(2, Duration::from_secs(60), 4);
        let base = Instant::now();
        let blocked: IpAddr = "192.0.2.1".parse().unwrap();
        let other: IpAddr = "192.0.2.2".parse().unwrap();
        assert!(limiter.check_and_record(blocked, base).is_ok());
        assert!(limiter.check_and_record(blocked, base).is_ok());
        assert!(limiter.check_and_record(blocked, base).is_err());
        assert!(
            limiter.check_and_record(other, base).is_ok(),
            "one client's limit must not block another"
        );

        // Fill beyond capacity across many addresses; the oldest entry is
        // evicted so memory stays bounded without storing arbitrary history.
        for i in 0..20u8 {
            let ip = IpAddr::from([10, 0, 0, i + 1]);
            let now = base + Duration::from_secs(i as u64 + 1);
            assert!(limiter.check_and_record(ip, now).is_ok());
            assert!(limiter.tracked_count() <= 4);
        }
        assert_eq!(limiter.tracked_count(), 4);
        assert!(
            !limiter.contains(blocked),
            "oldest entries should be evicted"
        );
        assert!(limiter.contains(IpAddr::from([10, 0, 0, 20])));
    }

    /// Dropping a task's `JoinHandle` only detaches it. The guard must abort
    /// owned WebSocket tasks when the parent connection future is cancelled.
    #[tokio::test]
    async fn task_guard_aborts_owned_task_on_drop() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(StorageEngine::new(dir.path(), 1024 * 1024).unwrap());
        let rx = engine.subscribe();
        let task = tokio::spawn(async move {
            let mut rx = rx;
            while rx.recv().await.is_ok() {}
        });
        assert_eq!(engine.broadcast_subscriber_count(), 1);
        let guard = TaskGuard::new(task);
        drop(guard);
        tokio::time::timeout(Duration::from_secs(1), async {
            while engine.broadcast_subscriber_count() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("task was not aborted when its guard was dropped");
    }
}
