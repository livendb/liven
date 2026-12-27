use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast;

use crate::executor::execute_query;
use crate::parser::parse_query;
use crate::storage::{StorageEngine, StorageOptions};
use crate::types::Record;

/// Configuration for an embedded LIVEN instance.
/// All fields have sensible defaults for embedded use.
#[derive(Debug, Clone)]
pub struct LivenConfig {
    /// Deprecated alias for [`LivenConfig::max_streams_per_namespace`].
    /// Default: 1024 (the cap was previously 32).
    pub max_streams: usize,
    /// Soft cap on distinct streams per namespace. `0` (default) means
    /// "use `max_streams`". When non-zero it overrides `max_streams`.
    pub max_streams_per_namespace: usize,
    /// Maximum caller-key length in bytes. Default: 1024.
    pub max_key_bytes: usize,
    /// Maximum length of one namespace path component. Default: 256.
    pub max_namespace_component_bytes: usize,
    /// Optional per-namespace index RAM quota in megabytes. `None` (default)
    /// applies only the global `max_index_ram_mb` budget.
    pub max_namespace_index_ram_mb: Option<u64>,
    /// Maximum in-memory index size in megabytes. Default: 16.
    pub max_index_ram_mb: usize,
    /// Maximum segment file size in megabytes. Default: 16.
    pub max_segment_mb: usize,
    /// On-disk segment format for newly created files. Default: 2.
    /// `1` keeps writing headerless segments for one release.
    pub format_version: u8,
    /// How often to write an index snapshot, in seconds. `0` disables the
    /// periodic snapshot thread (rollover/compaction/retention still snapshot).
    /// Default: 600.
    pub snapshot_interval_secs: u64,
    /// Maximum number of cached file descriptors. Default: 64.
    pub max_open_fds: usize,
    /// Broadcast channel capacity for real-time subscriptions. Default: 4096.
    pub broadcast_capacity: usize,
    /// Trigger compaction after this many inactive segments. Default: 4.
    pub compaction_threshold_segments: usize,
    /// Trigger compaction when inactive data exceeds this many bytes. Default: 64 MB.
    pub compaction_threshold_bytes: u64,
    /// Maximum number of records to return from a full scan operation. Default: 100,000.
    pub max_scan_results: usize,
    /// Group-commit drain window in microseconds. The flusher waits this long
    /// for additional entries before flushing. Default: 5000 (5ms).
    /// Set lower (e.g. 300) for lower-latency single-caller workloads.
    pub commit_drain_window_us: u64,
    /// Maximum number of entries to accumulate in one group-commit batch. Default: 2048.
    pub commit_max_batch_size: usize,
    /// Index usage percentage at which the high-water metric flips. Default: 90.
    pub index_high_water_percent: u8,
    /// Dedicated scan-decryption thread count. `0` (default) uses a
    /// conservative auto value; scans never use Rayon's global pool.
    pub scan_threads: usize,
    /// Fallback retention max-age in seconds. `0` disables retention.
    pub retention_default_secs: u64,
    /// Per-stream retention overrides in seconds.
    pub retention_streams: HashMap<String, u64>,
    /// At-rest encryption mode. Default: `Off`. `On`/`Required` need the
    /// `crypto` feature and a master key.
    pub encryption_mode: crate::cipher::EncryptionMode,
    /// Explicit master-key file. `None` uses the embedded default location
    /// (which must not be inside the data directory).
    pub encryption_master_key_path: Option<std::path::PathBuf>,
    /// Allow the master key to live inside the data directory (discouraged).
    pub encryption_allow_key_in_data_dir: bool,
    /// Hide stream/key/namespace metadata inside the envelope as well, so keys
    /// such as user IDs are not readable on disk. Default: true (applies when
    /// encryption is on).
    pub encrypt_metadata: bool,
    /// Integrity manifest, content-hash verification and anchor settings.
    /// Default: enabled at corruption-detection level.
    pub integrity: crate::integrity::IntegrityOptions,
    /// Directory for named backups and the backup shred ledger. Set it so a
    /// shred is recorded where your backups live and restoring an older
    /// backup keeps the tenant shredded. Default: `None`.
    pub backup_root: Option<std::path::PathBuf>,
}

impl Default for LivenConfig {
    fn default() -> Self {
        // Auto-detect system RAM for embedded mode too
        let max_index_ram_mb = if let Some(system_ram) = crate::sysinfo::detect_system_ram_mb() {
            crate::sysinfo::calculate_auto_budget(system_ram) as usize
        } else {
            512 // 512MB fallback for embedded mode
        };

        Self {
            max_streams: 1024,
            max_streams_per_namespace: 0,
            max_key_bytes: crate::storage::key::DEFAULT_MAX_KEY_BYTES,
            max_namespace_component_bytes:
                crate::storage::key::DEFAULT_MAX_NAMESPACE_COMPONENT_BYTES,
            max_namespace_index_ram_mb: None,
            max_index_ram_mb,
            max_segment_mb: 16,
            format_version: 2,
            snapshot_interval_secs: 600,
            max_open_fds: 64,
            broadcast_capacity: 4096,
            compaction_threshold_segments: 4,
            compaction_threshold_bytes: 64 * 1024 * 1024,
            max_scan_results: 100_000,
            commit_drain_window_us: 5000,
            commit_max_batch_size: 2048,
            index_high_water_percent: 90,
            scan_threads: 0,
            retention_default_secs: 0,
            retention_streams: HashMap::new(),
            encryption_mode: crate::cipher::EncryptionMode::Off,
            encryption_master_key_path: None,
            encryption_allow_key_in_data_dir: false,
            encrypt_metadata: true,
            integrity: crate::integrity::IntegrityOptions::default(),
            backup_root: None,
        }
    }
}

/// An embedded LIVEN database instance.
///
/// # Example
/// ```rust
/// use liven::embed::Liven;
///
/// let dir = std::format!("./liven_test_{}", std::process::id());
/// let db = Liven::open(&dir)?;
/// db.query(r#"from("events").insert("e1", {type: "click"})"#)?;
/// let results = db.query(r#"from("events") | filter(type == "click")"#)?;
/// assert_eq!(results.len(), 1);
/// drop(db); // close first: shutdown writes an integrity anchor
/// let _ = std::fs::remove_dir_all(&dir);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub struct Liven {
    engine: Arc<StorageEngine>,
}

impl Liven {
    /// Opens or creates a LIVEN database at the given path
    /// using default configuration.
    pub fn open(path: impl AsRef<Path>) -> crate::error::Result<Self> {
        Self::open_with_config(path, LivenConfig::default())
    }

    /// Opens or creates a LIVEN database at the given path
    /// using the provided configuration.
    pub fn open_with_config(
        path: impl AsRef<Path>,
        config: LivenConfig,
    ) -> crate::error::Result<Self> {
        let segment_size = config.max_segment_mb as u64 * 1024 * 1024;
        let streams_per_namespace = if config.max_streams_per_namespace > 0 {
            config.max_streams_per_namespace
        } else {
            config.max_streams
        };
        // Supplying the limits up front lets recovery honour them, so a database
        // larger than the standalone defaults can be reopened (see
        // StorageEngine::new_with_limits).
        let data_dir = path.as_ref().to_path_buf();
        for issue in crate::security::inspect_permissions(&data_dir, &[]) {
            tracing::warn!("{}", issue.message);
        }
        let options = StorageOptions::new(&data_dir)
            .segment_size(segment_size)
            .recovery_mode(crate::storage::RecoveryMode::Default)
            .max_streams_per_namespace(streams_per_namespace)
            .max_key_bytes(config.max_key_bytes)
            .max_namespace_component_bytes(config.max_namespace_component_bytes)
            .namespace_index_ram_mb(config.max_namespace_index_ram_mb)
            .max_index_ram_bytes(config.max_index_ram_mb as u64 * 1024 * 1024)
            .max_fds(config.max_open_fds)
            .max_connections(10_000)
            .broadcast_capacity(config.broadcast_capacity)
            .commit_drain_window_us(config.commit_drain_window_us)
            .commit_max_batch_size(config.commit_max_batch_size)
            .format_version(config.format_version)
            .snapshot_interval_secs(config.snapshot_interval_secs)
            .scan_threads(config.scan_threads)
            .integrity(config.integrity.clone());
        #[cfg_attr(not(feature = "crypto"), allow(unused_mut))]
        let mut options = match &config.backup_root {
            Some(root) => options.backup_root(root.clone()),
            None => options,
        };

        if config.encryption_mode.encrypts_writes() {
            #[cfg(feature = "crypto")]
            {
                let key_cfg = crate::crypto::MasterKeyConfig {
                    path: config.encryption_master_key_path.clone(),
                    allow_master_key_in_data_dir: config.encryption_allow_key_in_data_dir,
                    require_explicit_source: false,
                };
                let cipher = crate::crypto::open(&data_dir, &key_cfg)
                    .map_err(|e| crate::error::LivenError::Encryption(e.to_string()))?;
                options = options
                    .encryption_mode(config.encryption_mode)
                    .encrypt_metadata(config.encrypt_metadata)
                    .cipher(Arc::new(cipher));
            }
            #[cfg(not(feature = "crypto"))]
            {
                return Err(crate::error::LivenError::Config(
                    "encryption requires a build with the 'crypto' feature".to_string(),
                ));
            }
        }

        let mut engine = options.open()?;
        engine.set_max_scan_results(config.max_scan_results);
        engine.set_index_high_water_percent(config.index_high_water_percent);
        engine.set_default_retention(config.retention_default_secs.saturating_mul(1000));
        for (stream, secs) in &config.retention_streams {
            engine.set_stream_retention(stream, Some(secs.saturating_mul(1000)));
        }
        engine.compaction_threshold_segments = config.compaction_threshold_segments;
        engine.compaction_threshold_bytes = config.compaction_threshold_bytes;
        let engine = Arc::new(engine);
        Ok(Self { engine })
    }

    /// Current integrity state (`disabled`, `bootstrapping`, `ready` or
    /// `degraded`).
    pub fn integrity_status(&self) -> crate::integrity::IntegrityStatus {
        self.engine.integrity_status()
    }

    /// Manifest head `(event_seq, hash)`, or `None` when integrity is disabled.
    pub fn integrity_head(&self) -> Option<(u64, [u8; 32])> {
        self.engine.integrity_head()
    }

    /// Executes a LIVEN query string and returns matching records.
    ///
    /// Supports all query types: insert, upsert, update, delete,
    /// pipeline queries, streams(), status(), and drop().
    pub fn query(&self, query_str: &str) -> crate::error::Result<Vec<Record>> {
        let query = parse_query(query_str)?;
        execute_query(&self.engine, &query)
    }

    /// Executes a typed `crate::types::Query` value directly, bypassing string parsing.
    ///
    /// Use this with the builders from the [`query`](crate::query) module
    /// to construct queries with full type safety.
    pub fn run(&self, query: crate::types::Query) -> crate::error::Result<Vec<Record>> {
        execute_query(&self.engine, &query)
    }

    // ── Convenience methods ────────────────────────────────────────────
    // These mirror the typed query constructors in `liven::query::Query`
    // but call `self.run()` internally so users write `db.insert(...)`
    // instead of `db.run(Query::insert(...))`.

    /// Insert a single record into a stream.
    pub fn insert(
        &self,
        stream_name: impl Into<String>,
        key: impl Into<String>,
        value: serde_json::Value,
    ) -> crate::error::Result<Vec<Record>> {
        self.run(crate::types::Query::Insert {
            stream_name: stream_name.into(),
            key: key.into(),
            value,
        })
    }

    /// Upsert a record (insert or replace if the key exists).
    pub fn upsert(
        &self,
        stream_name: impl Into<String>,
        key: impl Into<String>,
        value: serde_json::Value,
    ) -> crate::error::Result<Vec<Record>> {
        self.run(crate::types::Query::Upsert {
            stream_name: stream_name.into(),
            key: key.into(),
            value,
        })
    }

    /// Update specific fields on an existing record (merge).
    pub fn update(
        &self,
        stream_name: impl Into<String>,
        key: impl Into<String>,
        value: serde_json::Value,
    ) -> crate::error::Result<Vec<Record>> {
        self.run(crate::types::Query::Update {
            stream_name: stream_name.into(),
            key: key.into(),
            value,
        })
    }

    /// Delete a single record by key.
    pub fn delete(
        &self,
        stream_name: impl Into<String>,
        key: impl Into<String>,
    ) -> crate::error::Result<Vec<Record>> {
        self.run(crate::types::Query::DeleteKey {
            stream_name: stream_name.into(),
            key: key.into(),
        })
    }

    /// Get a single record by key.
    pub fn get(
        &self,
        stream_name: impl Into<String>,
        key: impl Into<String>,
    ) -> crate::error::Result<Vec<Record>> {
        self.run(crate::query::Pipeline::from(stream_name).get(key).build())
    }

    /// Clear all records from a stream without removing it.
    pub fn clear(&self, stream_name: impl Into<String>) -> crate::error::Result<Vec<Record>> {
        self.run(crate::types::Query::Empty {
            stream_name: stream_name.into(),
        })
    }

    /// Drop a stream and all its data.
    pub fn drop_stream(&self, stream_name: impl Into<String>) -> crate::error::Result<Vec<Record>> {
        self.run(crate::types::Query::Drop {
            stream_name: stream_name.into(),
        })
    }

    /// Insert multiple records into a stream in one batch.
    pub fn insert_many(
        &self,
        stream_name: impl Into<String>,
        batch: Vec<(String, serde_json::Value)>,
    ) -> crate::error::Result<Vec<Record>> {
        self.run(crate::types::Query::InsertBatch {
            stream_name: stream_name.into(),
            batch,
        })
    }

    /// Upsert multiple records into a stream in one batch.
    pub fn upsert_many(
        &self,
        stream_name: impl Into<String>,
        batch: Vec<(String, serde_json::Value)>,
    ) -> crate::error::Result<Vec<Record>> {
        self.run(crate::types::Query::UpsertBatch {
            stream_name: stream_name.into(),
            batch,
        })
    }

    /// List all streams.
    pub fn streams(&self) -> crate::error::Result<Vec<Record>> {
        self.run(crate::types::Query::ListStreams)
    }

    /// Get server status.
    pub fn status(&self) -> crate::error::Result<Vec<Record>> {
        self.run(crate::types::Query::Status)
    }

    /// Explain the execution plan of a query without running it.
    pub fn explain(&self, query: crate::types::Query) -> crate::error::Result<Vec<Record>> {
        self.run(crate::types::Query::Explain {
            inner_query: Box::new(query),
        })
    }

    // ── Pipeline convenience methods ───────────────────────────────────
    // Each builds a `Pipeline::from(stream)` with the given stage
    // and executes it via `self.run()`.

    /// Filter records in a stream by a condition.
    pub fn filter(
        &self,
        stream_name: impl Into<String>,
        filter: crate::query::Filter,
    ) -> crate::error::Result<Vec<Record>> {
        self.run(
            crate::query::Pipeline::from(stream_name)
                .filter(filter)
                .build(),
        )
    }

    /// Limit the number of results from a stream.
    pub fn limit(
        &self,
        stream_name: impl Into<String>,
        count: usize,
    ) -> crate::error::Result<Vec<Record>> {
        self.run(
            crate::query::Pipeline::from(stream_name)
                .limit(count)
                .build(),
        )
    }

    /// Count records in a stream (optionally after filtering).
    pub fn count(&self, stream_name: impl Into<String>) -> crate::error::Result<Vec<Record>> {
        self.run(crate::query::Pipeline::from(stream_name).count().build())
    }

    /// Sort records by a field.
    pub fn sort(
        &self,
        stream_name: impl Into<String>,
        field: impl Into<String>,
        descending: bool,
    ) -> crate::error::Result<Vec<Record>> {
        self.run(
            crate::query::Pipeline::from(stream_name)
                .sort(field, descending)
                .build(),
        )
    }

    /// Paginate through results.
    pub fn page(
        &self,
        stream_name: impl Into<String>,
        page_number: usize,
        page_size: usize,
    ) -> crate::error::Result<Vec<Record>> {
        self.run(
            crate::query::Pipeline::from(stream_name)
                .page(page_number, page_size)
                .build(),
        )
    }

    /// Project specific fields from a stream.
    pub fn map(
        &self,
        stream_name: impl Into<String>,
        fields: Vec<String>,
    ) -> crate::error::Result<Vec<Record>> {
        self.run(
            crate::query::Pipeline::from(stream_name)
                .map(fields)
                .build(),
        )
    }

    /// Time-windowed aggregation on a stream.
    pub fn window(
        &self,
        stream_name: impl Into<String>,
        duration_ms: u64,
        strategy: crate::types::AggregateStrategy,
    ) -> crate::error::Result<Vec<Record>> {
        self.run(
            crate::query::Pipeline::from(stream_name)
                .window(duration_ms, strategy)
                .build(),
        )
    }

    /// Group records by a field with aggregations.
    pub fn group(
        &self,
        stream_name: impl Into<String>,
        field: impl Into<String>,
        aggregations: Vec<String>,
    ) -> crate::error::Result<Vec<Record>> {
        self.run(
            crate::query::Pipeline::from(stream_name)
                .group(field, aggregations)
                .build(),
        )
    }

    /// Vector similarity search on a stream.
    pub fn vector_filter(
        &self,
        stream_name: impl Into<String>,
        field: impl Into<String>,
        query_vector: Vec<i8>,
        threshold: f64,
    ) -> crate::error::Result<Vec<Record>> {
        self.run(
            crate::query::Pipeline::from(stream_name)
                .vector_filter(field, query_vector, threshold)
                .build(),
        )
    }

    /// Top-k vector similarity search on a stream.
    ///
    /// Returns the `top_k` records most cosine-similar to `query_vector`, ordered
    /// best-first, each carrying a `_score` field in `-1.0..=1.0`.
    pub fn vector_search(
        &self,
        stream_name: impl Into<String>,
        field: impl Into<String>,
        query_vector: Vec<i8>,
        top_k: usize,
    ) -> crate::error::Result<Vec<Record>> {
        self.run(
            crate::query::Pipeline::from(stream_name)
                .vector_search(field, query_vector, top_k)
                .build(),
        )
    }

    /// Enrich records with a left join from another stream.
    pub fn enrich(
        &self,
        stream_name: impl Into<String>,
        source_stream: impl Into<String>,
        join_key: impl Into<String>,
    ) -> crate::error::Result<Vec<Record>> {
        self.run(
            crate::query::Pipeline::from(stream_name)
                .enrich(source_stream, join_key)
                .build(),
        )
    }

    /// Correlate events within a time window (windowed join).
    pub fn correlate(
        &self,
        stream_name: impl Into<String>,
        source_stream: impl Into<String>,
        join_key: impl Into<String>,
        within_ms: u64,
    ) -> crate::error::Result<Vec<Record>> {
        self.run(
            crate::query::Pipeline::from(stream_name)
                .correlate(source_stream, join_key, within_ms)
                .build(),
        )
    }

    /// Chain (multi-hop join) across streams.
    pub fn chain(
        &self,
        stream_name: impl Into<String>,
        target_stream: impl Into<String>,
        join_key: impl Into<String>,
    ) -> crate::error::Result<Vec<Record>> {
        self.run(
            crate::query::Pipeline::from(stream_name)
                .chain(target_stream, join_key)
                .build(),
        )
    }

    /// Sequence (ordered event pattern detection) within a time window.
    pub fn sequence(
        &self,
        stream_name: impl Into<String>,
        steps: Vec<crate::query::Filter>,
        within_ms: u64,
    ) -> crate::error::Result<Vec<Record>> {
        self.run(
            crate::query::Pipeline::from(stream_name)
                .sequence(steps, within_ms)
                .build(),
        )
    }

    /// Deduplicate records by a specific field.
    pub fn distinct(
        &self,
        stream_name: impl Into<String>,
        field: impl Into<String>,
    ) -> crate::error::Result<Vec<Record>> {
        self.run(
            crate::query::Pipeline::from(stream_name)
                .distinct(field)
                .build(),
        )
    }

    /// Cursor-based pagination.
    pub fn page_cursor(
        &self,
        stream_name: impl Into<String>,
        cursor: impl Into<String>,
        page_size: usize,
    ) -> crate::error::Result<Vec<Record>> {
        self.run(
            crate::query::Pipeline::from(stream_name)
                .page_cursor(cursor, page_size)
                .build(),
        )
    }

    /// Pipeline update: filter then update matching records.
    pub fn pipeline_update(
        &self,
        pipeline: crate::query::Pipeline,
        update_value: serde_json::Value,
    ) -> crate::error::Result<Vec<Record>> {
        self.run(pipeline.build_update(update_value))
    }

    /// Pipeline delete: filter then delete matching records.
    pub fn pipeline_delete(
        &self,
        pipeline: crate::query::Pipeline,
    ) -> crate::error::Result<Vec<Record>> {
        self.run(pipeline.build_delete())
    }

    /// Subscribes to real-time record updates across all streams.
    /// Returns a broadcast receiver that yields records as they
    /// are written. Requires a Tokio runtime to use with `.recv().await`.
    pub fn subscribe(&self) -> broadcast::Receiver<Record> {
        self.engine.subscribe()
    }

    /// One-shot blocking wait for a record on a fresh receiver. Each call
    /// discards any remaining queued records when it returns. Repeated calls
    /// are not a continuous subscription. For continuous delivery, keep a
    /// receiver from [`Self::subscribe`] and poll it for the whole session.
    pub fn subscribe_sync(&self, timeout: Duration) -> Result<Option<Record>, String> {
        let mut rx = self.engine.subscribe();
        match rx.try_recv() {
            Ok(record) => Ok(Some(record)),
            Err(broadcast::error::TryRecvError::Empty) => {
                std::thread::sleep(timeout);
                match rx.try_recv() {
                    Ok(record) => Ok(Some(record)),
                    Err(_) => Ok(None),
                }
            }
            Err(broadcast::error::TryRecvError::Closed) => {
                Err("Broadcast channel closed".to_string())
            }
            Err(broadcast::error::TryRecvError::Lagged(n)) => {
                Err(format!("Subscriber lagged by {} messages", n))
            }
        }
    }

    /// Returns a clone of the underlying engine Arc for advanced use.
    /// Use this only if the high-level API does not cover your use case.
    pub fn engine(&self) -> Arc<StorageEngine> {
        Arc::clone(&self.engine)
    }

    /// A namespace-scoped handle (insert/get/upsert/delete/scan/list_keys).
    /// Memories for an agent or user in `namespace` (stream `memories`). See
    /// [`crate::memory`].
    pub fn memory(&self, namespace: &[&str]) -> crate::memory::MemoryStore {
        self.memory_in(namespace, crate::memory::DEFAULT_MEMORY_STREAM)
    }

    /// Memories in a named stream of `namespace`.
    pub fn memory_in(&self, namespace: &[&str], stream: &str) -> crate::memory::MemoryStore {
        crate::memory::MemoryStore::new(
            Arc::clone(&self.engine),
            namespace.iter().map(|s| (*s).to_string()).collect(),
            stream,
        )
    }

    pub fn namespace(&self, namespace: &[&str]) -> LivenNamespace {
        LivenNamespace {
            engine: Arc::clone(&self.engine),
            namespace: namespace.iter().map(|s| (*s).to_string()).collect(),
        }
    }

    /// Returns current database metrics:
    /// `(ram_usage_bytes, disk_size_bytes, segment_count, stream_count)`
    pub fn metrics(&self) -> crate::error::Result<(u64, u64, u64, usize)> {
        self.engine.metrics()
    }

    /// Triggers a manual compaction cycle.
    /// Under normal operation this is not needed if auto compaction
    /// is configured.
    pub fn compact(&self) -> crate::error::Result<()> {
        self.engine.compact()
    }

    /// Write a consistent hot backup into `target` while writes continue.
    ///
    /// The backup takes a brief write barrier, then copies sealed segments, the
    /// current active-segment prefix, the wrapped key registry, the integrity
    /// manifest prefix, the newest snapshot at or below the cut and the shred
    /// journal. Every copied file is re-hashed and the manifest is signed before
    /// success is reported. See [`crate::backup`].
    pub fn backup_to(
        &self,
        target: impl AsRef<Path>,
        options: crate::backup::BackupOptions,
    ) -> crate::error::Result<crate::backup::BackupReport> {
        self.engine.backup_to(target, options)
    }

    /// Sets or clears a per-stream retention max-age (milliseconds).
    /// Crypto-shred `tenant` (the first namespace component): destroy its
    /// encryption keys so its data can never be read again, purge its frames
    /// from every segment, and record the shred in the backup shred ledger
    /// (when a backup root is configured) so restoring an older backup keeps
    /// it shredded. Irreversible. Needs encryption to be enabled.
    pub fn shred_tenant(&self, tenant: &str) -> crate::error::Result<()> {
        self.engine.shred_tenant(tenant)
    }

    /// Give `tenant` a new encryption key for new writes. Existing data stays
    /// readable with the older keys, which [`Liven::shred_tenant`] also
    /// destroys. Returns the new key index. Needs encryption to be enabled.
    pub fn rotate_tenant_key(&self, tenant: &str) -> crate::error::Result<u32> {
        self.engine.rotate_tenant_key(tenant)
    }

    /// Set (or with `None`, clear) the maximum age of records in `stream_name`
    /// for this process. The setting lives in memory: it is not written to the
    /// data directory, so set retention in [`LivenConfig::retention_streams`]
    /// (or `liven.toml`) for it to apply after a restart. It applies to every
    /// stream with this name, in every namespace. Expiry drops whole segments
    /// once every record in them is older than the limit.
    pub fn set_stream_retention(&self, stream_name: &str, max_age_ms: Option<u64>) {
        self.engine.set_stream_retention(stream_name, max_age_ms);
    }

    /// Runs one segment-level retention pass.
    pub fn enforce_retention(&self) -> crate::error::Result<crate::storage::RetentionReport> {
        self.engine.enforce_retention()
    }

    pub fn index_usage(&self) -> crate::storage::IndexUsage {
        self.engine.index_usage()
    }

    /// Starts a background compaction loop using the provided Tokio handle.
    /// Checks every `check_interval` and compacts when thresholds are exceeded.
    pub fn start_auto_compact(
        &self,
        handle: &tokio::runtime::Handle,
        check_interval: std::time::Duration,
    ) {
        let engine = self.engine.clone();
        handle.spawn(async move {
            let mut interval = tokio::time::interval(check_interval);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                if engine.should_compact() {
                    tracing::info!("Auto-compaction triggered");
                    // Compact runs on a blocking thread since it does file I/O
                    let eng = engine.clone();
                    tokio::task::spawn_blocking(move || {
                        if let Err(e) = eng.compact() {
                            tracing::warn!("Auto-compaction failed: {}", e);
                        }
                    })
                    .await
                    .ok();
                }
            }
        });
    }
}

/// A namespace-scoped view over an embedded [`Liven`] database.
///
/// Obtained from [`Liven::namespace`]. Values are `serde_json::Value` (as in the
/// rest of the embedded API); results are `Vec<Record>` for parity with
/// [`Liven`]'s convenience methods.
pub struct LivenNamespace {
    engine: Arc<StorageEngine>,
    namespace: Vec<String>,
}

impl LivenNamespace {
    /// The namespace path this handle operates on.
    pub fn namespace(&self) -> &[String] {
        &self.namespace
    }

    /// Exact index-RAM bytes currently charged to this namespace.
    pub fn index_ram_bytes(&self) -> u64 {
        self.engine
            .namespace_counter(&self.namespace)
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    pub fn insert(
        &self,
        stream_name: impl Into<String>,
        key: impl Into<String>,
        value: serde_json::Value,
    ) -> crate::error::Result<Vec<Record>> {
        let rec = self.engine.insert_ns(
            &self.namespace,
            &stream_name.into(),
            &key.into(),
            crate::executor::json_to_datavalue(value),
        )?;
        Ok(vec![rec])
    }

    pub fn upsert(
        &self,
        stream_name: impl Into<String>,
        key: impl Into<String>,
        value: serde_json::Value,
    ) -> crate::error::Result<Vec<Record>> {
        let rec = self.engine.replace_ns(
            &self.namespace,
            &stream_name.into(),
            &key.into(),
            crate::executor::json_to_datavalue(value),
        )?;
        Ok(vec![rec])
    }

    pub fn delete(
        &self,
        stream_name: impl Into<String>,
        key: impl Into<String>,
    ) -> crate::error::Result<Vec<Record>> {
        let rec = self.engine.append_ns(
            &self.namespace,
            &stream_name.into(),
            &key.into(),
            crate::types::DataValue::Null,
            true,
        )?;
        Ok(vec![rec])
    }

    pub fn get(
        &self,
        stream_name: impl Into<String>,
        key: impl Into<String>,
    ) -> crate::error::Result<Vec<Record>> {
        Ok(self
            .engine
            .get_ns(&self.namespace, &stream_name.into(), &key.into())?
            .into_iter()
            .collect())
    }

    /// Live records of one stream in this namespace.
    pub fn scan(
        &self,
        stream_name: impl Into<String>,
        max_records: usize,
    ) -> crate::error::Result<Vec<Record>> {
        self.engine
            .scan_live_stream_ns(&self.namespace, &stream_name.into(), max_records, None)
    }

    pub fn list_keys(&self, stream_name: impl Into<String>) -> Vec<String> {
        self.engine
            .list_keys_ns(&self.namespace, &stream_name.into())
    }
}
