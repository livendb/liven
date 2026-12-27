use config::{Config, ConfigError, Environment, File};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

/// Auto-detect system RAM and calculate appropriate budget
fn auto_detect_index_ram_budget() -> u64 {
    // Try to detect system RAM
    if let Some(system_ram) = crate::sysinfo::detect_system_ram_mb() {
        let budget = crate::sysinfo::calculate_auto_budget(system_ram);
        let capacity = crate::sysinfo::estimate_key_capacity(budget);

        tracing::info!(
            "Index RAM budget (charged estimate): {}MB (auto, 25% of {}MB) — ~{}M keys at ~{} B/key (compound key + 128)",
            budget,
            system_ram,
            capacity / 1_000_000,
            crate::sysinfo::ESTIMATE_BYTES_PER_KEY
        );
        return budget;
    }

    // Fallback if detection fails
    let fallback = 512; // 512MB fallback
    let capacity = crate::sysinfo::estimate_key_capacity(fallback);
    tracing::warn!(
        "System RAM detection failed, using fallback: {}MB — charged-budget estimate ~{}M keys at ~{} B/key",
        fallback,
        capacity / 1_000_000,
        crate::sysinfo::ESTIMATE_BYTES_PER_KEY
    );
    fallback
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ServerConfig {
    pub environment: String,
    pub host: String,
    pub db_port: u16,
    pub webui_port: u16,
    #[serde(default = "default_max_connections")]
    pub max_connections: usize,
    #[serde(default = "default_broadcast_capacity")]
    pub broadcast_capacity: usize,
    /// Largest frame the native protocol accepts, in MiB. A larger declared
    /// length closes the connection before anything is buffered. Default: 64.
    #[serde(default = "default_max_frame_mb")]
    pub max_frame_mb: usize,
    /// Seconds a new native connection has to authenticate (send `Connect` in
    /// auth_key mode, finish the TLS handshake with mTLS). Default: 10.
    #[serde(default = "default_auth_timeout_secs")]
    pub auth_timeout_secs: u64,
    /// Close an authenticated native connection after this many seconds
    /// without a request. `0` (default) never closes idle connections.
    #[serde(default)]
    pub idle_timeout_secs: u64,
    /// Connections allowed to be waiting for authentication at once; further
    /// ones are closed immediately. Default: 256.
    #[serde(default = "default_max_pending_connections")]
    pub max_pending_connections: usize,
    /// Allow a production server without TLS on the native port (the auth key
    /// then travels in plain text). Only for deployments that terminate TLS in
    /// front of LIVEN. Default: false.
    #[serde(default)]
    pub allow_insecure_transport: bool,
    /// Allow the Web UI on a non-loopback host over plain HTTP when a trusted
    /// reverse proxy terminates TLS in front of LIVEN. Session cookies are
    /// marked `Secure` while enabled. This is separate from
    /// `allow_insecure_transport` (native port). Default: false.
    #[serde(default)]
    pub allow_insecure_webui: bool,
    /// Browser origins allowed to call the HTTP API cross-origin. Empty
    /// (default): same-origin only, which is what the bundled dashboard needs.
    #[serde(default)]
    pub cors_allowed_origins: Vec<String>,
}

fn default_max_frame_mb() -> usize {
    64
}

fn default_auth_timeout_secs() -> u64 {
    10
}

fn default_max_pending_connections() -> usize {
    256
}

fn default_version() -> String {
    env!("CARGO_PKG_VERSION").to_string()
}

fn default_max_connections() -> usize {
    10000
}

fn default_broadcast_capacity() -> usize {
    4096
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct StorageConfig {
    pub data_directory: String,
    pub max_segment_size_mb: usize,
    #[serde(default = "default_sync_mode")]
    pub sync_mode: String,
    /// On-disk segment format for files this process creates.
    /// `2` (default) writes a versioned header; `1` is a one-release escape
    /// hatch that keeps writing headerless segments. Both are always readable.
    #[serde(default = "default_format_version")]
    pub format_version: u8,
    /// How often to write an index snapshot, in seconds. `0` disables the
    /// periodic snapshot thread (snapshots are still written after rollover,
    /// compaction and retention). Default: 600.
    #[serde(default = "default_snapshot_interval_secs")]
    pub snapshot_interval_secs: u64,
}

fn default_snapshot_interval_secs() -> u64 {
    600
}

fn default_format_version() -> u8 {
    2
}

fn default_sync_mode() -> String {
    "always".to_string()
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct LimitsConfig {
    /// Deprecated alias for `max_streams_per_namespace`. Kept for one release:
    /// when `max_streams_per_namespace` is `0`, this value is used.
    pub max_concurrent_streams: usize,
    /// Soft cap on distinct streams per namespace. `0` means "use
    /// `max_concurrent_streams`". The global index RAM budget is the hard bound.
    #[serde(default)]
    pub max_streams_per_namespace: usize,
    /// Maximum caller-key length in bytes.
    #[serde(default = "default_max_key_bytes")]
    pub max_key_bytes: usize,
    /// Maximum length of one namespace path component in bytes.
    #[serde(default = "default_max_namespace_component_bytes")]
    pub max_namespace_component_bytes: usize,
    /// Optional per-namespace index RAM quota in megabytes. `None` = no
    /// per-tenant limit (only the global index budget applies).
    #[serde(default)]
    pub max_namespace_index_ram_mb: Option<u64>,
    pub max_open_file_descriptors: usize,
    pub max_index_ram_mb: usize,
    pub max_segment_size_mb: usize,
    #[serde(default = "default_max_scan_results")]
    pub max_scan_results: usize,
    /// Usage percentage at which the index high-water metric flips.
    #[serde(default = "default_index_high_water_percent")]
    pub index_high_water_percent: u8,
    /// Dedicated scan-decryption thread count. `0` (default) uses a
    /// conservative auto value. Never uses Rayon's global pool.
    #[serde(default)]
    pub scan_threads: usize,
}

fn default_limits() -> LimitsConfig {
    LimitsConfig {
        max_concurrent_streams: 1024,
        max_streams_per_namespace: 0,
        max_key_bytes: default_max_key_bytes(),
        max_namespace_component_bytes: default_max_namespace_component_bytes(),
        max_namespace_index_ram_mb: None,
        max_open_file_descriptors: 64,
        max_index_ram_mb: 16,
        max_segment_size_mb: 16,
        max_scan_results: 100_000,
        index_high_water_percent: 90,
        scan_threads: 0,
    }
}

fn default_max_key_bytes() -> usize {
    crate::storage::key::DEFAULT_MAX_KEY_BYTES
}

fn default_max_namespace_component_bytes() -> usize {
    crate::storage::key::DEFAULT_MAX_NAMESPACE_COMPONENT_BYTES
}

impl LimitsConfig {
    /// Resolve the effective per-namespace stream cap, honouring the deprecated
    /// `max_concurrent_streams` alias when the new field is unset (`0`).
    pub fn effective_max_streams_per_namespace(&self) -> usize {
        if self.max_streams_per_namespace > 0 {
            self.max_streams_per_namespace
        } else {
            self.max_concurrent_streams
        }
    }
}

fn default_max_scan_results() -> usize {
    100_000
}

fn default_index_high_water_percent() -> u8 {
    90
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(default)]
pub struct AuthKeyConfig {
    /// Compatibility setting: authentication storage is always the reserved stream.
    pub system_stream: String,
    /// Controls only automatic bootstrap secrets, not explicit administrative actions.
    #[serde(deserialize_with = "deserialize_auth_generation")]
    pub allow_local_auto_generation: bool,
}

// config-rs coerces nonzero numbers to true. Only admit booleans and their
// literal string forms (environment overrides arrive as strings).
fn deserialize_auth_generation<'de, D: serde::Deserializer<'de>>(d: D) -> Result<bool, D::Error> {
    let invalid = || {
        serde::de::Error::custom(
            "security.auth_key.allow_local_auto_generation must be true or false",
        )
    };
    match serde_json::Value::deserialize(d)? {
        serde_json::Value::Bool(value) => Ok(value),
        serde_json::Value::String(value) => value.parse().map_err(|_| invalid()),
        _ => Err(invalid()),
    }
}

impl Default for AuthKeyConfig {
    fn default() -> Self {
        Self {
            system_stream: crate::security::AUTH_SYSTEM_STREAM.to_owned(),
            allow_local_auto_generation: true,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ZtnaConfig {
    #[serde(default = "default_ztna_enabled")]
    pub enabled: bool,
    pub cert_path: Option<String>,
    pub key_path: Option<String>,
    pub client_ca_path: Option<String>,
}

fn default_ztna_enabled() -> bool {
    false
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct SecurityConfig {
    pub mode: String,
    pub auth_key: Option<AuthKeyConfig>,
    /// Auth-key material (not the at-rest encryption master key).
    pub master_key: Option<String>,
    #[serde(default)]
    pub encryption: EncryptionConfig,
    pub ztna: Option<ZtnaConfig>,
}

impl SecurityConfig {
    fn validate_auth_stream(&self) -> Result<(), String> {
        if self
            .auth_key
            .as_ref()
            .is_some_and(|auth| auth.system_stream != crate::security::AUTH_SYSTEM_STREAM)
        {
            return Err(format!(
                "security.auth_key.system_stream is fixed: omit it or set it to '{}'; custom authentication streams are not supported",
                crate::security::AUTH_SYSTEM_STREAM
            ));
        }
        Ok(())
    }

    pub(crate) fn allow_auth_generation(&self) -> bool {
        self.auth_key
            .as_ref()
            .is_none_or(|auth| auth.allow_local_auto_generation)
    }
}

/// At-rest encryption settings (Phase 1). `off` keeps plaintext writes;
/// `on` encrypts new writes and reads both; `required` refuses to start without
/// a key and reports any remaining plaintext frames.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct EncryptionConfig {
    /// Key-provider backend: `local` (default) or `vault`.
    #[serde(default = "default_encryption_provider")]
    pub provider: String,
    #[serde(default)]
    pub vault: Option<VaultEncryptionConfig>,
    /// `auto` (default), `off`, `on` or `required`. `auto` encrypts a brand-new
    /// data folder (and keeps encrypting one that already has a key registry);
    /// an existing plaintext folder stays plaintext. See
    /// [`AppConfig::effective_encryption_mode`].
    #[serde(default = "default_encryption_mode")]
    pub mode: String,
    /// Master-key file. If unset while encryption is on, `liven.toml` loading
    /// uses `master.key` next to the config file (created on first start for a
    /// brand-new data folder). `LIVEN_MASTER_KEY` takes precedence.
    pub master_key_path: Option<String>,
    /// Allow the master key to live inside the data directory (discouraged).
    #[serde(default)]
    pub allow_key_in_data_dir: bool,
    /// Hide the stream/key/namespace metadata inside the envelope as well, so
    /// keys such as user IDs are not readable on disk. Recovery then needs the
    /// key to index these frames. Default: true.
    #[serde(default = "default_encrypt_metadata")]
    pub encrypt_metadata: bool,
}

fn default_encrypt_metadata() -> bool {
    true
}

fn default_encryption_mode() -> String {
    "auto".to_string()
}

fn default_encryption_provider() -> String {
    "local".to_string()
}

fn default_vault_mount() -> String {
    "transit".to_string()
}

/// HashiCorp Vault Transit settings (`security.encryption.provider = "vault"`).
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct VaultEncryptionConfig {
    /// Loopback `http://` or `unix://` (Vault Agent). Non-loopback http and
    /// https are refused by this build.
    pub address: String,
    pub token: Option<String>,
    /// Vault Agent token sink; re-read on 401/403.
    pub token_file: Option<String>,
    pub namespace: Option<String>,
    #[serde(default = "default_vault_mount")]
    pub mount: String,
    pub key_name: String,
    /// Local key used to MAC the key-registry manifest.
    pub manifest_mac_key_path: Option<String>,
    #[serde(default)]
    pub allow_manifest_mac_key_in_data_dir: bool,
}

impl Default for EncryptionConfig {
    fn default() -> Self {
        Self {
            provider: default_encryption_provider(),
            vault: None,
            mode: default_encryption_mode(),
            master_key_path: None,
            allow_key_in_data_dir: false,
            encrypt_metadata: true,
        }
    }
}

/// Default security configuration for embedded mode.
/// This is used by AppConfig::from_embedded() where authentication
/// is not applicable (e.g., embedded library usage).
/// Production server mode should use AppConfig::load() which defaults
/// to auth_key mode.
fn embedded_security_default() -> SecurityConfig {
    SecurityConfig {
        mode: "none".to_string(),
        auth_key: None,
        master_key: None,
        encryption: EncryptionConfig::default(),
        ztna: None,
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct IntegrityConfig {
    /// Enable the append-only integrity manifest. Default: true.
    #[serde(default = "default_integrity_enabled")]
    pub enabled: bool,
    /// `corruption` (hash chain + external anchors) or `tamper` (signed anchors).
    #[serde(default = "default_integrity_level")]
    pub level: String,
    /// Write a signed anchor every N manifest events. Default: 1024.
    #[serde(default = "default_integrity_anchor_interval")]
    pub anchor_interval: u64,
    /// Latest anchor stored outside the data directory. Mandatory in server mode.
    pub external_anchor_path: Option<String>,
    /// Refuse to start without an external anchor (server mode).
    #[serde(default)]
    pub require_external_anchor: bool,
    /// Ed25519 signing key for tamper evidence. Must be outside the data directory.
    pub signing_key_path: Option<String>,
    /// Environment variable containing the signing key (raw/hex/base64).
    pub signing_key_env: Option<String>,
    /// Vault Transit `ed25519` key used to sign anchors. Uses
    /// `security.encryption.vault` for the address/token/mount/namespace.
    pub vault_signing_key: Option<String>,
    /// Bootstrap existing directories in the background. Default: true.
    #[serde(default = "default_integrity_bootstrap")]
    pub bootstrap: bool,
    /// `cheap` (chain, anchors, segment existence/length), `full` (also verify
    /// every sealed content hash synchronously), or `off`.
    #[serde(default = "default_integrity_verify_on_open")]
    pub verify_on_open: String,
    /// Run a background content-hash scrub. Default: true.
    #[serde(default = "default_integrity_scrub")]
    pub scrub: bool,
    /// Warn and continue when the data directory is read-only. Default: true.
    #[serde(default = "default_integrity_warn_read_only")]
    pub warn_only_read_only: bool,
}

fn default_integrity_enabled() -> bool {
    true
}

fn default_integrity_level() -> String {
    "corruption".to_string()
}

fn default_integrity_anchor_interval() -> u64 {
    1024
}

fn default_integrity_bootstrap() -> bool {
    true
}

fn default_integrity_verify_on_open() -> String {
    "cheap".to_string()
}

fn default_integrity_scrub() -> bool {
    true
}

fn default_integrity_warn_read_only() -> bool {
    true
}

impl Default for IntegrityConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            level: default_integrity_level(),
            anchor_interval: default_integrity_anchor_interval(),
            external_anchor_path: None,
            require_external_anchor: false,
            signing_key_path: None,
            signing_key_env: None,
            vault_signing_key: None,
            bootstrap: true,
            verify_on_open: "cheap".to_string(),
            scrub: true,
            warn_only_read_only: true,
        }
    }
}

impl IntegrityConfig {
    pub fn to_options(&self) -> Result<crate::integrity::IntegrityOptions, String> {
        let level = crate::integrity::IntegrityLevel::parse(&self.level).ok_or_else(|| {
            format!(
                "integrity.level = '{}': use corruption or tamper",
                self.level
            )
        })?;
        if level == crate::integrity::IntegrityLevel::TamperEvidence
            && self.signing_key_path.is_none()
            && self.signing_key_env.is_none()
            && self.vault_signing_key.is_none()
        {
            return Err(
                "integrity.level = tamper requires a signing key path, env or vault_signing_key"
                    .to_string(),
            );
        }
        if self.anchor_interval == 0 {
            return Err("integrity.anchor_interval must be greater than zero".to_string());
        }
        let verify_on_open = crate::integrity::VerifyOnOpen::parse(&self.verify_on_open)
            .ok_or_else(|| {
                format!(
                    "integrity.verify_on_open = '{}': use cheap, full or off",
                    self.verify_on_open
                )
            })?;
        if self.require_external_anchor && self.external_anchor_path.is_none() {
            return Err(
                "integrity.require_external_anchor requires integrity.external_anchor_path"
                    .to_string(),
            );
        }
        Ok(crate::integrity::IntegrityOptions {
            enabled: self.enabled,
            level,
            anchor_interval: self.anchor_interval,
            external_anchor_path: self.external_anchor_path.as_ref().map(PathBuf::from),
            require_external_anchor: self.require_external_anchor,
            signing_key_path: self.signing_key_path.as_ref().map(PathBuf::from),
            signing_key_env: self.signing_key_env.clone(),
            vault_signing: None,
            bootstrap: self.bootstrap,
            verify_on_open,
            scrub: self.scrub,
            warn_only_read_only: self.warn_only_read_only,
        })
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct RetentionConfig {
    #[serde(default)]
    pub default_max_age_secs: u64,
    #[serde(default = "default_retention_check_secs")]
    pub check_interval_secs: u64,
    /// Per-stream overrides, in seconds.
    #[serde(default)]
    pub streams: HashMap<String, u64>,
}

fn default_retention_check_secs() -> u64 {
    60
}

impl Default for RetentionConfig {
    fn default() -> Self {
        Self {
            default_max_age_secs: 0,
            check_interval_secs: 60,
            streams: HashMap::new(),
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct AppConfig {
    #[serde(default = "default_version")]
    pub version: String,
    pub server: ServerConfig,
    pub storage: StorageConfig,
    #[serde(default = "default_limits")]
    pub limits: LimitsConfig,
    #[serde(default = "embedded_security_default")]
    pub security: SecurityConfig,
    #[serde(default)]
    pub retention: RetentionConfig,
    #[serde(default)]
    pub integrity: IntegrityConfig,
    #[serde(default)]
    pub backup: BackupConfig,
}

/// `[backup]`: online backups via the admin-only `backup("<name>")` query.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BackupConfig {
    /// Directory that online backups are written under, each into
    /// `<root>/<name>`. Empty (the default) disables online backups. Must not
    /// overlap the data directory.
    #[serde(default)]
    pub root: String,
}

/// Result of loading an [`AppConfig`].
pub struct LoadedConfig {
    pub config: AppConfig,
    /// Set only when this load generated a new `<data_directory>/liven.key`.
    pub generated_auth_key_path: Option<PathBuf>,
}

impl AppConfig {
    /// Build the runtime integrity options, including Vault Transit signing
    /// settings inherited from the encryption Vault block.
    pub fn integrity_options(&self) -> Result<crate::integrity::IntegrityOptions, String> {
        let mut options = self.integrity.to_options()?;
        if let Some(key) = &self.integrity.vault_signing_key {
            let vault = self.security.encryption.vault.as_ref().ok_or_else(|| {
                "integrity.vault_signing_key requires security.encryption.vault".to_string()
            })?;
            options.vault_signing = Some(crate::integrity::VaultSigningConfig {
                address: vault.address.clone(),
                token: vault.token.clone(),
                token_file: vault.token_file.as_ref().map(PathBuf::from),
                namespace: vault.namespace.clone(),
                mount: vault.mount.clone(),
                key_name: key.clone(),
            });
        }
        Ok(options)
    }

    /// Loads config from the default liven.toml file path.
    /// Used by the server binary — reads liven.toml, liven.conf,
    /// and environment variables.
    pub fn load() -> Result<Self, ConfigError> {
        Self::load_from(None)
    }

    /// Loads configuration and reports whether this load created a new
    /// `<data_directory>/liven.key` authentication bootstrap file.
    /// Only that generated file may be shown once during first-time startup;
    /// existing, environment-provided and config-provided credentials are
    /// never reported as generated.
    pub fn load_with_metadata() -> Result<LoadedConfig, ConfigError> {
        Self::load_with_metadata_from(None)
    }

    /// Like [`AppConfig::load_with_metadata`], with an optional explicit config
    /// file path.
    pub fn load_with_metadata_from(
        path: Option<&std::path::Path>,
    ) -> Result<LoadedConfig, ConfigError> {
        let (config, generated_auth_key_path) = Self::load_inner(path)?;
        Ok(LoadedConfig {
            config,
            generated_auth_key_path,
        })
    }

    /// Loads configuration from an explicit file (highest file priority),
    /// falling back to `./liven.toml` and `./liven.conf`, then environment
    /// variables. `LIVEN_CONFIG` supplies the explicit path when `path` is
    /// `None`. Used by `liven start --config <path>`.
    pub fn load_from(path: Option<&std::path::Path>) -> Result<Self, ConfigError> {
        Self::load_inner(path).map(|(config, _)| config)
    }

    fn load_inner(path: Option<&std::path::Path>) -> Result<(Self, Option<PathBuf>), ConfigError> {
        let env_path = std::env::var("LIVEN_CONFIG")
            .ok()
            .filter(|p| !p.trim().is_empty())
            .map(std::path::PathBuf::from);
        let explicit_path = path.map(|p| p.to_path_buf()).or(env_path);
        let path = explicit_path.as_deref();

        let mut builder = Config::builder()
            // Layer 1: Hardcoded internal defaults
            .set_default("server.environment", "development")?
            .set_default("server.host", "127.0.0.1")?
            .set_default("server.db_port", 43121)?
            .set_default("server.webui_port", 43120)?
            .set_default("server.max_connections", 10000)?
            .set_default("server.broadcast_capacity", 4096)?
            .set_default("server.max_frame_mb", 64)?
            .set_default("server.auth_timeout_secs", 10)?
            .set_default("server.idle_timeout_secs", 0)?
            .set_default("server.max_pending_connections", 256)?
            .set_default("server.allow_insecure_transport", false)?
            .set_default("server.allow_insecure_webui", false)?
            .set_default("server.cors_allowed_origins", Vec::<String>::new())?
            .set_default("storage.data_directory", "./data")?
            .set_default("storage.max_segment_size_mb", 10)?
            .set_default("storage.sync_mode", "always")?
            .set_default("storage.format_version", 2)?
            .set_default("limits.max_concurrent_streams", 1024)?
            .set_default("limits.max_streams_per_namespace", 0)?
            .set_default("limits.max_key_bytes", 1024)?
            .set_default("limits.max_namespace_component_bytes", 256)?
            .set_default("limits.max_open_file_descriptors", 64)?
            .set_default("limits.max_index_ram_mb", 16)?
            .set_default("limits.max_segment_size_mb", 16)?
            .set_default("limits.max_scan_results", 100_000)?
            .set_default("limits.index_high_water_percent", 90)?
            .set_default("security.mode", "auth_key")? // SECURE BY DEFAULT!
            .set_default("security.ztna.enabled", false)?
            .set_default("security.ztna.cert_path", "./certs/server.crt")?
            .set_default("security.ztna.key_path", "./certs/server.key")?
            .set_default("security.ztna.client_ca_path", "./certs/ca.crt")?
            .set_default("retention.default_max_age_secs", 0)?
            .set_default("retention.check_interval_secs", 60)?
            .set_default("retention.streams", HashMap::<String, u64>::new())?
            .set_default("integrity.enabled", true)?
            .set_default("integrity.level", "corruption")?
            .set_default("integrity.anchor_interval", 1024)?
            .set_default("integrity.bootstrap", true)?
            .set_default("integrity.verify_on_open", "cheap")?
            .set_default("integrity.scrub", true)?
            .set_default("integrity.warn_only_read_only", true)?
            // Layer 2: Read and parse local configurations
            .add_source(
                File::from(std::path::Path::new("liven.toml"))
                    .required(false)
                    .format(config::FileFormat::Toml),
            )
            .add_source(
                File::from(std::path::Path::new("liven.conf"))
                    .required(false)
                    .format(config::FileFormat::Toml),
            );

        if let Some(explicit) = path {
            if !explicit.exists() {
                return Err(ConfigError::Message(format!(
                    "configuration file does not exist: {}",
                    explicit.display()
                )));
            }
            builder = builder.add_source(
                File::from(explicit)
                    .required(true)
                    .format(config::FileFormat::Toml),
            );
        }

        // Layer 3: Environment variable overrides
        builder = builder
            .add_source(Environment::with_prefix("LIVEN").separator("__"))
            .add_source(Environment::with_prefix("LIVENDB").separator("__"));

        let mut config: Self = builder.build()?.try_deserialize()?;
        // Key resolution below may create liven.key, even for offline CLI commands.
        config
            .security
            .validate_auth_stream()
            .map_err(ConfigError::Message)?;
        config.version = env!("CARGO_PKG_VERSION").to_string();

        // P12: Auto-switch security mode based on environment
        // If user explicitly set security.mode, respect it
        let was_explicitly_set = std::env::var("LIVEN_SECURITY__MODE").is_ok()
            || std::env::var("LIVENDB_SECURITY__MODE").is_ok()
            || path.is_some_and(|p| file_mentions(p, "security") && file_mentions(p, "mode"))
            || file_mentions(std::path::Path::new("liven.toml"), "security")
                && file_mentions(std::path::Path::new("liven.toml"), "mode")
            || file_mentions(std::path::Path::new("liven.conf"), "security")
                && file_mentions(std::path::Path::new("liven.conf"), "mode");

        if !was_explicitly_set {
            // Auto-switch based on environment
            let mode = auto_security_mode(&config.server.environment);
            config.security.mode = mode.to_string();
            if mode == "none" {
                tracing::info!(
                    "🔓 Security auto-configured for {} environment: authentication disabled",
                    config.server.environment
                );
            } else if config.server.environment == "production" {
                tracing::info!(
                    "🔒 Security auto-configured for production environment: auth_key mode enabled"
                );
            } else {
                tracing::warn!(
                    "Unknown environment '{}', defaulting to secure auth_key mode",
                    config.server.environment
                );
            }
        } else {
            tracing::info!(
                "Security mode explicitly configured: {}",
                config.security.mode
            );
        }

        // Auto-detect index RAM budget if not explicitly configured
        // Check if max_index_ram_mb was explicitly set by user
        let was_explicitly_set = std::env::var("LIVEN_LIMITS__MAX_INDEX_RAM_MB").is_ok()
            || std::env::var("LIVENDB_LIMITS__MAX_INDEX_RAM_MB").is_ok()
            || path.is_some_and(|p| file_mentions(p, "max_index_ram_mb"))
            || file_mentions(std::path::Path::new("liven.toml"), "max_index_ram_mb")
            || file_mentions(std::path::Path::new("liven.conf"), "max_index_ram_mb");

        if !was_explicitly_set || config.limits.max_index_ram_mb == 16 {
            // User didn't explicitly set it, or it's the old default - use auto-detection
            let auto_budget = auto_detect_index_ram_budget();
            config.limits.max_index_ram_mb = auto_budget as usize;
        } else {
            // User explicitly set a value - use it and log it
            let capacity =
                crate::sysinfo::estimate_key_capacity(config.limits.max_index_ram_mb as u64);
            tracing::info!(
                "Index RAM budget (charged estimate): {}MB (config override) — ~{}M keys at ~{} B/key (compound key + 128)",
                config.limits.max_index_ram_mb,
                capacity / 1_000_000,
                crate::sysinfo::ESTIMATE_BYTES_PER_KEY
            );
        }

        // Resolve relative paths against the directory containing the loaded
        // config file, never the process CWD. Under systemd the CWD is often `/`.
        let base_dir = match path {
            Some(p) => {
                let abs = if p.is_absolute() {
                    p.to_path_buf()
                } else {
                    std::env::current_dir()
                        .map_err(|e| ConfigError::Message(e.to_string()))?
                        .join(p)
                };
                abs.parent()
                    .map(|d| d.to_path_buf())
                    .unwrap_or_else(|| PathBuf::from("."))
            }
            None => std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")),
        };
        config.storage.data_directory = resolve_path(&base_dir, &config.storage.data_directory);
        if let Some(ztna) = config.security.ztna.as_mut() {
            for slot in [
                &mut ztna.cert_path,
                &mut ztna.key_path,
                &mut ztna.client_ca_path,
            ] {
                if let Some(value) = slot.as_mut() {
                    *value = resolve_path(&base_dir, value);
                }
            }
        }
        if let Some(value) = config.security.encryption.master_key_path.as_mut() {
            *value = resolve_path(&base_dir, value);
        }
        // Encryption on (explicitly or by `auto` for a new folder) with a local
        // key and no key source: keep the master key next to the config file,
        // outside the data folder. It is created on first start only for a
        // brand-new data folder; an existing key registry with a missing key
        // fails closed.
        let env_master_key = std::env::var("LIVEN_MASTER_KEY")
            .ok()
            .filter(|v| !v.trim().is_empty());
        if config.effective_encryption_mode() != "off"
            && config.security.encryption.provider == "local"
            && config.security.encryption.master_key_path.is_none()
            && env_master_key.is_none()
        {
            let key_path = base_dir.join("master.key");
            tracing::info!(
                "at-rest encryption is on; master key: {} (back this file up: without it the \
                 data cannot be read)",
                key_path.display()
            );
            config.security.encryption.master_key_path =
                Some(key_path.to_string_lossy().to_string());
        } else if config
            .security
            .encryption
            .mode
            .trim()
            .eq_ignore_ascii_case("auto")
            && config.effective_encryption_mode() == "off"
            && cfg!(feature = "crypto")
        {
            tracing::warn!(
                "data at rest in {} is not encrypted (it predates encryption-by-default). Set \
                 security.encryption.mode = \"on\" to encrypt new writes",
                config.storage.data_directory
            );
        }
        if let Some(value) = config.integrity.external_anchor_path.as_mut() {
            *value = resolve_path(&base_dir, value);
        }
        if let Some(value) = config.integrity.signing_key_path.as_mut() {
            *value = resolve_path(&base_dir, value);
        }
        if let Some(vault) = config.security.encryption.vault.as_mut() {
            if let Some(value) = vault.manifest_mac_key_path.as_mut() {
                *value = resolve_path(&base_dir, value);
            }
            if let Some(value) = vault.token_file.as_mut() {
                *value = resolve_path(&base_dir, value);
            }
        }

        // Key resolution order:
        // 1. LIVEN_SECURITY_MASTER_KEY
        // 2. security.master_key in the config file
        // 3. <data_directory>/liven.key
        // 4. legacy <CWD>/liven.key (migration warning)
        // 5. generate a new key at <data_directory>/liven.key if permitted
        let data_dir = PathBuf::from(&config.storage.data_directory);
        let cwd = std::env::current_dir().ok();
        let env_key = std::env::var("LIVEN_SECURITY_MASTER_KEY").ok();
        let configured_key = config
            .security
            .master_key
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);

        let resolved = {
            let key_path = data_dir.join("liven.key");
            let mut legacy = Vec::new();
            if let Some(cwd) = cwd.as_deref() {
                let candidate = cwd.join("liven.key");
                if candidate != key_path {
                    legacy.push(candidate);
                }
            }
            // 0.1.0-0.1.3 ran under systemd with CWD = /, which put the key at
            // /liven.key even when the data directory was elsewhere.
            let root = PathBuf::from("/liven.key");
            if root != key_path && !legacy.contains(&root) {
                legacy.push(root);
            }
            existing_master_key(&data_dir, &legacy, env_key, configured_key)
        };
        let auth_key_path = data_dir.join("liven.key");
        let mut generated_auth_key_path = None;
        let (key, source) = if let Some(existing) = resolved {
            existing
        } else if config.security.allow_auth_generation() {
            // Don't bootstrap an inaccessible administrator if the key file
            // could not be persisted. The server displays the generated
            // credential once, interactively, only when it is actually used to
            // create the first administrator.
            let key = generate_master_key();
            write_master_key_to_keyfile(&auth_key_path, &key)
                .map_err(|e| ConfigError::Message(format!("could not persist liven.key: {e}")))?;
            generated_auth_key_path = Some(auth_key_path.clone());
            (key, MasterKeySource::Generated)
        } else {
            // An existing admin needs no bootstrap secret. Only the server can
            // decide that after recovery; never substitute unauthenticated mode.
            config.security.master_key = None;
            return Ok((config, None));
        };
        match source {
            MasterKeySource::Legacy(ref path) => tracing::warn!(
                "using legacy master key at {}; move it to {} (and remove the old file)",
                path.display(),
                data_dir.join("liven.key").display()
            ),
            MasterKeySource::DataDir => tracing::warn!(
                "master key loaded from {} — set LIVEN_SECURITY_MASTER_KEY env var for production deployments",
                data_dir.join("liven.key").display()
            ),
            MasterKeySource::Env | MasterKeySource::Config | MasterKeySource::Generated => {}
        }
        config.security.master_key = Some(key);

        Ok((config, generated_auth_key_path))
    }

    /// Validates configuration that the server cannot safely guess at.
    pub fn validate(&self) -> Result<(), String> {
        if self.storage.sync_mode != "always" {
            return Err(format!(
                "storage.sync_mode = '{}': only 'always' is implemented",
                self.storage.sync_mode
            ));
        }
        if !matches!(self.storage.format_version, 1 | 2) {
            return Err(format!(
                "storage.format_version = {}: only 1 and 2 are supported",
                self.storage.format_version
            ));
        }
        self.integrity
            .to_options()
            .map_err(|e| format!("integrity: {e}"))?;
        let encryption_mode = crate::cipher::EncryptionMode::parse(
            &self.effective_encryption_mode(),
        )
        .ok_or_else(|| {
            format!(
                "security.encryption.mode = '{}': use auto, off, on or required",
                self.security.encryption.mode
            )
        })?;
        if encryption_mode.encrypts_writes() {
            if self.storage.format_version == 1 {
                return Err(
                    "security.encryption.mode requires storage.format_version = 2".to_string(),
                );
            }
            if !cfg!(feature = "crypto") {
                return Err(
                    "security.encryption.mode requires a build with the 'crypto' feature"
                        .to_string(),
                );
            }
            match self.security.encryption.provider.as_str() {
                "local" => {}
                "vault" => {
                    let Some(vault) = self.security.encryption.vault.as_ref() else {
                        return Err(
                            "security.encryption.provider = 'vault' requires security.encryption.vault"
                                .to_string(),
                        );
                    };
                    if vault.key_name.trim().is_empty() {
                        return Err("security.encryption.vault.key_name is required".to_string());
                    }
                    let addr = vault.address.trim();
                    let loopback = addr.starts_with("http://127.0.0.1")
                        || addr.starts_with("http://localhost")
                        || addr.starts_with("http://[::1]")
                        || addr.starts_with("unix://");
                    if !loopback {
                        return Err(format!(
                            "security.encryption.vault.address = '{addr}': only loopback http:// or unix:// is supported"
                        ));
                    }
                }
                other => {
                    return Err(format!(
                        "security.encryption.provider = '{other}': use 'local' or 'vault'"
                    ));
                }
            }
        }
        let allow_insecure = matches!(
            std::env::var("LIVEN_ALLOW_INSECURE").as_deref(),
            Ok("1") | Ok("true")
        ) || matches!(
            std::env::var("LIVENDB_ALLOW_INSECURE").as_deref(),
            Ok("1") | Ok("true")
        );
        self.validate_security_with(allow_insecure)
    }

    /// Testable security validation. `allow_insecure` is the explicit override
    /// (normally `LIVEN_ALLOW_INSECURE=1`).
    /// The Web UI listener is plain HTTP. Loopback HTTP remains available for
    /// local development and administration; a non-loopback bind requires the
    /// explicit `server.allow_insecure_webui` opt-in for a trusted TLS reverse
    /// proxy.
    pub fn validate_webui_transport(&self) -> Result<(), String> {
        if is_loopback_host(&self.server.host) || self.server.allow_insecure_webui {
            return Ok(());
        }
        Err(format!(
            "refusing to serve the Web UI over plain HTTP on non-loopback host '{}': \
             bind server.host to loopback, or set server.allow_insecure_webui = true \
             when a trusted HTTPS reverse proxy terminates TLS in front of LIVEN",
            self.server.host
        ))
    }

    pub fn validate_security_with(&self, allow_insecure: bool) -> Result<(), String> {
        self.security.validate_auth_stream()?;
        if !matches!(self.security.mode.as_str(), "auth_key" | "none") {
            return Err(format!(
                "security.mode = '{}': use 'auth_key' or 'none'",
                self.security.mode
            ));
        }
        let production = self.server.environment.eq_ignore_ascii_case("production");
        let tls = production && self.security.ztna.as_ref().is_some_and(|ztna| ztna.enabled);
        // Without TLS the auth key crosses the network in plain text. In
        // production that needs an explicit decision (TLS terminated in front).
        if production && !tls && !self.server.allow_insecure_transport {
            return Err(
                "refusing to start in production without TLS: auth keys would travel in plain \
                 text. Enable [security.ztna] (mTLS), or set server.allow_insecure_transport = \
                 true if TLS is terminated in front of LIVEN."
                    .to_string(),
            );
        }
        if production && !tls {
            tracing::warn!(
                "production without TLS (server.allow_insecure_transport = true): auth keys travel \
                 in plain text unless TLS is terminated in front of LIVEN"
            );
        }
        if self.security.mode != "none" {
            return Ok(());
        }
        let non_loopback = !is_loopback_host(&self.server.host);
        // Production + ZTNA enforces a client certificate on every native
        // connection, so mode=none is authenticated by mTLS rather than by an
        // auth key. In development TLS is not engaged, so this exception does
        // not apply there.
        let mtls_enforced =
            production && self.security.ztna.as_ref().is_some_and(|ztna| ztna.enabled);
        if mtls_enforced {
            return Ok(());
        }
        if production || non_loopback {
            if allow_insecure {
                tracing::warn!(
                    "security.mode=none with environment='{}' host='{}' allowed by explicit override",
                    self.server.environment,
                    self.server.host
                );
                return Ok(());
            }
            return Err(format!(
                "refusing to start with security.mode='none' when environment='{}' and host='{}'. \
                 Set security.mode='auth_key', bind to loopback, or set LIVEN_ALLOW_INSECURE=1 to override.",
                self.server.environment, self.server.host
            ));
        }
        Ok(())
    }

    /// Creates an AppConfig from programmatic values.
    /// Used by the embedded API — no file system access.
    pub fn from_embedded(
        data_directory: &str,
        max_streams: usize,
        max_index_ram_mb: usize,
        max_segment_mb: usize,
        max_open_fds: usize,
        broadcast_capacity: usize,
    ) -> Self {
        AppConfig {
            version: env!("CARGO_PKG_VERSION").to_string(),
            server: ServerConfig {
                environment: "embedded".to_string(),
                host: "127.0.0.1".to_string(),
                db_port: 43121,
                webui_port: 43120,
                max_connections: 1,
                broadcast_capacity,
                max_frame_mb: 64,
                auth_timeout_secs: 10,
                idle_timeout_secs: 0,
                max_pending_connections: 256,
                allow_insecure_transport: false,
                allow_insecure_webui: false,
                cors_allowed_origins: Vec::new(),
            },
            storage: StorageConfig {
                data_directory: data_directory.to_string(),
                max_segment_size_mb: max_segment_mb,
                sync_mode: "always".to_string(),
                format_version: 2,
                snapshot_interval_secs: 600,
            },
            limits: LimitsConfig {
                max_concurrent_streams: max_streams,
                max_streams_per_namespace: 0,
                max_key_bytes: default_max_key_bytes(),
                max_namespace_component_bytes: default_max_namespace_component_bytes(),
                max_namespace_index_ram_mb: None,
                max_open_file_descriptors: max_open_fds,
                max_index_ram_mb,
                max_segment_size_mb: max_segment_mb,
                max_scan_results: 100_000,
                index_high_water_percent: 90,
                scan_threads: 0,
            },
            security: SecurityConfig {
                mode: "none".to_string(),
                auth_key: None,
                master_key: None,
                encryption: EncryptionConfig::default(),
                ztna: None,
            },
            retention: RetentionConfig::default(),
            integrity: IntegrityConfig::default(),
            backup: BackupConfig::default(),
        }
    }
}

fn auto_security_mode(environment: &str) -> &'static str {
    match environment {
        "development" | "test" => "none",
        // Production and unknown environments default to the secure mode.
        _ => "auth_key",
    }
}

impl AppConfig {
    /// `security.encryption.mode` with `auto` resolved against the data folder:
    /// `on` when the folder is brand new (no segments yet) or already has a key
    /// registry directory (`keys/`, created when encryption first opens it),
    /// `off` for an existing plaintext folder, and `off` in a build
    /// without the `crypto` feature or with `storage.format_version = 1`.
    /// Explicit values are returned unchanged (lowercased).
    pub fn effective_encryption_mode(&self) -> String {
        let mode = self.security.encryption.mode.trim().to_ascii_lowercase();
        if mode != "auto" {
            return mode;
        }
        if !cfg!(feature = "crypto") || self.storage.format_version == 1 {
            return "off".to_string();
        }
        let data = Path::new(&self.storage.data_directory);
        if data.join("keys").is_dir() || !has_segments(data) {
            "on".to_string()
        } else {
            "off".to_string()
        }
    }
}

/// True when `dir` holds at least one `.liven` segment file.
fn has_segments(dir: &Path) -> bool {
    std::fs::read_dir(dir).is_ok_and(|entries| {
        entries
            .filter_map(|e| e.ok())
            .any(|e| e.path().extension().and_then(|s| s.to_str()) == Some("liven"))
    })
}

fn file_mentions(path: &std::path::Path, needle: &str) -> bool {
    std::fs::read_to_string(path)
        .map(|content| content.contains(needle))
        .unwrap_or(false)
}

fn is_loopback_host(host: &str) -> bool {
    let host = host.trim();
    let host = host
        .strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(host);
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

/// Resolves a path from the config file against the config file's directory.
/// Absolute paths are kept verbatim; empty values are left untouched.
fn resolve_path(base: &Path, value: &str) -> String {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return value.to_string();
    }
    let path = Path::new(trimmed);
    if path.is_absolute() {
        return value.to_string();
    }
    let mut out = PathBuf::new();
    for component in base.join(path).components() {
        match component {
            std::path::Component::CurDir => {}
            other => out.push(other.as_os_str()),
        }
    }
    out.to_string_lossy().into_owned()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MasterKeySource {
    Env,
    Config,
    /// `<data_directory>/liven.key`.
    DataDir,
    /// A legacy location (old CWD or `/liven.key`). The path is the file used.
    Legacy(PathBuf),
    Generated,
}

fn read_key_file(path: &Path) -> Option<String> {
    std::fs::read_to_string(path)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn generate_master_key() -> String {
    let mut key_bytes = [0u8; 32];
    rand::RngCore::fill_bytes(&mut rand::rngs::OsRng, &mut key_bytes);
    key_bytes.iter().map(|b| format!("{:02x}", b)).collect()
}

/// True when `dir` exists and holds at least one `.liven` segment.
pub fn contains_segments(dir: &Path) -> bool {
    std::fs::read_dir(dir)
        .map(|entries| {
            entries
                .filter_map(Result::ok)
                .any(|entry| entry.path().extension().and_then(|e| e.to_str()) == Some("liven"))
        })
        .unwrap_or(false)
}

/// 0.1.3 Docker images ignored the volume mount point and always wrote to
/// `/data`. If the configured directory has no segments but the legacy Docker
/// path does, the operator is about to start on an empty database. Returns the
/// warning to log, or `None` when the layout looks intentional.
pub fn legacy_data_dir_warning(configured: &Path, legacy: &Path) -> Option<String> {
    if configured == legacy || contains_segments(configured) || !contains_segments(legacy) {
        return None;
    }
    Some(format!(
        "data directory {} contains no .liven segments but {} does. The 0.1.3 Docker image \
         always wrote to /data regardless of where the volume was mounted. Set \
         storage.data_directory = \"{}\" or mount the volume at the configured path before \
         starting, or the server will start on an empty database. See \"Upgrading Docker from \
         0.1.3\" in docs/operations.md.",
        configured.display(),
        legacy.display(),
        legacy.display()
    ))
}

/// Resolves the master key without consulting the process CWD implicitly: the
/// primary location is next to the data directory (itself resolved against the
/// config file's directory). `legacy_candidates` are tried in order after that,
/// so an upgrade keeps the key that already hashed the stored admin keys.
///
/// If nothing is found a new key is generated and persisted to
/// `<data_directory>/liven.key`; a write failure is logged but not fatal.
pub fn resolve_master_key(
    data_dir: &Path,
    legacy_candidates: &[PathBuf],
    env_key: Option<String>,
    configured_key: Option<String>,
) -> (String, MasterKeySource) {
    existing_master_key(data_dir, legacy_candidates, env_key, configured_key)
        .unwrap_or_else(|| generate_local_master_key(data_dir))
}

fn existing_master_key(
    data_dir: &Path,
    legacy_candidates: &[PathBuf],
    env_key: Option<String>,
    configured_key: Option<String>,
) -> Option<(String, MasterKeySource)> {
    if let Some(key) = env_key {
        return Some((key, MasterKeySource::Env));
    }
    if let Some(key) = configured_key {
        return Some((key, MasterKeySource::Config));
    }

    let key_path = data_dir.join("liven.key");
    if let Some(key) = read_key_file(&key_path) {
        return Some((key, MasterKeySource::DataDir));
    }
    for candidate in legacy_candidates {
        if candidate == &key_path {
            continue;
        }
        if let Some(key) = read_key_file(candidate) {
            return Some((key, MasterKeySource::Legacy(candidate.clone())));
        }
    }
    None
}

fn generate_local_master_key(data_dir: &Path) -> (String, MasterKeySource) {
    let key_path = data_dir.join("liven.key");
    let generated = generate_master_key();
    if let Err(e) = write_master_key_to_keyfile(&key_path, &generated) {
        tracing::error!(
            "could not persist master key at {}: {}",
            key_path.display(),
            e
        );
    }
    (generated, MasterKeySource::Generated)
}

fn write_master_key_to_keyfile(path: &Path, mkey: &str) -> std::io::Result<()> {
    use std::io::Write;
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path)?;

    file.write_all(mkey.as_bytes())?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod path_resolution_tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn resolve_path_joins_relative_and_keeps_absolute() {
        let base = Path::new("/etc/liven");
        assert_eq!(resolve_path(base, "data"), "/etc/liven/data");
        assert_eq!(resolve_path(base, "./data"), "/etc/liven/data");
        assert_eq!(resolve_path(base, "/var/lib/liven"), "/var/lib/liven");
        assert_eq!(resolve_path(base, ""), "");
    }

    #[test]
    fn generated_key_is_written_next_to_data_not_cwd() {
        let tmp = tempdir().unwrap();
        let data = tmp.path().join("data");
        let cwd = tmp.path().join("cwd");
        std::fs::create_dir_all(&cwd).unwrap();

        let (key, source) = resolve_master_key(
            &data,
            &[cwd.join("liven.key"), tmp.path().join("root/liven.key")],
            None,
            None,
        );

        assert_eq!(source, MasterKeySource::Generated);
        let written = read_key_file(&data.join("liven.key")).unwrap();
        assert_eq!(written, key);
        assert!(!cwd.join("liven.key").exists());
    }

    #[test]
    fn legacy_cwd_key_is_used_when_data_dir_has_none() {
        let tmp = tempdir().unwrap();
        let data = tmp.path().join("data");
        let cwd = tmp.path().join("cwd");
        std::fs::create_dir_all(&cwd).unwrap();
        std::fs::write(cwd.join("liven.key"), "legacy-key\n").unwrap();

        let (key, source) = resolve_master_key(&data, &[cwd.join("liven.key")], None, None);

        assert_eq!(source, MasterKeySource::Legacy(cwd.join("liven.key")));
        assert_eq!(key, "legacy-key");
        assert!(!data.join("liven.key").exists());
    }

    #[test]
    fn legacy_root_key_is_used_when_cwd_has_none() {
        // 0.1.3 under systemd: CWD was `/`, so the key landed at `/liven.key`
        // while the data directory lived elsewhere.
        let tmp = tempdir().unwrap();
        let data = tmp.path().join("var/lib/liven");
        let root = tmp.path().join("root");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(root.join("liven.key"), "root-legacy-key\n").unwrap();

        let (key, source) = resolve_master_key(
            &data,
            &[tmp.path().join("cwd/liven.key"), root.join("liven.key")],
            None,
            None,
        );

        assert_eq!(source, MasterKeySource::Legacy(root.join("liven.key")));
        assert_eq!(key, "root-legacy-key");
        // No replacement key is generated next to the data.
        assert!(!data.join("liven.key").exists());
    }

    #[test]
    fn data_dir_key_wins_over_legacy_cwd_key() {
        let tmp = tempdir().unwrap();
        let data = tmp.path().join("data");
        let cwd = tmp.path().join("cwd");
        std::fs::create_dir_all(&data).unwrap();
        std::fs::create_dir_all(&cwd).unwrap();
        std::fs::write(data.join("liven.key"), "new-key\n").unwrap();
        std::fs::write(cwd.join("liven.key"), "legacy-key\n").unwrap();

        let (key, source) = resolve_master_key(
            &data,
            &[cwd.join("liven.key"), tmp.path().join("root/liven.key")],
            None,
            None,
        );

        assert_eq!(source, MasterKeySource::DataDir);
        assert_eq!(key, "new-key");
    }

    #[test]
    fn auto_security_mode_follows_environment() {
        assert_eq!(auto_security_mode("development"), "none");
        assert_eq!(auto_security_mode("test"), "none");
        assert_eq!(auto_security_mode("production"), "auth_key");
        assert_eq!(auto_security_mode("staging"), "auth_key");
    }

    #[test]
    fn docker_legacy_data_dir_is_reported_when_configured_dir_is_empty() {
        let tmp = tempdir().unwrap();
        let configured = tmp.path().join("var/lib/liven");
        let legacy = tmp.path().join("data");
        std::fs::create_dir_all(&configured).unwrap();
        std::fs::create_dir_all(&legacy).unwrap();
        std::fs::write(legacy.join("00000000000000000001.liven"), b"x").unwrap();

        let warning = legacy_data_dir_warning(&configured, &legacy)
            .expect("stranded Docker data must be reported");
        assert!(warning.contains(&configured.display().to_string()));
        assert!(warning.contains(&legacy.display().to_string()));
    }

    #[test]
    fn docker_legacy_warning_is_silent_when_configured_dir_has_data() {
        let tmp = tempdir().unwrap();
        let configured = tmp.path().join("configured");
        let legacy = tmp.path().join("data");
        std::fs::create_dir_all(&configured).unwrap();
        std::fs::create_dir_all(&legacy).unwrap();
        std::fs::write(configured.join("00000000000000000001.liven"), b"x").unwrap();
        std::fs::write(legacy.join("00000000000000000002.liven"), b"x").unwrap();

        assert!(legacy_data_dir_warning(&configured, &legacy).is_none());
        assert!(legacy_data_dir_warning(&configured, &configured).is_none());
    }

    #[test]
    fn env_and_config_keys_take_priority_and_write_nothing() {
        let tmp = tempdir().unwrap();
        let data = tmp.path().join("data");

        let (key, source) = resolve_master_key(
            &data,
            &[],
            Some("env-key".to_string()),
            Some("config-key".to_string()),
        );
        assert_eq!((key.as_str(), source), ("env-key", MasterKeySource::Env));

        let (key, source) = resolve_master_key(&data, &[], None, Some("config-key".to_string()));
        assert_eq!(
            (key.as_str(), source),
            ("config-key", MasterKeySource::Config)
        );

        assert!(!data.join("liven.key").exists());
    }
}

#[cfg(test)]
mod snapshot_config_tests {
    use super::*;

    #[test]
    fn snapshot_interval_defaults_to_600_and_zero_disables() {
        let cfg: StorageConfig =
            serde_json::from_str(r#"{"data_directory":"./d","max_segment_size_mb":16}"#).unwrap();
        assert_eq!(cfg.snapshot_interval_secs, 600);

        let cfg: StorageConfig = serde_json::from_str(
            r#"{"data_directory":"./d","max_segment_size_mb":16,"snapshot_interval_secs":0}"#,
        )
        .unwrap();
        assert_eq!(cfg.snapshot_interval_secs, 0);
    }
}

#[cfg(test)]
mod loopback_host_tests {
    use super::*;

    #[test]
    fn loopback_host_validation_uses_ip_parsing() {
        for host in [
            "127.0.0.1",
            "127.0.0.2",
            "127.255.255.254",
            "::1",
            "[::1]",
            "localhost",
            "LOCALHOST",
            " localhost ",
        ] {
            assert!(is_loopback_host(host), "{host:?} should be loopback");
        }
        for host in [
            "",
            "127.evil.example",
            "127.0.0.1.evil.example",
            "127.0.0.256",
            "127.0.0",
            "0.0.0.0",
            "::",
            "10.0.0.1",
            "localhost.evil",
            "127.0.0.1:43121",
            "[::1",
            "[]",
        ] {
            assert!(
                !is_loopback_host(host),
                "{host:?} must not be treated as loopback"
            );
        }
    }
}
