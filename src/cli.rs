#[cfg(feature = "server")]
use liven::server;
use liven::{storage, types::DataValue};

use std::path::{Path, PathBuf};
use std::process::{Command, exit};
#[cfg(any(feature = "server", feature = "crypto"))]
use std::sync::Arc;
use std::sync::OnceLock;
use std::{env, fs};
#[cfg(feature = "server")]
use tracing::info;
use tracing::warn;

static CONFIG_PATH: OnceLock<Option<PathBuf>> = OnceLock::new();
static DATA_DIR: OnceLock<String> = OnceLock::new();

fn config_path_from_args(args: &[String]) -> Option<PathBuf> {
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        if arg == "--config" {
            return iter.next().map(PathBuf::from);
        }
        if let Some(value) = arg.strip_prefix("--config=") {
            return Some(PathBuf::from(value));
        }
    }
    None
}

#[allow(dead_code)]
fn load_config(args: &[String]) -> Result<liven::config::AppConfig, String> {
    let config = liven::config::AppConfig::load_from(config_path_from_args(args).as_deref())
        .map_err(|e| format!("Failed to load config: {}", e))?;
    remember_data_dir(&config);
    Ok(config)
}

#[cfg(feature = "server")]
fn load_config_with_metadata(
    args: &[String],
) -> Result<(liven::config::AppConfig, Option<PathBuf>), String> {
    let loaded =
        liven::config::AppConfig::load_with_metadata_from(config_path_from_args(args).as_deref())
            .map_err(|e| format!("Failed to load config: {}", e))?;
    remember_data_dir(&loaded.config);
    Ok((loaded.config, loaded.generated_auth_key_path))
}

fn remember_data_dir(config: &liven::config::AppConfig) {
    let _ = DATA_DIR.set(config.storage.data_directory.clone());
}

fn configured_path() -> Option<&'static Path> {
    CONFIG_PATH.get().and_then(|path| path.as_deref())
}

/// Write a secret file with 0600 permissions (recovery keys/exports).
#[cfg(feature = "crypto")]
#[allow(dead_code)]
fn write_private(path: &Path, data: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        let mut f = fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .mode(0o600)
            .open(path)?;
        f.write_all(data)?;
        f.sync_all()?;
    }
    #[cfg(not(unix))]
    {
        let mut f = fs::File::create(path)?;
        f.write_all(data)?;
        f.sync_all()?;
    }
    Ok(())
}

/// Open the configured key provider (local master key or Vault Transit).
#[cfg(feature = "crypto")]
fn open_configured_cipher(
    config: &liven::config::AppConfig,
    data_directory: &str,
) -> Result<Arc<dyn liven::cipher::Cipher>, String> {
    if config.security.encryption.provider == "vault" {
        let v =
            config.security.encryption.vault.as_ref().ok_or(
                "security.encryption.provider = 'vault' requires security.encryption.vault",
            )?;
        let vcfg = liven::crypto::VaultConfig {
            address: v.address.clone(),
            token: v.token.clone(),
            token_file: v.token_file.as_ref().map(PathBuf::from),
            namespace: v.namespace.clone(),
            mount: v.mount.clone(),
            key_name: v.key_name.clone(),
            manifest_mac_key_path: v.manifest_mac_key_path.as_ref().map(PathBuf::from),
            allow_manifest_mac_key_in_data_dir: v.allow_manifest_mac_key_in_data_dir,
        };
        liven::crypto::open_vault(Path::new(data_directory), &vcfg)
            .map(|c| Arc::new(c) as Arc<dyn liven::cipher::Cipher>)
            .map_err(|e| format!("encryption key error: {e}"))
    } else {
        // Server mode requires an explicit key source: `LIVEN_MASTER_KEY` or
        // `security.encryption.master_key_path` (never an implicit default).
        let key_cfg = liven::crypto::MasterKeyConfig {
            path: config
                .security
                .encryption
                .master_key_path
                .as_ref()
                .map(PathBuf::from),
            allow_master_key_in_data_dir: config.security.encryption.allow_key_in_data_dir,
            require_explicit_source: true,
        };
        liven::crypto::open(Path::new(data_directory), &key_cfg)
            .map(|c| Arc::new(c) as Arc<dyn liven::cipher::Cipher>)
            .map_err(|e| format!("encryption key error: {e}"))
    }
}

fn print_backup_report(report: &liven::backup::BackupReport) {
    println!("Backup complete: {}", report.backup_id);
    println!("  target:          {}", report.target.display());
    println!("  cut seq:         {}", report.cut_seq);
    println!("  sealed segments: {}", report.sealed_segments);
    println!("  active prefix:   {} bytes", report.active_prefix_bytes);
    println!("  bytes copied:    {}", report.bytes_copied);
    println!("  manifest:        {}", report.manifest_path.display());
    println!("  signed:          {}", report.signed);
}

/// Build the storage options shared by `start` and `backup`.
#[allow(unused_mut)]
fn build_storage_options(
    config: &liven::config::AppConfig,
    recovery_mode: storage::RecoveryMode,
    require_external_anchor: bool,
) -> Result<storage::StorageOptions, Box<dyn std::error::Error>> {
    let data_directory = &config.storage.data_directory;
    let max_segment_size = config.storage.max_segment_size_mb * 1024 * 1024;
    let mut options = storage::StorageOptions::new(data_directory)
        .segment_size(max_segment_size as u64)
        .recovery_mode(recovery_mode)
        .max_streams_per_namespace(config.limits.effective_max_streams_per_namespace())
        .max_key_bytes(config.limits.max_key_bytes)
        .max_namespace_component_bytes(config.limits.max_namespace_component_bytes)
        .namespace_index_ram_mb(config.limits.max_namespace_index_ram_mb)
        .max_index_ram_bytes(config.limits.max_index_ram_mb as u64 * 1024 * 1024)
        .max_fds(config.limits.max_open_file_descriptors)
        .max_connections(config.server.max_connections)
        .broadcast_capacity(config.server.broadcast_capacity)
        .commit_drain_window_us(5_000)
        .commit_max_batch_size(2_048)
        .format_version(config.storage.format_version)
        .snapshot_interval_secs(config.storage.snapshot_interval_secs)
        .scan_threads(config.limits.scan_threads);
    if !config.backup.root.trim().is_empty() {
        options = options.backup_root(config.backup.root.trim());
    }

    // Validate the integrity anchor requirement before opening any key
    // material, so a configuration error cannot create bootstrap files.
    let mut integrity_options = config
        .integrity_options()
        .map_err(|e| format!("integrity: {e}"))?;
    if require_external_anchor && config.integrity.enabled {
        let Some(anchor) = config.integrity.external_anchor_path.as_ref() else {
            return Err(
                "server mode requires an external integrity anchor. Configure \
                 [integrity] external_anchor_path (outside the data directory). A new local \
                 development database gets one automatically; an existing database keeps its \
                 configured anchor."
                    .into(),
            );
        };
        let data = Path::new(data_directory)
            .canonicalize()
            .unwrap_or_else(|_| PathBuf::from(data_directory));
        let anchor_path = Path::new(anchor)
            .canonicalize()
            .unwrap_or_else(|_| PathBuf::from(anchor));
        if anchor_path.starts_with(&data) {
            return Err("integrity.external_anchor_path must be outside the data directory".into());
        }
        integrity_options.require_external_anchor = true;
    }
    options = options.integrity(integrity_options);

    let encryption_mode = liven::cipher::EncryptionMode::parse(&config.effective_encryption_mode())
        .unwrap_or(liven::cipher::EncryptionMode::Off);
    if encryption_mode.encrypts_writes() {
        #[cfg(feature = "crypto")]
        {
            let config_for_cipher = config.clone();
            options = options
                .encryption_mode(encryption_mode)
                .encrypt_metadata(config.security.encryption.encrypt_metadata)
                .cipher_factory(move |data_dir: &Path| {
                    open_configured_cipher(&config_for_cipher, &data_dir.to_string_lossy())
                        .map_err(liven::error::LivenError::Config)
                });
        }
        #[cfg(not(feature = "crypto"))]
        {
            return Err(
                "security.encryption.mode requires a build with the 'crypto' feature".into(),
            );
        }
    }
    Ok(options)
}

fn get_data_dir() -> String {
    if let Some(dir) = DATA_DIR.get() {
        return dir.clone();
    }
    if let Ok(config) = liven::config::AppConfig::load_from(configured_path()) {
        remember_data_dir(&config);
        config.storage.data_directory
    } else {
        "./data".to_string()
    }
}

fn get_pid_file() -> String {
    format!("{}/liven.pid", get_data_dir())
}

fn print_usage() {
    print!("\x1b[36m");
    println!(
        r#"
  _      _____     _______ _   _
 | |    |_ _\ \   / / ____| \ | |
 | |     | | \ \ / /|  _| |  \| |
 | |___  | |  \ V / | |___| |\  |
 |_____|___|  \_/  |_____|_| \_|
        "#
    );
    println!("\x1b[0m");
    println!("\x1b[36m LIVEN CLI\x1b[0m");
    println!("Usage:");
    #[cfg(feature = "mcp")]
    println!("  liven mcp   Read-only STDIO bridge (LIVEN_MCP_ADDR and LIVEN_MCP_KEY)");
    println!(
        "  liven start [--config <path>] [--no-ui] [--repair] [--strict-recovery]   Start the database server"
    );
    println!("  liven stop              Stop the running database server");
    println!("  liven status            Check the status of the database server");
    println!("  liven list [--auth-key <value>] List all available database streams");
    println!("  liven vibe [--auth-key <value>] Start interactive TUI query shell");
    println!("  liven tail <stream>     Tail real-time records from a stream");
    println!(
        "                         Options: [--format <text|json>] [--after <sequence>] [--auth-key <value>]"
    );
    println!("  liven import            Import JSONL or binary records");
    println!("                         Options: --path <path> [--dry-run] [--auth-key <value>]");
    println!("  liven export            Export stream records as JSONL or binary");
    println!(
        "                         Options: [--stream <name> | --all] [--path <path>] [--auth-key <value>]"
    );
    println!(
        "  liven reset-key         Reset and remove all administrative credentials, generating a new root key"
    );
    println!(
        "  liven backup            Hot backup. --name <name> [--auth-key <key>] writes into backup.root/<name>"
    );
    println!(
        "                         (online via the running server; admin key required), or --to <dir> (server stopped)"
    );
    println!(
        "  liven restore           Verified restore into a new directory. Options: --from <manifest> --to <dir>"
    );
    println!(
        "                         [--trusted-key <file.pub>]... [--shred-ledger <file>]... [--verify-only] [--allow-untrusted] [--config <path>]"
    );
    println!(
        "  liven shred-tenant      Irreversibly erase a tenant (destroys its keys, purges its data). <tenant> --yes"
    );
    println!(
        "                         [--auth-key <key>] (online via the running server; admin key required)"
    );
    println!();
    println!("Options:");
    println!("  --no-ui                Disable starting the Web UI");
    println!(
        "  --repair               Offline repair: backup and truncate corrupted segments, print report, exit"
    );
    println!(
        "  --strict-recovery      Fail hard on any CRC mismatch or over-budget index during recovery"
    );
}

#[allow(dead_code)]
struct PidCleanup;

impl Drop for PidCleanup {
    fn drop(&mut self) {
        let _ = fs::remove_file(get_pid_file());
    }
}

fn read_pid() -> Result<u32, String> {
    let content = fs::read_to_string(get_pid_file()).map_err(|e| e.to_string())?;
    content.trim().parse::<u32>().map_err(|e| e.to_string())
}

pub fn is_server_running() -> bool {
    if let Ok(pid) = read_pid() {
        // Run kill -0 <pid> to see if the process exists and is active
        let output = Command::new("kill").arg("-0").arg(pid.to_string()).output();

        if let Ok(out) = output {
            return out.status.success();
        }
    }
    false
}

pub async fn run_cli() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = env::args().collect();
    let _ = CONFIG_PATH.set(config_path_from_args(&args));

    if args.len() < 2 {
        warn!("No command provided");
        print_usage();
        exit(1);
    }

    match args[1].as_str() {
        "--version" | "-V" => println!("liven {}", env!("CARGO_PKG_VERSION")),
        "--help" | "-h" => print_usage(),
        #[cfg(any(feature = "crypto", feature = "integrity"))]
        "keys" => {
            if args.len() < 3 {
                eprintln!(
                    "usage: liven keys <init|integrity-init|rotate-master|rotate-tenant|recovery-init|recovery-export|recovery-rewrap|recovery-import> ..."
                );
                exit(2);
            }
            match args[2].as_str() {
                #[cfg(feature = "crypto")]
                "init" => {
                    let config = load_config(&args)?;
                    let is_vault = args.iter().any(|a| a == "--vault");
                    let mut cfg = liven::crypto::MasterKeyConfig::default();
                    let mut mac_path: Option<PathBuf> = None;
                    let mut i = 3;
                    while i < args.len() {
                        if args[i] == "--path" && i + 1 < args.len() {
                            cfg.path = Some(PathBuf::from(&args[i + 1]));
                            i += 2;
                        } else if args[i] == "--mac-path" && i + 1 < args.len() {
                            mac_path = Some(PathBuf::from(&args[i + 1]));
                            i += 2;
                        } else if args[i] == "--allow-in-data-dir" {
                            cfg.allow_master_key_in_data_dir = true;
                            i += 1;
                        } else {
                            i += 1;
                        }
                    }
                    let data_dir = PathBuf::from(&config.storage.data_directory);
                    if is_vault {
                        // The master key lives in Vault; only the local manifest-MAC
                        // key is created here.
                        let configured = mac_path.or_else(|| cfg.path.clone()).or_else(|| {
                            config
                                .security
                                .encryption
                                .vault
                                .as_ref()
                                .and_then(|v| v.manifest_mac_key_path.as_ref())
                                .map(PathBuf::from)
                        });
                        match liven::crypto::init_manifest_mac_key(
                            &data_dir,
                            configured.as_deref(),
                            cfg.allow_master_key_in_data_dir,
                        ) {
                            Ok(path) => {
                                println!("created manifest MAC key at {}", path.display())
                            }
                            Err(e) => {
                                eprintln!("error: {e}");
                                exit(1);
                            }
                        }
                    } else {
                        match liven::crypto::init_master_key(&data_dir, &cfg) {
                            Ok(path) => println!("created master key at {}", path.display()),
                            Err(e) => {
                                eprintln!("error: {e}");
                                exit(1);
                            }
                        }
                    }
                }
                #[cfg(feature = "crypto")]
                "rotate-master" => {
                    // Rewrites key files: the database must not be open.
                    if is_server_running() {
                        return Err("stop the server before rotating the master key".into());
                    }
                    let config = load_config(&args)?;
                    if config.security.encryption.provider != "local" {
                        return Err("rotate-master applies to the local key provider; rotate a Vault Transit key in Vault (vault write -f transit/keys/<name>/rotate)".into());
                    }
                    let mut new_key_path: Option<PathBuf> = None;
                    let mut i = 3;
                    while i < args.len() {
                        if args[i] == "--new-key" && i + 1 < args.len() {
                            new_key_path = Some(PathBuf::from(&args[i + 1]));
                            i += 2;
                        } else {
                            i += 1;
                        }
                    }
                    let data_dir = PathBuf::from(&config.storage.data_directory);
                    let env_key = env::var("LIVEN_MASTER_KEY")
                        .ok()
                        .filter(|v| !v.trim().is_empty());
                    let current_path = config
                        .security
                        .encryption
                        .master_key_path
                        .as_ref()
                        .map(PathBuf::from);
                    let old = match (&env_key, &current_path) {
                        (Some(value), _) => liven::crypto::MasterKey::from_base64(value)?,
                        (None, Some(path)) => liven::crypto::MasterKey::from_file(path)?,
                        (None, None) => {
                            return Err("no master key configured (security.encryption.master_key_path or LIVEN_MASTER_KEY)".into());
                        }
                    };
                    // Where the new key comes from, and whether we swap files.
                    let (new, staged) = match (&new_key_path, &env_key, &current_path) {
                        (Some(path), _, _) => (liven::crypto::MasterKey::from_file(path)?, None),
                        (None, Some(_), _) => {
                            return Err("the master key comes from LIVEN_MASTER_KEY: create a new key file, run `liven keys rotate-master --new-key <file>`, then put the new key in your secret store".into());
                        }
                        (None, None, Some(path)) => {
                            let staged = PathBuf::from(format!("{}.new", path.display()));
                            let key = if staged.exists() {
                                // Resuming an interrupted rotation.
                                liven::crypto::MasterKey::from_file(&staged)?
                            } else {
                                let key = liven::crypto::MasterKey::generate();
                                key.save(&staged)?;
                                key
                            };
                            (key, Some((path.clone(), staged)))
                        }
                        (None, None, None) => unreachable!("handled above"),
                    };
                    let report = match liven::crypto::rotate_master_key(&data_dir, &old, &new) {
                        Ok(report) => Some(report),
                        // Already rotated by an interrupted run: the registry
                        // opens with the new key.
                        Err(e)
                            if liven::crypto::open_with_provider(
                                &data_dir,
                                Arc::new(liven::crypto::LocalKeyProvider::from_master(&new)),
                                "new master key".to_string(),
                            )
                            .is_ok() =>
                        {
                            eprintln!(
                                "note: the registry already uses the new key ({e}); finishing"
                            );
                            None
                        }
                        Err(e) => return Err(e.into()),
                    };
                    if let Some((path, staged)) = staged {
                        let ts = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_secs();
                        let retired = PathBuf::from(format!("{}.old-{ts}", path.display()));
                        old.save(&retired)?;
                        std::fs::rename(&staged, &path)?;
                        if let Some(parent) = path.parent() {
                            std::fs::File::open(parent)?.sync_all()?;
                        }
                        println!(
                            "previous master key kept at {} (needed to restore older backups)",
                            retired.display()
                        );
                        println!("new master key installed at {}", path.display());
                    } else {
                        println!(
                            "the data keys are now wrapped by the key in {}; point security.encryption.master_key_path (or LIVEN_MASTER_KEY) at it before starting",
                            new_key_path
                                .as_ref()
                                .map(|p| p.display().to_string())
                                .unwrap_or_default()
                        );
                    }
                    if let Some(report) = report {
                        println!(
                            "master key rotated: {} data key(s) re-wrapped ({} -> {})",
                            report.rewrapped, report.old_fingerprint, report.new_fingerprint
                        );
                    }
                }
                #[cfg(feature = "crypto")]
                "rotate-tenant" => {
                    let config = load_config(&args)?;
                    let mut tenant: Option<String> = None;
                    let mut auth_key: Option<String> = None;
                    let mut i = 3;
                    while i < args.len() {
                        let arg = args[i].as_str();
                        if (arg == "--auth-key" || arg == "-k") && i + 1 < args.len() {
                            auth_key = Some(args[i + 1].clone());
                            i += 2;
                        } else if arg == "--config" {
                            i += 2;
                        } else if !arg.starts_with('-') && tenant.is_none() {
                            tenant = Some(arg.to_string());
                            i += 1;
                        } else {
                            i += 1;
                        }
                    }
                    let Some(tenant) = tenant else {
                        eprintln!(
                            "usage: liven keys rotate-tenant <tenant> [--auth-key <key>] [--config <path>]"
                        );
                        exit(2);
                    };
                    let index = if is_server_running() {
                        let db_addr = format!("{}:{}", config.server.host, config.server.db_port);
                        let addr = match &auth_key {
                            Some(key) => format!("{db_addr}?auth_key={key}"),
                            None => db_addr,
                        };
                        let mut client = liven::client::LivenClient::connect_with_auth_mode(
                            &addr,
                            "liven-cli-rotate",
                            &config.security.mode,
                        )
                        .await
                        .map_err(|e| format!("connect to the running server: {e}"))?;
                        let query = liven::types::Query::RotateTenantKey {
                            tenant: tenant.clone(),
                        }
                        .to_dsl_string();
                        let records = client
                            .query(&query)
                            .await
                            .map_err(|e| format!("rotation failed: {e}"))?;
                        records
                            .first()
                            .and_then(|r| match &r.value {
                                DataValue::String(s) => {
                                    serde_json::from_str::<serde_json::Value>(s).ok()
                                }
                                _ => None,
                            })
                            .and_then(|v| v["key_index"].as_u64())
                            .unwrap_or_default() as u32
                    } else {
                        let engine =
                            build_storage_options(&config, storage::RecoveryMode::Default, false)?
                                .open()?;
                        engine.rotate_tenant_key(&tenant)?
                    };
                    println!(
                        "tenant '{tenant}' now writes with key {index}; older keys stay readable"
                    );
                }
                #[cfg(feature = "integrity")]
                "integrity-init" => {
                    let config = load_config(&args)?;
                    let mut key_path: Option<PathBuf> = None;
                    let mut public_path: Option<PathBuf> = None;
                    let mut kind = liven::integrity::SigningKeyKind::default_for_build();
                    let mut i = 3;
                    while i < args.len() {
                        if args[i] == "--classical" {
                            kind = liven::integrity::SigningKeyKind::Ed25519;
                            i += 1;
                        } else if args[i] == "--path" && i + 1 < args.len() {
                            key_path = Some(PathBuf::from(&args[i + 1]));
                            i += 2;
                        } else if args[i] == "--pub" && i + 1 < args.len() {
                            public_path = Some(PathBuf::from(&args[i + 1]));
                            i += 2;
                        } else {
                            i += 1;
                        }
                    }
                    let data_dir = PathBuf::from(&config.storage.data_directory);
                    let path = key_path
                        .or_else(|| {
                            config
                                .integrity
                                .signing_key_path
                                .as_ref()
                                .map(PathBuf::from)
                        })
                        .unwrap_or_else(liven::integrity::default_signing_key_path);
                    let canonical_data = data_dir.canonicalize().unwrap_or(data_dir.clone());
                    let canonical_key = path.canonicalize().unwrap_or(path.clone());
                    if canonical_key.starts_with(&canonical_data) {
                        eprintln!(
                            "error: integrity signing key must be outside the data directory"
                        );
                        exit(1);
                    }
                    match liven::integrity::init_signing_key_with(
                        &path,
                        public_path.as_deref(),
                        kind,
                    ) {
                        Ok((private, public)) => println!(
                            "created {} integrity signing key {} (0600), public {}",
                            match kind {
                                liven::integrity::SigningKeyKind::Hybrid =>
                                    "hybrid Ed25519 + ML-DSA-65",
                                liven::integrity::SigningKeyKind::Ed25519 => "Ed25519",
                            },
                            private.display(),
                            public.display()
                        ),
                        Err(e) => {
                            eprintln!("error: {e}");
                            exit(1);
                        }
                    }
                }
                #[cfg(feature = "pqc")]
                "recovery-init" => {
                    let mut secret_path: Option<PathBuf> = None;
                    let mut public_path: Option<PathBuf> = None;
                    let mut i = 3;
                    while i < args.len() {
                        if args[i] == "--path" && i + 1 < args.len() {
                            secret_path = Some(PathBuf::from(&args[i + 1]));
                            i += 2;
                        } else if args[i] == "--pub" && i + 1 < args.len() {
                            public_path = Some(PathBuf::from(&args[i + 1]));
                            i += 2;
                        } else {
                            i += 1;
                        }
                    }
                    let default_base = liven::crypto::default_manifest_mac_key_path();
                    let secret_path =
                        secret_path.unwrap_or_else(|| default_base.with_file_name("recovery.key"));
                    let public_path =
                        public_path.unwrap_or_else(|| secret_path.with_extension("pub"));
                    let (secret, public) = liven::pqc::HybridRecoverySecret::generate();
                    if let Err(e) = write_private(&secret_path, &secret.to_bytes()[..]) {
                        eprintln!("error: {e}");
                        exit(1);
                    }
                    if let Err(e) = fs::write(&public_path, public.as_bytes()) {
                        eprintln!("error: {e}");
                        exit(1);
                    }
                    println!(
                        "created hybrid recovery key: secret {} (0600), public {}",
                        secret_path.display(),
                        public_path.display()
                    );
                }
                #[cfg(feature = "pqc")]
                "recovery-export" => {
                    let config = load_config(&args)?;
                    let mut recovery_path: Option<PathBuf> = None;
                    let mut out_path: Option<PathBuf> = None;
                    let mut master_path: Option<PathBuf> = None;
                    let mut i = 3;
                    while i < args.len() {
                        match args[i].as_str() {
                            "--recovery" if i + 1 < args.len() => {
                                recovery_path = Some(PathBuf::from(&args[i + 1]));
                                i += 2;
                            }
                            "--out" if i + 1 < args.len() => {
                                out_path = Some(PathBuf::from(&args[i + 1]));
                                i += 2;
                            }
                            "--path" if i + 1 < args.len() => {
                                master_path = Some(PathBuf::from(&args[i + 1]));
                                i += 2;
                            }
                            _ => i += 1,
                        }
                    }
                    let Some(recovery_path) = recovery_path else {
                        eprintln!("error: --recovery <public-key-file> is required");
                        exit(2);
                    };
                    let Some(out_path) = out_path else {
                        eprintln!("error: --out <file> is required");
                        exit(2);
                    };
                    let recovery = match fs::read(&recovery_path)
                        .map_err(|e| e.to_string())
                        .and_then(|b| {
                            liven::pqc::HybridRecoveryPublic::from_bytes(&b)
                                .map_err(|e| e.to_string())
                        }) {
                        Ok(r) => r,
                        Err(e) => {
                            eprintln!("error: {e}");
                            exit(1);
                        }
                    };
                    let key_cfg = liven::crypto::MasterKeyConfig {
                        path: master_path,
                        require_explicit_source: true,
                        ..Default::default()
                    };
                    let (master, _) = match liven::crypto::resolve_master_key(
                        Path::new(&config.storage.data_directory),
                        &key_cfg,
                    ) {
                        Ok(v) => v,
                        Err(e) => {
                            eprintln!("error: {e}");
                            exit(1);
                        }
                    };
                    let blob = match liven::pqc::export_master_key(&master.to_bytes(), &recovery) {
                        Ok(b) => b,
                        Err(e) => {
                            eprintln!("error: {e}");
                            exit(1);
                        }
                    };
                    if let Err(e) = write_private(&out_path, &blob) {
                        eprintln!("error: {e}");
                        exit(1);
                    }
                    println!("wrote recovery export to {}", out_path.display());
                }
                #[cfg(feature = "pqc")]
                "recovery-rewrap" => {
                    let mut old_path: Option<PathBuf> = None;
                    let mut new_public_path: Option<PathBuf> = None;
                    let mut in_path: Option<PathBuf> = None;
                    let mut out_path: Option<PathBuf> = None;
                    let mut i = 3;
                    while i < args.len() {
                        match args[i].as_str() {
                            "--old" if i + 1 < args.len() => {
                                old_path = Some(PathBuf::from(&args[i + 1]));
                                i += 2;
                            }
                            "--new-public" if i + 1 < args.len() => {
                                new_public_path = Some(PathBuf::from(&args[i + 1]));
                                i += 2;
                            }
                            "--in" if i + 1 < args.len() => {
                                in_path = Some(PathBuf::from(&args[i + 1]));
                                i += 2;
                            }
                            "--out" if i + 1 < args.len() => {
                                out_path = Some(PathBuf::from(&args[i + 1]));
                                i += 2;
                            }
                            _ => i += 1,
                        }
                    }
                    let (Some(old_path), Some(new_public_path), Some(in_path), Some(out_path)) =
                        (old_path, new_public_path, in_path, out_path)
                    else {
                        eprintln!(
                            "error: --old <secret> --new-public <file> --in <blob> --out <blob> are required"
                        );
                        exit(2);
                    };
                    let result = (|| -> Result<(), String> {
                        let secret = liven::pqc::HybridRecoverySecret::from_bytes(
                            &fs::read(&old_path).map_err(|e| e.to_string())?,
                        )
                        .map_err(|e| e.to_string())?;
                        let new_public = liven::pqc::HybridRecoveryPublic::from_bytes(
                            &fs::read(&new_public_path).map_err(|e| e.to_string())?,
                        )
                        .map_err(|e| e.to_string())?;
                        let blob = fs::read(&in_path).map_err(|e| e.to_string())?;
                        let rewrapped =
                            liven::pqc::rewrap_recovery_export(&secret, &blob, &new_public)
                                .map_err(|e| e.to_string())?;
                        write_private(&out_path, &rewrapped).map_err(|e| e.to_string())?;
                        println!("rewrapped recovery export into {}", out_path.display());
                        Ok(())
                    })();
                    if let Err(e) = result {
                        eprintln!("error: {e}");
                        exit(1);
                    }
                }
                #[cfg(feature = "pqc")]
                "recovery-import" => {
                    // Disaster recovery: unseal a recovery export with the
                    // offline secret and write it back as the master key.
                    let config = load_config(&args)?;
                    let mut secret_path: Option<PathBuf> = None;
                    let mut in_path: Option<PathBuf> = None;
                    let mut out_path: Option<PathBuf> = config
                        .security
                        .encryption
                        .master_key_path
                        .as_ref()
                        .map(PathBuf::from);
                    let mut i = 3;
                    while i < args.len() {
                        match args[i].as_str() {
                            "--secret" if i + 1 < args.len() => {
                                secret_path = Some(PathBuf::from(&args[i + 1]));
                                i += 2;
                            }
                            "--in" if i + 1 < args.len() => {
                                in_path = Some(PathBuf::from(&args[i + 1]));
                                i += 2;
                            }
                            "--path" if i + 1 < args.len() => {
                                out_path = Some(PathBuf::from(&args[i + 1]));
                                i += 2;
                            }
                            _ => i += 1,
                        }
                    }
                    let (Some(secret_path), Some(in_path)) = (secret_path, in_path) else {
                        eprintln!(
                            "error: --secret <recovery-secret> --in <export> are required [--path <master-key-out>]"
                        );
                        exit(2);
                    };
                    let out_path = out_path.unwrap_or_else(liven::crypto::default_master_key_path);
                    let data_dir = PathBuf::from(&config.storage.data_directory);
                    let result = (|| -> Result<(), String> {
                        if out_path.exists() {
                            return Err(format!(
                                "refusing to overwrite an existing master key at {}",
                                out_path.display()
                            ));
                        }
                        let secret = liven::pqc::HybridRecoverySecret::from_bytes(
                            &fs::read(&secret_path).map_err(|e| e.to_string())?,
                        )
                        .map_err(|e| e.to_string())?;
                        let blob = fs::read(&in_path).map_err(|e| e.to_string())?;
                        let raw = liven::pqc::unseal_master_key(&secret, &blob)
                            .map_err(|e| format!("cannot unseal the export: {e}"))?;
                        let master = liven::crypto::MasterKey::from_bytes(&raw[..])
                            .map_err(|e| e.to_string())?;
                        // Check the key against the data directory's key registry
                        // before writing it. The registry refuses a key that
                        // does not match its recorded fingerprint.
                        if data_dir.join("keys").join("manifest.log").exists() {
                            let provider =
                                Arc::new(liven::crypto::LocalKeyProvider::from_master(&master));
                            liven::crypto::open_with_provider(
                                &data_dir,
                                provider,
                                "recovery import".to_string(),
                            )
                            .map_err(|e| {
                                format!(
                                    "the recovered key does not open {}: {e}",
                                    data_dir.display()
                                )
                            })?;
                            println!(
                                "verified against the key registry in {}",
                                data_dir.display()
                            );
                        } else {
                            println!(
                                "note: {} has no key registry yet; the key was not verified (restore the data first to verify)",
                                data_dir.display()
                            );
                        }
                        master.save(&out_path).map_err(|e| e.to_string())?;
                        println!("wrote master key to {} (0600)", out_path.display());
                        Ok(())
                    })();
                    if let Err(e) = result {
                        eprintln!("error: {e}");
                        exit(1);
                    }
                }
                other => {
                    eprintln!("unknown keys subcommand '{other}'");
                    exit(2);
                }
            }
        }
        #[cfg(feature = "server")]
        "reset-key" => {
            use liven::security::AUTH_SYSTEM_STREAM;
            // Reject invalid auth settings before stopping a server or opening storage.
            let config = load_config(&args)?;
            // Check if server is running
            let running_pid = if is_server_running() {
                read_pid().ok()
            } else {
                None
            };

            if let Some(pid) = running_pid {
                println!(
                    "LIVEN is currently running (PID {}). Stopping it first...",
                    pid
                );

                // Send SIGTERM (termination signal)
                let _ = Command::new("kill")
                    .arg("-15")
                    .arg(pid.to_string())
                    .output();

                // Wait up to 10 seconds for the server to gracefully terminate
                let mut attempts = 0;
                while is_server_running() && attempts < 20 {
                    std::thread::sleep(std::time::Duration::from_millis(500));
                    attempts += 1;
                }

                // If still running, force-terminate (SIGKILL)
                if is_server_running() {
                    println!("LIVEN did not stop gracefully. Attempting force-kill (kill -9)...");
                    let _ = Command::new("kill").arg("-9").arg(pid.to_string()).output();

                    let mut force_attempts = 0;
                    while is_server_running() && force_attempts < 10 {
                        std::thread::sleep(std::time::Duration::from_millis(200));
                        force_attempts += 1;
                    }
                }

                // Clean up pid file
                let _ = fs::remove_file(get_pid_file());
                println!("\x1b[32m✔ LIVEN stopped.\x1b[0m");
            }

            let max_segment_size = config.storage.max_segment_size_mb * 1024 * 1024;

            let raw_key = {
                // Open direct engine (scoped block ensures lock is released before restart)
                let engine = storage::StorageEngine::new(
                    &config.storage.data_directory,
                    max_segment_size as u64,
                )?;

                // 1. Remove all keys by listing keys and appending tombstones
                let keys = engine.list_keys(AUTH_SYSTEM_STREAM);
                for key_id in keys {
                    let _ = engine.append(AUTH_SYSTEM_STREAM, &key_id, DataValue::Null, true);
                }

                // 2. Generate a fresh default root administrative key
                let mut raw_key_bytes = [0u8; 32];
                rand::RngCore::fill_bytes(&mut rand::thread_rng(), &mut raw_key_bytes);
                let generated_key = liven::security::hex_encode(&raw_key_bytes);

                let hash = blake3::hash(generated_key.as_bytes());
                let hash_hex = liven::security::hex_encode(hash.as_bytes());

                let auth_rec = server::AuthKeyRecord {
                    key_id: "default-admin".to_string(),
                    role: "admin".to_string(),
                    auth_key: hash_hex,
                    status: "active".to_string(),
                    allowed_tags: Vec::new(),
                    stream_rules: Vec::new(),
                };

                let json_val = serde_json::to_string(&auth_rec)?;
                engine.append(
                    AUTH_SYSTEM_STREAM,
                    "default-admin",
                    DataValue::String(json_val),
                    false,
                )?;
                generated_key
            };

            println!("\x1b[1;31m");
            println!("########################################################################");
            println!("#                      LIVENDB ROOT KEY RESET SUCCESS                  #");
            println!("########################################################################");
            println!("\x1b[0m");
            println!("  A FRESH DEFAULT ROOT ADMINISTRATIVE AUTH KEY HAS BEEN GENERATED:");
            println!();
            println!("    \x1b[1;33m{}\x1b[0m", raw_key);
            println!();
            println!("  Please save this key securely! It will never be shown again.");
            println!("\x1b[1;31m");
            println!("########################################################################");
            println!("\x1b[0m");

            if running_pid.is_some() {
                println!("Restarting LIVEN server in background...");
                let current_exe = env::current_exe()?;
                let mut cmd = Command::new(current_exe);
                cmd.arg("start");
                if let Some(path) = configured_path() {
                    cmd.arg("--config").arg(path);
                }
                cmd.stdout(std::process::Stdio::null());
                cmd.stderr(std::process::Stdio::null());
                cmd.spawn()?;

                // Give it a brief moment to boot and write its PID
                std::thread::sleep(std::time::Duration::from_millis(1500));
                if is_server_running() {
                    if let Ok(new_pid) = read_pid() {
                        println!(
                            "\x1b[32m✔ LIVEN has been restarted successfully in the background (PID {}).\x1b[0m",
                            new_pid
                        );
                    } else {
                        println!(
                            "\x1b[32m✔ LIVEN has been restarted successfully in the background.\x1b[0m"
                        );
                    }
                } else {
                    println!(
                        "\x1b[33m⚠ LIVEN was spawned but hasn't started yet. Please run `liven start` manually if it failed.\x1b[0m"
                    );
                }
            }
        }
        #[cfg(not(feature = "server"))]
        "reset-key" => {
            println!(
                "This command requires the 'server' feature.\nRecompile with: cargo build --features server"
            );
            exit(1);
        }
        "backup" => {
            let config = load_config(&args)?;
            let mut target: Option<PathBuf> = None;
            let mut name: Option<String> = None;
            let mut auth_key: Option<String> = None;
            let mut i = 2;
            while i < args.len() {
                let arg = args[i].as_str();
                let next = args.get(i + 1).cloned();
                match arg {
                    "--to" if next.is_some() => {
                        target = next.map(PathBuf::from);
                        i += 2;
                    }
                    "--name" if next.is_some() => {
                        name = next;
                        i += 2;
                    }
                    "--auth-key" | "-k" if next.is_some() => {
                        auth_key = next;
                        i += 2;
                    }
                    _ => {
                        if let Some(v) = arg.strip_prefix("--to=") {
                            target = Some(PathBuf::from(v));
                        } else if let Some(v) = arg.strip_prefix("--name=") {
                            name = Some(v.to_string());
                        }
                        i += 1;
                    }
                }
            }
            let usage = "usage: liven backup --name <name> [--auth-key <key>]   (into backup.root/<name>; online if the server is running)\n       liven backup --to <dir>                            (offline only)";
            match (name, target) {
                (Some(name), None) => {
                    if is_server_running() {
                        // Online: the running server writes the backup under
                        // its configured root. Requires an admin key.
                        let db_addr = format!("{}:{}", config.server.host, config.server.db_port);
                        let addr = match &auth_key {
                            Some(key) => format!("{db_addr}?auth_key={key}"),
                            None => db_addr,
                        };
                        let mut client = liven::client::LivenClient::connect_with_auth_mode(
                            &addr,
                            "liven-cli-backup",
                            &config.security.mode,
                        )
                        .await
                        .map_err(|e| format!("connect to the running server: {e}"))?;
                        let query = liven::types::Query::Backup { name }.to_dsl_string();
                        let records = client
                            .query(&query)
                            .await
                            .map_err(|e| format!("online backup failed: {e}"))?;
                        for record in records {
                            if let DataValue::String(report) = record.value {
                                println!("Backup complete (online): {report}");
                            }
                        }
                    } else {
                        let engine =
                            build_storage_options(&config, storage::RecoveryMode::Default, false)?
                                .open()?;
                        let report = engine.backup_named(&name)?;
                        print_backup_report(&report);
                    }
                }
                (None, Some(target)) => {
                    // The CLI opens the data directory directly (its locks are
                    // process-local), so this mode needs the server stopped.
                    if is_server_running() {
                        return Err(
                            "the server is running: use `liven backup --name <name>` for an online backup into backup.root, or stop the server to back up to an arbitrary --to directory"
                                .into(),
                        );
                    }
                    let engine =
                        build_storage_options(&config, storage::RecoveryMode::Default, false)?
                            .open()?;
                    let report =
                        engine.backup_to(&target, liven::backup::BackupOptions::default())?;
                    print_backup_report(&report);
                }
                _ => {
                    eprintln!("{usage}");
                    exit(2);
                }
            }
        }
        "shred-tenant" => {
            let config = load_config(&args)?;
            let mut tenant: Option<String> = None;
            let mut auth_key: Option<String> = None;
            let mut confirmed = false;
            let mut i = 2;
            while i < args.len() {
                let arg = args[i].as_str();
                let next = args.get(i + 1).cloned();
                match arg {
                    "--auth-key" | "-k" if next.is_some() => {
                        auth_key = next;
                        i += 2;
                    }
                    "--config" if next.is_some() => i += 2,
                    "--yes" => {
                        confirmed = true;
                        i += 1;
                    }
                    _ if !arg.starts_with('-') && tenant.is_none() => {
                        tenant = Some(arg.to_string());
                        i += 1;
                    }
                    _ => i += 1,
                }
            }
            let usage =
                "usage: liven shred-tenant <tenant> --yes [--auth-key <key>] [--config <path>]";
            let Some(tenant) = tenant else {
                eprintln!("{usage}");
                exit(2);
            };
            if !confirmed {
                eprintln!(
                    "shred-tenant destroys every encryption key of tenant '{tenant}' and purges its data. This cannot be undone.\nRe-run with --yes to confirm.\n{usage}"
                );
                exit(2);
            }
            if is_server_running() {
                let db_addr = format!("{}:{}", config.server.host, config.server.db_port);
                let addr = match &auth_key {
                    Some(key) => format!("{db_addr}?auth_key={key}"),
                    None => db_addr,
                };
                let mut client = liven::client::LivenClient::connect_with_auth_mode(
                    &addr,
                    "liven-cli-shred",
                    &config.security.mode,
                )
                .await
                .map_err(|e| format!("connect to the running server: {e}"))?;
                let query = liven::types::Query::ShredTenant {
                    tenant: tenant.clone(),
                }
                .to_dsl_string();
                client
                    .query(&query)
                    .await
                    .map_err(|e| format!("shred failed: {e}"))?;
            } else {
                let engine = build_storage_options(&config, storage::RecoveryMode::Default, false)?
                    .open()?;
                engine.shred_tenant(&tenant)?;
            }
            println!("Tenant '{tenant}' shredded: its keys are destroyed and its data purged.");
        }
        "restore" => {
            let mut from: Option<PathBuf> = None;
            let mut to: Option<PathBuf> = None;
            let mut verify_only = false;
            let mut allow_untrusted = false;
            let mut trusted_paths: Vec<PathBuf> = Vec::new();
            let mut shred_ledgers: Vec<PathBuf> = Vec::new();
            let mut i = 2;
            while i < args.len() {
                let arg = args[i].as_str();
                let next = args.get(i + 1).cloned();
                match arg {
                    "--from" if next.is_some() => {
                        from = next.map(PathBuf::from);
                        i += 2;
                    }
                    "--to" if next.is_some() => {
                        to = next.map(PathBuf::from);
                        i += 2;
                    }
                    "--trusted-key" if next.is_some() => {
                        trusted_paths.extend(next.map(PathBuf::from));
                        i += 2;
                    }
                    "--shred-ledger" if next.is_some() => {
                        shred_ledgers.extend(next.map(PathBuf::from));
                        i += 2;
                    }
                    "--verify-only" => {
                        verify_only = true;
                        i += 1;
                    }
                    "--allow-untrusted" => {
                        allow_untrusted = true;
                        i += 1;
                    }
                    _ => i += 1,
                }
            }
            let usage = "usage: liven restore --from <backups/ID.manifest> --to <new-dir> [--trusted-key <file.pub>]... [--shred-ledger <file>]... [--verify-only] [--allow-untrusted] [--config <path>]";
            let (Some(from), Some(to)) = (from, to) else {
                eprintln!("{usage}");
                exit(2);
            };
            // A config is optional for restore; an explicit --config must load.
            let config = if config_path_from_args(&args).is_some() {
                Some(load_config(&args)?)
            } else {
                load_config(&args).ok()
            };
            let mut options = liven::restore::RestoreOptions {
                verify_only,
                operator: Some(format!(
                    "liven restore ({})",
                    env::var("USER").unwrap_or_else(|_| "unknown".into())
                )),
                shred_ledgers,
                ..Default::default()
            };
            for path in &trusted_paths {
                options
                    .trust
                    .trusted_keys
                    .push(liven::backup::load_trusted_key(path)?);
            }
            let tamper_level = config.as_ref().is_some_and(|c| {
                c.integrity_options()
                    .map(|o| o.level == liven::integrity::IntegrityLevel::TamperEvidence)
                    .unwrap_or(false)
            });
            if tamper_level && trusted_paths.is_empty() && !allow_untrusted {
                return Err(
                    "integrity.level = tamper: pin the expected signer with --trusted-key <file.pub> (or pass --allow-untrusted to restore without checking who signed the backup)"
                        .into(),
                );
            }
            options.trust.require_trusted_signature = !trusted_paths.is_empty();
            if let Some(config) = &config {
                options.integrity = Some(config.integrity_options()?);
                #[cfg(feature = "crypto")]
                {
                    let mode =
                        liven::cipher::EncryptionMode::parse(&config.effective_encryption_mode())
                            .unwrap_or(liven::cipher::EncryptionMode::Off);
                    if mode != liven::cipher::EncryptionMode::Off {
                        let config = config.clone();
                        options.cipher = Some(Arc::new(move |dir: &Path| {
                            open_configured_cipher(&config, &dir.to_string_lossy())
                                .map_err(liven::error::LivenError::Config)
                        }));
                    }
                }
            }
            let report = liven::restore::restore_backup(&from, &to, &options)?;
            if report.verified_only {
                println!("Backup verified (nothing installed): {}", report.backup_id);
            } else {
                println!("Restore complete: {}", report.backup_id);
                println!("  destination:     {}", to.display());
            }
            println!("  cut seq:         {}", report.cut_seq);
            println!("  segments:        {}", report.segments);
            println!("  bytes:           {}", report.bytes);
            match report.signer_key {
                Some(key) => println!(
                    "  signed by:       key {} ({})",
                    liven::security::hex_encode(&key),
                    if report.signer_trusted {
                        "pinned"
                    } else {
                        "NOT pinned"
                    }
                ),
                None => println!("  signed by:       (unsigned)"),
            }
            if report.shred_ledgers.is_empty() {
                println!("  shred ledger:    none found");
            } else {
                for path in &report.shred_ledgers {
                    println!("  shred ledger:    {}", path.display());
                }
            }
            if !report.shredded_tenants.is_empty() {
                println!(
                    "  kept shredded:   {} (shredded after this backup was taken)",
                    report.shredded_tenants.join(", ")
                );
            }
        }
        #[cfg(feature = "server")]
        "start" => {
            let is_repair = args.contains(&"--repair".to_string());
            let is_strict = args.contains(&"--strict-recovery".to_string());
            let run_ui = !args.contains(&"--no-ui".to_string());

            // --repair is an offline maintenance operation — no server starts.
            if is_repair {
                let config = load_config(&args)?;
                let data_directory = &config.storage.data_directory;
                let max_segment_size = config.storage.max_segment_size_mb * 1024 * 1024;

                println!("Running repair on data directory: {}", data_directory);

                let encryption_mode =
                    liven::cipher::EncryptionMode::parse(&config.effective_encryption_mode())
                        .unwrap_or(liven::cipher::EncryptionMode::Off);
                #[cfg_attr(not(feature = "crypto"), allow(unused_mut))]
                let mut cipher: Option<Arc<dyn liven::cipher::Cipher>> = None;
                if encryption_mode != liven::cipher::EncryptionMode::Off {
                    #[cfg(feature = "crypto")]
                    {
                        // Same key-source rules as `start` (local master key or Vault).
                        cipher = Some(open_configured_cipher(&config, data_directory)?);
                    }
                    #[cfg(not(feature = "crypto"))]
                    {
                        return Err(
                            "security.encryption.mode requires a build with the 'crypto' feature"
                                .into(),
                        );
                    }
                }

                let integrity_options = config
                    .integrity_options()
                    .map_err(|e| format!("integrity: {e}"))?;
                let report = storage::StorageEngine::repair_with_options(
                    data_directory,
                    max_segment_size as u64,
                    storage::RepairOptions {
                        recovery_mode: storage::RecoveryMode::Repair,
                        cipher,
                        accept_stale_risk: args.contains(&"--accept-stale-risk".to_string()),
                        encrypt_metadata: config.security.encryption.encrypt_metadata,
                        integrity: integrity_options,
                    },
                )?;

                println!("\n=== Repair Report ===");
                if report.had_issues {
                    println!("Issues found and handled:");
                    for (seg_id, offset, discarded) in &report.truncated_segments {
                        println!(
                            "  Segment {} truncated at offset {} ({} bytes discarded)",
                            seg_id, offset, discarded
                        );
                    }
                    for (seg_id, offset, keys) in &report.skipped_segments {
                        println!(
                            "  Segment {} skipped (corrupted at offset {}, ~{} keys affected)",
                            seg_id, offset, keys
                        );
                    }
                    for (key, seg_id, offset) in &report.dropped_keys {
                        println!(
                            "  Key '{}' dropped (newest frame at segment {} offset {})",
                            key, seg_id, offset
                        );
                    }
                    for backup in &report.repair_backups {
                        println!("  Backup written: {}", backup.display());
                    }
                    for backup in &report.torn_backups {
                        println!("  Torn-tail backup: {}", backup.display());
                    }
                    if report.salvaged_frames > 0 {
                        println!(
                            "  Salvaged {} frame(s) into {} segment(s)",
                            report.salvaged_frames,
                            report.salvage_segments.len()
                        );
                    }
                    for (segment_id, offset) in &report.stale_risk_frames {
                        println!(
                            "  STALE RISK: truncated unidentifiable encrypted-metadata frame at segment {} offset {} (accepted via --accept-stale-risk)",
                            segment_id, offset
                        );
                    }
                } else {
                    println!("No issues found — all segments are intact.");
                }
                println!("Repair complete.");
                exit(0);
            }

            let (config, generated_auth_key_path) = load_config_with_metadata(&args)?;
            // Validate configuration and security requirements before creating
            // any directory, key, or integrity bootstrap state.
            config
                .validate_server()
                .map_err(|e| format!("configuration error: {e}"))?;
            // A fresh database cannot already contain an administrator. Existing
            // databases are checked after recovery, not by the presence of a key file.
            if config.security.mode == "auth_key"
                && config.security.master_key.is_none()
                && !config.security.allow_auth_generation()
                && !liven::config::database_has_state(Path::new(&config.storage.data_directory))
            {
                return Err("security.auth_key.allow_local_auto_generation = false: provision LIVEN_SECURITY_MASTER_KEY or a local liven.key before starting a new database".into());
            }

            // Check if already running
            if is_server_running()
                && let Ok(pid) = read_pid()
            {
                println!(
                    "\x1b[31mError: LIVEN is already running with PID {}\x1b[0m",
                    pid
                );
                exit(1);
            }

            info!("Starting LIVEN Server...");

            // The engine creates and fsyncs the data directory before the
            // first segment is acknowledged.
            let data_directory = &config.storage.data_directory;
            if let Some(warning) = liven::config::legacy_data_dir_warning(
                Path::new(data_directory),
                Path::new("/data"),
            ) {
                warn!("{}", warning);
            }

            // Restrictive filesystem permissions are part of the server's
            // security baseline. Production refuses, development warns.
            let mut key_paths = vec![Path::new(data_directory).join("liven.key")];
            if let Some(p) = &config.security.encryption.master_key_path {
                key_paths.push(PathBuf::from(p));
            }
            if let Some(vault) = &config.security.encryption.vault {
                if let Some(p) = &vault.manifest_mac_key_path {
                    key_paths.push(PathBuf::from(p));
                }
                if let Some(p) = &vault.token_file {
                    key_paths.push(PathBuf::from(p));
                }
            }
            let allow_insecure = std::env::var("LIVEN_ALLOW_INSECURE").as_deref() == Ok("1");
            let production = config.server.environment == "production";
            for issue in liven::security::inspect_permissions(Path::new(data_directory), &key_paths)
            {
                if production && !allow_insecure {
                    eprintln!("refusing to start: {}", issue.message);
                    exit(1);
                }
                warn!("{}", issue.message);
            }

            // Initialize StorageEngine with threshold from config
            let recovery_mode = if is_strict {
                storage::RecoveryMode::Strict
            } else {
                storage::RecoveryMode::Default
            };
            // Pass the configured limits into construction so *recovery* honours
            // them; otherwise a DB with >32 streams or a >16 MB index fails to open.
            let mut engine = build_storage_options(&config, recovery_mode, true)?.open()?;

            // Opening storage creates the directory even when bootstrap does
            // not write a local key. Publish the PID only after taking the lock.
            let current_pid = std::process::id();
            fs::write(get_pid_file(), current_pid.to_string())?;
            info!(
                "Registered process PID {} under {}",
                current_pid,
                get_pid_file()
            );

            // Setup a clean deletion of the PID file on exit
            let _pid_cleanup = PidCleanup;

            // max_scan_results is a query-time limit, not a recovery limit.
            engine.set_max_scan_results(config.limits.max_scan_results);
            engine.set_index_high_water_percent(config.limits.index_high_water_percent);
            engine
                .set_default_retention(config.retention.default_max_age_secs.saturating_mul(1000));
            for (stream, secs) in &config.retention.streams {
                engine.set_stream_retention(stream, Some(secs.saturating_mul(1000)));
            }

            let engine = Arc::new(engine);

            // Start embedded Axum web servers
            server::run_server_with_generated_auth_key(
                engine,
                config,
                run_ui,
                generated_auth_key_path,
            )
            .await?;
        }
        #[cfg(not(feature = "server"))]
        "start" => {
            println!(
                "This command requires the 'server' feature.\nRecompile with: cargo build --features server"
            );
            exit(1);
        }
        "stop" => {
            if !Path::new(&get_pid_file()).exists() {
                println!(
                    "\x1b[33mLIVEN is not running (no PID file found at {}).\x1b[0m",
                    get_pid_file()
                );
                exit(0);
            }

            let pid_str = fs::read_to_string(get_pid_file())?;
            let pid = pid_str
                .trim()
                .parse::<u32>()
                .map_err(|e| format!("Invalid PID file: {}", e))?;

            println!("Sending termination signal to LIVEN (PID {})...", pid);

            // Use 'kill' command to terminate the process
            let output = Command::new("kill")
                .arg("-15") // SIGTERM
                .arg(pid.to_string())
                .output();

            match output {
                Ok(out) if out.status.success() => {
                    println!(
                        "\x1b[32m✔ LIVEN (PID {}) has been successfully terminated.\x1b[0m",
                        pid
                    );
                    let _ = fs::remove_file(get_pid_file());
                }
                _ => {
                    // Try force-kill if SIGTERM failed or returned error
                    println!("SIGTERM failed. Attempting SIGKILL (kill -9)...");
                    let force_output = Command::new("kill")
                        .arg("-9") // SIGKILL
                        .arg(pid.to_string())
                        .output();

                    if force_output.is_ok() && force_output.unwrap().status.success() {
                        println!(
                            "\x1b[32m✔ LIVEN (PID {}) has been force-terminated.\x1b[0m",
                            pid
                        );
                    } else {
                        println!(
                            "\x1b[31m❌ Failed to stop process {}. It may have already exited.\x1b[0m",
                            pid
                        );
                    }
                    let _ = fs::remove_file(get_pid_file());
                }
            }
        }
        "status" => {
            if is_server_running() {
                if let Ok(pid) = read_pid() {
                    println!("\x1b[32m● LIVEN is running (PID: {})\x1b[0m", pid);
                    let (host, db_p, web_p) = match liven::config::AppConfig::load() {
                        Ok(cfg) => (cfg.server.host, cfg.server.db_port, cfg.server.webui_port),
                        Err(_) => ("127.0.0.1".to_string(), 43121, 43120),
                    };
                    println!("  Engine Host: {}", host);
                    println!("  Database Port: {}", db_p);
                    println!("  Web UI Port: {}", web_p);

                    // Read and display status file if available
                    let status_file = format!("{}/liven.status", get_data_dir());
                    if let Ok(status_content) = fs::read_to_string(status_file) {
                        for line in status_content.lines() {
                            if let Some((key, value)) = line.split_once('=') {
                                match key {
                                    "connections" => println!("  Active Connections: {}", value),
                                    "subscribers" => println!("  Broadcast Subscribers: {}", value),
                                    _ => {}
                                }
                            }
                        }
                    }

                    if let Ok(meta) = fs::metadata(get_pid_file())
                        && let Ok(modified) = meta.modified()
                        && let Ok(duration) = modified.elapsed()
                    {
                        println!("  Uptime: {}s", duration.as_secs());
                    }
                }
            } else if Path::new(&get_pid_file()).exists() {
                println!(
                    "\x1b[33m● LIVEN status: Stale PID file found (process is not active).\x1b[0m"
                );
                let _ = fs::remove_file(get_pid_file());
            } else {
                println!("\x1b[37m● LIVEN is stopped.\x1b[0m");
            }
        }
        "list" => {
            let mut auth_key: Option<String> = None;
            let mut idx = 2;
            while idx < args.len() {
                match args[idx].as_str() {
                    "--auth-key" | "-k" => {
                        if idx + 1 < args.len() {
                            auth_key = Some(args[idx + 1].clone());
                            idx += 2;
                        } else {
                            println!("\x1b[31m❌ Error: --auth-key requires a value.\x1b[0m");
                            exit(1);
                        }
                    }
                    _ => {
                        idx += 1;
                    }
                }
            }

            let config = match liven::config::AppConfig::load() {
                Ok(c) => c,
                Err(e) => {
                    println!("\x1b[31m❌ Failed to load configuration: {}\x1b[0m", e);
                    exit(1);
                }
            };
            let db_addr = format!("{}:{}", config.server.host, config.server.db_port);

            let streams = if is_server_running() {
                let mut client = if let Some(ref key) = auth_key {
                    let full_addr = format!("{}?auth_key={}", db_addr, key);
                    match liven::client::LivenClient::connect_with_auth_mode(
                        &full_addr,
                        "default_client",
                        &config.security.mode,
                    )
                    .await
                    {
                        Ok(c) => c,
                        Err(e) => {
                            println!("\x1b[31m❌ Connection failed: {}\x1b[0m", e);
                            exit(1);
                        }
                    }
                } else {
                    match liven::client::LivenClient::connect_with_auth_mode(
                        &db_addr,
                        "default_client",
                        &config.security.mode,
                    )
                    .await
                    {
                        Ok(c) => c,
                        Err(e) => {
                            println!("\x1b[31m❌ Connection failed: {}\x1b[0m", e);
                            exit(1);
                        }
                    }
                };
                match client.query("streams()").await {
                    Ok(records) => records
                        .into_iter()
                        .map(|r| match r.value {
                            DataValue::String(s) => s,
                            _ => r.key.to_string(),
                        })
                        .collect::<Vec<_>>(),
                    Err(e) => {
                        println!("\x1b[31m❌ Query failed: {}\x1b[0m", e);
                        exit(1);
                    }
                }
            } else {
                let max_segment_size = config.storage.max_segment_size_mb * 1024 * 1024;
                let engine = storage::StorageEngine::new(get_data_dir(), max_segment_size as u64)?;
                engine.list_streams()
            };

            if streams.is_empty() {
                println!("\x1b[33mNo streams found.\x1b[0m");
            } else {
                println!("\x1b[36mAvailable Streams:\x1b[0m");
                for stream in streams {
                    println!("  \x1b[32m- {}\x1b[0m", stream);
                }
            }
        }
        "tail" => {
            let mut stream_name: Option<String> = None;
            let mut format = "text".to_string();
            let mut auth_key: Option<String> = None;
            let mut after_sequence: Option<u64> = None;

            let mut idx = 2;
            while idx < args.len() {
                match args[idx].as_str() {
                    "--format" | "-f" => {
                        if idx + 1 < args.len() {
                            format = args[idx + 1].to_lowercase();
                            idx += 2;
                        } else {
                            println!(
                                "\x1b[31m❌ Error: --format requires 'text' or 'json'.\x1b[0m"
                            );
                            exit(1);
                        }
                    }
                    "--after" => {
                        if idx + 1 < args.len() {
                            match args[idx + 1].parse::<u64>() {
                                Ok(sequence) => {
                                    after_sequence = Some(sequence);
                                    idx += 2;
                                }
                                Err(_) => {
                                    println!(
                                        "\x1b[31m❌ Error: --after requires a non-negative sequence id.\x1b[0m"
                                    );
                                    exit(1);
                                }
                            }
                        } else {
                            println!("\x1b[31m❌ Error: --after requires a sequence id.\x1b[0m");
                            exit(1);
                        }
                    }
                    "--auth-key" | "-k" => {
                        if idx + 1 < args.len() {
                            auth_key = Some(args[idx + 1].clone());
                            idx += 2;
                        } else {
                            println!("\x1b[31m❌ Error: --auth-key requires a value.\x1b[0m");
                            exit(1);
                        }
                    }
                    val => {
                        if stream_name.is_none() && !val.starts_with('-') {
                            stream_name = Some(val.to_string());
                            idx += 1;
                        } else {
                            idx += 1;
                        }
                    }
                }
            }

            let stream_name = match stream_name {
                Some(name) => name,
                None => {
                    println!(
                        "\x1b[31m❌ Error: Missing stream name. Usage: liven tail <stream_name> [--format <text|json>] [--after <sequence>] [--auth-key <value>]\x1b[0m"
                    );
                    exit(1);
                }
            };

            if format != "text" && format != "json" {
                println!(
                    "\x1b[31m❌ Error: Invalid format '{}'. Choose 'text' or 'json'.\x1b[0m",
                    format
                );
                exit(1);
            }

            let config = match liven::config::AppConfig::load() {
                Ok(c) => c,
                Err(e) => {
                    println!("\x1b[31m❌ Failed to load configuration: {}\x1b[0m", e);
                    exit(1);
                }
            };
            let db_addr = format!("{}:{}", config.server.host, config.server.db_port);
            println!(
                "Connecting to liven://{} and tailing stream '{}' in {} format...",
                db_addr, stream_name, format
            );
            let client = if let Some(ref key) = auth_key {
                let full_addr = format!("{}?auth_key={}", db_addr, key);
                match liven::client::LivenClient::connect_with_auth_mode(
                    &full_addr,
                    "default_client",
                    &config.security.mode,
                )
                .await
                {
                    Ok(c) => c,
                    Err(e) => {
                        println!("\x1b[31m❌ Connection failed: {}\x1b[0m", e);
                        exit(1);
                    }
                }
            } else {
                match liven::client::LivenClient::connect_with_auth_mode(
                    &db_addr,
                    "default_client",
                    &config.security.mode,
                )
                .await
                {
                    Ok(c) => c,
                    Err(e) => {
                        println!("\x1b[31m❌ Connection failed: {}\x1b[0m", e);
                        exit(1);
                    }
                }
            };
            let result = match after_sequence {
                Some(sequence) => {
                    client
                        .tail_stream_after(&stream_name, &format, sequence)
                        .await
                }
                None => client.tail_stream(&stream_name, &format).await,
            };
            if let Err(e) = result {
                println!("\x1b[31m❌ Stream tail error: {}\x1b[0m", e);
                exit(1);
            }
        }
        #[cfg(feature = "tui")]
        "vibe" => {
            let mut auth_key: Option<String> = None;
            let mut idx = 2;
            while idx < args.len() {
                match args[idx].as_str() {
                    "--auth-key" | "-k" => {
                        if idx + 1 < args.len() {
                            auth_key = Some(args[idx + 1].clone());
                            idx += 2;
                        } else {
                            println!("\x1b[31m❌ Error: --auth-key requires a value.\x1b[0m");
                            exit(1);
                        }
                    }
                    _ => {
                        idx += 1;
                    }
                }
            }
            crate::tui::run_shell(auth_key).await?;
        }
        #[cfg(not(feature = "tui"))]
        "vibe" => {
            println!(
                "This command requires the 'tui' feature.\nRecompile with: cargo build --features tui"
            );
            exit(1);
        }
        "import" => {
            let mut file_path: Option<String> = None;
            let mut dry_run = false;
            let mut auth_key: Option<String> = None;

            let mut idx = 2;
            while idx < args.len() {
                match args[idx].as_str() {
                    "--path" => {
                        if idx + 1 < args.len() {
                            file_path = Some(args[idx + 1].clone());
                            idx += 2;
                        } else {
                            println!("\x1b[31m❌ Error: --path requires a file path.\x1b[0m");
                            exit(1);
                        }
                    }
                    "--dry-run" => {
                        dry_run = true;
                        idx += 1;
                    }
                    "--auth-key" | "-k" => {
                        if idx + 1 < args.len() {
                            auth_key = Some(args[idx + 1].clone());
                            idx += 2;
                        } else {
                            println!("\x1b[31m❌ Error: --auth-key requires a value.\x1b[0m");
                            exit(1);
                        }
                    }
                    _ => {
                        idx += 1;
                    }
                }
            }

            let file_path = file_path.unwrap_or_else(|| {
                println!("\x1b[31m❌ Error: Missing required --path <path> option.\x1b[0m");
                exit(1);
            });

            if !Path::new(&file_path).exists() {
                println!(
                    "\x1b[31m❌ Error: File '{}' does not exist.\x1b[0m",
                    file_path
                );
                exit(1);
            }

            let config = match liven::config::AppConfig::load() {
                Ok(c) => c,
                Err(e) => {
                    println!("\x1b[31m❌ Failed to load configuration: {}\x1b[0m", e);
                    exit(1);
                }
            };
            #[cfg_attr(not(feature = "crypto"), allow(unused_variables))]
            let import_mode =
                liven::cipher::EncryptionMode::parse(&config.effective_encryption_mode())
                    .unwrap_or(liven::cipher::EncryptionMode::Off);
            #[cfg(feature = "crypto")]
            let import_cipher: Option<Arc<dyn liven::cipher::Cipher>> =
                if import_mode == liven::cipher::EncryptionMode::Off {
                    None
                } else {
                    match open_configured_cipher(&config, &config.storage.data_directory) {
                        Ok(c) => Some(c),
                        Err(e) => {
                            println!("\x1b[31m❌ Encryption key error: {}\x1b[0m", e);
                            exit(1);
                        }
                    }
                };
            #[cfg(not(feature = "crypto"))]
            let import_cipher: Option<std::sync::Arc<dyn liven::cipher::Cipher>> = None;
            let db_addr = format!("{}:{}", config.server.host, config.server.db_port);
            let mut client = if let Some(key) = auth_key {
                let full_addr = format!("{}?auth_key={}", db_addr, key);
                match liven::client::LivenClient::connect_with_auth_mode(
                    &full_addr,
                    "default_client",
                    &config.security.mode,
                )
                .await
                {
                    Ok(c) => c,
                    Err(e) => {
                        println!("\x1b[31m❌ Connection failed: {}\x1b[0m", e);
                        exit(1);
                    }
                }
            } else {
                match liven::client::LivenClient::connect_with_auth_mode(
                    &db_addr,
                    "default_client",
                    &config.security.mode,
                )
                .await
                {
                    Ok(c) => c,
                    Err(e) => {
                        println!("\x1b[31m❌ Connection failed: {}\x1b[0m", e);
                        exit(1);
                    }
                }
            };

            // Determine file format from extension
            let path_obj = Path::new(&file_path);
            let format = path_obj
                .extension()
                .and_then(|ext| ext.to_str())
                .map(|ext| ext.to_lowercase())
                .unwrap_or_else(|| {
                    println!("\x1b[31m❌ Error: Cannot determine format from file extension. Use .jsonl or .liven\x1b[0m");
                    exit(1);
                });

            if format != "jsonl" && format != "liven" {
                println!(
                    "\x1b[31m❌ Error: Unsupported file format '{}'. Use .jsonl or .liven\x1b[0m",
                    format
                );
                exit(1);
            }

            println!(
                "Importing from '{}' (format: {}){}",
                file_path,
                format,
                if dry_run { " — DRY RUN" } else { "" }
            );

            if format == "jsonl" {
                // Validate the file first
                let validation =
                    match liven::import_export::validate_jsonl_file(Path::new(&file_path)) {
                        Ok(report) => report,
                        Err(e) => {
                            println!("\x1b[31m❌ Validation failed: {}\x1b[0m", e);
                            exit(1);
                        }
                    };

                println!("\nValidation results:");
                println!("  Records found: {}", validation.record_count);
                println!("  Streams referenced: {}", validation.streams.join(", "));

                // Check for stream conflicts
                let conflicts = match liven::import_export::check_stream_conflicts(
                    &mut client,
                    &validation.streams,
                )
                .await
                {
                    Ok(conflicts) => conflicts,
                    Err(e) => {
                        println!("\x1b[31m❌ Stream conflict check failed: {}\x1b[0m", e);
                        exit(1);
                    }
                };

                if !conflicts.is_empty() {
                    println!("\n\x1b[31m❌ Stream conflicts detected:\x1b[0m");
                    for stream in &conflicts {
                        println!("  ✗ {}: EXISTS with data", stream);
                    }
                    println!("\nTo resolve conflicts:");
                    for stream in &conflicts {
                        println!(
                            "  - Drop stream '{}': liven query \"drop('{}')\"",
                            stream, stream
                        );
                        println!(
                            "  - Export existing: liven export --path {}_backup.jsonl --stream {}",
                            stream, stream
                        );
                    }
                    println!("  - Or remove records from file and retry");
                    exit(1);
                }

                if dry_run {
                    println!(
                        "\n\x1b[32m✔ Dry run completed successfully. No data was written.\x1b[0m"
                    );
                    println!("\nTo perform the actual import, run:");
                    println!("  liven import --path {}", file_path);
                    exit(0);
                }

                // Perform the actual import
                match liven::import_export::import_jsonl_file(
                    &mut client,
                    Path::new(&file_path),
                    import_cipher.as_deref(),
                )
                .await
                {
                    Ok(stats) => {
                        println!(
                            "\n\x1b[32m✔ Successfully imported {} records.\x1b[0m",
                            stats.imported_count
                        );
                        if stats.skipped_count > 0 {
                            println!("  Skipped: {}", stats.skipped_count);
                        }
                    }
                    Err(e) => {
                        println!("\x1b[31m❌ Import failed: {}\x1b[0m", e);
                        exit(1);
                    }
                }
            } else {
                // binary format
                if dry_run {
                    println!(
                        "\x1b[32m✔ Dry run completed successfully. No data was written.\x1b[0m"
                    );
                    println!("\nTo perform the actual import, run:");
                    println!("  liven import --path {}", file_path);
                    exit(0);
                }

                match liven::import_export::import_binary_file(
                    &mut client,
                    Path::new(&file_path),
                    import_cipher.as_deref(),
                )
                .await
                {
                    Ok(stats) => {
                        println!(
                            "\n\x1b[32m✔ Successfully imported {} records.\x1b[0m",
                            stats.imported_count
                        );
                        if stats.skipped_count > 0 {
                            println!("  Skipped: {}", stats.skipped_count);
                        }
                    }
                    Err(e) => {
                        println!("\x1b[31m❌ Import failed: {}\x1b[0m", e);
                        exit(1);
                    }
                }
            }
        }
        "export" => {
            let mut stream_name: Option<String> = None;
            let mut file_path: Option<String> = None;
            let mut all_streams = false;
            let mut auth_key: Option<String> = None;

            let mut idx = 2;
            while idx < args.len() {
                match args[idx].as_str() {
                    "--stream" => {
                        if idx + 1 < args.len() {
                            stream_name = Some(args[idx + 1].clone());
                            idx += 2;
                        } else {
                            println!("\x1b[31m❌ Error: --stream requires a stream name.\x1b[0m");
                            exit(1);
                        }
                    }
                    "--path" => {
                        if idx + 1 < args.len() {
                            file_path = Some(args[idx + 1].clone());
                            idx += 2;
                        } else {
                            println!("\x1b[31m❌ Error: --path requires a file path.\x1b[0m");
                            exit(1);
                        }
                    }
                    "--all" => {
                        all_streams = true;
                        idx += 1;
                    }
                    "--auth-key" | "-k" => {
                        if idx + 1 < args.len() {
                            auth_key = Some(args[idx + 1].clone());
                            idx += 2;
                        } else {
                            println!("\x1b[31m❌ Error: --auth-key requires a value.\x1b[0m");
                            exit(1);
                        }
                    }
                    _ => {
                        idx += 1;
                    }
                }
            }

            if stream_name.is_none() && !all_streams {
                println!("\x1b[31m❌ Error: Must specify either --stream <name> or --all.\x1b[0m");
                exit(1);
            }

            if stream_name.is_some() && all_streams {
                println!("\x1b[31m❌ Error: Cannot specify both --stream and --all.\x1b[0m");
                exit(1);
            }

            let config = match liven::config::AppConfig::load() {
                Ok(c) => c,
                Err(e) => {
                    println!("\x1b[31m❌ Failed to load configuration: {}\x1b[0m", e);
                    exit(1);
                }
            };
            let export_mode =
                liven::cipher::EncryptionMode::parse(&config.effective_encryption_mode())
                    .unwrap_or(liven::cipher::EncryptionMode::Off);
            let allow_plaintext_export = args.contains(&"--allow-plaintext-export".to_string());
            #[cfg(feature = "crypto")]
            let export_cipher: Option<Arc<dyn liven::cipher::Cipher>> =
                if export_mode == liven::cipher::EncryptionMode::Off || allow_plaintext_export {
                    None
                } else {
                    match open_configured_cipher(&config, &config.storage.data_directory) {
                        Ok(c) => Some(c),
                        Err(e) => {
                            println!("\x1b[31m❌ Encryption key error: {}\x1b[0m", e);
                            exit(1);
                        }
                    }
                };
            #[cfg(not(feature = "crypto"))]
            let export_cipher: Option<std::sync::Arc<dyn liven::cipher::Cipher>> = None;
            let require_encrypted =
                export_mode == liven::cipher::EncryptionMode::Required && !allow_plaintext_export;
            let db_addr = format!("{}:{}", config.server.host, config.server.db_port);
            let mut client = if let Some(ref key) = auth_key {
                let full_addr = format!("{}?auth_key={}", db_addr, key);
                match liven::client::LivenClient::connect_with_auth_mode(
                    &full_addr,
                    "default_client",
                    &config.security.mode,
                )
                .await
                {
                    Ok(c) => c,
                    Err(e) => {
                        println!("\x1b[31m❌ Connection failed: {}\x1b[0m", e);
                        exit(1);
                    }
                }
            } else {
                match liven::client::LivenClient::connect_with_auth_mode(
                    &db_addr,
                    "default_client",
                    &config.security.mode,
                )
                .await
                {
                    Ok(c) => c,
                    Err(e) => {
                        println!("\x1b[31m❌ Connection failed: {}\x1b[0m", e);
                        exit(1);
                    }
                }
            };

            let streams_to_export = if let Some(ref name) = stream_name {
                let all_streams = match client.query("streams()").await {
                    Ok(records) => records
                        .into_iter()
                        .map(|r| match r.value {
                            DataValue::String(s) => s,
                            _ => r.key.to_string(),
                        })
                        .collect::<Vec<_>>(),
                    Err(e) => {
                        println!("\x1b[31m❌ Failed to list streams: {}\x1b[0m", e);
                        exit(1);
                    }
                };
                if !all_streams.contains(name) {
                    println!("\x1b[31m❌ Error: Stream '{}' does not exist.\x1b[0m", name);
                    exit(1);
                }
                vec![name.clone()]
            } else {
                let all_streams = match client.query("streams()").await {
                    Ok(records) => records
                        .into_iter()
                        .map(|r| match r.value {
                            DataValue::String(s) => s,
                            _ => r.key.to_string(),
                        })
                        .collect::<Vec<_>>(),
                    Err(e) => {
                        println!("\x1b[31m❌ Failed to list streams: {}\x1b[0m", e);
                        exit(1);
                    }
                };
                if all_streams.is_empty() {
                    println!("\x1b[33mNo streams found to export.\x1b[0m");
                    exit(0);
                }
                all_streams
            };

            let timestamp = std::time::SystemTime::now()
                .duration_since(std::time::SystemTime::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0);

            for target_stream in &streams_to_export {
                let stream_file_path = if let Some(ref path) = file_path {
                    if stream_name.is_some() {
                        path.clone()
                    } else {
                        let path_obj = Path::new(path);
                        let parent = path_obj.parent().unwrap_or_else(|| Path::new("."));
                        let file_stem = path_obj
                            .file_stem()
                            .and_then(|s| s.to_str())
                            .unwrap_or("export");
                        let extension = path_obj
                            .extension()
                            .and_then(|e| e.to_str())
                            .unwrap_or("jsonl");
                        parent
                            .join(format!("{}_{}.{}", file_stem, target_stream, extension))
                            .to_string_lossy()
                            .to_string()
                    }
                } else {
                    let download_dir = if let Ok(home) = env::var("HOME") {
                        format!("{}/Downloads", home)
                    } else {
                        ".".to_string()
                    };
                    let _ = fs::create_dir_all(&download_dir);
                    format!("{}/{}_{}.jsonl", download_dir, target_stream, timestamp)
                };

                // Determine format from file extension
                let path_obj = Path::new(&stream_file_path);
                let format = path_obj
                    .extension()
                    .and_then(|ext| ext.to_str())
                    .map(|ext| ext.to_lowercase())
                    .unwrap_or_else(|| "jsonl".to_string());

                if format != "jsonl" && format != "liven" {
                    println!(
                        "\x1b[31m❌ Error: Unsupported export format '{}'. Use .jsonl or .liven\x1b[0m",
                        format
                    );
                    exit(1);
                }

                println!(
                    "Exporting stream '{}' data to '{}' in '{}' format...",
                    target_stream, stream_file_path, format
                );

                if format == "jsonl" {
                    match liven::import_export::export_jsonl_file(
                        &mut client,
                        target_stream,
                        Path::new(&stream_file_path),
                        export_cipher.as_deref(),
                        require_encrypted,
                    )
                    .await
                    {
                        Ok(count) => {
                            println!(
                                "\x1b[32m✔ Successfully exported {} records to {}.\x1b[0m",
                                count, stream_file_path
                            );
                        }
                        Err(e) => {
                            println!("\x1b[31m❌ Export failed: {}\x1b[0m", e);
                            exit(1);
                        }
                    }
                } else {
                    // binary format
                    match liven::import_export::export_binary_file(
                        &mut client,
                        target_stream,
                        Path::new(&stream_file_path),
                        export_cipher.as_deref(),
                        require_encrypted,
                    )
                    .await
                    {
                        Ok(count) => {
                            println!(
                                "\x1b[32m✔ Successfully exported {} records to {}.\x1b[0m",
                                count, stream_file_path
                            );
                        }
                        Err(e) => {
                            println!("\x1b[31m❌ Export failed: {}\x1b[0m", e);
                            exit(1);
                        }
                    }
                }
            }
        }
        _ => {
            print_usage();
            exit(1);
        }
    }

    Ok(())
}
