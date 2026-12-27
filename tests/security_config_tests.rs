// Security and Configuration Tests
// Tests for security defaults, configuration profiles, and error handling

use liven::config::AppConfig;
use liven::storage::StorageEngine;
use tempfile::tempdir;

#[test]
fn test_explicit_config_path_is_loaded() {
    let temp_dir = tempdir().unwrap();
    let path = temp_dir.path().join("custom.toml");
    std::fs::write(
        &path,
        r#"
[server]
environment = "production"
host = "127.0.0.1"
[storage]
data_directory = "/tmp/liven-explicit"
[security]
mode = "none"
[retention]
default_max_age_secs = 60
[retention.streams]
events = 5
"#,
    )
    .unwrap();

    let config = AppConfig::load_from(Some(&path)).unwrap();
    assert_eq!(config.server.environment, "production");
    assert_eq!(config.storage.data_directory, "/tmp/liven-explicit");
    // Explicit security.mode must not be auto-switched.
    assert_eq!(config.security.mode, "none");
    assert_eq!(config.retention.default_max_age_secs, 60);
    assert_eq!(config.retention.streams.get("events"), Some(&5));
    assert_eq!(config.limits.index_high_water_percent, 90);
}

#[test]
fn test_insecure_security_mode_is_refused() {
    let mut config = AppConfig::from_embedded("./data", 32, 16, 16, 64, 4096);
    config.security.mode = "none".to_string();

    config.server.environment = "production".to_string();
    config.server.host = "127.0.0.1".to_string();
    config.server.allow_insecure_transport = true;
    assert!(
        config.validate_security_with(false).is_err(),
        "production + mode none must be refused"
    );
    config.server.allow_insecure_transport = false;

    // Production + ZTNA is authenticated by a client certificate, so the
    // auth-key mode may be disabled.
    config.security.ztna = Some(liven::config::ZtnaConfig {
        enabled: true,
        cert_path: None,
        key_path: None,
        client_ca_path: None,
    });
    assert!(config.validate_security_with(false).is_ok());
    config.security.ztna = None;

    config.server.environment = "development".to_string();
    config.server.host = "0.0.0.0".to_string();
    assert!(
        config.validate_security_with(false).is_err(),
        "non-loopback bind + mode none must be refused"
    );

    config.server.host = "127.0.0.1".to_string();
    assert!(config.validate_security_with(false).is_ok());
    assert!(
        config.validate_security_with(true).is_ok(),
        "explicit override must allow the same configuration"
    );
}

#[test]
fn test_unsupported_sync_mode_is_rejected() {
    let mut config = AppConfig::from_embedded("./data", 32, 16, 16, 64, 4096);
    config.storage.sync_mode = "never".to_string();
    assert!(config.validate().is_err());
}

#[test]
fn test_unknown_security_mode_is_rejected() {
    for mode in ["auth-key", "AUTH_KEY", "disabled", ""] {
        let mut config = AppConfig::from_embedded("./data", 32, 16, 16, 64, 4096);
        config.security.mode = mode.to_string();
        config.security.encryption.mode = "off".to_string();
        let err = config.validate_security_with(true).unwrap_err();
        assert!(
            err.contains("security.mode"),
            "unexpected error for {mode:?}: {err}"
        );
        let err = config.validate().unwrap_err();
        assert!(
            err.contains("security.mode"),
            "unexpected validate error for {mode:?}: {err}"
        );
    }

    let mut config = AppConfig::from_embedded("./data", 32, 16, 16, 64, 4096);
    config.security.encryption.mode = "off".to_string();
    config.security.mode = "auth_key".to_string();
    assert!(config.validate_security_with(false).is_ok());
    config.security.mode = "none".to_string();
    assert!(config.validate_security_with(true).is_ok());
}

#[test]
fn test_relative_paths_resolve_against_config_directory() {
    let temp_dir = tempdir().unwrap();
    let config_dir = temp_dir.path();
    let path = config_dir.join("liven.toml");
    std::fs::write(
        &path,
        r#"
[server]
environment = "development"
[storage]
data_directory = "./var/liven-data"
"#,
    )
    .unwrap();

    let config = AppConfig::load_from(Some(&path)).unwrap();

    // Relative to the config file, not the process CWD.
    assert_eq!(
        config.storage.data_directory,
        config_dir.join("var/liven-data").to_string_lossy()
    );
    assert!(
        std::path::Path::new(&config.storage.data_directory).is_absolute(),
        "resolved data directory must be absolute: {}",
        config.storage.data_directory
    );
}

#[test]
fn test_ztna_paths_resolve_against_config_directory() {
    let temp_dir = tempdir().unwrap();
    let config_dir = temp_dir.path();
    let path = config_dir.join("liven.toml");
    std::fs::write(
        &path,
        r#"
[server]
environment = "production"
[storage]
data_directory = "./data"
[security.ztna]
enabled = true
cert_path = "./certs/server.crt"
key_path = "./certs/server.key"
client_ca_path = "/etc/liven/ca.crt"
"#,
    )
    .unwrap();

    let config = AppConfig::load_from(Some(&path)).unwrap();
    let ztna = config.security.ztna.expect("ztna config present");

    assert_eq!(
        ztna.cert_path.as_deref(),
        Some(
            config_dir
                .join("certs/server.crt")
                .to_string_lossy()
                .as_ref()
        )
    );
    assert_eq!(
        ztna.key_path.as_deref(),
        Some(
            config_dir
                .join("certs/server.key")
                .to_string_lossy()
                .as_ref()
        )
    );
    // Absolute paths are left untouched.
    assert_eq!(ztna.client_ca_path.as_deref(), Some("/etc/liven/ca.crt"));
}

#[cfg(feature = "server")]
#[test]
fn test_systemd_013_layout_keeps_admin_auth_key() {
    // 0.1.0-0.1.3 under systemd ran with CWD = /, so the master key landed at
    // /liven.key while the data directory stayed at /var/lib/liven.
    let tmp = tempdir().unwrap();
    let data_dir = tmp.path().join("var/lib/liven");
    let fake_root = tmp.path().join("root");
    let fake_cwd = tmp.path().join("cwd");
    std::fs::create_dir_all(&fake_root).unwrap();
    std::fs::create_dir_all(&fake_cwd).unwrap();
    std::fs::write(fake_root.join("liven.key"), "013-master-key\n").unwrap();

    // State left behind by 0.1.3: a default-admin whose auth hash came from the
    // key at the legacy root.
    {
        let engine = StorageEngine::new(&data_dir, 1024 * 1024).unwrap();
        liven::server::bootstrap_auth_keys_table(&engine, Some("013-master-key")).unwrap();
        assert_eq!(engine.list_keys("auth_keys").len(), 1);
    }

    // 0.1.4 upgrade: the legacy root is a lookup candidate, so the same key is
    // reused and no replacement key is written next to the data.
    let (key, source) = liven::config::resolve_master_key(
        &data_dir,
        &[fake_cwd.join("liven.key"), fake_root.join("liven.key")],
        None,
        None,
    );
    assert_eq!(key, "013-master-key");
    assert_eq!(
        source,
        liven::config::MasterKeySource::Legacy(fake_root.join("liven.key"))
    );
    assert!(!data_dir.join("liven.key").exists());

    // The existing auth_keys stream is untouched: bootstrap finds the admin and
    // does not mint a replacement.
    let engine = StorageEngine::new(&data_dir, 1024 * 1024).unwrap();
    let before = engine.get("auth_keys", "default-admin").unwrap().unwrap();
    liven::server::bootstrap_auth_keys_table(&engine, Some(&key)).unwrap();
    let after = engine.get("auth_keys", "default-admin").unwrap().unwrap();
    assert_eq!(
        engine.list_keys("auth_keys"),
        vec!["default-admin".to_string()]
    );
    assert_eq!(before.value, after.value);
    assert!(matches!(after.value, liven::types::DataValue::String(_)));
}

#[test]
fn test_index_ram_limit_error_message() {
    let temp_dir = tempdir().unwrap();
    let data_dir = temp_dir.path();

    // Create engine with very small RAM limit
    let mut engine = StorageEngine::new(data_dir, 16 * 1024 * 1024).unwrap();
    engine.set_max_index_ram_bytes(1); // 1 byte limit - will be hit immediately

    // Try to insert data - should hit RAM limit
    let result = engine.append(
        "test_stream",
        "test_key",
        liven::types::DataValue::String("test_value".to_string()),
        false,
    );

    // Should fail with IndexRamLimitExceeded error
    assert!(result.is_err());

    if let Err(e) = result {
        let error_msg = e.to_string();

        // Error should mention the limit was reached
        assert!(error_msg.contains("Index RAM limit reached"));

        // Should show current and max bytes
        assert!(error_msg.contains("bytes used of"));
        assert!(error_msg.contains("bytes"));

        // Should provide guidance
        assert!(error_msg.contains("set max_index_ram_mb"));
        assert!(error_msg.contains("liven.toml"));
    }
}

#[test]
fn test_config_profiles_documentation_exists() {
    // Verify that liven.toml contains the recommended profiles section
    let config_content = std::fs::read_to_string("liven.toml").unwrap();

    // Should contain the profiles section
    assert!(config_content.contains("RECOMMENDED CONFIGURATION PROFILES"));
    assert!(config_content.contains("Edge/Embedded Profile"));
    assert!(config_content.contains("Development Profile"));
    assert!(config_content.contains("Production Profile"));
    assert!(config_content.contains("High-Volume Profile"));

    // Should explain these are examples
    assert!(config_content.contains("NOT active TOML sections"));
    assert!(config_content.contains("examples only"));
}

#[test]
fn test_auto_ram_detection_formula() {
    // Test the auto-budget calculation formula
    assert_eq!(liven::sysinfo::calculate_auto_budget(128), 32); // Min clamp
    assert_eq!(liven::sysinfo::calculate_auto_budget(256), 64); // 25%
    assert_eq!(liven::sysinfo::calculate_auto_budget(1024), 256); // 25%
    assert_eq!(liven::sysinfo::calculate_auto_budget(4096), 1024); // 25%
    assert_eq!(liven::sysinfo::calculate_auto_budget(16384), 4096); // Max clamp
}

#[test]
fn production_without_tls_needs_an_explicit_opt_out() {
    let mut config = AppConfig::from_embedded("./data", 32, 16, 16, 64, 4096);
    config.security.mode = "auth_key".to_string();
    config.server.environment = "production".to_string();
    let err = config.validate_security_with(false).unwrap_err();
    assert!(err.contains("without TLS"), "{err}");

    config.server.allow_insecure_transport = true;
    assert!(config.validate_security_with(false).is_ok());

    config.server.allow_insecure_transport = false;
    config.security.ztna = Some(liven::config::ZtnaConfig {
        enabled: true,
        cert_path: None,
        key_path: None,
        client_ca_path: None,
    });
    assert!(config.validate_security_with(false).is_ok());

    // Development is unaffected.
    config.security.ztna = None;
    config.server.environment = "development".to_string();
    assert!(config.validate_security_with(false).is_ok());
}

#[cfg(feature = "crypto")]
#[test]
fn encryption_auto_turns_on_for_new_folders_only() {
    let dir = tempdir().unwrap();
    let data = dir.path().join("data");
    let mut config = AppConfig::from_embedded(data.to_str().unwrap(), 32, 16, 16, 64, 4096);
    assert_eq!(config.security.encryption.mode, "auto");
    assert!(config.security.encryption.encrypt_metadata);

    // Missing or empty folder: new, so encrypted.
    assert_eq!(config.effective_encryption_mode(), "on");
    std::fs::create_dir_all(&data).unwrap();
    assert_eq!(config.effective_encryption_mode(), "on");

    // An existing plaintext folder keeps its setting.
    std::fs::write(data.join("00000000000000000001.liven"), b"x").unwrap();
    assert_eq!(config.effective_encryption_mode(), "off");

    // A folder that already has a key registry stays encrypted, even before
    // the first key is written (the registry directory is the marker).
    std::fs::create_dir_all(data.join("keys")).unwrap();
    assert_eq!(config.effective_encryption_mode(), "on");

    // Explicit values win.
    config.security.encryption.mode = "off".to_string();
    assert_eq!(config.effective_encryption_mode(), "off");
}

#[cfg(feature = "crypto")]
#[test]
fn new_folder_gets_a_master_key_path_next_to_the_config() {
    if std::env::var("LIVEN_MASTER_KEY").is_ok() {
        return; // an env key source takes precedence
    }
    let dir = tempdir().unwrap();
    let path = dir.path().join("liven.toml");
    std::fs::write(
        &path,
        "[server]\nenvironment = \"development\"\n[storage]\ndata_directory = \"./data\"\n",
    )
    .unwrap();
    let config = AppConfig::load_from(Some(&path)).unwrap();
    assert_eq!(config.effective_encryption_mode(), "on");
    assert_eq!(
        config.security.encryption.master_key_path.as_deref(),
        Some(dir.path().join("master.key").to_string_lossy().as_ref())
    );
    assert!(config.validate().is_ok());
}

#[cfg(feature = "server")]
fn run_auth_command(dir: &std::path::Path, command: &str, settings: &str) -> std::process::Output {
    let path = dir.join("custom.toml");
    std::fs::write(
        &path,
        format!(
            r#"
[server]
host = "127.0.0.1"
db_port = 0
webui_port = 0
[storage]
data_directory = "./isolated"
[security]
mode = "auth_key"
[security.encryption]
mode = "off"
[security.auth_key]
{settings}
"#
        ),
    )
    .unwrap();
    std::process::Command::new(env!("CARGO_BIN_EXE_liven"))
        .current_dir(dir)
        .env_clear()
        .args([command, "--config", "custom.toml"])
        .output()
        .unwrap()
}

#[cfg(feature = "server")]
#[test]
fn auth_policy_rejects_custom_stream_before_reset() {
    let dir = tempdir().unwrap();
    let output = run_auth_command(
        dir.path(),
        "reset-key",
        "system_stream = \"other\"\nallow_local_auto_generation = true",
    );
    assert!(
        !output.status.success(),
        "reset accepted a custom auth stream"
    );
    assert!(String::from_utf8_lossy(&output.stderr).contains("security.auth_key.system_stream"));
    assert!(!dir.path().join("isolated").exists());
    assert!(!dir.path().join("data").exists());
}

#[cfg(feature = "server")]
#[test]
fn auth_policy_explicit_reset_needs_no_automatic_key() {
    let dir = tempdir().unwrap();
    let output = run_auth_command(
        dir.path(),
        "reset-key",
        "system_stream = \"auth_keys\"\nallow_local_auto_generation = false",
    );
    assert!(output.status.success());
    let data = dir.path().join("isolated");
    assert!(!data.join("liven.key").exists(), "unexpected automatic key");
    assert!(!dir.path().join("data").exists());
    let e = StorageEngine::new(&data, 1024 * 1024).unwrap();
    assert_eq!(e.list_keys("auth_keys"), ["default-admin"]);
}

#[test]
fn auth_policy_defaults_and_validation() {
    use liven::config::SecurityConfig;
    let parse = |settings: &str| {
        config::Config::builder()
            .add_source(config::File::from_str(settings, config::FileFormat::Toml))
            .build()
            .unwrap()
            .try_deserialize::<SecurityConfig>()
    };
    let mut app = AppConfig::from_embedded("unused", 32, 16, 16, 64, 4096);
    app.security = parse("mode = 'auth_key'").unwrap();
    assert!(app.security.auth_key.is_none());
    assert!(app.validate_security_with(false).is_ok());
    for (settings, allowed) in [
        ("", true),
        ("system_stream = 'auth_keys'", true),
        ("allow_local_auto_generation = false", false),
        ("allow_local_auto_generation = true", true),
    ] {
        app.security = parse(&format!("mode='auth_key'\n[auth_key]\n{settings}")).unwrap();
        let auth = app.security.auth_key.as_ref().unwrap();
        assert_eq!(auth.system_stream, "auth_keys");
        assert_eq!(auth.allow_local_auto_generation, allowed);
        assert!(app.validate_security_with(false).is_ok());
    }
    for mode in ["auth_key", "none"] {
        for stream in [
            "",
            "other",
            "AUTH_KEYS",
            "Auth_Keys",
            " auth_keys",
            "auth_keys ",
        ] {
            app.security.mode = mode.into();
            app.security.auth_key.as_mut().unwrap().system_stream = stream.into();
            assert!(
                app.validate_security_with(true)
                    .unwrap_err()
                    .contains("security.auth_key.system_stream")
            );
        }
    }
    for setting in [
        "system_stream = {}",
        "allow_local_auto_generation = 'invalid'",
        "allow_local_auto_generation = 2",
    ] {
        assert!(
            parse(&format!("mode='auth_key'\n[auth_key]\n{setting}")).is_err(),
            "accepted {setting}"
        );
    }
}

#[cfg(feature = "server")]
#[tokio::test]
async fn auth_policy_server_fails_closed_before_bootstrap() {
    use liven::config::AuthKeyConfig;
    let dir = tempdir().unwrap();
    let e = std::sync::Arc::new(StorageEngine::new(dir.path(), 1 << 20).unwrap());
    let mut app = AppConfig::from_embedded(dir.path().to_str().unwrap(), 32, 16, 16, 64, 4096);
    app.server.db_port = 0;
    app.server.webui_port = 0;
    app.security.mode = "auth_key".into();
    app.security.encryption.mode = "off".into();
    for (stream, allowed, field) in [
        ("other", true, "system_stream"),
        ("auth_keys", false, "allow_local_auto_generation"),
    ] {
        app.security.auth_key = Some(AuthKeyConfig {
            system_stream: stream.into(),
            allow_local_auto_generation: allowed,
        });
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            liven::server::run_server(e.clone(), app.clone(), false),
        )
        .await
        .expect("server should not start")
        .unwrap_err();
        assert!(err.to_string().contains(field), "{err}");
        assert!(e.list_streams().is_empty());
    }
}

#[test]
fn cli_information_is_successful_and_does_not_log_arguments() {
    let dir = tempdir().unwrap();
    for (flag, expected) in [
        ("--version", env!("CARGO_PKG_VERSION")),
        ("--help", "Usage:"),
    ] {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_liven"))
            .current_dir(dir.path())
            .env_clear()
            .args([flag, "--auth-key", "disposable-probe"])
            .output()
            .unwrap();
        assert!(output.status.success());
        assert!(String::from_utf8_lossy(&output.stdout).contains(expected));
        for bytes in [output.stdout, output.stderr] {
            assert!(!String::from_utf8_lossy(&bytes).contains("disposable-probe"));
        }
    }
    assert_eq!(dir.path().read_dir().unwrap().count(), 0);
}

#[cfg(feature = "server")]
#[test]
fn supplied_bootstrap_key_is_not_printed() {
    const MARKER: &str = "RC_BOOTSTRAP_OUTPUT_CHILD";
    const SECRET: &str = "disposable-supplied-credential";
    if std::env::var_os(MARKER).is_some() {
        let dir = tempdir().unwrap();
        let engine = StorageEngine::new(dir.path(), 1 << 20).unwrap();
        liven::server::bootstrap_auth_keys_table(&engine, Some(SECRET)).unwrap();
        assert!(engine.get("auth_keys", "default-admin").unwrap().is_some());
        return;
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "supplied_bootstrap_key_is_not_printed",
            "--nocapture",
        ])
        .env(MARKER, "1")
        .output()
        .unwrap();
    assert!(output.status.success());
    assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
    for bytes in [output.stdout, output.stderr] {
        assert!(!String::from_utf8_lossy(&bytes).contains(SECRET));
    }
}

#[cfg(all(feature = "server", feature = "crypto"))]
#[test]
fn startup_keeps_bootstrap_and_encryption_credentials_out_of_redirected_output() {
    use base64::Engine;
    use std::fs;
    use std::net::{TcpListener, TcpStream};
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};

    let write_config = |dir: &std::path::Path, port: u16, generate: bool| {
        fs::write(
            dir.join("custom.toml"),
            format!(
                "[server]\nenvironment = 'development'\nhost = '127.0.0.1'\ndb_port = {port}\n\
                 [storage]\ndata_directory = './data'\n\
                 [security]\nmode = 'auth_key'\n\
                 [security.encryption]\nmode = 'on'\n\
                 [security.auth_key]\nallow_local_auto_generation = {generate}\n\
                 [integrity]\nenabled = false\n"
            ),
        )
        .unwrap();
    };
    let run_failing = |dir: &std::path::Path, port: u16, generate: bool, env_key: Option<&str>| {
        write_config(dir, port, generate);
        let mut command = Command::new(env!("CARGO_BIN_EXE_liven"));
        command
            .current_dir(dir)
            .env_clear()
            .args(["start", "--config", "custom.toml", "--no-ui"]);
        if let Some(key) = env_key {
            command.env("LIVEN_SECURITY_MASTER_KEY", key);
        }
        let output = command.output().unwrap();
        let combined = [output.stdout, output.stderr].concat();
        (
            output.status.success(),
            String::from_utf8_lossy(&combined).into_owned(),
        )
    };

    // A bind failure happens before authentication bootstrap: no liven.key or
    // administrator credential may be created for a startup that never served.
    let dir = tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let (success, first) = run_failing(dir.path(), port, true, None);
    assert!(!success);
    assert!(first.contains("PORT COLLISION"));
    assert!(!dir.path().join("data/liven.key").exists());
    assert!(!first.contains("Initial administrator key generated"));
    drop(listener);

    // `start` with a free port: capture output while the non-interactive child
    // serves, then stop it and inspect redirected output for secret leakage.
    let start_ok = |dir: &std::path::Path, port: u16| {
        write_config(dir, port, true);
        let mut child = Command::new(env!("CARGO_BIN_EXE_liven"))
            .current_dir(dir)
            .env_clear()
            .args(["start", "--config", "custom.toml", "--no-ui"])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline {
            if TcpStream::connect(("127.0.0.1", port)).is_ok() {
                break;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        std::thread::sleep(Duration::from_millis(200));
        let _ = child.kill();
        let output = child.wait_with_output().unwrap();
        let combined = [output.stdout, output.stderr].concat();
        String::from_utf8_lossy(&combined).into_owned()
    };

    let dir = tempdir().unwrap();
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let first = start_ok(dir.path(), port);
    assert!(first.contains("Server ready"), "{first}");
    let auth_path = dir.path().join("data/liven.key");
    let auth_key = fs::read_to_string(&auth_path).unwrap();
    let encryption_key = fs::read(dir.path().join("master.key")).unwrap();
    assert_eq!(encryption_key.len(), 32);
    let encryption_base64 = base64::engine::general_purpose::STANDARD.encode(&encryption_key);
    let encryption_hex: String = encryption_key
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    assert!(!auth_key.trim().is_empty());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(&auth_path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    let second = start_ok(dir.path(), port);
    assert!(second.contains("Server ready"), "{second}");
    for output in [&first, &second] {
        assert!(!output.contains("Initial administrator key generated"));
        assert!(!output.contains(auth_key.trim()));
        assert!(!output.contains(&encryption_base64));
        assert!(!output.contains(&encryption_hex));
        assert_eq!(
            output
                .matches("Security mode explicitly configured")
                .count(),
            1
        );
        assert_eq!(
            output.matches("Index RAM budget").count()
                + output.matches("System RAM detection failed").count(),
            1
        );
    }
    assert_eq!(
        second
            .matches("Authentication bootstrap key loaded from")
            .count(),
        1,
        "{second}"
    );
    assert!(fs::read_to_string(&auth_path).unwrap() == auth_key);

    // Supplied key: no local file and no secret in output.
    let dir = tempdir().unwrap();
    let supplied = "disposable-environment-credential";
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let (success, output) = run_failing(dir.path(), port, true, Some(supplied));
    assert!(!success);
    assert!(output.contains("PORT COLLISION"));
    assert!(!output.contains(supplied));
    assert!(!output.contains("Initial administrator key generated"));
    assert!(!dir.path().join("data/liven.key").exists());

    let dir = tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let (success, output) = run_failing(dir.path(), port, false, None);
    assert!(!success);
    assert!(output.contains("allow_local_auto_generation = false"));
    assert!(!output.contains("PORT COLLISION"));
    assert!(!dir.path().join("data/liven.key").exists());
}

#[cfg(feature = "server")]
#[test]
fn failed_local_key_persistence_reports_bootstrap_error_without_creating_directories() {
    let dir = tempdir().unwrap();
    let blocker = dir.path().join("not-a-directory");
    std::fs::write(&blocker, "file").unwrap();
    let config_path = dir.path().join("custom.toml");
    std::fs::write(
        &config_path,
        format!(
            "[storage]\ndata_directory = {:?}\n[security]\nmode = \"auth_key\"\n[integrity]\nenabled = false\n",
            blocker.join("db")
        ),
    )
    .unwrap();
    let mut config = AppConfig::load_from(Some(&config_path)).unwrap();
    // Configuration loading is side-effect free; bootstrap persistence happens
    // only when the server initializes authentication.
    assert!(!blocker.join("db").exists());
    let err = config
        .ensure_auth_bootstrap_key(false)
        .expect_err("persisting liven.key under a file must fail");
    assert!(err.contains("could not persist liven.key"), "{err}");
    assert!(!blocker.join("db").exists());
}
