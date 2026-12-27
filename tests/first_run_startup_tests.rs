//! First-run developer experience, configuration discovery, secure permissions,
//! integrity anchor provisioning, and startup lifecycle regression tests.
#![cfg(all(feature = "server", feature = "crypto"))]

use std::fs;
use std::io::Read;
use std::net::TcpListener;
use std::path::Path;
use std::process::{Child, Command, Output, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use liven::client::LivenClient;
use tempfile::tempdir;

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

fn command(home: &Path, cwd: &Path, args: &[&str], envs: &[(&str, String)]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_liven"));
    command
        .current_dir(cwd)
        .env_clear()
        .env("HOME", home)
        .env("PATH", "/usr/bin:/bin:/usr/sbin:/sbin")
        .env("RUST_LOG", "info")
        .args(args);
    for (key, value) in envs {
        command.env(key, value);
    }
    command
}

fn run_liven(home: &Path, cwd: &Path, args: &[&str], envs: &[(&str, String)]) -> Output {
    command(home, cwd, args, envs).output().unwrap()
}

fn combined(output: &Output) -> String {
    let mut all = output.stdout.clone();
    all.extend_from_slice(&output.stderr);
    String::from_utf8_lossy(&all).into_owned()
}

struct RunningServer {
    child: Child,
    stdout: Arc<Mutex<String>>,
    stderr: Arc<Mutex<String>>,
    readers: Vec<thread::JoinHandle<()>>,
}

impl RunningServer {
    fn spawn(home: &Path, cwd: &Path, args: &[&str], envs: &[(&str, String)]) -> Self {
        let mut child = command(home, cwd, args, envs)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdout = child.stdout.take().unwrap();
        let mut stderr = child.stderr.take().unwrap();
        let out = Arc::new(Mutex::new(String::new()));
        let err = Arc::new(Mutex::new(String::new()));
        let out_reader = out.clone();
        let err_reader = err.clone();
        let out_thread = thread::spawn(move || {
            let mut buf = [0u8; 4096];
            loop {
                match stdout.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => out_reader
                        .lock()
                        .unwrap()
                        .push_str(&String::from_utf8_lossy(&buf[..n])),
                }
            }
        });
        let err_thread = thread::spawn(move || {
            let mut buf = [0u8; 4096];
            loop {
                match stderr.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => err_reader
                        .lock()
                        .unwrap()
                        .push_str(&String::from_utf8_lossy(&buf[..n])),
                }
            }
        });
        Self {
            child,
            stdout: out,
            stderr: err,
            readers: vec![out_thread, err_thread],
        }
    }

    fn combined(&self) -> String {
        let mut text = self.stdout.lock().unwrap().clone();
        text.push_str(&self.stderr.lock().unwrap());
        text
    }

    fn is_ready(&self) -> bool {
        self.combined().contains("Server ready")
    }

    fn wait_until(&mut self, needle: &str, timeout: Duration) -> String {
        let deadline = Instant::now() + timeout;
        loop {
            let text = self.combined();
            if text.contains(needle) || self.child.try_wait().ok().flatten().is_some() {
                thread::sleep(Duration::from_millis(100));
                return self.combined();
            }
            if Instant::now() >= deadline {
                return text;
            }
            thread::sleep(Duration::from_millis(25));
        }
    }

    fn wait_ready(&mut self) -> String {
        self.wait_until("Server ready", Duration::from_secs(20))
    }

    fn stop(&mut self) -> String {
        let _ = self.child.kill();
        let _ = self.child.wait();
        for reader in self.readers.drain(..) {
            let _ = reader.join();
        }
        self.combined()
    }
}

impl Drop for RunningServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn port_envs(port: u16, ui_port: u16) -> Vec<(&'static str, String)> {
    vec![
        ("LIVEN_SERVER__DB_PORT", port.to_string()),
        ("LIVEN_SERVER__WEBUI_PORT", ui_port.to_string()),
    ]
}

fn write_config(dir: &Path, name: &str, contents: &str) -> std::path::PathBuf {
    fs::create_dir_all(dir).unwrap();
    let path = dir.join(name);
    fs::write(&path, contents).unwrap();
    path
}

#[cfg(unix)]
fn assert_mode(path: &Path, expected: u32) {
    use std::os::unix::fs::PermissionsExt;
    let actual = fs::metadata(path).unwrap().permissions().mode() & 0o777;
    assert_eq!(
        actual,
        expected,
        "{} should have mode {expected:03o}",
        path.display()
    );
}

#[tokio::test]
async fn zero_config_first_run_restart_and_working_directory_independence() {
    let home = tempdir().unwrap();
    let cwd_one = tempdir().unwrap();
    let cwd_two = tempdir().unwrap();
    let liven_home = home.path().join(".liven");

    let port = free_port();
    let mut ui_port = free_port();
    while ui_port == port {
        ui_port = free_port();
    }
    let envs = port_envs(port, ui_port);
    let mut server = RunningServer::spawn(home.path(), cwd_one.path(), &["start"], &envs);
    let log = server.wait_ready();
    assert!(log.contains("Server ready"), "{log}");
    assert!(
        log.contains(&format!("LivenDB {}", env!("CARGO_PKG_VERSION"))),
        "{log}"
    );
    assert!(log.contains("Environment: development"), "{log}");
    assert!(
        log.contains(&format!(
            "Data directory: {}",
            liven_home.join("data").display()
        )),
        "{log}"
    );
    assert!(log.contains("Authentication: disabled"), "{log}");
    assert!(log.contains("Encryption: enabled"), "{log}");
    assert!(log.contains("Integrity: enabled"), "{log}");
    assert!(log.contains("Index RAM budget:"), "{log}");
    assert!(
        log.contains(&format!("Native protocol: liven://127.0.0.1:{port}")),
        "{log}"
    );
    assert!(
        log.contains(&format!("Web UI: http://127.0.0.1:{ui_port}")),
        "{log}"
    );

    assert!(liven_home.join("data").is_dir());
    assert!(liven_home.join("data/keys").is_dir());
    assert!(liven_home.join("keys/master.key").is_file());
    assert!(liven_home.join("anchor/latest.anchor").is_file());
    assert!(
        !liven_home.join("data/liven.key").exists(),
        "authentication bootstrap key must not be generated when authentication is disabled"
    );
    #[cfg(unix)]
    {
        assert_mode(&liven_home, 0o700);
        assert_mode(&liven_home.join("data"), 0o700);
        assert_mode(&liven_home.join("data/keys"), 0o700);
        assert_mode(&liven_home.join("keys"), 0o700);
        assert_mode(&liven_home.join("anchor"), 0o700);
        assert_mode(&liven_home.join("keys/master.key"), 0o600);
    }
    let master_key = fs::read(liven_home.join("keys/master.key")).unwrap();
    let anchor = fs::read(liven_home.join("anchor/latest.anchor")).unwrap();
    assert_eq!(master_key.len(), 32);
    assert!(!anchor.is_empty());

    let addr = format!("127.0.0.1:{port}");
    let mut client = LivenClient::connect_with_auth_mode(&addr, "smoke", "none")
        .await
        .unwrap();
    client
        .query(r#"from("smoke").insert("k1", {msg: "hello"})"#)
        .await
        .unwrap();
    let records = client.query(r#"from("smoke") | get("k1")"#).await.unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].key.as_str(), "k1");
    drop(client);
    let _ = server.stop();

    // Restart from a different working directory: same default database,
    // existing encryption key and external integrity anchor reused.
    let port_two = free_port();
    let envs_two = vec![
        ("LIVEN_SERVER__DB_PORT", port_two.to_string()),
        ("LIVEN_SERVER__WEBUI_PORT", free_port().to_string()),
    ];
    let mut restarted = RunningServer::spawn(home.path(), cwd_two.path(), &["start"], &envs_two);
    let log_two = restarted.wait_ready();
    assert!(log_two.contains("Server ready"), "{log_two}");
    assert!(
        log_two.contains(&format!(
            "Data directory: {}",
            liven_home.join("data").display()
        )),
        "{log_two}"
    );
    assert_eq!(
        fs::read(liven_home.join("keys/master.key")).unwrap(),
        master_key,
        "existing encryption master key must be reused"
    );
    assert_eq!(
        fs::read(liven_home.join("anchor/latest.anchor")).unwrap(),
        anchor,
        "existing external integrity anchor must be reused"
    );
    let addr_two = format!("127.0.0.1:{port_two}");
    let mut client = LivenClient::connect_with_auth_mode(&addr_two, "smoke", "none")
        .await
        .unwrap();
    let records = client.query(r#"from("smoke") | get("k1")"#).await.unwrap();
    assert_eq!(records.len(), 1, "record must survive restart");
    let _ = restarted.stop();
}

#[test]
fn configuration_discovery_and_explicit_isolation() {
    let home = tempdir().unwrap();
    let project = tempdir().unwrap();
    let empty = tempdir().unwrap();
    let explicit_dir = tempdir().unwrap();

    let user_dir = home.path().join(".liven");
    write_config(
        &user_dir,
        "liven.toml",
        r#"
[server]
environment = "development"
[storage]
data_directory = "./userdata"
[security]
mode = "none"
[security.encryption]
mode = "off"
[integrity]
enabled = false
[limits]
max_index_ram_mb = 88
"#,
    );
    write_config(
        project.path(),
        "liven.toml",
        r#"
[server]
environment = "development"
[storage]
data_directory = "./projectdata"
[security]
mode = "none"
[security.encryption]
mode = "off"
[integrity]
enabled = false
[limits]
max_index_ram_mb = 77
"#,
    );

    // Project-local beats user config.
    let port = free_port();
    let envs = vec![("LIVEN_SERVER__DB_PORT", port.to_string())];
    let mut server =
        RunningServer::spawn(home.path(), project.path(), &["start", "--no-ui"], &envs);
    let log = server.wait_ready();
    assert!(
        log.contains(&format!(
            "Data directory: {}",
            project.path().join("projectdata").display()
        )),
        "{log}"
    );
    assert!(
        log.contains("Index RAM budget: 77 MiB (configured)"),
        "{log}"
    );
    let _ = server.stop();

    // User config ({home}/.liven/liven.toml) is used when no project config exists.
    let port = free_port();
    let envs = vec![("LIVEN_SERVER__DB_PORT", port.to_string())];
    let mut server = RunningServer::spawn(home.path(), empty.path(), &["start", "--no-ui"], &envs);
    let log = server.wait_ready();
    assert!(
        log.contains(&format!(
            "Data directory: {}",
            user_dir.join("userdata").display()
        )),
        "{log}"
    );
    assert!(
        log.contains("Index RAM budget: 88 MiB (configured)"),
        "{log}"
    );
    let _ = server.stop();

    // An explicitly selected config must not inherit project-local settings.
    write_config(
        explicit_dir.path(),
        "explicit.toml",
        r#"
[server]
environment = "development"
[storage]
data_directory = "./explicitdata"
[security]
mode = "none"
[security.encryption]
mode = "off"
[integrity]
enabled = false
"#,
    );
    // Override project-local with values that would fail startup or show up in
    // the summary if the explicit config inherited them.
    write_config(
        project.path(),
        "liven.toml",
        r#"
[server]
environment = "production"
[storage]
data_directory = "./projectdata"
[security]
mode = "none"
[security.encryption]
mode = "off"
[integrity]
enabled = false
[limits]
max_index_ram_mb = 99
"#,
    );
    let port = free_port();
    let envs = vec![("LIVEN_SERVER__DB_PORT", port.to_string())];
    let mut server = RunningServer::spawn(
        home.path(),
        project.path(),
        &[
            "start",
            "--no-ui",
            "--config",
            explicit_dir.path().join("explicit.toml").to_str().unwrap(),
        ],
        &envs,
    );
    let log = server.wait_ready();
    assert!(log.contains("Server ready"), "{log}");
    assert!(
        log.contains(&format!(
            "Data directory: {}",
            explicit_dir.path().join("explicitdata").display()
        )),
        "{log}"
    );
    assert!(log.contains("Environment: development"), "{log}");
    assert!(
        !log.contains("Index RAM budget: 99 MiB (configured)"),
        "{log}"
    );
    let _ = server.stop();

    // LIVEN_CONFIG selects the same isolated explicit file.
    let port = free_port();
    let envs = vec![
        ("LIVEN_SERVER__DB_PORT", port.to_string()),
        (
            "LIVEN_CONFIG",
            explicit_dir
                .path()
                .join("explicit.toml")
                .to_string_lossy()
                .into_owned(),
        ),
    ];
    let mut server =
        RunningServer::spawn(home.path(), project.path(), &["start", "--no-ui"], &envs);
    let log = server.wait_ready();
    assert!(log.contains("Server ready"), "{log}");
    assert!(
        log.contains(&format!(
            "Data directory: {}",
            explicit_dir.path().join("explicitdata").display()
        )),
        "{log}"
    );
    assert!(log.contains("Environment: development"), "{log}");
    let _ = server.stop();
}

#[test]
fn environment_overrides_documented_aliases_and_precedence() {
    let home = tempdir().unwrap();
    let cwd = tempdir().unwrap();
    write_config(
        cwd.path(),
        "liven.toml",
        r#"
[server]
environment = "development"
[storage]
data_directory = "./data"
[security]
mode = "auth_key"
[security.auth_key]
allow_local_auto_generation = true
[security.encryption]
mode = "off"
[integrity]
enabled = false
[limits]
max_index_ram_mb = 64
"#,
    );

    let port_doc = free_port();
    let port_legacy = free_port();
    let port_old_prefix = free_port();
    let envs = vec![
        ("LIVEN_SERVER__DB_PORT", port_doc.to_string()),
        ("LIVEN__SERVER__DB_PORT", port_legacy.to_string()),
        ("LIVENDB_SERVER__DB_PORT", port_old_prefix.to_string()),
        ("LIVEN_SECURITY__MODE", "none".to_string()),
        ("LIVEN_LIMITS__MAX_INDEX_RAM_MB", "8192".to_string()),
        ("LIVEN__LIMITS__MAX_INDEX_RAM_MB", "64".to_string()),
    ];
    let mut server = RunningServer::spawn(home.path(), cwd.path(), &["start", "--no-ui"], &envs);
    let log = server.wait_ready();
    assert!(log.contains("Server ready"), "{log}");
    assert!(
        log.contains(&format!("Native protocol: liven://127.0.0.1:{port_doc}")),
        "{log}"
    );
    assert!(log.contains("Authentication: disabled"), "{log}");
    assert!(
        log.contains("Index RAM budget: 8192 MiB (configured)"),
        "explicit budget above the automatic ceiling must be respected: {log}"
    );
    assert!(
        !cwd.path().join("data/liven.key").exists(),
        "auth disabled by environment override must not bootstrap a key"
    );
    let _ = server.stop();

    // Legacy LIVEN__ and LIVENDB_ aliases still work and LIVENDB_ is the
    // documented fallback prefix.
    let port = free_port();
    let envs = vec![
        ("LIVEN__SERVER__DB_PORT", port.to_string()),
        ("LIVEN__SECURITY__MODE", "none".to_string()),
        ("LIVEN__LIMITS__MAX_INDEX_RAM_MB", "512".to_string()),
    ];
    let mut server = RunningServer::spawn(home.path(), cwd.path(), &["start", "--no-ui"], &envs);
    let log = server.wait_ready();
    assert!(log.contains("Server ready"), "{log}");
    assert!(
        log.contains(&format!("Native protocol: liven://127.0.0.1:{port}")),
        "{log}"
    );
    assert!(
        log.contains("Index RAM budget: 512 MiB (configured)"),
        "{log}"
    );
    let _ = server.stop();

    let port = free_port();
    let envs = vec![
        ("LIVENDB_SERVER__DB_PORT", port.to_string()),
        ("LIVENDB_SECURITY__MODE", "none".to_string()),
        ("LIVENDB_LIMITS__MAX_INDEX_RAM_MB", "16".to_string()),
    ];
    let mut server = RunningServer::spawn(home.path(), cwd.path(), &["start", "--no-ui"], &envs);
    let log = server.wait_ready();
    assert!(log.contains("Server ready"), "{log}");
    assert!(
        log.contains(&format!("Native protocol: liven://127.0.0.1:{port}")),
        "{log}"
    );
    assert!(
        log.contains("Index RAM budget: 16 MiB (configured)"),
        "an explicit budget equal to the legacy default sentinel must be respected: {log}"
    );
    let _ = server.stop();
}

#[test]
fn development_auto_anchor_is_reused_and_never_regenerated_for_existing_database() {
    let home = tempdir().unwrap();
    let dir = tempdir().unwrap();
    let config = write_config(
        dir.path(),
        "explicit.toml",
        r#"
[server]
environment = "development"
[storage]
data_directory = "./data"
[security]
mode = "none"
[security.encryption]
mode = "off"
"#,
    );
    let anchor = dir.path().join("anchor/latest.anchor");
    let port = free_port();
    let envs = vec![("LIVEN_SERVER__DB_PORT", port.to_string())];
    let mut server = RunningServer::spawn(
        home.path(),
        dir.path(),
        &["start", "--no-ui", "--config", config.to_str().unwrap()],
        &envs,
    );
    let log = server.wait_ready();
    assert!(log.contains("Server ready"), "{log}");
    assert!(
        anchor.is_file(),
        "new development database must get an external anchor"
    );
    assert!(
        log.contains(&format!(
            "Integrity: enabled (level = corruption, external anchor = {})",
            anchor.display()
        )),
        "{log}"
    );
    let _ = server.stop();

    // Deleting the anchor of an existing database must fail closed, not
    // silently regenerate it.
    fs::remove_file(&anchor).unwrap();
    let port = free_port();
    let envs = vec![("LIVEN_SERVER__DB_PORT", port.to_string())];
    let output = run_liven(
        home.path(),
        dir.path(),
        &["start", "--no-ui", "--config", config.to_str().unwrap()],
        &envs,
    );
    assert!(!output.status.success());
    let log = combined(&output);
    assert!(log.contains("external integrity anchor"), "{log}");
    assert!(
        !anchor.exists(),
        "missing anchor must not be regenerated for an existing database"
    );
}

#[test]
fn existing_database_with_missing_encryption_key_fails_closed() {
    let home = tempdir().unwrap();
    let dir = tempdir().unwrap();
    let config = write_config(
        dir.path(),
        "explicit.toml",
        r#"
[server]
environment = "development"
[storage]
data_directory = "./data"
[security]
mode = "none"
[security.encryption]
mode = "on"
[integrity]
enabled = false
"#,
    );
    let master_key = dir.path().join("master.key");
    let port = free_port();
    let envs = vec![("LIVEN_SERVER__DB_PORT", port.to_string())];
    let mut server = RunningServer::spawn(
        home.path(),
        dir.path(),
        &["start", "--no-ui", "--config", config.to_str().unwrap()],
        &envs,
    );
    let log = server.wait_ready();
    assert!(log.contains("Server ready"), "{log}");
    assert!(master_key.is_file());
    let _ = server.stop();

    fs::remove_file(&master_key).unwrap();
    let port = free_port();
    let envs = vec![("LIVEN_SERVER__DB_PORT", port.to_string())];
    let output = run_liven(
        home.path(),
        dir.path(),
        &["start", "--no-ui", "--config", config.to_str().unwrap()],
        &envs,
    );
    assert!(!output.status.success());
    let log = combined(&output);
    assert!(log.contains("no master key"), "{log}");
    assert!(
        !master_key.exists(),
        "missing key must not be regenerated for an existing database"
    );
}

#[test]
fn production_requires_security_configuration_and_writes_no_bootstrap_files() {
    let home = tempdir().unwrap();
    let dir = tempdir().unwrap();
    let config = write_config(
        dir.path(),
        "production.toml",
        r#"
[server]
environment = "production"
host = "127.0.0.1"
[storage]
data_directory = "./data"
[security]
mode = "auth_key"
[security.encryption]
mode = "off"
"#,
    );
    let port = free_port();
    let envs = vec![("LIVEN_SERVER__DB_PORT", port.to_string())];
    let output = run_liven(
        home.path(),
        dir.path(),
        &["start", "--no-ui", "--config", config.to_str().unwrap()],
        &envs,
    );
    assert!(!output.status.success());
    let log = combined(&output);
    assert!(
        log.contains("without TLS") || log.contains("external integrity anchor"),
        "{log}"
    );
    assert!(!dir.path().join("data").exists());
    assert!(!dir.path().join("master.key").exists());

    let config = write_config(
        dir.path(),
        "insecure.toml",
        r#"
[server]
environment = "production"
host = "127.0.0.1"
allow_insecure_transport = true
[storage]
data_directory = "./data2"
[security]
mode = "none"
[security.encryption]
mode = "off"
[integrity]
enabled = false
"#,
    );
    let output = run_liven(
        home.path(),
        dir.path(),
        &["start", "--no-ui", "--config", config.to_str().unwrap()],
        &envs,
    );
    assert!(!output.status.success());
    let log = combined(&output);
    assert!(log.contains("security.mode='none'"), "{log}");
    assert!(!dir.path().join("data2").exists());
}

#[tokio::test]
async fn failed_startup_is_recoverable_and_auth_bootstrap_is_created_only_after_binding() {
    let home = tempdir().unwrap();
    let dir = tempdir().unwrap();
    let writer = |port: u16| {
        write_config(
            dir.path(),
            "auth.toml",
            &format!(
                r#"
[server]
environment = "development"
host = "127.0.0.1"
db_port = {port}
[storage]
data_directory = "./data"
[security]
mode = "auth_key"
[security.auth_key]
allow_local_auto_generation = true
[security.encryption]
mode = "on"
"#
            ),
        )
    };
    let config_path = writer(0);
    // A bind failure occurs after storage initialization (master key, anchor)
    // but before authentication bootstrap. No liven.key or admin is created.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let held_port = listener.local_addr().unwrap().port();
    // Config port comes from environment override so the same file can be
    // reused after the collision test.
    let held_envs = vec![("LIVEN_SERVER__DB_PORT", held_port.to_string())];
    let output = run_liven(
        home.path(),
        dir.path(),
        &[
            "start",
            "--no-ui",
            "--config",
            config_path.to_str().unwrap(),
        ],
        &held_envs,
    );
    assert!(!output.status.success());
    let log = combined(&output);
    assert!(log.contains("PORT COLLISION"), "{log}");
    assert!(!dir.path().join("data/liven.key").exists());
    assert!(!log.contains("Authentication bootstrap key generated"));
    let master_key = fs::read(dir.path().join("master.key")).unwrap();
    let anchor = fs::read(dir.path().join("anchor/latest.anchor")).unwrap();

    drop(listener);
    let port = free_port();
    let envs = vec![("LIVEN_SERVER__DB_PORT", port.to_string())];
    let mut server = RunningServer::spawn(
        home.path(),
        dir.path(),
        &[
            "start",
            "--no-ui",
            "--config",
            config_path.to_str().unwrap(),
        ],
        &envs,
    );
    let log = server.wait_ready();
    assert!(log.contains("Server ready"), "{log}");
    assert!(
        log.contains("Authentication bootstrap key generated at"),
        "{log}"
    );
    assert!(
        !log.contains("Initial administrator key generated"),
        "{log}"
    );
    assert_eq!(fs::read(dir.path().join("master.key")).unwrap(), master_key);
    assert_eq!(
        fs::read(dir.path().join("anchor/latest.anchor")).unwrap(),
        anchor
    );
    let auth_path = dir.path().join("data/liven.key");
    let auth_key = fs::read_to_string(&auth_path).unwrap();
    assert!(!auth_key.trim().is_empty());
    assert!(!log.contains(auth_key.trim()));
    #[cfg(unix)]
    {
        assert_mode(&dir.path().join("data"), 0o700);
        assert_mode(&dir.path().join("data/keys"), 0o700);
        assert_mode(&auth_path, 0o600);
        assert_mode(&dir.path().join("master.key"), 0o600);
    }

    // The generated credential created the administrator and works with the
    // native client.
    let addr = format!("127.0.0.1:{port}?auth_key={}", auth_key.trim());
    let mut client = LivenClient::connect_with_auth_mode(&addr, "smoke", "auth_key")
        .await
        .unwrap();
    client
        .query(r#"from("smoke").insert("k1", {ok: true})"#)
        .await
        .unwrap();
    let _ = server.stop();

    let port_two = free_port();
    let envs_two = vec![("LIVEN_SERVER__DB_PORT", port_two.to_string())];
    let mut restarted = RunningServer::spawn(
        home.path(),
        dir.path(),
        &[
            "start",
            "--no-ui",
            "--config",
            config_path.to_str().unwrap(),
        ],
        &envs_two,
    );
    let log_two = restarted.wait_ready();
    assert!(log_two.contains("Server ready"), "{log_two}");
    assert_eq!(fs::read_to_string(&auth_path).unwrap(), auth_key);
    assert_eq!(fs::read(dir.path().join("master.key")).unwrap(), master_key);
    assert_eq!(
        fs::read(dir.path().join("anchor/latest.anchor")).unwrap(),
        anchor
    );
    assert!(!log_two.contains("Authentication bootstrap key generated"));
    let _ = restarted.stop();
}

#[tokio::test]
async fn interrupted_auth_bootstrap_reuses_persisted_key() {
    let home = tempdir().unwrap();
    let dir = tempdir().unwrap();
    let config = write_config(
        dir.path(),
        "interrupted.toml",
        r#"
[server]
environment = "development"
[storage]
data_directory = "./data"
[security]
mode = "auth_key"
[security.auth_key]
allow_local_auto_generation = true
[security.encryption]
mode = "off"
[integrity]
enabled = false
"#,
    );
    let data = dir.path().join("data");
    fs::create_dir_all(&data).unwrap();
    let auth_path = data.join("liven.key");
    let key = "interrupted-bootstrap-key-0000000000000000000000000000000000000000000000000000";
    fs::write(&auth_path, format!("{key}\n")).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&auth_path, fs::Permissions::from_mode(0o600)).unwrap();
    }
    let port = free_port();
    let envs = vec![("LIVEN_SERVER__DB_PORT", port.to_string())];
    let mut server = RunningServer::spawn(
        home.path(),
        dir.path(),
        &["start", "--no-ui", "--config", config.to_str().unwrap()],
        &envs,
    );
    let log = server.wait_ready();
    assert!(log.contains("Server ready"), "{log}");
    assert!(
        !log.contains("Authentication bootstrap key generated"),
        "{log}"
    );
    assert_eq!(fs::read_to_string(&auth_path).unwrap().trim(), key);
    let addr = format!("127.0.0.1:{port}?auth_key={key}");
    let mut client = LivenClient::connect_with_auth_mode(&addr, "smoke", "auth_key")
        .await
        .unwrap();
    client
        .query(r#"from("smoke").insert("k1", {ok: true})"#)
        .await
        .unwrap();
    let _ = server.stop();
}

#[test]
fn concurrent_startup_attempts_leave_one_consistent_owner() {
    let home = tempdir().unwrap();
    let dir = tempdir().unwrap();
    let port = free_port();
    let config = write_config(
        dir.path(),
        "race.toml",
        r#"
[server]
environment = "development"
[storage]
data_directory = "./data"
[security]
mode = "none"
[security.encryption]
mode = "on"
"#,
    );
    let envs = vec![("LIVEN_SERVER__DB_PORT", port.to_string())];
    let args = ["start", "--no-ui", "--config", config.to_str().unwrap()];
    let mut first = RunningServer::spawn(home.path(), dir.path(), &args, &envs);
    let mut second = RunningServer::spawn(home.path(), dir.path(), &args, &envs);
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut ready_count = 0;
    let mut settled = false;
    while Instant::now() < deadline {
        let first_ready = first.is_ready();
        let second_ready = second.is_ready();
        ready_count = usize::from(first_ready) + usize::from(second_ready);
        let first_done = first.child.try_wait().ok().flatten().is_some();
        let second_done = second.child.try_wait().ok().flatten().is_some();
        if ready_count == 1 && ((first_ready && second_done) || (second_ready && first_done)) {
            settled = true;
            break;
        }
        thread::sleep(Duration::from_millis(50));
    }
    let first_log = first.combined();
    let second_log = second.combined();
    assert!(
        settled && ready_count == 1,
        "expected exactly one ready server; first:\n{first_log}\nsecond:\n{second_log}"
    );
    let loser = if first_log.contains("Server ready") {
        &second_log
    } else {
        &first_log
    };
    assert!(
        loser.contains("already in use") || loser.contains("PORT COLLISION"),
        "loser must fail cleanly: {loser}"
    );
    if first.is_ready() {
        let _ = first.stop();
    }
    if second.is_ready() {
        let _ = second.stop();
    }
    assert_eq!(fs::read(dir.path().join("master.key")).unwrap().len(), 32);
    assert!(dir.path().join("anchor/latest.anchor").is_file());
}

#[test]
fn legacy_cwd_data_requires_migration_guidance() {
    let home = tempdir().unwrap();
    let cwd = tempdir().unwrap();
    fs::create_dir_all(cwd.path().join("data")).unwrap();
    fs::write(
        cwd.path().join("data/00000000000000000001.liven"),
        b"legacy",
    )
    .unwrap();
    let port = free_port();
    let envs = vec![("LIVEN_SERVER__DB_PORT", port.to_string())];
    let output = run_liven(home.path(), cwd.path(), &["start", "--no-ui"], &envs);
    assert!(!output.status.success());
    let log = combined(&output);
    assert!(log.contains("found an existing LivenDB database"), "{log}");
    assert!(log.contains("storage.data_directory"), "{log}");
    assert!(
        log.contains(&cwd.path().join("data").display().to_string()),
        "{log}"
    );
    assert!(
        !home.path().join(".liven/data").exists(),
        "startup must not silently create a new database elsewhere"
    );
}

#[test]
fn existing_user_installation_reuses_legacy_master_key_location() {
    let home = tempdir().unwrap();
    let user_dir = home.path().join(".liven");
    fs::create_dir_all(&user_dir).unwrap();
    write_config(
        &user_dir,
        "liven.toml",
        r#"
[server]
environment = "development"
[storage]
data_directory = "./data"
[security]
mode = "none"
[security.encryption]
mode = "auto"
[integrity]
enabled = true
external_anchor_path = "./anchor/latest.anchor"
"#,
    );
    let legacy_master = user_dir.join("master.key");
    let key_bytes = [7u8; 32];
    fs::write(&legacy_master, key_bytes).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&legacy_master, fs::Permissions::from_mode(0o600)).unwrap();
    }
    let port = free_port();
    let envs = vec![("LIVEN_SERVER__DB_PORT", port.to_string())];
    let mut server = RunningServer::spawn(home.path(), home.path(), &["start", "--no-ui"], &envs);
    let log = server.wait_ready();
    assert!(log.contains("Server ready"), "{log}");
    assert!(
        log.contains("Using legacy at-rest encryption master key at"),
        "{log}"
    );
    assert_eq!(fs::read(&legacy_master).unwrap(), key_bytes);
    assert!(
        !user_dir.join("keys/master.key").exists(),
        "existing key location must be reused instead of silently creating a new key"
    );
    let _ = server.stop();
}

#[test]
fn automatic_ram_budget_logging_reflects_the_automatic_ceiling() {
    let home = tempdir().unwrap();
    let cwd = tempdir().unwrap();
    let port = free_port();
    let envs = vec![("LIVEN_SERVER__DB_PORT", port.to_string())];
    let mut server = RunningServer::spawn(home.path(), cwd.path(), &["start", "--no-ui"], &envs);
    let log = server.wait_ready();
    assert!(log.contains("Server ready"), "{log}");
    assert!(
        log.contains("Index RAM budget: ") && log.contains("(automatic"),
        "{log}"
    );
    if let Some(ram) = liven::sysinfo::detect_system_ram_mb() {
        let raw = ram / 4;
        let expected = liven::sysinfo::calculate_auto_budget(ram);
        if expected != raw {
            assert!(
                log.contains(&format!(
                    "Index RAM budget: {expected} MiB (automatic, capped from {raw} MiB)"
                )),
                "budget log must show the automatic ceiling: {log}"
            );
        }
    }
    let _ = server.stop();
}
