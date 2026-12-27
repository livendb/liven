use rand::rngs::OsRng;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

pub const CAP_NONE: u8 = 0x00;
pub const CAP_READ: u8 = 0x01; // historical scan, subscribes, list streams, status
pub const CAP_INSERT: u8 = 0x02; // inserts, updates, upserts
pub const CAP_DELETE: u8 = 0x04; // deletes, empties
pub const CAP_ROOT: u8 = 0xFF; // unrestricted/full - admin role

/// Back-compat alias — checks both insert and delete.
pub const CAP_WRITE: u8 = CAP_INSERT | CAP_DELETE;

pub fn generate_nonce() -> [u8; 32] {
    let mut nonce = [0u8; 32];
    let mut rng = OsRng;
    rand::RngCore::fill_bytes(&mut rng, &mut nonce);
    nonce
}

pub fn hex_decode(s: &str) -> Result<Vec<u8>, String> {
    let s = s.trim();
    if !s.len().is_multiple_of(2) {
        return Err("Odd hex length".to_string());
    }
    let mut bytes = Vec::with_capacity(s.len() / 2);
    for i in (0..s.len()).step_by(2) {
        let res = u8::from_str_radix(&s[i..i + 2], 16)
            .map_err(|_| "Invalid hex character".to_string())?;
        bytes.push(res);
    }
    Ok(bytes)
}

pub fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{:02x}", b)).collect()
}

/// Create a directory and any missing parents with mode `0700` on Unix.
///
/// Existing directories keep their permissions: this never chmods a path the
/// user already manages. On non-Unix platforms it is a plain recursive create.
pub fn create_private_dir_all(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true).mode(0o700);
        builder.create(path)
    }
    #[cfg(not(unix))]
    {
        std::fs::create_dir_all(path)
    }
}

/// Write a new sensitive file with mode `0600` on Unix, refusing to overwrite an
/// existing file (`create_new`). Creates missing parent directories with mode
/// `0700` so configuration/bootstrap cannot leave insecure directories behind.
pub fn write_new_private_file(path: &Path, data: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        create_private_dir_all(parent)?;
    }
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path)?;
    file.write_all(data)?;
    file.sync_all()?;
    Ok(())
}

/// A filesystem permission problem found during the startup check.
#[derive(Debug, Clone)]
pub struct PermissionIssue {
    pub path: PathBuf,
    pub mode: Option<u32>,
    pub message: String,
}

#[cfg(unix)]
fn mode_of(path: &Path) -> Option<u32> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(path)
        .ok()
        .map(|m| m.permissions().mode() & 0o777)
}

#[cfg(not(unix))]
fn mode_of(_path: &Path) -> Option<u32> {
    None
}

fn dir_issue(path: &Path) -> Option<PermissionIssue> {
    let mode = mode_of(path)?;
    #[cfg(unix)]
    if mode & 0o077 != 0 {
        return Some(PermissionIssue {
            path: path.to_path_buf(),
            mode: Some(mode),
            message: format!(
                "data directory {} has mode {:03o}; expected 0700 (no group/other access)",
                path.display(),
                mode
            ),
        });
    }
    let _ = mode;
    None
}

fn key_issue(path: &Path) -> Option<PermissionIssue> {
    let mode = mode_of(path)?;
    #[cfg(unix)]
    if mode & 0o077 != 0 {
        return Some(PermissionIssue {
            path: path.to_path_buf(),
            mode: Some(mode),
            message: format!(
                "key file {} has mode {:03o}; expected 0600",
                path.display(),
                mode
            ),
        });
    }
    let _ = mode;
    None
}

/// Inspect the data directory, its `keys/` sidecar and any extra key files.
/// The caller decides whether an issue is fatal (production) or a warning.
pub fn inspect_permissions(data_dir: &Path, extra_keys: &[PathBuf]) -> Vec<PermissionIssue> {
    let mut issues = Vec::new();
    if let Some(issue) = dir_issue(data_dir) {
        issues.push(issue);
    }
    let keys_dir = data_dir.join("keys");
    if keys_dir.exists() {
        if let Some(issue) = dir_issue(&keys_dir) {
            issues.push(issue);
        }
        if let Ok(entries) = std::fs::read_dir(&keys_dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                let name = path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or_default();
                if path.is_file() && (name.ends_with(".key") || name == "manifest.log") {
                    if let Some(issue) = key_issue(&path) {
                        issues.push(issue);
                    }
                }
            }
        }
    }
    for path in extra_keys {
        if path.is_file() {
            if let Some(issue) = key_issue(path) {
                issues.push(issue);
            }
        }
    }
    issues
}

/// Internal stream that stores server authentication records.
///
/// Access through the query/ingest surface is restricted to administrators,
/// regardless of stream rules. The server's key-management handlers use the
/// storage engine directly and are already admin-only.
pub const AUTH_SYSTEM_STREAM: &str = "auth_keys";

/// Single source of truth for role-string → capability bitmask.
pub fn capabilities_for_role(role: &str) -> u8 {
    match role {
        "admin" => CAP_ROOT,
        "read-only" => CAP_READ,
        "write" => CAP_READ | CAP_INSERT,
        "write-delete" => CAP_READ | CAP_INSERT | CAP_DELETE,
        _ => CAP_NONE,
    }
}

/// One per-stream capability rule stored on an auth key.
///
/// `stream` is an exact stream name or a prefix wildcard with one trailing
/// `*` (for example `memories-*`). `capabilities` lists `read`, `insert` and
/// `delete`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StreamRule {
    pub stream: String,
    #[serde(default)]
    pub capabilities: Vec<String>,
}

impl StreamRule {
    pub fn matches(&self, stream: &str) -> bool {
        if let Some(prefix) = self.stream.strip_suffix('*') {
            !prefix.contains('*') && stream.starts_with(prefix)
        } else {
            !self.stream.contains('*') && self.stream == stream
        }
    }

    pub fn capability_mask(&self) -> u8 {
        let mut mask = 0;
        for name in &self.capabilities {
            if let Some(bit) = capability_bit(name) {
                mask |= bit;
            }
        }
        mask
    }
}

fn capability_bit(name: &str) -> Option<u8> {
    match name.trim().to_ascii_lowercase().as_str() {
        "read" => Some(CAP_READ),
        "insert" => Some(CAP_INSERT),
        "delete" => Some(CAP_DELETE),
        _ => None,
    }
}

fn validate_stream_rule(rule: &StreamRule) -> Result<(), String> {
    let pattern = rule.stream.as_str();
    if pattern.is_empty() {
        return Err("stream rule pattern cannot be empty".to_string());
    }
    if pattern.matches('*').count() > 1 || pattern.find('*').is_some_and(|i| i != pattern.len() - 1)
    {
        return Err(format!(
            "invalid stream pattern '{pattern}': only exact names or a trailing '*' are supported"
        ));
    }
    for name in &rule.capabilities {
        if capability_bit(name).is_none() {
            return Err(format!(
                "unknown capability '{name}': use read, insert or delete"
            ));
        }
    }
    Ok(())
}

/// Validate and normalize stream rules supplied through the admin API.
pub fn normalize_stream_rules(rules: &[StreamRule]) -> Result<Vec<StreamRule>, String> {
    let mut out = Vec::with_capacity(rules.len());
    for rule in rules {
        let normalized = StreamRule {
            stream: rule.stream.trim().to_string(),
            capabilities: rule
                .capabilities
                .iter()
                .map(|c| c.trim().to_ascii_lowercase())
                .collect(),
        };
        validate_stream_rule(&normalized)?;
        out.push(normalized);
    }
    Ok(out)
}

/// Validate and normalize stream rules for a key with `role`, rejecting any
/// rule that claims a capability the role does not have.
pub fn normalize_stream_rules_for_role(
    role: &str,
    rules: &[StreamRule],
) -> Result<Vec<StreamRule>, String> {
    let normalized = normalize_stream_rules(rules)?;
    let role_caps = capabilities_for_role(role);
    for rule in &normalized {
        let missing = rule.capability_mask() & !role_caps;
        if missing != 0 {
            let mut names = Vec::new();
            for name in ["read", "insert", "delete"] {
                if capability_bit(name).is_some_and(|bit| missing & bit != 0) {
                    names.push(name);
                }
            }
            return Err(format!(
                "stream rule for '{}' grants capabilities the role '{}' does not have: {}",
                rule.stream,
                role,
                names.join(", ")
            ));
        }
    }
    Ok(normalized)
}

/// Capabilities and optional per-stream rules for one authenticated identity.
///
/// With no stream rules the policy keeps the legacy global behaviour. Once a
/// key has any rule, only streams matched by its rules are accessible and the
/// effective capability for a stream is the role's capabilities intersected
/// with the union of matching rules. Admin (`CAP_ROOT`) keys keep full access
/// to every stream.
#[derive(Debug, Clone, Default)]
pub struct AccessPolicy {
    pub capabilities: u8,
    pub stream_rules: Vec<StreamRule>,
}

impl AccessPolicy {
    pub fn new(capabilities: u8, stream_rules: Vec<StreamRule>) -> Self {
        Self {
            capabilities,
            stream_rules,
        }
    }

    pub fn from_caps(capabilities: u8) -> Self {
        Self {
            capabilities,
            stream_rules: Vec::new(),
        }
    }

    pub fn from_role(role: &str, stream_rules: &[StreamRule]) -> Self {
        Self {
            capabilities: capabilities_for_role(role),
            stream_rules: stream_rules.to_vec(),
        }
    }

    pub fn is_admin(&self) -> bool {
        self.capabilities == CAP_ROOT
    }

    /// True when `stream` is the protected authentication system stream and
    /// this policy is not an administrator.
    pub(crate) fn is_protected_stream(&self, stream: &str) -> bool {
        !self.is_admin() && stream == AUTH_SYSTEM_STREAM
    }

    pub fn effective_for_stream(&self, stream: &str) -> u8 {
        if self.is_admin() {
            return CAP_ROOT;
        }
        if self.is_protected_stream(stream) {
            return CAP_NONE;
        }
        if self.stream_rules.is_empty() {
            return self.capabilities;
        }
        let mut mask = 0;
        for rule in &self.stream_rules {
            if rule.matches(stream) {
                mask |= rule.capability_mask();
            }
        }
        mask & self.capabilities
    }

    pub fn allows_stream(&self, stream: &str, required: u8) -> bool {
        self.is_admin()
            || (!self.is_protected_stream(stream)
                && (self.effective_for_stream(stream) & required) == required)
    }
}
