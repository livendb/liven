use rand::rngs::OsRng;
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
