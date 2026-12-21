//! Verified restore of a single full backup (Phase 2, increment 5a).
//!
//! Restore is **verify first, fail closed**, and never touches the backup
//! target, the live database or an existing directory:
//!
//! 1. Verify the manifest: format, signature against the [`TrustPolicy`]
//!    (pinned keys), every listed file's length and BLAKE3 hash, and every
//!    manifest-supplied path and name (a manifest comes from the target, which
//!    restore does not trust to name files outside it).
//! 2. Check the manifest is coherent: unique segment ids, exactly one active
//!    prefix matching the recorded cut, no segment beyond `cut_seq`, a key
//!    registry manifest whenever key files are listed.
//! 3. Copy every file into a hidden staging directory next to the destination,
//!    re-hashing the bytes actually copied (a file swapped after step 1 is
//!    caught) and fsyncing each file and directory.
//! 4. Open the staging directory with `RecoveryMode::Strict` and integrity
//!    verification set to `Full`, and reject the restore if recovery reports
//!    any truncation, skipped segment, dropped key or stale-risk frame, or if
//!    the log holds a frame beyond `cut_seq`.
//! 5. Record a `restore` event in the restored integrity log, close the
//!    engine, and atomically rename the staging directory into place.
//!
//! A crash at any point leaves either no destination at all or a complete,
//! verified one; at worst a hidden `.<dest>.restore-*` staging directory is
//! left behind for the operator to delete.
//!
//! Shredded tenants stay shredded. Before the strict open, every key listed in
//! a shred ledger (`shred-ledger.log` in the backup target, in its parent
//! directory, and any extra ledger passed in [`RestoreOptions::shred_ledgers`])
//! is destroyed in the restored key registry. If that leaves the tenant with no
//! active key, its frames are purged during the open, exactly as a live shred
//! does. The engine appends to the ledger in the backup root on every shred and
//! each backup syncs it into its target, so a backup taken *before* a shred
//! cannot bring the tenant back. At tamper-evidence level each entry is signed
//! with the integrity key, and a restore that requires a trusted signature
//! refuses any entry not signed by a pinned key. Removing entries cannot be
//! detected from the ledger alone.
//!
//! Not restored: the index snapshot (a cache; the restored database rebuilds
//! it) and repair/torn sidecars.

use std::collections::HashSet;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::backup::{
    BACKUP_MANIFEST_MAGIC, SHRED_LEDGER, ShredLedgerEntry, TrustPolicy, VerifiedBackup,
    object_path, read_shred_ledger, safe_name, safe_relative, verify_backup_with,
};
use crate::cipher::{Cipher, EncryptionMode};
use crate::error::LivenError;
use crate::integrity::{IntegrityEvent, IntegrityOptions, VerifyOnOpen};
use crate::storage::{RecoveryMode, SHRED_LOG, StorageOptions, sync_data_dir, test_crash_point};

/// Builds the cipher for the restored directory once its key registry has
/// been copied (e.g. `liven::crypto::open(staging, &master_key_config)`).
pub type CipherFactory = Arc<dyn Fn(&Path) -> crate::error::Result<Arc<dyn Cipher>> + Send + Sync>;

/// Options for [`restore_backup`].
#[derive(Clone, Default)]
pub struct RestoreOptions {
    /// Who is trusted to have signed the backup. Set
    /// `require_trusted_signature` (and pin keys) for tamper evidence.
    pub trust: TrustPolicy,
    /// Verify everything, including the strict recovery pass, then discard
    /// the staging directory without installing anything.
    pub verify_only: bool,
    /// Required when the backup holds encrypted frames.
    pub cipher: Option<CipherFactory>,
    /// Integrity settings for the verification open (e.g. the signing key of
    /// a tamper-level source). Restore forces `verify_on_open = Full`, no
    /// external anchor and no background scrub/bootstrap. Default: corruption
    /// level.
    pub integrity: Option<IntegrityOptions>,
    /// Recorded in the `restore` integrity event.
    pub operator: Option<String>,
    /// Extra shred ledgers to apply, besides the ones found next to the backup
    /// (for example a copy kept with the live database).
    pub shred_ledgers: Vec<PathBuf>,
}

impl std::fmt::Debug for RestoreOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RestoreOptions")
            .field("trust", &self.trust)
            .field("verify_only", &self.verify_only)
            .field("cipher", &self.cipher.as_ref().map(|_| "<factory>"))
            .field("integrity", &self.integrity)
            .field("operator", &self.operator)
            .field("shred_ledgers", &self.shred_ledgers)
            .finish()
    }
}

/// Summary of a completed restore (or verification).
#[derive(Debug, Clone)]
pub struct RestoreReport {
    pub backup_id: String,
    pub cut_seq: u64,
    /// The installed directory (`None` for `verify_only`).
    pub destination: Option<PathBuf>,
    pub segments: usize,
    pub bytes: u64,
    /// Id of the key that validly signed the manifest, if any: the Ed25519
    /// public key, or the BLAKE3 fingerprint of a hybrid key.
    pub signer_key: Option<[u8; 32]>,
    /// Whether that key matched a pinned key.
    pub signer_trusted: bool,
    pub verified_only: bool,
    /// Ledger files that were found and applied.
    pub shred_ledgers: Vec<PathBuf>,
    /// Tenants with at least one key destroyed by this restore because a
    /// ledger lists it (the backup predates their shred).
    pub shredded_tenants: Vec<String>,
}

/// Restore the backup described by `manifest_path` into `destination`, which
/// must not exist. See the module docs for the exact guarantees.
pub fn restore_backup(
    manifest_path: &Path,
    destination: &Path,
    options: &RestoreOptions,
) -> crate::error::Result<RestoreReport> {
    if destination.exists() {
        return Err(LivenError::Config(format!(
            "restore destination {} already exists; restore never writes into an existing \
             directory",
            destination.display()
        )));
    }
    let parent = destination
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    if !parent.is_dir() {
        return Err(LivenError::Config(format!(
            "restore destination's parent {} does not exist",
            parent.display()
        )));
    }

    // 1. Verify the manifest, signature and every file.
    let verified = verify_backup_with(manifest_path, &options.trust)?;
    // 2. Coherence of the manifest itself.
    check_coherent(&verified)?;

    // 3. Copy into a staging directory beside the destination (same
    //    filesystem, so the final rename is atomic).
    let staging = staging_path(destination)?;
    // The staging directory becomes the data directory: 0700 like a new one.
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(&staging).map_err(LivenError::Io)?;
    let ledgers = collect_shred_ledgers(&verified.target, options)?;
    let result = stage_and_verify(&verified, &staging, options, &ledgers);
    let (segments, bytes, shredded_tenants) = match result {
        Ok(stats) => stats,
        Err(e) => {
            let _ = fs::remove_dir_all(&staging);
            return Err(e);
        }
    };
    test_crash_point("restore_after_verify");

    let body = &verified.manifest.body;
    let mut report = RestoreReport {
        backup_id: body.backup_id.clone(),
        cut_seq: body.cut_seq,
        destination: None,
        segments,
        bytes,
        signer_key: verified.signer_key,
        signer_trusted: verified.trusted,
        verified_only: options.verify_only,
        shred_ledgers: ledgers.files.clone(),
        shredded_tenants,
    };
    if options.verify_only {
        fs::remove_dir_all(&staging).map_err(LivenError::Io)?;
        return Ok(report);
    }

    // 5. Install atomically. Re-check: the destination must still not exist
    //    (`rename` would silently replace an empty directory).
    if destination.exists() {
        let _ = fs::remove_dir_all(&staging);
        return Err(LivenError::Config(format!(
            "restore destination {} appeared during the restore; not overwriting it",
            destination.display()
        )));
    }
    fs::rename(&staging, destination).map_err(LivenError::Io)?;
    sync_data_dir(parent).map_err(LivenError::Io)?;
    test_crash_point("restore_after_rename");
    report.destination = Some(destination.to_path_buf());
    Ok(report)
}

/// Structural checks the file hashes cannot catch.
fn check_coherent(verified: &VerifiedBackup) -> crate::error::Result<()> {
    let body = &verified.manifest.body;
    if verified.manifest.magic != BACKUP_MANIFEST_MAGIC {
        return Err(LivenError::Integrity("not a backup manifest".to_string()));
    }
    let mut ids = HashSet::new();
    let mut active = Vec::new();
    for segment in &body.segments {
        if !ids.insert(segment.id) {
            return Err(LivenError::Integrity(format!(
                "backup lists segment {} twice",
                segment.id
            )));
        }
        if segment.frame_count > 0 && segment.last_seq > body.cut_seq {
            return Err(LivenError::Integrity(format!(
                "backup segment {} holds seq {} beyond the cut {}",
                segment.id, segment.last_seq, body.cut_seq
            )));
        }
        if segment.active {
            active.push(segment);
        }
    }
    match active.as_slice() {
        [one] if one.id == body.active_segment_id && one.file_len == body.active_prefix_len => {}
        _ => {
            return Err(LivenError::Integrity(
                "backup must contain exactly one active prefix matching its cut".to_string(),
            ));
        }
    }
    let has_key_files = !body.keys.files.is_empty();
    let has_key_manifest = body.keys.files.iter().any(|f| f.name == "manifest.log");
    if has_key_files && !has_key_manifest {
        return Err(LivenError::Integrity(
            "backup lists key files but no key registry manifest".to_string(),
        ));
    }
    let mut names = HashSet::new();
    for file in &body.keys.files {
        if !names.insert(file.name.as_str()) {
            return Err(LivenError::Integrity(format!(
                "backup lists key file {} twice",
                file.name
            )));
        }
    }
    Ok(())
}

/// `.<name>.restore-<pid>-<nonce>` next to the destination.
fn staging_path(destination: &Path) -> crate::error::Result<PathBuf> {
    let name = destination
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| {
            LivenError::Config(format!(
                "restore destination {} has no usable file name",
                destination.display()
            ))
        })?;
    Ok(destination.with_file_name(format!(
        ".{name}.restore-{}-{:016x}",
        std::process::id(),
        rand::random::<u64>()
    )))
}

/// Copy every file into `staging` (re-verifying), then run the strict
/// recovery pass. Returns `(segments, bytes)` copied.
fn stage_and_verify(
    verified: &VerifiedBackup,
    staging: &Path,
    options: &RestoreOptions,
    ledgers: &ShredLedgers,
) -> crate::error::Result<(usize, u64, Vec<String>)> {
    let body = &verified.manifest.body;
    let target = &verified.target;
    let mut bytes = 0u64;

    for segment in &body.segments {
        let src = target.join(safe_relative(&segment.file)?);
        let dst = staging.join(format!("{:020}.liven", segment.id));
        copy_verified(&src, &dst, segment.file_len, &segment.content_hash)?;
        bytes += segment.file_len;
    }
    test_crash_point("restore_after_segments");

    if !body.keys.files.is_empty() {
        let keys = staging.join("keys");
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(&keys).map_err(LivenError::Io)?;
        for file in &body.keys.files {
            let src = target.join(object_path(&file.hash));
            let dst = keys.join(safe_name(&file.name)?);
            copy_verified(&src, &dst, file.len, &file.hash)?;
            restrict_permissions(&dst)?;
        }
        sync_data_dir(&keys).map_err(LivenError::Io)?;
    }

    if let Some(integrity) = &body.integrity {
        copy_verified(
            &target.join(object_path(&integrity.log_hash)),
            &staging.join(crate::integrity::INTEGRITY_LOG),
            integrity.log_len,
            &integrity.log_hash,
        )?;
        let anchors = staging.join(crate::integrity::ANCHORS_DIR);
        fs::create_dir(&anchors).map_err(LivenError::Io)?;
        for anchor in &integrity.anchors {
            copy_verified(
                &target.join(object_path(&anchor.hash)),
                &anchors.join(safe_name(&anchor.name)?),
                anchor.len,
                &anchor.hash,
            )?;
        }
        sync_data_dir(&anchors).map_err(LivenError::Io)?;
    }

    // The shred journal is always written by the engine; recreate it even if
    // the backup predates it.
    let shred_dst = staging.join(SHRED_LOG);
    if body.shred.present {
        copy_verified(
            &target.join(object_path(&body.shred.hash)),
            &shred_dst,
            body.shred.len,
            &body.shred.hash,
        )?;
    }
    sync_data_dir(staging).map_err(LivenError::Io)?;

    // 4. Strict recovery over exactly what was copied, after destroying every
    //    key a shred ledger lists (so recovery already skips those frames, and
    //    the open purges tenants left without a key).
    let cipher = match &options.cipher {
        Some(factory) => Some(factory(staging)?),
        None => None,
    };
    let mut shredded_tenants = Vec::new();
    if !ledgers.by_tenant.is_empty() && !body.keys.files.is_empty() {
        let Some(cipher) = cipher.as_deref() else {
            return Err(LivenError::Config(
                "this backup holds encryption keys and a shred ledger lists destroyed keys; \
                 restore needs the key provider to apply it"
                    .to_string(),
            ));
        };
        for (tenant, indices) in &ledgers.by_tenant {
            let (shredded, _still_active) = cipher.shred_key_indices(tenant, indices)?;
            if !shredded.is_empty() {
                shredded_tenants.push(tenant.clone());
            }
        }
        test_crash_point("restore_after_ledger_shred");
    }
    let mut integrity = options.integrity.clone().unwrap_or_default();
    integrity.enabled = integrity.enabled && body.integrity.is_some();
    integrity.verify_on_open = VerifyOnOpen::Full;
    integrity.external_anchor_path = None;
    integrity.require_external_anchor = false;
    integrity.scrub = false;
    integrity.bootstrap = false;

    let mut open = StorageOptions::new(staging)
        .recovery_mode(RecoveryMode::Strict)
        .format_version(body.format_version.max(1))
        .encryption_mode(EncryptionMode::Off)
        .integrity(integrity)
        .shutdown_snapshot(false);
    if let Some(cipher) = cipher {
        open = open.cipher(cipher);
    }
    let engine = open.open().map_err(|e| {
        LivenError::Integrity(format!(
            "restored data failed strict recovery: {e} \
             (an encrypted backup needs its key provider; a tamper-level backup needs its \
             integrity signing key)"
        ))
    })?;
    if let Some(report) = &engine.recovery_report {
        let problems = !report.truncated_segments.is_empty()
            || !report.skipped_segments.is_empty()
            || !report.dropped_keys.is_empty()
            || !report.stale_risk_frames.is_empty()
            || report.salvaged_frames > 0;
        if problems {
            return Err(LivenError::Integrity(format!(
                "restored data needed recovery actions, refusing it: {report:?}"
            )));
        }
    }
    let last = engine.last_sequence_id();
    if last > body.cut_seq {
        return Err(LivenError::Integrity(format!(
            "restored log holds seq {last}, beyond the backup cut {}",
            body.cut_seq
        )));
    }
    if !options.verify_only
        && let Some(integrity) = engine.integrity_ref()
    {
        integrity.append_event(IntegrityEvent::Restore {
            backup_id: body.backup_id.clone(),
            to_seq: body.cut_seq,
            operator: options
                .operator
                .clone()
                .unwrap_or_else(|| "liven restore".to_string()),
        })?;
    }
    drop(engine);
    sync_data_dir(staging).map_err(LivenError::Io)?;
    Ok((body.segments.len(), bytes, shredded_tenants))
}

/// Destroyed keys from every shred ledger that applies to a backup target.
struct ShredLedgers {
    files: Vec<PathBuf>,
    by_tenant: std::collections::BTreeMap<String, Vec<u32>>,
}

fn collect_shred_ledgers(
    target: &Path,
    options: &RestoreOptions,
) -> crate::error::Result<ShredLedgers> {
    let mut candidates = vec![target.join(SHRED_LEDGER)];
    if let Some(parent) = target.parent().filter(|p| !p.as_os_str().is_empty()) {
        candidates.push(parent.join(SHRED_LEDGER));
    }
    for extra in &options.shred_ledgers {
        if !extra.is_file() {
            return Err(LivenError::Config(format!(
                "shred ledger {} does not exist",
                extra.display()
            )));
        }
        candidates.push(extra.clone());
    }
    let mut files = Vec::new();
    let mut by_tenant: std::collections::BTreeMap<String, Vec<u32>> = Default::default();
    let mut seen = HashSet::new();
    for path in candidates {
        if !path.is_file() || !seen.insert(path.clone()) {
            continue;
        }
        let entries: Vec<ShredLedgerEntry> = read_shred_ledger(&path)?;
        for entry in entries {
            // Under a trust policy every applied entry must be signed by a
            // pinned key: an unsigned or foreign entry could force erasure of a
            // tenant that was never shredded.
            if options.trust.require_trusted_signature {
                let signer = entry.verified_signer().map_err(|e| {
                    LivenError::Integrity(format!(
                        "shred ledger {} entry for tenant '{}': {e}",
                        path.display(),
                        entry.tenant
                    ))
                })?;
                if !signer.is_some_and(|k| options.trust.trusted_keys.contains(&k)) {
                    return Err(LivenError::Integrity(format!(
                        "shred ledger {} has an entry for tenant '{}' that is not signed by a \
                         pinned key; refusing to apply it",
                        path.display(),
                        entry.tenant
                    )));
                }
            }
            let indices = by_tenant.entry(entry.tenant).or_default();
            if !indices.contains(&entry.index) {
                indices.push(entry.index);
            }
        }
        files.push(path);
    }
    Ok(ShredLedgers { files, by_tenant })
}

/// Stream `src` to a new file `dst`, hashing the bytes actually written, and
/// fail unless they match the manifest. Fsyncs `dst`.
fn copy_verified(
    src: &Path,
    dst: &Path,
    expected_len: u64,
    expected_hash: &str,
) -> crate::error::Result<()> {
    let mut input = File::open(src).map_err(|e| {
        LivenError::Integrity(format!("backup file {} is unreadable: {e}", src.display()))
    })?;
    let mut output = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(dst)
        .map_err(LivenError::Io)?;
    let mut hasher = blake3::Hasher::new();
    let mut buf = vec![0u8; 1 << 20];
    let mut total = 0u64;
    loop {
        let n = input.read(&mut buf).map_err(LivenError::Io)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        output.write_all(&buf[..n]).map_err(LivenError::Io)?;
        total += n as u64;
    }
    if total != expected_len
        || crate::security::hex_encode(hasher.finalize().as_bytes()) != expected_hash
    {
        return Err(LivenError::Integrity(format!(
            "backup file {} changed after verification",
            src.display()
        )));
    }
    output.sync_all().map_err(LivenError::Io)?;
    Ok(())
}

fn restrict_permissions(path: &Path) -> crate::error::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).map_err(LivenError::Io)?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}
