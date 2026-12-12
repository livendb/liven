//! Optional post-quantum primitives (feature `pqc`).
//!
//! * **Hybrid KEM** — X25519 + ML-KEM-768, used for recovery-key wrapping.
//! * **Hybrid signatures** — Ed25519 + ML-DSA-65, used for hash-chain anchors.
//!
//! Both are hybrids: an attacker must break *both* halves. Crates:
//! `ml-kem` 0.3 (RustCrypto), `ml-dsa` 0.1 (RustCrypto), `x25519-dalek` 3,
//! `ed25519-dalek` 3. All pure Rust. **Audit status:** the RustCrypto PQ crates
//! are relatively new and have not had an external audit; keep this feature off
//! by default until review (see `docs/threat-model.md`).

use chacha20poly1305::aead::{Aead, Payload};
use chacha20poly1305::{KeyInit, XChaCha20Poly1305, XNonce};
use ed25519_dalek::{Signature as Ed25519Signature, Signer as _, Verifier as _};
use hkdf::Hkdf;
use ml_dsa::{
    EncodedVerifyingKey, KeyExport as _, KeyInit as _, Keypair as _, MlDsa65, Seed as MlDsaSeed,
    Signature as MlDsaSignature, SigningKey as MlDsaSigningKey, VerifyingKey as MlDsaVerifyingKey,
};
use ml_kem::kem::{Decapsulate, Encapsulate, Kem};
use ml_kem::{EncapsulationKey, MlKem768};
use rand::RngCore;
use sha2::Sha256;
use x25519_dalek::{PublicKey as X25519Public, StaticSecret};
use zeroize::Zeroizing;

use crate::cipher::{AEAD_TAG_LEN, ENVELOPE_PREFIX_LEN};

/// Hybrid X25519 + ML-KEM-768 wrapping suite.
pub const WRAP_SUITE_HYBRID_X25519_MLKEM768: u8 = 1;
/// Hybrid Ed25519 + ML-DSA-65 signature suite.
pub const SIG_SUITE_HYBRID_ED25519_MLDSA65: u8 = 1;

const X25519_LEN: usize = 32;
const MLKEM768_EK_LEN: usize = 1184;
const MLKEM768_CT_LEN: usize = 1088;
const MLKEM768_SEED_LEN: usize = 64;
const ED25519_PUB_LEN: usize = 32;
const ED25519_SIG_LEN: usize = 64;
const MLDSA65_VK_LEN: usize = 1952;
const MLDSA65_SIG_LEN: usize = 3309;
/// Length of a [`HybridVerifyKey`] (`ed25519_pub || mldsa65_vk`).
pub const HYBRID_VERIFY_KEY_LEN: usize = ED25519_PUB_LEN + MLDSA65_VK_LEN;
/// Length of a [`HybridSigningKey`] (two 32-byte seeds).
pub const HYBRID_SIGNING_KEY_LEN: usize = 64;

/// Errors from the optional PQC layer.
#[derive(Debug, thiserror::Error)]
pub enum PqcError {
    #[error("invalid PQ key: {0}")]
    InvalidKey(String),
    #[error("PQ decrypt failed (wrong key or tampered ciphertext)")]
    DecryptFailed,
    #[error("PQ signature verification failed")]
    BadSignature,
    #[error("unsupported PQ suite {0}")]
    UnsupportedSuite(u8),
}

pub type Result<T> = std::result::Result<T, PqcError>;

fn random32() -> [u8; 32] {
    let mut out = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut out);
    out
}

fn random24() -> [u8; 24] {
    let mut out = [0u8; 24];
    rand::rngs::OsRng.fill_bytes(&mut out);
    out
}

fn derive_kek(x_shared: &[u8; 32], pq_shared: &[u8], context: &[u8]) -> Zeroizing<[u8; 32]> {
    let mut ikm = Zeroizing::new([0u8; 64]);
    ikm[..32].copy_from_slice(x_shared);
    ikm[32..].copy_from_slice(&pq_shared[..32]);
    let hk = Hkdf::<Sha256>::new(Some(context), &ikm[..]);
    let mut out = Zeroizing::new([0u8; 32]);
    hk.expand(b"liven/pqc/hybrid-wrap/v1", &mut out[..])
        .expect("32-byte HKDF output");
    out
}

// ───────────────────────── hybrid recovery KEM ─────────────────────────

/// Hybrid recovery secret key (X25519 static secret + ML-KEM-768 seed).
pub struct HybridRecoverySecret {
    x25519: [u8; X25519_LEN],
    mlkem_seed: [u8; MLKEM768_SEED_LEN],
}

/// Hybrid recovery public key, `x25519_pub || mlkem768_ek` (1216 bytes).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HybridRecoveryPublic(Vec<u8>);

impl HybridRecoverySecret {
    /// Generate a fresh recovery keypair.
    pub fn generate() -> (Self, HybridRecoveryPublic) {
        let x25519 = random32();
        let (dk, ek) = MlKem768::generate_keypair();
        let mlkem_seed: [u8; MLKEM768_SEED_LEN] = dk.to_bytes().into();
        let x_pub = X25519Public::from(&StaticSecret::from(x25519)).to_bytes();
        let ek_bytes = ek.to_bytes();
        let mut public = Vec::with_capacity(X25519_LEN + MLKEM768_EK_LEN);
        public.extend_from_slice(&x_pub);
        public.extend_from_slice(ek_bytes.as_ref());
        (Self { x25519, mlkem_seed }, HybridRecoveryPublic(public))
    }

    /// Encode the secret as `x25519_secret || mlkem_seed` (96 bytes). Keep it
    /// offline; it is zeroized on drop.
    pub fn to_bytes(&self) -> Zeroizing<[u8; X25519_LEN + MLKEM768_SEED_LEN]> {
        let mut out = Zeroizing::new([0u8; X25519_LEN + MLKEM768_SEED_LEN]);
        out[..X25519_LEN].copy_from_slice(&self.x25519);
        out[X25519_LEN..].copy_from_slice(&self.mlkem_seed);
        out
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        if bytes.len() != X25519_LEN + MLKEM768_SEED_LEN {
            return Err(PqcError::InvalidKey("recovery secret length".into()));
        }
        let mut x25519 = [0u8; X25519_LEN];
        x25519.copy_from_slice(&bytes[..X25519_LEN]);
        let mut mlkem_seed = [0u8; MLKEM768_SEED_LEN];
        mlkem_seed.copy_from_slice(&bytes[X25519_LEN..]);
        Ok(Self { x25519, mlkem_seed })
    }

    /// Open a blob produced by [`HybridRecoveryPublic::seal`].
    pub fn open(&self, blob: &[u8], context: &[u8]) -> Result<Zeroizing<Vec<u8>>> {
        let header = 1 + X25519_LEN + MLKEM768_CT_LEN + 24;
        if blob.len() < header + AEAD_TAG_LEN {
            return Err(PqcError::DecryptFailed);
        }
        if blob[0] != WRAP_SUITE_HYBRID_X25519_MLKEM768 {
            return Err(PqcError::UnsupportedSuite(blob[0]));
        }
        let eph_pub = X25519Public::from(
            <[u8; X25519_LEN]>::try_from(&blob[1..1 + X25519_LEN])
                .map_err(|_| PqcError::InvalidKey("ephemeral key".into()))?,
        );
        let ct_start = 1 + X25519_LEN;
        let mlkem_ct = &blob[ct_start..ct_start + MLKEM768_CT_LEN];
        let nonce_start = ct_start + MLKEM768_CT_LEN;
        let nonce = &blob[nonce_start..nonce_start + 24];
        let ciphertext = &blob[nonce_start + 24..];

        let secret = StaticSecret::from(self.x25519);
        let x_shared = secret.diffie_hellman(&eph_pub);
        if x_shared.as_bytes() == &[0u8; 32] {
            return Err(PqcError::InvalidKey("low-order X25519 point".into()));
        }
        let seed = ml_kem::Seed::try_from(&self.mlkem_seed[..])
            .map_err(|_| PqcError::InvalidKey("ML-KEM seed".into()))?;
        let dk = ml_kem::DecapsulationKey::<MlKem768>::from_seed(seed);
        let pq_shared = dk
            .decapsulate_slice(mlkem_ct)
            .map_err(|_| PqcError::DecryptFailed)?;
        let kek = derive_kek(x_shared.as_bytes(), pq_shared.as_ref(), context);
        let cipher = XChaCha20Poly1305::new_from_slice(&kek[..])
            .map_err(|_| PqcError::InvalidKey("KEK length".into()))?;
        let plaintext = cipher
            .decrypt(
                XNonce::from_slice(nonce),
                Payload {
                    msg: ciphertext,
                    aad: context,
                },
            )
            .map_err(|_| PqcError::DecryptFailed)?;
        Ok(Zeroizing::new(plaintext))
    }
}

impl HybridRecoveryPublic {
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        if bytes.len() != X25519_LEN + MLKEM768_EK_LEN {
            return Err(PqcError::InvalidKey("recovery public length".into()));
        }
        Ok(Self(bytes.to_vec()))
    }

    /// Seal `plaintext` (normally a master key or DEK) to this recovery key.
    pub fn seal(&self, plaintext: &[u8], context: &[u8]) -> Result<Vec<u8>> {
        let x_pub = X25519Public::from(
            <[u8; X25519_LEN]>::try_from(&self.0[..X25519_LEN])
                .map_err(|_| PqcError::InvalidKey("recipient X25519 key".into()))?,
        );
        let ek_bytes = &self.0[X25519_LEN..];
        let ek_key = ml_kem::array::Array::try_from(ek_bytes)
            .map_err(|_| PqcError::InvalidKey("ML-KEM encapsulation key".into()))?;
        let ek = EncapsulationKey::<MlKem768>::new(&ek_key)
            .map_err(|_| PqcError::InvalidKey("ML-KEM encapsulation key".into()))?;

        let eph = StaticSecret::from(random32());
        let eph_pub = X25519Public::from(&eph);
        let x_shared = eph.diffie_hellman(&x_pub);
        if x_shared.as_bytes() == &[0u8; 32] {
            return Err(PqcError::InvalidKey("low-order X25519 point".into()));
        }
        let (mlkem_ct, pq_shared) = ek.encapsulate();
        let kek = derive_kek(x_shared.as_bytes(), pq_shared.as_ref(), context);
        let cipher = XChaCha20Poly1305::new_from_slice(&kek[..])
            .map_err(|_| PqcError::InvalidKey("KEK length".into()))?;
        let nonce = random24();
        let ciphertext = cipher
            .encrypt(
                XNonce::from_slice(&nonce),
                Payload {
                    msg: plaintext,
                    aad: context,
                },
            )
            .map_err(|_| PqcError::DecryptFailed)?;

        let mut out = Vec::with_capacity(1 + X25519_LEN + MLKEM768_CT_LEN + 24 + ciphertext.len());
        out.push(WRAP_SUITE_HYBRID_X25519_MLKEM768);
        out.extend_from_slice(&eph_pub.to_bytes());
        out.extend_from_slice(mlkem_ct.as_ref());
        out.extend_from_slice(&nonce);
        out.extend_from_slice(&ciphertext);
        Ok(out)
    }
}

/// Diagnostic: the envelope overhead added by the hybrid wrap.
pub const HYBRID_WRAP_OVERHEAD: usize =
    ENVELOPE_PREFIX_LEN - 24 + X25519_LEN + MLKEM768_CT_LEN + 24 + AEAD_TAG_LEN;

/// AAD/context for a master-key recovery export.
pub const RECOVERY_CONTEXT: &[u8] = b"liven/recovery/v1";

/// Seal a 32-byte master key to an offline hybrid recovery public key.
pub fn export_master_key(master: &[u8; 32], recovery: &HybridRecoveryPublic) -> Result<Vec<u8>> {
    recovery.seal(master, RECOVERY_CONTEXT)
}

/// Unseal a recovery export with its hybrid secret key.
pub fn unseal_master_key(
    secret: &HybridRecoverySecret,
    blob: &[u8],
) -> Result<Zeroizing<[u8; 32]>> {
    let plaintext = secret.open(blob, RECOVERY_CONTEXT)?;
    if plaintext.len() != 32 {
        return Err(PqcError::InvalidKey(
            "recovery export is not a 32-byte key".into(),
        ));
    }
    let mut key = Zeroizing::new([0u8; 32]);
    key.copy_from_slice(&plaintext);
    Ok(key)
}

/// Rewrap a recovery export from one recovery keypair to another without
/// exposing the master key to disk. This is the `keys recovery-rewrap` path.
pub fn rewrap_recovery_export(
    old_secret: &HybridRecoverySecret,
    blob: &[u8],
    new_public: &HybridRecoveryPublic,
) -> Result<Vec<u8>> {
    let master = unseal_master_key(old_secret, blob)?;
    export_master_key(&master, new_public)
}

// ───────────────────────── hybrid signatures ─────────────────────────

/// Hybrid signing key (Ed25519 seed + ML-DSA-65 seed).
pub struct HybridSigningKey {
    ed25519: [u8; 32],
    mldsa: [u8; 32],
}

/// Hybrid verify key, `ed25519_pub || mldsa65_vk` (1984 bytes).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HybridVerifyKey(Vec<u8>);

impl HybridSigningKey {
    pub fn generate() -> (Self, HybridVerifyKey) {
        let key = Self {
            ed25519: random32(),
            mldsa: random32(),
        };
        let public = key.public();
        (key, public)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        if bytes.len() != 64 {
            return Err(PqcError::InvalidKey("hybrid signing key length".into()));
        }
        let mut ed25519 = [0u8; 32];
        ed25519.copy_from_slice(&bytes[..32]);
        let mut mldsa = [0u8; 32];
        mldsa.copy_from_slice(&bytes[32..]);
        Ok(Self { ed25519, mldsa })
    }

    pub fn to_bytes(&self) -> Zeroizing<[u8; 64]> {
        let mut out = Zeroizing::new([0u8; 64]);
        out[..32].copy_from_slice(&self.ed25519);
        out[32..].copy_from_slice(&self.mldsa);
        out
    }

    pub fn public(&self) -> HybridVerifyKey {
        let ed = ed25519_dalek::SigningKey::from_bytes(&self.ed25519);
        let mldsa_seed = MlDsaSeed::from(self.mldsa);
        let mldsa = MlDsaSigningKey::<MlDsa65>::from_seed(&mldsa_seed);
        let mut bytes = Vec::with_capacity(ED25519_PUB_LEN + MLDSA65_VK_LEN);
        bytes.extend_from_slice(ed.verifying_key().as_bytes());
        bytes.extend_from_slice(mldsa.verifying_key().to_bytes().as_ref());
        HybridVerifyKey(bytes)
    }

    /// Sign with both halves; output is `suite || ed25519_sig || mldsa_sig`.
    pub fn sign(&self, message: &[u8]) -> Vec<u8> {
        let ed = ed25519_dalek::SigningKey::from_bytes(&self.ed25519);
        let ed_sig = ed.sign(message);
        let mldsa_seed = MlDsaSeed::from(self.mldsa);
        let mldsa = MlDsaSigningKey::<MlDsa65>::from_seed(&mldsa_seed);
        let mldsa_sig = mldsa.sign(message);
        let mut out = Vec::with_capacity(1 + ED25519_SIG_LEN + MLDSA65_SIG_LEN);
        out.push(SIG_SUITE_HYBRID_ED25519_MLDSA65);
        out.extend_from_slice(&ed_sig.to_bytes());
        out.extend_from_slice(mldsa_sig.encode().as_ref());
        out
    }
}

impl HybridVerifyKey {
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        if bytes.len() != ED25519_PUB_LEN + MLDSA65_VK_LEN {
            return Err(PqcError::InvalidKey("hybrid verify key length".into()));
        }
        Ok(Self(bytes.to_vec()))
    }

    /// Verify both halves; both must be valid.
    pub fn verify(&self, message: &[u8], signature: &[u8]) -> Result<()> {
        if signature.len() != 1 + ED25519_SIG_LEN + MLDSA65_SIG_LEN {
            return Err(PqcError::BadSignature);
        }
        if signature[0] != SIG_SUITE_HYBRID_ED25519_MLDSA65 {
            return Err(PqcError::UnsupportedSuite(signature[0]));
        }
        let ed_pub = ed25519_dalek::VerifyingKey::from_bytes(
            &<[u8; ED25519_PUB_LEN]>::try_from(&self.0[..ED25519_PUB_LEN])
                .map_err(|_| PqcError::InvalidKey("ed25519 public key".into()))?,
        )
        .map_err(|_| PqcError::InvalidKey("ed25519 public key".into()))?;
        let ed_sig = Ed25519Signature::from_bytes(
            &<[u8; ED25519_SIG_LEN]>::try_from(&signature[1..1 + ED25519_SIG_LEN])
                .map_err(|_| PqcError::BadSignature)?,
        );
        ed_pub
            .verify_strict(message, &ed_sig)
            .map_err(|_| PqcError::BadSignature)?;

        let vk_bytes = &self.0[ED25519_PUB_LEN..];
        let vk_key = EncodedVerifyingKey::<MlDsa65>::try_from(vk_bytes)
            .map_err(|_| PqcError::InvalidKey("mldsa public key".into()))?;
        let vk = MlDsaVerifyingKey::<MlDsa65>::new(&vk_key);
        let mldsa_sig = MlDsaSignature::<MlDsa65>::try_from(&signature[1 + ED25519_SIG_LEN..])
            .map_err(|_| PqcError::BadSignature)?;
        vk.verify(message, &mldsa_sig)
            .map_err(|_| PqcError::BadSignature)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hybrid_kem_roundtrip_and_context_binding() {
        let (secret, public) = HybridRecoverySecret::generate();
        let plaintext = [42u8; 32];
        let blob = public.seal(&plaintext, b"liven/recovery/v1").unwrap();
        assert_eq!(
            secret.open(&blob, b"liven/recovery/v1").unwrap()[..],
            plaintext
        );
        assert!(secret.open(&blob, b"other").is_err());
        let mut tampered = blob.clone();
        let last = tampered.len() - 1;
        tampered[last] ^= 1;
        assert!(secret.open(&tampered, b"liven/recovery/v1").is_err());
    }

    #[test]
    fn hybrid_signatures_verify_and_reject_tampering() {
        let (signing, verify) = HybridSigningKey::generate();
        let message = b"segment-hash-chain-anchor";
        let sig = signing.sign(message);
        verify.verify(message, &sig).unwrap();
        verify.verify(b"other", &sig).unwrap_err();
        let mut tampered = sig.clone();
        let last = tampered.len() - 1;
        tampered[last] ^= 1;
        verify.verify(message, &tampered).unwrap_err();
    }

    #[test]
    fn recovery_export_can_be_rewrapped() {
        let (secret_a, public_a) = HybridRecoverySecret::generate();
        let (secret_b, public_b) = HybridRecoverySecret::generate();
        let master = [5u8; 32];
        let blob = export_master_key(&master, &public_a).unwrap();
        assert_eq!(unseal_master_key(&secret_a, &blob).unwrap()[..], master);

        let rewrapped = rewrap_recovery_export(&secret_a, &blob, &public_b).unwrap();
        assert_eq!(
            unseal_master_key(&secret_b, &rewrapped).unwrap()[..],
            master
        );
        assert!(unseal_master_key(&secret_a, &rewrapped).is_err());
    }

    #[test]
    fn hybrid_keys_roundtrip_through_bytes() {
        let (secret, public) = HybridRecoverySecret::generate();
        let secret2 = HybridRecoverySecret::from_bytes(&secret.to_bytes()[..]).unwrap();
        let public2 = HybridRecoveryPublic::from_bytes(public.as_bytes()).unwrap();
        let blob = public2.seal(b"k", b"ctx").unwrap();
        assert_eq!(secret2.open(&blob, b"ctx").unwrap()[..], b"k"[..]);

        let (signing, verify) = HybridSigningKey::generate();
        let signing2 = HybridSigningKey::from_bytes(&signing.to_bytes()[..]).unwrap();
        let verify2 = HybridVerifyKey::from_bytes(verify.as_bytes()).unwrap();
        let sig = signing2.sign(b"m");
        verify2.verify(b"m", &sig).unwrap();
    }
}
