# HashiCorp Vault Transit provider

LivenDB can wrap per-tenant DEKs with Vault Transit instead of a local master
key. This build supports **loopback `http://`** and **Unix sockets** only; TLS to
a remote Vault is intentionally not implemented yet (no `ring`/`aws-lc-sys`).

## One-time setup

1. Enable Transit and create a key in Vault:

   ```sh
   vault secrets enable transit
   vault write -f transit/keys/liven-dek
   ```

2. Create the **local manifest-MAC key**. The key registry manifest is
   authenticated locally, so opening the database does not require Vault:

   ```sh
   liven keys init --vault --mac-path /etc/liven/manifest-mac.key
   ```

   (or set `LIVEN_MANIFEST_MAC_KEY` to a base64 32-byte key). It must live
   outside the data directory unless explicitly allowed.

3. Configure `liven.toml`:

   ```toml
   [security.encryption]
   mode = "required"          # or "on"
   provider = "vault"
   encrypt_metadata = false

   [security.encryption.vault]
   address = "http://127.0.0.1:8200"   # or unix:///run/vault-agent.sock
   key_name = "liven-dek"
   mount = "transit"
   namespace = "team-a"                # optional
   token_file = "/run/vault-agent/token" # optional; VAULT_TOKEN also works
   manifest_mac_key_path = "/etc/liven/manifest-mac.key"
   ```

## Behaviour

- The DEK is generated locally, wrapped by Vault Transit (with the registry AAD
  as `context`), and the ciphertext is stored in `keys/<n>.key`.
- `provider_id` is `BLAKE3("liven/vault-provider/v1", mount, key, namespace)`.
- On HTTP 401/403 the client re-reads `token_file` (Vault Agent rotation) and
  retries once.
- If a key registry already exists and the local manifest MAC key is missing,
  startup fails closed (`ManifestMacKeyMissing`); run `liven keys init --vault`.
- Crypto-shredding deletes the wrapped-DEK file. Vault still holds the Transit
  key; no per-DEK state remains in LivenDB.

## Tests

- Unit tests use an in-memory `VaultTransit` mock and a mock HTTP server.
- Integration test against a dev server:

  ```sh
  vault server -dev -dev-root-token-id=root
  VAULT_ADDR=http://127.0.0.1:8200 VAULT_TOKEN=root \
    cargo test --all-features --test vault_provider_tests -- --ignored
  ```
