# Key rotation

LivenDB encrypts each tenant's records with that tenant's **data key** (DEK).
The data keys are stored wrapped by the **master key** (local file or Vault
Transit). Both can be rotated.

## Tenant data key

```sh
liven keys rotate-tenant <tenant> [--auth-key <admin key>]   # online or offline
```

Also `Liven::rotate_tenant_key`, `StorageEngine::rotate_tenant_key` and the
admin-only query `rotate_tenant_key("<tenant>")`.

A new data key becomes the tenant's active key; new writes use it. Existing
records are not rewritten and stay readable with the older keys, which are kept
until the tenant is shredded (`shred_tenant` destroys every generation).

## Master key (local provider)

```sh
liven keys rotate-master [--config <path>]            # server stopped
liven keys rotate-master --new-key <file>             # bring your own key
```

Every active data key is unwrapped with the current master key and re-wrapped
with the new one, and the key manifest is re-authenticated with the new key.
Records are not rewritten. Without `--new-key`, the command generates the new
key as `<master_key_path>.new`, keeps the old one as
`<master_key_path>.old-<unix time>` and installs the new one at
`master_key_path`. With `LIVEN_MASTER_KEY`, pass `--new-key` and then update the
secret.

**Crash safety.** The new key files and manifest are written and fsynced in
`keys/rotate/`, then `keys/rotate/COMMIT` is written, then the files are renamed
into place. A crash before `COMMIT` leaves the old state (the staging directory
is discarded on the next open). A crash after it is completed on the next open,
which then needs the new key; re-running `rotate-master` finishes the key-file
swap.

**Backups** taken before a rotation hold data keys wrapped by the old master
key: keep the `.old-*` file for as long as you keep those backups.

## Vault Transit

Rotate the Transit key in Vault (`vault write -f transit/keys/<name>/rotate`).
Vault keeps older key versions for decryption.
