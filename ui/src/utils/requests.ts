import { getDbApiUrl } from "./api";

// 1. Submit Symmetric Auth Key Login
export async function submitSystemLogin(
  token: string,
): Promise<{ status: string; user_id: string; permissions: string }> {
  const res = await fetch(getDbApiUrl("/api/system/auth/login"), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ token }),
    credentials: "include", // Ensures that the secure session cookie gets set
  });

  if (!res.ok) {
    const text = await res.text();
    throw new Error(text || "Authentication failed. Invalid auth key.");
  }

  return res.json();
}

// 1.5. Submit Session Auth Logout
export async function submitSystemLogout(): Promise<{
  status: string;
  message: string;
}> {
  const res = await fetch(getDbApiUrl("/api/system/auth/logout"), {
    method: "POST",
    credentials: "include", // Transmits and handles the cleared session cookie
  });

  if (!res.ok) {
    const text = await res.text();
    throw new Error(text || "Logout failed.");
  }

  return res.json();
}

// 2. Fetch Cookie-based Session Auth Status
export async function fetchAuthStatus(): Promise<{
  authenticated: boolean;
  user_id?: string;
  role?: string;
}> {
  const res = await fetch(getDbApiUrl("/api/system/auth/status"), {
    method: "GET",
    credentials: "include", // Ensures the session cookie is transmitted
  });

  if (!res.ok) {
    const text = await res.text();
    throw new Error(text || "Failed to fetch authentication status.");
  }

  return res.json();
}

export interface StreamRule {
  stream: string;
  capabilities: string[];
}

export interface AuthKeyRecord {
  key_id: string;
  role: string;
  auth_key: string; // BLAKE3 hex storage hash
  status: string; // 'active', 'revoked'
  allowed_tags?: number[];
  stream_rules?: StreamRule[];
}

export interface GenerateKeyResponse {
  key_id: string;
  role: string;
  auth_key_hash: string;
  status: string;
  raw_key: string;
  stream_rules?: StreamRule[];
}

// 3. Fetch Listed Symmetric Auth Keys (Admin only)
export async function fetchAuthKeys(): Promise<AuthKeyRecord[]> {
  const res = await fetch(getDbApiUrl("/api/system/auth/keys"), {
    method: "GET",
    credentials: "include",
  });

  if (!res.ok) {
    const text = await res.text();
    throw new Error(text || "Failed to fetch keys.");
  }

  return res.json();
}

export interface BackupListEntry {
  name: string;
  backup_id: string;
  created_ms: number;
  cut_seq: number;
  sealed_segments: number;
  active_prefix_bytes: number;
  manifest: string;
  signed: boolean;
}

export interface BackupListResponse {
  enabled: boolean;
  backups: BackupListEntry[];
}

// 3.5. List Available Backups (Admin only)
export async function fetchBackups(): Promise<BackupListResponse> {
  const res = await fetch(getDbApiUrl("/api/system/backups"), {
    method: "GET",
    credentials: "include",
  });

  if (!res.ok) {
    const text = await res.text();
    throw new Error(text || "Failed to fetch backups.");
  }

  return res.json();
}

export interface RestoreBackupResponse {
  backup_id: string;
  destination: string | null;
  cut_seq: number;
  segments: number;
  bytes: number;
  signer_trusted: boolean;
  shredded_tenants: string[];
}

// 3.6. Restore a Backup into a New Directory (Admin only)
export async function restoreBackup(
  name: string,
  backupId: string,
  target: string,
): Promise<RestoreBackupResponse> {
  const res = await fetch(getDbApiUrl("/api/system/backups/restore"), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      name,
      backup_id: backupId,
      target,
    }),
    credentials: "include",
  });

  if (!res.ok) {
    const text = await res.text();
    throw new Error(text || "Failed to restore backup.");
  }

  return res.json();
}

// 4. Generate a New Symmetric Auth Key
export async function generateAuthKey(
  keyId: string,
  role: string,
  streamRules?: StreamRule[],
): Promise<GenerateKeyResponse> {
  const res = await fetch(getDbApiUrl("/api/system/auth/keys"), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      key_id: keyId,
      role,
      stream_rules: streamRules ?? [],
    }),
    credentials: "include",
  });

  if (!res.ok) {
    const text = await res.text();
    throw new Error(text || "Failed to generate auth key.");
  }

  return res.json();
}

// 4.5. Revoke an Existing Auth Key
export async function revokeAuthKey(
  keyId: string,
): Promise<{ status: string }> {
  const res = await fetch(getDbApiUrl("/api/system/auth/keys/revoke"), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ key_id: keyId }),
    credentials: "include",
  });

  if (!res.ok) {
    const text = await res.text();
    throw new Error(text || "Failed to revoke key.");
  }

  return res.json();
}

// 5. Change a key's role (admin only)
export async function submitRoleChange(
  keyId: string,
  role: string,
  streamRules?: StreamRule[],
): Promise<{
  status: string;
  key_id: string;
  new_role: string;
  new_stream_rules?: StreamRule[];
}> {
  const res = await fetch(getDbApiUrl("/api/system/auth/keys/role"), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      key_id: keyId,
      role,
      stream_rules: streamRules ?? [],
    }),
    credentials: "include",
  });
  if (!res.ok) {
    const text = await res.text();
    throw new Error(text || "Failed to update access.");
  }
  return res.json();
}
