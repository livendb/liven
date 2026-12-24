import { useEffect, useState } from "react";
import {
  AlertCircle,
  AlertTriangle,
  Check,
  Copy,
  Edit3,
  Key,
  Lock,
  Plus,
  RefreshCw,
  Trash2,
  Unlock,
  X,
} from "lucide-react";
import {
  AuthKeyRecord,
  GenerateKeyResponse,
  StreamRule,
  fetchAuthKeys,
  generateAuthKey,
  revokeAuthKey,
  submitRoleChange,
} from "../utils/requests";
import { errorMessage } from "../utils/errors";
import { Card, Modal, PageHeader, Pill } from "../components/ui";

export interface SecurityProps {
  addActivity: (
    message: string,
    category: "storage" | "query" | "server" | "stream",
    type?: "info" | "success" | "warn" | "error",
  ) => void;
  currentKeyId?: string | null;
}

const ROLES = [
  { role: "read-only", desc: "Query and browse streams" },
  { role: "write", desc: "Read and write records" },
  { role: "write-delete", desc: "Read, write, and delete records" },
  { role: "admin", desc: "Manage keys and all data" },
];

const ROLE_CAPABILITIES: Record<string, string[]> = {
  "read-only": ["read"],
  write: ["read", "insert"],
  "write-delete": ["read", "insert", "delete"],
  admin: ["read", "insert", "delete"],
};

const CAPABILITIES = ["read", "insert", "delete"] as const;

function validateRules(rules: StreamRule[]): string {
  for (let i = 0; i < rules.length; i++) {
    const stream = rules[i].stream.trim();
    if (!stream) {
      return `Stream rule ${i + 1}: enter a stream name or pattern.`;
    }
    if (!/^[^*]*\*?$/.test(stream)) {
      return `Stream rule ${i + 1}: use an exact name or one trailing '*'.`;
    }
  }
  return "";
}

function normalizedRules(rules: StreamRule[]): StreamRule[] {
  return rules
    .filter((rule) => rule.stream.trim())
    .map((rule) => ({
      stream: rule.stream.trim(),
      capabilities: [...rule.capabilities].sort(),
    }));
}

function rulesEqual(a: StreamRule[], b?: StreamRule[]): boolean {
  return JSON.stringify(normalizedRules(a)) === JSON.stringify(normalizedRules(b || []));
}

function filterRulesForRole(rules: StreamRule[], role: string): StreamRule[] {
  const allowed = ROLE_CAPABILITIES[role] || [];
  return rules.map((rule) => ({
    ...rule,
    capabilities: rule.capabilities.filter((cap) => allowed.includes(cap)),
  }));
}

function RoleCards({
  name,
  value,
  onChange,
}: {
  name: string;
  value: string;
  onChange: (role: string) => void;
}) {
  return (
    <fieldset className="flex flex-col gap-1.5">
      <legend className="mb-1 text-[12.5px] text-muted">
        Capability role
      </legend>
      <div className="grid gap-2 sm:grid-cols-2">
        {ROLES.map((item) => (
          <label
            key={item.role}
            className={`card cursor-pointer px-3 py-2.5 ${
              value === item.role ? "border-accent bg-accent-soft" : ""
            }`}
          >
            <input
              type="radio"
              name={name}
              className="sr-only"
              checked={value === item.role}
              onChange={() => onChange(item.role)}
            />
            <b className="text-[13px]">{item.role}</b>
            <div className="text-[12px] text-faint">{item.desc}</div>
          </label>
        ))}
      </div>
    </fieldset>
  );
}

function StreamRulesEditor({
  role,
  rules,
  onChange,
}: {
  role: string;
  rules: StreamRule[];
  onChange: (rules: StreamRule[]) => void;
}) {
  const allowed = ROLE_CAPABILITIES[role] || [];
  const update = (index: number, patch: Partial<StreamRule>) =>
    onChange(rules.map((rule, i) => (i === index ? { ...rule, ...patch } : rule)));

  return (
    <div className="flex flex-col gap-2">
      <div className="flex items-center justify-between gap-2">
        <span className="text-[12.5px] text-muted">Stream rules</span>
        <button
          type="button"
          className="btn btn-sm"
          onClick={() =>
            onChange([
              ...rules,
              {
                stream: "",
                capabilities: allowed[0] ? [allowed[0]] : [],
              },
            ])
          }
        >
          <Plus size={12} /> Add rule
        </button>
      </div>
      {rules.length === 0 ? (
        <p className="rounded-lg border border-dashed border-line px-3 py-2 text-[12px] text-faint">
          No rules — all streams are allowed by this role.
        </p>
      ) : (
        <div className="flex flex-col gap-2">
          {rules.map((rule, index) => (
            <div
              key={index}
              className="flex flex-wrap items-center gap-2 rounded-lg border border-line bg-sunken p-2"
            >
              <input
                className="input h-8 min-w-[150px] flex-1 font-mono"
                placeholder="stream or prefix-*"
                aria-label={`Stream rule ${index + 1} pattern`}
                value={rule.stream}
                onChange={(e) => update(index, { stream: e.target.value })}
              />
              <div className="flex items-center gap-2">
                {CAPABILITIES.map((cap) => {
                  const enabled = allowed.includes(cap);
                  return (
                    <label
                      key={cap}
                      className={`inline-flex items-center gap-1 text-[11.5px] ${
                        enabled
                          ? "text-muted"
                          : "cursor-not-allowed text-faint opacity-50"
                      }`}
                    >
                      <input
                        type="checkbox"
                        className="accent-accent"
                        disabled={!enabled}
                        checked={rule.capabilities.includes(cap)}
                        onChange={(e) =>
                          update(index, {
                            capabilities: e.target.checked
                              ? Array.from(
                                  new Set([...rule.capabilities, cap]),
                                )
                              : rule.capabilities.filter((c) => c !== cap),
                          })
                        }
                      />
                      {cap}
                    </label>
                  );
                })}
              </div>
              <button
                type="button"
                aria-label={`Remove stream rule ${index + 1}`}
                className="rounded p-1 text-faint hover:text-bad"
                onClick={() =>
                  onChange(rules.filter((_, i) => i !== index))
                }
              >
                <X size={14} />
              </button>
            </div>
          ))}
        </div>
      )}
      <span className="text-[11.5px] text-faint">
        Use exact stream names or one trailing *. Capabilities are limited by
        the selected role.
      </span>
    </div>
  );
}

export default function Security({
  addActivity,
  currentKeyId,
}: SecurityProps) {
  const [securityMode, setSecurityMode] = useState<string>("auth_key");
  const [keys, setKeys] = useState<AuthKeyRecord[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");

  const [isGenOpen, setIsGenOpen] = useState(false);
  const [newKeyId, setNewKeyId] = useState("");
  const [newKeyRole, setNewKeyRole] = useState("write");
  const [newKeyRules, setNewKeyRules] = useState<StreamRule[]>([]);
  const [genLoading, setGenLoading] = useState(false);
  const [genError, setGenError] = useState("");
  const [generated, setGenerated] = useState<GenerateKeyResponse | null>(null);
  const [copied, setCopied] = useState(false);

  const [keyToChangeRole, setKeyToChangeRole] =
    useState<AuthKeyRecord | null>(null);
  const [newRole, setNewRole] = useState("read-only");
  const [newRoleRules, setNewRoleRules] = useState<StreamRule[]>([]);
  const [roleLoading, setRoleLoading] = useState(false);
  const [roleError, setRoleError] = useState("");

  const [keyToRevoke, setKeyToRevoke] = useState<string | null>(null);
  const [revokeLoading, setRevokeLoading] = useState(false);
  const [revokeError, setRevokeError] = useState("");

  const load = async (silent = false) => {
    if (!silent) setLoading(true);
    setError("");
    try {
      const configRes = await fetch("/api/system/config");
      if (configRes.ok) {
        const config = await configRes.json();
        setSecurityMode(config.security?.mode || "auth_key");
      }
      const data = await fetchAuthKeys();
      data.sort((a, b) => {
        if (a.status === "active" && b.status !== "active") return -1;
        if (a.status !== "active" && b.status === "active") return 1;
        return a.key_id.localeCompare(b.key_id);
      });
      setKeys(data);
    } catch (err) {
      setError(errorMessage(err, "Failed to load keys."));
    } finally {
      if (!silent) setLoading(false);
    }
  };

  useEffect(() => {
    void Promise.resolve().then(() => load());
  }, []);

  const closeGenerate = () => {
    if (generated && !copied) {
      if (
        !window.confirm(
          "Have you copied the new key? It will not be shown again.",
        )
      ) {
        return;
      }
    }
    setIsGenOpen(false);
    setNewKeyId("");
    setNewKeyRole("write");
    setNewKeyRules([]);
    setGenerated(null);
    setGenError("");
    setCopied(false);
    void load(true);
  };

  const submitGenerate = async (e: React.FormEvent) => {
    e.preventDefault();
    const id = newKeyId.trim();
    if (!id) {
      setGenError("Key identifier is required.");
      return;
    }
    const ruleError = validateRules(newKeyRules);
    if (ruleError) {
      setGenError(ruleError);
      return;
    }
    setGenError("");
    setGenLoading(true);
    try {
      const rules = normalizedRules(newKeyRules);
      const result = await generateAuthKey(id, newKeyRole, rules);
      setGenerated(result);
      setCopied(false);
      setKeys((prev) => [
        ...prev.filter((record) => record.key_id !== result.key_id),
        {
          key_id: result.key_id,
          role: result.role,
          auth_key: result.auth_key_hash,
          status: result.status,
          stream_rules: result.stream_rules || rules,
        },
      ]);
      addActivity(`Generated key "${id}" (${newKeyRole}).`, "server", "success");
      await load(true);
    } catch (err) {
      setGenError(errorMessage(err, "Failed to generate key."));
    } finally {
      setGenLoading(false);
    }
  };

  const copyKey = async () => {
    if (!generated) return;
    try {
      await navigator.clipboard.writeText(generated.raw_key);
      setCopied(true);
      addActivity(`Copied new key "${generated.key_id}" to clipboard.`, "server", "info");
    } catch {
      setGenError("Copy failed. Select the key and copy it manually.");
    }
  };

  const submitRevoke = async () => {
    if (!keyToRevoke) return;
    setRevokeLoading(true);
    setRevokeError("");
    try {
      await revokeAuthKey(keyToRevoke);
      addActivity(`Revoked key "${keyToRevoke}".`, "server", "warn");
      setKeyToRevoke(null);
      await load(true);
    } catch (err) {
      setRevokeError(errorMessage(err, "Failed to revoke key."));
    } finally {
      setRevokeLoading(false);
    }
  };

  const submitRole = async () => {
    if (!keyToChangeRole) return;
    const ruleError = validateRules(newRoleRules);
    if (ruleError) {
      setRoleError(ruleError);
      return;
    }
    setRoleLoading(true);
    setRoleError("");
    try {
      await submitRoleChange(
        keyToChangeRole.key_id,
        newRole,
        normalizedRules(newRoleRules),
      );
      addActivity(
        `Changed role for "${keyToChangeRole.key_id}" to ${newRole}.`,
        "server",
        "success",
      );
      setKeyToChangeRole(null);
      await load(true);
    } catch (err) {
      setRoleError(errorMessage(err, "Failed to change role."));
    } finally {
      setRoleLoading(false);
    }
  };

  const rulesLabel = (record: AuthKeyRecord) => {
    if (!record.stream_rules || record.stream_rules.length === 0) {
      return "all streams";
    }
    return record.stream_rules
      .map((r) => `${r.stream}: ${r.capabilities.join(",") || "none"}`)
      .join(" · ");
  };

  return (
    <>
      <PageHeader
        title="Keys and access"
        actions={
          <>
            <button
              type="button"
              className="btn"
              onClick={() => void load()}
              disabled={loading}
            >
              <RefreshCw size={14} className={loading ? "animate-spin" : ""} />
              Refresh
            </button>
            <button
              type="button"
              className="btn btn-primary"
              onClick={() => {
                setGenerated(null);
                setGenError("");
                setNewKeyId("");
                setNewKeyRole("write");
                setNewKeyRules([]);
                setIsGenOpen(true);
              }}
            >
              <Plus size={14} /> Generate key
            </button>
          </>
        }
      />

      {securityMode === "none" && (
        <div className="flex items-start gap-3 rounded-lg border border-warn/30 bg-warn-soft px-4 py-3 text-[12.5px] text-warn">
          <Unlock size={16} className="mt-0.5 shrink-0" />
          <span>
            Authentication is disabled (<code>security.mode = "none"</code>).
            Keep this configuration for local development only.
          </span>
        </div>
      )}

      {error && (
        <div
          role="alert"
          className="flex items-start gap-3 rounded-lg border border-bad/30 bg-bad-soft px-4 py-3 text-[12.5px] text-bad"
        >
          <AlertCircle size={16} className="mt-0.5 shrink-0" />
          <span>{error}</span>
        </div>
      )}

      <Card className="overflow-x-auto">
        <div className="flex items-center justify-between border-b border-hair px-4 py-3">
          <span className="inline-flex items-center gap-2 text-[13px] font-semibold">
            {securityMode === "none" ? <Unlock size={14} /> : <Lock size={14} />}
            Access keys
          </span>
          <Pill tone={securityMode === "none" ? "warn" : "neutral"}>
            mode: {securityMode}
          </Pill>
        </div>

        {loading ? (
          <div className="flex items-center justify-center gap-2 py-16 text-[13px] text-muted">
            <RefreshCw size={16} className="animate-spin" />
            Loading keys...
          </div>
        ) : keys.length === 0 ? (
          <div className="flex flex-col items-center justify-center gap-2 py-16 text-muted">
            <Key size={24} className="text-faint" />
            <span className="text-[13px]">No keys found.</span>
          </div>
        ) : (
          <table className="table">
            <thead>
              <tr>
                <th>Key</th>
                <th>Role</th>
                <th>Stream rules</th>
                <th>Status</th>
                <th className="text-right">Actions</th>
              </tr>
            </thead>
            <tbody>
              {keys.map((record) => {
                const active = record.status === "active";
                const isSelf = record.key_id === currentKeyId;
                return (
                  <tr key={record.key_id} className={!active ? "opacity-60" : ""}>
                    <td className="font-mono">
                      {record.key_id}
                      {isSelf && (
                        <span className="pill pill-neutral ml-2">current</span>
                      )}
                    </td>
                    <td>{record.role}</td>
                    <td className="font-mono text-[12px] text-muted">
                      {rulesLabel(record)}
                    </td>
                    <td>
                      {active ? (
                        <Pill tone="ok">active</Pill>
                      ) : (
                        <Pill tone="bad">revoked</Pill>
                      )}
                    </td>
                    <td className="whitespace-nowrap text-right">
                      {active && !isSelf ? (
                        <span className="inline-flex gap-1.5">
                          <button
                            type="button"
                            className="btn btn-sm"
                            onClick={() => {
                              setKeyToChangeRole(record);
                              setNewRole(record.role);
                              setNewRoleRules(
                                (record.stream_rules || []).map((rule) => ({
                                  ...rule,
                                  capabilities: [...rule.capabilities],
                                })),
                              );
                              setRoleError("");
                            }}
                          >
                            <Edit3 size={12} /> Edit access
                          </button>
                          <button
                            type="button"
                            className="btn btn-sm btn-danger"
                            onClick={() => {
                              setKeyToRevoke(record.key_id);
                              setRevokeError("");
                            }}
                          >
                            <Trash2 size={12} /> Revoke
                          </button>
                        </span>
                      ) : (
                        <span className="text-faint">—</span>
                      )}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        )}
      </Card>


      {isGenOpen && (
        <Modal
          title="Generate key"
          onClose={closeGenerate}
          dismissOnBackdrop={false}
        >
          {!generated ? (
            <form onSubmit={submitGenerate} className="flex flex-col gap-3.5">
              <label className="flex flex-col gap-1.5 text-[12.5px] text-muted">
                Key identifier
                <input
                  className="input font-mono"
                  value={newKeyId}
                  onChange={(e) => {
                    setNewKeyId(
                      e.target.value.replace(/[^a-zA-Z0-9_-]/g, ""),
                    );
                    setGenError("");
                  }}
                  maxLength={64}
                  placeholder="e.g. node_aggregator_prod"
                  required
                />
                <span className="text-[11.5px] text-faint">
                  Alphanumeric, dashes, and underscores; max 64 characters.
                </span>
              </label>

              <RoleCards
                name="new-key-role"
                value={newKeyRole}
                onChange={(role) => {
                  setNewKeyRole(role);
                  setNewKeyRules((prev) => filterRulesForRole(prev, role));
                }}
              />

              <StreamRulesEditor
                role={newKeyRole}
                rules={newKeyRules}
                onChange={(rules) => {
                  setNewKeyRules(rules);
                  setGenError("");
                }}
              />

              {genError && (
                <p role="alert" className="text-[12.5px] text-bad">
                  {genError}
                </p>
              )}

              <div className="flex justify-end gap-2">
                <button type="button" className="btn" onClick={closeGenerate}>
                  Cancel
                </button>
                <button
                  type="submit"
                  className="btn btn-primary"
                  disabled={genLoading || !newKeyId.trim()}
                >
                  {genLoading ? "Generating..." : "Generate"}
                </button>
              </div>
            </form>
          ) : (
            <div className="flex flex-col gap-3.5">
              <div className="flex items-start gap-2 rounded-lg border border-ok/30 bg-ok-soft px-3 py-2.5 text-[12.5px] text-ok">
                <Check size={16} className="mt-0.5 shrink-0" />
                <span>
                  Key <b>{generated.key_id}</b> created. Copy it now; it will
                  not be shown again.
                </span>
              </div>
              <div className="flex gap-2">
                <input
                  readOnly
                  aria-label="New raw key"
                  className="input flex-1 font-mono"
                  value={generated.raw_key}
                  onFocus={(e) => e.currentTarget.select()}
                />
                <button type="button" className="btn" onClick={() => void copyKey()}>
                  {copied ? (
                    <>
                      <Check size={14} /> Copied
                    </>
                  ) : (
                    <>
                      <Copy size={14} /> Copy key
                    </>
                  )}
                </button>
              </div>
              {genError && (
                <p role="alert" className="text-[12.5px] text-bad">
                  {genError}
                </p>
              )}
              <div className="flex justify-end">
                <button
                  type="button"
                  className="btn btn-primary"
                  onClick={closeGenerate}
                >
                  Done
                </button>
              </div>
            </div>
          )}
        </Modal>
      )}

      {keyToChangeRole && (
        <Modal
          title="Edit key access"
          aside={keyToChangeRole.key_id}
          onClose={() => setKeyToChangeRole(null)}
        >
          {keyToChangeRole.role === "admin" && (
            <div className="flex items-start gap-2 rounded-lg border border-warn/30 bg-warn-soft px-3 py-2.5 text-[12.5px] text-warn">
              <AlertTriangle size={15} className="mt-0.5 shrink-0" />
              Downgrading this key removes its admin capabilities.
            </div>
          )}
          <RoleCards
            name="edit-key-role"
            value={newRole}
            onChange={(role) => {
              setNewRole(role);
              setNewRoleRules((prev) => filterRulesForRole(prev, role));
            }}
          />
          <StreamRulesEditor
            role={newRole}
            rules={newRoleRules}
            onChange={(rules) => {
              setNewRoleRules(rules);
              setRoleError("");
            }}
          />
          {roleError && (
            <p role="alert" className="text-[12.5px] text-bad">
              {roleError}
            </p>
          )}
          <div className="flex justify-end gap-2">
            <button
              type="button"
              className="btn"
              onClick={() => setKeyToChangeRole(null)}
            >
              Cancel
            </button>
            <button
              type="button"
              className="btn btn-primary"
              onClick={() => void submitRole()}
              disabled={
                roleLoading ||
                (newRole === keyToChangeRole.role &&
                  rulesEqual(newRoleRules, keyToChangeRole.stream_rules))
              }
            >
              {roleLoading ? "Saving..." : "Save access"}
            </button>
          </div>
          <p className="text-[12px] text-faint">
            Active sessions using this key will be disconnected.
          </p>
        </Modal>
      )}

      {keyToRevoke && (
        <Modal
          title="Revoke key"
          aside={keyToRevoke}
          onClose={() => setKeyToRevoke(null)}
        >
          <div className="flex items-start gap-3 text-bad">
            <AlertTriangle size={20} className="mt-0.5 shrink-0" />
            <p className="text-[13px] leading-relaxed">
              Revoking this key disables it permanently. The revoked record
              remains listed.
            </p>
          </div>
          {revokeError && (
            <p role="alert" className="text-[12.5px] text-bad">
              {revokeError}
            </p>
          )}
          <div className="flex justify-end gap-2">
            <button
              type="button"
              className="btn"
              onClick={() => setKeyToRevoke(null)}
            >
              Cancel
            </button>
            <button
              type="button"
              className="btn btn-danger"
              onClick={() => void submitRevoke()}
              disabled={revokeLoading}
            >
              {revokeLoading ? "Revoking..." : "Revoke key"}
            </button>
          </div>
        </Modal>
      )}
    </>
  );
}
