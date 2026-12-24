import { useEffect, useState } from "react";
import { AlertCircle, CheckCircle2, RefreshCw } from "lucide-react";
import { formatBytes, getDbApiUrl, normalizeRecord } from "../utils/api";
import { errorMessage } from "../utils/errors";
import { Card, KeyValue, PageHeader, Pill } from "../components/ui";

interface SystemConfig {
  version: string;
  host: string;
  webui_port: number;
  db_port: number;
  security: { mode: string };
}

interface HealthResponse {
  status: string;
  reason?: string;
  recovery?: {
    truncated_segments: number;
    skipped_segments: number;
    repair_backups: number;
  };
}

interface EngineStatus {
  max_connections: number;
  active_connections: number;
  broadcast_capacity: number;
  broadcast_subscribers: number;
  index_ram_bytes: number;
  index_ram_limit_bytes: number;
  index_high_water_bytes: number;
  index_high_water_reached: boolean;
  disk_bytes?: number;
  segment_count?: number;
  sequence_id?: number;
  last_sequence?: number;
  writes?: number;
  reads?: number;
  live_keys?: number;
  total_streams?: number;
  ram_usage_bytes?: number;
  sync_mode?: string;
  flusher_alive?: boolean;
  integrity_scrub?: boolean;
  integrity_status?: string;
  integrity_head_seq?: number | null;
  compaction_due?: boolean;
  compaction_in_progress?: boolean;
  compaction_threshold_segments?: number;
  compaction_threshold_bytes?: number;
  active_segment_id?: number;
  flush_entries?: number;
  flush_batches?: number;
  flush_fsyncs?: number;
}

function parseStatusValue(value: unknown): EngineStatus {
  const parsed = typeof value === "string" ? JSON.parse(value) : value;
  return parsed as EngineStatus;
}

export default function System() {
  const [config, setConfig] = useState<SystemConfig | null>(null);
  const [health, setHealth] = useState<HealthResponse | null>(null);
  const [status, setStatus] = useState<EngineStatus | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");

  const load = async () => {
    setLoading(true);
    setError("");
    try {
      const [configRes, healthRes, statusRes] = await Promise.all([
        fetch(getDbApiUrl("/api/system/config")),
        fetch(getDbApiUrl("/api/health")),
        fetch(getDbApiUrl("/api/query"), {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ query: "status()" }),
        }),
      ]);

      if (!configRes.ok) throw new Error(await configRes.text());
      setConfig((await configRes.json()) as SystemConfig);

      try {
        setHealth((await healthRes.json()) as HealthResponse);
      } catch {
        setHealth(null);
      }

      if (!statusRes.ok) throw new Error(await statusRes.text());
      const records = await statusRes.json();
      if (!Array.isArray(records) || records.length === 0) {
        throw new Error("status() returned no result.");
      }
      const first = normalizeRecord(records[0] as { value: unknown });
      setStatus(parseStatusValue(first.value));
    } catch (err) {
      setError(errorMessage(err, "Failed to load system status."));
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    void Promise.resolve().then(() => load());
  }, []);

  const memoryPercent = status
    ? status.index_ram_limit_bytes > 0
      ? Math.min(
          100,
          (status.index_ram_bytes / status.index_ram_limit_bytes) * 100,
        )
      : 0
    : 0;

  const integrityStatus = status?.integrity_status;
  const integrityTone =
    integrityStatus === "ready"
      ? "ok"
      : integrityStatus === "degraded"
        ? "bad"
        : integrityStatus === "bootstrapping"
          ? "warn"
          : "neutral";
  const compactionTone = status?.compaction_due ? "warn" : "neutral";
  const averageBatchSize =
    status && status.flush_batches && status.flush_entries !== undefined
      ? status.flush_entries / status.flush_batches
      : null;
  const lastSequence = status
    ? (status.last_sequence ?? Math.max(0, (status.sequence_id ?? 1) - 1))
    : null;
  const compactionState =
    !status || status.compaction_due === undefined
      ? "—"
      : status.compaction_in_progress
        ? "in progress"
        : status.compaction_due
          ? "due"
          : "not due";

  return (
    <>
      <PageHeader
        title="System"
        actions={
          <button
            type="button"
            className="btn"
            onClick={() => void load()}
            disabled={loading}
          >
            <RefreshCw size={14} className={loading ? "animate-spin" : ""} />
            Refresh
          </button>
        }
      />

      {error && (
        <div
          role="alert"
          className="flex items-start gap-2 rounded-lg border border-bad/30 bg-bad-soft px-3 py-2.5 text-[12.5px] text-bad"
        >
          <AlertCircle size={15} className="mt-0.5 shrink-0" />
          {error}
        </div>
      )}

      <div className="grid grid-cols-2 gap-4 xl:grid-cols-4">
        <div className="card px-4 py-3.5">
          <div className="label">Segments</div>
          <div className="mt-1.5 text-[24px] font-bold tracking-[-0.02em]">
            {status?.segment_count !== undefined
              ? status.segment_count.toLocaleString()
              : "—"}
          </div>
          <div className="mt-0.5 text-[12px] text-faint">
            {status?.active_segment_id !== undefined
              ? `Active segment #${status.active_segment_id}`
              : "No status data"}
          </div>
        </div>

        <div className="card px-4 py-3.5">
          <div className="label">Storage</div>
          <div className="mt-1.5 text-[24px] font-bold tracking-[-0.02em]">
            {status?.disk_bytes !== undefined
              ? formatBytes(status.disk_bytes)
              : "—"}
          </div>
          <div className="mt-0.5 text-[12px] text-faint">
            {status?.total_streams !== undefined
              ? `${status.total_streams.toLocaleString()} ${
                  status.total_streams === 1 ? "stream" : "streams"
                }`
              : "No status data"}
          </div>
        </div>

        <div className="card px-4 py-3.5">
          <div className="label">Seq ID</div>
          <div className="mt-1.5 text-[24px] font-bold tracking-[-0.02em]">
            {lastSequence !== null ? `#${lastSequence.toLocaleString()}` : "—"}
          </div>
          <div className="mt-0.5 text-[12px] text-faint">
            {status?.sequence_id !== undefined
              ? `Next #${status.sequence_id.toLocaleString()}`
              : "No status data"}
          </div>
        </div>

        <div className="card px-4 py-3.5">
          <div className="label">Compaction</div>
          <div className="mt-1.5 flex items-center gap-2">
            <Pill tone={compactionTone}>{compactionState}</Pill>
          </div>
          <div className="mt-1 text-[12px] text-faint">
            {status?.compaction_threshold_segments !== undefined
              ? `${status.compaction_threshold_segments} ${
                  status.compaction_threshold_segments === 1
                    ? "segment"
                    : "segments"
                } · ${
                  status.compaction_threshold_bytes !== undefined
                    ? formatBytes(status.compaction_threshold_bytes)
                    : "—"
                }`
              : "No status data"}
          </div>
        </div>
      </div>

      <div className="grid gap-4 lg:grid-cols-3">
        <Card title="System status">
          {!config ? (
            <div className="px-4 py-3.5 text-[13px] text-faint">
              No config data.
            </div>
          ) : (
            <KeyValue
              rows={[
                [
                  "Version",
                  <span className="font-mono">{config.version}</span>,
                ],
                [
                  "Security mode",
                  <Pill
                    tone={
                      config.security.mode === "none" ? "warn" : "neutral"
                    }
                  >
                    {config.security.mode}
                  </Pill>,
                ],
                [
                  "Host",
                  <span className="font-mono">{config.host}</span>,
                ],
                [
                  "Web port",
                  <span className="font-mono">{config.webui_port}</span>,
                ],
                [
                  "DB port",
                  <span className="font-mono">{config.db_port}</span>,
                ],
                [
                  "Directory lock",
                  <span className="inline-flex items-center gap-1.5">
                    <Pill tone="ok">held</Pill>
                    <span className="text-[12px] text-faint">
                      exclusive fs2 lock
                    </span>
                  </span>,
                ],
              ]}
            />
          )}
        </Card>

        <Card title="Connections and index">
          {!status ? (
            <div className="px-4 py-3.5 text-[13px] text-faint">
              No status data.
            </div>
          ) : (
            <>
              <div className="px-4 pb-1 pt-3.5">
                <div className="flex justify-between text-[13px]">
                  <span>Index memory</span>
                  <span className="text-faint">
                    {formatBytes(status.index_ram_bytes)} /{" "}
                    {formatBytes(status.index_ram_limit_bytes)}
                  </span>
                </div>
                <div className="mt-2 h-1.5 overflow-hidden rounded-full bg-hair">
                  <div
                    className="h-full rounded-full bg-accent"
                    style={{ width: `${memoryPercent}%` }}
                  />
                </div>
                {status.index_high_water_reached && (
                  <p className="mt-1.5 text-[12px] text-warn">
                    High-water mark reached at{" "}
                    {formatBytes(status.index_high_water_bytes)}
                  </p>
                )}
              </div>
              <KeyValue
                rows={[
                  [
                    "DB connections",
                    <span className="font-mono">
                      {status.active_connections} of{" "}
                      {status.max_connections.toLocaleString()}
                    </span>,
                  ],
                  [
                    "Live query subscribers",
                    <span className="font-mono">
                      {status.broadcast_subscribers} of{" "}
                      {status.broadcast_capacity.toLocaleString()}
                    </span>,
                  ],
                  [
                    "Active keys",
                    <span className="font-mono">
                      {status.live_keys !== undefined
                        ? status.live_keys.toLocaleString()
                        : "—"}
                    </span>,
                  ],

                ]}
              />
              <p className="border-t border-hair px-4 py-3 text-[11.5px] text-faint">
                Counts native liven:// clients and live queries. Web dashboard
                HTTP and WebSocket sessions are not included.
              </p>
            </>
          )}
        </Card>

        <Card title="Integrity">
          {!status ? (
            <div className="px-4 py-3.5 text-[13px] text-faint">
              No status data.
            </div>
          ) : integrityStatus === undefined ? (
            <div className="px-4 py-3.5 text-[13px] text-faint">
              Engine status does not report integrity state.
            </div>
          ) : (
            <>
              <div className="flex items-center gap-2 px-4 pt-3.5">
                {integrityStatus === "ready" ? (
                  <CheckCircle2 size={18} className="text-ok" />
                ) : integrityStatus === "degraded" ? (
                  <AlertCircle size={18} className="text-bad" />
                ) : integrityStatus === "bootstrapping" ? (
                  <AlertCircle size={18} className="text-warn" />
                ) : null}
                <Pill tone={integrityTone}>{integrityStatus}</Pill>
              </div>
              <KeyValue
                rows={[
                  [
                    "Head sequence",
                    status.integrity_head_seq !== undefined &&
                    status.integrity_head_seq !== null ? (
                      <span className="font-mono">
                        {status.integrity_head_seq.toLocaleString()}
                      </span>
                    ) : (
                      <span className="text-faint">—</span>
                    ),
                  ],
                  [
                    "Background scrub",
                    status.integrity_scrub !== undefined ? (
                      <Pill tone={status.integrity_scrub ? "ok" : "neutral"}>
                        {status.integrity_scrub ? "enabled" : "disabled"}
                      </Pill>
                    ) : (
                      <span className="text-faint">—</span>
                    ),
                  ],
                ]}
              />
              {integrityStatus === "degraded" && (
                <p className="px-4 pb-3.5 text-[12px] text-bad">
                  Integrity verification is degraded. Check server logs for
                  details.
                </p>
              )}
            </>
          )}
        </Card>

        <Card title="Compaction">
          {!status ? (
            <div className="px-4 py-3.5 text-[13px] text-faint">
              No status data.
            </div>
          ) : status.compaction_due === undefined ? (
            <div className="px-4 py-3.5 text-[13px] text-faint">
              Engine status does not report compaction state.
            </div>
          ) : (
            <>
              <KeyValue
                rows={[
                  [
                    "State",
                    <div className="flex flex-wrap items-center gap-2">
                      <Pill tone={compactionTone}>
                        {compactionState}
                      </Pill>
                      {status.compaction_in_progress && (
                        <span className="text-[12px] text-faint">
                          Swapping compacted segment
                        </span>
                      )}
                    </div>,
                  ],
                  [
                    "Active segment",
                    status.active_segment_id !== undefined ? (
                      <span className="font-mono">
                        {status.active_segment_id}
                      </span>
                    ) : (
                      <span className="text-faint">—</span>
                    ),
                  ],
                  [
                    "Thresholds",
                    <span className="font-mono">
                      {status.compaction_threshold_segments !== undefined
                        ? `${status.compaction_threshold_segments} ${
                            status.compaction_threshold_segments === 1
                              ? "segment"
                              : "segments"
                          }`
                        : "—"}
                      {" · "}
                      {status.compaction_threshold_bytes !== undefined
                        ? formatBytes(status.compaction_threshold_bytes)
                        : "—"}
                    </span>,
                  ],
                ]}
              />
              <p className="border-t border-hair px-4 py-3 text-[11.5px] text-faint">
                The server checks compaction thresholds every 60 seconds and
                runs compaction when due.
              </p>
            </>
          )}
        </Card>

        <Card title="Write flusher">
          {!status ? (
            <div className="px-4 py-3.5 text-[13px] text-faint">
              No status data.
            </div>
          ) : status.flush_entries === undefined ? (
            <div className="px-4 py-3.5 text-[13px] text-faint">
              Engine status does not report flush counters.
            </div>
          ) : (
            <KeyValue
              rows={[
                [
                  "Flusher",
                  status.flusher_alive !== undefined ? (
                    <Pill tone={status.flusher_alive ? "ok" : "bad"}>
                      {status.flusher_alive ? "running" : "stopped"}
                    </Pill>
                  ) : (
                    <span className="text-faint">—</span>
                  ),
                ],
                [
                  "Sync mode",
                  status.sync_mode !== undefined ? (
                    <span className="font-mono">
                      {status.sync_mode === "always"
                        ? "always · sync_data per batch"
                        : status.sync_mode}
                    </span>
                  ) : (
                    <span className="text-faint">—</span>
                  ),
                ],
                [
                  "Writes",
                  <span className="font-mono">
                    {status.writes !== undefined
                      ? status.writes.toLocaleString()
                      : "—"}
                  </span>,
                ],
                [
                  "Flushed entries",
                  <span className="font-mono">
                    {status.flush_entries.toLocaleString()}
                  </span>,
                ],
                [
                  "Flush batches",
                  <span className="font-mono">
                    {(status.flush_batches ?? 0).toLocaleString()}
                  </span>,
                ],
                [
                  "Fsyncs",
                  <span className="font-mono">
                    {(status.flush_fsyncs ?? 0).toLocaleString()}
                  </span>,
                ],
                [
                  "Average batch",
                  averageBatchSize === null ? (
                    <span className="text-faint">—</span>
                  ) : (
                    <span className="font-mono">
                      {averageBatchSize.toFixed(1)} entries
                    </span>
                  ),
                ],
              ]}
            />
          )}
        </Card>

        <Card title="Health" className="self-start">
          {!health ? (
            <div className="px-4 py-3.5 text-[13px] text-faint">
              Health endpoint returned no JSON.
            </div>
          ) : (
            <div className="space-y-3 px-4 py-3.5">
              <div className="flex items-center gap-2">
                {health.status === "healthy" ? (
                  <CheckCircle2 size={18} className="text-ok" />
                ) : (
                  <AlertCircle size={18} className="text-bad" />
                )}
                <Pill tone={health.status === "healthy" ? "ok" : "bad"}>
                  {health.status}
                </Pill>
              </div>
              {health.reason && (
                <p className="text-[12.5px] text-bad">{health.reason}</p>
              )}
              {health.recovery && (
                <KeyValue
                  rows={[
                    [
                      "Truncated segments",
                      String(health.recovery.truncated_segments),
                    ],
                    [
                      "Skipped segments",
                      String(health.recovery.skipped_segments),
                    ],
                    ["Repair backups", String(health.recovery.repair_backups)],
                  ]}
                />
              )}
            </div>
          )}
        </Card>
      </div>
    </>
  );
}
