import { useEffect, useState } from "react";
import { Server, Trash2 } from "lucide-react";
import { ActivityLog, Metrics } from "../types";
import { formatBytes, getDbApiUrl } from "../utils/api";
import TelemetryChart from "../components/TelemetryChart";
import { Card, PageHeader, Pill } from "../components/ui";

export interface DashboardProps {
  metrics: Metrics;
  activities: ActivityLog[];
  setActivities: React.Dispatch<React.SetStateAction<ActivityLog[]>>;
  readsData: number[];
  writesData: number[];
  activityFilter: "all" | "storage" | "query" | "stream" | "server";
  setActivityFilter: (
    filter: "all" | "storage" | "query" | "stream" | "server",
  ) => void;
  resolvedTheme: "light" | "dark";
}

const CATS: ("all" | ActivityLog["category"])[] = [
  "all",
  "storage",
  "query",
  "server",
  "stream",
];

interface InstanceConfig {
  webui_port: number;
  db_port: number;
}

export default function Dashboard({
  metrics,
  activities,
  setActivities,
  readsData,
  writesData,
  activityFilter,
  setActivityFilter,
  resolvedTheme,
}: DashboardProps) {
  const [config, setConfig] = useState<InstanceConfig | null>(null);

  useEffect(() => {
    let cancelled = false;
    fetch(getDbApiUrl("/api/system/config"))
      .then((res) => (res.ok ? res.json() : null))
      .then((data) => {
        if (!cancelled && data) setConfig(data as InstanceConfig);
      })
      .catch(() => {
        // Ports stay hidden when the config cannot be loaded.
      });
    return () => {
      cancelled = true;
    };
  }, []);

  const host =
    typeof window !== "undefined" && window.location.hostname
      ? window.location.hostname
      : "localhost";
  const lastSequence =
    metrics.sequence_id > 0 ? metrics.sequence_id - 1 : 0;
  const shown = activities.filter(
    (a) => activityFilter === "all" || a.category === activityFilter,
  );

  const kpis = [
    {
      label: "Disk",
      value: formatBytes(metrics.disk_size),
    },
    {
      label: "RAM usage",
      value: formatBytes(metrics.ram_usage),
    },
    {
      label: "Streams",
      value: metrics.total_streams.toLocaleString(),
    },
    {
      label: "Active keys",
      value: metrics.key_count.toLocaleString(),
    },
    {
      label: "Last sequence",
      value: `#${lastSequence.toLocaleString()}`,
    },
  ];

  return (
    <>
      <PageHeader title="Overview" />
      <div className="card flex flex-wrap items-center justify-between gap-3 px-4 py-3">
        <div className="flex items-center gap-3">
          <span className="grid h-8 w-8 place-items-center rounded-lg bg-sunken text-accent-text">
            <Server size={16} aria-hidden="true" />
          </span>
          <span className="text-[13px] font-semibold">
            LIVEN Active Instance
          </span>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <span className="inline-flex items-center gap-1.5 rounded-lg border border-hair bg-sunken px-2.5 py-1.5 font-mono text-[11px]">
            <span className="text-faint">Host</span>
            <span className="font-semibold text-ink">{host}</span>
          </span>
          {config && (
            <>
              <span className="inline-flex items-center gap-1.5 rounded-lg border border-hair bg-sunken px-2.5 py-1.5 font-mono text-[11px]">
                <span className="text-faint">DB Port</span>
                <span className="font-semibold text-ink">
                  {config.db_port}
                </span>
              </span>
              <span className="inline-flex items-center gap-1.5 rounded-lg border border-hair bg-sunken px-2.5 py-1.5 font-mono text-[11px]">
                <span className="text-faint">WEB UI Port</span>
                <span className="font-semibold text-ink">
                  {config.webui_port}
                </span>
              </span>
            </>
          )}
        </div>
      </div>
      <div className="grid grid-cols-2 gap-4 md:grid-cols-3 xl:grid-cols-5">
        {kpis.map((k) => (
          <div key={k.label} className="card px-4 py-3.5">
            <div className="label">{k.label}</div>
            <div className="mt-1.5 text-[26px] font-bold tracking-[-0.02em]">
              {k.value}
            </div>

          </div>
        ))}
      </div>

      <Card title="Activity" aside={<span>reads and writes per second</span>}>
        <TelemetryChart
          readsData={readsData}
          writesData={writesData}
          resolvedTheme={resolvedTheme}
        />
      </Card>

      <Card
        className="flex-1 overflow-hidden"
        title="Activity log"
        aside={
          <>
            {CATS.map((cat) => (
              <button
                key={cat}
                type="button"
                onClick={() => setActivityFilter(cat)}
                className={`chip ${activityFilter === cat ? "chip-on" : ""}`}
              >
                {cat === "all" ? "All events" : cat}
              </button>
            ))}
            <button
              type="button"
              className="chip"
              onClick={() => setActivities([])}
              title="Clear local activity log"
            >
              <Trash2 size={12} className="mr-1 inline" />
              Clear
            </button>
          </>
        }
      >
        <div className="max-h-80 overflow-auto">
          <table className="table">
            <thead>
              <tr>
                <th>Time</th>
                <th>Category</th>
                <th>Event</th>
              </tr>
            </thead>
            <tbody>
              {shown.map((a) => (
                <tr key={a.id}>
                  <td className="whitespace-nowrap font-mono text-faint">
                    {a.timestamp}
                  </td>
                  <td>
                    <Pill
                      tone={
                        a.type === "error"
                          ? "bad"
                          : a.type === "warn"
                            ? "warn"
                            : "neutral"
                      }
                    >
                      {a.category}
                    </Pill>
                  </td>
                  <td>{a.message}</td>
                </tr>
              ))}
              {shown.length === 0 && (
                <tr>
                  <td colSpan={3} className="py-8 text-center text-faint">
                    No events.
                  </td>
                </tr>
              )}
            </tbody>
          </table>
        </div>
      </Card>
    </>
  );
}
