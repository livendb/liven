import { useState, useMemo, useCallback, useRef, useEffect } from "react";
import ForceGraph3D from "react-force-graph-3d";
import type { ForceGraphMethods, NodeObject } from "react-force-graph-3d";
import type { Record as LivenRecord } from "../types";
import { ZoomIn, ZoomOut, Maximize } from "lucide-react";
import { linkTooltipLabel, nodeTooltipLabel } from "../utils/graphTooltip";

interface GraphNode {
  id: string;
  label: string;
  stream: string;
  val: number;
  color: string;
  value?: Record<string, unknown>;
}

interface GraphLink {
  source: string;
  target: string;
  label: string;
}

interface GraphData {
  nodes: GraphNode[];
  links: GraphLink[];
}

interface RenderedNode {
  id: string;
  name: string;
  val: number;
  color: string;
  group: string;
  x?: number;
  y?: number;
  z?: number;
}

interface SelectedNode {
  id: string;
  name?: string;
  group?: string;
  color?: string;
  value?: unknown;
}

/** Values arrive either raw or wrapped in a tagged enum ({"String": ...}). */
interface EngineTaggedValue {
  String?: string;
  Object?: Record<string, unknown>;
  Int?: number;
  UInt?: number;
  Float?: number;
  Bool?: boolean;
  Null?: null;
  Binary?: string;
  Array?: unknown[];
  Vector?: number[];
}

const STREAM_COLORS: Record<string, string> = {
  prompts: "#10b981",
  responses: "#3b82f6",
  memory: "#8b5cf6",
  orders: "#f59e0b",
  shipments: "#06b6d4",
  deliveries: "#84cc16",
  transactions: "#ef4444",
  logins: "#ec4899",
  telemetry: "#14b8a6",
  auth: "#f97316",
  users: "#6366f1",
  customers: "#a855f7",
  events: "#0ea5e9",
  logs: "#64748b",
  files: "#94a3b8",
  sensors: "#22d3ee",
  embeddings: "#c084fc",
  documents: "#818cf8",
  memories: "#a78bfa",
  products: "#fb7185",
  inventory: "#f472b6",
  prediction_markets: "#fbbf24",
  iot_telemetry: "#2dd4bf",
  ai_agents: "#60a5fa",
  football_livescore: "#34d399",
};

const FOREIGN_KEY_STREAMS: Record<string, string> = {
  user_id: "users",
  customer_id: "customers",
  order_id: "orders",
  shipment_id: "shipments",
  delivery_id: "deliveries",
  prompt_id: "prompts",
  response_id: "responses",
  transaction_id: "transactions",
  login_id: "logins",
  market_id: "prediction_markets",
  device_id: "iot_telemetry",
  agent_id: "ai_agents",
};

const STREAM_ID_FIELDS: Record<string, string> = {
  users: "user_id",
  customers: "customer_id",
  orders: "order_id",
  shipments: "shipment_id",
  deliveries: "delivery_id",
  prompts: "prompt_id",
  responses: "response_id",
  transactions: "transaction_id",
  logins: "login_id",
  memory: "memory_id",
  memories: "id",
  prediction_markets: "market_id",
  iot_telemetry: "device_id",
  ai_agents: "agent_id",
};

function getStreamColor(stream: string): string {
  return STREAM_COLORS[stream] || "#6b7280";
}

function asPlainObject(value: unknown): Record<string, unknown> | null {
  if (typeof value === "string") {
    try {
      const parsed: unknown = JSON.parse(value);
      return parsed && typeof parsed === "object" && !Array.isArray(parsed)
        ? (parsed as Record<string, unknown>)
        : null;
    } catch {
      return null;
    }
  }
  return value && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : null;
}

function parseValueObject(raw: unknown): Record<string, unknown> | null {
  let value = raw;
  for (let depth = 0; depth < 3; depth++) {
    if (typeof value === "string") {
      try {
        value = JSON.parse(value);
        continue;
      } catch {
        return null;
      }
    }
    if (value && typeof value === "object" && !Array.isArray(value)) {
      const tagged = value as EngineTaggedValue;
      if (typeof tagged.String === "string") {
        value = tagged.String;
        continue;
      }
      if (tagged.Object && typeof tagged.Object === "object") {
        value = tagged.Object;
        continue;
      }
      return value as Record<string, unknown>;
    }
    return null;
  }
  return asPlainObject(value);
}

function streamIdField(stream: string): string {
  if (STREAM_ID_FIELDS[stream]) return STREAM_ID_FIELDS[stream];
  if (stream.endsWith("ies")) return `${stream.slice(0, -3)}y_id`;
  if (stream.endsWith("s")) return `${stream.slice(0, -1)}_id`;
  return `${stream}_id`;
}

function pickIdentifier(
  obj: Record<string, unknown>,
  stream: string,
  fallback: string,
): string {
  const preferred = streamIdField(stream);
  for (const field of [preferred, "id", "key"]) {
    const value = obj[field];
    if (typeof value === "string" && value) return value;
    if (typeof value === "number" && Number.isFinite(value)) return String(value);
  }
  for (const [field, value] of Object.entries(obj)) {
    if (!field.endsWith("_id")) continue;
    if (typeof value === "string" && value) return value;
    if (typeof value === "number" && Number.isFinite(value)) return String(value);
  }
  return fallback;
}

function looksLikeNestedRecord(obj: Record<string, unknown>): boolean {
  return Object.keys(obj).some(
    (key) => key === "id" || key === "key" || key === "name" || key.endsWith("_id"),
  );
}

function extractGraphData(records: LivenRecord[]): GraphData {
  const nodesMap = new Map<string, GraphNode>();
  const linksMap = new Map<string, GraphLink>();
  const primaryByStreamKey = new Map<string, string>();
  const parsedRecords: Array<{
    record: LivenRecord;
    value: Record<string, unknown>;
    nodeId: string;
  }> = [];

  const addNode = (
    id: string,
    label: string,
    stream: string,
    value: Record<string, unknown> | undefined,
    val: number,
    authoritative = false,
  ): string => {
    const existing = nodesMap.get(id);
    if (existing) {
      if (value && (authoritative || existing.value === undefined)) {
        existing.value = value;
      }
      return id;
    }
    nodesMap.set(id, {
      id,
      label,
      stream,
      val,
      color: getStreamColor(stream),
      value,
    });
    return id;
  };

  const link = (source: string, target: string, label: string) => {
    if (source === target) return;
    const linkKey = `${source}→${target}`;
    if (!linksMap.has(linkKey)) {
      linksMap.set(linkKey, { source, target, label });
    }
  };

  const ensureStreamNode = (
    stream: string,
    id: string,
    value?: Record<string, unknown>,
    authoritative = false,
  ): string => {
    const primary = primaryByStreamKey.get(`${stream}\u0000${id}`);
    if (primary) {
      if (value && authoritative) {
        const node = nodesMap.get(primary);
        if (node) node.value = value;
      }
      return primary;
    }
    const nodeId = `${stream}:${id}`;
    return addNode(
      nodeId,
      id,
      stream,
      value ?? { [streamIdField(stream)]: id },
      3,
      authoritative,
    );
  };

  for (const record of records) {
    const value = parseValueObject(record.value) ?? {};
    addNode(record.key, record.key, record.stream_name, value, 5, true);
    primaryByStreamKey.set(`${record.stream_name}\u0000${record.key}`, record.key);
    parsedRecords.push({ record, value, nodeId: record.key });
  }

  const attachForeignKeys = (
    sourceNodeId: string,
    sourceStream: string,
    obj: Record<string, unknown>,
    skipStreams: Set<string>,
  ) => {
    for (const [field, raw] of Object.entries(obj)) {
      if (raw === null || raw === undefined || typeof raw === "object") continue;
      const targetStream = FOREIGN_KEY_STREAMS[field];
      if (!targetStream || skipStreams.has(targetStream)) continue;
      if (targetStream === sourceStream) continue;
      const targetId = String(raw).trim();
      if (!targetId) continue;
      const targetNodeId = ensureStreamNode(targetStream, targetId);
      link(
        sourceNodeId,
        targetNodeId,
        targetStream === "users" ? "belongs_to" : `references ${targetStream}`,
      );
    }
  };

  const nestedNodes: Array<{
    nodeId: string;
    stream: string;
    obj: Record<string, unknown>;
  }> = [];

  for (const { record, value, nodeId } of parsedRecords) {
    const sourceStream = record.stream_name;

    // Flat merged fields (enrich) and ordinary foreign keys.
    attachForeignKeys(nodeId, sourceStream, value, new Set());

    for (const [key, raw] of Object.entries(value)) {
      if (key === "correlated_count") continue;

      if (key.startsWith("correlated_")) {
        const correlated = parseValueObject(raw);
        if (!correlated) continue;
        const loginId = pickIdentifier(correlated, "logins", `${record.key}:${key}`);
        const correlatedNodeId = ensureStreamNode(
          "logins",
          loginId,
          correlated,
          true,
        );
        const device =
          typeof correlated.device === "string"
            ? correlated.device
            : undefined;
        link(
          nodeId,
          correlatedNodeId,
          device ? `correlated (${device})` : "correlated",
        );
        attachForeignKeys(
          correlatedNodeId,
          "logins",
          correlated,
          new Set(["logins"]),
        );
        continue;
      }

      if (typeof raw !== "object" && typeof raw !== "string") continue;
      const nested = parseValueObject(raw);
      if (!nested) continue;
      const knownStream = key in STREAM_COLORS || key in STREAM_ID_FIELDS;
      if (!knownStream && !looksLikeNestedRecord(nested)) continue;

      const targetId = pickIdentifier(nested, key, `${record.key}:${key}`);
      const targetNodeId = ensureStreamNode(key, targetId, nested, true);
      link(nodeId, targetNodeId, key);
      nestedNodes.push({ nodeId: targetNodeId, stream: key, obj: nested });
    }
  }

  // Link chain hops together by matching a nested record's join id to the
  // node that owns that id (shipments → deliveries, responses → memory).
  const identOwners = new Map<string, string[]>();
  const addOwner = (idValue: string, nodeId: string) => {
    if (!idValue) return;
    const owners = identOwners.get(idValue) ?? [];
    if (!owners.includes(nodeId)) owners.push(nodeId);
    identOwners.set(idValue, owners);
  };
  for (const { record, value, nodeId } of parsedRecords) {
    addOwner(record.key, nodeId);
    const ownId = pickIdentifier(value, record.stream_name, "");
    if (ownId) addOwner(ownId, nodeId);
  }
  for (const nested of nestedNodes) {
    const ownId = pickIdentifier(nested.obj, nested.stream, "");
    if (ownId) addOwner(ownId, nested.nodeId);
  }
  for (const nested of nestedNodes) {
    for (const [field, raw] of Object.entries(nested.obj)) {
      if (raw === null || raw === undefined || typeof raw === "object") continue;
      const targetStream = FOREIGN_KEY_STREAMS[field];
      if (targetStream === nested.stream) continue;
      const idValue = String(raw).trim();
      if (!idValue) continue;
      const owners = identOwners.get(idValue) ?? [];
      const owner = owners.find((candidate) => candidate !== nested.nodeId);
      if (!owner) continue;
      link(owner, nested.nodeId, field);
    }
  }

  return {
    nodes: Array.from(nodesMap.values()),
    links: Array.from(linksMap.values()),
  };
}

interface GraphViewProps {
  records: LivenRecord[];
}

function getNodeColor(node: NodeObject): string {
  return STREAM_COLORS[String(node.group ?? "")] || "#6b7280";
}

function getNodeSize(node: NodeObject): number {
  switch (node.group) {
    case "transactions":
      return 8;
    case "users":
      return 5;
    case "logins":
      return 3;
    default:
      return 4;
  }
}

// Node detail component with scrollable content and formatted JSON display
function NodeDetailPanel({
  node,
  onClose,
}: {
  node: SelectedNode;
  onClose: () => void;
}) {
  // Format JSON object as readable HTML
  const formatJSONAsHTML = (obj: Record<string, unknown>): React.ReactNode => {
    return (
      <div className="space-y-2 bg-sunken rounded-lg p-3 font-mono text-xs">
        {Object.entries(obj).map(([key, value]) => {
          let displayValue: React.ReactNode;

          // If value is an object, recursively format it
          if (value && typeof value === "object" && !Array.isArray(value)) {
            displayValue = formatJSONAsHTML(value as Record<string, unknown>);
          }
          // If value is an array
          else if (Array.isArray(value)) {
            displayValue = (
              <div className="pl-4">
                {value.map((item, idx) => (
                  <div key={idx} className="mb-1">
                    {typeof item === "object"
                      ? formatJSONAsHTML(item)
                      : String(item)}
                  </div>
                ))}
              </div>
            );
          }
          // If value is a string that looks like JSON, parse it
          else if (
            typeof value === "string" &&
            (value.startsWith("{") || value.startsWith("["))
          ) {
            try {
              const parsed = JSON.parse(value);
              displayValue = formatJSONAsHTML(parsed);
            } catch {
              displayValue = (
                <span className="text-muted break-all">
                  {value}
                </span>
              );
            }
          }
          // Regular value
          else {
            displayValue = (
              <span className="text-muted break-all">
                {String(value)}
              </span>
            );
          }

          return (
            <div
              key={key}
              className="border-l-2 border-purple-300 dark:border-purple-700 pl-3"
            >
              <div className="flex items-start gap-2">
                <span className="text-purple-600 dark:text-purple-400 font-semibold min-w-[80px]">
                  {key}:
                </span>
                <div className="flex-1">{displayValue}</div>
              </div>
            </div>
          );
        })}
      </div>
    );
  };

  const formatValue = (
    value: unknown,
  ): { label: string; display: string | React.ReactNode } => {
    if (value === null || value === undefined) {
      return { label: "Value", display: "null" };
    }

    if (typeof value === "string") {
      try {
        const parsed = JSON.parse(value);
        if (typeof parsed === "object") {
          return { label: "Data", display: formatObject(parsed) };
        }
        return { label: "Value", display: value };
      } catch {
        return { label: "Value", display: value };
      }
    }

    if (typeof value === "object") {
      return {
        label: "Data",
        display: formatObject(value as Record<string, unknown>),
      };
    }

    if (typeof value === "number") {
      return { label: "Amount", display: `$${value.toLocaleString()}` };
    }

    if (typeof value === "boolean") {
      return { label: "Status", display: value ? "✅ True" : "❌ False" };
    }

    return { label: "Value", display: String(value) };
  };

  const formatObject = (obj: Record<string, unknown>): React.ReactNode => {
    const excludeFields = ["correlated_count", "timestamp", "txn_id"];

    // Separate regular fields from correlated fields and JSON objects
    const regularEntries: [string, unknown][] = [];
    const correlatedEntries: [string, unknown][] = [];
    const jsonEntries: [string, unknown][] = [];

    Object.entries(obj).forEach(([key, val]) => {
      if (excludeFields.includes(key)) return;

      // Check if value is an object or parsable JSON string
      let isJsonObject = false;
      let parsedVal = val;

      if (typeof val === "string") {
        try {
          const parsed = JSON.parse(val);
          if (typeof parsed === "object" && parsed !== null) {
            isJsonObject = true;
            parsedVal = parsed;
          }
        } catch {
          // Not JSON
        }
      } else if (typeof val === "object" && val !== null) {
        isJsonObject = true;
      }

      if (key.toLowerCase().startsWith("correlated_")) {
        correlatedEntries.push([key, isJsonObject ? parsedVal : val]);
      } else if (isJsonObject) {
        jsonEntries.push([key, parsedVal]);
      } else {
        regularEntries.push([key, val]);
      }
    });

    return (
      <div className="space-y-4">
        {/* Regular fields */}
        {regularEntries.length > 0 && (
          <div className="space-y-2">
            {regularEntries.map(([key, val]) => {
              let displayValue = val;
              if (typeof val === "object") {
                displayValue = JSON.stringify(val);
              }
              if (
                typeof val === "number" &&
                (key === "amount" || key.includes("price"))
              ) {
                displayValue = `$${val.toLocaleString()}`;
              }
              return (
                <div
                  key={key}
                  className="border-b border-line pb-2 last:border-0"
                >
                  <span className="text-faint text-xs uppercase tracking-wide block mb-1">
                    {key}:
                  </span>
                  <span className="text-muted text-sm break-all block">
                    {String(displayValue)}
                  </span>
                </div>
              );
            })}
          </div>
        )}

        {/* JSON Object fields (formatted as HTML) */}
        {jsonEntries.length > 0 && (
          <div>
            {jsonEntries.map(([key, val]) => (
              <div key={key}>
                <span className="text-faint text-xs uppercase tracking-wide block mb-2">
                  {key}:
                </span>
                {formatJSONAsHTML(val as Record<string, unknown>)}
              </div>
            ))}
          </div>
        )}

        {/* Correlated fields as compact tags */}
        {correlatedEntries.length > 0 && (
          <div>
            <span className="text-faint text-xs uppercase tracking-wide block mb-2">
              Correlated Events:
            </span>
            <div className="flex flex-wrap gap-2">
              {correlatedEntries.map(([key, val]) => {
                const isObject = typeof val === "object" && val !== null;
                const details = val as Record<string, unknown>;
                const device =
                  isObject && typeof details.device === "string"
                    ? details.device
                    : null;
                const loginId =
                  isObject && typeof details.login_id === "string"
                    ? details.login_id
                    : null;
                const ip =
                  isObject && typeof details.ip === "string"
                    ? details.ip
                    : null;

                const tooltipParts = [];
                if (loginId) tooltipParts.push(`login: ${loginId}`);
                if (ip) tooltipParts.push(`ip: ${ip}`);
                const tooltipText = tooltipParts.join(" • ");

                return (
                  <div
                    key={key}
                    className="group relative inline-flex items-center gap-1.5 px-2 py-1 rounded-md bg-chip border border-line text-xs cursor-help"
                    title={tooltipText || key}
                  >
                    <span className="font-mono text-purple-500 dark:text-purple-400 text-[10px]">
                      {key}
                    </span>
                    {device && (
                      <span className="text-blue-500 dark:text-blue-400">
                        {device}
                      </span>
                    )}
                  </div>
                );
              })}
            </div>
          </div>
        )}
      </div>
    );
  };

  const renderNodeValue = () => {
    if (!node.value) {
      return (
        <div className="text-faint text-sm italic">
          No additional data available
        </div>
      );
    }

    const { label, display } = formatValue(node.value);
    return (
      <div>
        <span className="text-faint text-xs uppercase tracking-wide block mb-2">
          {label}:
        </span>
        <div className="max-h-64 overflow-y-auto pr-1">{display}</div>
      </div>
    );
  };

  const getNodeIcon = (group: string): string => {
    switch (group) {
      case "transactions":
        return "💳";
      case "users":
        return "👤";
      case "logins":
        return "🔐";
      case "prompts":
        return "💬";
      case "responses":
        return "📝";
      case "memory":
        return "🧠";
      default:
        return "📦";
    }
  };

  return (
    <div className="absolute bottom-6 right-6 z-20 bg-surface/95 backdrop-blur-sm rounded-xl border border-line shadow-xl max-w-sm w-96 transition-all duration-200 animate-in slide-in-from-bottom-2 flex flex-col">
      {/* Fixed Header with Close Button */}
      <div className="flex items-center justify-between p-4 border-b border-line shrink-0">
        <div className="flex items-center gap-2">
          <span className="text-xl">{getNodeIcon(node.group ?? "")}</span>
          <h3
            className="font-bold"
            style={{ color: node.color || getNodeColor(node) }}
          >
            {node.group?.toUpperCase() || "NODE"}
          </h3>
        </div>
        <button
          onClick={onClose}
          className="text-faint hover:bg-sunken rounded-full p-1.5 transition-colors"
          aria-label="Close"
        >
          <svg
            className="w-4 h-4"
            fill="none"
            stroke="currentColor"
            viewBox="0 0 24 24"
          >
            <path
              strokeLinecap="round"
              strokeLinejoin="round"
              strokeWidth={2}
              d="M6 18L18 6M6 6l12 12"
            />
          </svg>
        </button>
      </div>

      {/* Scrollable Content Area - Only this scrolls */}
      <div
        className="p-4 space-y-3 overflow-y-auto flex-1"
        style={{ maxHeight: "calc(60vh - 80px)" }}
      >
        {/* ID */}
        <div>
          <span className="text-faint text-xs uppercase tracking-wide">
            ID:
          </span>
          <p className="text-muted font-mono text-sm break-all mt-0.5">
            {node.id}
          </p>
        </div>

        {/* Name */}
        <div>
          <span className="text-faint text-xs uppercase tracking-wide">
            Name:
          </span>
          <p className="text-ink font-medium text-sm mt-0.5">
            {node.name}
          </p>
        </div>

        {/* Stream/Badge */}
        {node.group && (
          <div className="flex items-center gap-2 pt-1">
            <span className="text-xs px-2 py-0.5 rounded-full bg-chip text-muted">
              {node.group}
            </span>
          </div>
        )}

        {/* Value/Data Section */}
        <div className="pt-2 border-t border-line">
          {renderNodeValue()}
        </div>
      </div>
    </div>
  );
}

export default function GraphView({ records }: GraphViewProps) {
  const fgRef = useRef<ForceGraphMethods | undefined>(undefined);
  const containerRef = useRef<HTMLDivElement>(null);
  const [selectedNode, setSelectedNode] = useState<SelectedNode | null>(null);
  const [dimensions, setDimensions] = useState({ width: 800, height: 500 });
  const stabilizedRef = useRef(false);

  const graphData = useMemo(() => {
    return extractGraphData(records);
  }, [records]);

  useEffect(() => {
    const el = containerRef.current;
    if (!el) return;

    let timeoutId: NodeJS.Timeout;
    const updateDimensions = () => {
      clearTimeout(timeoutId);
      timeoutId = setTimeout(() => {
        setDimensions({
          width: el.clientWidth || 800,
          height: el.clientHeight || 600,
        });
      }, 100);
    };

    updateDimensions();
    const ro = new ResizeObserver(() => updateDimensions());
    ro.observe(el);
    return () => {
      clearTimeout(timeoutId);
      ro.disconnect();
    };
  }, []);

  useEffect(() => {
    stabilizedRef.current = false;
  }, [graphData]);

  // react-force-graph mutates the node objects in place to add x/y/z.
  const formattedGraphData: { nodes: RenderedNode[]; links: GraphLink[] } =
    useMemo(
      () => ({
        nodes: graphData.nodes.map((node) => ({
          id: node.id,
          name: node.label,
          val: node.val,
          color: node.color,
          group: node.stream,
        })),
        links: graphData.links.map((link) => ({
          source: link.source,
          target: link.target,
          label: link.label,
        })),
      }),
      [graphData],
    );

  const handleEngineStop = useCallback(() => {
    if (!fgRef.current || stabilizedRef.current) return;
    stabilizedRef.current = true;
  }, []);

  const handleNodeClick = useCallback(
    (node: NodeObject) => {
      if (!fgRef.current || !node) return;

      const id = String(node.id);
      const found = graphData.nodes.find((item) => item.id === id);
      if (!found) {
        setSelectedNode(null);
        return;
      }
      setSelectedNode({
        id,
        name: found.label,
        group: found.stream,
        color: found.color,
        value: found.value,
      });
    },
    [graphData],
  );

  // Zoom controls - using camera distance for 3D
  const handleZoomIn = useCallback(() => {
    if (!fgRef.current) return;
    const camera = fgRef.current.camera();
    const currentPosition = camera.position;
    // Move camera closer (reduce distance)
    fgRef.current.cameraPosition(
      {
        x: currentPosition.x * 0.8,
        y: currentPosition.y * 0.8,
        z: currentPosition.z * 0.8,
      },
      { x: 0, y: 0, z: 0 },
      200,
    );
  }, []);

  const handleZoomOut = useCallback(() => {
    if (!fgRef.current) return;
    const camera = fgRef.current.camera();
    const currentPosition = camera.position;
    // Move camera further (increase distance)
    fgRef.current.cameraPosition(
      {
        x: currentPosition.x * 1.2,
        y: currentPosition.y * 1.2,
        z: currentPosition.z * 1.2,
      },
      { x: 0, y: 0, z: 0 },
      200,
    );
  }, []);

  const handleZoomToFit = useCallback(() => {
    if (!fgRef.current) return;
    // Calculate bounding box of all nodes to determine optimal camera distance
    const nodes = formattedGraphData?.nodes || [];
    if (nodes.length === 0) return;

    let minX = Infinity,
      maxX = -Infinity;
    let minY = Infinity,
      maxY = -Infinity;
    let minZ = Infinity,
      maxZ = -Infinity;

    nodes.forEach((node) => {
      if (
        node.x !== undefined &&
        node.y !== undefined &&
        node.z !== undefined
      ) {
        minX = Math.min(minX, node.x);
        maxX = Math.max(maxX, node.x);
        minY = Math.min(minY, node.y);
        maxY = Math.max(maxY, node.y);
        minZ = Math.min(minZ, node.z);
        maxZ = Math.max(maxZ, node.z);
      }
    });

    // If nodes don't have positions yet, use center
    const centerX = (minX + maxX) / 2 || 0;
    const centerY = (minY + maxY) / 2 || 0;
    const centerZ = (minZ + maxZ) / 2 || 0;

    // Calculate distance needed to fit all nodes
    const width = maxX - minX || 100;
    const height = maxY - minY || 100;
    const depth = maxZ - minZ || 100;
    const maxDimension = Math.max(width, height, depth);

    // Camera distance proportional to graph size + padding
    const distance = maxDimension * 1.5 + 50;

    fgRef.current.cameraPosition(
      { x: centerX, y: centerY, z: centerZ + distance },
      { x: centerX, y: centerY, z: centerZ },
      500,
    );
  }, [formattedGraphData]);

  useEffect(() => {
    const handleEscape = (e: KeyboardEvent) => {
      if (e.key === "Escape" && selectedNode) {
        setSelectedNode(null);
      }
    };
    window.addEventListener("keydown", handleEscape);
    return () => window.removeEventListener("keydown", handleEscape);
  }, [selectedNode]);

  if (graphData.nodes.length === 0 || dimensions.width === 0) {
    return null;
  }

  return (
    <div
      ref={containerRef}
      className="w-full h-[500px] overflow-hidden bg-surface relative"
    >
      <ForceGraph3D
        ref={fgRef}
        graphData={formattedGraphData}
        width={dimensions.width}
        height={dimensions.height}
        backgroundColor="rgba(0,0,0,0)"
        nodeLabel={nodeTooltipLabel}
        nodeColor={getNodeColor}
        nodeVal={getNodeSize}
        linkLabel={linkTooltipLabel}
        linkWidth={1.5}
        linkDirectionalArrowLength={4}
        linkDirectionalArrowRelPos={1}
        linkColor={() => "#a1a1aa"}
        onNodeClick={handleNodeClick}
        onEngineStop={handleEngineStop}
        cooldownTicks={Infinity}
        cooldownTime={3000}
        d3AlphaDecay={0.03}
        d3VelocityDecay={0.5}
        d3AlphaMin={0.005}
        warmupTicks={1000}
        enableNodeDrag={true}
        enableNavigationControls={true}
        showNavInfo={true}
      />

      {/* Zoom Controls */}
      <div className="absolute top-4 right-4 z-10 flex flex-col gap-2">
        <button
          onClick={handleZoomIn}
          className="bg-surface/90 backdrop-blur-sm p-2 rounded-lg border border-line shadow-md hover:bg-sunken transition-colors"
          aria-label="Zoom In"
          title="Zoom In"
        >
          <ZoomIn className="w-5 h-5 text-muted" />
        </button>
        <button
          onClick={handleZoomOut}
          className="bg-surface/90 backdrop-blur-sm p-2 rounded-lg border border-line shadow-md hover:bg-sunken transition-colors"
          aria-label="Zoom Out"
          title="Zoom Out"
        >
          <ZoomOut className="w-5 h-5 text-muted" />
        </button>
        <button
          onClick={handleZoomToFit}
          className="bg-surface/90 backdrop-blur-sm p-2 rounded-lg border border-line shadow-md hover:bg-sunken transition-colors"
          aria-label="Zoom to Fit"
          title="Zoom to Fit"
        >
          <Maximize className="w-5 h-5 text-muted" />
        </button>
      </div>

      {/* Stats overlay */}
      <div className="absolute bottom-4 left-4 z-10 bg-surface/80 backdrop-blur-sm rounded-lg px-3 py-1.5 text-xs text-muted border border-line">
        <span>
          Nodes: {formattedGraphData.nodes.length} | Links:{" "}
          {formattedGraphData.links.length}
        </span>
      </div>

      {/* Selected node detail panel */}
      {selectedNode && (
        <NodeDetailPanel
          node={selectedNode}
          onClose={() => setSelectedNode(null)}
        />
      )}
    </div>
  );
}
