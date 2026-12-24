import React, { useMemo, useRef, useState } from "react";
import CodeMirror from "@uiw/react-codemirror";
import {
  autocompletion,
  type CompletionContext,
  type CompletionResult,
} from "@codemirror/autocomplete";
import { StreamLanguage, type StringStream } from "@codemirror/language";
import {
  AlertTriangle,
  BookOpen,
  CheckCircle2,
  Play,
  Search,
  XCircle,
} from "lucide-react";
import { Record } from "../types";
import { getDbApiUrl, normalizeRecord } from "../utils/api";
import { gruvboxDark, atomOneLight } from "../utils/theme";
import RowExpand from "../components/RowExpand";
import PrettifiedGridView from "../components/PrettifiedGridView";
import GraphView from "../components/GraphView";
import {
  Card,
  KeyValue,
  Modal,
  PageHeader,
  Pager,
  Segmented,
} from "../components/ui";
import { QUERY_GUIDE } from "../constants/queryGuide";
import CodeBlock from "../components/CodeBlock";
import { errorMessage } from "../utils/errors";

export interface QueryConsoleProps {
  query: string;
  setQuery: (query: string) => void;
  queryResults: Record[];
  setQueryResults: React.Dispatch<React.SetStateAction<Record[]>>;
  isQueryRunning: boolean;
  setIsQueryRunning: (running: boolean) => void;
  queryStats: { count: number; timeMs: number };
  setQueryStats: (stats: { count: number; timeMs: number }) => void;
  activeStreamQuery: string | null;
  setActiveStreamQuery: (query: string | null) => void;
  queryCurrentPage: number;
  setQueryCurrentPage: (page: number) => void;
  queryPageSize: number;
  setQueryPageSize: (size: number) => void;
  queryError: string;
  setQueryError: (error: string) => void;
  resolvedTheme: "light" | "dark";
  wsConnected: boolean;
  wsRef: React.MutableRefObject<WebSocket | null>;
  addActivity: (
    message: string,
    category: "storage" | "query" | "server" | "stream",
    type?: "info" | "success" | "warn" | "error",
  ) => void;
  streams: string[];
  userRole?: string | null;
}

type View = "List" | "Table" | "Graph";

const livenLanguage = StreamLanguage.define({
  token(stream: StringStream) {
    if (stream.eatSpace()) return null;
    if (stream.match(/^"[^"]*"/)) return "string";
    if (stream.match(/^'[^']*'/)) return "string";
    if (stream.match(/^\d+(?:\.\d+)?/)) return "number";
    if (
      stream.match(
        /^\.(?:insert|upsert|update|delete|empty|listen|remember|forget)\b/,
      )
    )
      return "className";
    if (
      stream.match(
        /^(?:from|drop|streams|tail|filter|limit|get|map|count|group|sort|page|enrich|window|correlate|sequence|chain|vector_search|vector_filter|recall|history|trash|distinct|export|explain|backup|status|cursor|rotate_tenant_key|shred_tenant|vec|avg|sum|min|max)\b/,
      )
    )
      return "keyword";
    if (
      stream.match(/^(?:and|or|not|in|contains|startsWith|endsWith|between)\b/)
    )
      return "operator";
    if (stream.match(/^(?:==|!=|>=|<=|>|<|=|\|)/)) return "operator";
    if (stream.match(/^[a-zA-Z_][a-zA-Z0-9_-]*/)) return "variable";
    stream.next();
    return null;
  },
});

function getQueryCompletions(streams: string[]) {
  return (context: CompletionContext): CompletionResult | null => {
    const before = context.state.doc.sliceString(
      Math.max(0, context.pos - 50),
      context.pos,
    );
    const matchStream = before.match(
      /(?:from|drop)\s*\(\s*["']([a-zA-Z0-9_-]*)$/,
    );
    if (matchStream) {
      const typed = matchStream[1];
      return {
        from: context.pos - typed.length,
        options: streams
          .filter((s) => s !== "auth_keys")
          .map((s) => ({
            label: s,
            type: "variable",
            detail: "Database stream",
          })),
      };
    }

    const word = context.matchBefore(/\w+/);
    if (!word && !context.explicit) return null;
    return {
      from: word ? word.from : context.pos,
      options: [
        { label: "from", apply: 'from("', type: "keyword" },
        { label: "drop", apply: 'drop("', type: "keyword" },
        { label: "streams", apply: "streams()", type: "keyword" },
        { label: "status", apply: "status()", type: "keyword" },
        { label: "explain", apply: "explain(", type: "keyword" },
        { label: "backup", apply: 'backup("', type: "keyword" },
        { label: "rotate_tenant_key", apply: 'rotate_tenant_key("', type: "keyword" },
        { label: "shred_tenant", apply: 'shred_tenant("', type: "keyword" },
        { label: "tail", apply: 'tail("', type: "keyword" },
        { label: "history", apply: "| history()", type: "function" },
        { label: "filter", apply: "| filter(", type: "function" },
        { label: "limit", apply: "| limit(", type: "function" },
        { label: "get", apply: '| get("', type: "function" },
        { label: "map", apply: "| map(", type: "function" },
        { label: "distinct", apply: "| distinct(", type: "function" },
        { label: "count", apply: "| count()", type: "function" },
        { label: "sort", apply: "| sort(", type: "function" },
        { label: "group", apply: "| group(", type: "function" },
        { label: "page", apply: "| page(", type: "function" },
        { label: "window", apply: "| window(", type: "function" },
        { label: "enrich", apply: '| enrich("', type: "function" },
        { label: "correlate", apply: '| correlate("', type: "function" },
        { label: "sequence", apply: "| sequence(", type: "function" },
        { label: "chain", apply: '| chain("', type: "function" },
        { label: "vector_filter", apply: "| vector_filter(", type: "function" },
        { label: "vector_search", apply: "| vector_search(", type: "function" },
        { label: "recall", apply: "| recall(", type: "function" },
        { label: "trash", apply: "| trash()", type: "function" },
        { label: "export", apply: "| export(", type: "function" },
        { label: "remember", apply: ".remember(", type: "function" },
        { label: "forget", apply: ".forget(", type: "function" },
        { label: "insert", apply: ".insert(", type: "function" },
        { label: "upsert", apply: ".upsert(", type: "function" },
        { label: "update", apply: ".update(", type: "function" },
        { label: "delete", apply: ".delete(", type: "function" },
        { label: "empty", apply: ".empty()", type: "function" },
        { label: "listen", apply: ".listen()", type: "function" },
      ],
    };
  };
}

function getStreamLabel(query: string): { label: string; stream: string } {
  const trimmed = query.trim();
  const tailMatch = trimmed.match(/^tail\s*\(\s*["']([^"']+)["']\s*\)/);
  if (tailMatch) return { label: "Tailing", stream: tailMatch[1] };
  const fromMatch = trimmed.match(/^from\s*\(\s*["']([^"']+)["']\s*\)/);
  if (fromMatch) return { label: "Listening to", stream: fromMatch[1] };
  return { label: "Streaming", stream: trimmed.split(/\s|\||\(/)[0] || trimmed };
}

const DESTRUCTIVE = /(\.forget\s*\(|\.delete\s*\(|\.empty\s*\(|^drop\s*\(|shred_tenant\s*\()/;

export default function QueryConsole({
  query,
  setQuery,
  queryResults,
  setQueryResults,
  isQueryRunning,
  setIsQueryRunning,
  queryStats,
  setQueryStats,
  activeStreamQuery,
  setActiveStreamQuery,
  queryCurrentPage,
  setQueryCurrentPage,
  queryPageSize,
  setQueryPageSize,
  queryError,
  setQueryError,
  resolvedTheme,
  wsConnected,
  wsRef,
  addActivity,
  streams,
  userRole,
}: QueryConsoleProps) {
  const [viewMode, setViewMode] = useState<View>("List");
  const [hasExecuted, setHasExecuted] = useState(false);
  const [confirmQuery, setConfirmQuery] = useState<string | null>(null);
  const [guideCat, setGuideCat] = useState(QUERY_GUIDE[0].category);
  const editorRef = useRef<HTMLDivElement>(null);

  const loadGuideQuery = (code: string) => {
    setQuery(code);
    if (queryError) setQueryError("");
    const container = editorRef.current;
    if (!container) return;
    container.scrollIntoView({ behavior: "smooth", block: "nearest" });
    container.querySelector<HTMLElement>(".cm-content")?.focus();
  };

  const autocompleteExtension = useMemo(
    () => autocompletion({ override: [getQueryCompletions(streams)] }),
    [streams],
  );

  const guideCategories = QUERY_GUIDE.filter(
    (g) => !g.adminOnly || userRole === "admin",
  );
  const activeGuide =
    guideCategories.find((g) => g.category === guideCat) || guideCategories[0];

  const executeQueryNow = async () => {
    if (!query.trim()) {
      setQueryError("Query expression cannot be empty.");
      return;
    }
    setQueryError("");
    setIsQueryRunning(true);
    setQueryResults([]);
    setQueryStats({ count: 0, timeMs: 0 });
    setQueryCurrentPage(1);
    setHasExecuted(false);

    const startTime = performance.now();
    const queryTrimmed = query.trim();
    addActivity(
      `Running query: "${queryTrimmed.substring(0, 60)}${queryTrimmed.length > 60 ? "..." : ""}"`,
      "query",
      "info",
    );

    const isLive =
      queryTrimmed.includes(".listen()") || queryTrimmed.startsWith("tail(");

    if (isLive) {
      if (!wsRef.current || !wsConnected) {
        setQueryError(
          "Real-time subscriptions require an active WebSocket connection.",
        );
        setIsQueryRunning(false);
        return;
      }
      wsRef.current.send(
        JSON.stringify({ type: "query", query: queryTrimmed }),
      );
      setIsQueryRunning(false);
      setHasExecuted(true);
      setActiveStreamQuery(queryTrimmed);
      addActivity(`Subscribed: "${queryTrimmed}"`, "query", "info");
      return;
    }

    setActiveStreamQuery(null);
    try {
      const res = await fetch(getDbApiUrl("/api/query"), {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ query }),
      });
      const elapsed = Math.round(performance.now() - startTime);

      if (res.status === 403) {
        const text = await res.text();
        setQueryError(`Permission denied: ${text}`);
        addActivity(`Query rejected: ${text}`, "query", "error");
      } else if (res.ok) {
        if (/\|\s*export\s*\(/.test(queryTrimmed)) {
          const body = await res.text();
          const blob = new Blob([body], { type: "text/plain;charset=utf-8" });
          const url = URL.createObjectURL(blob);
          const link = document.createElement("a");
          link.href = url;
          link.download = `liven-export-${Date.now()}.jsonl`;
          document.body.appendChild(link);
          link.click();
          document.body.removeChild(link);
          URL.revokeObjectURL(url);
          setQueryStats({ count: 0, timeMs: elapsed });
          setHasExecuted(true);
          addActivity(`Export downloaded in ${elapsed}ms`, "query", "success");
        } else {
          const recs: Record[] = await res.json();
          const normalized = recs.map(normalizeRecord);
          setQueryResults(normalized);
          setQueryStats({ count: normalized.length, timeMs: elapsed });
          setHasExecuted(true);
          addActivity(
            `Query returned ${normalized.length} record(s) in ${elapsed}ms`,
            "query",
            "success",
          );
        }
      } else {
        const text = await res.text();
        setQueryError(text || "Query execution failed.");
        addActivity(`Query error: ${text}`, "query", "error");
      }
    } catch (e) {
      const message = errorMessage(e, "Unknown error");
      setQueryError(message);
      addActivity(`Query failed: ${message}`, "query", "error");
    } finally {
      setIsQueryRunning(false);
    }
  };

  const runQuery = async () => {
    if (DESTRUCTIVE.test(query.trim())) {
      setConfirmQuery(query);
      return;
    }
    await executeQueryNow();
  };

  const stopStreaming = () => {
    setActiveStreamQuery(null);
    setQueryError("");
    if (wsRef.current) {
      wsRef.current.close();
      addActivity("Stopped live subscription.", "query", "warn");
    }
  };

  const firstResult = queryResults[0];
  const isMutationStatus =
    queryResults.length === 1 &&
    firstResult?.key === "status" &&
    typeof firstResult?.value === "string" &&
    firstResult.value.startsWith('{"status":');
  let mutationData: { status?: string; affected_rows?: number } = {};
  if (isMutationStatus) {
    try {
      mutationData = JSON.parse(firstResult.value as string);
    } catch {
      // ignore malformed status payload
    }
  }

  const totalCount = queryResults.length;
  const totalPages = Math.max(1, Math.ceil(totalCount / queryPageSize));
  const startIndex = (queryCurrentPage - 1) * queryPageSize;
  const endIndex = Math.min(startIndex + queryPageSize, totalCount);
  const paginatedResults = queryResults.slice(startIndex, endIndex);

  return (
    <>
      <PageHeader
        title="Query"
        actions={
          <a
            href="https://livendb.com/docs/query"
            target="_blank"
            rel="noopener noreferrer"
            className="btn"
          >
            <BookOpen size={14} aria-hidden="true" />
            Docs
          </a>
        }
      />
      <div className="grid flex-1 gap-4 xl:grid-cols-[1fr_300px]">
        <div className="flex min-w-0 flex-col gap-4">
          <label className="sr-only" htmlFor="query-editor">
            Query
          </label>
          <div
            ref={editorRef}
            className="relative overflow-hidden rounded-xl border border-line bg-surface [&_.cm-content]:pb-10"
          >
            <CodeMirror
              id="query-editor"
              value={query}
              height="140px"
              onChange={(val) => {
                setQuery(val);
                if (queryError) setQueryError("");
              }}
              theme={resolvedTheme === "dark" ? gruvboxDark : atomOneLight}
              basicSetup={{
                highlightActiveLine: false,
                highlightActiveLineGutter: false,
              }}
              extensions={[livenLanguage, autocompleteExtension]}
              className="font-mono text-[13.5px]"
            />
            <div className="absolute bottom-2 right-2 z-10 flex items-center gap-2">
              <button
                type="button"
                className="btn btn-sm"
                onClick={() => {
                  const trimmed = query.trim();
                  const explained = /^explain\s*\(/.test(trimmed)
                    ? trimmed
                    : `explain('${trimmed}')`;
                  setQuery(explained);
                  addActivity(
                    "Loaded explain() wrapper for the query.",
                    "query",
                    "info",
                  );
                }}
              >
                Explain
              </button>
              <button
                type="button"
                className="btn btn-sm btn-primary"
                onClick={runQuery}
                disabled={isQueryRunning}
              >
                <Play size={13} />
                {isQueryRunning ? "Running..." : "Run"}
              </button>
            </div>
          </div>

          {activeStreamQuery && (
            <div className="flex flex-wrap items-center gap-3 rounded-lg border border-ok/30 bg-ok-soft px-4 py-3 text-[12.5px]">
              <span className="inline-flex items-center gap-1.5 font-mono text-ok">
                <span className="h-1.5 w-1.5 rounded-full bg-ok" />
                {getStreamLabel(activeStreamQuery).label}{" "}
                {getStreamLabel(activeStreamQuery).stream}
              </span>
              <span className="text-faint">
                Streaming — {queryStats.count} record(s) received
              </span>
              <button
                type="button"
                className="btn btn-sm btn-danger ml-auto"
                onClick={stopStreaming}
              >
                Stop streaming
              </button>
            </div>
          )}

          {queryError && (
            <div
              role="alert"
              className="flex items-start gap-2 rounded-lg border border-bad/30 bg-bad-soft px-4 py-3 text-[12.5px] text-bad"
            >
              <XCircle size={16} className="mt-0.5 shrink-0" />
              <span>{queryError}</span>
            </div>
          )}

          <Card
            className="flex flex-1 flex-col overflow-hidden"
            title="Query output"
            aside={
              <>
                {queryResults.length > 0 && (
                  <>
                    {isMutationStatus ? (
                      <span>
                        {mutationData.affected_rows ?? 0} row(s) affected
                      </span>
                    ) : (
                      <span>{queryStats.count} record(s)</span>
                    )}
                    <span>·</span>
                    <span>{queryStats.timeMs} ms</span>
                  </>
                )}
                <Segmented
                  label="Output view"
                  options={["List", "Table", "Graph"] as View[]}
                  value={viewMode}
                  onChange={setViewMode}
                />
              </>
            }
          >
            {queryResults.length === 0 ? (
              <div className="flex flex-1 flex-col items-center justify-center px-6 py-16 text-center">
                <Search className="mb-3 text-faint" size={28} />
                <p className="text-[13px] text-muted">
                  {hasExecuted ? "No records matched." : "Run a query to see results."}
                </p>
              </div>
            ) : isMutationStatus ? (
              <div className="p-6">
                <div className="flex items-center gap-2 text-ok">
                  <CheckCircle2 size={18} />
                  <span className="text-[15px] font-semibold">
                    Mutation committed
                  </span>
                </div>
                <div className="mt-4 rounded-lg border border-line">
                  <KeyValue
                    rows={[
                      ["Affected rows", String(mutationData.affected_rows ?? 0)],
                      ["Query", <span className="font-mono">{query}</span>],
                    ]}
                  />
                </div>
                <details className="mt-4 text-[12.5px] text-muted">
                  <summary className="cursor-pointer font-mono text-faint hover:text-ink">
                    Raw response
                  </summary>
                  <pre className="code mt-2 overflow-x-auto whitespace-pre-wrap">
                    {JSON.stringify(firstResult, null, 2)}
                  </pre>
                </details>
              </div>
            ) : (
              <>
                <div className="flex-1 overflow-auto">
                  {viewMode === "List" && (
                    <div className="flex flex-col gap-2 p-4">
                      {paginatedResults.map((rec, idx) => (
                        <RowExpand
                          key={`${rec.stream_name}:${rec.key}:${rec.sequence_id}:${idx}`}
                          record={rec}
                        />
                      ))}
                    </div>
                  )}
                  {viewMode === "Table" && (
                    <PrettifiedGridView records={paginatedResults} />
                  )}
                  {viewMode === "Graph" && (
                    <div className="p-4">
                      <GraphView records={paginatedResults} />
                    </div>
                  )}
                </div>
                <Pager
                  page={queryCurrentPage}
                  totalPages={totalPages}
                  onPage={setQueryCurrentPage}
                  total={totalCount}
                  pageSize={queryPageSize}
                  onPageSize={(size) => {
                    setQueryPageSize(size);
                    setQueryCurrentPage(1);
                  }}
                />
              </>
            )}
          </Card>
        </div>

        <Card title="Query guide" className="self-start">
          <div className="flex flex-wrap gap-1.5 border-b border-hair px-3.5 py-2.5">
            {guideCategories.map((g) => (
              <button
                key={g.category}
                type="button"
                onClick={() => setGuideCat(g.category)}
                className={`chip ${activeGuide?.category === g.category ? "chip-on" : ""}`}
              >
                {g.category}
              </button>
            ))}
          </div>
          <ul className="flex flex-col gap-3.5 px-3.5 py-3 text-[12.5px]">
            {activeGuide?.samples.map((sample) => (
              <li key={sample.title}>
                <div className="flex items-center gap-2">
                  <b>{sample.title}</b>
                  <span className="pill pill-neutral">{sample.badge}</span>
                </div>
                <p className="mt-0.5 text-faint">{sample.desc}</p>
                <CodeBlock
                  code={sample.code}
                  language="liven"
                  className="my-1.5 px-2.5 py-2 text-[11.5px]"
                />
                {sample.hint && (
                  <p className="mt-1 text-[11.5px] text-faint">{sample.hint}</p>
                )}
                <button
                  type="button"
                  className="mt-1 font-mono text-[11.5px] text-ok hover:underline"
                  onClick={() => loadGuideQuery(sample.code)}
                >
                  Load query →
                </button>
              </li>
            ))}
          </ul>
        </Card>
      </div>

      {confirmQuery && (
        <Modal
          title="Confirm destructive query"
          aside="cannot be undone"
          onClose={() => setConfirmQuery(null)}
        >
          <div className="flex items-start gap-3 text-bad">
            <AlertTriangle size={20} className="mt-0.5 shrink-0" />
            <p className="text-[13px] leading-relaxed">
              This query deletes or drops data. Review it before continuing.
            </p>
          </div>
          <pre className="code overflow-x-auto whitespace-pre-wrap">
            {confirmQuery}
          </pre>
          <div className="flex justify-end gap-2">
            <button
              type="button"
              className="btn"
              onClick={() => setConfirmQuery(null)}
            >
              Cancel
            </button>
            <button
              type="button"
              className="btn btn-danger"
              onClick={() => {
                setConfirmQuery(null);
                void executeQueryNow();
              }}
            >
              Run destructive query
            </button>
          </div>
        </Modal>
      )}
    </>
  );
}

