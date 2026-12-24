import { useEffect, useMemo, useState } from "react";
import {
  AlertTriangle,
  BookOpen,
  CheckCircle2,
  ChevronRight,
  Download,
  FileText,
  Loader2,
  Plus,
  Search,
  Trash2,
  Upload,
  XCircle,
} from "lucide-react";
import { Record as LivenRecord } from "../types";
import { getDbApiUrl, normalizeRecord } from "../utils/api";
import { errorMessage } from "../utils/errors";
import RowExpand from "../components/RowExpand";
import PrettifiedGridView from "../components/PrettifiedGridView";
import { Card, Modal, PageHeader, Pager, Segmented } from "../components/ui";

export interface StreamExplorerProps {
  streams: string[];
  selectedStream: string;
  setSelectedStream: (stream: string) => void;
  browsedRecords: LivenRecord[];
  setBrowsedRecords: React.Dispatch<React.SetStateAction<LivenRecord[]>>;
  browsedCurrentPage: number;
  setBrowsedCurrentPage: (page: number) => void;
  browsedPageSize: number;
  setBrowsedPageSize: (size: number) => void;
  loadStreamRecords: () => Promise<void>;
  fetchStreams: () => Promise<void>;
  addActivity: (
    message: string,
    category: "storage" | "query" | "server" | "stream",
    type?: "info" | "success" | "warn" | "error",
  ) => void;
  userRole?: string | null;
}

export default function StreamExplorer({
  streams,
  selectedStream,
  setSelectedStream,
  browsedRecords,
  setBrowsedRecords,
  browsedCurrentPage,
  setBrowsedCurrentPage,
  browsedPageSize,
  setBrowsedPageSize,
  loadStreamRecords,
  fetchStreams,
  addActivity,
  userRole,
}: StreamExplorerProps) {
  const [viewMode, setViewMode] = useState<"List" | "Table">("Table");
  const [tab, setTab] = useState<"Records" | "History">("Records");
  const [filter, setFilter] = useState("");
  const [notice, setNotice] = useState("");

  const [isImportOpen, setIsImportOpen] = useState(false);
  const [importText, setImportText] = useState("");
  const [importError, setImportError] = useState("");
  const [importSuccess, setImportSuccess] = useState("");
  const [isSubmitting, setIsSubmitting] = useState(false);

  const [historyRecords, setHistoryRecords] = useState<LivenRecord[] | null>(null);
  const [historyPage, setHistoryPage] = useState(1);
  const [historyError, setHistoryError] = useState("");

  const [isExporting, setIsExporting] = useState(false);

  const [isDeleteOpen, setIsDeleteOpen] = useState(false);
  const [deleteConfirm, setDeleteConfirm] = useState("");
  const [deleteError, setDeleteError] = useState("");
  const [isDeleting, setIsDeleting] = useState(false);

  const visibleStreams = useMemo(
    () =>
      streams.filter(
        (s) => s !== "auth_keys" && s.includes(filter.trim()),
      ),
    [streams, filter],
  );
  const streamCount = useMemo(
    () => streams.filter((s) => s !== "auth_keys").length,
    [streams],
  );

  const importSyntaxError = useMemo(() => {
    if (!importText.trim()) return "";
    const lines = importText.split("\n");
    for (let i = 0; i < lines.length; i++) {
      const line = lines[i].trim();
      if (!line) continue;
      try {
        JSON.parse(line);
      } catch {
        return `JSONL syntax error (line ${i + 1})`;
      }
    }
    return "";
  }, [importText]);

  const importCount = useMemo(
    () =>
      importText
        .split("\n")
        .filter((line) => line.trim()).length,
    [importText],
  );

  useEffect(() => {
    if (tab !== "History" || !selectedStream) return;
    let cancelled = false;
    const load = async () => {
      setHistoryError("");
      setHistoryRecords(null);
      setHistoryPage(1);
      try {
        const res = await fetch(getDbApiUrl("/api/query"), {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            query: `from(${JSON.stringify(selectedStream)}) | history() | limit(10000)`,
          }),
        });
        if (!res.ok) {
          throw new Error(await res.text());
        }
        const recs: LivenRecord[] = await res.json();
        if (!cancelled) setHistoryRecords(recs.map(normalizeRecord));
      } catch (e) {
        if (!cancelled) {
          setHistoryError(errorMessage(e, "Failed to load stream history."));
        }
      }
    };
    void load();
    return () => {
      cancelled = true;
    };
  }, [tab, selectedStream]);

  const handleFile = (e: React.ChangeEvent<HTMLInputElement>) => {
    const file = e.target.files?.[0];
    if (!file) return;
    const reader = new FileReader();
    reader.onload = (evt) => {
      setImportText(String(evt.target?.result || ""));
      setImportSuccess("");
      setImportError("");
    };
    reader.onerror = () => setImportError("Failed to read file.");
    reader.readAsText(file);
  };

  const handleBulkImport = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!selectedStream || !importText.trim() || importSyntaxError) return;
    setIsSubmitting(true);
    setImportError("");
    setImportSuccess("");
    try {
      const batch: Array<{ stream: string; key: string; value: unknown }> = [];
      const lines = importText.split("\n");
      for (let i = 0; i < lines.length; i++) {
        const line = lines[i].trim();
        if (!line) continue;
        const parsed = JSON.parse(line) as Record<string, unknown>;
        const value =
          parsed.value !== undefined
            ? parsed.value
            : Object.fromEntries(
                Object.entries(parsed).filter(
                  ([k]) => !["stream", "stream_name", "key"].includes(k),
                ),
              );
        batch.push({
          stream:
            typeof parsed.stream === "string"
              ? parsed.stream
              : typeof parsed.stream_name === "string"
                ? parsed.stream_name
                : selectedStream,
          key:
            typeof parsed.key === "string"
              ? parsed.key
              : `gen_${i}_${Date.now()}`,
          value,
        });
      }
      const res = await fetch(getDbApiUrl("/api/ingest"), {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(batch),
      });
      if (!res.ok) throw new Error(await res.text());
      setImportSuccess(`Imported ${batch.length} record(s).`);
      setImportText("");
      addActivity(
        `Imported ${batch.length} record(s) from JSONL.`,
        "storage",
        "success",
      );
      void fetchStreams();
      void loadStreamRecords();
    } catch (e) {
      const message = errorMessage(e, "Import failed.");
      setImportError(message);
      addActivity(`Import failed: ${message}`, "storage", "error");
    } finally {
      setIsSubmitting(false);
    }
  };

  const handleExport = async () => {
    if (!selectedStream) return;
    setIsExporting(true);
    setNotice("");
    try {
      const res = await fetch(getDbApiUrl("/api/query"), {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          query: `from(${JSON.stringify(selectedStream)}) | export(jsonl)`,
        }),
      });
      if (!res.ok) throw new Error(await res.text());
      const body = await res.text();
      const blob = new Blob([body], { type: "text/plain;charset=utf-8" });
      const url = URL.createObjectURL(blob);
      const link = document.createElement("a");
      link.href = url;
      link.download = `${selectedStream}-${Date.now()}.jsonl`;
      document.body.appendChild(link);
      link.click();
      document.body.removeChild(link);
      URL.revokeObjectURL(url);
      addActivity(`Exported "${selectedStream}" as JSONL.`, "query", "success");
    } catch (e) {
      const message = errorMessage(e, "Export failed.");
      setNotice(message);
      addActivity(`Export failed: ${message}`, "query", "error");
    } finally {
      setIsExporting(false);
    }
  };

  const handleDelete = async () => {
    if (deleteConfirm !== selectedStream) return;
    setIsDeleting(true);
    setDeleteError("");
    try {
      const res = await fetch(getDbApiUrl("/api/query"), {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          query: `drop(${JSON.stringify(selectedStream)})`,
        }),
      });
      if (!res.ok) throw new Error(await res.text());
      addActivity(`Dropped stream "${selectedStream}".`, "stream", "success");
      setSelectedStream("");
      setBrowsedRecords([]);
      await fetchStreams();
      setIsDeleteOpen(false);
      setDeleteConfirm("");
    } catch (e) {
      setDeleteError(errorMessage(e, "Delete failed."));
    } finally {
      setIsDeleting(false);
    }
  };

  const isHistory = tab === "History";
  const records = isHistory ? (historyRecords ?? []) : browsedRecords;
  const page = isHistory ? historyPage : browsedCurrentPage;
  const setPage = isHistory ? setHistoryPage : setBrowsedCurrentPage;
  const totalPages = Math.max(1, Math.ceil(records.length / browsedPageSize));
  const startIndex = (page - 1) * browsedPageSize;
  const pageRecords = records.slice(startIndex, startIndex + browsedPageSize);

  return (
    <>
      <PageHeader
        title={`Streams (${streamCount})`}
        actions={
          <a
            href="https://livendb.com/docs/glossary"
            target="_blank"
            rel="noopener noreferrer"
            className="btn"
          >
            <BookOpen size={14} aria-hidden="true" />
            Docs
          </a>
        }
      />
      <div className="grid flex-1 gap-4 lg:grid-cols-[300px_1fr]">
        <Card className="self-start overflow-hidden">
          <div className="border-b border-hair p-3">
            <input
              className="input"
              placeholder="Search..."
              aria-label="Search streams"
              value={filter}
              onChange={(e) => setFilter(e.target.value)}
            />
          </div>
          <table className="table">
            <tbody>
              {visibleStreams.map((stream) => (
                <tr
                  key={stream}
                  className={`cursor-pointer ${
                    stream === selectedStream
                      ? "bg-accent-soft"
                      : "hover:bg-sunken"
                  }`}
                  onClick={() => {
                    setSelectedStream(stream);
                    setNotice("");
                  }}
                >
                  <td>
                    <button
                      type="button"
                      className="flex w-full items-center justify-between gap-2 text-left font-mono"
                      aria-current={stream === selectedStream}
                    >
                      <span className="truncate">{stream}</span>
                      <ChevronRight size={14} className="shrink-0 text-faint" />
                    </button>
                  </td>
                </tr>
              ))}
              {visibleStreams.length === 0 && (
                <tr>
                  <td className="py-8 text-center text-faint">No streams.</td>
                </tr>
              )}
            </tbody>
          </table>
        </Card>

        <Card className="flex min-w-0 flex-col overflow-hidden">
          {!selectedStream ? (
            <div className="flex flex-col items-center justify-center p-12 text-center text-muted">
              <Search className="mb-3 text-faint" size={26} />
              <p className="text-[13px]">Select a stream to browse its records.</p>
            </div>
          ) : (
            <>
              <div className="flex flex-wrap items-center justify-between gap-3 border-b border-hair px-4 py-3.5">
                <h2 className="min-w-0 break-all font-mono text-[17px] font-medium">
                  {selectedStream}
                </h2>
                <div className="flex flex-wrap items-center gap-2">
                  <Segmented
                    label="Record view"
                    options={["List", "Table"] as const}
                    value={viewMode}
                    onChange={setViewMode}
                  />
                  {userRole && userRole !== "read-only" && (
                    <button
                      type="button"
                      className="btn"
                      onClick={() => {
                        setImportText("");
                        setImportError("");
                        setImportSuccess("");
                        setIsImportOpen(true);
                      }}
                    >
                      <Upload size={14} /> Import JSONL
                    </button>
                  )}
                  <button
                    type="button"
                    className="btn"
                    onClick={handleExport}
                    disabled={isExporting}
                  >
                    <Download size={14} />{" "}
                    {isExporting ? "Exporting..." : "Export JSONL"}
                  </button>
                  {userRole === "admin" && (
                    <button
                      type="button"
                      className="btn btn-danger"
                      onClick={() => {
                        setDeleteConfirm("");
                        setDeleteError("");
                        setIsDeleteOpen(true);
                      }}
                    >
                      <Trash2 size={14} /> Delete stream
                    </button>
                  )}
                </div>
              </div>

              <div role="tablist" className="flex gap-1 border-b border-line px-3">
                {(["Records", "History"] as const).map((t) => (
                  <button
                    key={t}
                    role="tab"
                    type="button"
                    aria-selected={tab === t}
                    onClick={() => setTab(t)}
                    className={`-mb-px border-b-2 px-3.5 py-2.5 text-[13.5px] ${
                      tab === t
                        ? "border-accent font-semibold text-accent-text"
                        : "border-transparent text-muted"
                    }`}
                  >
                    {t}
                  </button>
                ))}
              </div>

              {notice && (
                <div
                  role="alert"
                  className="mx-4 mt-4 flex items-start gap-2 rounded-lg border border-bad/30 bg-bad-soft px-3 py-2.5 text-[12.5px] text-bad"
                >
                  <XCircle size={15} className="mt-0.5 shrink-0" />
                  {notice}
                </div>
              )}

              <div className="flex-1 overflow-auto">
                {isHistory && historyError ? (
                  <div
                    role="alert"
                    className="m-4 rounded-lg border border-bad/30 bg-bad-soft px-3 py-2.5 text-[12.5px] text-bad"
                  >
                    {historyError}
                  </div>
                ) : isHistory && historyRecords === null ? (
                  <div className="flex items-center justify-center gap-2 py-16 text-[13px] text-muted">
                    <Loader2 size={16} className="animate-spin" />
                    Loading history...
                  </div>
                ) : pageRecords.length === 0 ? (
                  <div className="py-16 text-center text-[13px] text-muted">
                    {isHistory
                      ? "No history available."
                      : "No records in this stream."}
                  </div>
                ) : viewMode === "Table" ? (
                  <PrettifiedGridView records={pageRecords} />
                ) : (
                  <div className="flex flex-col gap-2 p-4">
                    {pageRecords.map((record, idx) => (
                      <RowExpand
                        key={`${record.stream_name}:${record.key}:${record.sequence_id}:${idx}`}
                        record={record}
                      />
                    ))}
                  </div>
                )}
              </div>

              {records.length > 0 && (
                <Pager
                  page={page}
                  totalPages={totalPages}
                  onPage={setPage}
                  total={records.length}
                  pageSize={browsedPageSize}
                  onPageSize={(size) => {
                    setBrowsedPageSize(size);
                    setPage(1);
                  }}
                />
              )}
            </>
          )}
        </Card>
      </div>

      {isImportOpen && (
        <Modal
          title={`Import into ${selectedStream}`}
          aside="JSONL"
          onClose={() => setIsImportOpen(false)}
          dismissOnBackdrop={false}
        >
          <p className="text-[12.5px] text-muted">
            One JSON object per line with <code>key</code> and{" "}
            <code>value</code>. Exported records using <code>stream_name</code>{" "}
            are accepted.
          </p>
          <label className="sr-only" htmlFor="jsonl-input">
            JSONL records
          </label>
          <textarea
            id="jsonl-input"
            rows={8}
            spellCheck={false}
            value={importText}
            onChange={(e) => {
              setImportText(e.target.value);
              setImportSuccess("");
              setImportError("");
            }}
            className="code w-full resize-y"
          />
          <div className="flex flex-wrap items-center justify-between gap-2">
            <label className="btn cursor-pointer">
              <FileText size={14} /> Upload .jsonl
              <input
                type="file"
                accept=".jsonl,.json,.txt"
                className="sr-only"
                onChange={handleFile}
              />
            </label>
            <span className="flex items-center gap-2">
              <button
                type="button"
                className="btn"
                onClick={() => setIsImportOpen(false)}
              >
                Cancel
              </button>
              <button
                type="button"
                className="btn btn-primary"
                disabled={
                  isSubmitting ||
                  !importText.trim() ||
                  !!importSyntaxError ||
                  !selectedStream
                }
                onClick={(e) => void handleBulkImport(e)}
              >
                {isSubmitting ? (
                  <Loader2 size={14} className="animate-spin" />
                ) : (
                  <Plus size={14} />
                )}
                Import {importCount} record{importCount === 1 ? "" : "s"}
              </button>
            </span>
          </div>
          {(importError || importSyntaxError) && (
            <div
              role="alert"
              className="flex items-start gap-2 rounded-lg bg-bad-soft px-3 py-2.5 text-[12.5px] text-bad"
            >
              <XCircle size={15} className="mt-0.5 shrink-0" />
              {importError || importSyntaxError}
            </div>
          )}
          {importSuccess && (
            <div className="flex items-start gap-2 rounded-lg bg-ok-soft px-3 py-2.5 text-[12.5px] text-ok">
              <CheckCircle2 size={15} className="mt-0.5 shrink-0" />
              {importSuccess}
            </div>
          )}
        </Modal>
      )}

      {isDeleteOpen && (
        <Modal
          title="Delete stream"
          aside="cannot be undone"
          onClose={() => setIsDeleteOpen(false)}
        >
          <div className="flex items-start gap-3 text-bad">
            <AlertTriangle size={20} className="mt-0.5 shrink-0" />
            <p className="text-[13px] leading-relaxed">
              This drops the stream and its stored records. Type{" "}
              <b className="font-mono">{selectedStream}</b> to confirm.
            </p>
          </div>
          <input
            className="input font-mono"
            value={deleteConfirm}
            onChange={(e) => setDeleteConfirm(e.target.value)}
            placeholder={selectedStream}
            aria-label="Confirm stream name"
          />
          {deleteError && (
            <p role="alert" className="text-[12.5px] text-bad">
              {deleteError}
            </p>
          )}
          <div className="flex justify-end gap-2">
            <button
              type="button"
              className="btn"
              onClick={() => setIsDeleteOpen(false)}
            >
              Cancel
            </button>
            <button
              type="button"
              className="btn btn-danger"
              disabled={deleteConfirm !== selectedStream || isDeleting}
              onClick={() => void handleDelete()}
            >
              {isDeleting ? (
                <Loader2 size={14} className="animate-spin" />
              ) : (
                <Trash2 size={14} />
              )}
              Delete stream
            </button>
          </div>
        </Modal>
      )}
    </>
  );
}
