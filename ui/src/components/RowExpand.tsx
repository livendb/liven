import { useState } from "react";
import { ChevronDown, ChevronRight } from "lucide-react";
import { Record } from "../types";
import { parseStringifiedJson } from "../utils/api";
import CodeBlock from "./CodeBlock";
import { KeyValue, Pill } from "./ui";

export interface RowExpandProps {
  record: Record;
}

function compactEmbeddings(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(compactEmbeddings);
  if (value && typeof value === "object") {
    const out: { [key: string]: unknown } = {};
    for (const [key, val] of Object.entries(value as { [key: string]: unknown })) {
      if (key === "embedding" && Array.isArray(val) && val.length > 16) {
        out[key] = `[${val.length} values]`;
      } else {
        out[key] = compactEmbeddings(val);
      }
    }
    return out;
  }
  return value;
}

function formatTimestamp(timestamp: number): string {
  const date = new Date(timestamp);
  return Number.isNaN(date.getTime()) ? String(timestamp) : date.toISOString();
}

export default function RowExpand({ record }: RowExpandProps) {
  const [isOpen, setIsOpen] = useState(false);
  const tombstone = !!(record.flags & 0x02);

  let formattedValue: string;
  try {
    const parsedValue = parseStringifiedJson(record.value);
    formattedValue = JSON.stringify(compactEmbeddings(parsedValue), null, 2);
  } catch {
    formattedValue = String(record.value);
  }

  return (
    <div className="rounded-xl border border-line bg-surface transition hover:border-accent/40">
      <button
        type="button"
        aria-expanded={isOpen}
        onClick={() => setIsOpen(!isOpen)}
        className="flex w-full items-center gap-3 px-4 py-3 text-left font-mono text-[12px]"
      >
        <span className="text-faint">#{record.sequence_id}</span>
        <span className="rounded bg-chip px-1.5 py-0.5 text-[11px] text-muted">
          {record.stream_name}
        </span>
        <span className="min-w-0 flex-1 truncate font-semibold text-ink">
          {record.key}
        </span>
        <span className="hidden truncate text-faint sm:block">
          {tombstone
            ? "TOMBSTONE"
            : `${formattedValue.replace(/\s+/g, " ").trim().slice(0, 56)}${
                formattedValue.length > 56 ? "..." : ""
              }`}
        </span>
        <span className="hidden whitespace-nowrap text-faint md:block">
          {formatTimestamp(record.timestamp)}
        </span>
        {isOpen ? <ChevronDown size={15} /> : <ChevronRight size={15} />}
      </button>

      {isOpen && (
        <div className="space-y-4 border-t border-hair px-4 py-4">
          <div className="flex flex-wrap items-center gap-2 font-mono text-[11px] text-faint">
            {tombstone ? (
              <Pill tone="bad">tombstone</Pill>
            ) : (
              <Pill tone="ok">active</Pill>
            )}
            <span>flags 0x0{record.flags}</span>
            <span>·</span>
            <span>{formatTimestamp(record.timestamp)}</span>
          </div>
          <div className="rounded-lg border border-hair">
            <KeyValue
              rows={[
                ["Key", <span className="font-mono">{record.key}</span>],
                [
                  "Sequence",
                  <span className="font-mono">#{record.sequence_id}</span>,
                ],
                ["Type tag", <span className="font-mono">{record.type_tag}</span>],
              ]}
            />
          </div>
          <div>
            <div className="label mb-1.5">Payload</div>
            <CodeBlock code={formattedValue} language="json" />
          </div>
        </div>
      )}
    </div>
  );
}
