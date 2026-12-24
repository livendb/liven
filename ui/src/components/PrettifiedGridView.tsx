import { Record } from "../types";
import { parseStringifiedJson } from "../utils/api";
import type { JsonValue } from "../types";

export interface PrettifiedGridViewProps {
  records: Record[];
}

function formatTimestamp(timestamp: number): string {
  const date = new Date(timestamp);
  return Number.isNaN(date.getTime()) ? String(timestamp) : date.toISOString();
}

export default function PrettifiedGridView({
  records,
}: PrettifiedGridViewProps) {
  const parsedRecords = records.map((rec) => {
    let parsed: JsonValue = null;
    let isObject = false;
    if (!(rec.flags & 0x02)) {
      try {
        parsed = parseStringifiedJson(rec.value) as JsonValue;
        isObject =
          typeof parsed === "object" &&
          parsed !== null &&
          !Array.isArray(parsed);
      } catch {
        parsed = rec.value;
      }
    }
    return { record: rec, parsed, isObject };
  });

  const keys = new Set<string>();
  for (const item of parsedRecords) {
    if (item.isObject) {
      Object.keys(item.parsed as { [key: string]: JsonValue }).forEach((k) =>
        keys.add(k),
      );
    }
  }
  const dynamicColumns = Array.from(keys).sort();
  const hasScalar = parsedRecords.some(
    (item) => !(item.record.flags & 0x02) && !item.isObject,
  );

  const renderCell = (
    item: (typeof parsedRecords)[number],
    colKey: string,
  ) => {
    if (item.record.flags & 0x02) {
      return <span className="text-bad">tombstone</span>;
    }
    if (!item.isObject) {
      if (colKey === "__raw_value__") {
        const value =
          item.parsed !== null && typeof item.parsed === "object"
            ? JSON.stringify(item.parsed)
            : String(item.parsed);
        return (
          <span className="block max-w-[400px] truncate font-mono" title={value}>
            {value}
          </span>
        );
      }
      return <span className="text-faint">-</span>;
    }
    const value = (item.parsed as { [key: string]: JsonValue })[colKey];
    if (value === undefined) return <span className="text-faint">-</span>;
    if (value === null) return <span className="italic text-faint">null</span>;
    if (typeof value === "boolean") {
      return (
        <span className="font-mono text-[11px] text-muted">
          {value ? "true" : "false"}
        </span>
      );
    }
    if (typeof value === "number") {
      return <span className="font-mono tabular-nums">{value}</span>;
    }
    if (typeof value === "object") {
      const stringified = JSON.stringify(value);
      return (
        <span
          className="block max-w-[260px] truncate font-mono text-[11.5px] text-muted"
          title={stringified}
        >
          {stringified}
        </span>
      );
    }
    const text = String(value);
    return (
      <span className="block max-w-[300px] truncate" title={text}>
        {text}
      </span>
    );
  };

  return (
    <>
      <div className="hidden overflow-x-auto md:block">
        <table className="table min-w-[800px]">
          <thead>
            <tr>
              <th>Seq</th>
              <th>Stream</th>
              <th>Key</th>
              {dynamicColumns.length > 0 ? (
                dynamicColumns.map((col) => <th key={col}>{col}</th>)
              ) : (
                <th>Value</th>
              )}
              {dynamicColumns.length > 0 && hasScalar && <th>Value</th>}
              <th>Timestamp</th>
            </tr>
          </thead>
          <tbody>
            {parsedRecords.map((item, idx) => (
              <tr
                key={`${item.record.stream_name}:${item.record.key}:${item.record.sequence_id}:${idx}`}
              >
                <td className="font-mono text-faint">
                  #{item.record.sequence_id}
                </td>
                <td className="font-mono text-[11.5px] text-muted">
                  {item.record.stream_name}
                </td>
                <td
                  className="max-w-[180px] truncate font-mono"
                  title={item.record.key}
                >
                  {item.record.key}
                </td>
                {dynamicColumns.length > 0 ? (
                  <>
                    {dynamicColumns.map((col) => (
                      <td key={col} className="max-w-[300px]">
                        {renderCell(item, col)}
                      </td>
                    ))}
                    {hasScalar && (
                      <td className="max-w-[300px]">
                        {renderCell(item, "__raw_value__")}
                      </td>
                    )}
                  </>
                ) : (
                  <td className="max-w-[400px]">
                    {renderCell(item, "__raw_value__")}
                  </td>
                )}
                <td className="whitespace-nowrap font-mono text-[11.5px] text-faint">
                  {formatTimestamp(item.record.timestamp)}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>

      <div className="block space-y-3 p-4 md:hidden">
        {parsedRecords.map((item, idx) => (
          <div
            key={`${item.record.stream_name}:${item.record.key}:${item.record.sequence_id}:${idx}`}
            className="rounded-xl border border-line bg-surface p-4 text-[12.5px]"
          >
            <div className="flex items-center justify-between border-b border-hair pb-2 font-mono">
              <span>#{item.record.sequence_id}</span>
              <span className="text-[11px] text-faint">
                {item.record.stream_name}
              </span>
            </div>
            <dl className="mt-3 grid grid-cols-[96px_1fr] gap-x-3 gap-y-2">
              <dt className="text-faint">Key</dt>
              <dd className="break-all font-mono">{item.record.key}</dd>
              {dynamicColumns.map((col) => (
                <div key={col} className="contents">
                  <dt className="text-faint">{col}</dt>
                  <dd className="min-w-0">{renderCell(item, col)}</dd>
                </div>
              ))}
              {!item.isObject && (
                <>
                  <dt className="text-faint">Value</dt>
                  <dd className="min-w-0">
                    {renderCell(item, "__raw_value__")}
                  </dd>
                </>
              )}
              <dt className="text-faint">Timestamp</dt>
              <dd className="font-mono text-[11.5px] text-faint">
                {formatTimestamp(item.record.timestamp)}
              </dd>
            </dl>
          </div>
        ))}
      </div>
    </>
  );
}
