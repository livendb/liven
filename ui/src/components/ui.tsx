import { type ReactNode, useEffect, useRef } from "react";
import { X } from "lucide-react";

export function PageHeader({
  title,
  actions,
}: {
  title: string;
  actions?: ReactNode;
}) {
  return (
    <div className="flex flex-wrap items-end justify-between gap-4">
      <h1 className="text-[26px] font-bold tracking-[-0.03em]">{title}</h1>
      {actions && <div className="flex flex-wrap gap-2">{actions}</div>}
    </div>
  );
}

export function Card({
  title,
  aside,
  children,
  className = "",
}: {
  title?: ReactNode;
  aside?: ReactNode;
  children: ReactNode;
  className?: string;
}) {
  return (
    <section className={`card ${className}`}>
      {title && (
        <header className="card-title">
          <h2>{title}</h2>
          {aside && (
            <div className="flex flex-wrap items-center gap-1.5 font-mono text-[11px] font-medium text-faint">
              {aside}
            </div>
          )}
        </header>
      )}
      {children}
    </section>
  );
}

export function KeyValue({ rows }: { rows: [string, ReactNode][] }) {
  return (
    <dl className="grid grid-cols-[140px_1fr] gap-x-3 gap-y-2 px-4 py-3.5 text-[13px]">
      {rows.map(([k, v]) => (
        <div key={k} className="contents">
          <dt className="text-faint">{k}</dt>
          <dd className="min-w-0 break-words">{v}</dd>
        </div>
      ))}
    </dl>
  );
}

export function Pill({
  tone = "neutral",
  children,
}: {
  tone?: "ok" | "bad" | "warn" | "neutral";
  children: ReactNode;
}) {
  return <span className={`pill pill-${tone}`}>{children}</span>;
}

export function Segmented<T extends string>({
  options,
  value,
  onChange,
  label,
}: {
  options: readonly T[];
  value: T;
  onChange: (v: T) => void;
  label: string;
}) {
  return (
    <div className="seg" role="group" aria-label={label}>
      {options.map((o) => (
        <button
          key={o}
          type="button"
          aria-pressed={o === value}
          onClick={() => onChange(o)}
        >
          {o}
        </button>
      ))}
    </div>
  );
}

export function Modal({
  title,
  aside,
  onClose,
  dismissOnBackdrop = true,
  children,
}: {
  title: string;
  aside?: ReactNode;
  onClose: () => void;
  dismissOnBackdrop?: boolean;
  children: ReactNode;
}) {
  const ref = useRef<HTMLDivElement>(null);
  useEffect(() => {
    ref.current?.focus();
  }, []);
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => e.key === "Escape" && onClose();
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [onClose]);

  return (
    <div
      className="fixed inset-0 z-50 grid place-items-start overflow-y-auto bg-black/45 px-4 pt-[12vh] dark:bg-black/60"
      onMouseDown={dismissOnBackdrop ? onClose : undefined}
    >
      <div
        ref={ref}
        tabIndex={-1}
        role="dialog"
        aria-modal="true"
        aria-label={title}
        className="card mx-auto w-full max-w-[520px] shadow-[0_30px_60px_-20px_rgba(36,27,23,.45)] outline-none"
        onMouseDown={(e) => e.stopPropagation()}
      >
        <header className="card-title text-[15px]">
          <h2>{title}</h2>
          <div className="flex items-center gap-2 font-mono text-[11px] text-faint">
            {aside}
            <button
              type="button"
              className="rounded p-1 text-faint hover:text-ink"
              aria-label="Close"
              onClick={onClose}
            >
              <X size={16} />
            </button>
          </div>
        </header>
        <div className="flex flex-col gap-3.5 p-4">{children}</div>
      </div>
    </div>
  );
}

export function Pager({
  page,
  totalPages,
  onPage,
  total,
  pageSize,
  onPageSize,
  pageSizeOptions = [10, 25, 50, 100, 200, 500],
}: {
  page: number;
  totalPages: number;
  onPage: (page: number) => void;
  total?: number;
  pageSize?: number;
  onPageSize?: (size: number) => void;
  pageSizeOptions?: number[];
}) {
  const start = total && pageSize ? (page - 1) * pageSize + 1 : undefined;
  const end =
    total && pageSize ? Math.min(page * pageSize, total) : undefined;

  return (
    <footer className="mt-auto flex flex-wrap items-center gap-3 border-t border-hair px-4 py-2.5 text-[12.5px] text-faint">
      {pageSize && onPageSize && (
        <label className="flex items-center gap-1.5">
          Per page
          <select
            className="rounded border border-line bg-surface px-1 py-0.5 text-ink"
            value={pageSize}
            onChange={(e) => onPageSize(Number(e.target.value))}
          >
            {pageSizeOptions.map((size) => (
              <option key={size} value={size}>
                {size}
              </option>
            ))}
          </select>
        </label>
      )}
      <span>
        {start !== undefined && end !== undefined && total !== undefined
          ? `Showing ${start}–${end} of ${total.toLocaleString()}`
          : `Page ${page} of ${Math.max(1, totalPages)}`}
      </span>
      <span className="ml-auto flex gap-1">
        <button
          type="button"
          className="btn btn-sm"
          disabled={page <= 1}
          onClick={() => onPage(Math.max(1, page - 1))}
        >
          Prev
        </button>
        <button
          type="button"
          className="btn btn-sm"
          disabled={page >= totalPages}
          onClick={() => onPage(Math.min(totalPages, page + 1))}
        >
          Next
        </button>
      </span>
    </footer>
  );
}
