import { type ReactNode, useEffect, useRef, useState } from "react";
import { Link, useLocation } from "wouter";
import {
  Database,
  KeyRound,
  LayoutGrid,
  LogOut,
  Menu,
  Moon,
  Settings2,
  Sun,
  TerminalSquare,
  X,
} from "lucide-react";
import Logo from "./Logo";
import type { ThemeChoice } from "../theme";

const THEMES: { value: ThemeChoice; label: string; icon: typeof Sun }[] = [
  { value: "light", label: "Light", icon: Sun },
  { value: "dark", label: "Dark", icon: Moon },
];


export interface ShellProps {
  theme: ThemeChoice;
  onTheme: (theme: ThemeChoice) => void;
  userRole: string | null;
  userId: string | null;
  wsConnected: boolean;
  hasAttemptedConnect: boolean;
  onReconnect: () => void;
  onSignOut: () => void;
  children: ReactNode;
}

export default function Shell({
  theme,
  onTheme,
  userRole,
  userId,
  wsConnected,
  hasAttemptedConnect,
  onReconnect,
  onSignOut,
  children,
}: ShellProps) {
  const [location] = useLocation();
  const [open, setOpen] = useState(false);
  const [accountOpen, setAccountOpen] = useState(false);
  const accountRef = useRef<HTMLDivElement>(null);
  const showAdmin = userRole === "admin";

  const account = userId || userRole || "local";
  const initials = account.slice(0, 2).toUpperCase();

  useEffect(() => {
    if (!accountOpen) return;
    const onPointerDown = (e: MouseEvent) => {
      if (!accountRef.current?.contains(e.target as Node)) {
        setAccountOpen(false);
      }
    };
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === "Escape") setAccountOpen(false);
    };
    window.addEventListener("mousedown", onPointerDown);
    window.addEventListener("keydown", onKeyDown);
    return () => {
      window.removeEventListener("mousedown", onPointerDown);
      window.removeEventListener("keydown", onKeyDown);
    };
  }, [accountOpen]);

  const navGroups = [
    {
      group: "Data",
      items: [
        { to: "/", label: "Overview", icon: LayoutGrid },
        { to: "/query", label: "Query", icon: TerminalSquare },
        { to: "/explorer", label: "Streams", icon: Database },
      ],
    },
    ...(showAdmin
      ? [
          {
            group: "Admin",
            items: [
              { to: "/security", label: "Keys and access", icon: KeyRound },
              { to: "/system", label: "System", icon: Settings2 },
            ],
          },
        ]
      : []),
  ];

  const sidebar = (
    <nav
      aria-label="Main"
      className="flex h-full flex-col gap-1 bg-side px-3.5 py-[18px] text-[#e9d6cc]"
    >
      <div className="flex items-center gap-2.5 px-2 pb-4 text-[26px] font-bold text-white">
        <Logo size={50} />
        LivenDB
      </div>
      <div className="mt-14 flex flex-col gap-1">
        {navGroups.map(({ group, items }) => (
          <div key={group}>
            <div className="px-2.5 pb-1.5 pt-3.5 font-mono text-[10.5px] font-medium uppercase tracking-[0.14em] text-[#a8877a]">
              {group}
            </div>
            {items.map(({ to, label, icon: Icon }) => {
              const active =
                to === "/"
                  ? location === "/" || location === "/dashboard"
                  : location.startsWith(to);
              return (
                <Link
                  key={to}
                  href={to}
                  onClick={() => setOpen(false)}
                  aria-current={active ? "page" : undefined}
                  className={`flex items-center gap-2.5 rounded-lg px-2.5 py-2 text-[14px] transition ${
                    active
                      ? "bg-side-line text-white"
                      : "text-[#d8c2b7] hover:bg-white/5"
                  }`}
                >
                  <Icon
                    size={16}
                    className="text-[#c58b76]"
                    aria-hidden="true"
                  />
                  {label}
                </Link>
              );
            })}
          </div>
        ))}
      </div>
      <div className="mt-auto flex flex-col gap-2.5 border-t border-side-line pt-2.5">
        <div
          role="radiogroup"
          aria-label="Theme"
          className="grid grid-cols-2 gap-0.5 rounded-lg border border-side-line bg-black/20 p-[3px]"
        >
          {THEMES.map(({ value, label, icon: Icon }) => (
            <button
              key={value}
              type="button"
              role="radio"
              aria-checked={theme === value}
              onClick={() => onTheme(value)}
              className={`flex items-center justify-center gap-1 rounded-md py-1.5 text-[11.5px] ${
                theme === value
                  ? "bg-[#4a342b] text-white"
                  : "text-[#a8877a] hover:text-white"
              }`}
            >
              <Icon size={12} aria-hidden="true" />
              {label}
            </button>
          ))}
        </div>
        <div className="relative flex items-center justify-between gap-2" ref={accountRef}>
          <button
            type="button"
            aria-haspopup="menu"
            aria-expanded={accountOpen}
            aria-label="Account menu"
            title={account}
            onClick={() => setAccountOpen((v) => !v)}
            className="grid h-8 w-8 shrink-0 place-items-center rounded-full bg-accent text-[12px] font-semibold text-white transition hover:opacity-90 focus-visible:outline focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-accent"
          >
            {initials}
          </button>
          <button
            type="button"
            onClick={() => {
              if (!wsConnected) onReconnect();
            }}
            title={
              wsConnected
                ? "Real-time connection active"
                : "Click to reconnect the real-time socket"
            }
            className={`inline-flex items-center gap-1.5 font-mono text-[10.5px] font-medium ${
              wsConnected
                ? "text-[#6fd6ae]"
                : hasAttemptedConnect
                  ? "text-[#f09a80]"
                  : "text-[#a8877a]"
            }`}
          >
            <span
              className={`h-[7px] w-[7px] rounded-full ${
                wsConnected
                  ? "bg-[#4fd1a0]"
                  : hasAttemptedConnect
                    ? "bg-[#f08a70]"
                    : "bg-[#a8877a]"
              }`}
            />
            {wsConnected
              ? "CONNECTED"
              : hasAttemptedConnect
                ? "OFFLINE · RETRY"
                : "CONNECTING"}
          </button>
          {accountOpen && (
            <div
              role="menu"
              className="card absolute bottom-[calc(100%+8px)] left-0 z-50 w-[190px] overflow-hidden shadow-[0_18px_40px_-16px_rgba(36,27,23,.45)]"
            >
              <div
                role="presentation"
                className="truncate border-b border-hair px-3 py-2.5 text-[12.5px] text-muted"
              >
                {account}
              </div>
              <button
                type="button"
                role="menuitem"
                onClick={() => {
                  setAccountOpen(false);
                  onSignOut();
                }}
                className="flex w-full items-center gap-2 px-3 py-2.5 text-left text-[13px] text-ink transition hover:bg-sunken"
              >
                <LogOut size={14} />
                Log out
              </button>
            </div>
          )}
        </div>
      </div>
    </nav>
  );

  return (
    <div className="flex min-h-screen">
      <aside className="sticky top-0 hidden h-screen w-[232px] shrink-0 lg:block">
        {sidebar}
      </aside>
      {open && (
        <div className="fixed inset-0 z-40 lg:hidden">
          <div
            className="absolute inset-0 bg-black/50"
            onClick={() => setOpen(false)}
          />
          <aside className="absolute inset-y-0 left-0 w-[260px]">
            {sidebar}
            <button
              type="button"
              aria-label="Close menu"
              className="absolute right-3 top-4 text-white"
              onClick={() => setOpen(false)}
            >
              <X size={18} />
            </button>
          </aside>
        </div>
      )}
      <div className="flex min-w-0 flex-1 flex-col">
        <button
          type="button"
          aria-label="Open menu"
          className="card fixed left-4 top-4 z-30 p-2 text-muted shadow-sm lg:hidden"
          onClick={() => setOpen(true)}
        >
          <Menu size={20} />
        </button>
        <main className="mx-auto flex w-full max-w-[1600px] flex-1 flex-col gap-4 px-4 pb-[22px] pt-16 sm:px-6 lg:pt-[22px]">
          {children}
        </main>
      </div>
    </div>
  );
}
