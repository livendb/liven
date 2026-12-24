import { useCallback, useEffect, useRef, useState } from "react";
import { Route, Switch, useLocation } from "wouter";
import { Shield, X, XCircle } from "lucide-react";

import Shell from "./components/Shell";
import Dashboard from "./pages/Dashboard";
import QueryConsole from "./pages/QueryConsole";
import StreamExplorer from "./pages/StreamExplorer";
import Security from "./pages/Security";
import Backup from "./pages/Backup";
import System from "./pages/System";
import Login from "./pages/Login";

import { ActivityLog, Metrics, Record } from "./types";
import { getDbApiUrl, normalizeRecord } from "./utils/api";
import { errorMessage } from "./utils/errors";
import { fetchAuthStatus, submitSystemLogout } from "./utils/requests";
import { useTheme } from "./theme";

type SessionInfo = { user_id?: string; permissions?: string };

export default function App() {
  const { theme, setTheme, resolvedTheme } = useTheme();
  const [location, setLocation] = useLocation();

  const [securityMode, setSecurityMode] = useState<string>("auth_key");
  const [isAuthenticated, setIsAuthenticated] = useState<boolean>(false);
  const [userRole, setUserRole] = useState<string | null>(null);
  const [userId, setUserId] = useState<string | null>(null);
  const [authChecking, setAuthChecking] = useState<boolean>(true);
  const [capabilityError, setCapabilityError] = useState<string | null>(null);

  useEffect(() => {
    const originalFetch = window.fetch;
    window.fetch = async (input, init) => {
      init = init || {};
      init.credentials = "include";
      const response = await originalFetch(input, init);
      if (response.status === 401) {
        const urlStr =
          typeof input === "string"
            ? input
            : input instanceof Request
              ? input.url
              : "";
        if (
          !urlStr.includes("/api/system/auth/status") &&
          !urlStr.includes("/api/system/auth/login") &&
          !urlStr.includes("/api/system/config")
        ) {
          setIsAuthenticated(false);
        }
      } else if (response.status === 403) {
        let message = "You don't have permission to perform this action.";
        try {
          const text = await (await response.clone().text()).trim();
          if (text) message = text;
        } catch {
          // fall back to default message
        }
        setCapabilityError(message);
      }
      return response;
    };
    return () => {
      window.fetch = originalFetch;
    };
  }, []);

  useEffect(() => {
    if (!authChecking) {
      if (securityMode === "auth_key" && !isAuthenticated) {
        if (location !== "/login") setLocation("/login");
      } else if (isAuthenticated && location === "/login") {
        setLocation("/");
      }
    }
  }, [authChecking, securityMode, isAuthenticated, location, setLocation]);

  useEffect(() => {
    if (!capabilityError) return;
    const timer = setTimeout(() => setCapabilityError(null), 4000);
    return () => clearTimeout(timer);
  }, [capabilityError]);

  useEffect(() => {
    if (!authChecking && location === "/security" && userRole !== "admin") {
      setLocation("/unauthorized");
    }
  }, [authChecking, location, userRole, setLocation]);

  const [wsConnected, setWsConnected] = useState(false);
  const [hasAttemptedConnect, setHasAttemptedConnect] = useState(false);
  const [metrics, setMetrics] = useState<Metrics>({
    ram_usage: 0,
    disk_size: 0,
    segments: 0,
    sequence_id: 0,
    reads: 0,
    writes: 0,
    key_count: 0,
    total_streams: 0,
  });

  const [activities, setActivities] = useState<ActivityLog[]>([]);
  const [activityFilter, setActivityFilter] = useState<
    "all" | "storage" | "query" | "stream" | "server"
  >("all");

  const addActivity = useCallback(
    (
      message: string,
      category: "storage" | "query" | "server" | "stream",
      type: "info" | "success" | "warn" | "error" = "info",
    ) => {
      const newLog: ActivityLog = {
        id: Math.random().toString(36).substring(2, 9),
        timestamp: new Date().toLocaleTimeString(),
        type,
        category,
        message,
      };
      setActivities((prev) => [newLog, ...prev].slice(0, 100));
    },
    [],
  );

  const [query, setQuery] = useState('from("logs") | limit(10)');
  const [queryResults, setQueryResults] = useState<Record[]>([]);
  const [isQueryRunning, setIsQueryRunning] = useState(false);
  const [queryStats, setQueryStats] = useState({ count: 0, timeMs: 0 });
  const [activeStreamQuery, setActiveStreamQuery] = useState<string | null>(
    null,
  );
  const activeStreamQueryRef = useRef<string | null>(null);
  useEffect(() => {
    activeStreamQueryRef.current = activeStreamQuery;
  }, [activeStreamQuery]);

  const [queryCurrentPage, setQueryCurrentPage] = useState<number>(1);
  const [queryPageSize, setQueryPageSize] = useState<number>(50);
  const [queryError, setQueryError] = useState("");

  const [streams, setStreams] = useState<string[]>([]);
  const [selectedStream, setSelectedStream] = useState<string>("");
  const [browsedRecords, setBrowsedRecords] = useState<Record[]>([]);
  const [browsedCurrentPage, setBrowsedCurrentPage] = useState<number>(1);
  const [browsedPageSize, setBrowsedPageSize] = useState<number>(50);

  const [readsChart, setReadsChart] = useState<number[]>(
    Array.from({ length: 120 }, () => 0),
  );
  const [writesChart, setWritesChart] = useState<number[]>(
    Array.from({ length: 120 }, () => 0),
  );

  const prevMetricsRef = useRef<Metrics | null>(null);
  const lastReadsRef = useRef<number | null>(null);
  const lastWritesRef = useRef<number | null>(null);
  const wsRef = useRef<WebSocket | null>(null);

  const loadSession = useCallback(async () => {
    try {
      const status = await fetchAuthStatus();
      if (status.authenticated) {
        setIsAuthenticated(true);
        setUserRole(status.role || null);
        setUserId(status.user_id || null);
      } else {
        setIsAuthenticated(false);
        setUserRole(null);
        setUserId(null);
      }
    } catch {
      setIsAuthenticated(false);
      setUserRole(null);
      setUserId(null);
    }
  }, []);

  useEffect(() => {
    const initApp = async () => {
      try {
        const res = await fetch("/api/system/config");
        if (!res.ok) throw new Error(`system config returned ${res.status}`);
        const data = await res.json();
        const mode = data.security?.mode || "auth_key";
        setSecurityMode(mode);
        if (mode === "auth_key") {
          await loadSession();
        } else {
          setIsAuthenticated(true);
          setUserRole("admin");
          setUserId("local");
        }
      } catch (err) {
        // Fail closed: never leave the dashboard open without config/auth.
        console.error("App initialization failed:", err);
        setSecurityMode("auth_key");
        setIsAuthenticated(false);
        setUserRole(null);
        addActivity(
          "Could not load system configuration. Authentication is required.",
          "server",
          "error",
        );
      } finally {
        setAuthChecking(false);
      }
    };
    void initApp();
  }, [addActivity, loadSession]);

  const connectWS = useCallback(
    function connect() {
      const wsProtocol = window.location.protocol === "https:" ? "wss:" : "ws:";
      const ws = new WebSocket(
        `${wsProtocol}//${window.location.host}/ws`,
      );
      wsRef.current = ws;

      ws.onopen = () => {
        setWsConnected(true);
        setHasAttemptedConnect(true);
        lastReadsRef.current = null;
        lastWritesRef.current = null;
        addActivity(
          "Real-time live WebSocket connection established.",
          "server",
          "success",
        );
      };

      ws.onclose = () => {
        setWsConnected(false);
        setHasAttemptedConnect(true);
        if (wsRef.current === ws) {
          addActivity(
            "Real-time live WebSocket connection lost. Retrying...",
            "server",
            "error",
          );
          setTimeout(() => {
            if (wsRef.current === ws) connect();
          }, 3000);
        }
      };

      ws.onmessage = (event) => {
        try {
          const msg = JSON.parse(event.data);
          if (msg.type === "metrics") {
            const nextReads = typeof msg.reads === "number" ? msg.reads : 0;
            const nextWrites = typeof msg.writes === "number" ? msg.writes : 0;
            setMetrics({
              ram_usage: msg.ram_usage,
              disk_size: msg.disk_size,
              segments: msg.segments,
              sequence_id: msg.sequence_id,
              reads: nextReads,
              writes: nextWrites,
              key_count: msg.key_count,
              total_streams: msg.total_streams,
            });

            let readsDelta = 0;
            let writesDelta = 0;
            if (lastReadsRef.current !== null) {
              readsDelta = Math.max(0, nextReads - lastReadsRef.current);
            }
            if (lastWritesRef.current !== null) {
              writesDelta = Math.max(0, nextWrites - lastWritesRef.current);
            }
            lastReadsRef.current = nextReads;
            lastWritesRef.current = nextWrites;

            setReadsChart((prev) => [...prev.slice(1), readsDelta]);
            setWritesChart((prev) => [...prev.slice(1), writesDelta]);

            if (writesDelta > 0) {
              addActivity(
                `Wrote ${writesDelta} frame(s) (seq #${nextWrites})`,
                "storage",
                "success",
              );
            }
            if (
              prevMetricsRef.current &&
              prevMetricsRef.current.key_count !== msg.key_count
            ) {
              addActivity(
                `Live key index updated: ${msg.key_count} keys`,
                "storage",
                "info",
              );
            }

            prevMetricsRef.current = msg;
          } else if (msg.type === "query_result") {
            if (activeStreamQueryRef.current) {
              setQueryResults((prev) => [
                normalizeRecord(msg.data),
                ...prev,
              ].slice(0, 200));
              setQueryStats((prev) => ({
                count: prev.count + 1,
                timeMs: prev.timeMs,
              }));
              addActivity(
                `Streaming result on [${msg.data.stream_name}] key "${msg.data.key}"`,
                "query",
                "info",
              );
            }
          } else if (msg.type === "error") {
            const message = msg.message || "Real-time query failed";
            setQueryError(message);
            setActiveStreamQuery(null);
            addActivity(`Subscription error: ${message}`, "query", "error");
          }
        } catch (e) {
          console.error("WS parse error:", e);
        }
      };
    },
    [addActivity],
  );

  const fetchStreams = useCallback(async () => {
    try {
      const res = await fetch(getDbApiUrl("/api/streams"));
      if (!res.ok) {
        addActivity(
          `Failed to fetch stream list (${res.status})`,
          "stream",
          "error",
        );
        return;
      }
      const data: string[] = await res.json();
      setStreams(data);
      const visible = data.filter((s) => s !== "auth_keys");
      if (visible.length > 0) {
        setSelectedStream((prev) =>
          !prev || prev === "auth_keys" ? visible[0] : prev,
        );
      }
    } catch (e) {
      console.error("Failed to fetch streams", e);
      addActivity("Failed to fetch stream list.", "stream", "error");
    }
  }, [addActivity]);

  const loadStreamRecords = useCallback(async () => {
    if (!selectedStream) return;
    try {
      const res = await fetch(getDbApiUrl("/api/query"), {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          query: `from(${JSON.stringify(selectedStream)}) | limit(10000)`,
        }),
      });
      if (!res.ok) {
        addActivity(
          `Failed to load records for stream "${selectedStream}" (${res.status})`,
          "stream",
          "error",
        );
        return;
      }
      const recs: Record[] = await res.json();
      setBrowsedRecords(recs.map(normalizeRecord));
      setBrowsedCurrentPage(1);
    } catch (e) {
      console.error("Failed to load records for stream", e);
      addActivity(
        `Failed to load records for stream "${selectedStream}"`,
        "stream",
        "error",
      );
    }
  }, [addActivity, selectedStream]);

  useEffect(() => {
    if (isAuthenticated) {
      void Promise.resolve().then(() => {
        connectWS();
        fetchStreams();
      });
    } else if (wsRef.current) {
      wsRef.current.onclose = null;
      wsRef.current.close();
      wsRef.current = null;
    }
    return () => {
      if (wsRef.current) {
        wsRef.current.onclose = null;
        wsRef.current.close();
        wsRef.current = null;
      }
    };
  }, [connectWS, fetchStreams, isAuthenticated]);

  useEffect(() => {
    if (selectedStream) {
      void Promise.resolve().then(() => loadStreamRecords());
    }
  }, [loadStreamRecords, selectedStream]);

  useEffect(() => {
    if (!isAuthenticated) return;
    const sendHeartbeat = async () => {
      try {
        const response = await fetch(getDbApiUrl("/api/heartbeat"), {
          credentials: "include",
        });
        if (!response.ok) setIsAuthenticated(false);
      } catch {
        // keep local state; the socket/header shows connectivity
      }
    };
    const id = setInterval(sendHeartbeat, 300000);
    return () => clearInterval(id);
  }, [isAuthenticated]);

  const reconnect = () => {
    if (wsRef.current) {
      wsRef.current.onclose = null;
      wsRef.current.close();
      wsRef.current = null;
    }
    connectWS();
  };

  const handleLoginSuccess = async (session?: SessionInfo) => {
    setIsAuthenticated(true);
    setUserRole(
      session?.permissions === "root"
        ? "admin"
        : session?.permissions || null,
    );
    setUserId(session?.user_id || null);
    setLocation("/");
    try {
      const status = await fetchAuthStatus();
      if (status.authenticated) {
        setUserRole(status.role || null);
        setUserId(status.user_id || session?.user_id || null);
      }
    } catch {
      // login response already established the session
    }
  };

  const handleLogout = async () => {
    try {
      await submitSystemLogout();
    } catch (err) {
      addActivity(
        `Logout request failed: ${errorMessage(err, "Unknown error")}`,
        "server",
        "error",
      );
    } finally {
      setIsAuthenticated(false);
      setUserRole(null);
      setUserId(null);
      setLocation("/login");
    }
  };

  if (authChecking) {
    return (
      <div className="grid min-h-screen place-items-center bg-page text-muted">
        <div className="flex items-center gap-3 text-[13px]">
          <span className="h-4 w-4 animate-spin rounded-full border-2 border-accent border-t-transparent" />
          Loading...
        </div>
      </div>
    );
  }

  if (location === "/login") {
    return (
      <Login
        theme={theme}
        onTheme={setTheme}
        onLoginSuccess={handleLoginSuccess}
      />
    );
  }

  return (
    <>
      <Shell
        theme={theme}
        onTheme={setTheme}
        userRole={userRole}
        userId={userId}
        wsConnected={wsConnected}
        hasAttemptedConnect={hasAttemptedConnect}
        onReconnect={reconnect}
        onSignOut={handleLogout}
      >
        {capabilityError && (
          <div
            role="alert"
            className="flex items-start gap-3 rounded-lg border border-bad/30 bg-bad-soft px-4 py-3 text-[12.5px] text-bad"
          >
            <XCircle size={16} className="mt-0.5 shrink-0" />
            <span className="flex-1">{capabilityError}</span>
            <button
              type="button"
              aria-label="Dismiss error"
              onClick={() => setCapabilityError(null)}
              className="rounded p-0.5 hover:text-ink"
            >
              <X size={15} />
            </button>
          </div>
        )}

        <Switch>
          <Route path="/">
            <Dashboard
              metrics={metrics}
              activities={activities}
              setActivities={setActivities}
              readsData={readsChart}
              writesData={writesChart}
              activityFilter={activityFilter}
              setActivityFilter={setActivityFilter}
              resolvedTheme={resolvedTheme}
            />
          </Route>
          <Route path="/dashboard">
            <Dashboard
              metrics={metrics}
              activities={activities}
              setActivities={setActivities}
              readsData={readsChart}
              writesData={writesChart}
              activityFilter={activityFilter}
              setActivityFilter={setActivityFilter}
              resolvedTheme={resolvedTheme}
            />
          </Route>
          <Route path="/query">
            <QueryConsole
              query={query}
              setQuery={setQuery}
              queryResults={queryResults}
              setQueryResults={setQueryResults}
              isQueryRunning={isQueryRunning}
              setIsQueryRunning={setIsQueryRunning}
              queryStats={queryStats}
              setQueryStats={setQueryStats}
              activeStreamQuery={activeStreamQuery}
              setActiveStreamQuery={setActiveStreamQuery}
              queryCurrentPage={queryCurrentPage}
              setQueryCurrentPage={setQueryCurrentPage}
              queryPageSize={queryPageSize}
              setQueryPageSize={setQueryPageSize}
              queryError={queryError}
              setQueryError={setQueryError}
              resolvedTheme={resolvedTheme}
              wsConnected={wsConnected}
              wsRef={wsRef}
              addActivity={addActivity}
              streams={streams}
              userRole={userRole}
            />
          </Route>
          <Route path="/explorer">
            <StreamExplorer
              streams={streams}
              selectedStream={selectedStream}
              setSelectedStream={setSelectedStream}
              browsedRecords={browsedRecords}
              setBrowsedRecords={setBrowsedRecords}
              browsedCurrentPage={browsedCurrentPage}
              setBrowsedCurrentPage={setBrowsedCurrentPage}
              browsedPageSize={browsedPageSize}
              setBrowsedPageSize={setBrowsedPageSize}
              loadStreamRecords={loadStreamRecords}
              fetchStreams={fetchStreams}
              addActivity={addActivity}
              userRole={userRole}
            />
          </Route>
          <Route path="/security">
            {userRole === "admin" ? (
              <Security
                addActivity={addActivity}
                currentKeyId={userId}
              />
            ) : (
              <AccessDenied onBack={() => setLocation("/")} />
            )}
          </Route>
          <Route path="/backup">
            {userRole === "admin" ? (
              <Backup addActivity={addActivity} />
            ) : (
              <AccessDenied onBack={() => setLocation("/")} />
            )}
          </Route>
          <Route path="/system">
            {userRole === "admin" ? (
              <System />
            ) : (
              <AccessDenied onBack={() => setLocation("/")} />
            )}
          </Route>
          <Route path="/unauthorized">
            <AccessDenied onBack={() => setLocation("/")} />
          </Route>
          <Route>
            <div className="card mx-auto mt-10 max-w-md p-6 text-center">
              <h2 className="text-[18px] font-semibold">Page not found</h2>
              <p className="mt-1 text-[13px] text-muted">
                The requested path does not exist.
              </p>
              <button
                className="btn btn-primary mt-4"
                onClick={() => setLocation("/")}
              >
                Return to Overview
              </button>
            </div>
          </Route>
        </Switch>
      </Shell>
    </>
  );
}

function AccessDenied({ onBack }: { onBack: () => void }) {
  return (
    <div className="card mx-auto mt-10 max-w-md p-6 text-center">
      <Shield className="mx-auto mb-3 text-bad" size={28} />
      <h2 className="text-[18px] font-semibold">Access denied</h2>
      <p className="mt-1 text-[13px] text-muted">
        You don't have permission to access this page.
      </p>
      <button className="btn mt-4" onClick={onBack}>
        Return to Overview
      </button>
    </div>
  );
}
