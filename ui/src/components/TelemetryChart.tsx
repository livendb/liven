import { useEffect, useRef } from "react";
import uPlot from "uplot";
import "uplot/dist/uPlot.min.css";

interface TelemetryChartProps {
  readsData: number[];
  writesData: number[];
  resolvedTheme: "light" | "dark";
}

function maxValue(data: number[]): number {
  let max = 0;
  for (let i = 0; i < data.length; i++) {
    if (data[i] > max) max = data[i];
  }
  return max;
}

function formatYLabel(value: number): string {
  if (value >= 1000) {
    const k = value / 1000;
    return `${k % 1 === 0 ? k : k.toFixed(1)}K`;
  }
  return value.toString();
}

function scaleMax(dataMax: number): number {
  return Math.max(
    10,
    dataMax <= 10
      ? 10
      : dataMax <= 50
        ? Math.ceil(dataMax / 10) * 10
        : Math.ceil(dataMax / 50) * 50,
  );
}

function resolveThemeColors(resolvedTheme: "light" | "dark") {
  const isDark = resolvedTheme === "dark";
  return {
    reads: {
      stroke: isDark ? "#f08f74" : "#a13e2b",
      fill: isDark
        ? "rgba(240, 143, 116, 0.16)"
        : "rgba(161, 62, 43, 0.13)",
    },
    writes: {
      stroke: isDark ? "#4fd1a0" : "#0d7a58",
      fill: isDark
        ? "rgba(79, 209, 160, 0.14)"
        : "rgba(13, 122, 88, 0.11)",
    },
    grid: isDark ? "rgba(243, 232, 223, 0.07)" : "rgba(46, 33, 29, 0.07)",
    text: isDark ? "#a8928a" : "#8a7268",
  };
}

export default function TelemetryChart({
  readsData,
  writesData,
  resolvedTheme,
}: TelemetryChartProps) {
  const containerRef = useRef<HTMLDivElement>(null);
  const uplotDomRef = useRef<HTMLDivElement>(null);
  const uplotRef = useRef<uPlot | null>(null);
  const currentTimeRef = useRef<number>(0);

  const legendReadsRef = useRef<HTMLSpanElement>(null);
  const legendWritesRef = useRef<HTMLSpanElement>(null);
  const tooltipRef = useRef<HTMLDivElement>(null);
  const tooltipTimeRef = useRef<HTMLDivElement>(null);
  const tooltipReadsValueRef = useRef<HTMLSpanElement>(null);
  const tooltipWritesValueRef = useRef<HTMLSpanElement>(null);

  const currentReadsVal = readsData[readsData.length - 1] ?? 0;
  const currentWritesVal = writesData[writesData.length - 1] ?? 0;

  useEffect(() => {
    currentTimeRef.current = Date.now();
    const id = setInterval(() => {
      currentTimeRef.current = Date.now();
    }, 1000);
    return () => clearInterval(id);
  }, []);

  useEffect(() => {
    if (!uplotDomRef.current || !containerRef.current) return;

    if (uplotRef.current) {
      uplotRef.current.destroy();
      uplotRef.current = null;
    }

    const sampleCount = Math.max(readsData.length, writesData.length);
    const dataMax = Math.max(maxValue(readsData), maxValue(writesData));
    const initialMaxVal = scaleMax(dataMax);
    const xVals = Array.from(
      { length: Math.max(2, sampleCount) },
      (_, i) => i,
    );
    const yReadsVals = xVals.map((_, i) => readsData[i] ?? 0);
    const yWritesVals = xVals.map((_, i) => writesData[i] ?? 0);

    const colors = resolveThemeColors(resolvedTheme);
    const width = containerRef.current.clientWidth || 600;
    const height = containerRef.current.clientHeight || 224;

    const opts: uPlot.Options = {
      width,
      height,
      pxAlign: false,
      legend: { show: false },
      cursor: {
        show: true,
        x: true,
        y: false,
        points: {
          show: true,
          size: () => 6,
          fill: (_, seriesIdx) =>
            seriesIdx === 1 ? colors.reads.stroke : colors.writes.stroke,
          stroke: () => "#ffffff",
          width: () => 2,
        },
      },
      padding: [15, 12, 0, 12],
      scales: {
        x: { time: false, range: [0, Math.max(1, sampleCount - 1)] },
        y: { range: [0, initialMaxVal] },
      },
      axes: [
        {
          show: true,
          grid: {
            show: true,
            stroke: colors.grid,
            width: 1,
            dash: [2, 4],
          },
          ticks: { show: false },
          font: "10px ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace",
          stroke: colors.text,
          size: 30,
          gap: 10,
          values: (self, splits) => {
            return splits.map((idx) => {
              const dataIdx = Math.min(
                self.data[0].length - 1,
                Math.max(0, Math.round(idx)),
              );
              const secondsAgo = self.data[0].length - 1 - dataIdx;
              const timestamp = new Date(
                currentTimeRef.current - secondsAgo * 1000,
              );
              return timestamp.toLocaleTimeString(undefined, {
                hour: "2-digit",
                minute: "2-digit",
                second: "2-digit",
                hour12: false,
              });
            });
          },
        },
        {
          show: true,
          grid: {
            show: true,
            stroke: colors.grid,
            width: 1,
            dash: [3, 3],
          },
          ticks: { show: false },
          font: "10px ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace",
          stroke: colors.text,
          size: 40,
          gap: 10,
          values: (_, splits) => splits.map((val) => formatYLabel(val)),
        },
      ],
      series: [
        {},
        {
          stroke: colors.reads.stroke,
          width: 2.2,
          paths: uPlot.paths?.spline?.(),
          fill: colors.reads.fill,
          points: { show: false },
        },
        {
          stroke: colors.writes.stroke,
          width: 2.2,
          paths: uPlot.paths?.spline?.(),
          fill: colors.writes.fill,
          points: { show: false },
        },
      ],
      hooks: {
        setCursor: [
          (self) => {
            const idx = self.cursor.idx;
            if (idx === undefined || idx === null || idx < 0) {
              if (tooltipRef.current) tooltipRef.current.style.display = "none";
              return;
            }

            const xVal = self.data[0][idx];
            const readsVal = self.data[1][idx] as number;
            const writesVal = self.data[2][idx] as number;

            const xCss = self.valToPos(xVal, "x");
            const yCss = self.cursor.top ?? self.height / 2;
            const leftPct = (xCss / self.width) * 100;
            const topPct = (yCss / self.height) * 100;

            if (legendReadsRef.current) {
              legendReadsRef.current.textContent = readsVal.toLocaleString();
            }
            if (legendWritesRef.current) {
              legendWritesRef.current.textContent = writesVal.toLocaleString();
            }

            if (tooltipRef.current) {
              tooltipRef.current.style.display = "flex";
              tooltipRef.current.style.left = `${leftPct}%`;
              tooltipRef.current.style.top = `${topPct}%`;
              const alignLeft = idx < self.data[0].length / 3;
              const alignRight = idx > (self.data[0].length * 2) / 3;
              tooltipRef.current.style.transform = alignLeft
                ? "translate(12px, calc(-100% - 10px))"
                : alignRight
                  ? "translate(calc(-100% - 12px), calc(-100% - 10px))"
                  : "translate(-50%, calc(-100% - 10px))";
            }

            if (tooltipTimeRef.current) {
              const secondsAgo = self.data[0].length - 1 - idx;
              tooltipTimeRef.current.textContent =
                secondsAgo <= 0 ? "Just now" : `${secondsAgo}s ago`;
            }
            if (tooltipReadsValueRef.current) {
              tooltipReadsValueRef.current.textContent = `${readsVal.toLocaleString()} rec/s`;
            }
            if (tooltipWritesValueRef.current) {
              tooltipWritesValueRef.current.textContent = `${writesVal.toLocaleString()} rec/s`;
            }
          },
        ],
      },
    };

    const instance = new uPlot(
      opts,
      [xVals, yReadsVals, yWritesVals],
      uplotDomRef.current,
    );
    uplotRef.current = instance;

    return () => {
      instance.destroy();
      if (uplotRef.current === instance) uplotRef.current = null;
    };
    // Recreate only on theme change; data updates are pushed through setData.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [resolvedTheme]);

  useEffect(() => {
    const uplot = uplotRef.current;
    if (!uplot) return;

    const sampleCount = Math.max(readsData.length, writesData.length);
    const dataMax = Math.max(maxValue(readsData), maxValue(writesData));
    const xVals = Array.from(
      { length: Math.max(2, sampleCount) },
      (_, i) => i,
    );
    const yReadsVals = xVals.map((_, i) => readsData[i] ?? 0);
    const yWritesVals = xVals.map((_, i) => writesData[i] ?? 0);

    uplot.batch(() => {
      uplot.setData([xVals, yReadsVals, yWritesVals], false);
      uplot.setScale("x", { min: 0, max: Math.max(1, sampleCount - 1) });
      uplot.setScale("y", { min: 0, max: scaleMax(dataMax) });
    });
  }, [readsData, writesData]);

  useEffect(() => {
    if (!containerRef.current || !uplotRef.current) return;
    const observer = new ResizeObserver((entries) => {
      const rect = entries[0]?.contentRect;
      if (rect && rect.width > 0 && rect.height > 0) {
        uplotRef.current?.setSize({ width: rect.width, height: rect.height });
      }
    });
    observer.observe(containerRef.current);
    return () => observer.disconnect();
  }, []);

  return (
    <div className="flex flex-col gap-3 px-4 pb-4 pt-3.5">
      <div className="flex flex-wrap items-center justify-end gap-2 font-mono text-[11px]">
        <div className="flex items-center gap-2 rounded-full bg-accent-soft px-2.5 py-1 text-accent-text">
          <span className="h-1.5 w-1.5 rounded-full bg-accent-text" />
          <span className="text-[10px] uppercase tracking-[0.08em]">
            Reads/sec
          </span>
          <span ref={legendReadsRef} className="font-semibold">
            {currentReadsVal.toLocaleString()}
          </span>
        </div>
        <div className="flex items-center gap-2 rounded-full bg-ok-soft px-2.5 py-1 text-ok">
          <span className="h-1.5 w-1.5 rounded-full bg-ok" />
          <span className="text-[10px] uppercase tracking-[0.08em]">
            Writes/sec
          </span>
          <span ref={legendWritesRef} className="font-semibold">
            {currentWritesVal.toLocaleString()}
          </span>
        </div>
      </div>

      <div
        ref={containerRef}
        className="uplot-custom-container relative h-56 w-full cursor-crosshair select-none"
        onMouseLeave={() => {
          uplotRef.current?.setCursor({ left: -10, top: -10 });
          if (tooltipRef.current) tooltipRef.current.style.display = "none";
          if (legendReadsRef.current) {
            legendReadsRef.current.textContent =
              currentReadsVal.toLocaleString();
          }
          if (legendWritesRef.current) {
            legendWritesRef.current.textContent =
              currentWritesVal.toLocaleString();
          }
        }}
      >
        <style>{`
          .uplot-custom-container .uplot {
            position: absolute !important;
            left: 0 !important;
            top: 0 !important;
          }
        `}</style>
        <div ref={uplotDomRef} className="absolute inset-0 h-full w-full" />

        <div
          ref={tooltipRef}
          style={{ display: "none" }}
          className="pointer-events-none absolute z-10 flex min-w-[120px] flex-col gap-1 rounded-lg border border-white/10 bg-[#241b17] p-2.5 font-mono text-[10px] text-[#fffaf4] shadow-xl"
        >
          <div ref={tooltipTimeRef} className="font-medium text-[#c7b4aa]" />
          <div className="mt-0.5 flex items-center justify-between gap-4">
            <span className="flex items-center gap-1.5 font-semibold">
              <span className="h-1.5 w-1.5 rounded-full bg-[#f08f74]" />
              Reads:
            </span>
            <span ref={tooltipReadsValueRef} className="font-bold text-[#f08f74]" />
          </div>
          <div className="flex items-center justify-between gap-4">
            <span className="flex items-center gap-1.5 font-semibold">
              <span className="h-1.5 w-1.5 rounded-full bg-[#4fd1a0]" />
              Writes:
            </span>
            <span ref={tooltipWritesValueRef} className="font-bold text-[#4fd1a0]" />
          </div>
        </div>
      </div>
    </div>
  );
}
