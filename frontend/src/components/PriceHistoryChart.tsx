import {
  useEffect,
  useMemo,
  useRef,
  useState,
  type KeyboardEvent,
  type PointerEvent,
} from "react";
import type { ProductPriceHistory } from "@/lib/api";
import {
  buildDaySnapshot,
  buildSeriesSegments,
  computeChartDateRange,
  computeDateAxisTicks,
  computePriceAxisTicks,
  dayNumberToIsoDate,
  formatMkDate,
  formatMkShortDate,
  getActivePointOnDay,
  getChartSeriesStyle,
  getDuplicateIndexes,
  marketDisplayName,
  type DaySnapshot,
} from "@/lib/priceHistory";
import { cn } from "@/lib/utils";

const MARGIN = { top: 16, right: 16, bottom: 34, left: 58 };

const DayBreakdown = ({
  snapshot,
  compact = false,
}: {
  snapshot: DaySnapshot;
  compact?: boolean;
}) => (
  <div className={compact ? "space-y-1.5" : "min-w-[210px] space-y-1.5"}>
    <p className="text-xs font-semibold tabular-nums text-foreground">
      {formatMkDate(snapshot.date)}
    </p>
    {snapshot.inStockEntries.length === 0 &&
      snapshot.outOfStockEntries.length === 0 && (
        <p className="text-xs text-muted-foreground">
          Нема податоци за овој ден.
        </p>
      )}
    <ul className="space-y-1">
      {snapshot.inStockEntries.map((e) => (
        <li
          key={e.productId}
          className="flex items-center justify-between gap-3 text-xs"
        >
          <span className="flex min-w-0 items-center gap-1.5">
            <span
              aria-hidden="true"
              className="h-2.5 w-2.5 shrink-0 rounded-full"
              style={{ backgroundColor: e.color }}
            />
            <span
              className="truncate font-medium text-foreground"
              title={e.offerName}
            >
              {e.marketName}
            </span>
          </span>
          <span className="flex shrink-0 items-baseline gap-1.5 tabular-nums">
            {e.discountPct !== null && (
              <>
                <span className="rounded-full bg-sale-soft px-1.5 text-[10px] font-semibold text-sale-soft-foreground">
                  -{e.discountPct}%
                </span>
                <del className="text-[11px] text-muted-foreground">
                  {e.regularPrice}
                </del>
              </>
            )}
            <span
              className={cn(
                "font-bold",
                e.isCheapest ? "text-best-soft-foreground" : "text-foreground",
              )}
            >
              {e.price} ден.
            </span>
          </span>
        </li>
      ))}
    </ul>
    {snapshot.outOfStockEntries.length > 0 && (
      <ul className="space-y-1 border-t border-border pt-1.5">
        {snapshot.outOfStockEntries.map((e) => (
          <li
            key={e.productId}
            className="flex items-center justify-between gap-3 text-xs text-muted-foreground"
          >
            <span className="flex min-w-0 items-center gap-1.5">
              <span
                aria-hidden="true"
                className="h-2.5 w-2.5 shrink-0 rounded-full opacity-40"
                style={{ backgroundColor: e.color }}
              />
              <span className="truncate">{e.marketName}</span>
            </span>
            <span>Нема залиха</span>
          </li>
        ))}
      </ul>
    )}
  </div>
);

const PriceHistoryChart = ({
  history,
  className,
}: {
  history: ProductPriceHistory;
  className?: string;
}) => {
  const wrapperRef = useRef<HTMLDivElement | null>(null);
  const [width, setWidth] = useState(640);
  const [hiddenIds, setHiddenIds] = useState<Set<string>>(new Set());
  const [hoveredSeriesId, setHoveredSeriesId] = useState<string | null>(null);
  const [activeDay, setActiveDay] = useState<number | null>(null);

  useEffect(() => {
    const el = wrapperRef.current;
    if (!el) return;
    setWidth(
      Math.max(280, Math.round(el.getBoundingClientRect().width) || 640),
    );
    if (typeof ResizeObserver === "undefined") return;
    const obs = new ResizeObserver((entries) => {
      const w = entries[0]?.contentRect.width;
      if (w) setWidth(Math.max(280, Math.round(w)));
    });
    obs.observe(el);
    return () => obs.disconnect();
  }, []);

  const height = width < 480 ? 220 : 260;
  const plotW = Math.max(1, width - MARGIN.left - MARGIN.right);
  const plotH = height - MARGIN.top - MARGIN.bottom;

  const { plotStartDay, plotEndDay, spanDays } = useMemo(
    () => computeChartDateRange(history),
    [history],
  );
  const duplicateIndexes = useMemo(
    () => getDuplicateIndexes(history.series),
    [history.series],
  );
  const visibleIds = useMemo(
    () =>
      new Set(
        history.series
          .filter((s) => !hiddenIds.has(s.product_id))
          .map((s) => s.product_id),
      ),
    [history.series, hiddenIds],
  );

  const drawn = useMemo(
    () =>
      history.series
        .filter((s) => visibleIds.has(s.product_id))
        .map((series) => ({
          series,
          style: getChartSeriesStyle(
            series.market,
            duplicateIndexes.get(series.product_id) ?? 0,
          ),
          segments: buildSeriesSegments(
            series.points,
            plotStartDay,
            plotEndDay,
          ),
        })),
    [history.series, visibleIds, duplicateIndexes, plotStartDay, plotEndDay],
  );

  const priceAxis = useMemo(() => {
    const prices: number[] = [];
    for (const { segments } of drawn)
      for (const seg of segments.inStockSegments)
        for (const v of seg) prices.push(v.price);
    return prices.length
      ? computePriceAxisTicks(Math.min(...prices), Math.max(...prices))
      : computePriceAxisTicks(0, 100);
  }, [drawn]);

  const dateTicks = useMemo(
    () => computeDateAxisTicks(plotStartDay, plotEndDay, width < 480 ? 3 : 5),
    [plotStartDay, plotEndDay, width],
  );
  const x = (day: number) =>
    MARGIN.left +
    (spanDays > 0 ? ((day - plotStartDay) / spanDays) * plotW : 0);
  const y = (price: number) =>
    MARGIN.top +
    (priceAxis.max > priceAxis.min
      ? (1 - (price - priceAxis.min) / (priceAxis.max - priceAxis.min)) * plotH
      : plotH / 2);
  const snapshot = useMemo(
    () => buildDaySnapshot(history.series, visibleIds, activeDay ?? plotEndDay),
    [history.series, visibleIds, activeDay, plotEndDay],
  );

  const handlePointer = (e: PointerEvent<SVGRectElement>) => {
    const rect = e.currentTarget.getBoundingClientRect();
    setActiveDay(
      Math.round(
        plotStartDay +
          Math.min(
            1,
            Math.max(0, (e.clientX - rect.left) / Math.max(1, rect.width)),
          ) *
            spanDays,
      ),
    );
  };

  const handleKeyDown = (e: KeyboardEvent<HTMLDivElement>) => {
    if (e.key !== "ArrowLeft" && e.key !== "ArrowRight") return;
    e.preventDefault();
    setActiveDay((prev) =>
      Math.min(
        plotEndDay,
        Math.max(
          plotStartDay,
          (prev ?? plotEndDay) + (e.key === "ArrowLeft" ? -1 : 1),
        ),
      ),
    );
  };

  const toggleSeries = (id: string) =>
    setHiddenIds((prev) => {
      const next = new Set(prev);
      if (next.has(id)) next.delete(id);
      else if (history.series.length - prev.size > 1) next.add(id);
      return next;
    });

  const tooltipRatio =
    spanDays > 0 && activeDay !== null
      ? (activeDay - plotStartDay) / spanDays
      : 0;

  return (
    <div className={className}>
      <div
        ref={wrapperRef}
        tabIndex={0}
        role="group"
        aria-label="Графикон за историја на цени"
        onKeyDown={handleKeyDown}
        className="relative rounded-lg focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
      >
        <svg
          width={width}
          height={height}
          role="img"
          aria-hidden="true"
          className="block max-w-full"
        >
          {priceAxis.ticks.map((tick, idx) => (
            <g key={tick}>
              <line
                x1={MARGIN.left}
                x2={width - MARGIN.right}
                y1={y(tick)}
                y2={y(tick)}
                stroke="hsl(var(--border))"
                strokeWidth={1}
                strokeDasharray={
                  priceAxis.truncated && idx === 0 ? "3 3" : undefined
                }
              />
              <text
                x={MARGIN.left - 8}
                y={y(tick)}
                textAnchor="end"
                dominantBaseline="middle"
                fontSize={11}
                fill="hsl(var(--muted-foreground))"
                style={{ fontVariantNumeric: "tabular-nums" }}
              >
                {tick} ден.
              </text>
            </g>
          ))}
          {priceAxis.truncated && (
            <g
              aria-hidden="true"
              stroke="hsl(var(--muted-foreground))"
              strokeWidth={1.25}
              strokeLinecap="round"
              opacity={0.7}
            >
              <line
                x1={MARGIN.left - 4}
                x2={MARGIN.left + 4}
                y1={MARGIN.top + plotH + 9}
                y2={MARGIN.top + plotH + 4}
              />
              <line
                x1={MARGIN.left - 4}
                x2={MARGIN.left + 4}
                y1={MARGIN.top + plotH + 13}
                y2={MARGIN.top + plotH + 8}
              />
            </g>
          )}
          {dateTicks.map((day) => (
            <text
              key={day}
              x={x(day)}
              y={height - 8}
              textAnchor="middle"
              fontSize={11}
              fill="hsl(var(--muted-foreground))"
            >
              {formatMkShortDate(dayNumberToIsoDate(day), spanDays > 180)}
            </text>
          ))}
          {drawn.map(({ series, style, segments }) => (
            <g
              key={series.product_id}
              opacity={
                hoveredSeriesId !== null &&
                hoveredSeriesId !== series.product_id
                  ? 0.2
                  : 1
              }
            >
              {segments.oosGaps.map((g, i) => (
                <line
                  key={`oos-${i}`}
                  x1={x(g.startDay)}
                  x2={x(g.endDay)}
                  y1={y(g.lastPrice)}
                  y2={y(g.lastPrice)}
                  stroke={style.color}
                  strokeWidth={2}
                  strokeDasharray="3 4"
                  opacity={0.25}
                />
              ))}
              {segments.inStockSegments.map((seg, i) => (
                <path
                  key={`seg-${i}`}
                  d={seg
                    .map(
                      (v, idx) =>
                        `${idx === 0 ? "M" : "L"}${x(v.day)},${y(v.price)}`,
                    )
                    .join(" ")}
                  fill="none"
                  stroke={style.color}
                  strokeWidth={hoveredSeriesId === series.product_id ? 3 : 2}
                  strokeDasharray={style.dashArray}
                  strokeLinejoin="round"
                />
              ))}
              {segments.changeMarkers.map((m) => (
                <circle
                  key={`m-${m.day}`}
                  cx={x(m.day)}
                  cy={y(m.price)}
                  r={3}
                  fill={style.color}
                  stroke="hsl(var(--card))"
                  strokeWidth={1.5}
                />
              ))}
            </g>
          ))}
          {activeDay !== null && (
            <g pointerEvents="none">
              <line
                x1={x(activeDay)}
                x2={x(activeDay)}
                y1={MARGIN.top}
                y2={MARGIN.top + plotH}
                stroke="hsl(var(--muted-foreground))"
                strokeDasharray="4 3"
                strokeWidth={1}
              />
              {drawn.map(({ series, style }) => {
                const pt = getActivePointOnDay(series.points, activeDay);
                return pt?.in_stock ? (
                  <circle
                    key={`a-${series.product_id}`}
                    cx={x(activeDay)}
                    cy={y(pt.price)}
                    r={5}
                    fill={style.color}
                    stroke="hsl(var(--card))"
                    strokeWidth={2}
                  />
                ) : null;
              })}
            </g>
          )}
          <rect
            x={MARGIN.left}
            y={MARGIN.top}
            width={plotW}
            height={plotH}
            fill="transparent"
            style={{ touchAction: "pan-y", cursor: "crosshair" }}
            onPointerMove={handlePointer}
            onPointerDown={handlePointer}
            onPointerLeave={(e) => {
              if (e.pointerType === "mouse") setActiveDay(null);
            }}
          />
        </svg>

        {activeDay !== null && (
          <div
            className="pointer-events-none absolute top-2 z-10 hidden rounded-xl border border-border bg-popover p-3 text-popover-foreground shadow-lg sm:block"
            style={{
              left: x(activeDay),
              transform:
                tooltipRatio > 0.58
                  ? "translateX(calc(-100% - 12px))"
                  : "translateX(12px)",
            }}
          >
            <DayBreakdown snapshot={snapshot} />
          </div>
        )}
      </div>

      <div className="mt-3 rounded-xl border border-border bg-background/70 p-3 sm:hidden">
        <DayBreakdown snapshot={snapshot} compact />
      </div>

      <div className="mt-3 flex flex-wrap items-center gap-2">
        {history.series.map((s) => {
          const hidden = hiddenIds.has(s.product_id);
          const style = getChartSeriesStyle(
            s.market,
            duplicateIndexes.get(s.product_id) ?? 0,
          );
          const dup =
            (duplicateIndexes.get(s.product_id) ?? 0) > 0 ||
            history.series.filter((x) => x.market === s.market).length > 1;
          return (
            <button
              key={s.product_id}
              type="button"
              aria-pressed={!hidden}
              onClick={() => toggleSeries(s.product_id)}
              onMouseEnter={() => setHoveredSeriesId(s.product_id)}
              onMouseLeave={() => setHoveredSeriesId(null)}
              onFocus={() => setHoveredSeriesId(s.product_id)}
              onBlur={() => setHoveredSeriesId(null)}
              className={cn(
                "inline-flex min-h-[32px] max-w-full cursor-pointer items-center gap-1.5 rounded-full border px-3 py-1 text-xs font-medium transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring",
                hidden
                  ? "border-border bg-muted/40 text-muted-foreground line-through"
                  : "border-border bg-card text-foreground hover:bg-accent",
              )}
            >
              <span
                aria-hidden="true"
                className="h-2.5 w-2.5 shrink-0 rounded-full"
                style={{
                  backgroundColor: style.color,
                  opacity: hidden ? 0.4 : 1,
                }}
              />
              <span className="truncate">
                {marketDisplayName(s.market)}
                {dup && (
                  <span className="ml-1 text-muted-foreground">
                    · {s.name.slice(0, 18)}
                  </span>
                )}
              </span>
              <span className="shrink-0 tabular-nums text-muted-foreground">
                {s.in_stock === false || s.current_price === null
                  ? "Нема залиха"
                  : `${s.current_price} ден.`}
              </span>
            </button>
          );
        })}
        {hiddenIds.size > 0 && (
          <button
            type="button"
            onClick={() => setHiddenIds(new Set())}
            className="cursor-pointer text-xs font-medium text-primary hover:underline"
          >
            Прикажи ги сите
          </button>
        )}
      </div>
    </div>
  );
};

export default PriceHistoryChart;
