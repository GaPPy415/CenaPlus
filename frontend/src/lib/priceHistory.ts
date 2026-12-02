import type { PriceHistoryPoint, PriceHistorySeries, ProductPriceHistory } from "@/lib/api";
import { MARKET_INFO } from "@/lib/categories";
import { getDiscountPercent } from "@/lib/sale";

const MS_PER_DAY = 86_400_000;

// ---------------------------------------------------------------------------
// Colors (the CSS brand tokens collide: vero/kam/kipper are all red, etc.)
// ---------------------------------------------------------------------------

export const CHART_MARKET_COLORS: Record<string, string> = {
  vero: "#e11d48",
  kam: "#9f1239",
  kipper: "#db2777",
  ramstore: "#ea580c",
  bigshop: "#7c3aed",
  reptil: "#0d9488",
  zito: "#16a34a",
  spar: "#059669",
  stokomak: "#d97706",
  zur: "#a16207",
  elida: "#2563eb",
  dim: "#64748b",
};

const FALLBACK_COLOR = "#64748b";
const DUPLICATE_DASHES = ["6 3", "2 3", "8 3 2 3"];

export function getChartSeriesStyle(
  market: string,
  duplicateIndex = 0
): { color: string; dashArray?: string } {
  const color = CHART_MARKET_COLORS[market] ?? FALLBACK_COLOR;
  if (duplicateIndex <= 0) return { color };
  return { color, dashArray: DUPLICATE_DASHES[(duplicateIndex - 1) % DUPLICATE_DASHES.length] };
}

// ---------------------------------------------------------------------------
// Dates — always UTC based so "YYYY-MM-DD" never shifts across timezones/DST
// ---------------------------------------------------------------------------

export function parseIsoDateToDayNumber(iso: string): number {
  const [y, m, d] = iso.slice(0, 10).split("-").map(Number);
  return Math.round(Date.UTC(y, m - 1, d) / MS_PER_DAY);
}

export function dayNumberToIsoDate(dayNum: number): string {
  const date = new Date(dayNum * MS_PER_DAY);
  const pad = (n: number) => String(n).padStart(2, "0");
  return `${date.getUTCFullYear()}-${pad(date.getUTCMonth() + 1)}-${pad(date.getUTCDate())}`;
}

export function formatMkDate(iso: string | null | undefined): string | null {
  if (!iso) return null;
  const [y, m, d] = iso.slice(0, 10).split("-");
  if (!y || !m || !d) return null;
  return `${d}.${m}.${y}`;
}

export function formatMkShortDate(iso: string, includeYear = false): string {
  const [y, m, d] = iso.slice(0, 10).split("-");
  return includeYear ? `${d}.${m}.${y.slice(2)}` : `${d}.${m}`;
}

// ---------------------------------------------------------------------------
// Date range
// ---------------------------------------------------------------------------

export interface ChartDateRange {
  plotStartDay: number;
  plotEndDay: number;
  spanDays: number;
  hasMultiDaySpan: boolean;
}

export function computeChartDateRange(history: ProductPriceHistory): ChartDateRange {
  const plotEndDay = parseIsoDateToDayNumber(history.window_end);
  const startIso = history.window_start ?? history.summary.first_date;
  const requestedStartDay = startIso ? parseIsoDateToDayNumber(startIso) : plotEndDay;

  let earliestPointDay: number | null = null;
  for (const series of history.series) {
    for (const point of series.points) {
      const day = parseIsoDateToDayNumber(point.date);
      if (earliestPointDay === null || day < earliestPointDay) earliestPointDay = day;
    }
  }

  // Short tracking history: start the axis at the first data point instead of
  // leaving most of the chart empty. A carry-forward anchor (earlier than the
  // window) keeps the requested start.
  const plotStartDay =
    earliestPointDay !== null && earliestPointDay > requestedStartDay
      ? Math.min(earliestPointDay, plotEndDay)
      : Math.min(requestedStartDay, plotEndDay);

  return {
    plotStartDay,
    plotEndDay,
    spanDays: plotEndDay - plotStartDay,
    hasMultiDaySpan: plotEndDay > plotStartDay,
  };
}

// ---------------------------------------------------------------------------
// Step-after geometry
// ---------------------------------------------------------------------------

export interface StepVertex {
  day: number;
  price: number;
}

export interface OosGap {
  startDay: number;
  endDay: number;
  lastPrice: number;
}

export interface ChangeMarker {
  day: number;
  date: string;
  price: number;
  regular_price: number | null;
}

export interface SeriesSegments {
  inStockSegments: StepVertex[][];
  oosGaps: OosGap[];
  changeMarkers: ChangeMarker[];
}

export function buildSeriesSegments(
  points: PriceHistoryPoint[],
  plotStartDay: number,
  plotEndDay: number
): SeriesSegments {
  const sorted = points
    .map((point) => ({ point, day: parseIsoDateToDayNumber(point.date) }))
    .sort((a, b) => a.day - b.day);

  // Active state at the left edge (carry-forward anchor) plus every later change.
  const states: { day: number; point: PriceHistoryPoint }[] = [];
  let anchor: { day: number; point: PriceHistoryPoint } | null = null;
  for (const entry of sorted) {
    if (entry.day <= plotStartDay) {
      anchor = entry;
    } else if (entry.day <= plotEndDay) {
      states.push(entry);
    }
  }
  if (anchor) states.unshift({ day: plotStartDay, point: anchor.point });

  const inStockSegments: StepVertex[][] = [];
  const oosGaps: OosGap[] = [];
  let current: StepVertex[] | null = null;

  states.forEach((state, index) => {
    const endDay = index + 1 < states.length ? states[index + 1].day : plotEndDay;
    if (state.point.in_stock) {
      if (!current) {
        current = [];
        inStockSegments.push(current);
      }
      current.push({ day: state.day, price: state.point.price });
      current.push({ day: endDay, price: state.point.price });
    } else {
      current = null;
      oosGaps.push({ startDay: state.day, endDay, lastPrice: state.point.price });
    }
  });

  const changeMarkers: ChangeMarker[] = sorted
    .filter(({ day, point }) => point.in_stock && day >= plotStartDay && day <= plotEndDay)
    .map(({ day, point }) => ({
      day,
      date: point.date,
      price: point.price,
      regular_price: point.regular_price,
    }));

  return { inStockSegments, oosGaps, changeMarkers };
}

// ---------------------------------------------------------------------------
// Day snapshot (what every shop charged on one specific day)
// ---------------------------------------------------------------------------

export function getActivePointOnDay(
  points: PriceHistoryPoint[],
  targetDay: number
): PriceHistoryPoint | null {
  let best: PriceHistoryPoint | null = null;
  let bestDay = -Infinity;
  for (const point of points) {
    const day = parseIsoDateToDayNumber(point.date);
    if (day <= targetDay && day >= bestDay) {
      best = point;
      bestDay = day;
    }
  }
  return best;
}

export interface DaySnapshotEntry {
  productId: string;
  market: string;
  marketName: string;
  offerName: string;
  color: string;
  dashArray?: string;
  price: number;
  regularPrice: number | null;
  discountPct: number | null;
  inStock: boolean;
  isCheapest: boolean;
  isDuplicateMarket: boolean;
}

export interface DaySnapshot {
  date: string;
  inStockEntries: DaySnapshotEntry[];
  outOfStockEntries: DaySnapshotEntry[];
}

export function marketDisplayName(market: string): string {
  return MARKET_INFO[market]?.name ?? market;
}

/** Stable per-series style index: the n-th offer of the same market gets a dash. */
export function getDuplicateIndexes(seriesList: PriceHistorySeries[]): Map<string, number> {
  const seen = new Map<string, number>();
  const result = new Map<string, number>();
  for (const series of seriesList) {
    const index = seen.get(series.market) ?? 0;
    result.set(series.product_id, index);
    seen.set(series.market, index + 1);
  }
  return result;
}

export function buildDaySnapshot(
  seriesList: PriceHistorySeries[],
  visibleProductIds: Set<string>,
  targetDay: number
): DaySnapshot {
  const duplicateIndexes = getDuplicateIndexes(seriesList);
  const marketCounts = new Map<string, number>();
  for (const series of seriesList) {
    marketCounts.set(series.market, (marketCounts.get(series.market) ?? 0) + 1);
  }

  const entries: DaySnapshotEntry[] = [];
  for (const series of seriesList) {
    if (!visibleProductIds.has(series.product_id)) continue;
    const point = getActivePointOnDay(series.points, targetDay);
    if (!point) continue;
    const style = getChartSeriesStyle(series.market, duplicateIndexes.get(series.product_id) ?? 0);
    entries.push({
      productId: series.product_id,
      market: series.market,
      marketName: marketDisplayName(series.market),
      offerName: series.name,
      color: style.color,
      dashArray: style.dashArray,
      price: point.price,
      regularPrice: point.regular_price,
      discountPct: point.in_stock ? getDiscountPercent(point.price, point.regular_price) : null,
      inStock: point.in_stock,
      isCheapest: false,
      isDuplicateMarket: (marketCounts.get(series.market) ?? 0) > 1,
    });
  }

  const byName = (a: DaySnapshotEntry, b: DaySnapshotEntry) =>
    a.marketName.localeCompare(b.marketName);
  const inStockEntries = entries
    .filter((entry) => entry.inStock)
    .sort((a, b) => a.price - b.price || byName(a, b));
  const outOfStockEntries = entries.filter((entry) => !entry.inStock).sort(byName);

  if (inStockEntries.length > 1) {
    const lowest = inStockEntries[0].price;
    for (const entry of inStockEntries) entry.isCheapest = entry.price === lowest;
  }

  return { date: dayNumberToIsoDate(targetDay), inStockEntries, outOfStockEntries };
}

// ---------------------------------------------------------------------------
// Axes
// ---------------------------------------------------------------------------

function niceStep(rawStep: number): number {
  if (rawStep <= 0) return 1;
  const exp = Math.floor(Math.log10(rawStep));
  const base = 10 ** exp;
  const fraction = rawStep / base;
  const nice = fraction <= 1 ? 1 : fraction <= 2 ? 2 : fraction <= 5 ? 5 : 10;
  return Math.max(1, nice * base);
}

export function computePriceAxisTicks(
  minPrice: number,
  maxPrice: number,
  targetTickCount = 5
): { min: number; max: number; ticks: number[]; truncated: boolean } {
  const safeMin = Math.max(0, Math.min(minPrice, maxPrice));
  const safeMax = Math.max(safeMin, maxPrice);
  const spread = safeMax - safeMin;

  // Enforce a minimum visible span (>= 30% of maxPrice, at least 20 denars)
  // plus ~15% breathing room on each side so small gaps are not exaggerated
  // and lines never sit glued to the floor or ceiling.
  const minSpan = Math.max(20, safeMax * 0.3);
  const targetSpan = Math.max(spread * 1.3, minSpan);
  const mid = (safeMin + safeMax) / 2;

  let lo = Math.max(0, mid - targetSpan / 2);
  const hi = mid + targetSpan / 2;

  // Anchor cleanly at 0 when the padded lower bound is already close to 0.
  if (hi > 0 && lo <= hi * 0.3) {
    lo = 0;
  }

  const step = niceStep((hi - lo) / Math.max(1, targetTickCount - 1));
  const min = lo === 0 ? 0 : Math.max(0, Math.floor(lo / step) * step);
  let max = Math.ceil(hi / step) * step;
  if (max <= min) max = min + step;

  const ticks: number[] = [];
  for (let value = min; value <= max + 1e-9; value += step) ticks.push(value);
  return { min, max, ticks, truncated: min > 0 };
}

export function computeDateAxisTicks(
  plotStartDay: number,
  plotEndDay: number,
  maxTicks = 5
): number[] {
  const span = plotEndDay - plotStartDay;
  if (span <= 0) return [plotStartDay];
  const count = Math.max(2, Math.min(maxTicks, span + 1));
  const ticks = new Set<number>();
  for (let i = 0; i < count; i++) {
    ticks.add(Math.round(plotStartDay + (span * i) / (count - 1)));
  }
  return [...ticks].sort((a, b) => a - b);
}
