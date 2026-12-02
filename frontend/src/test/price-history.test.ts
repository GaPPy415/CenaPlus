import { describe, expect, it } from "vitest";
import type { PriceHistoryPoint, PriceHistorySeries, ProductPriceHistory } from "@/lib/api";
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
  parseIsoDateToDayNumber,
} from "@/lib/priceHistory";

const d = (iso: string) => parseIsoDateToDayNumber(iso);
const pt = (
  date: string,
  price: number,
  extra: Partial<PriceHistoryPoint> = {}
): PriceHistoryPoint => ({ date, price, regular_price: null, in_stock: true, ...extra });
const series = (
  id: string,
  market: string,
  points: PriceHistoryPoint[]
): PriceHistorySeries => ({
  product_id: id,
  market,
  name: `${market} product`,
  current_price: null,
  current_regular_price: null,
  in_stock: true,
  min_price: null,
  max_price: null,
  points,
});
const history = (
  over: Partial<ProductPriceHistory> & { series: PriceHistorySeries[] }
): ProductPriceHistory => ({
  group_id: "g",
  days: 90,
  window_start: "2026-09-03",
  window_end: "2026-12-02",
  summary: {
    min_price: null,
    min_price_market: null,
    min_price_date: null,
    max_price: null,
    max_price_market: null,
    max_price_date: null,
    first_date: null,
    last_date: null,
    changes_count: 0,
  },
  ...over,
});

describe("date helpers", () => {
  it("round-trips ISO dates incl. leap days and DST transitions", () => {
    for (const iso of ["2024-02-29", "2026-03-29", "2026-10-25", "2026-12-31"]) {
      expect(dayNumberToIsoDate(d(iso))).toBe(iso);
    }
    expect(d("2026-03-30") - d("2026-03-29")).toBe(1);
  });

  it("formats Macedonian dates", () => {
    expect(formatMkDate("2026-11-02")).toBe("02.11.2026");
    expect(formatMkDate(null)).toBeNull();
    expect(formatMkShortDate("2026-11-02")).toBe("02.11");
    expect(formatMkShortDate("2026-11-02", true)).toBe("02.11.26");
  });
});

describe("computeChartDateRange", () => {
  it("starts at the first data point when history is shorter than the window", () => {
    const range = computeChartDateRange(
      history({ series: [series("a", "vero", [pt("2026-11-28", 100)])] })
    );
    expect(range.plotStartDay).toBe(d("2026-11-28"));
    expect(range.plotEndDay).toBe(d("2026-12-02"));
    expect(range.hasMultiDaySpan).toBe(true);
  });

  it("keeps the window start when a carry-forward anchor precedes it", () => {
    const range = computeChartDateRange(
      history({ series: [series("a", "vero", [pt("2026-08-01", 100)])] })
    );
    expect(range.plotStartDay).toBe(d("2026-09-03"));
  });

  it("reports a single-day cold start", () => {
    const range = computeChartDateRange(
      history({ series: [series("a", "vero", [pt("2026-12-02", 100)])] })
    );
    expect(range.hasMultiDaySpan).toBe(false);
  });
});

describe("buildSeriesSegments", () => {
  it("extends the last price horizontally to the end and steps on change", () => {
    const { inStockSegments, changeMarkers } = buildSeriesSegments(
      [pt("2026-11-01", 100), pt("2026-11-08", 90)],
      d("2026-11-01"),
      d("2026-11-10")
    );
    expect(inStockSegments).toHaveLength(1);
    expect(inStockSegments[0]).toEqual([
      { day: d("2026-11-01"), price: 100 },
      { day: d("2026-11-08"), price: 100 },
      { day: d("2026-11-08"), price: 90 },
      { day: d("2026-11-10"), price: 90 },
    ]);
    expect(changeMarkers).toHaveLength(2);
  });

  it("uses the carry-forward anchor as the starting price and omits its marker", () => {
    const { inStockSegments, changeMarkers } = buildSeriesSegments(
      [pt("2026-08-01", 120), pt("2026-11-05", 110)],
      d("2026-11-01"),
      d("2026-11-10")
    );
    expect(inStockSegments[0][0]).toEqual({ day: d("2026-11-01"), price: 120 });
    expect(changeMarkers.map((m) => m.price)).toEqual([110]);
  });

  it("breaks the line while out of stock and resumes on restock", () => {
    const { inStockSegments, oosGaps } = buildSeriesSegments(
      [pt("2026-11-01", 100), pt("2026-11-04", 100, { in_stock: false }), pt("2026-11-07", 95)],
      d("2026-11-01"),
      d("2026-11-10")
    );
    expect(inStockSegments).toHaveLength(2);
    expect(oosGaps).toEqual([
      { startDay: d("2026-11-04"), endDay: d("2026-11-07"), lastPrice: 100 },
    ]);
    expect(inStockSegments[1][0]).toEqual({ day: d("2026-11-07"), price: 95 });
  });
});

describe("day snapshot", () => {
  const vero = series("v", "vero", [pt("2026-11-01", 100), pt("2026-11-10", 80, { regular_price: 100 })]);
  const kam = series("k", "kam", [pt("2026-11-01", 90), pt("2026-11-05", 90, { in_stock: false })]);
  const late = series("l", "spar", [pt("2026-11-20", 70)]);
  const all = new Set(["v", "k", "l"]);

  it("finds the latest point on or before a day", () => {
    expect(getActivePointOnDay(vero.points, d("2026-11-05"))?.price).toBe(100);
    expect(getActivePointOnDay(vero.points, d("2026-11-10"))?.price).toBe(80);
    expect(getActivePointOnDay(vero.points, d("2026-10-31"))).toBeNull();
  });

  it("sorts cheapest first, marks cheapest, separates out-of-stock shops", () => {
    const snap = buildDaySnapshot([vero, kam, late], all, d("2026-11-03"));
    expect(snap.inStockEntries.map((e) => e.market)).toEqual(["kam", "vero"]);
    expect(snap.inStockEntries[0].isCheapest).toBe(true);
    expect(snap.inStockEntries[1].isCheapest).toBe(false);

    const later = buildDaySnapshot([vero, kam, late], all, d("2026-11-12"));
    expect(later.inStockEntries.map((e) => e.market)).toEqual(["vero"]);
    expect(later.inStockEntries[0].discountPct).toBe(20);
    expect(later.outOfStockEntries.map((e) => e.market)).toEqual(["kam"]);
  });

  it("omits shops that did not exist yet and hidden shops", () => {
    const snap = buildDaySnapshot([vero, kam, late], new Set(["v", "l"]), d("2026-11-03"));
    expect(snap.inStockEntries.map((e) => e.market)).toEqual(["vero"]);
  });
});

describe("axes and colors", () => {
  it("produces non-negative ticks for flat prices", () => {
    const axis = computePriceAxisTicks(100, 100);
    expect(axis.min).toBeGreaterThanOrEqual(0);
    expect(axis.max).toBeGreaterThan(100);
    expect(axis.min).toBeLessThan(100);
    expect(axis.truncated).toBe(true);
    const small = computePriceAxisTicks(2, 2);
    expect(small.min).toBe(0);
    expect(small.truncated).toBe(false);
  });

  it("enforces a minimum relative Y-span so small gaps do not look exaggerated", () => {
    const axis = computePriceAxisTicks(465, 475);
    expect(axis.min).toBeLessThan(450);
    expect(axis.max).toBeGreaterThan(500);
    expect(axis.max - axis.min).toBeGreaterThanOrEqual(475 * 0.3);
    expect(axis.truncated).toBe(true);
    expect(axis.ticks.length).toBeGreaterThan(1);
  });

  it("anchors at 0 when the padded lower bound is close to 0", () => {
    const wideDiscount = computePriceAxisTicks(40, 150);
    expect(wideDiscount.min).toBe(0);
    expect(wideDiscount.truncated).toBe(false);
    expect(wideDiscount.max).toBeGreaterThanOrEqual(150);

    const cheapItem = computePriceAxisTicks(10, 25);
    expect(cheapItem.min).toBe(0);
    expect(cheapItem.truncated).toBe(false);
  });

  it("spreads date ticks across the range", () => {
    const ticks = computeDateAxisTicks(d("2026-11-01"), d("2026-11-09"), 5);
    expect(ticks[0]).toBe(d("2026-11-01"));
    expect(ticks[ticks.length - 1]).toBe(d("2026-11-09"));
    expect(computeDateAxisTicks(5, 5)).toEqual([5]);
  });

  it("gives colliding brand colors distinct chart colors", () => {
    const colors = (markets: string[]) =>
      new Set(markets.map((m) => getChartSeriesStyle(m).color)).size;
    expect(colors(["vero", "kam", "kipper"])).toBe(3);
    expect(colors(["ramstore", "bigshop"])).toBe(2);
    expect(colors(["stokomak", "zur"])).toBe(2);
    expect(getChartSeriesStyle("vero", 1).dashArray).toBeTruthy();
  });
});
