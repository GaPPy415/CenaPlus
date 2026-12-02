import { lazy, Suspense, useEffect, useRef, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { LineChart, RefreshCw } from "lucide-react";

import { fetchProductHistory } from "@/lib/api";
import {
  computeChartDateRange,
  formatMkDate,
  marketDisplayName,
} from "@/lib/priceHistory";
import { cn } from "@/lib/utils";

const PriceHistoryChart = lazy(() => import("@/components/PriceHistoryChart"));

const TIMEFRAMES: { days: number; label: string }[] = [
  { days: 30, label: "30 дена" },
  { days: 90, label: "90 дена" },
  { days: 180, label: "6 месеци" },
  { days: 365, label: "1 година" },
  { days: 0, label: "Сите" },
];

const ChartSkeleton = () => (
  <div className="h-[260px] animate-pulse rounded-xl bg-muted" aria-hidden="true" />
);

interface StatProps {
  label: string;
  value: string;
  hint?: string | null;
  tone?: "best" | "neutral";
}

const Stat = ({ label, value, hint, tone = "neutral" }: StatProps) => (
  <div
    className={cn(
      "rounded-xl border p-3",
      tone === "best"
        ? "border-best-border bg-best-soft/60"
        : "border-border bg-background/70"
    )}
  >
    <p className="text-[11px] font-semibold uppercase tracking-wide text-muted-foreground">{label}</p>
    <p
      className={cn(
        "mt-1 text-lg font-bold tabular-nums",
        tone === "best" ? "text-best-soft-foreground" : "text-foreground"
      )}
    >
      {value}
    </p>
    {hint && <p className="mt-0.5 truncate text-[11px] tabular-nums text-muted-foreground">{hint}</p>}
  </div>
);

const PriceHistorySection = ({ groupId }: { groupId: string }) => {
  const sectionRef = useRef<HTMLElement | null>(null);
  const [shouldFetch, setShouldFetch] = useState(false);
  const [days, setDays] = useState(90);

  // Lazy: only start fetching once the section is about to scroll into view,
  // so the product page itself never waits on the history request.
  useEffect(() => {
    if (shouldFetch) return;
    const el = sectionRef.current;
    if (!el || typeof IntersectionObserver === "undefined") {
      setShouldFetch(true);
      return;
    }
    const observer = new IntersectionObserver(
      (entries) => {
        if (entries.some((entry) => entry.isIntersecting)) {
          setShouldFetch(true);
          observer.disconnect();
        }
      },
      { rootMargin: "150px 0px" }
    );
    observer.observe(el);
    return () => observer.disconnect();
  }, [shouldFetch]);

  const { data, isLoading, isError, refetch, isFetching } = useQuery({
    queryKey: ["product-history", groupId, days],
    queryFn: () => fetchProductHistory(groupId, days),
    enabled: Boolean(groupId) && shouldFetch,
    staleTime: 5 * 60 * 1000,
    retry: 1,
    placeholderData: (previous) => previous,
  });

  const summary = data?.summary;
  const range = data ? computeChartDateRange(data) : null;
  const hasPrices = Boolean(data && data.series.some((series) => series.points.length > 0));

  return (
    <section
      id="price-history"
      ref={sectionRef}
      aria-labelledby="price-history-heading"
      className="mt-8 scroll-mt-20 rounded-2xl border border-border bg-card p-5 shadow-sm sm:p-6"
    >
      <div className="flex flex-wrap items-center justify-between gap-3">
        <h2
          id="price-history-heading"
          className="inline-flex items-center gap-2 font-heading text-lg font-bold text-foreground"
        >
          <LineChart className="h-5 w-5 text-primary" aria-hidden="true" />
          Историја на цени
        </h2>
        <div
          role="group"
          aria-label="Временски период"
          className="inline-flex flex-wrap gap-1 rounded-lg border border-border bg-muted/50 p-1"
        >
          {TIMEFRAMES.map((timeframe) => (
            <button
              key={timeframe.days}
              type="button"
              aria-pressed={days === timeframe.days}
              onClick={() => setDays(timeframe.days)}
              className={cn(
                "min-h-[32px] cursor-pointer rounded-md px-2.5 text-xs font-semibold transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring",
                days === timeframe.days
                  ? "bg-card text-foreground shadow-sm"
                  : "text-muted-foreground hover:text-foreground"
              )}
            >
              {timeframe.label}
            </button>
          ))}
        </div>
      </div>

      <div className="mt-4" aria-busy={isLoading || isFetching}>
        {(!shouldFetch || (isLoading && !data)) && <ChartSkeleton />}

        {isError && !data && (
          <div className="rounded-xl border border-border bg-muted/30 p-4 text-sm text-muted-foreground">
            <p>Историјата на цени не може да се вчита.</p>
            <button
              type="button"
              onClick={() => refetch()}
              className="mt-3 inline-flex min-h-[38px] cursor-pointer items-center gap-2 rounded-lg bg-primary px-3 text-xs font-semibold text-primary-foreground transition-colors hover:bg-primary/90 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
            >
              <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" /> Обиди се повторно
            </button>
          </div>
        )}

        {data && summary && range && (
          <div className="space-y-4">
            {hasPrices && summary.min_price !== null && summary.max_price !== null && (
              <div className="grid gap-2.5 sm:grid-cols-3">
                <Stat
                  tone="best"
                  label="Најниска цена"
                  value={`${summary.min_price} ден.`}
                  hint={[
                    summary.min_price_market ? marketDisplayName(summary.min_price_market) : null,
                    formatMkDate(summary.min_price_date),
                  ]
                    .filter(Boolean)
                    .join(" · ")}
                />
                <Stat
                  label="Највисока цена"
                  value={`${summary.max_price} ден.`}
                  hint={[
                    summary.max_price_market ? marketDisplayName(summary.max_price_market) : null,
                    formatMkDate(summary.max_price_date),
                  ]
                    .filter(Boolean)
                    .join(" · ")}
                />
                <Stat
                  label="Промени"
                  value={summary.changes_count > 0 ? String(summary.changes_count) : "Нема промени"}
                />
              </div>
            )}

            {!hasPrices ? (
              <p className="rounded-xl border border-border bg-muted/30 p-4 text-sm text-muted-foreground">
                Сè уште нема евидентирани цени за овој производ.
              </p>
            ) : !range.hasMultiDaySpan ? (
              <p className="rounded-xl border border-border bg-muted/30 p-4 text-sm text-muted-foreground">
                Следењето на цените започна на {formatMkDate(summary.first_date ?? data.window_end)}.
                Графиконот ќе се пополни автоматски штом ќе има промени или нови дневни записи.
              </p>
            ) : (
              <>
                {summary.changes_count === 0 && (
                  <span className="inline-flex items-center rounded-full border border-best-border bg-best-soft px-2.5 py-0.5 text-xs font-semibold text-best-soft-foreground">
                    Стабилна цена во избраниот период
                  </span>
                )}
                <Suspense fallback={<ChartSkeleton />}>
                  <PriceHistoryChart history={data} />
                </Suspense>
              </>
            )}
          </div>
        )}
      </div>
    </section>
  );
};

export default PriceHistorySection;
