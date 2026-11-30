import { useEffect, useMemo, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { Link, useSearchParams } from "react-router-dom";
import { Boxes, ChevronRight, RefreshCw, Search, Store, X } from "lucide-react";

import Pagination from "@/components/Pagination";
import {
  fetchManufacturers,
  type ManufacturerSortBy,
  type ManufacturerSummary,
} from "@/lib/api";
import {
  buildBreadcrumbSchema,
  buildCollectionPageSchema,
  useSeo,
  type SeoConfig,
} from "@/lib/seo";
import { cn } from "@/lib/utils";

const PER_PAGE_OPTIONS = [24, 48, 96] as const;
type ManufacturersPerPage = (typeof PER_PAGE_OPTIONS)[number];

const SORT_OPTIONS: { value: ManufacturerSortBy; label: string }[] = [
  { value: "products", label: "Најмногу производи" },
  { value: "name", label: "Име (А–Ш)" },
  { value: "markets", label: "Најмногу маркети" },
];

const isManufacturerSort = (v: string | null): v is ManufacturerSortBy =>
  v === "products" || v === "name" || v === "markets";

const getBrandMonogram = (label: string) => {
  const cleaned = label.trim();
  if (!cleaned) return "ПР";
  return Array.from(cleaned).slice(0, 2).join("").toLocaleUpperCase("mk-MK");
};

const ManufacturerCard = ({ brand }: { brand: ManufacturerSummary }) => {
  const [logoFailed, setLogoFailed] = useState(false);

  return (
    <Link
      to={`/manufacturer?manufacturer_name=${encodeURIComponent(brand.name)}`}
      className="category-card group/card flex items-center gap-3.5 p-4 transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
    >
      {brand.logo && !logoFailed ? (
        <div className="flex h-12 w-12 shrink-0 items-center justify-center overflow-hidden rounded-xl border border-border bg-white p-1.5 shadow-sm">
          <img
            src={brand.logo}
            alt={brand.display_name}
            loading="lazy"
            onError={() => setLogoFailed(true)}
            className="max-h-full max-w-full object-contain"
          />
        </div>
      ) : (
        <div
          aria-hidden="true"
          className="flex h-12 w-12 shrink-0 items-center justify-center rounded-xl border border-primary/20 bg-accent font-heading text-base font-bold text-accent-foreground"
        >
          {getBrandMonogram(brand.display_name)}
        </div>
      )}

      <div className="min-w-0 flex-1">
        <h2 className="truncate font-heading text-[15px] font-bold leading-snug text-card-foreground transition-colors group-hover/card:text-primary">
          {brand.display_name}
        </h2>
        <div className="mt-1 flex flex-wrap items-center gap-x-2.5 gap-y-0.5 text-xs text-muted-foreground">
          <span className="inline-flex items-center gap-1 tabular-nums">
            <Boxes className="h-3.5 w-3.5 opacity-70" aria-hidden="true" />
            {brand.groups === 1 ? "1 производ" : `${brand.groups} производи`}
          </span>
          <span className="inline-flex items-center gap-1 tabular-nums">
            <Store className="h-3.5 w-3.5 opacity-70" aria-hidden="true" />
            {brand.markets === 1 ? "1 маркет" : `${brand.markets} маркети`}
          </span>
        </div>
      </div>

      <ChevronRight
        className="h-4 w-4 shrink-0 text-muted-foreground/70 transition-transform duration-150 group-hover/card:translate-x-0.5 group-hover/card:text-primary"
        aria-hidden="true"
      />
    </Link>
  );
};

const Manufacturers = () => {
  const [params, setParams] = useSearchParams();

  const urlQ = params.get("q") ?? "";
  const sortRaw = params.get("sort");
  const sort: ManufacturerSortBy = isManufacturerSort(sortRaw) ? sortRaw : "products";
  const page = Math.max(1, parseInt(params.get("page") ?? "1", 10) || 1);
  const perPageParam = parseInt(params.get("per_page") ?? "48", 10);
  const perPage: ManufacturersPerPage = (PER_PAGE_OPTIONS as readonly number[]).includes(perPageParam)
    ? (perPageParam as ManufacturersPerPage)
    : 48;

  const [inputValue, setInputValue] = useState(urlQ);

  useEffect(() => {
    setInputValue(urlQ);
  }, [urlQ]);

  const updateParams = (patch: Record<string, string | null>, scrollToTop = false) => {
    const next = new URLSearchParams(params);
    Object.entries(patch).forEach(([key, value]) => {
      if (value === null || value === "") next.delete(key);
      else next.set(key, value);
    });
    setParams(next, { replace: false });
    if (scrollToTop) window.scrollTo({ top: 0 });
  };

  // Debounce search input into URL params
  useEffect(() => {
    const trimmed = inputValue.trim();
    if (trimmed === urlQ.trim()) return;
    const timer = window.setTimeout(() => {
      const next = new URLSearchParams(params);
      if (trimmed) next.set("q", trimmed);
      else next.delete("q");
      next.set("page", "1");
      setParams(next, { replace: true });
    }, 220);
    return () => window.clearTimeout(timer);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [inputValue]);

  const { data, isLoading, isError, isPlaceholderData, refetch } = useQuery({
    queryKey: ["manufacturers", urlQ.trim(), sort, page, perPage],
    queryFn: () => fetchManufacturers({ q: urlQ, sort, page, perPage }),
    placeholderData: (prev) => prev,
    retry: 1,
  });

  const seoConfig = useMemo<SeoConfig>(() => {
    const total = data?.total;
    const description = total
      ? `Прегледај ги сите ${total.toLocaleString("mk-MK")} производители и брендови на CenaPlus и спореди цени низ македонските маркети.`
      : "Прегледај ги сите достапни производители и брендови на CenaPlus и спореди цени низ македонските маркети.";
    return {
      title: urlQ.trim()
        ? `Производители: „${urlQ.trim()}“ | CenaPlus`
        : "Производители | CenaPlus",
      description,
      canonicalPath: "/manufacturers",
      robots: urlQ.trim() ? "noindex, follow" : "index, follow",
      jsonLd: [
        buildBreadcrumbSchema([
          { name: "Дома", path: "/" },
          { name: "Производители", path: "/manufacturers" },
        ]),
        buildCollectionPageSchema({
          name: "Производители",
          description,
          path: "/manufacturers",
          numberOfItems: total,
        }),
      ],
    };
  }, [data?.total, urlQ]);

  useSeo(seoConfig);

  const totalPages = data ? Math.ceil(data.total / data.per_page) : 0;

  return (
    <main className="container mx-auto max-w-6xl px-4 py-6 sm:py-8">
      {/* Breadcrumb */}
      <nav
        aria-label="Патека"
        className="mb-4 flex flex-wrap items-center gap-1.5 text-sm text-muted-foreground"
      >
        <Link to="/" className="transition-colors hover:text-foreground hover:underline">
          Дома
        </Link>
        <ChevronRight className="h-3.5 w-3.5 shrink-0 opacity-60" aria-hidden="true" />
        <span className="font-medium text-foreground">Производители</span>
      </nav>

      {/* Header card */}
      <header className="rounded-2xl border border-border bg-card p-5 shadow-sm sm:p-6">
        <div className="flex flex-col gap-4 sm:flex-row sm:items-end sm:justify-between">
          <div>
            <h1 className="font-heading text-2xl font-extrabold leading-tight text-foreground sm:text-3xl">
              Производители
            </h1>
            <p className="mt-1 text-sm text-muted-foreground">
              {data
                ? urlQ.trim()
                  ? `Пронајдени ${data.total.toLocaleString("mk-MK")} производители за „${urlQ.trim()}“`
                  : `Сите ${data.total.toLocaleString("mk-MK")} достапни производители со производи на залиха`
                : "Преглед на сите достапни производители и брендови"}
            </p>
          </div>

          <div className="relative w-full sm:w-80">
            <Search
              className="pointer-events-none absolute left-3 top-1/2 h-4 w-4 -translate-y-1/2 text-muted-foreground"
              aria-hidden="true"
            />
            <input
              type="search"
              value={inputValue}
              onChange={(e) => setInputValue(e.target.value)}
              placeholder="Пребарај производител…"
              aria-label="Пребарај производител"
              className="h-10 w-full rounded-lg border border-input bg-background pl-9 pr-9 text-sm text-foreground placeholder:text-muted-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
            />
            {inputValue && (
              <button
                type="button"
                aria-label="Исчисти пребарување"
                onClick={() => {
                  setInputValue("");
                  updateParams({ q: null, page: "1" });
                }}
                className="absolute right-2 top-1/2 inline-flex h-6 w-6 -translate-y-1/2 items-center justify-center rounded-md text-muted-foreground transition-colors hover:bg-accent hover:text-foreground"
              >
                <X className="h-3.5 w-3.5" aria-hidden="true" />
              </button>
            )}
          </div>
        </div>

        {/* Sort & per-page controls */}
        <div className="mt-4 flex flex-wrap items-center justify-between gap-3 border-t border-border pt-4">
          <div className="flex flex-wrap items-center gap-1.5" role="group" aria-label="Сортирање">
            {SORT_OPTIONS.map((opt) => (
              <button
                key={opt.value}
                type="button"
                aria-pressed={sort === opt.value}
                onClick={() => updateParams({ sort: opt.value, page: "1" })}
                className={cn(
                  "rounded-lg px-3 py-1.5 text-xs font-semibold transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring",
                  sort === opt.value
                    ? "bg-primary text-primary-foreground"
                    : "bg-muted/70 text-muted-foreground hover:bg-accent hover:text-accent-foreground"
                )}
              >
                {opt.label}
              </button>
            ))}
          </div>

          <div className="flex items-center gap-1.5 text-xs text-muted-foreground">
            <span>Прикажи:</span>
            {PER_PAGE_OPTIONS.map((opt) => (
              <button
                key={opt}
                type="button"
                aria-pressed={perPage === opt}
                onClick={() => updateParams({ per_page: String(opt), page: "1" })}
                className={cn(
                  "min-w-[2rem] rounded-md px-2 py-1 text-xs font-semibold tabular-nums transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring",
                  perPage === opt
                    ? "bg-primary text-primary-foreground"
                    : "bg-muted/70 text-muted-foreground hover:bg-accent hover:text-accent-foreground"
                )}
              >
                {opt}
              </button>
            ))}
          </div>
        </div>
      </header>

      {/* Grid / states */}
      <section className="mt-6" aria-label="Листа на производители">
        {isError ? (
          <div className="rounded-2xl border border-border bg-card p-8 text-center shadow-sm">
            <p className="font-heading text-lg font-bold text-foreground">
              Не можевме да ги вчитаме производителите
            </p>
            <p className="mt-1 text-sm text-muted-foreground">
              Проверете ја врската со API серверот и обидете се повторно.
            </p>
            <button
              type="button"
              onClick={() => refetch()}
              className="mt-4 inline-flex min-h-[40px] items-center gap-2 rounded-lg bg-primary px-4 text-sm font-semibold text-primary-foreground transition-colors hover:bg-primary/90"
            >
              <RefreshCw className="h-4 w-4" aria-hidden="true" /> Обиди се повторно
            </button>
          </div>
        ) : isLoading && !data ? (
          <div className="grid grid-cols-1 gap-3.5 sm:grid-cols-2 md:grid-cols-3 lg:grid-cols-4">
            {Array.from({ length: 16 }).map((_, i) => (
              <div
                key={i}
                className="flex items-center gap-3.5 rounded-xl border border-border bg-card p-4"
              >
                <div className="h-12 w-12 shrink-0 animate-pulse rounded-xl bg-muted" />
                <div className="flex-1 space-y-2">
                  <div className="h-4 w-28 animate-pulse rounded bg-muted" />
                  <div className="h-3 w-20 animate-pulse rounded bg-muted" />
                </div>
              </div>
            ))}
          </div>
        ) : data && data.data.length === 0 ? (
          <div className="rounded-2xl border border-border bg-card p-10 text-center shadow-sm">
            <p className="font-heading text-base font-bold text-foreground">
              Не се пронајдени производители
            </p>
            <p className="mt-1 text-sm text-muted-foreground">
              Обидете се со друг поим за пребарување (на кирилица или латиница).
            </p>
            {urlQ.trim() && (
              <button
                type="button"
                onClick={() => {
                  setInputValue("");
                  updateParams({ q: null, page: "1" });
                }}
                className="mt-4 inline-flex min-h-[40px] items-center rounded-lg bg-primary px-4 text-sm font-semibold text-primary-foreground transition-colors hover:bg-primary/90"
              >
                Прикажи ги сите производители
              </button>
            )}
          </div>
        ) : (
          <>
            <div
              className={cn(
                "grid grid-cols-1 gap-3.5 transition-opacity sm:grid-cols-2 md:grid-cols-3 lg:grid-cols-4",
                isPlaceholderData && "opacity-60"
              )}
            >
              {(data?.data ?? []).map((brand) => (
                <ManufacturerCard key={brand.name} brand={brand} />
              ))}
            </div>

            {totalPages > 1 && (
              <div className="mt-8">
                <Pagination
                  page={page}
                  totalPages={totalPages}
                  onPageChange={(nextPage) => updateParams({ page: String(nextPage) }, true)}
                />
              </div>
            )}
          </>
        )}
      </section>
    </main>
  );
};

export default Manufacturers;
