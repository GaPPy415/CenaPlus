import { useEffect, useMemo, useRef, useState, type FormEvent } from "react";
import { useQuery } from "@tanstack/react-query";
import { Link, useSearchParams } from "react-router-dom";
import { ArrowLeft, Search, X } from "lucide-react";

import { PerPageControl, SortControl } from "@/components/CatalogControls";
import CatalogShell from "@/components/CatalogShell";
import { MarketFilterMobileButton, OnSaleFilterButton } from "@/components/MarketFilter";
import { searchProducts, type SearchSortBy, type SortDir } from "@/lib/api";
import {
  DEFAULT_SEARCH_SORT_DIR,
  isSearchSortBy,
  isSortDir,
  PER_PAGE_OPTIONS,
  SEARCH_SORT_OPTIONS,
  type PerPageOption,
} from "@/lib/catalog";
import { useSeo, type SeoConfig } from "@/lib/seo";

const SEARCH_MAX_RESULTS = 500;
const POPULAR_SEARCHES = ["Млеко", "Кафе", "Масло", "Јајца", "Кашкавал", "Детергент"] as const;

const SearchResults = () => {
  const [params, setParams] = useSearchParams();
  const [mobileFiltersOpen, setMobileFiltersOpen] = useState(false);

  const query = (params.get("q") ?? "").trim();
  const [draftQuery, setDraftQuery] = useState(query);
  const inputRef = useRef<HTMLInputElement>(null);

  const page = Math.max(1, parseInt(params.get("page") ?? "1", 10) || 1);
  const perPageParam = parseInt(params.get("per_page") ?? "24", 10);
  const perPage: PerPageOption = (PER_PAGE_OPTIONS as readonly number[]).includes(perPageParam)
    ? (perPageParam as PerPageOption)
    : 24;
  const selectedMarkets = params.getAll("market").filter(Boolean);
  const onSaleOnly = params.get("on_sale") === "1";

  const rawSort = params.get("sort");
  const sortBy: SearchSortBy = isSearchSortBy(rawSort) ? rawSort : "relevance";
  const rawOrder = params.get("order");
  const sortDir: SortDir = isSortDir(rawOrder) ? rawOrder : DEFAULT_SEARCH_SORT_DIR[sortBy];

  useEffect(() => {
    setMobileFiltersOpen(false);
    setDraftQuery(query);
  }, [query]);

  const updateParams = (patch: Record<string, string | null>, scrollToTop = false) => {
    const next = new URLSearchParams(params);
    Object.entries(patch).forEach(([key, value]) => {
      if (value === null) next.delete(key);
      else next.set(key, value);
    });
    setParams(next);
    if (scrollToTop) window.scrollTo({ top: 0 });
  };

  const setListParam = (key: string, values: string[]) => {
    const next = new URLSearchParams(params);
    next.delete(key);
    values.forEach((v) => next.append(key, v));
    next.set("page", "1");
    setParams(next);
  };

  const toggleMarket = (key: string) => {
    const nextMarkets = selectedMarkets.includes(key)
      ? selectedMarkets.filter((m) => m !== key)
      : [...selectedMarkets, key];
    setListParam("market", nextMarkets);
  };

  const toggleOnSale = () => {
    updateParams({ on_sale: onSaleOnly ? null : "1", page: "1" });
  };

  const resetAllFilters = () => {
    const next = new URLSearchParams(params);
    next.delete("market");
    next.delete("on_sale");
    next.set("page", "1");
    setParams(next);
  };

  const handleSortByChange = (nextSort: SearchSortBy) => {
    updateParams({ sort: nextSort, order: DEFAULT_SEARCH_SORT_DIR[nextSort], page: "1" });
  };

  const handleToggleSortDir = () => {
    updateParams({ sort: sortBy, order: sortDir === "asc" ? "desc" : "asc", page: "1" });
  };

  const submitQuery = (rawTerm: string) => {
    const trimmed = rawTerm.trim();
    const next = new URLSearchParams(params);
    if (trimmed) {
      next.set("q", trimmed);
      next.delete("page");
    } else {
      next.delete("q");
      next.delete("page");
    }
    setParams(next);
  };

  const handleSearchSubmit = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    submitQuery(draftQuery);
  };

  const handleClearInput = () => {
    setDraftQuery("");
    inputRef.current?.focus();
  };

  const { data, isLoading, isError, isPlaceholderData, refetch } = useQuery({
    queryKey: [
      "search",
      query,
      page,
      perPage,
      selectedMarkets,
      onSaleOnly,
      sortBy,
      sortDir,
    ],
    queryFn: () =>
      searchProducts(query, page, perPage, selectedMarkets, onSaleOnly, sortBy, sortDir),
    enabled: query.length > 0,
    placeholderData: (previousData, previousQuery) =>
      previousQuery?.queryKey?.[1] === query ? previousData : undefined,
  });

  const seoConfig = useMemo<SeoConfig>(() => {
    const title = query ? `Пребарување: ${query} | CenaPlus` : "Пребарување производи | CenaPlus";
    const description = query
      ? data
        ? data.total === 1
          ? `Пронајден 1 резултат за „${query}“ со споредба на цени во македонските маркети на CenaPlus.`
          : `Пронајдени ${data.total} резултати за „${query}“ со споредба на цени во македонските маркети на CenaPlus.`
        : `Резултати од пребарување за „${query}“ и споредба на цени во македонските маркети на CenaPlus.`
      : "Пребарајте производи и споредете цени низ македонските маркети на CenaPlus.";

    return {
      title,
      description,
      canonicalPath: "/search",
      robots: "noindex, follow",
    };
  }, [data, query]);

  useSeo(seoConfig);

  if (!query) {
    return (
      <main className="mx-auto w-full max-w-3xl px-4 py-12 sm:px-6 sm:py-16">
        <div className="rounded-2xl border border-border bg-card p-6 text-center shadow-sm sm:p-10">
          <div className="mx-auto flex h-12 w-12 items-center justify-center rounded-xl bg-accent text-accent-foreground">
            <Search className="h-6 w-6" aria-hidden="true" />
          </div>

          <h1 className="mt-4 font-heading text-2xl font-extrabold text-foreground sm:text-3xl">
            Пребарај производи
          </h1>
          <p className="mx-auto mt-2 max-w-lg text-sm text-muted-foreground">
            Внесете назив на производ или бренд за да ги споредите цените и акциите низ македонските
            маркети.
          </p>

          <form
            onSubmit={handleSearchSubmit}
            role="search"
            aria-label="Пребарување производи"
            className="mx-auto mt-6 flex max-w-xl flex-col gap-2.5 sm:flex-row"
          >
            <div className="relative flex-1">
              <Search
                className="pointer-events-none absolute left-3.5 top-1/2 h-4 w-4 -translate-y-1/2 text-muted-foreground"
                aria-hidden="true"
              />
              <input
                ref={inputRef}
                type="search"
                value={draftQuery}
                onChange={(e) => setDraftQuery(e.target.value)}
                placeholder="Побарај производ, пр. млеко, кафе, масло..."
                aria-label="Поим за пребарување"
                className="h-11 w-full rounded-lg border border-input bg-background pl-10 pr-9 text-sm text-foreground placeholder:text-muted-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
              />
              {draftQuery.length > 0 && (
                <button
                  type="button"
                  onClick={handleClearInput}
                  aria-label="Исчисти пребарување"
                  className="absolute right-2 top-1/2 inline-flex h-7 w-7 -translate-y-1/2 cursor-pointer items-center justify-center rounded-md text-muted-foreground transition-colors hover:bg-muted hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                >
                  <X className="h-4 w-4" aria-hidden="true" />
                </button>
              )}
            </div>
            <button
              type="submit"
              className="inline-flex h-11 cursor-pointer items-center justify-center rounded-lg bg-primary px-5 text-sm font-semibold text-primary-foreground transition-colors hover:bg-primary/90 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
            >
              Пребарај
            </button>
          </form>

          <div className="mt-7">
            <p className="text-xs font-semibold text-muted-foreground">Популарни пребарувања</p>
            <div className="mt-3 flex flex-wrap justify-center gap-2">
              {POPULAR_SEARCHES.map((term) => (
                <button
                  key={term}
                  type="button"
                  onClick={() => submitQuery(term)}
                  className="inline-flex min-h-[36px] cursor-pointer items-center rounded-full border border-border bg-background px-3.5 py-1 text-sm font-medium text-foreground transition-colors hover:border-primary/40 hover:bg-accent hover:text-accent-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                >
                  {term}
                </button>
              ))}
            </div>
          </div>

          <div className="mt-8 border-t border-border pt-5">
            <Link
              to="/"
              className="inline-flex min-h-[40px] items-center gap-2 text-sm font-semibold text-primary hover:underline focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
            >
              <ArrowLeft className="h-4 w-4" aria-hidden="true" />
              <span>Назад кон сите категории</span>
            </Link>
          </div>
        </div>
      </main>
    );
  }

  const filterKey = `${query}|${page}|${perPage}|${selectedMarkets.join(",")}|${onSaleOnly ? "sale" : "all"}|${sortBy}:${sortDir}`;
  const totalPages = data ? Math.ceil(data.total / data.per_page) : 0;
  const hasFilters = onSaleOnly || selectedMarkets.length > 0;
  const activeFilterSummary: string[] = [];
  if (onSaleOnly) activeFilterSummary.push("Само на акција");
  if (selectedMarkets.length > 0) {
    activeFilterSummary.push(
      `${selectedMarkets.length} ${selectedMarkets.length === 1 ? "продавница" : "продавници"}`
    );
  }

  return (
    <CatalogShell
      selectedMarkets={selectedMarkets}
      onToggleMarket={toggleMarket}
      onResetMarkets={() => setListParam("market", [])}
      onSaleOnly={onSaleOnly}
      onToggleOnSale={toggleOnSale}
      onResetSidebarFilters={resetAllFilters}
      mobileMarketsOpen={mobileFiltersOpen}
      mobilePanelId="search-mobile-markets-panel"
      items={data?.data}
      isLoading={isLoading}
      isError={isError}
      isPlaceholderData={isPlaceholderData}
      filterKey={filterKey}
      page={page}
      totalPages={totalPages}
      onPageChange={(next) => updateParams({ page: String(next) }, true)}
      showCategory
      emptyMessage={
        hasFilters
          ? `Нема резултати за „${query}“ со избраните филтри.`
          : `Нема резултати за „${query}“`
      }
      onResetAllFilters={hasFilters ? resetAllFilters : undefined}
      errorTitle="Грешка при пребарување"
      onRetry={() => refetch()}
    >
      {/* Search Header Card */}
      <header className="mb-5 rounded-xl border border-border bg-card p-4 shadow-sm sm:p-5">
        <div className="flex flex-col gap-4 lg:flex-row lg:items-end lg:justify-between">
          <div className="min-w-0">
            <h1 className="font-heading text-2xl font-extrabold text-foreground sm:text-3xl">
              Резултати за „{query}“
            </h1>
            <div className="mt-1.5 flex flex-wrap items-center gap-2 text-sm text-muted-foreground">
              <span className="min-h-[20px] tabular-nums">
                {data
                  ? data.total >= SEARCH_MAX_RESULTS
                    ? `Прикажани првите ${SEARCH_MAX_RESULTS} резултати`
                    : `${data.total} ${data.total === 1 ? "резултат" : "резултати"}`
                  : isLoading
                    ? "Се пребарува…"
                    : ""}
              </span>
              {activeFilterSummary.length > 0 && (
                <>
                  {activeFilterSummary.map((label) => (
                    <span
                      key={label}
                      className="inline-flex items-center rounded-full border border-border bg-muted/70 px-2.5 py-0.5 text-xs font-medium text-foreground"
                    >
                      {label}
                    </span>
                  ))}
                  <button
                    type="button"
                    onClick={resetAllFilters}
                    className="inline-flex cursor-pointer items-center gap-1 rounded-full px-2 py-0.5 text-xs font-semibold text-primary transition-colors hover:bg-accent focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                  >
                    <X className="h-3 w-3" aria-hidden="true" />
                    <span>Ресетирај филтри</span>
                  </button>
                </>
              )}
            </div>
          </div>

          <form
            onSubmit={handleSearchSubmit}
            role="search"
            aria-label="Прецизирај пребарување"
            className="flex w-full gap-2 lg:max-w-md"
          >
            <div className="relative flex-1">
              <Search
                className="pointer-events-none absolute left-3 top-1/2 h-4 w-4 -translate-y-1/2 text-muted-foreground"
                aria-hidden="true"
              />
              <input
                ref={inputRef}
                type="search"
                value={draftQuery}
                onChange={(e) => setDraftQuery(e.target.value)}
                placeholder="Прецизирај го пребарувањето…"
                aria-label="Поим за пребарување"
                className="h-10 w-full rounded-lg border border-input bg-background pl-9 pr-8 text-sm text-foreground placeholder:text-muted-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
              />
              {draftQuery.length > 0 && (
                <button
                  type="button"
                  onClick={handleClearInput}
                  aria-label="Исчисти поле за пребарување"
                  className="absolute right-1.5 top-1/2 inline-flex h-7 w-7 -translate-y-1/2 cursor-pointer items-center justify-center rounded-md text-muted-foreground transition-colors hover:bg-muted hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                >
                  <X className="h-3.5 w-3.5" aria-hidden="true" />
                </button>
              )}
            </div>
            <button
              type="submit"
              className="inline-flex h-10 shrink-0 cursor-pointer items-center justify-center rounded-lg bg-primary px-4 text-sm font-semibold text-primary-foreground transition-colors hover:bg-primary/90 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
            >
              Пребарај
            </button>
          </form>
        </div>
      </header>

      {/* Controls toolbar */}
      <div className="mb-5 flex flex-wrap items-center justify-between gap-3">
        <div className="flex flex-wrap items-center gap-2.5">
          <OnSaleFilterButton active={onSaleOnly} onToggle={toggleOnSale} />
          <MarketFilterMobileButton
            open={mobileFiltersOpen}
            selectedCount={selectedMarkets.length}
            panelId="search-mobile-markets-panel"
            onToggle={() => setMobileFiltersOpen((open) => !open)}
          />
        </div>

        <div className="flex flex-wrap items-center gap-3">
          <SortControl
            sortBy={sortBy}
            sortDir={sortDir}
            onSortByChange={handleSortByChange}
            onToggleDir={handleToggleSortDir}
            options={SEARCH_SORT_OPTIONS}
          />
          <PerPageControl
            perPage={perPage}
            onChange={(next) => updateParams({ per_page: String(next), page: "1" })}
          />
        </div>
      </div>
    </CatalogShell>
  );
};

export default SearchResults;
