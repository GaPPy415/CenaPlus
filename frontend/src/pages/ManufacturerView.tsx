import { useEffect, useMemo, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { Link, useSearchParams } from "react-router-dom";
import {
  ArrowLeft,
  Boxes,
  ChevronDown,
  ChevronRight,
  RefreshCw,
  SlidersHorizontal,
  Store,
  Tags,
  X,
} from "lucide-react";

import { PerPageControl, SortControl } from "@/components/CatalogControls";
import CatalogShell from "@/components/CatalogShell";
import { MarketFilterMobileButton, OnSaleFilterButton } from "@/components/MarketFilter";
import { fetchManufacturer, type SortBy, type SortDir } from "@/lib/api";
import {
  DEFAULT_SORT_DIR,
  isSortBy,
  isSortDir,
  PER_PAGE_OPTIONS,
  type PerPageOption,
} from "@/lib/catalog";
import {
  buildBreadcrumbSchema,
  buildCollectionPageSchema,
  useSeo,
  type SeoConfig,
} from "@/lib/seo";
import { formatDateTime } from "@/lib/utils";

const subCategoryKey = (mainCategory: string, subCategory: string) =>
  `${mainCategory}::${subCategory}`;

const getBrandMonogram = (label: string) => {
  const cleaned = label.trim();
  if (!cleaned) return "ПР";
  return Array.from(cleaned).slice(0, 2).join("").toLocaleUpperCase("mk-MK");
};

const ManufacturerView = () => {
  const [params, setParams] = useSearchParams();
  const [filtersOpen, setFiltersOpen] = useState(false);
  const [mobileMarketsOpen, setMobileMarketsOpen] = useState(false);
  const [logoFailed, setLogoFailed] = useState(false);

  const name = params.get("manufacturer_name") ?? "";
  const page = Math.max(1, parseInt(params.get("page") ?? "1", 10) || 1);
  const perPageParam = parseInt(params.get("per_page") ?? "24", 10);
  const perPage: PerPageOption = (PER_PAGE_OPTIONS as readonly number[]).includes(perPageParam)
    ? (perPageParam as PerPageOption)
    : 24;
  const selectedSubs = params.getAll("sub").filter(Boolean);
  const selectedMarkets = params.getAll("market").filter(Boolean);
  const onSaleOnly = params.get("on_sale") === "1";

  const rawSort = params.get("sort");
  const sortBy: SortBy = isSortBy(rawSort) ? rawSort : "name";
  const rawOrder = params.get("order");
  const sortDir: SortDir = isSortDir(rawOrder) ? rawOrder : DEFAULT_SORT_DIR[sortBy];

  useEffect(() => {
    setFiltersOpen(false);
    setMobileMarketsOpen(false);
    setLogoFailed(false);
  }, [name]);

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

  const toggleSubCategory = (key: string) => {
    const nextSubs = selectedSubs.includes(key)
      ? selectedSubs.filter((item) => item !== key)
      : [...selectedSubs, key];
    setListParam("sub", nextSubs);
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

  const resetSidebarFilters = () => {
    const next = new URLSearchParams(params);
    next.delete("market");
    next.delete("on_sale");
    next.set("page", "1");
    setParams(next);
  };

  const resetAllFilters = () => {
    const next = new URLSearchParams(params);
    next.delete("sub");
    next.delete("market");
    next.delete("on_sale");
    next.set("page", "1");
    setParams(next);
  };

  const handleSortByChange = (nextSort: SortBy) => {
    updateParams({ sort: nextSort, order: DEFAULT_SORT_DIR[nextSort], page: "1" });
  };

  const handleToggleSortDir = () => {
    updateParams({ sort: sortBy, order: sortDir === "asc" ? "desc" : "asc", page: "1" });
  };

  const { data, isLoading, isError, isPlaceholderData, refetch } = useQuery({
    queryKey: [
      "manufacturer",
      name,
      page,
      perPage,
      selectedSubs,
      selectedMarkets,
      onSaleOnly,
      sortBy,
      sortDir,
    ],
    queryFn: () =>
      fetchManufacturer(
        name,
        page,
        perPage,
        selectedSubs,
        selectedMarkets,
        onSaleOnly,
        sortBy,
        sortDir
      ),
    enabled: Boolean(name),
    retry: 1,
    placeholderData: (previousData, previousQuery) =>
      previousQuery?.queryKey?.[1] === name ? previousData : undefined,
  });

  const seoConfig = useMemo<SeoConfig>(() => {
    if (!name) {
      return {
        title: "Недостасува производител | CenaPlus",
        description: "Страницата бара валиден производител за приказ на производи и цени.",
        canonicalPath: "/manufacturer",
        robots: "noindex, follow",
      };
    }

    if (isError) {
      return {
        title: "Производителот не е пронајден | CenaPlus",
        description: "Бараниот производител моментално не е достапен на CenaPlus.",
        canonicalPath: `/manufacturer?manufacturer_name=${encodeURIComponent(name)}`,
        robots: "noindex, follow",
      };
    }

    if (!data) {
      return {
        title: `${name} — производи и цени во маркети | CenaPlus`,
        description: `Спореди цени за производи од ${name} во македонските маркети на CenaPlus.`,
        canonicalPath: `/manufacturer?manufacturer_name=${encodeURIComponent(name)}`,
      };
    }

    const { manufacturer } = data;
    const canonicalPath = `/manufacturer?manufacturer_name=${encodeURIComponent(manufacturer.name)}`;
    const productWord = manufacturer.groups === 1 ? "производ" : "производи";
    const categoryWord = manufacturer.categories === 1 ? "категорија" : "категории";
    const marketPhrase = manufacturer.markets === 1 ? "македонски маркет" : "македонски маркети";
    const description = `Спореди цени за ${manufacturer.groups} ${productWord} од ${manufacturer.display_name} низ ${manufacturer.categories} ${categoryWord} во ${manufacturer.markets} ${marketPhrase} на CenaPlus.`;

    return {
      title: `${manufacturer.display_name} — производи и цени во маркети | CenaPlus`,
      description,
      canonicalPath,
      jsonLd: [
        buildBreadcrumbSchema([
          { name: "Дома", path: "/" },
          { name: manufacturer.display_name, path: canonicalPath },
        ]),
        buildCollectionPageSchema({
          name: manufacturer.display_name,
          description,
          path: canonicalPath,
          numberOfItems: manufacturer.groups,
        }),
      ],
    };
  }, [data, isError, name]);

  useSeo(seoConfig);

  const filterKey = `${name}|${page}|${perPage}|${selectedSubs.join(",")}|${selectedMarkets.join(",")}|${onSaleOnly ? "sale" : "all"}|${sortBy}:${sortDir}`;

  const duplicateSubNames = useMemo(() => {
    const counts = new Map<string, number>();
    for (const item of data?.subcategories ?? []) {
      counts.set(item.sub_category, (counts.get(item.sub_category) ?? 0) + 1);
    }
    return new Set(
      Array.from(counts.entries())
        .filter(([, count]) => count > 1)
        .map(([sub]) => sub)
    );
  }, [data?.subcategories]);

  const hasSubFilter = Boolean(data && data.subcategories.length > 1);
  const hasAnyFilter = onSaleOnly || selectedMarkets.length > 0 || selectedSubs.length > 0;

  const activeSubItems = useMemo(() => {
    if (!data || selectedSubs.length === 0) return [];
    return data.subcategories.filter((item) => {
      const key = subCategoryKey(item.main_category, item.sub_category);
      return selectedSubs.includes(key) || selectedSubs.includes(item.sub_category);
    });
  }, [data, selectedSubs]);

  const formatSubLabel = (mainCategory: string, subCategory: string) =>
    duplicateSubNames.has(subCategory) ? `${subCategory} (${mainCategory})` : subCategory;

  const totalPages = data ? Math.ceil(data.total / data.per_page) : 0;

  if (!name) {
    return (
      <main className="container mx-auto max-w-5xl px-4 py-12">
        <div className="rounded-2xl border border-border bg-card p-6 shadow-sm sm:p-8">
          <h1 className="font-heading text-2xl font-bold text-foreground">
            Недостасува производител
          </h1>
          <p className="mt-2 text-sm text-muted-foreground">
            Страницата бара параметар <code>manufacturer_name</code>.
          </p>
          <Link
            to="/manufacturers"
            className="mt-6 inline-flex min-h-[44px] items-center gap-2 rounded-lg bg-primary px-4 text-sm font-semibold text-primary-foreground transition-colors hover:bg-primary/90 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
          >
            <ArrowLeft className="h-4 w-4" aria-hidden="true" /> Сите производители
          </Link>
        </div>
      </main>
    );
  }

  const brandLabel = data?.manufacturer.display_name ?? name;
  const monogram = getBrandMonogram(brandLabel);

  return (
    <CatalogShell
      selectedMarkets={selectedMarkets}
      onToggleMarket={toggleMarket}
      onResetMarkets={() => setListParam("market", [])}
      onSaleOnly={onSaleOnly}
      onToggleOnSale={toggleOnSale}
      onResetSidebarFilters={resetSidebarFilters}
      mobileMarketsOpen={mobileMarketsOpen}
      mobilePanelId="manufacturer-mobile-markets-panel"
      pillsClassName="mt-3"
      drawerOpenMarginClass="mt-3"
      items={data?.data}
      isLoading={isLoading}
      isError={isError}
      isPlaceholderData={isPlaceholderData}
      filterKey={filterKey}
      page={page}
      totalPages={totalPages}
      onPageChange={(next) => updateParams({ page: String(next) }, true)}
      showCategory
      gridClassName="mt-4"
      emptyMessage={
        onSaleOnly
          ? "Моментално нема производи на акција за избраните филтри."
          : hasAnyFilter
            ? "Нема производи за избраните филтри од овој производител."
            : "Нема производи од овој производител во моментов."
      }
      onResetAllFilters={hasAnyFilter ? resetAllFilters : undefined}
      errorTitle="Не можевме да ги вчитаме производите"
      errorDescription="Проверете дали API серверот е активен, или производителот повеќе не постои."
      onRetry={() => refetch()}
    >
      {/* Breadcrumb */}
      <nav
        aria-label="Патека"
        className="mb-4 flex flex-wrap items-center gap-1.5 text-sm text-muted-foreground"
      >
        <Link to="/" className="transition-colors hover:text-foreground hover:underline">
          Дома
        </Link>
        <ChevronRight className="h-3.5 w-3.5 shrink-0 opacity-60" aria-hidden="true" />
        <Link to="/manufacturers" className="transition-colors hover:text-foreground hover:underline">
          Производители
        </Link>
        <ChevronRight className="h-3.5 w-3.5 shrink-0 opacity-60" aria-hidden="true" />
        <span className="font-medium text-foreground">{brandLabel}</span>
      </nav>

      {/* Brand header card */}
      <header className="rounded-2xl border border-border bg-card p-5 shadow-sm sm:p-6">
        <div className="flex items-start gap-4">
          {data?.manufacturer.logo && !logoFailed ? (
            <div className="flex h-14 w-14 shrink-0 items-center justify-center overflow-hidden rounded-xl border border-border bg-white p-1.5 shadow-sm">
              <img
                src={data.manufacturer.logo}
                alt={brandLabel}
                onError={() => setLogoFailed(true)}
                className="max-h-full max-w-full object-contain"
              />
            </div>
          ) : (
            <div
              aria-hidden="true"
              className="flex h-14 w-14 shrink-0 items-center justify-center rounded-xl border border-primary/20 bg-accent font-heading text-xl font-bold text-accent-foreground"
            >
              {monogram}
            </div>
          )}

          <div className="min-w-0 flex-1">
            {isLoading && !data ? (
              <div
                className="h-8 w-52 animate-pulse rounded-md bg-muted sm:h-9"
                aria-hidden="true"
              />
            ) : (
              <h1 className="font-heading text-2xl font-extrabold leading-tight text-foreground sm:text-3xl">
                {brandLabel}
              </h1>
            )}
            <p className="mt-1 text-sm text-muted-foreground">
              Споредба на цени за сите производи од овој бренд низ македонските маркети
            </p>
          </div>
        </div>

        {data ? (
          <dl className="mt-5 grid grid-cols-2 gap-3 sm:grid-cols-4">
            <div className="rounded-xl border border-border bg-background/70 px-3.5 py-3">
              <dt className="flex items-center gap-1.5 text-xs font-medium text-muted-foreground">
                <Boxes className="h-3.5 w-3.5 text-primary" aria-hidden="true" />
                <span>Производи</span>
              </dt>
              <dd className="mt-1 text-xl font-bold tabular-nums text-foreground">
                {data.manufacturer.groups}
              </dd>
            </div>

            <div className="rounded-xl border border-border bg-background/70 px-3.5 py-3">
              <dt className="flex items-center gap-1.5 text-xs font-medium text-muted-foreground">
                <Tags className="h-3.5 w-3.5 text-primary" aria-hidden="true" />
                <span>Категории</span>
              </dt>
              <dd className="mt-1 text-xl font-bold tabular-nums text-foreground">
                {data.manufacturer.categories}
              </dd>
            </div>

            <div className="rounded-xl border border-border bg-background/70 px-3.5 py-3">
              <dt className="flex items-center gap-1.5 text-xs font-medium text-muted-foreground">
                <Store className="h-3.5 w-3.5 text-primary" aria-hidden="true" />
                <span>Продавници</span>
              </dt>
              <dd className="mt-1 text-xl font-bold tabular-nums text-foreground">
                {data.manufacturer.markets}
              </dd>
            </div>

            <div className="rounded-xl border border-border bg-background/70 px-3.5 py-3">
              <dt className="flex items-center gap-1.5 text-xs font-medium text-muted-foreground">
                <RefreshCw className="h-3.5 w-3.5 text-primary" aria-hidden="true" />
                <span>Последно ажурирање</span>
              </dt>
              <dd className="mt-1 text-base font-bold tabular-nums text-foreground sm:text-lg">
                {formatDateTime(data.manufacturer.last_updated) ?? "—"}
              </dd>
            </div>
          </dl>
        ) : isLoading ? (
          <div className="mt-5 grid grid-cols-2 gap-3 sm:grid-cols-4" aria-hidden="true">
            {Array.from({ length: 4 }).map((_, idx) => (
              <div
                key={idx}
                className="space-y-2 rounded-xl border border-border bg-background/70 px-3.5 py-3"
              >
                <div className="h-3.5 w-20 animate-pulse rounded bg-muted" />
                <div className="h-6 w-12 animate-pulse rounded bg-muted" />
              </div>
            ))}
          </div>
        ) : null}
      </header>

      {/* Controls toolbar */}
      {data && (data.total > 0 || hasAnyFilter || hasSubFilter || data.manufacturer.groups > 0) && (
        <div className="mt-6 flex flex-wrap items-center justify-between gap-3">
          <div className="flex flex-wrap items-center gap-2.5">
            {hasSubFilter && (
              <button
                type="button"
                onClick={() => setFiltersOpen((open) => !open)}
                aria-expanded={filtersOpen}
                aria-controls="manufacturer-subcategories-panel"
                className={`inline-flex min-h-[44px] cursor-pointer items-center gap-2 rounded-lg border px-3.5 py-2 text-sm font-medium transition-colors duration-150 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring ${
                  filtersOpen || selectedSubs.length > 0
                    ? "border-primary/40 bg-accent text-accent-foreground hover:bg-accent/80"
                    : "border-border bg-card text-foreground hover:bg-accent/60"
                }`}
              >
                <SlidersHorizontal className="h-4 w-4 text-primary" aria-hidden="true" />
                <span>Подкатегории</span>
                <span
                  className={`rounded-full px-2 py-0.5 text-xs font-semibold tabular-nums ${
                    selectedSubs.length > 0
                      ? "bg-primary text-primary-foreground"
                      : "bg-muted text-muted-foreground"
                  }`}
                >
                  {selectedSubs.length > 0 ? selectedSubs.length : data.subcategories.length}
                </span>
                <ChevronDown
                  className={`h-4 w-4 text-muted-foreground transition-transform duration-200 ease-out motion-reduce:transition-none ${
                    filtersOpen ? "rotate-180" : ""
                  }`}
                  aria-hidden="true"
                />
              </button>
            )}

            <OnSaleFilterButton active={onSaleOnly} onToggle={toggleOnSale} />

            <MarketFilterMobileButton
              open={mobileMarketsOpen}
              selectedCount={selectedMarkets.length}
              panelId="manufacturer-mobile-markets-panel"
              onToggle={() => setMobileMarketsOpen((open) => !open)}
            />

            <p className="text-sm tabular-nums text-muted-foreground">
              {hasAnyFilter
                ? `Прикажани ${data.total} од ${data.manufacturer.groups} производи`
                : `${data.total} ${data.total === 1 ? "производ" : "производи"}`}
            </p>
          </div>

          {data.total > 0 && (
            <div className="flex flex-wrap items-center gap-3">
              <SortControl
                sortBy={sortBy}
                sortDir={sortDir}
                onSortByChange={handleSortByChange}
                onToggleDir={handleToggleSortDir}
              />
              <PerPageControl
                perPage={perPage}
                onChange={(next) => updateParams({ per_page: String(next), page: "1" })}
              />
            </div>
          )}
        </div>
      )}

      {/* Active subcategory pills when drawer is collapsed */}
      {hasSubFilter && !filtersOpen && activeSubItems.length > 0 && (
        <div
          aria-label="Активни филтри по подкатегорија"
          className="mt-3 flex flex-wrap items-center gap-2"
        >
          {activeSubItems.map((item) => {
            const key = subCategoryKey(item.main_category, item.sub_category);
            return (
              <button
                key={key}
                type="button"
                onClick={() => toggleSubCategory(key)}
                aria-label={`Отстрани филтер ${item.sub_category}`}
                className="inline-flex min-h-[36px] cursor-pointer items-center gap-1.5 rounded-full border border-primary/25 bg-accent px-3 py-1 text-xs font-semibold text-accent-foreground transition-colors duration-150 hover:bg-accent/80 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
              >
                <span>{formatSubLabel(item.main_category, item.sub_category)}</span>
                <span className="tabular-nums opacity-75">({item.count})</span>
                <X className="h-3.5 w-3.5" aria-hidden="true" />
              </button>
            );
          })}
          <button
            type="button"
            onClick={() => setListParam("sub", [])}
            className="inline-flex min-h-[36px] cursor-pointer items-center gap-1 rounded-full px-2.5 py-1 text-xs font-medium text-muted-foreground transition-colors duration-150 hover:bg-accent hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
          >
            Ресетирај сè
          </button>
        </div>
      )}

      {/* Collapsible subcategory filter drawer */}
      {hasSubFilter && data && (
        <div
          id="manufacturer-subcategories-panel"
          aria-hidden={!filtersOpen}
          className={`grid transition-[grid-template-rows,opacity] duration-200 ease-out motion-reduce:transition-none ${
            filtersOpen ? "mt-3 grid-rows-[1fr] opacity-100" : "grid-rows-[0fr] opacity-0"
          }`}
        >
          <div className={`overflow-hidden ${filtersOpen ? "visible" : "invisible"}`}>
            <section
              aria-label="Филтер по подкатегорија"
              className="rounded-xl border border-border bg-card p-4 shadow-sm"
            >
              <div className="mb-3 flex flex-wrap items-center justify-between gap-2">
                <p className="text-xs font-medium text-muted-foreground">
                  Изберете една или повеќе подкатегории за да ги филтрирате производите
                </p>
                {selectedSubs.length > 0 && (
                  <button
                    type="button"
                    onClick={() => setListParam("sub", [])}
                    className="inline-flex cursor-pointer items-center gap-1 rounded-md px-2 py-1 text-xs font-semibold text-primary transition-colors duration-150 hover:bg-accent focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                  >
                    <X className="h-3.5 w-3.5" aria-hidden="true" />
                    <span>Ресетирај ({selectedSubs.length})</span>
                  </button>
                )}
              </div>

              <div className="flex flex-wrap items-center gap-2">
                <button
                  type="button"
                  onClick={() => setListParam("sub", [])}
                  aria-pressed={selectedSubs.length === 0}
                  className={`inline-flex min-h-[36px] cursor-pointer items-center gap-1.5 rounded-full border px-3 py-1 text-sm font-medium transition-colors duration-150 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring ${
                    selectedSubs.length === 0
                      ? "border-transparent bg-primary text-primary-foreground"
                      : "border-border bg-background text-muted-foreground hover:bg-accent hover:text-foreground"
                  }`}
                >
                  <span>Сите</span>
                  <span
                    className={`rounded-full px-1.5 py-0.5 text-xs tabular-nums ${
                      selectedSubs.length === 0
                        ? "bg-primary-foreground/20 text-primary-foreground"
                        : "bg-muted text-muted-foreground"
                    }`}
                  >
                    {data.manufacturer.groups}
                  </span>
                </button>

                {data.subcategories.map((item) => {
                  const key = subCategoryKey(item.main_category, item.sub_category);
                  const active =
                    selectedSubs.includes(key) || selectedSubs.includes(item.sub_category);
                  const label = formatSubLabel(item.main_category, item.sub_category);

                  return (
                    <button
                      key={key}
                      type="button"
                      onClick={() => toggleSubCategory(key)}
                      aria-pressed={active}
                      title={`${item.main_category} / ${item.sub_category}`}
                      className={`inline-flex min-h-[36px] cursor-pointer items-center gap-1.5 rounded-full border px-3 py-1 text-sm font-medium transition-colors duration-150 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring ${
                        active
                          ? "border-transparent bg-primary text-primary-foreground"
                          : "border-border bg-background text-muted-foreground hover:bg-accent hover:text-foreground"
                      }`}
                    >
                      <span>{label}</span>
                      <span
                        className={`rounded-full px-1.5 py-0.5 text-xs tabular-nums ${
                          active
                            ? "bg-primary-foreground/20 text-primary-foreground"
                            : "bg-muted text-muted-foreground"
                        }`}
                      >
                        {item.count}
                      </span>
                    </button>
                  );
                })}
              </div>
            </section>
          </div>
        </div>
      )}
    </CatalogShell>
  );
};

export default ManufacturerView;
