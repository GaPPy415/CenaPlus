import { useEffect, useMemo, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { Link } from "react-router-dom";
import {
  ArrowLeft,
  Boxes,
  ChevronDown,
  RefreshCw,
  SlidersHorizontal,
  Store,
  Tags,
  X,
} from "lucide-react";
import { BrandAvatar } from "@/components/BrandLogo";
import {
  Breadcrumb,
  PerPageControl,
  SortControl,
  ViewModeToggle,
} from "@/components/CatalogControls";
import CatalogShell from "@/components/CatalogShell";
import { MobileFilterButton } from "@/components/MarketFilter";
import { fetchManufacturer } from "@/lib/api";
import {
  DEFAULT_SORT_DIR,
  isSortBy,
  useCatalogSearchParams,
  useViewMode,
} from "@/lib/catalog";
import {
  buildBreadcrumbSchema,
  buildCollectionPageSchema,
  useSeo,
  type SeoConfig,
} from "@/lib/seo";
import { cn, formatDateTime } from "@/lib/utils";

const subKey = (main: string, sub: string) => `${main}::${sub}`;

const ManufacturerView = () => {
  const {
    params,
    setParams,
    page,
    perPage,
    selectedMarkets,
    onSaleOnly,
    sortBy,
    sortDir,
    updateParams,
    setListParam,
    toggleMarket,
    resetMarkets,
    toggleOnSale,
    resetSidebarFilters,
    handleSortByChange,
    handleToggleSortDir,
  } = useCatalogSearchParams({
    defaultSort: "name",
    isValidSort: isSortBy,
    defaultDirs: DEFAULT_SORT_DIR,
  });

  const [filtersOpen, setFiltersOpen] = useState(false);
  const [mobileFiltersOpen, setMobileFiltersOpen] = useState(false);
  const [viewMode, setViewMode] = useViewMode();
  const name = params.get("manufacturer_name") ?? "";
  const selectedSubs = params.getAll("sub").filter(Boolean);

  useEffect(() => {
    setFiltersOpen(false);
    setMobileFiltersOpen(false);
  }, [name]);

  const toggleSubCategory = (key: string) =>
    setListParam(
      "sub",
      selectedSubs.includes(key)
        ? selectedSubs.filter((i) => i !== key)
        : [...selectedSubs, key],
    );

  const resetAllFilters = () => {
    const next = new URLSearchParams(params);
    next.delete("sub");
    next.delete("market");
    next.delete("on_sale");
    next.set("page", "1");
    setParams(next);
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
        sortDir,
      ),
    enabled: Boolean(name),
    retry: 1,
    placeholderData: (prev, prevQuery) =>
      prevQuery?.queryKey?.[1] === name ? prev : undefined,
  });

  const seoConfig = useMemo<SeoConfig>(() => {
    if (!name)
      return {
        title: "Недостасува производител | CenaPlus",
        description:
          "Страницата бара валиден производител за приказ на производи и цени.",
        canonicalPath: "/manufacturer",
        robots: "noindex, follow",
      };
    if (isError)
      return {
        title: "Производителот не е пронајден | CenaPlus",
        description:
          "Бараниот производител моментално не е достапен на CenaPlus.",
        canonicalPath: `/manufacturer?manufacturer_name=${encodeURIComponent(name)}`,
        robots: "noindex, follow",
      };
    if (!data)
      return {
        title: `${name} — производи и цени во маркети | CenaPlus`,
        description: `Спореди цени за производи од ${name} во македонските маркети на CenaPlus.`,
        canonicalPath: `/manufacturer?manufacturer_name=${encodeURIComponent(name)}`,
      };
    const { manufacturer: m } = data;
    const canonicalPath = `/manufacturer?manufacturer_name=${encodeURIComponent(m.name)}`;
    const description = `Спореди цени за ${m.groups} ${m.groups === 1 ? "производ" : "производи"} од ${m.display_name} низ ${m.categories} ${m.categories === 1 ? "категорија" : "категории"} во ${m.markets} ${m.markets === 1 ? "македонски маркет" : "македонски маркети"} на CenaPlus.`;
    return {
      title: `${m.display_name} — производи и цени во маркети | CenaPlus`,
      description,
      canonicalPath,
      jsonLd: [
        buildBreadcrumbSchema([
          { name: "Дома", path: "/" },
          { name: m.display_name, path: canonicalPath },
        ]),
        buildCollectionPageSchema({
          name: m.display_name,
          description,
          path: canonicalPath,
          numberOfItems: m.groups,
        }),
      ],
    };
  }, [data, isError, name]);

  useSeo(seoConfig);

  const duplicateSubNames = useMemo(() => {
    const counts = new Map<string, number>();
    for (const i of data?.subcategories ?? [])
      counts.set(i.sub_category, (counts.get(i.sub_category) ?? 0) + 1);
    return new Set(
      Array.from(counts.entries())
        .filter(([, c]) => c > 1)
        .map(([s]) => s),
    );
  }, [data?.subcategories]);

  const activeSubItems = useMemo(() => {
    if (!data || selectedSubs.length === 0) return [];
    return data.subcategories.filter(
      (i) =>
        selectedSubs.includes(subKey(i.main_category, i.sub_category)) ||
        selectedSubs.includes(i.sub_category),
    );
  }, [data, selectedSubs]);

  const formatSubLabel = (main: string, sub: string) =>
    duplicateSubNames.has(sub) ? `${sub} (${main})` : sub;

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
            <ArrowLeft className="h-4 w-4" aria-hidden="true" /> Сите
            производители
          </Link>
        </div>
      </main>
    );
  }

  const brandLabel = data?.manufacturer.display_name ?? name;
  const hasSubFilter = Boolean(data && data.subcategories.length > 1);
  const hasAnyFilter =
    onSaleOnly || selectedMarkets.length > 0 || selectedSubs.length > 0;
  const filterKey = `${name}|${page}|${perPage}|${selectedSubs.join(",")}|${selectedMarkets.join(",")}|${onSaleOnly ? "sale" : "all"}|${sortBy}:${sortDir}`;
  const totalPages = data ? Math.ceil(data.total / data.per_page) : 0;

  const statCards = data
    ? [
        { icon: Boxes, label: "Производи", value: data.manufacturer.groups },
        { icon: Tags, label: "Категории", value: data.manufacturer.categories },
        { icon: Store, label: "Продавници", value: data.manufacturer.markets },
        {
          icon: RefreshCw,
          label: "Последно ажурирање",
          value: formatDateTime(data.manufacturer.last_updated) ?? "—",
          small: true,
        },
      ]
    : [];

  const mobileSubExtra =
    hasSubFilter && data ? (
      <div>
        <div className="mb-2.5 flex items-center justify-between gap-2">
          <span className="flex items-center gap-1.5 font-heading text-sm font-bold text-foreground">
            <Tags className="h-4 w-4 text-primary" aria-hidden="true" />
            <span>Подкатегории</span>
          </span>
          {selectedSubs.length > 0 && (
            <span className="rounded-full bg-primary px-2 py-0.5 text-[11px] font-bold tabular-nums text-primary-foreground">
              {selectedSubs.length}
            </span>
          )}
        </div>
        <div className="flex flex-wrap gap-2">
          {data.subcategories.map((i) => {
            const key = subKey(i.main_category, i.sub_category);
            const active =
              selectedSubs.includes(key) ||
              selectedSubs.includes(i.sub_category);
            return (
              <button
                key={key}
                type="button"
                onClick={() => toggleSubCategory(key)}
                aria-pressed={active}
                className={cn(
                  "inline-flex min-h-[36px] cursor-pointer items-center gap-1.5 rounded-full border px-3 py-1 text-sm font-medium transition-colors duration-150 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring",
                  active
                    ? "border-transparent bg-primary text-primary-foreground"
                    : "border-border bg-background text-foreground/80 hover:bg-accent hover:text-foreground",
                )}
              >
                <span>{formatSubLabel(i.main_category, i.sub_category)}</span>
                <span
                  className={cn(
                    "rounded-full px-1.5 py-0.5 text-xs tabular-nums",
                    active
                      ? "bg-primary-foreground/20 text-primary-foreground"
                      : "bg-muted text-muted-foreground",
                  )}
                >
                  {i.count}
                </span>
              </button>
            );
          })}
        </div>
      </div>
    ) : undefined;

  return (
    <CatalogShell
      selectedMarkets={selectedMarkets}
      onToggleMarket={toggleMarket}
      onResetMarkets={resetMarkets}
      onSaleOnly={onSaleOnly}
      onToggleOnSale={toggleOnSale}
      onResetSidebarFilters={resetSidebarFilters}
      mobileFiltersOpen={mobileFiltersOpen}
      onMobileFiltersOpenChange={setMobileFiltersOpen}
      mobileFilterExtra={mobileSubExtra}
      mobileFilterExtraCount={selectedSubs.length}
      pillsClassName="mt-3"
      view={viewMode}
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
      <Breadcrumb
        items={[
          { label: "Дома", to: "/" },
          { label: "Производители", to: "/manufacturers" },
          { label: brandLabel },
        ]}
      />

      <header className="rounded-2xl border border-border bg-card p-5 shadow-sm sm:p-6">
        <div className="flex items-start gap-4">
          <BrandAvatar
            logo={data?.manufacturer.logo}
            name={brandLabel}
            size="lg"
          />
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
              Споредба на цени за сите производи од овој бренд низ македонските
              маркети
            </p>
          </div>
        </div>
        {data ? (
          <dl className="mt-4 grid grid-cols-2 gap-2 sm:mt-5 sm:grid-cols-4 sm:gap-3">
            {statCards.map(({ icon: Icon, label, value, small }) => (
              <div
                key={label}
                className="rounded-xl border border-border bg-background/70 p-2.5 sm:p-3.5"
              >
                <dt className="flex items-center gap-1.5 text-xs font-medium text-muted-foreground">
                  <Icon
                    className="h-3.5 w-3.5 text-primary"
                    aria-hidden="true"
                  />
                  <span>{label}</span>
                </dt>
                <dd
                  className={cn(
                    "mt-1 font-bold tabular-nums text-foreground",
                    small ? "text-base sm:text-lg" : "text-lg sm:text-xl",
                  )}
                >
                  {value}
                </dd>
              </div>
            ))}
          </dl>
        ) : isLoading ? (
          <div
            className="mt-4 grid grid-cols-2 gap-2 sm:mt-5 sm:grid-cols-4 sm:gap-3"
            aria-hidden="true"
          >
            {[0, 1, 2, 3].map((i) => (
              <div
                key={i}
                className="space-y-2 rounded-xl border border-border bg-background/70 p-2.5 sm:p-3.5"
              >
                <div className="h-3.5 w-20 animate-pulse rounded bg-muted" />
                <div className="h-6 w-12 animate-pulse rounded bg-muted" />
              </div>
            ))}
          </div>
        ) : null}
      </header>

      {data &&
        (data.total > 0 ||
          hasAnyFilter ||
          hasSubFilter ||
          data.manufacturer.groups > 0) && (
          <div className="mt-6 flex flex-wrap items-center justify-between gap-3">
            <div className="flex flex-wrap items-center gap-2.5">
              {hasSubFilter && (
                <button
                  type="button"
                  onClick={() => setFiltersOpen((o) => !o)}
                  aria-expanded={filtersOpen}
                  aria-controls="manufacturer-subcategories-panel"
                  className={cn(
                    "hidden min-h-[40px] cursor-pointer items-center gap-2 rounded-lg border px-3.5 py-2 text-sm font-medium transition-colors duration-150 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring lg:inline-flex",
                    filtersOpen || selectedSubs.length > 0
                      ? "border-primary/40 bg-accent text-accent-foreground hover:bg-accent/80"
                      : "border-border bg-card text-foreground hover:bg-accent/60",
                  )}
                >
                  <SlidersHorizontal
                    className="h-4 w-4 text-primary"
                    aria-hidden="true"
                  />
                  <span>Подкатегории</span>
                  <span
                    className={cn(
                      "rounded-full px-2 py-0.5 text-xs font-semibold tabular-nums",
                      selectedSubs.length > 0
                        ? "bg-primary text-primary-foreground"
                        : "bg-muted text-muted-foreground",
                    )}
                  >
                    {selectedSubs.length > 0
                      ? selectedSubs.length
                      : data.subcategories.length}
                  </span>
                  <ChevronDown
                    className={cn(
                      "h-4 w-4 text-muted-foreground transition-transform duration-200 ease-out motion-reduce:transition-none",
                      filtersOpen && "rotate-180",
                    )}
                    aria-hidden="true"
                  />
                </button>
              )}
              <MobileFilterButton
                activeCount={
                  selectedMarkets.length +
                  (onSaleOnly ? 1 : 0) +
                  selectedSubs.length
                }
                onClick={() => setMobileFiltersOpen(true)}
              />
              <p className="text-sm tabular-nums text-muted-foreground">
                {hasAnyFilter
                  ? `Прикажани ${data.total} од ${data.manufacturer.groups} производи`
                  : `${data.total} ${data.total === 1 ? "производ" : "производи"}`}
              </p>
            </div>
            {data.total > 0 && (
              <div className="flex flex-wrap items-center gap-2 sm:gap-3">
                <SortControl
                  sortBy={sortBy}
                  sortDir={sortDir}
                  onSortByChange={handleSortByChange}
                  onToggleDir={handleToggleSortDir}
                />
                <ViewModeToggle viewMode={viewMode} onChange={setViewMode} />
                <div className="hidden sm:flex">
                  <PerPageControl
                    perPage={perPage}
                    onChange={(next) =>
                      updateParams({
                        per_page: next === 24 ? null : String(next),
                        page: "1",
                      })
                    }
                  />
                </div>
              </div>
            )}
          </div>
        )}

      {hasSubFilter && !filtersOpen && activeSubItems.length > 0 && (
        <div
          aria-label="Активни филтри по подкатегорија"
          className="mt-3 flex flex-wrap items-center gap-2"
        >
          {activeSubItems.map((item) => {
            const key = subKey(item.main_category, item.sub_category);
            return (
              <button
                key={key}
                type="button"
                onClick={() => toggleSubCategory(key)}
                aria-label={`Отстрани филтер ${item.sub_category}`}
                className="inline-flex min-h-[36px] cursor-pointer items-center gap-1.5 rounded-full border border-primary/25 bg-accent px-3 py-1 text-xs font-semibold text-accent-foreground transition-colors duration-150 hover:bg-accent/80 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
              >
                <span>
                  {formatSubLabel(item.main_category, item.sub_category)}
                </span>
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

      {hasSubFilter && data && (
        <div
          id="manufacturer-subcategories-panel"
          aria-hidden={!filtersOpen}
          className={cn(
            "grid transition-[grid-template-rows,opacity] duration-200 ease-out motion-reduce:transition-none",
            filtersOpen
              ? "mt-3 grid-rows-[1fr] opacity-100"
              : "grid-rows-[0fr] opacity-0",
          )}
        >
          <div
            className={cn(
              "overflow-hidden",
              filtersOpen ? "visible" : "invisible",
            )}
          >
            <section
              aria-label="Филтер по подкатегорија"
              className="rounded-xl border border-border bg-card p-4 shadow-sm"
            >
              <div className="mb-3 flex flex-wrap items-center justify-between gap-2">
                <p className="text-xs font-medium text-muted-foreground">
                  Изберете една или повеќе подкатегории за да ги филтрирате
                  производите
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
                {[
                  {
                    key: "__all__",
                    label: "Сите",
                    count: data.manufacturer.groups,
                    active: selectedSubs.length === 0,
                    onClick: () => setListParam("sub", []),
                    title: undefined,
                  },
                  ...data.subcategories.map((i) => {
                    const key = subKey(i.main_category, i.sub_category);
                    return {
                      key,
                      label: formatSubLabel(i.main_category, i.sub_category),
                      count: i.count,
                      active:
                        selectedSubs.includes(key) ||
                        selectedSubs.includes(i.sub_category),
                      onClick: () => toggleSubCategory(key),
                      title: `${i.main_category} / ${i.sub_category}`,
                    };
                  }),
                ].map((b) => (
                  <button
                    key={b.key}
                    type="button"
                    onClick={b.onClick}
                    aria-pressed={b.active}
                    title={b.title}
                    className={cn(
                      "inline-flex min-h-[36px] cursor-pointer items-center gap-1.5 rounded-full border px-3 py-1 text-sm font-medium transition-colors duration-150 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring",
                      b.active
                        ? "border-transparent bg-primary text-primary-foreground"
                        : "border-border bg-background text-muted-foreground hover:bg-accent hover:text-foreground",
                    )}
                  >
                    <span>{b.label}</span>
                    <span
                      className={cn(
                        "rounded-full px-1.5 py-0.5 text-xs tabular-nums",
                        b.active
                          ? "bg-primary-foreground/20 text-primary-foreground"
                          : "bg-muted text-muted-foreground",
                      )}
                    >
                      {b.count}
                    </span>
                  </button>
                ))}
              </div>
            </section>
          </div>
        </div>
      )}
    </CatalogShell>
  );
};

export default ManufacturerView;
