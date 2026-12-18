import { useEffect, useMemo, useRef, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { Package } from "lucide-react";
import { fetchProducts } from "@/lib/api";
import { CATEGORIES } from "@/lib/categories";
import { CATEGORY_META } from "@/lib/categoryMeta";
import {
  DEFAULT_SORT_DIR,
  isSortBy,
  useCatalogSearchParams,
  useViewMode,
} from "@/lib/catalog";
import {
  buildBreadcrumbSchema,
  buildCollectionPageSchema,
  categoryPath,
  useSeo,
} from "@/lib/seo";
import { cn } from "@/lib/utils";
import {
  Breadcrumb,
  PerPageControl,
  SortControl,
  ViewModeToggle,
} from "@/components/CatalogControls";
import CatalogShell from "@/components/CatalogShell";
import { MobileFilterButton } from "@/components/MarketFilter";

const pillBase =
  "inline-flex shrink-0 cursor-pointer items-center gap-1.5 rounded-full border px-3.5 py-1.5 text-sm font-medium transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring";

const SubCategoryView = ({
  mainCategory,
  subCategory,
}: {
  mainCategory: string;
  subCategory: string | null;
}) => {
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
    preserve: { category: mainCategory, sub: subCategory },
  });

  const [mobileFiltersOpen, setMobileFiltersOpen] = useState(false);
  const [viewMode, setViewMode] = useViewMode();
  const prevMainRef = useRef(mainCategory);

  useEffect(() => {
    if (prevMainRef.current !== mainCategory) {
      prevMainRef.current = mainCategory;
      setMobileFiltersOpen(false);
    }
  }, [mainCategory]);

  const selectSubCategory = (nextSub: string | null) => {
    if (nextSub === subCategory) return;
    const next = new URLSearchParams(params);
    next.set("category", mainCategory);
    if (nextSub) next.set("sub", nextSub);
    else next.delete("sub");
    next.delete("page");
    setParams(next);
  };

  const { data, isLoading, isError, isPlaceholderData, refetch } = useQuery({
    queryKey: [
      "products",
      mainCategory,
      subCategory ?? "__all__",
      page,
      perPage,
      selectedMarkets,
      onSaleOnly,
      sortBy,
      sortDir,
    ],
    queryFn: () =>
      fetchProducts(
        mainCategory,
        subCategory,
        page,
        perPage,
        selectedMarkets,
        onSaleOnly,
        sortBy,
        sortDir,
      ),
    placeholderData: (prev, prevQuery) =>
      prevQuery?.queryKey?.[1] === mainCategory ? prev : undefined,
  });

  const canonicalPath = categoryPath(mainCategory, subCategory ?? undefined);
  const seoTitle = subCategory
    ? `${subCategory} — ${mainCategory} | CenaPlus`
    : `${mainCategory} — Споредба на цени | CenaPlus`;
  const seoDescription = useMemo(() => {
    const countPart = data ? `${data.total} производи` : "производи";
    return subCategory
      ? `Спореди цени за ${countPart} во ${subCategory} (${mainCategory}) низ 12 македонски маркети. Најди најевтини понуди и акции на CenaPlus.`
      : `Спореди цени за ${countPart} во категоријата ${mainCategory} низ 12 македонски маркети. Најди најевтини понуди и акции на CenaPlus.`;
  }, [data, mainCategory, subCategory]);

  const seoJsonLd = useMemo(() => {
    const crumbs = subCategory
      ? [
          { name: "Дома", path: "/" },
          { name: mainCategory, path: categoryPath(mainCategory) },
          { name: subCategory, path: canonicalPath },
        ]
      : [
          { name: "Дома", path: "/" },
          { name: mainCategory, path: canonicalPath },
        ];
    return [
      buildBreadcrumbSchema(crumbs),
      buildCollectionPageSchema({
        name: subCategory ?? mainCategory,
        description: seoDescription,
        path: canonicalPath,
        numberOfItems: data?.total,
      }),
    ];
  }, [canonicalPath, data?.total, mainCategory, seoDescription, subCategory]);

  useSeo({
    title: seoTitle,
    description: seoDescription,
    canonicalPath,
    jsonLd: seoJsonLd,
  });

  const subCountMap = useMemo(
    () =>
      new Map(
        (data?.subcategories ?? []).map((i) => [i.sub_category, i.count]),
      ),
    [data?.subcategories],
  );
  const knownSubs = CATEGORIES[mainCategory] ?? [];
  const filterKey = `${mainCategory}|${subCategory ?? "__all__"}|${page}|${perPage}|${selectedMarkets.join(",")}|${onSaleOnly ? "sale" : "all"}|${sortBy}:${sortDir}`;
  const totalPages = data ? Math.ceil(data.total / data.per_page) : 0;
  const hasFilters = onSaleOnly || selectedMarkets.length > 0;
  const meta = CATEGORY_META[mainCategory];
  const CategoryIcon = meta?.icon ?? Package;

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
      view={viewMode}
      items={data?.data}
      isLoading={isLoading}
      isError={isError}
      isPlaceholderData={isPlaceholderData}
      filterKey={filterKey}
      page={page}
      totalPages={totalPages}
      onPageChange={(next) =>
        updateParams({ page: next > 1 ? String(next) : null }, true)
      }
      emptyMessage={
        onSaleOnly
          ? "Моментално нема производи на акција за избраните филтри."
          : subCategory
            ? "Нема производи за избраните продавници во оваа подкатегорија."
            : "Нема производи за избраните продавници во оваа категорија."
      }
      onResetAllFilters={hasFilters ? resetSidebarFilters : undefined}
      onRetry={() => refetch()}
    >
      <Breadcrumb
        items={
          subCategory
            ? [
                { label: "Дома", to: "/" },
                { label: mainCategory, onClick: () => selectSubCategory(null) },
                { label: subCategory },
              ]
            : [{ label: "Дома", to: "/" }, { label: mainCategory }]
        }
      />

      <div className="mb-5 flex flex-wrap items-end justify-between gap-4">
        <div className="flex min-w-0 items-center gap-3.5">
          <span
            className={cn(
              "inline-flex h-12 w-12 shrink-0 items-center justify-center rounded-xl shadow-sm",
              meta?.tint ?? "bg-accent text-accent-foreground",
            )}
            aria-hidden="true"
          >
            <CategoryIcon className="h-6 w-6" />
          </span>
          <div className="min-w-0">
            <h1 className="font-heading text-2xl font-extrabold leading-tight text-foreground sm:text-3xl">
              {subCategory ?? mainCategory}
            </h1>
            <p className="mt-1 min-h-[20px] text-sm tabular-nums text-muted-foreground">
              {data ? `${data.total} производи` : ""}
            </p>
          </div>
        </div>
        <div className="flex flex-wrap items-center gap-2 sm:gap-3">
          <MobileFilterButton
            activeCount={selectedMarkets.length + (onSaleOnly ? 1 : 0)}
            onClick={() => setMobileFiltersOpen(true)}
          />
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
                  page: null,
                })
              }
            />
          </div>
        </div>
      </div>

      {knownSubs.length > 0 && (
        <div
          role="tablist"
          aria-label="Подкатегории"
          className="no-scrollbar -mx-3 mb-5 flex flex-nowrap gap-2 overflow-x-auto px-3 pb-1 sm:mx-0 sm:mb-6 sm:flex-wrap sm:px-0 sm:pb-0"
        >
          {([null, ...knownSubs] as Array<string | null>).map((sub) => {
            const active = subCategory === sub;
            const count = data
              ? sub === null
                ? data.category_total
                : (subCountMap.get(sub) ?? 0)
              : undefined;
            return (
              <button
                key={sub ?? "__all__"}
                type="button"
                role="tab"
                aria-selected={active}
                onClick={() => selectSubCategory(sub)}
                className={cn(
                  pillBase,
                  active
                    ? "border-primary bg-primary text-primary-foreground shadow-sm"
                    : "border-border bg-card text-foreground hover:border-primary/40 hover:bg-accent/60 hover:text-accent-foreground",
                  !active && count === 0 && "opacity-60",
                )}
              >
                <span>{sub ?? "Сите"}</span>
                {count !== undefined && (
                  <span
                    className={cn(
                      "rounded-full px-1.5 py-0.5 text-xs font-semibold tabular-nums leading-none",
                      active
                        ? "bg-primary-foreground/20 text-primary-foreground"
                        : "bg-muted text-muted-foreground",
                    )}
                  >
                    {count}
                  </span>
                )}
              </button>
            );
          })}
        </div>
      )}
    </CatalogShell>
  );
};

export default SubCategoryView;
