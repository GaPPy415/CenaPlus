import { useQuery } from "@tanstack/react-query";
import { useEffect, useMemo, useRef, useState } from "react";
import { Link, useSearchParams } from "react-router-dom";
import { ChevronRight, Package } from "lucide-react";
import { fetchProducts, type SortBy, type SortDir } from "@/lib/api";
import { CATEGORIES } from "@/lib/categories";
import { CATEGORY_META } from "@/lib/categoryMeta";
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
  categoryPath,
  useSeo,
} from "@/lib/seo";
import { PerPageControl, SortControl } from "@/components/CatalogControls";
import CatalogShell from "@/components/CatalogShell";
import { MarketFilterMobileButton, OnSaleFilterButton } from "@/components/MarketFilter";

interface Props {
  mainCategory: string;
  subCategory: string | null;
}

const SubCategoryView = ({ mainCategory, subCategory }: Props) => {
  const [searchParams, setSearchParams] = useSearchParams();
  const [mobileFiltersOpen, setMobileFiltersOpen] = useState(false);
  const prevMainCategoryRef = useRef(mainCategory);

  const page = Math.max(1, parseInt(searchParams.get("page") ?? "1", 10) || 1);
  const perPageParam = parseInt(searchParams.get("per_page") ?? "24", 10);
  const perPage: PerPageOption = (PER_PAGE_OPTIONS as readonly number[]).includes(perPageParam)
    ? (perPageParam as PerPageOption)
    : 24;
  const selectedMarkets = searchParams.getAll("market").filter(Boolean);
  const onSaleOnly = searchParams.get("on_sale") === "1";

  const rawSort = searchParams.get("sort");
  const sortBy: SortBy = isSortBy(rawSort) ? rawSort : "name";
  const rawOrder = searchParams.get("order");
  const sortDir: SortDir = isSortDir(rawOrder) ? rawOrder : DEFAULT_SORT_DIR[sortBy];

  // Close mobile filter drawer when switching main categories; preserve URL params on initial mount.
  useEffect(() => {
    if (prevMainCategoryRef.current !== mainCategory) {
      prevMainCategoryRef.current = mainCategory;
      setMobileFiltersOpen(false);
    }
  }, [mainCategory]);

  const updateParams = (patch: Record<string, string | null>, scrollToTop = false) => {
    const next = new URLSearchParams(searchParams);
    next.set("category", mainCategory);
    if (subCategory) next.set("sub", subCategory);
    else next.delete("sub");

    Object.entries(patch).forEach(([key, value]) => {
      if (value === null) next.delete(key);
      else next.set(key, value);
    });
    setSearchParams(next);
    if (scrollToTop) window.scrollTo({ top: 0 });
  };

  const setListParam = (key: string, values: string[]) => {
    const next = new URLSearchParams(searchParams);
    next.set("category", mainCategory);
    if (subCategory) next.set("sub", subCategory);
    else next.delete("sub");
    next.delete(key);
    values.forEach((v) => next.append(key, v));
    next.delete("page");
    setSearchParams(next);
  };

  const selectSubCategory = (nextSub: string | null) => {
    if (nextSub === subCategory) return;
    const next = new URLSearchParams(searchParams);
    next.set("category", mainCategory);
    if (nextSub) next.set("sub", nextSub);
    else next.delete("sub");
    next.delete("page");
    setSearchParams(next);
  };

  const toggleMarket = (key: string) => {
    const nextMarkets = selectedMarkets.includes(key)
      ? selectedMarkets.filter((m) => m !== key)
      : [...selectedMarkets, key];
    setListParam("market", nextMarkets);
  };

  const resetMarkets = () => {
    setListParam("market", []);
  };

  const toggleOnSale = () => {
    updateParams({ on_sale: onSaleOnly ? null : "1", page: null });
  };

  const resetAllFilters = () => {
    const next = new URLSearchParams(searchParams);
    next.set("category", mainCategory);
    if (subCategory) next.set("sub", subCategory);
    else next.delete("sub");
    next.delete("market");
    next.delete("on_sale");
    next.delete("page");
    setSearchParams(next);
  };

  const handleSortByChange = (nextSort: SortBy) => {
    updateParams({ sort: nextSort, order: DEFAULT_SORT_DIR[nextSort], page: null });
  };

  const handleToggleSortDir = () => {
    updateParams({ sort: sortBy, order: sortDir === "asc" ? "desc" : "asc", page: null });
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
        sortDir
      ),
    placeholderData: (previousData, previousQuery) =>
      previousQuery?.queryKey?.[1] === mainCategory ? previousData : undefined,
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
    const breadcrumbItems = subCategory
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
      buildBreadcrumbSchema(breadcrumbItems),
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

  const subCountMap = useMemo(() => {
    const map = new Map<string, number>();
    for (const item of data?.subcategories ?? []) {
      map.set(item.sub_category, item.count);
    }
    return map;
  }, [data?.subcategories]);

  const knownSubcategories = CATEGORIES[mainCategory] ?? [];
  const filterKey = `${mainCategory}|${subCategory ?? "__all__"}|${page}|${perPage}|${selectedMarkets.join(",")}|${onSaleOnly ? "sale" : "all"}|${sortBy}:${sortDir}`;
  const totalPages = data ? Math.ceil(data.total / data.per_page) : 0;
  const hasFilters = onSaleOnly || selectedMarkets.length > 0;

  const categoryMeta = CATEGORY_META[mainCategory];
  const CategoryIcon = categoryMeta?.icon ?? Package;
  const iconTint = categoryMeta?.tint ?? "bg-accent text-accent-foreground";

  return (
    <CatalogShell
      selectedMarkets={selectedMarkets}
      onToggleMarket={toggleMarket}
      onResetMarkets={resetMarkets}
      onSaleOnly={onSaleOnly}
      onToggleOnSale={toggleOnSale}
      onResetSidebarFilters={resetAllFilters}
      mobileMarketsOpen={mobileFiltersOpen}
      mobilePanelId="subcat-mobile-markets-panel"
      items={data?.data}
      isLoading={isLoading}
      isError={isError}
      isPlaceholderData={isPlaceholderData}
      filterKey={filterKey}
      page={page}
      totalPages={totalPages}
      onPageChange={(next) => updateParams({ page: next > 1 ? String(next) : null }, true)}
      emptyMessage={
        onSaleOnly
          ? "Моментално нема производи на акција за избраните филтри."
          : subCategory
            ? "Нема производи за избраните продавници во оваа подкатегорија."
            : "Нема производи за избраните продавници во оваа категорија."
      }
      onResetAllFilters={hasFilters ? resetAllFilters : undefined}
      onRetry={() => refetch()}
    >
      {/* Breadcrumb */}
      <nav
        aria-label="Патека"
        className="mb-4 flex flex-wrap items-center gap-1 text-sm text-muted-foreground"
      >
        <Link
          to="/"
          className="rounded-sm transition-colors hover:text-primary hover:underline focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
        >
          Дома
        </Link>
        <ChevronRight className="h-3.5 w-3.5 shrink-0 text-muted-foreground/60" aria-hidden="true" />
        {subCategory ? (
          <>
            <button
              type="button"
              onClick={() => selectSubCategory(null)}
              className="cursor-pointer rounded-sm transition-colors hover:text-primary hover:underline focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
            >
              {mainCategory}
            </button>
            <ChevronRight
              className="h-3.5 w-3.5 shrink-0 text-muted-foreground/60"
              aria-hidden="true"
            />
            <span className="font-medium text-foreground">{subCategory}</span>
          </>
        ) : (
          <span className="font-medium text-foreground">{mainCategory}</span>
        )}
      </nav>

      {/* Header + toolbar */}
      <div className="mb-5 flex flex-wrap items-end justify-between gap-4">
        <div className="flex min-w-0 items-center gap-3.5">
          <span
            className={`inline-flex h-12 w-12 shrink-0 items-center justify-center rounded-xl shadow-sm ${iconTint}`}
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

        <div className="flex flex-wrap items-center gap-2.5 sm:gap-3">
          <OnSaleFilterButton active={onSaleOnly} onToggle={toggleOnSale} />
          <MarketFilterMobileButton
            open={mobileFiltersOpen}
            selectedCount={selectedMarkets.length}
            panelId="subcat-mobile-markets-panel"
            onToggle={() => setMobileFiltersOpen((open) => !open)}
          />
          <SortControl
            sortBy={sortBy}
            sortDir={sortDir}
            onSortByChange={handleSortByChange}
            onToggleDir={handleToggleSortDir}
          />
          <PerPageControl
            perPage={perPage}
            onChange={(next) =>
              updateParams({ per_page: next === 24 ? null : String(next), page: null })
            }
          />
        </div>
      </div>

      {/* Subcategory pill bar */}
      {knownSubcategories.length > 0 && (
        <div
          role="tablist"
          aria-label="Подкатегории"
          className="mb-6 flex flex-wrap gap-2"
        >
          <button
            type="button"
            role="tab"
            aria-selected={subCategory === null}
            onClick={() => selectSubCategory(null)}
            className={`inline-flex cursor-pointer items-center gap-1.5 rounded-full border px-3.5 py-1.5 text-sm font-medium transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring ${
              subCategory === null
                ? "border-primary bg-primary text-primary-foreground shadow-sm"
                : "border-border bg-card text-foreground hover:border-primary/40 hover:bg-accent/60 hover:text-accent-foreground"
            }`}
          >
            <span>Сите</span>
            {data && (
              <span
                className={`rounded-full px-1.5 py-0.5 text-xs font-semibold tabular-nums leading-none ${
                  subCategory === null
                    ? "bg-primary-foreground/20 text-primary-foreground"
                    : "bg-muted text-muted-foreground"
                }`}
              >
                {data.category_total}
              </span>
            )}
          </button>

          {knownSubcategories.map((sub) => {
            const active = subCategory === sub;
            const count = data ? (subCountMap.get(sub) ?? 0) : undefined;
            const isEmpty = count === 0;
            return (
              <button
                key={sub}
                type="button"
                role="tab"
                aria-selected={active}
                onClick={() => selectSubCategory(sub)}
                className={`inline-flex cursor-pointer items-center gap-1.5 rounded-full border px-3.5 py-1.5 text-sm font-medium transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring ${
                  active
                    ? "border-primary bg-primary text-primary-foreground shadow-sm"
                    : `border-border bg-card text-foreground hover:border-primary/40 hover:bg-accent/60 hover:text-accent-foreground${
                        isEmpty ? " opacity-60" : ""
                      }`
                }`}
              >
                <span>{sub}</span>
                {count !== undefined && (
                  <span
                    className={`rounded-full px-1.5 py-0.5 text-xs font-semibold tabular-nums leading-none ${
                      active
                        ? "bg-primary-foreground/20 text-primary-foreground"
                        : "bg-muted text-muted-foreground"
                    }`}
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
