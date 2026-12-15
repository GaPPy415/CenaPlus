import { useSearchParams } from "react-router-dom";
import type { SearchSortBy, SortBy, SortDir } from "@/lib/api";

export const PER_PAGE_OPTIONS = [12, 24, 36] as const;
export type PerPageOption = (typeof PER_PAGE_OPTIONS)[number];

export const SORT_OPTIONS: ReadonlyArray<{ value: SortBy; label: string }> = [
  { value: "name", label: "Име" },
  { value: "price", label: "Цена" },
  { value: "discount", label: "Попуст - %" },
  { value: "discount_amount", label: "Попуст - ден." },
  { value: "markets", label: "Достапност" },
];
export const SEARCH_SORT_OPTIONS: ReadonlyArray<{
  value: SearchSortBy;
  label: string;
}> = [{ value: "relevance", label: "Релевантност" }, ...SORT_OPTIONS];

export const DEFAULT_SORT_DIR: Record<SortBy, SortDir> = {
  name: "asc",
  price: "asc",
  discount: "desc",
  discount_amount: "desc",
  markets: "desc",
};
export const DEFAULT_SEARCH_SORT_DIR: Record<SearchSortBy, SortDir> = {
  relevance: "desc",
  ...DEFAULT_SORT_DIR,
};

export const SORT_DIR_LABELS: Record<SortBy, { asc: string; desc: string }> = {
  name: { asc: "А → Ш (растечки)", desc: "Ш → А (опаѓачки)" },
  price: { asc: "Најевтини прво (растечки)", desc: "Најскапи прво (опаѓачки)" },
  discount: {
    asc: "Најмал попуст (%) прво (растечки)",
    desc: "Најголем попуст (%) прво (опаѓачки)",
  },
  discount_amount: {
    asc: "Најмал попуст (ден.) прво (растечки)",
    desc: "Најголем попуст (ден.) прво (опаѓачки)",
  },
  markets: {
    asc: "Најмалку продавници (растечки)",
    desc: "Најмногу продавници (опаѓачки)",
  },
};
export const SEARCH_SORT_DIR_LABELS: Record<
  SearchSortBy,
  { asc: string; desc: string }
> = {
  relevance: {
    asc: "Најмала релевантност (растечки)",
    desc: "Најрелевантни прво (опаѓачки)",
  },
  ...SORT_DIR_LABELS,
};

export const isSortBy = (v: string | null): v is SortBy =>
  v === "name" ||
  v === "price" ||
  v === "discount" ||
  v === "discount_amount" ||
  v === "markets";
export const isSearchSortBy = (v: string | null): v is SearchSortBy =>
  v === "relevance" || isSortBy(v);
export const isSortDir = (v: string | null): v is SortDir =>
  v === "asc" || v === "desc";

export function useCatalogSearchParams<T extends SearchSortBy = SortBy>(opts: {
  defaultSort: T;
  isValidSort: (v: string | null) => v is T;
  defaultDirs: Record<T, SortDir>;
  preserve?: Record<string, string | null>;
}) {
  const [params, setParams] = useSearchParams();
  const page = Math.max(1, parseInt(params.get("page") ?? "1", 10) || 1);
  const perPageRaw = parseInt(params.get("per_page") ?? "24", 10);
  const perPage: PerPageOption = (
    PER_PAGE_OPTIONS as readonly number[]
  ).includes(perPageRaw)
    ? (perPageRaw as PerPageOption)
    : 24;
  const selectedMarkets = params.getAll("market").filter(Boolean);
  const onSaleOnly = params.get("on_sale") === "1";
  const rawSort = params.get("sort");
  const sortBy: T = opts.isValidSort(rawSort) ? rawSort : opts.defaultSort;
  const rawOrder = params.get("order");
  const sortDir: SortDir = isSortDir(rawOrder)
    ? rawOrder
    : opts.defaultDirs[sortBy];

  const applyPatch = (
    next: URLSearchParams,
    patch: Record<string, string | null>,
  ) => {
    for (const [k, v] of Object.entries(patch)) {
      if (v === null) next.delete(k);
      else next.set(k, v);
    }
    return next;
  };
  const baseParams = () =>
    applyPatch(new URLSearchParams(params), opts.preserve ?? {});

  const updateParams = (
    patch: Record<string, string | null>,
    scrollToTop = false,
  ) => {
    setParams(applyPatch(baseParams(), patch));
    if (scrollToTop) window.scrollTo({ top: 0 });
  };

  const setListParam = (key: string, values: string[]) => {
    const next = baseParams();
    next.delete(key);
    values.forEach((v) => next.append(key, v));
    next.delete("page");
    setParams(next);
  };

  return {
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
    toggleMarket: (key: string) =>
      setListParam(
        "market",
        selectedMarkets.includes(key)
          ? selectedMarkets.filter((m) => m !== key)
          : [...selectedMarkets, key],
      ),
    resetMarkets: () => setListParam("market", []),
    toggleOnSale: () =>
      updateParams({ on_sale: onSaleOnly ? null : "1", page: null }),
    resetSidebarFilters: () =>
      updateParams({ market: null, on_sale: null, page: null }),
    handleSortByChange: (nextSort: T) =>
      updateParams({
        sort: nextSort,
        order: opts.defaultDirs[nextSort],
        page: null,
      }),
    handleToggleSortDir: () =>
      updateParams({
        sort: sortBy,
        order: sortDir === "asc" ? "desc" : "asc",
        page: null,
      }),
  };
}
