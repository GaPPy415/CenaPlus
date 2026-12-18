const API_BASE = import.meta.env.VITE_API_BASE_URL || "/api";

export interface Product {
  product_id: string;
  name: string;
  price: number;
  regular_price?: number | null;
  singular_price: string | null;
  market: string;
  in_stock: boolean;
  image: string | null;
  link: string | null;
}
export interface GroupedProduct {
  group_id: string;
  group_name: string;
  main_category: string;
  sub_category: string;
  products: Product[];
  similarity?: number;
}
interface Paginated<T> {
  total: number;
  page: number;
  per_page: number;
  data: T[];
}
export interface ProductsResponse extends Paginated<GroupedProduct> {
  quantity_requested?: string | null;
  quantity_fallback?: boolean;
}
export interface SuggestManufacturer {
  name: string;
  display_name: string;
  groups: number;
  logo?: string | null;
}
export interface SuggestCategory {
  main_category: string;
  sub_category: string | null;
}
export interface SuggestProduct {
  group_id: string;
  group_name: string;
  main_category: string | null;
  sub_category: string | null;
  min_price: number | null;
  market_count: number;
  on_sale: boolean;
  image: string | null;
}
export interface SuggestResponse {
  query: string;
  quantity_requested: string | null;
  manufacturers: SuggestManufacturer[];
  categories: SuggestCategory[];
  products: SuggestProduct[];
}
export interface ProductOffer extends Product {
  last_updated: string | null;
  market_last_updated: string | null;
  kratok_rok: boolean;
}
export interface ProductDetail {
  group: {
    group_id: string;
    group_name: string;
    main_category: string;
    sub_category: string;
    product_name: string | null;
    quantity_value: number | null;
    quantity_unit: string | null;
    is_fluid: boolean | null;
    manufacturer: string | null;
    manufacturer_display_name: string | null;
    manufacturer_logo?: string | null;
    kratok_rok: boolean;
  };
  offers: ProductOffer[];
  stats: {
    offers: number;
    markets: number;
    in_stock: number;
    out_of_stock: number;
    cheapest_price: number | null;
    priciest_price: number | null;
    savings: number | null;
  };
}

export type PerPageOption = 12 | 24 | 36 | 48 | 60;
export type SortBy =
  "name" | "price" | "discount" | "discount_amount" | "markets";
export type SearchSortBy = "relevance" | SortBy;
export type SortDir = "asc" | "desc";
export type ManufacturerSortBy = "products" | "name" | "markets";

export interface CategorySubCount {
  sub_category: string;
  count: number;
}
export interface CategoryProductsResponse extends ProductsResponse {
  category_total: number;
  subcategories: CategorySubCount[];
}
export interface ManufacturerSubCategory {
  main_category: string;
  sub_category: string;
  count: number;
}
export interface ManufacturerSummary {
  name: string;
  display_name: string;
  logo: string | null;
  groups: number;
  categories: number;
  markets: number;
}
export type ManufacturersResponse = Paginated<ManufacturerSummary>;
export interface ManufacturerListing extends Paginated<GroupedProduct> {
  manufacturer: ManufacturerSummary & { last_updated: string | null };
  subcategories: ManufacturerSubCategory[];
}
export interface PriceHistoryPoint {
  date: string;
  price: number;
  regular_price: number | null;
  in_stock: boolean;
}
export interface PriceHistorySeries {
  product_id: string;
  market: string;
  name: string;
  current_price: number | null;
  current_regular_price: number | null;
  in_stock: boolean | null;
  min_price: number | null;
  max_price: number | null;
  points: PriceHistoryPoint[];
}
export interface PriceHistorySummary {
  min_price: number | null;
  min_price_market: string | null;
  min_price_date: string | null;
  max_price: number | null;
  max_price_market: string | null;
  max_price_date: string | null;
  first_date: string | null;
  last_date: string | null;
  changes_count: number;
}
export interface ProductPriceHistory {
  group_id: string;
  days: number | null;
  window_start: string | null;
  window_end: string;
  summary: PriceHistorySummary;
  series: PriceHistorySeries[];
}

type QueryVal = string | number | boolean | string[] | undefined;

async function apiGet<T>(
  path: string,
  params: Record<string, QueryVal> = {},
  opts: {
    signal?: AbortSignal;
    errorLabel?: string;
    notFoundMsg?: string;
  } = {},
): Promise<T> {
  const qs = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) {
    if (v === undefined || v === false) continue;
    if (Array.isArray(v)) v.forEach((item) => qs.append(k, item));
    else qs.set(k, String(v));
  }
  const query = qs.toString();
  const res = await fetch(`${API_BASE}/${path}${query ? `?${query}` : ""}`, {
    signal: opts.signal,
  });
  if (opts.notFoundMsg && res.status === 404) throw new Error(opts.notFoundMsg);
  if (!res.ok)
    throw new Error(`${opts.errorLabel ?? "Request failed"}: ${res.status}`);
  return res.json();
}

export const fetchProducts = (
  mainCategory: string,
  subCategory: string | null,
  page = 1,
  perPage: PerPageOption = 24,
  markets: string[] = [],
  onSale = false,
  sort: SortBy = "name",
  order: SortDir = "asc",
): Promise<CategoryProductsResponse> =>
  apiGet(
    subCategory
      ? `${encodeURIComponent(mainCategory)}/${encodeURIComponent(subCategory)}`
      : encodeURIComponent(mainCategory),
    { page, per_page: perPage, sort, order, market: markets, on_sale: onSale },
    { errorLabel: "Failed to fetch products" },
  );

export const searchProducts = (
  query: string,
  page = 1,
  perPage: PerPageOption = 24,
  markets: string[] = [],
  onSale = false,
  sort: SearchSortBy = "relevance",
  order: SortDir = "desc",
): Promise<ProductsResponse> =>
  apiGet(
    "search",
    {
      q: query,
      page,
      per_page: perPage,
      sort,
      order,
      market: markets,
      on_sale: onSale,
    },
    { errorLabel: "Search failed" },
  );

export const fetchManufacturers = (
  options: {
    q?: string;
    sort?: ManufacturerSortBy;
    page?: number;
    perPage?: number;
  } = {},
): Promise<ManufacturersResponse> => {
  const { q = "", sort = "products", page = 1, perPage = 48 } = options;
  return apiGet(
    "manufacturers",
    { sort, page, per_page: perPage, q: q.trim() || undefined },
    { errorLabel: "Failed to fetch manufacturers" },
  );
};

export const fetchManufacturer = (
  manufacturerName: string,
  page = 1,
  perPage: PerPageOption = 24,
  subCategories: string[] = [],
  markets: string[] = [],
  onSale = false,
  sort: SortBy = "name",
  order: SortDir = "asc",
): Promise<ManufacturerListing> =>
  apiGet(
    "manufacturer",
    {
      manufacturer_name: manufacturerName,
      page,
      per_page: perPage,
      sort,
      order,
      sub_category: subCategories,
      market: markets,
      on_sale: onSale,
    },
    {
      errorLabel: "Failed to fetch manufacturer",
      notFoundMsg: "Manufacturer not found",
    },
  );

export const fetchSuggestions = (
  query: string,
  signal?: AbortSignal,
): Promise<SuggestResponse> =>
  apiGet("suggest", { q: query }, { signal, errorLabel: "Suggest failed" });

export const fetchProductDetail = (groupId: string): Promise<ProductDetail> =>
  apiGet(
    "product",
    { g_id: groupId },
    { errorLabel: "Failed to fetch product", notFoundMsg: "Product not found" },
  );

export const fetchProductHistory = (
  groupId: string,
  days = 90,
): Promise<ProductPriceHistory> =>
  apiGet(
    "product/history",
    { g_id: groupId, days },
    {
      errorLabel: "Failed to fetch price history",
      notFoundMsg: "Product not found",
    },
  );
