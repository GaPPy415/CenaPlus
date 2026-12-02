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

export interface ProductsResponse {
  total: number;
  page: number;
  per_page: number;
  quantity_requested?: string | null;
  quantity_fallback?: boolean;
  data: GroupedProduct[];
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

export interface ProductOffer {
  product_id: string;
  market: string;
  name: string;
  price: number;
  regular_price: number | null;
  singular_price: string | null;
  in_stock: boolean;
  image: string | null;
  link: string | null;
  last_updated: string | null;
  /** Newest `last_updated` across all of this market's products (store data freshness). */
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

export type SortBy = "name" | "price" | "discount" | "discount_amount" | "markets";
export type SearchSortBy = "relevance" | SortBy;
export type SortDir = "asc" | "desc";

export interface CategorySubCount {
  sub_category: string;
  count: number;
}

export interface CategoryProductsResponse extends ProductsResponse {
  category_total: number;
  subcategories: CategorySubCount[];
}

export async function fetchProducts(
  mainCategory: string,
  subCategory: string | null,
  page = 1,
  perPage: 12 | 24 | 36 = 24,
  markets: string[] = [],
  onSale = false,
  sort: SortBy = "name",
  order: SortDir = "asc"
): Promise<CategoryProductsResponse> {
  const path = subCategory
    ? `${encodeURIComponent(mainCategory)}/${encodeURIComponent(subCategory)}`
    : encodeURIComponent(mainCategory);
  let url = `${API_BASE}/${path}?page=${page}&per_page=${perPage}&sort=${encodeURIComponent(sort)}&order=${encodeURIComponent(order)}`;
  for (const m of markets) {
    url += `&market=${encodeURIComponent(m)}`;
  }
  if (onSale) {
    url += `&on_sale=true`;
  }
  const res = await fetch(url);
  if (!res.ok) throw new Error(`Failed to fetch products: ${res.status}`);
  return res.json();
}

export async function searchProducts(
  query: string,
  page = 1,
  perPage: 12 | 24 | 36 = 24,
  markets: string[] = [],
  onSale = false,
  sort: SearchSortBy = "relevance",
  order: SortDir = "desc"
): Promise<ProductsResponse> {
  let url = `${API_BASE}/search?q=${encodeURIComponent(query)}&page=${page}&per_page=${perPage}&sort=${encodeURIComponent(sort)}&order=${encodeURIComponent(order)}`;
  for (const m of markets) {
    url += `&market=${encodeURIComponent(m)}`;
  }
  if (onSale) {
    url += `&on_sale=true`;
  }
  const res = await fetch(url);
  if (!res.ok) throw new Error(`Search failed: ${res.status}`);
  return res.json();
}

export interface ManufacturerSubCategory {
  main_category: string;
  sub_category: string;
  count: number;
}

export type ManufacturerSortBy = "products" | "name" | "markets";

export interface ManufacturerSummary {
  name: string;
  display_name: string;
  logo: string | null;
  groups: number;
  categories: number;
  markets: number;
}

export interface ManufacturersResponse {
  total: number;
  page: number;
  per_page: number;
  data: ManufacturerSummary[];
}

export async function fetchManufacturers(options: {
  q?: string;
  sort?: ManufacturerSortBy;
  page?: number;
  perPage?: number;
} = {}): Promise<ManufacturersResponse> {
  const { q = "", sort = "products", page = 1, perPage = 48 } = options;
  let url = `${API_BASE}/manufacturers?sort=${encodeURIComponent(sort)}&page=${page}&per_page=${perPage}`;
  const trimmed = q.trim();
  if (trimmed) {
    url += `&q=${encodeURIComponent(trimmed)}`;
  }
  const res = await fetch(url);
  if (!res.ok) throw new Error(`Failed to fetch manufacturers: ${res.status}`);
  return res.json();
}

export interface ManufacturerListing {
  manufacturer: {
    name: string;
    display_name: string;
    logo?: string | null;
    groups: number;
    categories: number;
    markets: number;
    last_updated: string | null;
  };
  subcategories: ManufacturerSubCategory[];
  total: number;
  page: number;
  per_page: number;
  data: GroupedProduct[];
}

export async function fetchManufacturer(
  manufacturerName: string,
  page = 1,
  perPage: 12 | 24 | 36 = 24,
  subCategories: string[] = [],
  markets: string[] = [],
  onSale = false,
  sort: SortBy = "name",
  order: SortDir = "asc"
): Promise<ManufacturerListing> {
  let url = `${API_BASE}/manufacturer?manufacturer_name=${encodeURIComponent(manufacturerName)}&page=${page}&per_page=${perPage}&sort=${encodeURIComponent(sort)}&order=${encodeURIComponent(order)}`;
  for (const sc of subCategories) {
    url += `&sub_category=${encodeURIComponent(sc)}`;
  }
  for (const m of markets) {
    url += `&market=${encodeURIComponent(m)}`;
  }
  if (onSale) {
    url += `&on_sale=true`;
  }
  const res = await fetch(url);
  if (res.status === 404) throw new Error("Manufacturer not found");
  if (!res.ok) throw new Error(`Failed to fetch manufacturer: ${res.status}`);
  return res.json();
}

export async function fetchSuggestions(
  query: string,
  signal?: AbortSignal
): Promise<SuggestResponse> {
  const url = `${API_BASE}/suggest?q=${encodeURIComponent(query)}`;
  const res = await fetch(url, { signal });
  if (!res.ok) throw new Error(`Suggest failed: ${res.status}`);
  return res.json();
}

export async function fetchProductDetail(groupId: string): Promise<ProductDetail> {
  const url = `${API_BASE}/product?g_id=${encodeURIComponent(groupId)}`;
  const res = await fetch(url);
  if (res.status === 404) throw new Error("Product not found");
  if (!res.ok) throw new Error(`Failed to fetch product: ${res.status}`);
  return res.json();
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

/** `days = 0` requests the all-time history. */
export async function fetchProductHistory(
  groupId: string,
  days = 90
): Promise<ProductPriceHistory> {
  const url = `${API_BASE}/product/history?g_id=${encodeURIComponent(groupId)}&days=${days}`;
  const res = await fetch(url);
  if (res.status === 404) throw new Error("Product not found");
  if (!res.ok) throw new Error(`Failed to fetch price history: ${res.status}`);
  return res.json();
}
