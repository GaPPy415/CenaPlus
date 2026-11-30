"""Shared listing enums, sorting, filtering, and manufacturer resolution for the API."""

from __future__ import annotations

from enum import Enum


class PerPage(int, Enum):
    twelve = 12
    twenty_four = 24
    thirty_six = 36


class SortBy(str, Enum):
    name = "name"
    price = "price"
    discount = "discount"
    discount_amount = "discount_amount"
    markets = "markets"


class SearchSortBy(str, Enum):
    relevance = "relevance"
    name = "name"
    price = "price"
    discount = "discount"
    discount_amount = "discount_amount"
    markets = "markets"


class SortDir(str, Enum):
    asc = "asc"
    desc = "desc"


class ManufacturerSortBy(str, Enum):
    products = "products"
    name = "name"
    markets = "markets"


_MANUFACTURER_ORDER_BY_SQL: dict[ManufacturerSortBy, str] = {
    ManufacturerSortBy.products: "ms.groups DESC, COALESCE(m.display_name, m.canonical_name) ASC",
    ManufacturerSortBy.name: "COALESCE(m.display_name, m.canonical_name) ASC",
    ManufacturerSortBy.markets: "ms.markets DESC, ms.groups DESC, COALESCE(m.display_name, m.canonical_name) ASC",
}


_DEFAULT_SORT_DIR: dict[SortBy, SortDir] = {
    SortBy.name: SortDir.asc,
    SortBy.price: SortDir.asc,
    SortBy.discount: SortDir.desc,
    SortBy.discount_amount: SortDir.desc,
    SortBy.markets: SortDir.desc,
}

_DEFAULT_SEARCH_SORT_DIR: dict[SearchSortBy, SortDir] = {
    SearchSortBy.relevance: SortDir.desc,
    SearchSortBy.name: SortDir.asc,
    SearchSortBy.price: SortDir.asc,
    SearchSortBy.discount: SortDir.desc,
    SearchSortBy.discount_amount: SortDir.desc,
    SearchSortBy.markets: SortDir.desc,
}

_ORDER_BY_SQL: dict[tuple[SortBy, SortDir], str] = {
    (SortBy.name, SortDir.asc): "group_name ASC",
    (SortBy.name, SortDir.desc): "group_name DESC",
    (SortBy.price, SortDir.asc): "min_price ASC NULLS LAST, group_name ASC",
    (SortBy.price, SortDir.desc): "min_price DESC NULLS LAST, group_name ASC",
    (SortBy.discount, SortDir.desc): (
        "max_discount_pct DESC NULLS LAST, max_discount_amount DESC NULLS LAST, "
        "min_price ASC NULLS LAST, group_name ASC"
    ),
    (SortBy.discount, SortDir.asc): (
        "max_discount_pct ASC NULLS LAST, max_discount_amount ASC NULLS LAST, "
        "min_price ASC NULLS LAST, group_name ASC"
    ),
    (SortBy.discount_amount, SortDir.desc): (
        "max_discount_amount DESC NULLS LAST, max_discount_pct DESC NULLS LAST, "
        "min_price ASC NULLS LAST, group_name ASC"
    ),
    (SortBy.discount_amount, SortDir.asc): (
        "max_discount_amount ASC NULLS LAST, max_discount_pct ASC NULLS LAST, "
        "min_price ASC NULLS LAST, group_name ASC"
    ),
    (SortBy.markets, SortDir.desc): "market_count DESC, min_price ASC NULLS LAST, group_name ASC",
    (SortBy.markets, SortDir.asc): "market_count ASC, min_price ASC NULLS LAST, group_name ASC",
}

_SEARCH_ORDER_BY_SQL: dict[tuple[SearchSortBy, SortDir], str] = {
    (SearchSortBy.relevance, SortDir.desc): "similarity DESC, group_name ASC",
    (SearchSortBy.relevance, SortDir.asc): "similarity ASC, group_name ASC",
    **{(SearchSortBy(k.value), d): sql for (k, d), sql in _ORDER_BY_SQL.items()},
}


def unwrap_param(value):
    """Unwrap FastAPI Query/Param defaults when endpoint functions are called directly."""
    return getattr(value, "default", value)


def normalize_list_param(raw) -> list[str]:
    """Unwrap an optional FastAPI multi-value Query param into a clean list of non-empty strings."""
    unwrapped = unwrap_param(raw)
    if not isinstance(unwrapped, (list, tuple)):
        return []
    return [item for item in unwrapped if (item or "").strip()]


def resolve_order_by(sort: SortBy | str | object, order: SortDir | str | None | object) -> str:
    """Resolve (sort, order) to a static ORDER BY clause, tolerating direct Python calls."""
    sort_val = unwrap_param(sort)
    sort_raw = getattr(sort_val, "value", sort_val)
    try:
        sort_by = SortBy(sort_raw) if isinstance(sort_raw, str) else SortBy.name
    except ValueError:
        sort_by = SortBy.name

    order_val = unwrap_param(order)
    order_raw = getattr(order_val, "value", order_val)
    try:
        sort_dir = SortDir(order_raw) if isinstance(order_raw, str) else _DEFAULT_SORT_DIR[sort_by]
    except ValueError:
        sort_dir = _DEFAULT_SORT_DIR[sort_by]

    return _ORDER_BY_SQL[(sort_by, sort_dir)]


def resolve_search_order_by(
    sort: SearchSortBy | str | object,
    order: SortDir | str | None | object,
) -> str:
    """Resolve (sort, order) for /search, supporting relevance alongside catalog sorts."""
    sort_val = unwrap_param(sort)
    sort_raw = getattr(sort_val, "value", sort_val)
    try:
        sort_by = SearchSortBy(sort_raw) if isinstance(sort_raw, str) else SearchSortBy.relevance
    except ValueError:
        sort_by = SearchSortBy.relevance

    order_val = unwrap_param(order)
    order_raw = getattr(order_val, "value", order_val)
    try:
        sort_dir = (
            SortDir(order_raw) if isinstance(order_raw, str) else _DEFAULT_SEARCH_SORT_DIR[sort_by]
        )
    except ValueError:
        sort_dir = _DEFAULT_SEARCH_SORT_DIR[sort_by]

    return _SEARCH_ORDER_BY_SQL[(sort_by, sort_dir)]


def resolve_manufacturer_order_by(sort: ManufacturerSortBy | str | object) -> str:
    """Resolve `sort` for `/manufacturers` to a static ORDER BY clause."""
    sort_val = unwrap_param(sort)
    sort_raw = getattr(sort_val, "value", sort_val)
    try:
        sort_by = ManufacturerSortBy(sort_raw) if isinstance(sort_raw, str) else ManufacturerSortBy.products
    except ValueError:
        sort_by = ManufacturerSortBy.products
    return _MANUFACTURER_ORDER_BY_SQL[sort_by]


def build_listing_filters(
    base_clauses: list[str],
    base_params: list,
    *,
    sub_keys: list[str] | None = None,
    markets: list[str] | None = None,
    on_sale: bool = False,
) -> tuple[str, list]:
    """Assemble static WHERE predicates + bound params for grouped_products listings.

    When both `markets` and `on_sale` are active, `sale_markets && %s::text[]`
    ensures we match only groups that are actually discounted in at least one
    selected market.
    """
    clauses = list(base_clauses)
    params = list(base_params)
    if sub_keys:
        clauses.append("(main_category || '::' || sub_category) = ANY(%s::text[])")
        params.append(sub_keys)
    if markets and on_sale:
        clauses.append("sale_markets && %s::text[]")
        params.append(markets)
    elif markets:
        clauses.append("markets && %s::text[]")
        params.append(markets)
    elif on_sale:
        clauses.append("on_sale = true")
    return " AND ".join(clauses), params


RESOLVE_MANUFACTURER_SQL = """
    WITH RECURSIVE seed AS (
        SELECT m.id, m.canonical_name, m.display_name, m.merged_into, m.logo_sha256, 0 AS priority
        FROM manufacturers m
        WHERE m.canonical_name = %s
        UNION
        SELECT m.id, m.canonical_name, m.display_name, m.merged_into, m.logo_sha256, 1 AS priority
        FROM manufacturers m
        JOIN manufacturer_aliases a ON a.manufacturer_id = m.id
        WHERE a.alias = %s
    ),
    chain AS (
        SELECT id, canonical_name, display_name, merged_into, logo_sha256, priority, 0 AS depth
        FROM seed
        UNION ALL
        SELECT m.id, m.canonical_name, m.display_name, m.merged_into, m.logo_sha256,
               c.priority, c.depth + 1
        FROM manufacturers m
        JOIN chain c ON m.id = c.merged_into
        WHERE c.merged_into IS NOT NULL AND c.depth < 16
    ),
    resolved AS (
        SELECT id, canonical_name, display_name, logo_sha256
        FROM chain
        WHERE merged_into IS NULL
        ORDER BY priority, depth
        LIMIT 1
    )
    SELECT r.id,
           r.canonical_name,
           r.display_name,
           r.logo_sha256,
           COALESCE(ms.groups, 0) AS groups,
           COALESCE(ms.categories, 0) AS categories,
           COALESCE(ms.markets, 0) AS markets,
           ms.last_updated,
           COALESCE(ms.subcategories, '[]'::jsonb) AS subcategories
    FROM resolved r
    LEFT JOIN manufacturer_stats ms ON ms.manufacturer_id = r.id
"""


def match_manufacturer_subcategories(
    available: list[dict],
    requested: list[str],
) -> tuple[list[str], int]:
    """Match requested `sub_category` params (`main::sub` or plain `sub`) against
    precomputed manufacturer subcategories, returning `(exact_keys, filtered_total)`.
    """
    pair_filters: set[tuple[str, str]] = set()
    plain_filters: set[str] = set()
    for raw in requested:
        token = (raw or "").strip()
        if not token:
            continue
        if "::" in token:
            main_cat, sub_cat = token.split("::", 1)
            pair_filters.add((main_cat, sub_cat))
        else:
            plain_filters.add(token)

    matched_keys: list[str] = []
    total = 0
    for item in available:
        mc, sc = item["main_category"], item["sub_category"]
        if (mc, sc) in pair_filters or sc in plain_filters:
            matched_keys.append(f"{mc}::{sc}")
            total += int(item["count"])
    return matched_keys, total
