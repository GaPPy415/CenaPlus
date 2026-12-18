"""Shared listing enums, sorting, filtering, and manufacturer resolution."""

from __future__ import annotations
from enum import Enum, IntEnum


ALLOWED_PER_PAGE = (12, 24, 36, 48, 60)


class PerPage(IntEnum):
    p12 = 12
    p24 = 24
    p36 = 36
    p48 = 48
    p60 = 60


DEFAULT_PER_PAGE: PerPage = PerPage.p24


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

_DEFAULT_SORT_DIR = {
    SortBy.name: SortDir.asc,
    SortBy.price: SortDir.asc,
    SortBy.discount: SortDir.desc,
    SortBy.discount_amount: SortDir.desc,
    SortBy.markets: SortDir.desc,
}
_DEFAULT_SEARCH_SORT_DIR = {
    SearchSortBy.relevance: SortDir.desc,
    **{SearchSortBy(k.value): v for k, v in _DEFAULT_SORT_DIR.items()},
}

_ORDER_BY_SQL: dict[tuple[SortBy, SortDir], str] = {
    (SortBy.name, SortDir.asc): "group_name ASC",
    (SortBy.name, SortDir.desc): "group_name DESC",
    (SortBy.price, SortDir.asc): "min_price ASC NULLS LAST, group_name ASC",
    (SortBy.price, SortDir.desc): "min_price DESC NULLS LAST, group_name ASC",
    (
        SortBy.discount,
        SortDir.desc,
    ): "max_discount_pct DESC NULLS LAST, max_discount_amount DESC NULLS LAST, min_price ASC NULLS LAST, group_name ASC",
    (
        SortBy.discount,
        SortDir.asc,
    ): "max_discount_pct ASC NULLS LAST, max_discount_amount ASC NULLS LAST, min_price ASC NULLS LAST, group_name ASC",
    (
        SortBy.discount_amount,
        SortDir.desc,
    ): "max_discount_amount DESC NULLS LAST, max_discount_pct DESC NULLS LAST, min_price ASC NULLS LAST, group_name ASC",
    (
        SortBy.discount_amount,
        SortDir.asc,
    ): "max_discount_amount ASC NULLS LAST, max_discount_pct ASC NULLS LAST, min_price ASC NULLS LAST, group_name ASC",
    (
        SortBy.markets,
        SortDir.desc,
    ): "market_count DESC, min_price ASC NULLS LAST, group_name ASC",
    (
        SortBy.markets,
        SortDir.asc,
    ): "market_count ASC, min_price ASC NULLS LAST, group_name ASC",
}
_SEARCH_ORDER_BY_SQL: dict[tuple[SearchSortBy, SortDir], str] = {
    (SearchSortBy.relevance, SortDir.desc): "similarity DESC, group_name ASC",
    (SearchSortBy.relevance, SortDir.asc): "similarity ASC, group_name ASC",
    **{(SearchSortBy(k.value), d): sql for (k, d), sql in _ORDER_BY_SQL.items()},
}


def unwrap_param(value):
    return getattr(value, "default", value)


def normalize_list_param(raw) -> list[str]:
    unwrapped = unwrap_param(raw)
    return (
        [item for item in unwrapped if (item or "").strip()]
        if isinstance(unwrapped, (list, tuple))
        else []
    )


def _parse_enum(value, enum_cls, default):
    raw = getattr(unwrap_param(value), "value", unwrap_param(value))
    try:
        return enum_cls(raw) if isinstance(raw, str) else default
    except ValueError:
        return default


def _resolve_dir_order_by(
    sort, order, enum_cls, default_sort, default_dirs, sql_map
) -> str:
    sb = _parse_enum(sort, enum_cls, default_sort)
    return sql_map[(sb, _parse_enum(order, SortDir, default_dirs[sb]))]


def resolve_order_by(
    sort: SortBy | str | object, order: SortDir | str | None | object
) -> str:
    return _resolve_dir_order_by(
        sort, order, SortBy, SortBy.name, _DEFAULT_SORT_DIR, _ORDER_BY_SQL
    )


def resolve_search_order_by(
    sort: SearchSortBy | str | object, order: SortDir | str | None | object
) -> str:
    return _resolve_dir_order_by(
        sort,
        order,
        SearchSortBy,
        SearchSortBy.relevance,
        _DEFAULT_SEARCH_SORT_DIR,
        _SEARCH_ORDER_BY_SQL,
    )


def resolve_manufacturer_order_by(sort: ManufacturerSortBy | str | object) -> str:
    return _MANUFACTURER_ORDER_BY_SQL[
        _parse_enum(sort, ManufacturerSortBy, ManufacturerSortBy.products)
    ]


def build_listing_filters(
    base_clauses: list[str],
    base_params: list,
    *,
    sub_keys: list[str] | None = None,
    markets: list[str] | None = None,
    on_sale: bool = False,
) -> tuple[str, list]:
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


RESOLVE_MANUFACTURER_SQL = (
    "WITH RECURSIVE seed AS ("
    "SELECT m.id, m.canonical_name, m.display_name, m.merged_into, m.logo_sha256, 0 AS priority FROM manufacturers m WHERE m.canonical_name = %s "
    "UNION SELECT m.id, m.canonical_name, m.display_name, m.merged_into, m.logo_sha256, 1 AS priority "
    "FROM manufacturers m JOIN manufacturer_aliases a ON a.manufacturer_id = m.id WHERE a.alias = %s"
    "), chain AS ("
    "SELECT id, canonical_name, display_name, merged_into, logo_sha256, priority, 0 AS depth FROM seed "
    "UNION ALL SELECT m.id, m.canonical_name, m.display_name, m.merged_into, m.logo_sha256, c.priority, c.depth + 1 "
    "FROM manufacturers m JOIN chain c ON m.id = c.merged_into WHERE c.merged_into IS NOT NULL AND c.depth < 16"
    "), resolved AS ("
    "SELECT id, canonical_name, display_name, logo_sha256 FROM chain WHERE merged_into IS NULL ORDER BY priority, depth LIMIT 1"
    ") SELECT r.id, r.canonical_name, r.display_name, r.logo_sha256, COALESCE(ms.groups, 0) AS groups, "
    "COALESCE(ms.categories, 0) AS categories, COALESCE(ms.markets, 0) AS markets, ms.last_updated, "
    "COALESCE(ms.subcategories, '[]'::jsonb) AS subcategories "
    "FROM resolved r LEFT JOIN manufacturer_stats ms ON ms.manufacturer_id = r.id"
)


def match_manufacturer_subcategories(
    available: list[dict], requested: list[str]
) -> tuple[list[str], int]:
    pairs = set()
    plains = set()
    for raw in requested:
        tok = (raw or "").strip()
        if not tok:
            continue
        if "::" in tok:
            pairs.add(tuple(tok.split("::", 1)))
        else:
            plains.add(tok)
    matched = []
    total = 0
    for item in available:
        mc = item["main_category"]
        sc = item["sub_category"]
        if (mc, sc) in pairs or sc in plains:
            matched.append(f"{mc}::{sc}")
            total += int(item["count"])
    return matched, total
