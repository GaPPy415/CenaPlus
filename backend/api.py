"""CenaPlus FastAPI entrypoint — thin route handlers over materialized read models."""

from contextlib import contextmanager
import os
import re
import uuid as uuid_lib

from dotenv import find_dotenv, load_dotenv
from fastapi import FastAPI, HTTPException, Query, Request, Response
from fastapi.middleware.cors import CORSMiddleware
import psycopg2
from psycopg2.extras import RealDictCursor
from psycopg2.pool import ThreadedConnectionPool

from backend.catalog_queries import (
    ManufacturerSortBy,
    PerPage,
    RESOLVE_MANUFACTURER_SQL,
    SearchSortBy,
    SortBy,
    SortDir,
    build_listing_filters,
    match_manufacturer_subcategories,
    normalize_list_param,
    resolve_manufacturer_order_by,
    resolve_order_by,
    resolve_search_order_by,
    unwrap_param,
)
from backend.data.constants import CATEGORIES
from backend.data.text_utils import normalize_string, to_search_latin
from backend.price_history import get_group_price_history
from backend.search_service import (
    SEARCH_WORD_SIMILARITY_THRESHOLD,
    run_product_search,
    run_suggestions,
)

app = FastAPI()


def _create_pool() -> ThreadedConnectionPool:
    load_dotenv(find_dotenv())
    host = os.getenv("POSTGRES_HOST", "localhost")
    port = os.getenv("POSTGRES_PORT", "5432")
    database = os.getenv("POSTGRES_DB", "postgres")
    pool = ThreadedConnectionPool(
        minconn=1,
        maxconn=int(os.getenv("DB_POOL_MAX", "10")),
        host=host,
        port=port,
        database=database,
        user=os.getenv("POSTGRES_USER", "user"),
        password=os.getenv("POSTGRES_PASSWORD", "password"),
    )
    print(f"Connected to PostgreSQL pool at {host}:{port}, db '{database}'")
    return pool


db_pool = _create_pool()


@contextmanager
def get_cursor():
    """Borrow an autocommit RealDictCursor from the thread-safe pool.

    Each newly opened connection sets autocommit=True (so read-only endpoints
    never sit 'idle in transaction' holding ACCESS SHARE locks) and aligns
    pg_trgm.word_similarity_threshold for typo-tolerant search fallback.
    """
    conn = db_pool.getconn()
    broken = False
    try:
        if not conn.autocommit:
            conn.autocommit = True
            with conn.cursor() as init_cur:
                init_cur.execute(
                    "SELECT set_config('pg_trgm.word_similarity_threshold', %s, false)",
                    (str(SEARCH_WORD_SIMILARITY_THRESHOLD),),
                )
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            yield cur
    except (psycopg2.OperationalError, psycopg2.InterfaceError):
        broken = True
        raise
    finally:
        db_pool.putconn(conn, close=broken)


app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:8080",
        "https://cenaplus.net",
        "https://www.cenaplus.net",
    ],
    allow_methods=["*"],
    allow_headers=["*"],
)


_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


@app.get("/health")
def health_check():
    return {"status": "healthy"}


@app.get("/images/{sha256}")
def get_image(sha256: str, request: Request):
    """Serve a content-addressed local WebP/SVG blob from `image_blobs`."""
    if not _SHA256_RE.match(sha256):
        raise HTTPException(404, "Image not found")
    etag = f'"{sha256}"'
    cache_headers = {
        "Cache-Control": "public, max-age=31536000, immutable",
        "ETag": etag,
        "X-Content-Type-Options": "nosniff",
    }
    if request.headers.get("if-none-match") == etag:
        return Response(status_code=304, headers=cache_headers)
    with get_cursor() as cur:
        cur.execute(
            "SELECT content_type, data FROM image_blobs WHERE sha256 = %s",
            (sha256,),
        )
        row = cur.fetchone()
    if not row:
        raise HTTPException(404, "Image not found")
    return Response(content=bytes(row["data"]), media_type=row["content_type"], headers=cache_headers)


@app.get("/categories")
def get_categories():
    return {k: v for k, v in CATEGORIES.items()}


@app.get("/search")
def search_products(
    q: str = Query(..., min_length=1, max_length=200),
    page: int = Query(1, ge=1),
    per_page: PerPage = Query(PerPage.twenty_four),
    market: list[str] = Query(None),
    on_sale: bool = Query(False),
    sort: SearchSortBy = Query(SearchSortBy.relevance),
    order: SortDir | None = Query(None),
):
    page_value = max(1, int(unwrap_param(page)))
    raw_per_page = unwrap_param(per_page)
    per_page_value = int(getattr(raw_per_page, "value", raw_per_page))
    active_markets = normalize_list_param(market)
    only_on_sale = unwrap_param(on_sale) is True
    order_by_sql = resolve_search_order_by(sort, order)

    with get_cursor() as cur:
        return run_product_search(
            cur,
            query=q,
            page=page_value,
            per_page=per_page_value,
            markets=active_markets,
            on_sale=only_on_sale,
            order_by_sql=order_by_sql,
        )


@app.get("/suggest")
def suggest_search(
    q: str = Query(..., min_length=2, max_length=200),
    limit: int = Query(6, ge=1, le=10),
):
    limit_val = max(1, min(10, int(unwrap_param(limit))))
    with get_cursor() as cur:
        return run_suggestions(cur, query=q, limit=limit_val)


@app.get("/manufacturers")
def list_manufacturers(
    q: str | None = Query(None, max_length=120),
    sort: ManufacturerSortBy = Query(ManufacturerSortBy.products),
    page: int = Query(1, ge=1),
    per_page: int = Query(48, ge=1, le=100),
):
    """Paginated directory of all active manufacturers with in-stock products."""
    page_value = max(1, int(unwrap_param(page)))
    per_page_value = max(1, min(100, int(unwrap_param(per_page))))
    offset = per_page_value * (page_value - 1)
    raw_q = unwrap_param(q)
    q_clean = (raw_q or "").strip() if isinstance(raw_q, str) else ""
    q_lat = to_search_latin(q_clean) if q_clean else ""
    order_by_sql = resolve_manufacturer_order_by(sort)

    where_clauses = ["m.merged_into IS NULL", "ms.groups > 0"]
    filter_params: list = []

    if q_lat:
        like_pat = f"%{q_lat}%"
        where_clauses.append(
            """(
                public.mk_to_search_latin(m.canonical_name || ' ' || COALESCE(m.display_name, '')) LIKE %s
                OR EXISTS (
                    SELECT 1
                    FROM public.manufacturer_aliases ma
                    WHERE ma.manufacturer_id = m.id
                      AND public.mk_to_search_latin(ma.alias) LIKE %s
                )
            )"""
        )
        filter_params.extend([like_pat, like_pat])

    where_sql = " AND ".join(where_clauses)

    with get_cursor() as cur:
        cur.execute(
            f"""
            SELECT COUNT(*) AS count
            FROM public.manufacturer_stats ms
            JOIN public.manufacturers m ON m.id = ms.manufacturer_id
            WHERE {where_sql}
            """,
            filter_params,
        )
        total = cur.fetchone()["count"]

        if q_lat:
            prefix_pat = f"{q_lat}%"
            order_sql = f"(public.mk_to_search_latin(COALESCE(m.display_name, m.canonical_name)) LIKE %s) DESC, {order_by_sql}"
            select_params = [*filter_params, prefix_pat, per_page_value, offset]
        else:
            order_sql = order_by_sql
            select_params = [*filter_params, per_page_value, offset]

        cur.execute(
            f"""
            SELECT m.canonical_name,
                   m.display_name,
                   m.logo_sha256,
                   ms.groups,
                   ms.categories,
                   ms.markets
            FROM public.manufacturer_stats ms
            JOIN public.manufacturers m ON m.id = ms.manufacturer_id
            WHERE {where_sql}
            ORDER BY {order_sql}
            LIMIT %s OFFSET %s
            """,
            select_params,
        )
        rows = cur.fetchall()

    return {
        "total": total,
        "page": page_value,
        "per_page": per_page_value,
        "data": [
            {
                "name": row["canonical_name"],
                "display_name": row["display_name"] or row["canonical_name"],
                "logo": f"/api/images/{row['logo_sha256']}" if row.get("logo_sha256") else None,
                "groups": row["groups"],
                "categories": row["categories"],
                "markets": row["markets"],
            }
            for row in rows
        ],
    }


@app.get("/manufacturer")
def get_manufacturer_products(
    manufacturer_name: str = Query(..., min_length=1),
    page: int = Query(1, ge=1),
    per_page: PerPage = Query(PerPage.twelve),
    sub_category: list[str] = Query(None),
    market: list[str] = Query(None),
    on_sale: bool = Query(False),
    sort: SortBy = Query(SortBy.name),
    order: SortDir | None = Query(None),
):
    """All grouped products of one manufacturer, across every category."""
    page_value = max(1, int(unwrap_param(page)))
    raw_per_page = unwrap_param(per_page)
    per_page_value = int(getattr(raw_per_page, "value", raw_per_page))
    needle = normalize_string(manufacturer_name) or manufacturer_name.strip().lower()
    active_sub_filters = normalize_list_param(sub_category)
    active_markets = normalize_list_param(market)
    only_on_sale = unwrap_param(on_sale) is True
    order_by_sql = resolve_order_by(sort, order)

    with get_cursor() as cur:
        cur.execute(RESOLVE_MANUFACTURER_SQL, (needle, needle))
        manufacturer = cur.fetchone()
        if not manufacturer:
            raise HTTPException(404, "Manufacturer not found")

        subcategories = manufacturer["subcategories"] or []
        offset = per_page_value * (page_value - 1)

        matched_keys: list[str] | None = None
        precomputed_total: int | None = None
        if active_sub_filters:
            matched_keys, sub_total = match_manufacturer_subcategories(
                subcategories, active_sub_filters
            )
            if sub_total == 0:
                total, rows = 0, []
            elif not active_markets and not only_on_sale:
                precomputed_total = sub_total
        elif manufacturer["groups"] == 0:
            total, rows = 0, []
        elif not active_markets and not only_on_sale:
            precomputed_total = manufacturer["groups"]

        if not (
            (active_sub_filters and not matched_keys)
            or (not active_sub_filters and manufacturer["groups"] == 0)
        ):
            where_sql, filter_params = build_listing_filters(
                ["manufacturer_id = %s"],
                [manufacturer["id"]],
                sub_keys=matched_keys,
                markets=active_markets,
                on_sale=only_on_sale,
            )
            cur.execute(
                f"""
                SELECT group_id,
                       group_name,
                       main_category,
                       sub_category,
                       products
                FROM grouped_products
                WHERE {where_sql}
                ORDER BY {order_by_sql}
                LIMIT %s OFFSET %s
                """,
                (*filter_params, per_page_value, offset),
            )
            rows = cur.fetchall()
            if precomputed_total is not None:
                total = precomputed_total
            else:
                cur.execute(
                    f"SELECT COUNT(*) FROM grouped_products WHERE {where_sql}",
                    filter_params,
                )
                total = cur.fetchone()["count"]

    return {
        "manufacturer": {
            "name": manufacturer["canonical_name"],
            "display_name": manufacturer["display_name"] or manufacturer["canonical_name"],
            "logo": (
                f"/api/images/{manufacturer['logo_sha256']}"
                if manufacturer.get("logo_sha256")
                else None
            ),
            "groups": manufacturer["groups"],
            "categories": manufacturer["categories"],
            "markets": manufacturer["markets"],
            "last_updated": manufacturer["last_updated"],
        },
        "subcategories": subcategories,
        "total": total,
        "page": page_value,
        "per_page": per_page_value,
        "data": rows,
    }


@app.get("/product")
def get_product_detail(g_id: str = Query(..., description="Group id (uuid)")):
    """Everything about one grouped product: metadata, price stats, per-market offers."""
    try:
        group_id = str(uuid_lib.UUID(g_id))
    except (ValueError, AttributeError, TypeError):
        raise HTTPException(400, "Invalid group id")

    with get_cursor() as cur:
        cur.execute(
            """
            SELECT g.id AS group_id,
                   g.name AS group_name,
                   g.main_category,
                   g.sub_category,
                   g.product_name,
                   g.quantity_value,
                   g.quantity_unit,
                   g.is_fluid,
                   g.image_sha256,
                   mf.canonical_name AS manufacturer,
                   COALESCE(mf.display_name, mf.canonical_name) AS manufacturer_display_name,
                   mf.logo_sha256 AS manufacturer_logo_sha256
            FROM groups g
            LEFT JOIN manufacturers mf ON mf.id = g.manufacturer_id
            WHERE g.id = %s
            """,
            (group_id,),
        )
        group = cur.fetchone()
        if not group:
            raise HTTPException(404, "Product not found")

        cur.execute(
            """
            SELECT p.id AS product_id,
                   p.market,
                   p.name,
                   p.price,
                   p.regular_price,
                   p.singular_price,
                   p.in_stock,
                   p.image,
                   p.link,
                   p.last_updated,
                   (p.name ILIKE %s) AS kratok_rok
            FROM products p
            WHERE p.group_id = %s
            ORDER BY p.in_stock DESC NULLS LAST, p.price ASC NULLS LAST
            """,
            ("%краток рок%", group_id),
        )
        offers = cur.fetchall()

        markets = sorted({o["market"] for o in offers})
        market_updates: dict = {}
        if markets:
            cur.execute(
                """
                SELECT m.market,
                       (SELECT MAX(p.last_updated) FROM products p WHERE p.market = m.market)
                           AS last_updated
                FROM unnest(%s::text[]) AS m(market)
                """,
                (markets,),
            )
            market_updates = {r["market"]: r["last_updated"] for r in cur.fetchall()}
        local_img = f"/api/images/{group['image_sha256']}" if group.get("image_sha256") else None
        for o in offers:
            o["market_last_updated"] = market_updates.get(o["market"])
            if local_img:
                o["image"] = local_img

    available = [o for o in offers if o["in_stock"]]
    prices = [o["price"] for o in available if o["price"] is not None]
    stats = {
        "offers": len(offers),
        "markets": len({o["market"] for o in offers}),
        "in_stock": len(available),
        "out_of_stock": len(offers) - len(available),
        "cheapest_price": min(prices) if prices else None,
        "priciest_price": max(prices) if prices else None,
        "savings": (max(prices) - min(prices)) if len(prices) > 1 else None,
    }

    group_payload = {
        k: v for k, v in group.items() if k not in ("image_sha256", "manufacturer_logo_sha256")
    }
    group_payload["manufacturer_logo"] = (
        f"/api/images/{group['manufacturer_logo_sha256']}"
        if group.get("manufacturer_logo_sha256")
        else None
    )
    group_payload["kratok_rok"] = any(o["kratok_rok"] for o in offers)

    return {
        "group": group_payload,
        "offers": offers,
        "stats": stats,
    }


@app.get("/product/history")
def get_product_history(
    g_id: str = Query(..., description="Group id (uuid)"),
    days: int | None = Query(90, ge=0, le=3650, description="Lookback window in days (0 for all-time)"),
):
    """Per-market historical price series for one grouped product."""
    raw_g_id = unwrap_param(g_id)
    try:
        group_id = str(uuid_lib.UUID(raw_g_id))
    except (ValueError, AttributeError, TypeError):
        raise HTTPException(400, "Invalid group id")

    raw_days = unwrap_param(days)
    days_value: int | None = None if raw_days is None else int(raw_days)
    if days_value is not None and (days_value < 0 or days_value > 3650):
        raise HTTPException(422, "days must be between 0 and 3650")

    with get_cursor() as cur:
        history = get_group_price_history(cur, group_id=group_id, days=days_value)
    if history is None:
        raise HTTPException(404, "Product not found")
    return history


def _list_category_products(
    main_category: str,
    sub_category: str | None,
    *,
    page: int | object,
    per_page: PerPage | int | object,
    market: list[str] | None | object,
    on_sale: bool | object,
    sort: SortBy | str | object,
    order: SortDir | str | None | object,
) -> dict:
    if main_category not in CATEGORIES:
        raise HTTPException(404, "Main category not found")
    if sub_category is not None and sub_category not in CATEGORIES[main_category]:
        raise HTTPException(404, "Sub-category not found")

    page_value = max(1, int(unwrap_param(page)))
    raw_per_page = unwrap_param(per_page)
    per_page_value = int(getattr(raw_per_page, "value", raw_per_page))
    offset = per_page_value * (page_value - 1)
    active_markets = normalize_list_param(market)
    only_on_sale = unwrap_param(on_sale) is True
    order_by_sql = resolve_order_by(sort, order)

    base_clauses = ["main_category = %s"]
    base_params: list = [main_category]
    if sub_category is not None:
        base_clauses.append("sub_category = %s")
        base_params.append(sub_category)

    where_sql, filter_params = build_listing_filters(
        base_clauses,
        base_params,
        markets=active_markets,
        on_sale=only_on_sale,
    )

    with get_cursor() as cur:
        cur.execute(
            "SELECT total, subcategories FROM category_stats WHERE main_category = %s",
            (main_category,),
        )
        stats = cur.fetchone()
        category_total = int(stats["total"]) if stats else 0
        counts_by_sub = {
            item["sub_category"]: int(item["count"])
            for item in (stats["subcategories"] if stats and stats["subcategories"] else [])
        }
        subcategories = [
            {"sub_category": sc, "count": counts_by_sub.get(sc, 0)}
            for sc in CATEGORIES[main_category]
        ]

        precomputed_total: int | None = None
        if not active_markets and not only_on_sale:
            precomputed_total = (
                category_total if sub_category is None else counts_by_sub.get(sub_category, 0)
            )

        if precomputed_total == 0:
            rows, total = [], 0
        else:
            cur.execute(
                f"""
                SELECT group_id, group_name, main_category, sub_category, products
                FROM grouped_products
                WHERE {where_sql}
                ORDER BY {order_by_sql}
                LIMIT %s OFFSET %s
                """,
                (*filter_params, per_page_value, offset),
            )
            rows = cur.fetchall()
            if precomputed_total is not None:
                total = precomputed_total
            else:
                cur.execute(
                    f"SELECT COUNT(*) FROM grouped_products WHERE {where_sql}",
                    filter_params,
                )
                total = cur.fetchone()["count"]

    return {
        "total": total,
        "category_total": category_total,
        "subcategories": subcategories,
        "page": page_value,
        "per_page": per_page_value,
        "data": rows,
    }


@app.get("/{main_category}")
def get_main_category_products(
    main_category: str,
    page: int = Query(1, ge=1),
    per_page: PerPage = Query(PerPage.twelve),
    market: list[str] = Query(None),
    on_sale: bool = Query(False),
    sort: SortBy = Query(SortBy.name),
    order: SortDir | None = Query(None),
):
    return _list_category_products(
        main_category,
        None,
        page=page,
        per_page=per_page,
        market=market,
        on_sale=on_sale,
        sort=sort,
        order=order,
    )


@app.get("/{main_category}/{sub_category}")
def get_grouped_products(
    main_category: str,
    sub_category: str,
    page: int = Query(1, ge=1),
    per_page: PerPage = Query(PerPage.twelve),
    market: list[str] = Query(None),
    on_sale: bool = Query(False),
    sort: SortBy = Query(SortBy.name),
    order: SortDir | None = Query(None),
):
    return _list_category_products(
        main_category,
        sub_category,
        page=page,
        per_page=per_page,
        market=market,
        on_sale=on_sale,
        sort=sort,
        order=order,
    )
