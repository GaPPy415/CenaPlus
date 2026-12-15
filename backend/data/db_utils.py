"""Database helpers shared by pipeline stages and scrapers."""

import html
import os
import re
import time
from datetime import datetime
from typing import List

import psycopg2
from dotenv import find_dotenv, load_dotenv
from psycopg2.extras import RealDictCursor, execute_values

from backend.data.constants import CATEGORIES

_ETL_LOADTIME = "ETL_loadtime"
_LAST_UPDATED = "last_updated"
_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
READ_MODEL_MATVIEWS = ("grouped_products", "manufacturer_stats", "category_stats")


def _require_identifier(name: str) -> str:
    if not _IDENTIFIER_RE.match(name or ""):
        raise ValueError(f"Invalid SQL identifier: {name!r}")
    return name


def connect_to_db() -> psycopg2.extensions.connection:
    load_dotenv(find_dotenv())
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        database=os.getenv("POSTGRES_DB", "postgres"),
        user=os.getenv("POSTGRES_USER", "user"),
        password=os.getenv("POSTGRES_PASSWORD", "password"),
    )
    print(
        f"Connected to PostgreSQL at {os.getenv('POSTGRES_HOST', 'localhost')}:{os.getenv('POSTGRES_PORT', '5432')}, db '{os.getenv('POSTGRES_DB')}'"
    )
    return conn


def bulk_upsert_products_table(
    conn: psycopg2.extensions.connection, products: list, table: str = "products"
):
    if not products:
        return
    _require_identifier(table)
    columns = [_require_identifier(col) for col in products[0].keys()]
    updatable = [
        col for col in columns if col not in ("id", _ETL_LOADTIME, _LAST_UPDATED)
    ]
    if not updatable:
        conflict_clause = "DO NOTHING"
    else:
        assignments = [f"{col} = EXCLUDED.{col}" for col in updatable] + (
            [f"{_LAST_UPDATED} = EXCLUDED.{_LAST_UPDATED}"]
            if _LAST_UPDATED in columns
            else []
        )
        target_row = ", ".join(f"target.{col}" for col in updatable)
        excluded_row = ", ".join(f"EXCLUDED.{col}" for col in updatable)
        conflict_clause = f"DO UPDATE SET {', '.join(assignments)} WHERE ({target_row}) IS DISTINCT FROM ({excluded_row})"
    insert_sql = f"INSERT INTO {table} AS target ({', '.join(columns)}) VALUES %s ON CONFLICT (id) {conflict_clause}"
    data = [tuple(prod.get(col) for col in columns) for prod in products]
    with conn.cursor() as cursor:
        execute_values(cursor, insert_sql, data, page_size=5000)
    conn.commit()


def mark_out_of_stock_products_table(
    conn: psycopg2.extensions.connection,
    market: str,
    product_names: set,
    table: str = "products",
) -> int:
    _require_identifier(table)
    with conn.cursor() as cursor:
        cursor.execute(
            f"SELECT id, name FROM {table} WHERE market = %s AND in_stock = true",
            (market,),
        )
        ids_to_update = [
            row[0] for row in cursor.fetchall() if row[1] not in product_names
        ]
        if ids_to_update:
            cursor.execute(
                f"UPDATE {table} SET in_stock = false, last_updated = %s WHERE id = ANY(%s::uuid[])",
                (datetime.now(), ids_to_update),
            )
    conn.commit()
    return len(ids_to_update)


def refresh_read_views(
    conn: psycopg2.extensions.connection, *, concurrently: bool = True
) -> list[str]:
    refreshed: list[str] = []
    if not conn.autocommit:
        conn.commit()
    with conn.cursor() as cursor:
        cursor.execute(
            "SELECT matviewname, ispopulated FROM pg_matviews WHERE schemaname = 'public' AND matviewname = ANY(%s)",
            (list(READ_MODEL_MATVIEWS),),
        )
        present = dict(cursor.fetchall())
        for view_name in READ_MODEL_MATVIEWS:
            if view_name not in present:
                continue
            start = time.perf_counter()
            mode = "CONCURRENTLY " if (concurrently and present[view_name]) else ""
            cursor.execute(f"REFRESH MATERIALIZED VIEW {mode}public.{view_name}")
            cursor.execute(f"ANALYZE public.{view_name}")
            if not conn.autocommit:
                conn.commit()
            refreshed.append(view_name)
            print(
                f"Refreshed materialized view {view_name} ({mode.strip().lower() or 'blocking'}) in {time.perf_counter() - start:.2f}s"
            )
    return refreshed


def get_scraper_state(conn: psycopg2.extensions.connection, market: str) -> dict | None:
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("SELECT to_regclass('public.scraper_state') AS tbl")
        if cur.fetchone()["tbl"] is None:
            return None
        cur.execute(
            "SELECT last_source_marker, last_scraped_at, products_count FROM public.scraper_state WHERE market = %s",
            (market,),
        )
        row = cur.fetchone()
        return dict(row) if row else None


def upsert_scraper_state(
    conn: psycopg2.extensions.connection,
    market: str,
    source_marker: str | None,
    products_count: int,
    scraped_at: datetime | None = None,
) -> None:
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass('public.scraper_state')")
        if cur.fetchone()[0] is None:
            return
        cur.execute(
            "INSERT INTO public.scraper_state (market, last_source_marker, last_scraped_at, products_count) VALUES (%s, %s, %s, %s) "
            "ON CONFLICT (market) DO UPDATE SET last_source_marker = EXCLUDED.last_source_marker, last_scraped_at = EXCLUDED.last_scraped_at, products_count = EXCLUDED.products_count",
            (market, source_marker, scraped_at or datetime.now(), products_count),
        )
    if not conn.autocommit:
        conn.commit()


def save_products_to_products_table(
    conn: psycopg2.extensions.connection,
    market: str,
    products_to_upsert: list,
    all_product_names: set,
    *,
    close: bool = True,
):
    save_start = time.time()
    for prod in products_to_upsert:
        prod["name"] = html.unescape(prod["name"])
    names = {html.unescape(name) for name in all_product_names}
    if products_to_upsert:
        bulk_upsert_products_table(conn, products_to_upsert)
    print(f"Saved to PostgreSQL in {round(time.time() - save_start, 2)}s")
    mark_start = time.time()
    print(
        f"Marked {mark_out_of_stock_products_table(conn, market, names)} products out of stock in {round(time.time() - mark_start, 2)}s"
    )
    if os.getenv("CENAPLUS_SKIP_VIEW_REFRESH") != "1":
        refresh_read_views(conn)
    if close:
        conn.close()


def get_products_by_market(conn: psycopg2.extensions.connection, market: str) -> dict:
    with conn.cursor() as cursor:
        cursor.execute("SELECT id, name FROM products WHERE market = %s", (market,))
        return {(name, market): pk for pk, name in cursor.fetchall()}


def _categorize_row(row: dict) -> dict:
    return {
        "id": row["id"],
        "name": row["name"],
        "description": row["description"] or "",
        "market": row["market"],
    }


def load_products_to_categorize(
    conn: psycopg2.extensions.connection, limit: int = None
) -> List[dict]:
    products: List[dict] = []
    with conn.cursor(cursor_factory=RealDictCursor) as cursor:
        pending_sql = "SELECT id, name, description, market FROM products WHERE main_category IS NULL OR confidence IS NULL OR confidence < 0.5"
        cursor.execute(
            pending_sql + (" LIMIT %s" if limit else ""), (limit,) if limit else ()
        )
        products.extend(_categorize_row(row) for row in cursor.fetchall())
        pairs = [(main, sub) for main, subs in CATEGORIES.items() for sub in subs]
        cursor.execute(
            """SELECT p.id, p.name, p.description, p.market FROM products p
            WHERE p.main_category IS NOT NULL AND p.confidence IS NOT NULL AND p.confidence >= 0.5
              AND NOT EXISTS (SELECT 1 FROM unnest(%s::text[], %s::text[]) AS valid(main_cat, sub_cat)
                  WHERE valid.main_cat = p.main_category AND valid.sub_cat = p.sub_category)""",
            ([m for m, _ in pairs], [s for _, s in pairs]),
        )
        products.extend(_categorize_row(row) for row in cursor.fetchall())
    print(f"Total products to categorize: {len(products)}")
    return products


def batch_update_products(
    conn: psycopg2.extensions.connection,
    products: List[dict],
    fields_to_update: List[str],
    batch_size: int = 500,
):
    if not products:
        return
    cols = [_require_identifier(col) for col in fields_to_update]
    update_sql = f"UPDATE products AS p SET {', '.join(f'{c} = v.{c}' for c in cols)} FROM (VALUES %s) AS v({', '.join(cols + ['id'])}) WHERE p.id = v.id::uuid"
    with conn.cursor() as cursor:
        for i in range(0, len(products), batch_size):
            execute_values(
                cursor,
                update_sql,
                [
                    tuple([p.get(c) for c in cols] + [p["id"]])
                    for p in products[i : i + batch_size]
                ],
                page_size=batch_size,
            )
            conn.commit()


def save_categorizations_to_db(
    conn: psycopg2.extensions.connection, products: List[dict], batch_size: int = 500
):
    products = [p for p in products if p.get("categorization")]
    print(f"\nSaving {len(products)} categorizations to database...")
    if not products:
        print("   Updated: 0")
        return 0
    updates = [
        {
            "id": str(p["id"]),
            "main_category": p["categorization"].get("main_category"),
            "sub_category": p["categorization"].get("sub_category"),
            "confidence": p["categorization"].get("sub_confidence"),
            "categorized_at": datetime.now(),
        }
        for p in products
    ]
    batch_update_products(
        conn,
        updates,
        ["main_category", "sub_category", "confidence", "categorized_at"],
        batch_size,
    )
    print(f"   Updated: {len(products)}")
    return len(products)
