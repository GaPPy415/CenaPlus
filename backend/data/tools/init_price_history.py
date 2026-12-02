"""Roll out `product_price_history` schema, trigger, and Day-0 baseline backfill.

Safe to re-run (strictly idempotent):
- Creates `public.product_price_history` if it does not exist.
- Creates/replaces `public.products_record_price_history()` and recreates
  `products_record_price_history_trg` on `public.products`.
- Backfills one Day-0 baseline row per existing product (`price IS NOT NULL`)
  using `last_updated::date`, guarded by both `NOT EXISTS` and
  `ON CONFLICT (product_id, recorded_date) DO NOTHING`.

Usage:
    python -m backend.data.tools.init_price_history              # dry-run (default)
    python -m backend.data.tools.init_price_history --dry-run
    python -m backend.data.tools.init_price_history --apply
"""

from __future__ import annotations

import argparse
import re
import time
from typing import Any

from backend.data.db_utils import connect_to_db

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_QUALIFIED_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$")


def _require_ident(name: str) -> str:
    if not _IDENT_RE.match(name or ""):
        raise ValueError(f"Invalid SQL identifier: {name!r}")
    return name


def _require_qualified_ident(name: str) -> str:
    if not _QUALIFIED_IDENT_RE.match(name or ""):
        raise ValueError(f"Invalid SQL qualified identifier: {name!r}")
    return name


def build_create_table_sql(
    *,
    history_table: str = "public.product_price_history",
    products_table: str = "public.products",
    constraint_prefix: str = "product_price_history",
    temp: bool = False,
) -> str:
    _require_qualified_ident(history_table)
    _require_qualified_ident(products_table)
    _require_ident(constraint_prefix)
    table_kw = "TEMP TABLE" if temp else "TABLE"
    return (
        f"CREATE {table_kw} IF NOT EXISTS {history_table} (\n"
        f"    product_id    uuid    NOT NULL REFERENCES {products_table}(id) ON DELETE CASCADE,\n"
        f"    recorded_date date    NOT NULL,\n"
        f"    price         integer NOT NULL,\n"
        f"    regular_price integer,\n"
        f"    in_stock      boolean NOT NULL DEFAULT true,\n"
        f"    CONSTRAINT {constraint_prefix}_pkey PRIMARY KEY (product_id, recorded_date),\n"
        f"    CONSTRAINT {constraint_prefix}_regular_price_chk\n"
        f"        CHECK (regular_price IS NULL OR regular_price > price)\n"
        f");"
    )


def build_trigger_function_sql(
    *,
    function_name: str = "public.products_record_price_history",
    history_table: str = "public.product_price_history",
) -> str:
    _require_qualified_ident(function_name)
    _require_qualified_ident(history_table)
    return (
        f"CREATE OR REPLACE FUNCTION {function_name}() RETURNS trigger\n"
        f"LANGUAGE plpgsql AS $$\n"
        f"BEGIN\n"
        f"    IF NEW.price IS NULL THEN\n"
        f"        RETURN NEW;\n"
        f"    END IF;\n"
        f"\n"
        f"    IF TG_OP = 'UPDATE' THEN\n"
        f"        IF (OLD.price, OLD.regular_price, OLD.in_stock)\n"
        f"           IS NOT DISTINCT FROM\n"
        f"           (NEW.price, NEW.regular_price, NEW.in_stock)\n"
        f"        THEN\n"
        f"            RETURN NEW;\n"
        f"        END IF;\n"
        f"    END IF;\n"
        f"\n"
        f"    INSERT INTO {history_table} (\n"
        f"        product_id, recorded_date, price, regular_price, in_stock\n"
        f"    )\n"
        f"    VALUES (\n"
        f"        NEW.id,\n"
        f"        NEW.last_updated::date,\n"
        f"        NEW.price,\n"
        f"        NEW.regular_price,\n"
        f"        COALESCE(NEW.in_stock, true)\n"
        f"    )\n"
        f"    ON CONFLICT (product_id, recorded_date) DO UPDATE SET\n"
        f"        price = EXCLUDED.price,\n"
        f"        regular_price = EXCLUDED.regular_price,\n"
        f"        in_stock = EXCLUDED.in_stock;\n"
        f"\n"
        f"    RETURN NEW;\n"
        f"END;\n"
        f"$$;"
    )


def build_create_trigger_sql(
    *,
    trigger_name: str = "products_record_price_history_trg",
    products_table: str = "public.products",
    function_name: str = "public.products_record_price_history",
) -> str:
    _require_ident(trigger_name)
    _require_qualified_ident(products_table)
    _require_qualified_ident(function_name)
    return (
        f"DROP TRIGGER IF EXISTS {trigger_name} ON {products_table};\n"
        f"CREATE TRIGGER {trigger_name}\n"
        f"    AFTER INSERT OR UPDATE OF price, regular_price, in_stock ON {products_table}\n"
        f"    FOR EACH ROW\n"
        f"    EXECUTE FUNCTION {function_name}();"
    )


def build_ddl_sql(
    *,
    history_table: str = "public.product_price_history",
    products_table: str = "public.products",
    function_name: str = "public.products_record_price_history",
    trigger_name: str = "products_record_price_history_trg",
    constraint_prefix: str = "product_price_history",
    temp: bool = False,
) -> str:
    return "\n\n".join(
        (
            build_create_table_sql(
                history_table=history_table,
                products_table=products_table,
                constraint_prefix=constraint_prefix,
                temp=temp,
            ),
            build_trigger_function_sql(
                function_name=function_name,
                history_table=history_table,
            ),
            build_create_trigger_sql(
                trigger_name=trigger_name,
                products_table=products_table,
                function_name=function_name,
            ),
        )
    )


def build_backfill_sql(
    *,
    history_table: str = "public.product_price_history",
    products_table: str = "public.products",
) -> str:
    _require_qualified_ident(history_table)
    _require_qualified_ident(products_table)
    return (
        f"INSERT INTO {history_table} (\n"
        f"    product_id, recorded_date, price, regular_price, in_stock\n"
        f")\n"
        f"SELECT\n"
        f"    p.id,\n"
        f"    p.last_updated::date,\n"
        f"    p.price,\n"
        f"    p.regular_price,\n"
        f"    COALESCE(p.in_stock, true)\n"
        f"FROM {products_table} p\n"
        f"WHERE p.price IS NOT NULL\n"
        f"  AND NOT EXISTS (\n"
        f"      SELECT 1\n"
        f"      FROM {history_table} h\n"
        f"      WHERE h.product_id = p.id\n"
        f"  )\n"
        f"ON CONFLICT (product_id, recorded_date) DO NOTHING;"
    )


CREATE_TABLE_SQL = build_create_table_sql()
CREATE_TRIGGER_FUNCTION_SQL = build_trigger_function_sql()
CREATE_TRIGGER_SQL = build_create_trigger_sql()
DDL_SQL = build_ddl_sql()
BACKFILL_SQL = build_backfill_sql()
ANALYZE_SQL = "ANALYZE public.product_price_history;"


def inspect_price_history(conn) -> dict[str, Any]:
    """Read-only inspection of current price-history objects and backfill counts."""
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass('public.product_price_history') IS NOT NULL")
        table_exists = bool(cur.fetchone()[0])

        cur.execute(
            """
            SELECT EXISTS (
                SELECT 1
                FROM pg_proc p
                JOIN pg_namespace n ON n.oid = p.pronamespace
                WHERE n.nspname = 'public'
                  AND p.proname = 'products_record_price_history'
            )
            """
        )
        function_exists = bool(cur.fetchone()[0])

        cur.execute(
            """
            SELECT EXISTS (
                SELECT 1
                FROM pg_trigger t
                JOIN pg_class c ON c.oid = t.tgrelid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = 'public'
                  AND c.relname = 'products'
                  AND t.tgname = 'products_record_price_history_trg'
                  AND NOT t.tgisinternal
            )
            """
        )
        trigger_exists = bool(cur.fetchone()[0])

        cur.execute(
            """
            SELECT count(*)::bigint,
                   count(*) FILTER (WHERE price IS NOT NULL)::bigint
            FROM public.products
            """
        )
        total_products, eligible_products = (int(v) for v in cur.fetchone())

        if table_exists:
            cur.execute("SELECT count(*)::bigint FROM public.product_price_history")
            existing_history_rows = int(cur.fetchone()[0])

            cur.execute(
                """
                SELECT count(*)::bigint
                FROM public.products p
                WHERE p.price IS NOT NULL
                  AND NOT EXISTS (
                      SELECT 1
                      FROM public.product_price_history h
                      WHERE h.product_id = p.id
                  )
                """
            )
            pending_backfill_rows = int(cur.fetchone()[0])
        else:
            existing_history_rows = 0
            pending_backfill_rows = eligible_products

    return {
        "table_exists": table_exists,
        "function_exists": function_exists,
        "trigger_exists": trigger_exists,
        "total_products": total_products,
        "eligible_products": eligible_products,
        "existing_history_rows": existing_history_rows,
        "pending_backfill_rows": pending_backfill_rows,
    }


def apply_price_history(conn) -> dict[str, Any]:
    """Apply idempotent DDL and run the Day-0 baseline backfill in one transaction."""
    try:
        with conn.cursor() as cur:
            cur.execute(CREATE_TABLE_SQL)
            cur.execute(CREATE_TRIGGER_FUNCTION_SQL)
            cur.execute(CREATE_TRIGGER_SQL)
            cur.execute(BACKFILL_SQL)
            backfilled_rows = (
                cur.rowcount if cur.rowcount is not None and cur.rowcount >= 0 else 0
            )
            cur.execute(ANALYZE_SQL)
            cur.execute("SELECT count(*)::bigint FROM public.product_price_history")
            total_history_rows = int(cur.fetchone()[0])
        conn.commit()
    except Exception:
        conn.rollback()
        raise

    return {
        "applied": True,
        "backfilled_rows": backfilled_rows,
        "total_history_rows": total_history_rows,
    }


def run_init(conn, *, apply: bool = False) -> dict[str, Any]:
    """Inspect current state and either report dry-run plan or apply DDL + backfill."""
    t0 = time.perf_counter()
    before = inspect_price_history(conn)

    print("Price history schema status:")
    print(
        f"  table public.product_price_history: "
        f"{'exists' if before['table_exists'] else 'missing (will create)'}"
    )
    print(
        f"  function public.products_record_price_history(): "
        f"{'exists (will replace)' if before['function_exists'] else 'missing (will create)'}"
    )
    print(
        f"  trigger products_record_price_history_trg: "
        f"{'exists (will recreate)' if before['trigger_exists'] else 'missing (will create)'}"
    )
    print(
        f"  products: {before['total_products']:,} total | "
        f"{before['eligible_products']:,} with price | "
        f"{before['existing_history_rows']:,} existing history rows | "
        f"{before['pending_backfill_rows']:,} pending Day-0 backfill"
    )

    if not apply:
        print("\nDRY RUN - nothing written. Re-run with --apply to execute.")
        return {
            **before,
            "applied": False,
            "backfilled_rows": 0,
            "total_history_rows": before["existing_history_rows"],
        }

    result = apply_price_history(conn)
    elapsed = time.perf_counter() - t0
    print(
        f"\nApplied price history DDL + Day-0 backfill in {elapsed:.2f}s "
        f"(inserted {result['backfilled_rows']:,} baseline rows; "
        f"{result['total_history_rows']:,} total rows in public.product_price_history)."
    )
    return {**before, **result}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Create public.product_price_history, trigger, and run idempotent "
            "Day-0 baseline backfill."
        )
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--dry-run",
        action="store_true",
        help="Inspect schema state and report backfill counts without writing (default)",
    )
    mode.add_argument(
        "--apply",
        action="store_true",
        help="Apply idempotent DDL and execute the Day-0 baseline backfill",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    conn = connect_to_db()
    try:
        run_init(conn, apply=bool(args.apply))
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
