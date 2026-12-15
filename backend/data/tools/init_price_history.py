"""Create public.product_price_history, trigger, and run Day-0 backfill."""

from __future__ import annotations

import argparse
import time
from typing import Any
from backend.data.db_utils import connect_to_db

CREATE_TABLE_SQL = "CREATE TABLE IF NOT EXISTS public.product_price_history (product_id uuid NOT NULL REFERENCES public.products(id) ON DELETE CASCADE, recorded_date date NOT NULL, price integer NOT NULL, regular_price integer, in_stock boolean NOT NULL DEFAULT true, CONSTRAINT product_price_history_pkey PRIMARY KEY (product_id, recorded_date), CONSTRAINT product_price_history_regular_price_chk CHECK (regular_price IS NULL OR regular_price > price));"
CREATE_TRIGGER_FUNCTION_SQL = "CREATE OR REPLACE FUNCTION public.products_record_price_history() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.price IS NULL THEN RETURN NEW; END IF; IF TG_OP = 'UPDATE' THEN IF (OLD.price, OLD.regular_price, OLD.in_stock) IS NOT DISTINCT FROM (NEW.price, NEW.regular_price, NEW.in_stock) THEN RETURN NEW; END IF; END IF; INSERT INTO public.product_price_history (product_id, recorded_date, price, regular_price, in_stock) VALUES (NEW.id, NEW.last_updated::date, NEW.price, NEW.regular_price, COALESCE(NEW.in_stock, true)) ON CONFLICT (product_id, recorded_date) DO UPDATE SET price = EXCLUDED.price, regular_price = EXCLUDED.regular_price, in_stock = EXCLUDED.in_stock; RETURN NEW; END; $$;"
CREATE_TRIGGER_SQL = "DROP TRIGGER IF EXISTS products_record_price_history_trg ON public.products; CREATE TRIGGER products_record_price_history_trg AFTER INSERT OR UPDATE OF price, regular_price, in_stock ON public.products FOR EACH ROW EXECUTE FUNCTION public.products_record_price_history();"
BACKFILL_SQL = "INSERT INTO public.product_price_history (product_id, recorded_date, price, regular_price, in_stock) SELECT p.id, p.last_updated::date, p.price, p.regular_price, COALESCE(p.in_stock, true) FROM public.products p WHERE p.price IS NOT NULL AND NOT EXISTS (SELECT 1 FROM public.product_price_history h WHERE h.product_id = p.id) ON CONFLICT (product_id, recorded_date) DO NOTHING;"
ANALYZE_SQL = "ANALYZE public.product_price_history;"


def inspect_price_history(conn) -> dict[str, Any]:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT to_regclass('public.product_price_history') IS NOT NULL, EXISTS (SELECT 1 FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = 'public' AND p.proname = 'products_record_price_history'), EXISTS (SELECT 1 FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'public' AND c.relname = 'products' AND t.tgname = 'products_record_price_history_trg' AND NOT t.tgisinternal)"
        )
        tbl, fn, trg = (bool(x) for x in cur.fetchone())
        cur.execute(
            "SELECT count(*)::bigint, count(*) FILTER (WHERE price IS NOT NULL)::bigint FROM public.products"
        )
        total, eligible = (int(v) for v in cur.fetchone())
        existing = 0
        pending = eligible
        if tbl:
            cur.execute(
                "SELECT (SELECT count(*)::bigint FROM public.product_price_history), (SELECT count(*)::bigint FROM public.products p WHERE p.price IS NOT NULL AND NOT EXISTS (SELECT 1 FROM public.product_price_history h WHERE h.product_id = p.id))"
            )
            existing, pending = (int(v) for v in cur.fetchone())
    return {
        "table_exists": tbl,
        "function_exists": fn,
        "trigger_exists": trg,
        "total_products": total,
        "eligible_products": eligible,
        "existing_history_rows": existing,
        "pending_backfill_rows": pending,
    }


def apply_price_history(conn) -> dict[str, Any]:
    try:
        with conn.cursor() as cur:
            for sql in (
                CREATE_TABLE_SQL,
                CREATE_TRIGGER_FUNCTION_SQL,
                CREATE_TRIGGER_SQL,
            ):
                cur.execute(sql)
            cur.execute(BACKFILL_SQL)
            backfilled = max(0, cur.rowcount or 0)
            cur.execute(ANALYZE_SQL)
            cur.execute("SELECT count(*)::bigint FROM public.product_price_history")
            total = int(cur.fetchone()[0])
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return {"applied": True, "backfilled_rows": backfilled, "total_history_rows": total}


def run_init(conn, *, apply: bool = False) -> dict[str, Any]:
    t0 = time.perf_counter()
    before = inspect_price_history(conn)
    print(
        f"Price history: table={before['table_exists']} fn={before['function_exists']} trg={before['trigger_exists']} | products={before['total_products']:,} eligible={before['eligible_products']:,} existing={before['existing_history_rows']:,} pending={before['pending_backfill_rows']:,}"
    )
    if not apply:
        print("DRY RUN: nothing written. Re-run with --apply to execute.")
        return {
            **before,
            "applied": False,
            "backfilled_rows": 0,
            "total_history_rows": before["existing_history_rows"],
        }
    res = apply_price_history(conn)
    print(
        f"Applied in {time.perf_counter() - t0:.2f}s (inserted {res['backfilled_rows']:,}; total {res['total_history_rows']:,})."
    )
    return {**before, **res}


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Create product_price_history schema, trigger, and Day-0 backfill."
    )
    g = p.add_mutually_exclusive_group()
    g.add_argument(
        "--dry-run", action="store_true", help="Inspect state without writing (default)"
    )
    g.add_argument(
        "--apply", action="store_true", help="Apply DDL and execute Day-0 backfill"
    )
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    conn = connect_to_db()
    try:
        run_init(conn, apply=bool(args.apply))
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
