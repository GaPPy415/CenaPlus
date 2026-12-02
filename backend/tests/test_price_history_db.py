"""Tests for `product_price_history` schema, trigger, and rollout/backfill CLI.

Runs two layers:
1. Offline contract & mocked-DB tests (always run): verify exact DDL alignment
   between `init/00_schema.sql` and `backend/data/tools/init_price_history.py`,
   SQL identifier guards, `--dry-run` (default) read-only behavior, `--apply`
   execution/commit/rollback semantics, and CLI flag handling.
2. Live PostgreSQL tests (require Postgres from `.env`; skipped cleanly when
   unreachable): run against session-local TEMP tables + `pg_temp` trigger
   functions so live `public.*` tables are never mutated.

    python -m unittest backend.tests.test_price_history_db
"""

from __future__ import annotations

import io
import unittest
import uuid
from contextlib import redirect_stderr, redirect_stdout
from datetime import date, datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock, patch

import psycopg2

from backend.data.db_utils import (
    bulk_upsert_products_table,
    connect_to_db,
    mark_out_of_stock_products_table,
)
from backend.data.tools import init_price_history as tool

REPO_ROOT = Path(__file__).resolve().parents[2]
SCHEMA_PATH = REPO_ROOT / "init" / "00_schema.sql"

MARKET = "test_market"
DAY1_TS = datetime(2025, 1, 1, 8, 0, 0)
DAY1_LATER_TS = datetime(2025, 1, 1, 14, 30, 0)
DAY1_EVENING_TS = datetime(2025, 1, 1, 19, 0, 0)
DAY2_TS = datetime(2025, 1, 2, 8, 0, 0)
DAY3_TS = datetime(2025, 1, 3, 8, 0, 0)
DAY4_TS = datetime(2025, 1, 4, 8, 0, 0)
DAY5_TS = datetime(2025, 1, 5, 8, 0, 0)

_FALLBACK_TIMESTAMPS_FN_SQL = """
CREATE OR REPLACE FUNCTION pg_temp._tmp_ph_set_timestamps() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        NEW.etl_loadtime := COALESCE(NEW.etl_loadtime, now());
        NEW.last_updated := COALESCE(NEW.last_updated, NEW.etl_loadtime);
        RETURN NEW;
    END IF;

    NEW.etl_loadtime := OLD.etl_loadtime;

    IF (NEW.name, NEW.description, NEW.price, NEW.regular_price, NEW.singular_price,
        NEW.in_stock, NEW.image, NEW.link, NEW.market)
       IS DISTINCT FROM
       (OLD.name, OLD.description, OLD.price, OLD.regular_price, OLD.singular_price,
        OLD.in_stock, OLD.image, OLD.link, OLD.market)
    THEN
        IF NEW.last_updated IS NOT DISTINCT FROM OLD.last_updated THEN
            NEW.last_updated := localtimestamp;
        END IF;
    ELSE
        NEW.last_updated := OLD.last_updated;
    END IF;

    RETURN NEW;
END;
$$;
"""


def _conn_or_none():
    try:
        return connect_to_db()
    except Exception:
        return None


class _FakeCursor:
    """Minimal scripted cursor for offline tests of `init_price_history.py`."""

    def __init__(self, fetchone_results=None, rowcounts=None, fail_on_substring=None):
        self._fetchone_results = list(fetchone_results or [])
        self._rowcounts = list(rowcounts or [])
        self._fail_on_substring = fail_on_substring
        self.executed: list[str] = []
        self.rowcount = -1

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def execute(self, sql, params=None):
        sql_str = str(sql)
        self.executed.append(sql_str)
        if self._fail_on_substring and self._fail_on_substring in sql_str:
            raise RuntimeError("simulated database failure")
        if self._rowcounts and sql_str.lstrip().upper().startswith("INSERT"):
            self.rowcount = self._rowcounts.pop(0)
        else:
            self.rowcount = -1

    def fetchone(self):
        if not self._fetchone_results:
            raise AssertionError("Unexpected fetchone() with no scripted result")
        return self._fetchone_results.pop(0)


class _FakeConn:
    def __init__(self, cursor: _FakeCursor):
        self._cursor = cursor
        self.commit = MagicMock()
        self.rollback = MagicMock()
        self.close = MagicMock()

    def cursor(self):
        return self._cursor


class PriceHistorySchemaAndToolTests(unittest.TestCase):
    """Offline contract tests for `00_schema.sql` and `init_price_history.py`."""

    @classmethod
    def setUpClass(cls):
        cls.schema_sql = SCHEMA_PATH.read_text(encoding="utf-8").replace("\r\n", "\n")

    def test_schema_sql_contains_tool_ddl_verbatim(self):
        self.assertIn(tool.CREATE_TABLE_SQL, self.schema_sql)
        self.assertIn(tool.CREATE_TRIGGER_FUNCTION_SQL, self.schema_sql)
        self.assertIn(tool.CREATE_TRIGGER_SQL, self.schema_sql)
        self.assertIn("ANALYZE public.product_price_history;", self.schema_sql)

    def test_table_and_trigger_contract_clauses(self):
        table_sql = tool.CREATE_TABLE_SQL
        self.assertIn("CREATE TABLE IF NOT EXISTS public.product_price_history", table_sql)
        self.assertIn(
            "product_id    uuid    NOT NULL REFERENCES public.products(id) ON DELETE CASCADE",
            table_sql,
        )
        self.assertIn("recorded_date date    NOT NULL", table_sql)
        self.assertIn("price         integer NOT NULL", table_sql)
        self.assertIn("regular_price integer", table_sql)
        self.assertIn("in_stock      boolean NOT NULL DEFAULT true", table_sql)
        self.assertIn(
            "CONSTRAINT product_price_history_pkey PRIMARY KEY (product_id, recorded_date)",
            table_sql,
        )
        self.assertIn(
            "CONSTRAINT product_price_history_regular_price_chk\n"
            "        CHECK (regular_price IS NULL OR regular_price > price)",
            table_sql,
        )

        fn_sql = tool.CREATE_TRIGGER_FUNCTION_SQL
        self.assertIn("IF NEW.price IS NULL THEN", fn_sql)
        # Nested IF avoids PG "record \"old\" is not assigned yet" error on INSERT.
        self.assertIn("IF TG_OP = 'UPDATE' THEN", fn_sql)
        self.assertNotIn("IF TG_OP = 'UPDATE' AND", fn_sql)
        self.assertIn("(OLD.price, OLD.regular_price, OLD.in_stock)", fn_sql)
        self.assertIn("IS NOT DISTINCT FROM", fn_sql)
        self.assertIn("(NEW.price, NEW.regular_price, NEW.in_stock)", fn_sql)
        self.assertIn("NEW.last_updated::date", fn_sql)
        self.assertIn("COALESCE(NEW.in_stock, true)", fn_sql)
        self.assertIn("ON CONFLICT (product_id, recorded_date) DO UPDATE SET", fn_sql)
        # No extra prior-row SELECT/DELETE revert logic.
        self.assertNotIn("SELECT ", fn_sql.upper())
        self.assertNotIn("DELETE ", fn_sql.upper())

        trg_sql = tool.CREATE_TRIGGER_SQL
        self.assertIn(
            "DROP TRIGGER IF EXISTS products_record_price_history_trg ON public.products;",
            trg_sql,
        )
        self.assertIn(
            "AFTER INSERT OR UPDATE OF price, regular_price, in_stock ON public.products",
            trg_sql,
        )
        self.assertIn("EXECUTE FUNCTION public.products_record_price_history();", trg_sql)

    def test_backfill_sql_contract(self):
        sql = tool.BACKFILL_SQL
        self.assertIn("INSERT INTO public.product_price_history", sql)
        self.assertIn("p.last_updated::date", sql)
        self.assertIn("COALESCE(p.in_stock, true)", sql)
        self.assertIn("WHERE p.price IS NOT NULL", sql)
        self.assertIn("NOT EXISTS (", sql)
        self.assertIn("FROM public.product_price_history h", sql)
        self.assertIn("WHERE h.product_id = p.id", sql)
        self.assertIn("ON CONFLICT (product_id, recorded_date) DO NOTHING;", sql)

    def test_sql_builders_reject_invalid_identifiers(self):
        with self.assertRaises(ValueError):
            tool.build_create_table_sql(history_table="public.x; DROP TABLE products")
        with self.assertRaises(ValueError):
            tool.build_create_table_sql(constraint_prefix="bad.name")
        with self.assertRaises(ValueError):
            tool.build_trigger_function_sql(function_name="fn(); --")
        with self.assertRaises(ValueError):
            tool.build_create_trigger_sql(trigger_name="trg; DROP TABLE x")
        with self.assertRaises(ValueError):
            tool.build_backfill_sql(products_table="products WHERE 1=1")

    def test_dry_run_when_table_missing_does_not_mutate_or_commit(self):
        cur = _FakeCursor(
            fetchone_results=[
                (False,),  # table_exists
                (False,),  # function_exists
                (False,),  # trigger_exists
                (120, 115),  # total_products, eligible_products
            ]
        )
        conn = _FakeConn(cur)

        buf = io.StringIO()
        with redirect_stdout(buf):
            result = tool.run_init(conn, apply=False)

        self.assertFalse(result["applied"])
        self.assertFalse(result["table_exists"])
        self.assertEqual(result["total_products"], 120)
        self.assertEqual(result["eligible_products"], 115)
        self.assertEqual(result["existing_history_rows"], 0)
        self.assertEqual(result["pending_backfill_rows"], 115)
        self.assertEqual(result["backfilled_rows"], 0)
        self.assertEqual(conn.commit.call_count, 0)
        self.assertEqual(conn.rollback.call_count, 0)
        for stmt in cur.executed:
            self.assertTrue(
                stmt.lstrip().upper().startswith("SELECT"),
                f"Dry-run must execute SELECT only, saw: {stmt!r}",
            )
        self.assertIn("DRY RUN", buf.getvalue())

    def test_dry_run_when_table_exists_queries_pending_without_mutating(self):
        cur = _FakeCursor(
            fetchone_results=[
                (True,),   # table_exists
                (True,),   # function_exists
                (True,),   # trigger_exists
                (120, 115),
                (100,),    # existing_history_rows
                (15,),     # pending_backfill_rows
            ]
        )
        conn = _FakeConn(cur)

        with redirect_stdout(io.StringIO()):
            result = tool.run_init(conn, apply=False)

        self.assertFalse(result["applied"])
        self.assertTrue(result["table_exists"])
        self.assertEqual(result["existing_history_rows"], 100)
        self.assertEqual(result["pending_backfill_rows"], 15)
        self.assertEqual(result["total_history_rows"], 100)
        self.assertEqual(conn.commit.call_count, 0)
        self.assertEqual(len(cur.executed), 6)

    def test_apply_executes_ddl_backfill_analyze_and_commits(self):
        cur = _FakeCursor(
            fetchone_results=[
                (False,),    # inspect: table_exists
                (False,),    # inspect: function_exists
                (False,),    # inspect: trigger_exists
                (50, 48),    # inspect: total, eligible
                (48,),       # post-apply count(*)
            ],
            rowcounts=[48],
        )
        conn = _FakeConn(cur)

        with redirect_stdout(io.StringIO()):
            result = tool.run_init(conn, apply=True)

        self.assertTrue(result["applied"])
        self.assertEqual(result["backfilled_rows"], 48)
        self.assertEqual(result["total_history_rows"], 48)
        conn.commit.assert_called_once()
        conn.rollback.assert_not_called()

        write_stmts = cur.executed[4:]
        self.assertEqual(write_stmts[0], tool.CREATE_TABLE_SQL)
        self.assertEqual(write_stmts[1], tool.CREATE_TRIGGER_FUNCTION_SQL)
        self.assertEqual(write_stmts[2], tool.CREATE_TRIGGER_SQL)
        self.assertEqual(write_stmts[3], tool.BACKFILL_SQL)
        self.assertEqual(write_stmts[4], tool.ANALYZE_SQL)

    def test_apply_rolls_back_on_error(self):
        cur = _FakeCursor(fail_on_substring="ON CONFLICT (product_id, recorded_date) DO NOTHING")
        conn = _FakeConn(cur)

        with self.assertRaises(RuntimeError):
            tool.apply_price_history(conn)

        conn.rollback.assert_called_once()
        conn.commit.assert_not_called()

    def test_cli_flag_defaults_and_mutual_exclusion(self):
        fake_conn = _FakeConn(_FakeCursor())

        with patch.object(tool, "connect_to_db", return_value=fake_conn), patch.object(
            tool, "run_init"
        ) as mock_run:
            rc = tool.main([])
            self.assertEqual(rc, 0)
            mock_run.assert_called_once_with(fake_conn, apply=False)
            fake_conn.close.assert_called_once()

        fake_conn.close.reset_mock()
        with patch.object(tool, "connect_to_db", return_value=fake_conn), patch.object(
            tool, "run_init"
        ) as mock_run:
            rc = tool.main(["--dry-run"])
            self.assertEqual(rc, 0)
            mock_run.assert_called_once_with(fake_conn, apply=False)
            fake_conn.close.assert_called_once()

        fake_conn.close.reset_mock()
        with patch.object(tool, "connect_to_db", return_value=fake_conn), patch.object(
            tool, "run_init"
        ) as mock_run:
            rc = tool.main(["--apply"])
            self.assertEqual(rc, 0)
            mock_run.assert_called_once_with(fake_conn, apply=True)
            fake_conn.close.assert_called_once()

        with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as ctx:
            tool.build_parser().parse_args(["--dry-run", "--apply"])
        self.assertEqual(ctx.exception.code, 2)


class PriceHistoryTriggerDbTests(unittest.TestCase):
    """Real PostgreSQL trigger tests on session-local TEMP tables."""

    PRODUCTS_TABLE = "_tmp_ph_products"
    HISTORY_TABLE = "_tmp_ph_history"
    TRIGGER_FN = "pg_temp._tmp_products_record_price_history"
    TRIGGER_NAME = "products_record_price_history_trg"

    @classmethod
    def setUpClass(cls):
        cls.conn = _conn_or_none()
        if cls.conn is None:
            raise unittest.SkipTest("PostgreSQL is not reachable")
        cls.cursor = cls.conn.cursor()

        cls.cursor.execute(f"DROP TABLE IF EXISTS {cls.HISTORY_TABLE}")
        cls.cursor.execute(f"DROP TABLE IF EXISTS {cls.PRODUCTS_TABLE}")
        cls.cursor.execute(
            f"""
            CREATE TEMP TABLE {cls.PRODUCTS_TABLE} (
                id             uuid PRIMARY KEY,
                group_id       uuid,
                name           text,
                description    text,
                price          integer,
                regular_price  integer,
                singular_price text,
                in_stock       boolean,
                image          text,
                link           text,
                main_category  text,
                sub_category   text,
                market         text,
                etl_loadtime   timestamp NOT NULL DEFAULT now(),
                last_updated   timestamp NOT NULL DEFAULT now(),
                CONSTRAINT _tmp_ph_products_regular_price_chk
                    CHECK (regular_price IS NULL OR (price IS NOT NULL AND regular_price > price))
            )
            """
        )

        cls.cursor.execute(
            """
            SELECT EXISTS (
                SELECT 1
                FROM pg_proc p
                JOIN pg_namespace n ON n.oid = p.pronamespace
                WHERE n.nspname = 'public'
                  AND p.proname = 'products_set_timestamps'
            )
            """
        )
        if cls.cursor.fetchone()[0]:
            ts_fn = "public.products_set_timestamps"
        else:
            cls.cursor.execute(_FALLBACK_TIMESTAMPS_FN_SQL)
            ts_fn = "pg_temp._tmp_ph_set_timestamps"

        cls.cursor.execute(
            f"""
            CREATE TRIGGER products_set_timestamps_trg
                BEFORE INSERT OR UPDATE ON {cls.PRODUCTS_TABLE}
                FOR EACH ROW
                EXECUTE FUNCTION {ts_fn}()
            """
        )

        cls.cursor.execute(
            tool.build_create_table_sql(
                history_table=cls.HISTORY_TABLE,
                products_table=cls.PRODUCTS_TABLE,
                constraint_prefix=cls.HISTORY_TABLE,
                temp=True,
            )
        )
        cls.cursor.execute(
            tool.build_trigger_function_sql(
                function_name=cls.TRIGGER_FN,
                history_table=cls.HISTORY_TABLE,
            )
        )
        cls.cursor.execute(
            tool.build_create_trigger_sql(
                trigger_name=cls.TRIGGER_NAME,
                products_table=cls.PRODUCTS_TABLE,
                function_name=cls.TRIGGER_FN,
            )
        )
        cls.conn.commit()

    @classmethod
    def tearDownClass(cls):
        if getattr(cls, "conn", None) is not None:
            cls.conn.rollback()
            cls.cursor.execute(f"DROP TABLE IF EXISTS {cls.HISTORY_TABLE}")
            cls.cursor.execute(f"DROP TABLE IF EXISTS {cls.PRODUCTS_TABLE}")
            cls.conn.commit()
            cls.conn.close()

    def setUp(self):
        self.conn.rollback()
        self.cursor.execute(f"DELETE FROM {self.HISTORY_TABLE}")
        self.cursor.execute(f"DELETE FROM {self.PRODUCTS_TABLE}")
        self.conn.commit()
        self.row_id = str(uuid.uuid4())

    def _payload(self, **overrides):
        row = {
            "id": self.row_id,
            "name": "Млеко 1л",
            "price": 50,
            "regular_price": None,
            "singular_price": "50 ден/л",
            "description": "Млечни производи",
            "in_stock": True,
            "image": "https://example.test/a.jpg",
            "link": "https://example.test/p/1",
            "market": MARKET,
            "ETL_loadtime": DAY1_TS,
            "last_updated": DAY1_TS,
        }
        row.update(overrides)
        return row

    def _history(self, product_id: str | None = None):
        pid = product_id or self.row_id
        self.cursor.execute(
            f"""
            SELECT recorded_date, price, regular_price, in_stock
            FROM {self.HISTORY_TABLE}
            WHERE product_id = %s
            ORDER BY recorded_date ASC
            """,
            (pid,),
        )
        return self.cursor.fetchall()

    def test_insert_logs_one_row(self):
        bulk_upsert_products_table(self.conn, [self._payload()], table=self.PRODUCTS_TABLE)

        self.assertEqual(
            self._history(),
            [(date(2025, 1, 1), 50, None, True)],
        )

    def test_unchanged_reupsert_logs_zero_new_rows(self):
        bulk_upsert_products_table(self.conn, [self._payload()], table=self.PRODUCTS_TABLE)
        bulk_upsert_products_table(
            self.conn,
            [self._payload(ETL_loadtime=DAY2_TS, last_updated=DAY2_TS)],
            table=self.PRODUCTS_TABLE,
        )

        # Direct no-op UPDATE touching price column with identical value must also log 0 rows.
        self.cursor.execute(
            f"UPDATE {self.PRODUCTS_TABLE} SET price = 50, last_updated = %s WHERE id = %s",
            (DAY3_TS, self.row_id),
        )
        self.conn.commit()

        self.assertEqual(
            self._history(),
            [(date(2025, 1, 1), 50, None, True)],
        )

    def test_non_price_updates_log_zero_rows(self):
        bulk_upsert_products_table(self.conn, [self._payload()], table=self.PRODUCTS_TABLE)

        # Scraper upsert changing image/link/description bumps last_updated to DAY2,
        # but price/regular_price/in_stock did not change -> 0 history rows added.
        bulk_upsert_products_table(
            self.conn,
            [
                self._payload(
                    image="https://example.test/b.jpg",
                    link="https://example.test/p/2",
                    description="Ново описание",
                    ETL_loadtime=DAY2_TS,
                    last_updated=DAY2_TS,
                )
            ],
            table=self.PRODUCTS_TABLE,
        )

        # Verify the non-price scraper update really ran and moved last_updated.
        self.cursor.execute(
            f"SELECT last_updated FROM {self.PRODUCTS_TABLE} WHERE id = %s",
            (self.row_id,),
        )
        self.assertEqual(self.cursor.fetchone()[0], DAY2_TS)

        # Pipeline updates touching main_category/sub_category/group_id -> 0 history rows added.
        self.cursor.execute(
            f"""
            UPDATE {self.PRODUCTS_TABLE}
            SET main_category = %s, sub_category = %s, group_id = %s
            WHERE id = %s
            """,
            ("Млечни производи", "Млеко", str(uuid.uuid4()), self.row_id),
        )
        self.conn.commit()

        self.assertEqual(
            self._history(),
            [(date(2025, 1, 1), 50, None, True)],
        )

    def test_price_change_on_new_date_logs_one_new_row(self):
        bulk_upsert_products_table(self.conn, [self._payload()], table=self.PRODUCTS_TABLE)
        bulk_upsert_products_table(
            self.conn,
            [self._payload(price=60, ETL_loadtime=DAY2_TS, last_updated=DAY2_TS)],
            table=self.PRODUCTS_TABLE,
        )

        self.assertEqual(
            self._history(),
            [
                (date(2025, 1, 1), 50, None, True),
                (date(2025, 1, 2), 60, None, True),
            ],
        )

    def test_direct_price_update_uses_before_trigger_timestamp_date(self):
        bulk_upsert_products_table(self.conn, [self._payload()], table=self.PRODUCTS_TABLE)

        self.cursor.execute(
            f"UPDATE {self.PRODUCTS_TABLE} SET price = 55 WHERE id = %s",
            (self.row_id,),
        )
        self.conn.commit()

        self.cursor.execute(
            f"SELECT last_updated FROM {self.PRODUCTS_TABLE} WHERE id = %s",
            (self.row_id,),
        )
        updated_date = self.cursor.fetchone()[0].date()

        self.assertEqual(
            self._history(),
            [
                (date(2025, 1, 1), 50, None, True),
                (updated_date, 55, None, True),
            ],
        )

    def test_regular_price_sale_start_and_end_logs_rows(self):
        bulk_upsert_products_table(self.conn, [self._payload()], table=self.PRODUCTS_TABLE)

        # Sale starts: 50 -> 40 (regular_price=50)
        bulk_upsert_products_table(
            self.conn,
            [self._payload(price=40, regular_price=50, last_updated=DAY2_TS)],
            table=self.PRODUCTS_TABLE,
        )
        # Sale ends: back to 50 (regular_price=None)
        bulk_upsert_products_table(
            self.conn,
            [self._payload(price=50, regular_price=None, last_updated=DAY3_TS)],
            table=self.PRODUCTS_TABLE,
        )
        # Regular price appears while price stays 50
        bulk_upsert_products_table(
            self.conn,
            [self._payload(price=50, regular_price=60, last_updated=DAY4_TS)],
            table=self.PRODUCTS_TABLE,
        )
        # Regular price clears while price stays 50
        bulk_upsert_products_table(
            self.conn,
            [self._payload(price=50, regular_price=None, last_updated=DAY5_TS)],
            table=self.PRODUCTS_TABLE,
        )

        self.assertEqual(
            self._history(),
            [
                (date(2025, 1, 1), 50, None, True),
                (date(2025, 1, 2), 40, 50, True),
                (date(2025, 1, 3), 50, None, True),
                (date(2025, 1, 4), 50, 60, True),
                (date(2025, 1, 5), 50, None, True),
            ],
        )

    def test_in_stock_flip_via_mark_out_of_stock_and_restock(self):
        bulk_upsert_products_table(self.conn, [self._payload()], table=self.PRODUCTS_TABLE)

        marked = mark_out_of_stock_products_table(
            self.conn, MARKET, set(), table=self.PRODUCTS_TABLE
        )
        self.assertEqual(marked, 1)

        self.cursor.execute(
            f"SELECT last_updated FROM {self.PRODUCTS_TABLE} WHERE id = %s",
            (self.row_id,),
        )
        oos_ts = self.cursor.fetchone()[0]
        restock_ts = oos_ts + timedelta(days=1)

        bulk_upsert_products_table(
            self.conn,
            [self._payload(in_stock=True, last_updated=restock_ts)],
            table=self.PRODUCTS_TABLE,
        )

        self.assertEqual(
            self._history(),
            [
                (date(2025, 1, 1), 50, None, True),
                (oos_ts.date(), 50, None, False),
                (restock_ts.date(), 50, None, True),
            ],
        )

    def test_in_stock_flip_via_direct_update(self):
        bulk_upsert_products_table(self.conn, [self._payload()], table=self.PRODUCTS_TABLE)

        self.cursor.execute(
            f"UPDATE {self.PRODUCTS_TABLE} SET in_stock = false, last_updated = %s WHERE id = %s",
            (DAY2_TS, self.row_id),
        )
        self.cursor.execute(
            f"UPDATE {self.PRODUCTS_TABLE} SET in_stock = true, last_updated = %s WHERE id = %s",
            (DAY3_TS, self.row_id),
        )
        self.conn.commit()

        self.assertEqual(
            self._history(),
            [
                (date(2025, 1, 1), 50, None, True),
                (date(2025, 1, 2), 50, None, False),
                (date(2025, 1, 3), 50, None, True),
            ],
        )

    def test_same_day_second_price_change_updates_existing_row(self):
        bulk_upsert_products_table(self.conn, [self._payload()], table=self.PRODUCTS_TABLE)

        # Second change on the exact same date -> ON CONFLICT DO UPDATE (no UniqueViolation).
        bulk_upsert_products_table(
            self.conn,
            [
                self._payload(
                    price=45,
                    regular_price=50,
                    last_updated=DAY1_LATER_TS,
                )
            ],
            table=self.PRODUCTS_TABLE,
        )
        # Third change on the exact same date including in_stock flip.
        bulk_upsert_products_table(
            self.conn,
            [
                self._payload(
                    price=42,
                    regular_price=50,
                    in_stock=False,
                    last_updated=DAY1_EVENING_TS,
                )
            ],
            table=self.PRODUCTS_TABLE,
        )

        self.assertEqual(
            self._history(),
            [(date(2025, 1, 1), 42, 50, False)],
        )

    def test_null_price_is_ignored(self):
        bulk_upsert_products_table(
            self.conn,
            [self._payload(price=None, regular_price=None)],
            table=self.PRODUCTS_TABLE,
        )
        self.assertEqual(self._history(), [])

        # Setting a real price later records the first history row.
        bulk_upsert_products_table(
            self.conn,
            [self._payload(price=50, last_updated=DAY2_TS)],
            table=self.PRODUCTS_TABLE,
        )
        self.assertEqual(self._history(), [(date(2025, 1, 2), 50, None, True)])

        # Clearing price back to NULL is ignored and does not overwrite/insert.
        bulk_upsert_products_table(
            self.conn,
            [self._payload(price=None, regular_price=None, last_updated=DAY3_TS)],
            table=self.PRODUCTS_TABLE,
        )
        self.assertEqual(self._history(), [(date(2025, 1, 2), 50, None, True)])

    def test_check_constraint_and_on_delete_cascade(self):
        bulk_upsert_products_table(self.conn, [self._payload()], table=self.PRODUCTS_TABLE)

        with self.assertRaises(psycopg2.errors.CheckViolation):
            self.cursor.execute(
                f"""
                INSERT INTO {self.HISTORY_TABLE}
                    (product_id, recorded_date, price, regular_price, in_stock)
                VALUES (%s, %s, 50, 50, true)
                """,
                (self.row_id, date(2025, 1, 2)),
            )
        self.conn.rollback()

        self.cursor.execute(
            f"DELETE FROM {self.PRODUCTS_TABLE} WHERE id = %s",
            (self.row_id,),
        )
        self.conn.commit()
        self.assertEqual(self._history(), [])


class PriceHistoryBackfillAndDryRunDbTests(unittest.TestCase):
    """Real PostgreSQL tests for idempotent Day-0 backfill and read-only dry-run."""

    PRODUCTS_TABLE = "_tmp_bf_products"
    HISTORY_TABLE = "_tmp_bf_history"

    @classmethod
    def setUpClass(cls):
        cls.conn = _conn_or_none()
        if cls.conn is None:
            raise unittest.SkipTest("PostgreSQL is not reachable")
        cls.cursor = cls.conn.cursor()

        cls.cursor.execute(f"DROP TABLE IF EXISTS {cls.HISTORY_TABLE}")
        cls.cursor.execute(f"DROP TABLE IF EXISTS {cls.PRODUCTS_TABLE}")
        cls.cursor.execute(
            f"""
            CREATE TEMP TABLE {cls.PRODUCTS_TABLE} (
                id            uuid PRIMARY KEY,
                price         integer,
                regular_price integer,
                in_stock      boolean,
                last_updated  timestamp NOT NULL DEFAULT now()
            )
            """
        )
        cls.cursor.execute(
            tool.build_create_table_sql(
                history_table=cls.HISTORY_TABLE,
                products_table=cls.PRODUCTS_TABLE,
                constraint_prefix=cls.HISTORY_TABLE,
                temp=True,
            )
        )
        cls.conn.commit()

    @classmethod
    def tearDownClass(cls):
        if getattr(cls, "conn", None) is not None:
            cls.conn.rollback()
            cls.cursor.execute(f"DROP TABLE IF EXISTS {cls.HISTORY_TABLE}")
            cls.cursor.execute(f"DROP TABLE IF EXISTS {cls.PRODUCTS_TABLE}")
            cls.conn.commit()
            cls.conn.close()

    def setUp(self):
        self.conn.rollback()
        self.cursor.execute(f"DELETE FROM {self.HISTORY_TABLE}")
        self.cursor.execute(f"DELETE FROM {self.PRODUCTS_TABLE}")
        self.conn.commit()

    def test_day0_backfill_is_idempotent(self):
        p_sale = str(uuid.uuid4())
        p_oos = str(uuid.uuid4())
        p_null_stock = str(uuid.uuid4())
        p_null_price = str(uuid.uuid4())
        p_existing = str(uuid.uuid4())

        rows = [
            (p_sale, 100, 120, True, DAY1_TS),
            (p_oos, 80, None, False, DAY2_TS),
            (p_null_stock, 60, None, None, DAY3_TS),
            (p_null_price, None, None, True, DAY3_TS),
            (p_existing, 95, None, True, DAY4_TS),
        ]
        for row in rows:
            self.cursor.execute(
                f"""
                INSERT INTO {self.PRODUCTS_TABLE}
                    (id, price, regular_price, in_stock, last_updated)
                VALUES (%s, %s, %s, %s, %s)
                """,
                row,
            )

        # Pre-seed an earlier history row for p_existing so NOT EXISTS skips it.
        self.cursor.execute(
            f"""
            INSERT INTO {self.HISTORY_TABLE}
                (product_id, recorded_date, price, regular_price, in_stock)
            VALUES (%s, %s, 90, NULL, true)
            """,
            (p_existing, date(2025, 1, 1)),
        )
        self.conn.commit()

        backfill_sql = tool.build_backfill_sql(
            history_table=self.HISTORY_TABLE,
            products_table=self.PRODUCTS_TABLE,
        )

        # 1st run: inserts 3 rows (p_sale, p_oos, p_null_stock); skips p_null_price & p_existing.
        self.cursor.execute(backfill_sql)
        first_inserted = self.cursor.rowcount
        self.conn.commit()
        self.assertEqual(first_inserted, 3)

        self.cursor.execute(
            f"""
            SELECT product_id::text, recorded_date, price, regular_price, in_stock
            FROM {self.HISTORY_TABLE}
            ORDER BY recorded_date ASC, price ASC
            """
        )
        expected = [
            (p_existing, date(2025, 1, 1), 90, None, True),
            (p_sale, date(2025, 1, 1), 100, 120, True),
            (p_oos, date(2025, 1, 2), 80, None, False),
            (p_null_stock, date(2025, 1, 3), 60, None, True),
        ]
        self.assertEqual(self.cursor.fetchall(), expected)

        # 2nd run: strictly idempotent (0 rows inserted).
        self.cursor.execute(backfill_sql)
        second_inserted = self.cursor.rowcount
        self.conn.commit()
        self.assertEqual(second_inserted, 0)

        # Even if last_updated moves on an already-backfilled product, re-running still adds 0.
        self.cursor.execute(
            f"UPDATE {self.PRODUCTS_TABLE} SET last_updated = %s WHERE id = %s",
            (DAY5_TS, p_sale),
        )
        self.cursor.execute(backfill_sql)
        third_inserted = self.cursor.rowcount
        self.conn.commit()
        self.assertEqual(third_inserted, 0)

    def test_dry_run_against_reachable_db_is_read_only(self):
        self.cursor.execute("SELECT to_regclass('public.products') IS NOT NULL")
        if not self.cursor.fetchone()[0]:
            self.skipTest("public.products does not exist in this database")

        buf = io.StringIO()
        with redirect_stdout(buf):
            result = tool.run_init(self.conn, apply=False)

        self.assertFalse(result["applied"])
        self.assertEqual(result["backfilled_rows"], 0)
        self.assertGreaterEqual(result["total_products"], 0)
        self.assertGreaterEqual(result["eligible_products"], 0)
        self.assertGreaterEqual(result["pending_backfill_rows"], 0)
        self.assertIn("DRY RUN", buf.getvalue())


if __name__ == "__main__":
    unittest.main()
