"""Tests for search text utils, catalog queries, price history, FastAPI routes, and live-DB parity."""

from __future__ import annotations

import io
import os
import unittest
from contextlib import contextmanager, redirect_stdout
from datetime import date
from pathlib import Path
from unittest import mock

from fastapi import HTTPException
from fastapi.testclient import TestClient

import backend.api as api
from backend.catalog_queries import (
    ALLOWED_PER_PAGE,
    DEFAULT_PER_PAGE,
    build_listing_filters,
    match_manufacturer_subcategories,
    resolve_manufacturer_order_by,
    resolve_order_by,
    resolve_search_order_by,
)
from backend.data.db_utils import connect_to_db, refresh_read_views
from backend.data.text_utils import (
    extract_search_quantity,
    to_search_latin,
    tokenize_search_query,
)
from backend.data.tools import init_price_history as ph_tool
from backend.price_history import get_group_price_history

G1 = "11111111-1111-4111-8111-111111111111"
G_MISS = "99999999-9999-4999-8999-999999999999"
P_REP = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa1"
P_VER1 = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbb1"
P_VER2 = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbb2"
P_KAM = "cccccccc-cccc-4ccc-8ccc-ccccccccccc1"


class _FakeHistoryDB:
    def __init__(self, *, groups=(), products=(), history=()):
        self.groups, self.products, self.history = (
            set(groups),
            list(products),
            list(history),
        )
        self.executed: list[tuple[str, object]] = []

    def cursor(self):
        db = self

        class Cur:
            def __init__(self):
                self._rows = []

            def execute(self, sql, params=None):
                db.executed.append((sql, params))
                q = " ".join(sql.split()).lower()
                if "from public.groups" in q:
                    self._rows = (
                        [{"?column?": 1}] if str(params[0]) in db.groups else []
                    )
                elif "from public.products" in q:
                    rows = [
                        dict(p)
                        for p in db.products
                        if str(p["group_id"]) == str(params[0])
                    ]
                    rows.sort(
                        key=lambda p: (
                            0 if p["in_stock"] is True else 1,
                            p["price"] is None,
                            p["price"] or 0,
                            p["market"] or "",
                            str(p["product_id"]),
                        )
                    )
                    self._rows = [
                        {
                            k: r[k]
                            for k in (
                                "product_id",
                                "market",
                                "name",
                                "price",
                                "regular_price",
                                "in_stock",
                            )
                        }
                        for r in rows
                    ]
                elif (
                    "from public.product_price_history" in q
                    and "distinct on (product_id)" in q
                ):
                    in_ids, win_start, anc_ids, anc_cut = params
                    in_set = {str(x) for x in in_ids}
                    anc_set = {str(x) for x in anc_ids}
                    in_win = [
                        dict(r)
                        for r in db.history
                        if str(r["product_id"]) in in_set
                        and r["recorded_date"] >= win_start
                    ]
                    anc = {}
                    for r in db.history:
                        pid = str(r["product_id"])
                        if (
                            pid in anc_set
                            and r["recorded_date"] < anc_cut
                            and (
                                pid not in anc
                                or r["recorded_date"] > anc[pid]["recorded_date"]
                            )
                        ):
                            anc[pid] = dict(r)
                    self._rows = sorted(
                        list(anc.values()) + in_win,
                        key=lambda r: (str(r["product_id"]), r["recorded_date"]),
                    )
                elif "from public.product_price_history" in q:
                    pset = {str(x) for x in params[0]}
                    self._rows = sorted(
                        [dict(r) for r in db.history if str(r["product_id"]) in pset],
                        key=lambda r: (str(r["product_id"]), r["recorded_date"]),
                    )

            def fetchone(self):
                return self._rows[0] if self._rows else None

            def fetchall(self):
                return list(self._rows)

        return Cur()


class SearchAndCatalogTests(unittest.TestCase):
    def test_search_latin_quantity_and_tokenizer(self):
        for s in ("кашкавал", "kaškaval", "kashkaval", "kaskaval"):
            self.assertEqual(to_search_latin(s), "kaskaval")
        self.assertEqual(to_search_latin("ѓеврек"), "gevrek")
        self.assertEqual(to_search_latin("ќофте"), "kofte")
        self.assertEqual(to_search_latin("Млеко 2,8% 1L"), "mleko 2.8% 1l")

        rem, qty = extract_search_quantity("бимилк млеко 1л")
        self.assertEqual(
            (rem, qty["qty_kind"], qty["base_qty"], qty["display"]),
            ("бимилк млеко", "mass_vol", 1000.0, "1л"),
        )
        self.assertIsNone(extract_search_quantity("млеко 3.2%")[1])
        self.assertIsNone(extract_search_quantity("млеко 0л")[1])
        huge = "млеко " + "9" * 400 + "л"
        self.assertEqual(extract_search_quantity(huge), (huge, None))

        self.assertEqual(
            [(t["lat"], t["lat_alt"]) for t in tokenize_search_query("coca cola")],
            [("coca", "koka"), ("cola", "kola")],
        )
        self.assertEqual(
            [(t["lat"], t["lat_alt"]) for t in tokenize_search_query("кока кола")],
            [("koka", "coca"), ("kola", "cola")],
        )

    def test_catalog_queries_sorting_and_filters(self):
        self.assertIn("min_price ASC", resolve_order_by("price", None))
        self.assertIn("max_discount_pct DESC", resolve_order_by("discount", None))
        self.assertIn("similarity DESC", resolve_search_order_by("relevance", None))
        self.assertIn("ms.groups DESC", resolve_manufacturer_order_by("products"))

        sql, params = build_listing_filters(
            ["main_category = %s"],
            ["Пијалоци"],
            sub_keys=["Пијалоци::Вода"],
            markets=["vero"],
            on_sale=True,
        )
        self.assertIn("sale_markets && %s::text[]", sql)
        self.assertEqual(params, ["Пијалоци", ["Пијалоци::Вода"], ["vero"]])

        keys, total = match_manufacturer_subcategories(
            [
                {"main_category": "А", "sub_category": "Б", "count": 4},
                {"main_category": "В", "sub_category": "Г", "count": 2},
            ],
            ["А::Б", "Г"],
        )
        self.assertEqual((keys, total), (["А::Б", "В::Г"], 6))


class PriceHistoryAndApiRouteTests(unittest.TestCase):
    def _sample_db(self):
        return _FakeHistoryDB(
            groups={G1},
            products=[
                {
                    "product_id": P_REP,
                    "group_id": G1,
                    "market": "reptil",
                    "name": "Кафе",
                    "price": 140,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": P_VER1,
                    "group_id": G1,
                    "market": "vero",
                    "name": "Кафе",
                    "price": 150,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": P_VER2,
                    "group_id": G1,
                    "market": "vero",
                    "name": "Кафе Пак",
                    "price": 155,
                    "regular_price": 170,
                    "in_stock": True,
                },
                {
                    "product_id": P_KAM,
                    "group_id": G1,
                    "market": "kam",
                    "name": "Кафе",
                    "price": 130,
                    "regular_price": None,
                    "in_stock": False,
                },
            ],
            history=[
                {
                    "product_id": P_REP,
                    "recorded_date": date(2025, 11, 1),
                    "price": 110,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": P_REP,
                    "recorded_date": date(2026, 2, 10),
                    "price": 160,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": P_REP,
                    "recorded_date": date(2026, 4, 20),
                    "price": 140,
                    "regular_price": 160,
                    "in_stock": True,
                },
                {
                    "product_id": P_REP,
                    "recorded_date": date(2026, 5, 1),
                    "price": 999,
                    "regular_price": None,
                    "in_stock": False,
                },
                {
                    "product_id": P_VER1,
                    "recorded_date": date(2026, 1, 5),
                    "price": 150,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": P_VER2,
                    "recorded_date": date(2026, 5, 1),
                    "price": 150,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": P_KAM,
                    "recorded_date": date(2026, 4, 15),
                    "price": 130,
                    "regular_price": None,
                    "in_stock": True,
                },
            ],
        )

    def test_price_history_carry_forward_all_time_oos_and_ties(self):
        self.assertIsNone(
            get_group_price_history(
                self._sample_db().cursor(),
                group_id=G_MISS,
                days=90,
                today=date(2026, 6, 15),
            )
        )
        win = get_group_price_history(
            self._sample_db().cursor(), group_id=G1, days=90, today=date(2026, 6, 15)
        )
        self.assertEqual(
            (win["days"], win["window_start"], win["window_end"]),
            (90, "2026-03-17", "2026-06-15"),
        )
        self.assertEqual(
            [s["product_id"] for s in win["series"]], [P_REP, P_VER1, P_VER2, P_KAM]
        )
        self.assertEqual(
            [p["date"] for p in win["series"][0]["points"]],
            ["2026-02-10", "2026-04-20", "2026-05-01"],
        )
        # OOS point (999) must not pollute max_price (160)
        self.assertEqual(
            (win["summary"]["min_price"], win["summary"]["min_price_market"]),
            (130, "kam"),
        )
        self.assertEqual(
            (win["summary"]["max_price"], win["summary"]["max_price_market"]),
            (160, "reptil"),
        )
        self.assertEqual(win["summary"]["changes_count"], 2)

        all_zero = get_group_price_history(
            self._sample_db().cursor(), group_id=G1, days=0, today=date(2026, 6, 15)
        )
        all_none = get_group_price_history(
            self._sample_db().cursor(), group_id=G1, days=None, today=date(2026, 6, 15)
        )
        self.assertEqual(all_zero, all_none)
        self.assertEqual(
            (all_zero["window_start"], all_zero["summary"]["min_price"]),
            ("2025-11-01", 110),
        )

    def test_init_price_history_schema_alignment_and_dry_run(self):
        schema = (
            Path(__file__).resolve().parents[2] / "init" / "00_schema.sql"
        ).read_text(encoding="utf-8")
        self.assertIn("CREATE TABLE IF NOT EXISTS public.product_price_history", schema)
        self.assertIn("products_record_price_history_trg", schema)

        res_vals = [(False, False, False), (50, 48)]
        cur = mock.MagicMock()
        cur.__enter__.return_value = cur
        cur.fetchone.side_effect = lambda: res_vals.pop(0)
        conn = mock.MagicMock()
        conn.cursor.return_value = cur
        with redirect_stdout(io.StringIO()):
            dry = ph_tool.run_init(conn, apply=False)
        self.assertFalse(dry["applied"])
        self.assertEqual(dry["pending_backfill_rows"], 48)
        conn.commit.assert_not_called()

    def test_fastapi_routes_offline_and_image_csp(self):
        client = TestClient(api.app)
        self.assertEqual(client.get("/health").json(), {"status": "healthy"})
        self.assertEqual(len(client.get("/categories").json()), 21)

        sha = "a" * 64
        self.assertEqual(client.get("/images/not-a-sha").status_code, 404)
        r304 = client.get(f"/images/{sha}", headers={"if-none-match": f'"{sha}"'})
        self.assertEqual(r304.status_code, 304)
        self.assertEqual(
            r304.headers["content-security-policy"],
            "default-src 'none'; style-src 'unsafe-inline'; sandbox",
        )
        self.assertEqual(r304.headers["x-content-type-options"], "nosniff")

        @contextmanager
        def _fake_cur():
            yield self._sample_db().cursor()

        with mock.patch.object(api, "get_cursor", _fake_cur):
            self.assertEqual(
                client.get("/product/history", params={"g_id": G1}).status_code, 200
            )
            self.assertEqual(
                client.get("/product/history", params={"g_id": "bad"}).status_code, 400
            )
            self.assertEqual(
                client.get("/product/history", params={"g_id": G_MISS}).status_code, 404
            )
            self.assertEqual(
                client.get(
                    "/product/history", params={"g_id": G1, "days": -1}
                ).status_code,
                422,
            )
            self.assertEqual(
                client.get(
                    "/product/history", params={"g_id": G1, "days": 3651}
                ).status_code,
                422,
            )
            self.assertEqual(api.get_product_history(G1)["days"], 90)
            with self.assertRaises(HTTPException) as ctx:
                api.get_product_history(G_MISS)
            self.assertEqual(ctx.exception.status_code, 404)

    def test_per_page_literal_validation(self):
        self.assertEqual(ALLOWED_PER_PAGE, (12, 24, 36, 48, 60))
        self.assertEqual(DEFAULT_PER_PAGE, 24)

        client = TestClient(api.app)

        @contextmanager
        def _noop_cur():
            yield mock.MagicMock()

        def _fake_search(cur, *, query, page, per_page, **kwargs):
            return {"total": 0, "page": page, "per_page": per_page, "data": []}

        with (
            mock.patch.object(api, "get_cursor", _noop_cur),
            mock.patch.object(api, "run_product_search", side_effect=_fake_search),
        ):
            default_resp = client.get("/search", params={"q": "млеко"})
            self.assertEqual(default_resp.status_code, 200)
            self.assertEqual(default_resp.json()["per_page"], 24)

            for valid_pp in (12, 24, 36, 48, 60):
                resp = client.get(
                    "/search", params={"q": "млеко", "per_page": valid_pp}
                )
                self.assertEqual(resp.status_code, 200, f"per_page={valid_pp}")
                self.assertEqual(resp.json()["per_page"], valid_pp)

            for invalid_pp in (0, 15, 25, 100, "abc"):
                resp = client.get(
                    "/search", params={"q": "млеко", "per_page": invalid_pp}
                )
                self.assertEqual(resp.status_code, 422, f"per_page={invalid_pp}")


class LiveDbApiParityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ.setdefault("PGCONNECT_TIMEOUT", "2")
        try:
            cls.conn = connect_to_db()
            cls.conn.autocommit = True
        except Exception as exc:
            raise unittest.SkipTest(f"PostgreSQL is not reachable: {exc}")

    @classmethod
    def tearDownClass(cls):
        if getattr(cls, "conn", None) is not None:
            cls.conn.close()

    def test_live_search_listings_detail_and_views_parity(self):
        with self.conn.cursor() as cur:
            cur.execute("SELECT public.mk_to_search_latin(%s)", ("Кашкавал 400г",))
            self.assertEqual(cur.fetchone()[0], to_search_latin("Кашкавал 400г"))

        res = api.search_products("кока кола", page=1, per_page=12)
        self.assertGreater(res["total"], 0)
        gid = str(res["data"][0]["group_id"])
        self.assertEqual(str(api.get_product_detail(gid)["group"]["group_id"]), gid)
        self.assertEqual(api.search_products("м", page=1, per_page=12)["total"], 0)
        self.assertGreater(api.list_manufacturers(page=1, per_page=12)["total"], 0)
        self.assertEqual(
            refresh_read_views(self.conn, concurrently=True),
            ["grouped_products", "manufacturer_stats", "category_stats"],
        )


if __name__ == "__main__":
    unittest.main()
