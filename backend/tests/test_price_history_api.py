"""Unit and API tests for per-market product price history (`GET /product/history`).

Uses an in-memory SQL-aware fake cursor and FastAPI's `TestClient` so the full
suite runs cleanly with no live PostgreSQL instance required.
"""

from __future__ import annotations

from contextlib import contextmanager
from datetime import date
import importlib
import sys
import unittest
from unittest import mock

from fastapi import HTTPException
from fastapi.testclient import TestClient

from backend.price_history import get_group_price_history

GROUP_1 = "11111111-1111-4111-8111-111111111111"
GROUP_EMPTY = "22222222-2222-4222-8222-222222222222"
GROUP_MISSING = "99999999-9999-4999-8999-999999999999"

PROD_REPTIL = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa1"
PROD_VERO_1 = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbb1"
PROD_VERO_2 = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbb2"
PROD_KAM_OOS = "cccccccc-cccc-4ccc-8ccc-ccccccccccc1"
PROD_ZITO = "dddddddd-dddd-4ddd-8ddd-ddddddddddd1"


class FakeHistoryDB:
    """In-memory backing store matching the `groups`, `products`, and `product_price_history` contract."""

    def __init__(
        self,
        *,
        groups: set[str] | None = None,
        products: list[dict] | None = None,
        history: list[dict] | None = None,
    ):
        self.groups: set[str] = set(groups or ())
        self.products: list[dict] = list(products or ())
        self.history: list[dict] = list(history or ())
        self.executed: list[tuple[str, tuple | list | None]] = []

    def cursor(self) -> FakeHistoryCursor:
        return FakeHistoryCursor(self)


class FakeHistoryCursor:
    """RealDictCursor-compatible fake executing the price-history SQL queries against `FakeHistoryDB`."""

    def __init__(self, db: FakeHistoryDB):
        self.db = db
        self._rows: list[dict] = []

    def execute(self, sql: str, params=None):
        self.db.executed.append((sql, params))
        normalized = " ".join(sql.split()).lower()

        if "from public.groups" in normalized:
            group_id = str(params[0])
            self._rows = [{"?column?": 1}] if group_id in self.db.groups else []
            return

        if "from public.products" in normalized:
            group_id = str(params[0])
            matched = [dict(p) for p in self.db.products if str(p["group_id"]) == group_id]
            matched.sort(
                key=lambda p: (
                    # in_stock DESC NULLS LAST -> True (0), False (1), None (2)
                    0 if p["in_stock"] is True else (1 if p["in_stock"] is False else 2),
                    # price ASC NULLS LAST
                    p["price"] is None,
                    p["price"] if p["price"] is not None else 0,
                    p["market"] or "",
                    str(p["product_id"]),
                )
            )
            self._rows = [
                {
                    "product_id": p["product_id"],
                    "market": p["market"],
                    "name": p["name"],
                    "price": p["price"],
                    "regular_price": p["regular_price"],
                    "in_stock": p["in_stock"],
                }
                for p in matched
            ]
            return

        if "from public.product_price_history" in normalized:
            if "distinct on (product_id)" in normalized and "recorded_date <" in normalized:
                in_win_ids, window_start, anchor_ids, anchor_cutoff = params
                assert window_start == anchor_cutoff
                in_win_set = {str(pid) for pid in in_win_ids}
                anchor_set = {str(pid) for pid in anchor_ids}

                in_window = [
                    dict(r)
                    for r in self.db.history
                    if str(r["product_id"]) in in_win_set and r["recorded_date"] >= window_start
                ]
                latest_anchor: dict[str, dict] = {}
                for r in self.db.history:
                    pid = str(r["product_id"])
                    if pid in anchor_set and r["recorded_date"] < anchor_cutoff:
                        prev = latest_anchor.get(pid)
                        if prev is None or r["recorded_date"] > prev["recorded_date"]:
                            latest_anchor[pid] = dict(r)

                combined = list(latest_anchor.values()) + in_window
                combined.sort(key=lambda r: (str(r["product_id"]), r["recorded_date"]))
                self._rows = combined
                return

            pid_set = {str(pid) for pid in params[0]}
            matched = [dict(r) for r in self.db.history if str(r["product_id"]) in pid_set]
            matched.sort(key=lambda r: (str(r["product_id"]), r["recorded_date"]))
            self._rows = matched
            return

        raise AssertionError(f"Unexpected SQL in FakeHistoryCursor: {sql}")

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return list(self._rows)


class PriceHistoryServiceTests(unittest.TestCase):
    def test_unknown_group_returns_none(self):
        db = FakeHistoryDB(groups={GROUP_1})
        res = get_group_price_history(
            db.cursor(), group_id=GROUP_MISSING, days=90, today=date(2026, 6, 15)
        )
        self.assertIsNone(res)
        self.assertEqual(len(db.executed), 1)

    def test_empty_offers_and_empty_history(self):
        # 0 offers: windowed mode keeps computed window_start and skips history table query.
        db_zero = FakeHistoryDB(groups={GROUP_EMPTY})
        res_win = get_group_price_history(
            db_zero.cursor(), group_id=GROUP_EMPTY, days=90, today=date(2026, 6, 15)
        )
        self.assertEqual(res_win["group_id"], GROUP_EMPTY)
        self.assertEqual(res_win["days"], 90)
        self.assertEqual(res_win["window_start"], "2026-03-17")
        self.assertEqual(res_win["window_end"], "2026-06-15")
        self.assertEqual(res_win["series"], [])
        self.assertEqual(
            res_win["summary"],
            {
                "min_price": None,
                "min_price_market": None,
                "min_price_date": None,
                "max_price": None,
                "max_price_market": None,
                "max_price_date": None,
                "first_date": None,
                "last_date": None,
                "changes_count": 0,
            },
        )
        self.assertEqual(len(db_zero.executed), 2)

        # 0 offers in all-time mode: window_start is None and days is normalized to None.
        res_all = get_group_price_history(
            db_zero.cursor(), group_id=GROUP_EMPTY, days=0, today=date(2026, 6, 15)
        )
        self.assertIsNone(res_all["days"])
        self.assertIsNone(res_all["window_start"])
        self.assertEqual(res_all["window_end"], "2026-06-15")
        self.assertEqual(res_all["series"], [])
        self.assertEqual(res_all["summary"]["changes_count"], 0)

        # Offers exist, but product_price_history has 0 rows for them.
        db_no_hist = FakeHistoryDB(
            groups={GROUP_1},
            products=[
                {
                    "product_id": PROD_REPTIL,
                    "group_id": GROUP_1,
                    "market": "reptil",
                    "name": "Млеко 1л",
                    "price": 75,
                    "regular_price": None,
                    "in_stock": True,
                }
            ],
            history=[],
        )
        res_no_hist = get_group_price_history(
            db_no_hist.cursor(), group_id=GROUP_1, days=None, today=date(2026, 6, 15)
        )
        self.assertIsNone(res_no_hist["days"])
        self.assertIsNone(res_no_hist["window_start"])
        self.assertEqual(len(res_no_hist["series"]), 1)
        self.assertEqual(res_no_hist["series"][0]["points"], [])
        self.assertIsNone(res_no_hist["series"][0]["min_price"])
        self.assertIsNone(res_no_hist["series"][0]["max_price"])
        self.assertEqual(res_no_hist["summary"]["changes_count"], 0)
        self.assertIsNone(res_no_hist["summary"]["first_date"])
        self.assertIsNone(res_no_hist["summary"]["last_date"])

    def test_multi_market_separate_series_same_market_and_oos_offers(self):
        db = FakeHistoryDB(
            groups={GROUP_1},
            products=[
                {
                    "product_id": PROD_KAM_OOS,
                    "group_id": GROUP_1,
                    "market": "kam",
                    "name": "Млеко КАМ 1л",
                    "price": 68,
                    "regular_price": None,
                    "in_stock": False,
                },
                {
                    "product_id": PROD_VERO_2,
                    "group_id": GROUP_1,
                    "market": "vero",
                    "name": "Млеко Веро пакет 1л",
                    "price": 79,
                    "regular_price": 85,
                    "in_stock": True,
                },
                {
                    "product_id": PROD_VERO_1,
                    "group_id": GROUP_1,
                    "market": "vero",
                    "name": "Млеко Веро 1л",
                    "price": 72,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": PROD_REPTIL,
                    "group_id": GROUP_1,
                    "market": "reptil",
                    "name": "Млеко Рептил 1л",
                    "price": 75,
                    "regular_price": None,
                    "in_stock": True,
                },
            ],
            history=[
                {
                    "product_id": PROD_VERO_1,
                    "recorded_date": date(2026, 5, 1),
                    "price": 72,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": PROD_VERO_2,
                    "recorded_date": date(2026, 5, 1),
                    "price": 85,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": PROD_VERO_2,
                    "recorded_date": date(2026, 6, 1),
                    "price": 79,
                    "regular_price": 85,
                    "in_stock": True,
                },
                {
                    "product_id": PROD_REPTIL,
                    "recorded_date": date(2026, 5, 10),
                    "price": 75,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": PROD_KAM_OOS,
                    "recorded_date": date(2026, 4, 15),
                    "price": 68,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": PROD_KAM_OOS,
                    "recorded_date": date(2026, 6, 5),
                    "price": 68,
                    "regular_price": None,
                    "in_stock": False,
                },
            ],
        )

        res = get_group_price_history(
            db.cursor(), group_id=GROUP_1, days=90, today=date(2026, 6, 15)
        )
        # All 4 offers are separate series (including 2 from vero and 1 currently OOS from kam).
        self.assertEqual(
            [s["product_id"] for s in res["series"]],
            [PROD_VERO_1, PROD_REPTIL, PROD_VERO_2, PROD_KAM_OOS],
        )
        self.assertEqual(
            [s["market"] for s in res["series"]],
            ["vero", "reptil", "vero", "kam"],
        )

        # Change-only points (no synthetic intermediate dates), with regular_price preserved.
        vero2_series = res["series"][2]
        self.assertEqual(
            vero2_series["points"],
            [
                {"date": "2026-05-01", "price": 85, "regular_price": None, "in_stock": True},
                {"date": "2026-06-01", "price": 79, "regular_price": 85, "in_stock": True},
            ],
        )
        self.assertEqual(vero2_series["min_price"], 79)
        self.assertEqual(vero2_series["max_price"], 85)
        self.assertEqual(vero2_series["current_price"], 79)
        self.assertEqual(vero2_series["current_regular_price"], 85)

        # Currently OOS kam offer still appears and its earlier in-stock point counts in summary.
        kam_series = res["series"][3]
        self.assertFalse(kam_series["in_stock"])
        self.assertEqual(kam_series["min_price"], 68)
        self.assertEqual(kam_series["max_price"], 68)
        self.assertEqual(res["summary"]["min_price"], 68)
        self.assertEqual(res["summary"]["min_price_market"], "kam")
        self.assertEqual(res["summary"]["min_price_date"], "2026-04-15")
        self.assertEqual(res["summary"]["max_price"], 85)
        self.assertEqual(res["summary"]["max_price_market"], "vero")
        self.assertEqual(res["summary"]["max_price_date"], "2026-05-01")

    def test_carry_forward_anchor_and_all_time_mode(self):
        # today = 2026-06-15, days = 90 -> window_start = 2026-03-17.
        db = FakeHistoryDB(
            groups={GROUP_1},
            products=[
                {
                    "product_id": PROD_REPTIL,
                    "group_id": GROUP_1,
                    "market": "reptil",
                    "name": "Кафе 200г",
                    "price": 140,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": PROD_VERO_1,
                    "group_id": GROUP_1,
                    "market": "vero",
                    "name": "Кафе 200г",
                    "price": 150,
                    "regular_price": None,
                    "in_stock": True,
                },
            ],
            history=[
                # Older pre-window point (must NOT be returned in 90-day windowed mode)
                {
                    "product_id": PROD_REPTIL,
                    "recorded_date": date(2025, 11, 1),
                    "price": 110,
                    "regular_price": None,
                    "in_stock": True,
                },
                # Carry-forward anchor right before window_start (MUST be returned)
                {
                    "product_id": PROD_REPTIL,
                    "recorded_date": date(2026, 2, 10),
                    "price": 160,
                    "regular_price": None,
                    "in_stock": True,
                },
                # In-window change
                {
                    "product_id": PROD_REPTIL,
                    "recorded_date": date(2026, 4, 20),
                    "price": 140,
                    "regular_price": 160,
                    "in_stock": True,
                },
                # Vero only has a pre-window anchor and zero changes inside window
                {
                    "product_id": PROD_VERO_1,
                    "recorded_date": date(2026, 1, 5),
                    "price": 150,
                    "regular_price": None,
                    "in_stock": True,
                },
            ],
        )

        win = get_group_price_history(
            db.cursor(), group_id=GROUP_1, days=90, today=date(2026, 6, 15)
        )
        self.assertEqual(win["days"], 90)
        self.assertEqual(win["window_start"], "2026-03-17")
        self.assertEqual(win["window_end"], "2026-06-15")

        reptil_pts = win["series"][0]["points"]
        self.assertEqual([p["date"] for p in reptil_pts], ["2026-02-10", "2026-04-20"])
        # Anchor price (160) IS included in series & summary max_price because it was active at window_start;
        # older pre-anchor price (110) is excluded.
        self.assertEqual(win["series"][0]["min_price"], 140)
        self.assertEqual(win["series"][0]["max_price"], 160)
        self.assertEqual(win["summary"]["min_price"], 140)
        self.assertEqual(win["summary"]["min_price_market"], "reptil")
        self.assertEqual(win["summary"]["max_price"], 160)
        self.assertEqual(win["summary"]["max_price_market"], "reptil")
        self.assertEqual(win["summary"]["max_price_date"], "2026-02-10")
        self.assertEqual(win["summary"]["first_date"], "2026-01-05")
        self.assertEqual(win["summary"]["last_date"], "2026-04-20")
        # Reptil: anchor + 1 in-window -> 1; Vero: anchor + 0 in-window -> 0.
        self.assertEqual(win["summary"]["changes_count"], 1)

        # All-time mode with days=0 and days=None match identically and include 2025-11-01.
        all_zero = get_group_price_history(
            db.cursor(), group_id=GROUP_1, days=0, today=date(2026, 6, 15)
        )
        all_none = get_group_price_history(
            db.cursor(), group_id=GROUP_1, days=None, today=date(2026, 6, 15)
        )
        self.assertEqual(all_zero, all_none)
        self.assertIsNone(all_zero["days"])
        self.assertEqual(all_zero["window_start"], "2025-11-01")
        self.assertEqual(all_zero["window_end"], "2026-06-15")
        self.assertEqual(
            [p["date"] for p in all_zero["series"][0]["points"]],
            ["2025-11-01", "2026-02-10", "2026-04-20"],
        )
        self.assertEqual(all_zero["summary"]["min_price"], 110)
        self.assertEqual(all_zero["summary"]["min_price_date"], "2025-11-01")
        # All-time changes: Reptil has 3 points -> 2 changes; Vero has 1 baseline -> 0 changes.
        self.assertEqual(all_zero["summary"]["changes_count"], 2)

    def test_in_stock_only_min_max_excludes_oos_extremes(self):
        db = FakeHistoryDB(
            groups={GROUP_1},
            products=[
                {
                    "product_id": PROD_REPTIL,
                    "group_id": GROUP_1,
                    "market": "reptil",
                    "name": "Масло 1л",
                    "price": 100,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": PROD_KAM_OOS,
                    "group_id": GROUP_1,
                    "market": "kam",
                    "name": "Масло 1л",
                    "price": 10,
                    "regular_price": None,
                    "in_stock": False,
                },
            ],
            history=[
                # OOS absurd low & high points must NEVER pollute min_price/max_price
                {
                    "product_id": PROD_REPTIL,
                    "recorded_date": date(2026, 4, 1),
                    "price": 5,
                    "regular_price": None,
                    "in_stock": False,
                },
                {
                    "product_id": PROD_REPTIL,
                    "recorded_date": date(2026, 4, 10),
                    "price": 95,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": PROD_REPTIL,
                    "recorded_date": date(2026, 5, 1),
                    "price": 110,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": PROD_REPTIL,
                    "recorded_date": date(2026, 5, 15),
                    "price": 999,
                    "regular_price": None,
                    "in_stock": False,
                },
                # Offer with exclusively OOS points
                {
                    "product_id": PROD_KAM_OOS,
                    "recorded_date": date(2026, 3, 20),
                    "price": 10,
                    "regular_price": None,
                    "in_stock": False,
                },
            ],
        )

        res = get_group_price_history(
            db.cursor(), group_id=GROUP_1, days=90, today=date(2026, 6, 15)
        )
        self.assertEqual(res["series"][0]["min_price"], 95)
        self.assertEqual(res["series"][0]["max_price"], 110)
        self.assertIsNone(res["series"][1]["min_price"])
        self.assertIsNone(res["series"][1]["max_price"])
        self.assertEqual(res["summary"]["min_price"], 95)
        self.assertEqual(res["summary"]["min_price_market"], "reptil")
        self.assertEqual(res["summary"]["min_price_date"], "2026-04-10")
        self.assertEqual(res["summary"]["max_price"], 110)
        self.assertEqual(res["summary"]["max_price_market"], "reptil")
        self.assertEqual(res["summary"]["max_price_date"], "2026-05-01")
        self.assertEqual(res["summary"]["first_date"], "2026-03-20")
        self.assertEqual(res["summary"]["last_date"], "2026-05-15")

        # Group where ALL points are out of stock -> min/max fields None, dates & changes intact.
        db_all_oos = FakeHistoryDB(
            groups={GROUP_1},
            products=[
                {
                    "product_id": PROD_KAM_OOS,
                    "group_id": GROUP_1,
                    "market": "kam",
                    "name": "Масло 1л",
                    "price": 10,
                    "regular_price": None,
                    "in_stock": False,
                }
            ],
            history=[
                {
                    "product_id": PROD_KAM_OOS,
                    "recorded_date": date(2026, 5, 1),
                    "price": 10,
                    "regular_price": None,
                    "in_stock": False,
                },
                {
                    "product_id": PROD_KAM_OOS,
                    "recorded_date": date(2026, 5, 10),
                    "price": 12,
                    "regular_price": None,
                    "in_stock": False,
                },
            ],
        )
        res_oos = get_group_price_history(
            db_all_oos.cursor(), group_id=GROUP_1, days=90, today=date(2026, 6, 15)
        )
        self.assertIsNone(res_oos["summary"]["min_price"])
        self.assertIsNone(res_oos["summary"]["min_price_market"])
        self.assertIsNone(res_oos["summary"]["min_price_date"])
        self.assertIsNone(res_oos["summary"]["max_price"])
        self.assertIsNone(res_oos["summary"]["max_price_market"])
        self.assertIsNone(res_oos["summary"]["max_price_date"])
        self.assertEqual(res_oos["summary"]["first_date"], "2026-05-01")
        self.assertEqual(res_oos["summary"]["last_date"], "2026-05-10")
        self.assertEqual(res_oos["summary"]["changes_count"], 1)

    def test_deterministic_min_max_tie_breaking(self):
        # Ties broken by earliest date first, then market ASC (for BOTH min and max).
        db = FakeHistoryDB(
            groups={GROUP_1},
            products=[
                {
                    "product_id": PROD_ZITO,
                    "group_id": GROUP_1,
                    "market": "zito",
                    "name": "Сок 1л",
                    "price": 50,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": PROD_VERO_1,
                    "group_id": GROUP_1,
                    "market": "vero",
                    "name": "Сок 1л",
                    "price": 50,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": PROD_REPTIL,
                    "group_id": GROUP_1,
                    "market": "reptil",
                    "name": "Сок 1л",
                    "price": 50,
                    "regular_price": None,
                    "in_stock": True,
                },
            ],
            history=[
                # Min price (50) tied on same earliest date across vero & zito -> vero wins (market ASC);
                # reptil hits 50 on a later date -> loses to earlier date.
                {
                    "product_id": PROD_ZITO,
                    "recorded_date": date(2026, 5, 1),
                    "price": 50,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": PROD_VERO_1,
                    "recorded_date": date(2026, 5, 1),
                    "price": 50,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": PROD_REPTIL,
                    "recorded_date": date(2026, 5, 5),
                    "price": 50,
                    "regular_price": None,
                    "in_stock": True,
                },
                # Max price (90) tied on earliest date 2026-05-10 between zito & reptil -> reptil wins;
                # vero hits 90 on 2026-05-12 -> loses to earlier date.
                {
                    "product_id": PROD_ZITO,
                    "recorded_date": date(2026, 5, 10),
                    "price": 90,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": PROD_REPTIL,
                    "recorded_date": date(2026, 5, 10),
                    "price": 90,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": PROD_VERO_1,
                    "recorded_date": date(2026, 5, 12),
                    "price": 90,
                    "regular_price": None,
                    "in_stock": True,
                },
            ],
        )

        res = get_group_price_history(
            db.cursor(), group_id=GROUP_1, days=90, today=date(2026, 6, 15)
        )
        self.assertEqual(res["summary"]["min_price"], 50)
        self.assertEqual(res["summary"]["min_price_date"], "2026-05-01")
        self.assertEqual(res["summary"]["min_price_market"], "vero")
        self.assertEqual(res["summary"]["max_price"], 90)
        self.assertEqual(res["summary"]["max_price_date"], "2026-05-10")
        self.assertEqual(res["summary"]["max_price_market"], "reptil")

    def test_changes_count_edge_cases(self):
        # today = 2026-06-15, days = 30 -> window_start = 2026-05-16.
        today = date(2026, 6, 15)

        # Case 1: Single baseline point inside window, no anchor -> 0 changes.
        db1 = FakeHistoryDB(
            groups={GROUP_1},
            products=[
                {
                    "product_id": PROD_REPTIL,
                    "group_id": GROUP_1,
                    "market": "reptil",
                    "name": "A",
                    "price": 50,
                    "regular_price": None,
                    "in_stock": True,
                }
            ],
            history=[
                {
                    "product_id": PROD_REPTIL,
                    "recorded_date": date(2026, 5, 20),
                    "price": 50,
                    "regular_price": None,
                    "in_stock": True,
                }
            ],
        )
        res1 = get_group_price_history(db1.cursor(), group_id=GROUP_1, days=30, today=today)
        self.assertEqual(res1["summary"]["changes_count"], 0)

        # Case 2: Multiple series combining every anchor / non-anchor pattern:
        # - PROD_REPTIL: anchor (2026-05-01) + 1 in-window (2026-05-20) -> 1 change
        # - PROD_VERO_1: anchor (2026-04-01) only, 0 in-window -> 0 changes
        # - PROD_VERO_2: no anchor + 3 in-window points -> 2 changes
        # - PROD_ZITO: anchor (2026-05-15) + 2 in-window points (incl. boundary date 2026-05-16) -> 2 changes
        # Total = 1 + 0 + 2 + 2 = 5 changes.
        db2 = FakeHistoryDB(
            groups={GROUP_1},
            products=[
                {
                    "product_id": PROD_REPTIL,
                    "group_id": GROUP_1,
                    "market": "reptil",
                    "name": "A",
                    "price": 55,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": PROD_VERO_1,
                    "group_id": GROUP_1,
                    "market": "vero",
                    "name": "B",
                    "price": 60,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": PROD_VERO_2,
                    "group_id": GROUP_1,
                    "market": "vero",
                    "name": "C",
                    "price": 70,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": PROD_ZITO,
                    "group_id": GROUP_1,
                    "market": "zito",
                    "name": "D",
                    "price": 65,
                    "regular_price": None,
                    "in_stock": True,
                },
            ],
            history=[
                {
                    "product_id": PROD_REPTIL,
                    "recorded_date": date(2026, 5, 1),
                    "price": 50,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": PROD_REPTIL,
                    "recorded_date": date(2026, 5, 20),
                    "price": 55,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": PROD_VERO_1,
                    "recorded_date": date(2026, 4, 1),
                    "price": 60,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": PROD_VERO_2,
                    "recorded_date": date(2026, 5, 18),
                    "price": 65,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": PROD_VERO_2,
                    "recorded_date": date(2026, 5, 25),
                    "price": 68,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": PROD_VERO_2,
                    "recorded_date": date(2026, 6, 1),
                    "price": 70,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": PROD_ZITO,
                    "recorded_date": date(2026, 5, 15),
                    "price": 60,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": PROD_ZITO,
                    "recorded_date": date(2026, 5, 16),
                    "price": 62,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": PROD_ZITO,
                    "recorded_date": date(2026, 6, 2),
                    "price": 65,
                    "regular_price": None,
                    "in_stock": True,
                },
            ],
        )
        res2 = get_group_price_history(db2.cursor(), group_id=GROUP_1, days=30, today=today)
        self.assertEqual(res2["summary"]["changes_count"], 5)


class PriceHistoryApiEndpointTests(unittest.TestCase):
    """Tests for `GET /product/history` route precedence, validation, and direct invocation."""

    @classmethod
    def setUpClass(cls):
        cls._owns_api_module = "backend.api" not in sys.modules
        if cls._owns_api_module:
            with mock.patch("psycopg2.pool.ThreadedConnectionPool", return_value=mock.MagicMock()):
                cls.api = importlib.import_module("backend.api")
        else:
            cls.api = sys.modules["backend.api"]
        cls.client = TestClient(cls.api.app)

    @classmethod
    def tearDownClass(cls):
        cls.client.close()
        if cls._owns_api_module:
            sys.modules.pop("backend.api", None)
            backend_pkg = sys.modules.get("backend")
            if backend_pkg is not None and hasattr(backend_pkg, "api"):
                delattr(backend_pkg, "api")

    def _make_sample_db(self) -> FakeHistoryDB:
        return FakeHistoryDB(
            groups={GROUP_1},
            products=[
                {
                    "product_id": PROD_REPTIL,
                    "group_id": GROUP_1,
                    "market": "reptil",
                    "name": "Млеко 1л",
                    "price": 75,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": PROD_VERO_1,
                    "group_id": GROUP_1,
                    "market": "vero",
                    "name": "Млеко 1л",
                    "price": 78,
                    "regular_price": 82,
                    "in_stock": True,
                },
            ],
            history=[
                {
                    "product_id": PROD_REPTIL,
                    "recorded_date": date(2026, 1, 1),
                    "price": 70,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": PROD_REPTIL,
                    "recorded_date": date(2026, 6, 1),
                    "price": 75,
                    "regular_price": None,
                    "in_stock": True,
                },
                {
                    "product_id": PROD_VERO_1,
                    "recorded_date": date(2026, 6, 2),
                    "price": 78,
                    "regular_price": 82,
                    "in_stock": True,
                },
            ],
        )

    @contextmanager
    def _patched_cursor(self, db: FakeHistoryDB):
        @contextmanager
        def _fake_get_cursor():
            yield db.cursor()

        with mock.patch.object(self.api, "get_cursor", _fake_get_cursor):
            yield

    def test_route_precedence_above_catch_all_categories(self):
        route_paths = [getattr(r, "path", None) for r in self.api.app.routes]
        history_idx = route_paths.index("/product/history")
        main_cat_idx = route_paths.index("/{main_category}")
        sub_cat_idx = route_paths.index("/{main_category}/{sub_category}")
        self.assertLess(history_idx, main_cat_idx)
        self.assertLess(history_idx, sub_cat_idx)

        db = self._make_sample_db()
        with self._patched_cursor(db):
            resp = self.client.get("/product/history", params={"g_id": GROUP_1})
        self.assertEqual(resp.status_code, 200)
        body = resp.json()
        self.assertEqual(body["group_id"], GROUP_1)
        self.assertEqual(body["days"], 90)
        self.assertEqual(len(body["series"]), 2)

    def test_invalid_uuid_returns_400(self):
        db = self._make_sample_db()
        with self._patched_cursor(db):
            resp = self.client.get("/product/history", params={"g_id": "not-a-uuid"})
        self.assertEqual(resp.status_code, 400)
        self.assertEqual(resp.json()["detail"], "Invalid group id")

        with self.assertRaises(HTTPException) as ctx:
            self.api.get_product_history("not-a-uuid")
        self.assertEqual(ctx.exception.status_code, 400)
        self.assertEqual(ctx.exception.detail, "Invalid group id")

    def test_unknown_group_returns_404(self):
        db = self._make_sample_db()
        with self._patched_cursor(db):
            resp = self.client.get("/product/history", params={"g_id": GROUP_MISSING})
            self.assertEqual(resp.status_code, 404)
            self.assertEqual(resp.json()["detail"], "Product not found")

            with self.assertRaises(HTTPException) as ctx:
                self.api.get_product_history(GROUP_MISSING)
            self.assertEqual(ctx.exception.status_code, 404)
            self.assertEqual(ctx.exception.detail, "Product not found")

    def test_direct_invocation_unwraps_query_defaults(self):
        db = self._make_sample_db()
        with self._patched_cursor(db):
            default_res = self.api.get_product_history(GROUP_1)
            self.assertEqual(default_res["days"], 90)
            self.assertEqual(default_res["group_id"], GROUP_1)

            all_zero = self.api.get_product_history(GROUP_1, days=0)
            all_none = self.api.get_product_history(GROUP_1, days=None)
            self.assertIsNone(all_zero["days"])
            self.assertIsNone(all_none["days"])
            self.assertEqual(all_zero["window_start"], "2026-01-01")
            self.assertEqual(all_none["window_start"], "2026-01-01")

    def test_http_days_parameter_validation_and_all_time(self):
        db = self._make_sample_db()
        with self._patched_cursor(db):
            r_all = self.client.get("/product/history", params={"g_id": GROUP_1, "days": 0})
            self.assertEqual(r_all.status_code, 200)
            self.assertIsNone(r_all.json()["days"])
            self.assertEqual(r_all.json()["window_start"], "2026-01-01")

            r_30 = self.client.get("/product/history", params={"g_id": GROUP_1, "days": 30})
            self.assertEqual(r_30.status_code, 200)
            self.assertEqual(r_30.json()["days"], 30)

            r_max = self.client.get("/product/history", params={"g_id": GROUP_1, "days": 3650})
            self.assertEqual(r_max.status_code, 200)
            self.assertEqual(r_max.json()["days"], 3650)

            r_neg = self.client.get("/product/history", params={"g_id": GROUP_1, "days": -1})
            self.assertEqual(r_neg.status_code, 422)

            r_over = self.client.get("/product/history", params={"g_id": GROUP_1, "days": 3651})
            self.assertEqual(r_over.status_code, 422)

            r_missing_gid = self.client.get("/product/history")
            self.assertEqual(r_missing_gid.status_code, 422)


if __name__ == "__main__":
    unittest.main()
