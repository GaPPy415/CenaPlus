"""Tests for scrapers, shared platforms, URL sanitization, timestamps, and out-of-stock sweeps."""

from __future__ import annotations

import json
import os
import sys
import tempfile
import time
import unittest
import uuid
from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock, patch

import requests

from backend.data.db_utils import (
    bulk_upsert_products_table,
    connect_to_db,
    mark_out_of_stock_products_table,
)
from backend.data.run_scrapers import run_script
from backend.data.scrapers import Ramstore_scraper as ramstore
from backend.data.scrapers.Bigshop_scraper_maintenance import (
    BigshopScraper,
    parse_singular_price as parse_bigshop_singular,
)
from backend.data.scrapers.Kipper_scraper import (
    parse_price as kipper_parse_price,
    parse_row as kipper_parse_row,
    unit_price,
)
from backend.data.scrapers.Reptil_scraper import (
    ReptilScraper,
    parse_singular_price as parse_reptil_singular,
)
from backend.data.scrapers.Spar_scraper import (
    parse_price as spar_parse_price,
    parse_row as spar_parse_row,
    to_cyrillic,
)
from backend.data.scrapers.scraper_base import (
    ALLOW_INSECURE_SSL_ENV,
    MarketScraper,
    ScrapedProduct,
    is_insecure_ssl_allowed,
)
from backend.data.scrapers.woocommerce_platform import (
    decode_wc_json,
    parse_optional_price,
    parse_price as wc_parse_price,
)


class _FakeScraper(MarketScraper):
    market = "fake"

    def __init__(self, products, **attrs):
        self._products = products
        for k, v in attrs.items():
            setattr(self, k, v)

    def fetch(self):
        return list(self._products)


def _conn_or_none():
    os.environ.setdefault("PGCONNECT_TIMEOUT", "2")
    try:
        return connect_to_db()
    except Exception:
        return None


class ScraperBaseTests(unittest.TestCase):
    def test_collect_dedupe_sanitization_and_build_rows(self):
        products = _FakeScraper(
            [
                ScrapedProduct(
                    name="  Млеко &amp; 1л  ",
                    price="50",
                    regular_price="70",
                    in_stock=False,
                    link="https://example.com/a",
                    image="javascript:alert(1)",
                ),
                ScrapedProduct(
                    name="Млеко & 1л",
                    price=55,
                    in_stock=True,
                    link="data:text/html,xss",
                    image="https://example.com/img.jpg",
                ),
                ScrapedProduct(name="", price=10),
                ScrapedProduct(name="Ориз", price=None),
            ]
        ).collect()
        self.assertEqual(len(products), 1)
        p = products[0]
        self.assertEqual((p.name, p.price, p.in_stock), ("Млеко & 1л", 55, True))
        self.assertIsNone(p.regular_price)
        self.assertEqual(p.link, "https://example.com/a")
        self.assertEqual(p.image, "https://example.com/img.jpg")

        # Non-http(s) links and images are dropped on singletons too
        bad = _FakeScraper(
            [
                ScrapedProduct(
                    name="Сок", price=40, link="javascript:void(0)", image="/rel.png"
                )
            ]
        ).collect()[0]
        self.assertIsNone(bad.link)
        self.assertIsNone(bad.image)

        wc = _FakeScraper(
            [
                ScrapedProduct(name="Сир", price=100, in_stock=True),
                ScrapedProduct(name="Сир", price=100, in_stock=False),
            ],
            keep_in_stock_on_duplicate=False,
        )
        self.assertFalse(wc.collect()[0].in_stock)
        self.assertEqual(
            ScrapedProduct(name="A", price=89, regular_price=89).regular_price, None
        )

        now = datetime(2026, 11, 3, 12, 0, 0)
        rows = _FakeScraper([]).build_rows(
            [ScrapedProduct(name="Шеќер", price=90)],
            {("Шеќер", "fake"): "11111111-1111-1111-1111-111111111111"},
            now,
        )
        self.assertEqual(
            (rows[0]["id"], rows[0]["ETL_loadtime"], rows[0]["last_updated"]),
            ("11111111-1111-1111-1111-111111111111", now, now),
        )

    def test_empty_abort_probe_timeout_ssl_and_freshness_marker(self):
        self.assertEqual(_FakeScraper([]).run(), 1)
        with self.assertRaises(ValueError):
            type("NoMarket", (MarketScraper,), {"fetch": lambda self: []})().run()

        class ProbeScraper(MarketScraper):
            market = "stokomak"
            probe_url = "https://expired.example.invalid/"

            def fetch(self):
                return []

        with patch(
            "backend.data.scrapers.scraper_base.requests.get",
            side_effect=requests.Timeout("hang"),
        ):
            self.assertEqual(ProbeScraper().run(), 1)

        with (
            patch.dict(os.environ, {}, clear=False),
            patch.object(sys, "argv", ["prog"]),
        ):
            os.environ.pop(ALLOW_INSECURE_SSL_ENV, None)
            self.assertFalse(is_insecure_ssl_allowed("stokomak"))
            os.environ[ALLOW_INSECURE_SSL_ENV] = "stokomak, ZITO"
            self.assertTrue(is_insecure_ssl_allowed("zito"))
            with patch(
                "backend.data.scrapers.scraper_base.requests.get",
                side_effect=requests.exceptions.SSLError("expired"),
            ):
                self.assertEqual(ProbeScraper().run(), 1)

        calls = []
        sess = requests.Session()

        def fake_req(self_s, method, url, *args, **kwargs):
            verify = kwargs.get("verify", True)
            calls.append((url, verify))
            if "expired" in url and verify is not False:
                raise requests.exceptions.SSLError("expired")
            r = MagicMock(status_code=200)
            r.__enter__.return_value = r
            return r

        class OptInScraper(MarketScraper):
            market = "stokomak"
            probe_url = "https://expired.example.invalid/"

            def fetch(self):
                sess.get("https://expired.example.invalid/?p=1")
                sess.get("https://healthy.example.invalid/")
                return []

        orig = requests.Session.request
        with patch.object(requests.Session, "request", fake_req):
            self.assertEqual(OptInScraper().run(allow_insecure_ssl=True), 1)
        self.assertIs(requests.Session.request, orig)
        self.assertEqual(
            calls,
            [
                ("https://expired.example.invalid/", True),
                ("https://expired.example.invalid/", False),
                ("https://expired.example.invalid/?p=1", False),
                ("https://healthy.example.invalid/", True),
            ],
        )

        with tempfile.TemporaryDirectory() as tmp:
            hang = Path(tmp) / "hang_scraper.py"
            hang.write_text("import time\ntime.sleep(30)\n", encoding="utf-8")
            self.assertEqual(
                run_script(hang, Path(tmp) / "logs", stream=False, timeout_seconds=1)[
                    "exit_code"
                ],
                124,
            )

        fetched = False

        class FreshScraper(MarketScraper):
            market = "fresh"

            def get_source_marker(self):
                return "2026-11-25"

            def fetch(self):
                nonlocal fetched
                fetched = True
                return [ScrapedProduct(name="X", price=10)]

        fake_conn = type("Conn", (), {"closed": False, "close": lambda self: None})()
        with (
            patch(
                "backend.data.scrapers.scraper_base.connect_to_db",
                return_value=fake_conn,
            ),
            patch(
                "backend.data.scrapers.scraper_base.get_scraper_state",
                return_value={"last_source_marker": "2026-11-25"},
            ),
        ):
            self.assertEqual(FreshScraper().run(), 0)
        self.assertFalse(fetched)

        with (
            patch(
                "backend.data.scrapers.scraper_base.connect_to_db",
                return_value=fake_conn,
            ),
            patch(
                "backend.data.scrapers.scraper_base.get_products_by_market",
                return_value={},
            ),
            patch(
                "backend.data.scrapers.scraper_base.save_products_to_products_table"
            ) as m_save,
            patch("backend.data.scrapers.scraper_base.upsert_scraper_state"),
        ):
            self.assertEqual(FreshScraper().run(force=True), 0)
        self.assertTrue(fetched)
        m_save.assert_called_once()


class PlatformAndMarketScraperTests(unittest.TestCase):
    def test_woocommerce_php_warning_strip_and_fetch(self):
        self.assertEqual(
            decode_wc_json('<br /><b>Warning</b>\n[{"name": "Milk"}]'),
            [{"name": "Milk"}],
        )
        with self.assertRaises(ValueError):
            decode_wc_json("<html>Maintenance</html>")
        self.assertEqual(
            (wc_parse_price("3200", 2), parse_optional_price("0", 2)), (32, None)
        )

        def fake_get(url, timeout=None):
            page = 1 if url.endswith("&page=1") else 2
            body = ("Warning\n" if page == 1 else "") + json.dumps(
                [
                    {
                        "name": f"P{page}",
                        "prices": {"price": f"{page}000"},
                        "is_in_stock": True,
                    }
                ]
            )
            return MagicMock(
                text=body,
                headers={"X-WP-TotalPages": "2"},
                raise_for_status=lambda: None,
            )

        with patch(
            "backend.data.scrapers.woocommerce_platform.requests.get",
            side_effect=fake_get,
        ):
            prods = ReptilScraper().fetch()
        self.assertEqual([(p.name, p.price) for p in prods], [("P1", 10), ("P2", 20)])

        b = BigshopScraper().parse_product(
            {
                "name": "Сок 1л",
                "prices": {
                    "price": "8900",
                    "regular_price": "10900",
                    "currency_minor_unit": 2,
                },
                "is_in_stock": True,
                "images": [],
                "categories": [],
                "permalink": "https://bigshop.mk/p/1",
            }
        )
        self.assertEqual((b.price, b.regular_price), (89, 109))
        self.assertEqual(
            parse_reptil_singular(
                '<span class="mcmp_recalc_price_row"><bdi>128&nbsp;ден</bdi><span class="mcmp-recalc-price-suffix">/kg</span></span>'
            ),
            "128 ден/kg",
        )
        self.assertIsNone(parse_bigshop_singular("<span>short</span>"))

    def test_kipper_and_spar_and_ramstore(self):
        sample = {
            "product_name": "7ДЕЈС 60г",
            "product_name_alt": "7DAYS",
            "product_price": "29",
            "product_price_normal": "36",
            "product_price_weight": "600",
            "product_type_alt": "1КГ=",
            "product_status": "D",
            "product_subgroup": "КИФЛИ",
        }
        kp = kipper_parse_row(sample)
        self.assertEqual(
            (kp.name, kp.price, kp.regular_price, kp.singular_price, kp.in_stock),
            ("7ДЕЈС 60г", 29, 36, "1КГ=600 ден", True),
        )
        self.assertIsNone(kipper_parse_row({**sample, "product_price": "0"}))
        self.assertFalse(kipper_parse_row({**sample, "product_status": "N"}).in_stock)
        self.assertEqual(
            (
                unit_price({"product_type_alt": "=1КГ", "product_price_weight": "12"}),
                kipper_parse_price("36.00"),
            ),
            ("1КГ=12 ден", 36),
        )

        self.assertEqual(
            to_cyrillic("MA[KI ^OKOLADO @ENSKI SPANA] \\UBRE"),
            "МАШКИ ЧОКОЛАДО ЖЕНСКИ СПАНАЌ ЃУБРЕ",
        )
        self.assertEqual(to_cyrillic("AKSESOAR W2-1 C05/24"), "АКСЕСОАР W2-1 Ц05/24")
        sp = spar_parse_row(
            {
                "name": "VODA 0.5L",
                "category": "Water",
                "available": "1",
                "sale": "39",
                "regular": "49",
            }
        )
        self.assertEqual(
            (sp.price, sp.regular_price, sp.in_stock, spar_parse_price("149,50")),
            (39, 49, True, 149),
        )
        self.assertIsNone(
            spar_parse_row({"name": "VODA", "available": "1", "sale": "0"})
        )

        orig = ramstore.scrape_store
        try:
            broken = ramstore.stores[0]

            def fake_scrape(store):
                if store == broken:
                    raise RuntimeError("down")
                time.sleep(0.005)
                return [ScrapedProduct(name=f"p-{store}", price=1)]

            ramstore.scrape_store = fake_scrape
            out = ramstore.RamstoreScraper().fetch()
            self.assertEqual(len(out), len(ramstore.stores) - 1)
        finally:
            ramstore.scrape_store = orig
        self.assertEqual(
            (
                ramstore._parse_int_price("1.250,00 ден."),
                ramstore._parse_int_price("0"),
            ),
            (1250, None),
        )

    def test_platform_concurrency_and_retry_settings(self):
        from bs4 import BeautifulSoup
        from backend.data.scrapers import (
            proverkanaceni_platform as pp,
            zur_platform as zp,
        )
        from backend.data.scrapers.Elida_scraper import ElidaScraper
        from backend.data.scrapers.Stokomak_scraper import StokomakScraper
        from backend.data.scrapers.Zito_scraper import ZitoScraper

        for cls in (
            pp.ProverkanaceniScraper,
            ElidaScraper,
            StokomakScraper,
            ZitoScraper,
        ):
            self.assertEqual((cls.market_workers, cls.page_workers), (4, 4))
        pp_ad = pp.SESSION.get_adapter("https://zito.proverkanaceni.mk/")
        self.assertEqual(
            (
                pp_ad._pool_maxsize,
                pp_ad.max_retries.total,
                pp_ad.max_retries.backoff_factor,
            ),
            (20, 3, 0),
        )
        zp_ad = zp.SESSION.get_adapter(zp.AJAX_URL)
        self.assertEqual(
            (zp.MAX_WORKERS, zp_ad._pool_maxsize, zp_ad.max_retries.total), (3, 6, 3)
        )
        self.assertIn("POST", zp_ad.max_retries.allowed_methods)

        empty = BeautifulSoup("<html><body>empty</body></html>", "html.parser")
        valid = BeautifulSoup("<p>Прикажи 1 - 1 од 1 артикли</p>", "html.parser")
        page = BeautifulSoup(
            '<table class="table table-bordered table-striped table-hover"><tbody><tr><td>Млеко 1л</td><td>75 ден.</td><td>75 ден/л</td><td>Млечни</td><td>Да</td></tr></tbody></table>',
            "html.parser",
        )
        with patch.object(
            pp, "get_soup", side_effect=[empty, empty, valid, page]
        ) as mg:
            prods = ZitoScraper().scrape_market(42)
        self.assertEqual((len(prods), prods[0].price, mg.call_count), (1, 75, 4))
        with patch.object(pp, "get_soup", return_value=empty) as mg2:
            self.assertEqual(ZitoScraper().scrape_market(99), [])
        self.assertEqual(mg2.call_count, 1 + pp.REQUEST_RETRIES)


class LiveDbScraperSemanticsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.conn = _conn_or_none()
        if cls.conn is None:
            raise unittest.SkipTest("PostgreSQL is not reachable")
        cls.cur = cls.conn.cursor()

    @classmethod
    def tearDownClass(cls):
        if getattr(cls, "conn", None) is not None:
            cls.conn.close()

    def test_timestamps_and_out_of_stock_semantics(self):
        tbl = "_tmp_scraper_semantics_test"
        self.cur.execute(f"DROP TABLE IF EXISTS {tbl}")
        self.cur.execute(
            f"CREATE TEMP TABLE {tbl} (id uuid PRIMARY KEY, name text, price integer, regular_price integer, "
            "singular_price text, description text, in_stock boolean, image text, link text, market text, "
            "etl_loadtime timestamp, last_updated timestamp)"
        )
        self.conn.commit()
        try:
            t1 = datetime(2026, 1, 1, 8, 0)
            t2 = datetime(2026, 1, 2, 8, 0)
            t3 = datetime(2026, 1, 3, 8, 0)
            pid = str(uuid.uuid4())
            row = lambda **kw: {
                "id": pid,
                "name": "Млеко 1л",
                "price": 50,
                "regular_price": None,
                "singular_price": "50 ден/л",
                "description": "Млечни",
                "in_stock": True,
                "image": None,
                "link": None,
                "market": "m1",
                "ETL_loadtime": t1,
                "last_updated": t1,
                **kw,
            }
            bulk_upsert_products_table(self.conn, [row()], table=tbl)
            bulk_upsert_products_table(
                self.conn, [row(ETL_loadtime=t2, last_updated=t2)], table=tbl
            )
            self.cur.execute(
                f"SELECT etl_loadtime, last_updated FROM {tbl} WHERE id = %s", (pid,)
            )
            self.assertEqual(self.cur.fetchone(), (t1, t1))

            bulk_upsert_products_table(
                self.conn, [row(price=60, ETL_loadtime=t3, last_updated=t3)], table=tbl
            )
            self.cur.execute(
                f"SELECT etl_loadtime, last_updated, price FROM {tbl} WHERE id = %s",
                (pid,),
            )
            self.assertEqual(self.cur.fetchone(), (t1, t3, 60))

            self.assertEqual(
                mark_out_of_stock_products_table(self.conn, "m1", set(), table=tbl), 1
            )
            self.assertEqual(
                mark_out_of_stock_products_table(self.conn, "m1", set(), table=tbl), 0
            )
            with self.assertRaises(ValueError):
                mark_out_of_stock_products_table(
                    self.conn, "m1", set(), table="products; DROP TABLE x"
                )
        finally:
            self.cur.execute(f"DROP TABLE IF EXISTS {tbl}")
            self.conn.commit()


if __name__ == "__main__":
    unittest.main()
