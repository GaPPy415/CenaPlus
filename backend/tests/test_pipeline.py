"""Tests for pipeline stages: extract_features, categorize_products, RateLimiter, run_pipeline, fetch_spar_images."""

from __future__ import annotations

import asyncio
import io
import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from backend.data import run_pipeline
from backend.data.RateLimiter import (
    RateLimiter,
    call_with_retries,
    get_rate_limiter,
    is_retryable,
    quota_hint,
    retry_after_seconds,
)
from backend.data.categorize_products import categorize_batch_main_category
from backend.data.db_utils import connect_to_db, save_categorizations_to_db
from backend.data.extract_features import (
    MetadataEntry,
    ProductFeatures,
    build_row,
    canonical_quantity,
    clean_product_name,
    load_manufacturer_cache,
    parse_multipack_from_name,
    resolve_manufacturer_id,
)
from backend.data.run_scrapers import PARTIAL_FAILURE_EXIT_CODE
from backend.data.tools.fetch_spar_images import (
    VerifiedMatch,
    align_verified_matches,
    download_image,
    group_base_qty,
    hillcrest_full_image_url,
    is_spar_brand_hillcrest_title,
    normalize_image_to_webp,
    parse_base_qty,
    parse_hillcrest_html,
    score_candidate,
    tokenize,
)

try:
    from PIL import Image
except ImportError:
    Image = None  # type: ignore[assignment]


class _FakeApiError(Exception):
    def __init__(self, code=429, status="RESOURCE_EXHAUSTED", details=None):
        super().__init__(f"{code} {status}")
        self.code, self.status, self.details = code, status, details or {}


def _rate_limit_details(
    rpm=15,
    retry_delay="0s",
    quota_id="GenerateRequestsPerMinutePerProjectPerModel-FreeTier",
):
    return {
        "error": {
            "details": [
                {
                    "@type": "type.googleapis.com/google.rpc.QuotaFailure",
                    "violations": [{"quotaId": quota_id, "quotaValue": str(rpm)}],
                },
                {
                    "@type": "type.googleapis.com/google.rpc.RetryInfo",
                    "retryDelay": retry_delay,
                },
            ]
        }
    }


class ExtractFeaturesTests(unittest.TestCase):
    def test_quantity_multipack_and_clean_name(self):
        self.assertEqual(canonical_quantity(500, "гр", 1, False), (500.0, "g"))
        self.assertEqual(canonical_quantity(1000, "g", 1, False), (1.0, "kg"))
        self.assertEqual(canonical_quantity(330, "мл", 6, True), (1.98, "l"))
        self.assertEqual(canonical_quantity(500, "g", 1, True), (500.0, "ml"))
        self.assertEqual(canonical_quantity(6, "ком", 2, False), (12, "pcs"))
        self.assertEqual(canonical_quantity(0, "g", 1, False), (None, None))
        self.assertEqual(canonical_quantity(100, "unknown", 1, False), (None, None))

        self.assertEqual(parse_multipack_from_name("КОКА КОЛА 6x330ml"), (330.0, 6))
        self.assertEqual(parse_multipack_from_name("Сапун 2+1 гратис"), (3, 1))
        self.assertEqual(parse_multipack_from_name("Обично млеко 1л"), (None, None))

        self.assertEqual(
            clean_product_name(
                "кисело млеко 2.8% метелен стаклена",
                "КИСЕЛО МЛЕКО БИТОЛСКО 400гр 2.8% СТАКЛЕНА 123456",
                "Битолско",
                {"packaging": "стаклена"},
            ),
            "кисело млеко 2.8%",
        )
        self.assertEqual(
            clean_product_name("", "Милка Чоколадо - Милка Чоколадо 100г", "Милка"),
            "чоколадо",
        )
        self.assertIsNone(clean_product_name("а б", "а б 100г", None))
        self.assertEqual(
            clean_product_name(
                "маргарин диет",
                "МАРГАРИН ДИЕТ480Г+240ГРАТИС",
                None,
                {"promo": "240 гратис"},
            ),
            "маргарин диет",
        )
        self.assertEqual(
            clean_product_name(
                "маргарин со маслиново масло",
                "МАРГ.СО МАСЛ.МАСЛО БОРДС ЕВЕ 500гр.",
                "Бордс Еве",
            ),
            "марг со масл масло",
        )

    def test_build_row_guards_and_manufacturer_cache(self):
        p = lambda name: {"id": "00000000-0000-0000-0000-000000000001", "name": name}
        self.assertTrue(build_row(p("Млеко 1л"), None)["failed"])

        tea = ProductFeatures(
            index=1,
            manufacturer="Алкалоид",
            product_name="чај камилица",
            quantity_value=30,
            quantity_unit="g",
            pack_count=1,
            is_fluid=True,
            confidence=0.95,
        )
        tea_row = build_row(p("Алкалоид Чај камилица 30г"), tea)
        self.assertFalse(tea_row["is_fluid"])
        self.assertEqual(
            (tea_row["quantity_value"], tea_row["quantity_unit"]), (30.0, "g")
        )

        dim = ProductFeatures(
            index=1,
            manufacturer="Палкома",
            product_name="салфетки 3сл",
            quantity_value=24,
            quantity_unit="pcs",
            pack_count=1,
            is_fluid=False,
            confidence=0.8,
        )
        self.assertIsNone(
            build_row(p("Палкома Салфетки 24Х24ЦМ 3СЛ"), dim)["quantity_value"]
        )

        cnt = ProductFeatures(
            index=1,
            manufacturer="Фино",
            product_name="ќеси",
            quantity_value=27,
            quantity_unit="pcs",
            pack_count=1,
            is_fluid=False,
            metadata=[MetadataEntry(key="dimensions", value="27x20")],
            confidence=0.85,
        )
        cnt_row = build_row(p("Фино Ќеси 15пар 27х20см"), cnt)
        self.assertEqual(
            (
                cnt_row["quantity_value"],
                cnt_row["quantity_unit"],
                cnt_row["metadata"]["pack_count"],
            ),
            (15, "pcs", "15"),
        )

        multi = ProductFeatures(
            index=1,
            manufacturer="Кока Кола",
            product_name="сок",
            quantity_value=None,
            quantity_unit=None,
            pack_count=1,
            is_fluid=True,
            confidence=0.9,
        )
        multi_row = build_row(p("КОКА КОЛА 6x330ml"), multi)
        self.assertEqual(
            (
                multi_row["quantity_value"],
                multi_row["quantity_unit"],
                multi_row["metadata"]["pack_count"],
            ),
            (1.98, "l", "6"),
        )

        class FakeCursor:
            def __init__(self):
                self._res = []

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def execute(self, sql, _params=None):
                self._res = (
                    [
                        (1, "surviving", None),
                        (2, "mid", 1),
                        (3, "old", 2),
                        (10, "cycle_a", 11),
                        (11, "cycle_b", 10),
                    ]
                    if "FROM manufacturers" in sql
                    else [("stale_alias", 3)]
                )

            def fetchall(self):
                return self._res

        cache = load_manufacturer_cache(
            type("Conn", (), {"cursor": lambda self: FakeCursor()})()
        )
        self.assertEqual(
            (cache["surviving"], cache["mid"], cache["old"], cache["stale_alias"]),
            (1, 1, 1, 1),
        )
        self.assertIn(cache["cycle_a"], (10, 11))

    def test_resolve_manufacturer_id_follows_merged_into_live_db(self):
        os.environ.setdefault("PGCONNECT_TIMEOUT", "2")
        try:
            conn = connect_to_db()
        except Exception:
            self.skipTest("PostgreSQL is not reachable")
        conn.autocommit = False
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO manufacturers (canonical_name, display_name) VALUES (%s, %s) RETURNING id",
                    ("тест преживеан 991", "Surviving"),
                )
                c_id = cur.fetchone()[0]
                cur.execute(
                    "INSERT INTO manufacturers (canonical_name, display_name, merged_into) VALUES (%s, %s, %s) RETURNING id",
                    ("тест среден 991", "Mid", c_id),
                )
                b_id = cur.fetchone()[0]
                cur.execute(
                    "INSERT INTO manufacturers (canonical_name, display_name, merged_into) VALUES (%s, %s, %s)",
                    ("тест апсорбиран 991", "Absorbed", b_id),
                )
                cur.execute(
                    "INSERT INTO manufacturer_aliases (alias, manufacturer_id) VALUES (%s, %s)",
                    ("тест алијас 991", b_id),
                )
            self.assertEqual(resolve_manufacturer_id(conn, "тест апсорбиран 991"), c_id)
            self.assertEqual(resolve_manufacturer_id(conn, "тест алијас 991"), c_id)
        finally:
            conn.rollback()
            conn.close()


class CategorizeAndRateLimiterTests(unittest.TestCase):
    def test_categorize_fails_loudly_and_skips_db_write(self):
        with tempfile.TemporaryDirectory() as tmp:
            limiter = RateLimiter(
                1000, 1_000_000, scope="test-cat", state_file=Path(tmp) / "r.json"
            )
            products = [
                {"name": "Млеко 1л", "description": ""},
                {"name": "Леб 500г", "description": ""},
            ]
            with patch("backend.data.categorize_products.rate_limiter", limiter):
                boom_client = SimpleNamespace(
                    models=SimpleNamespace(
                        generate_content=lambda **_k: (_ for _ in ()).throw(
                            ValueError("bad schema")
                        )
                    )
                )
                with self.assertRaises(ValueError):
                    asyncio.run(
                        categorize_batch_main_category(
                            products, boom_client, "fake", 100
                        )
                    )

                partial_client = SimpleNamespace(
                    models=SimpleNamespace(
                        generate_content=lambda **_k: SimpleNamespace(
                            text=json.dumps(
                                {
                                    "products": [
                                        {"main_category": "Млеко", "confidence": 0.9}
                                    ]
                                }
                            )
                        )
                    )
                )
                res = asyncio.run(
                    categorize_batch_main_category(
                        products, partial_client, "fake", 100
                    )
                )
                self.assertEqual(res[0].main_category, "Млеко")
                self.assertIsNone(res[1])

        exploding = type(
            "Conn",
            (),
            {
                "cursor": lambda self: (_ for _ in ()).throw(
                    AssertionError("must not write")
                )
            },
        )()
        self.assertEqual(
            save_categorizations_to_db(
                exploding, [{"id": "00000000-0000-0000-0000-000000000000"}]
            ),
            0,
        )

    def test_rate_limiter_persistence_singleton_and_retries(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp) / "shared.json"
            first = RateLimiter(2, 1_000_000, scope="test-shared", state_file=state)
            asyncio.run(first.acquire(10))
            asyncio.run(first.acquire(10))
            first.flush()
            second = RateLimiter(2, 1_000_000, scope="test-shared", state_file=state)
            self.assertEqual(second._get_current_usage(), (2, 20))
            with self.assertRaises(asyncio.TimeoutError):
                asyncio.run(asyncio.wait_for(second.acquire(1), timeout=0.3))

            stale = Path(tmp) / "stale.json"
            old = time.time() - 120
            stale.write_text(
                json.dumps({"requests": [old], "tokens": [[old, 10]]}), encoding="utf-8"
            )
            self.assertEqual(
                RateLimiter(
                    100, 1_000_000, scope="test-stale", state_file=stale
                )._get_current_usage(),
                (0, 0),
            )

            scope = f"test-s-{time.time()}"
            self.assertIs(
                get_rate_limiter(10, 1000, scope=scope, state_file=stale),
                get_rate_limiter(10, 1000, scope=scope, state_file=stale),
            )

            self.assertTrue(is_retryable(_FakeApiError(429)))
            self.assertFalse(is_retryable(ValueError("bad")))
            self.assertAlmostEqual(
                retry_after_seconds(
                    _FakeApiError(details=_rate_limit_details(retry_delay="12.5s"))
                ),
                12.5,
            )
            self.assertEqual(
                quota_hint(_FakeApiError(details=_rate_limit_details(rpm=15))),
                ("requests", 15),
            )
            self.assertIsNone(
                quota_hint(
                    _FakeApiError(
                        details=_rate_limit_details(
                            rpm=1000,
                            quota_id="GenerateRequestsPerDayPerProjectPerModel-FreeTier",
                        )
                    )
                )
            )

            lim = RateLimiter(
                3850, 3_850_000, scope="test-retry", state_file=Path(tmp) / "retry.json"
            )
            calls = {"n": 0}

            async def req():
                calls["n"] += 1
                if calls["n"] < 3:
                    raise _FakeApiError(details=_rate_limit_details(rpm=15))
                return "ok"

            self.assertEqual(
                asyncio.run(
                    call_with_retries(
                        req, rate_limiter=lim, estimated_tokens=5, attempts=4
                    )
                ),
                "ok",
            )
            self.assertEqual((calls["n"], lim.rpm_limit), (3, 15))

            with self.assertRaises(_FakeApiError):
                asyncio.run(
                    call_with_retries(
                        lambda: (_ for _ in ()).throw(
                            _FakeApiError(details=_rate_limit_details(rpm=15))
                        ),
                        rate_limiter=lim,
                        estimated_tokens=5,
                        attempts=2,
                    )
                )


class RunPipelineAndSparImagesTests(unittest.TestCase):
    def test_run_pipeline_continues_on_partial_and_aborts_on_total_failure(self):
        for scraper_rc, expected_rc, expected_len in [
            (PARTIAL_FAILURE_EXIT_CODE, 0, 4),
            (1, 1, 1),
        ]:
            called = []

            def fake_run(cmd, cwd=None, env=None, _rc=scraper_rc):
                name = cmd[1].rsplit("\\", 1)[-1].rsplit("/", 1)[-1]
                called.append(name)
                return type(
                    "Res", (), {"returncode": _rc if name == "run_scrapers.py" else 0}
                )()

            with patch.object(run_pipeline.subprocess, "run", side_effect=fake_run):
                self.assertEqual(run_pipeline.main([]), expected_rc)
            self.assertEqual(len(called), expected_len)

    def test_fetch_spar_images_parsing_alignment_and_download_guards(self):
        self.assertTrue(is_spar_brand_hillcrest_title("GOUDA CHEESE 400G SPAR SK6001"))
        self.assertFalse(is_spar_brand_hillcrest_title("SPAR-LETTA CREME SODA 2L"))
        self.assertFalse(is_spar_brand_hillcrest_title("ASPARAGUS SPEARS 400G"))
        self.assertEqual(
            hillcrest_full_image_url(
                "https://hillcrestkwikspar.co.za/shop/public/6/images/products/thumb_abc.jpg"
            ),
            "https://hillcrestkwikspar.co.za/shop/public/6/images/products/abc.jpg",
        )
        html = '<div class="product-box"><a href="https://hillcrestkwikspar.co.za/shop/product/gouda"><img src="https://hillcrestkwikspar.co.za/thumb_g1.jpg"><h2>GOUDA CHEESE 400G SPAR</h2></a></div>'
        self.assertEqual(len(parse_hillcrest_html(html)), 1)

        self.assertEqual(parse_base_qty("1,5 l"), ("mass_vol", 1500.0))
        self.assertEqual(
            group_base_qty({"qty_val": 1.5, "qty_unit": "l", "raw_names": []}),
            ("mass_vol", 1500.0),
        )
        q = tokenize("provolone piccante")
        qp = {t[:5] for t in q if len(t) >= 5}
        self.assertGreater(
            score_candidate(
                q,
                qp,
                tokenize("Provolone dop"),
                {"provo"},
                set(),
                ("mass_vol", 250.0),
                ("mass_vol", 250.0),
            ),
            score_candidate(
                q,
                qp,
                tokenize("Biscotti cacao"),
                {"bisco"},
                set(),
                ("mass_vol", 250.0),
                ("mass_vol", 250.0),
            ),
        )

        g1 = {
            "group_id": "g-1",
            "name": "Спар – Њоки 500g",
            "raw_names": ["ЊОКИ 500ГР"],
            "main_category": "Пекара",
            "sub_category": "Пецива",
            "in_stock": True,
            "product_ids": ["p-1"],
        }
        g2 = {
            "group_id": "g-2",
            "name": "Спар – Фусили 500g",
            "raw_names": ["ФУСИЛИ 500ГР"],
            "main_category": "Пекара",
            "sub_category": "Пецива",
            "in_stock": True,
            "product_ids": ["p-2"],
        }
        batch = [
            (g1, None, [], [{"code": "111", "product_name": "Gnocchi"}]),
            (g2, None, [], [{"code": "222", "product_name": "Fusilli"}]),
        ]
        parsed = [
            VerifiedMatch(
                group_id="g-2",
                source="openfoodfacts",
                off_codes=["222"],
                confidence="high",
                reason="ok",
            ),
            VerifiedMatch(
                group_id="g-1",
                source="openfoodfacts",
                off_codes=["222"],
                confidence="high",
                reason="wrong",
            ),
        ]
        by_id = {r["group_id"]: r for r in align_verified_matches(batch, parsed)}
        self.assertEqual(
            (by_id["g-2"]["source"], by_id["g-1"]["source"]), ("openfoodfacts", "none")
        )

        sess = MagicMock()
        self.assertIsNone(
            download_image(sess, ["javascript:alert(1)", "file:///etc/passwd"])
        )
        sess.get.assert_not_called()

        if Image is not None:
            img = Image.new("RGB", (1200, 600), color=(20, 120, 200))
            buf = io.BytesIO()
            img.save(buf, format="PNG")
            out_bytes, ct = normalize_image_to_webp(buf.getvalue(), "image/png")
            self.assertEqual(ct, "image/webp")
            with Image.open(io.BytesIO(out_bytes)) as out_img:
                self.assertEqual(out_img.format, "WEBP")
                self.assertLessEqual(max(out_img.size), 800)


if __name__ == "__main__":
    unittest.main()
