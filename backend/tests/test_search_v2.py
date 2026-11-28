"""Tests for Search v2: Latin folding, quantity parsing, /search, and /suggest."""

from __future__ import annotations

import unittest

from backend.data.text_utils import (
    extract_search_quantity,
    to_search_latin,
    tokenize_search_query,
)


class SearchTextUtilsTests(unittest.TestCase):
    def test_to_search_latin_folds_cyrillic_and_latin_variants_identically(self):
        self.assertEqual(to_search_latin("кашкавал"), "kaskaval")
        self.assertEqual(to_search_latin("kaškaval"), "kaskaval")
        self.assertEqual(to_search_latin("kashkaval"), "kaskaval")
        self.assertEqual(to_search_latin("kaskaval"), "kaskaval")

        self.assertEqual(to_search_latin("чоколадо"), "cokolado")
        self.assertEqual(to_search_latin("chokolado"), "cokolado")
        self.assertEqual(to_search_latin("čokolado"), "cokolado")

        self.assertEqual(to_search_latin("жито"), "zito")
        self.assertEqual(to_search_latin("zhito"), "zito")
        self.assertEqual(to_search_latin("ѓеврек"), "gevrek")
        self.assertEqual(to_search_latin("gjevrek"), "gevrek")
        self.assertEqual(to_search_latin("ќофте"), "kofte")
        self.assertEqual(to_search_latin("kjofte"), "kofte")
        self.assertEqual(to_search_latin("сирење"), "sirenje")
        self.assertEqual(to_search_latin("љутеница"), "ljutenica")
        self.assertEqual(to_search_latin("џем"), "dzem")
        self.assertEqual(to_search_latin("Млеко 2,8% 1L"), "mleko 2.8% 1l")

    def test_extract_search_quantity_parses_cyrillic_and_latin_units(self):
        rem, qty = extract_search_quantity("бимилк млеко 1л")
        self.assertEqual(rem, "бимилк млеко")
        self.assertEqual(qty["qty_kind"], "mass_vol")
        self.assertEqual(qty["base_qty"], 1000.0)
        self.assertEqual(qty["display"], "1л")

        rem, qty = extract_search_quantity("kafe 200g")
        self.assertEqual(rem, "kafe")
        self.assertEqual(qty["base_qty"], 200.0)
        self.assertEqual(qty["display"], "200г")

        rem, qty = extract_search_quantity("coca cola 0,5 l")
        self.assertEqual(rem, "coca cola")
        self.assertEqual(qty["base_qty"], 500.0)
        self.assertEqual(qty["display"], "0.5л")

        rem, qty = extract_search_quantity("јајца 10 пар")
        self.assertEqual(rem, "јајца")
        self.assertEqual(qty["qty_kind"], "pcs")
        self.assertEqual(qty["base_qty"], 10.0)
        self.assertEqual(qty["display"], "10 пар")

        # Percentages must NOT be stripped as quantities.
        rem, qty = extract_search_quantity("млеко 3.2%")
        self.assertEqual(rem, "млеко 3.2%")
        self.assertIsNone(qty)

        # Zero and absurd/infinite quantities are rejected cleanly without crashing.
        self.assertEqual(extract_search_quantity("млеко 0л"), ("млеко 0л", None))
        huge = "млеко " + "9" * 400 + "л"
        self.assertEqual(extract_search_quantity(huge), (huge, None))

    def test_tokenize_search_query_generates_bidirectional_c_k_alternates(self):
        toks = tokenize_search_query("coca cola")
        self.assertEqual([(t["lat"], t["lat_alt"]) for t in toks], [("coca", "koka"), ("cola", "kola")])

        cyr_k = tokenize_search_query("кока кола")
        self.assertEqual([(t["lat"], t["lat_alt"]) for t in cyr_k], [("koka", "coca"), ("kola", "cola")])

        cyr_toks = tokenize_search_query("чоколадо")
        self.assertEqual(cyr_toks[0]["lat"], "cokolado")
        self.assertEqual(cyr_toks[0]["lat_alt"], "cocolado")

        ch_toks = tokenize_search_query("chokolado")
        self.assertEqual(ch_toks[0]["lat"], "cokolado")
        self.assertEqual(ch_toks[0]["lat_alt"], "")


class LiveSearchApiTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from dotenv import find_dotenv, load_dotenv

        load_dotenv(find_dotenv())
        try:
            from backend.api import search_products, suggest_search
            from backend.data.db_utils import connect_to_db

            cls.conn = connect_to_db()
            cls.conn.autocommit = True
            cls.search_products = staticmethod(search_products)
            cls.suggest_search = staticmethod(suggest_search)
        except Exception as exc:  # pragma: no cover - skip if DB offline
            raise unittest.SkipTest(f"PostgreSQL not reachable: {exc}")

    @classmethod
    def tearDownClass(cls):
        if getattr(cls, "conn", None):
            cls.conn.close()

    def test_sql_and_python_mk_to_search_latin_parity(self):
        samples = [
            "млеко 3,2%",
            "Кашкавал 400г",
            "kashkaval",
            "Чоколадо Милка",
            "chokolado",
            "жито",
            "zhito",
            "ѓеврек",
            "ќофте",
            "џем",
            "сирење",
            "љутеница",
            "Dr. Oetker",
            "Coca-Cola 1,5L",
            "Twix",
            "Quaker",
        ]
        with self.conn.cursor() as cur:
            for s in samples:
                cur.execute("SELECT public.mk_to_search_latin(%s)", (s,))
                self.assertEqual(cur.fetchone()[0], to_search_latin(s), s)

    def test_broad_term_brand_quantity_and_fallback(self):
        # Broad Macedonian staple returns many results (used to return ~8).
        mleko = self.search_products("млеко", page=1, per_page=24)
        self.assertGreater(mleko["total"], 50)
        self.assertFalse(mleko["quantity_fallback"])
        self.assertIsNone(mleko["quantity_requested"])

        # Quantity match filters to 1L.
        mleko_1l = self.search_products("млеко 1л", page=1, per_page=12)
        self.assertGreater(mleko_1l["total"], 10)
        self.assertEqual(mleko_1l["quantity_requested"], "1л")
        self.assertFalse(mleko_1l["quantity_fallback"])

        # Non-existent quantity falls back cleanly with message metadata.
        mleko_7l = self.search_products("млеко 7л", page=1, per_page=12)
        self.assertGreater(mleko_7l["total"], 10)
        self.assertEqual(mleko_7l["quantity_requested"], "7л")
        self.assertTrue(mleko_7l["quantity_fallback"])

        # Latin + brand + product + quantity.
        bimilk = self.search_products("bimilk mleko 1l", page=1, per_page=12)
        self.assertGreater(bimilk["total"], 0)
        self.assertEqual(bimilk["quantity_requested"], "1л")
        self.assertFalse(bimilk["quantity_fallback"])

        # Latin folded diacritics/digraphs match identically.
        k1 = self.search_products("kaskaval", page=1, per_page=12)
        k2 = self.search_products("kashkaval", page=1, per_page=12)
        self.assertGreater(k1["total"], 20)
        self.assertEqual(k1["total"], k2["total"])

    def test_suggest_returns_manufacturers_categories_and_products(self):
        s_mle = self.suggest_search("mle")
        self.assertGreater(len(s_mle["categories"]), 0)
        self.assertGreater(len(s_mle["products"]), 0)

        s_bim = self.suggest_search("bim")
        mfr_names = [m["name"] for m in s_bim["manufacturers"]]
        self.assertIn("бимилк", mfr_names)
        self.assertGreater(len(s_bim["products"]), 0)

        # 2-char suggest skips the 107k product scan while still returning brand/category matches.
        s_short = self.suggest_search("мл")
        self.assertEqual(s_short["products"], [])
        self.assertGreater(len(s_short["categories"]), 0)

    def test_typo_fallback_pure_quantity_short_guard_and_coca_cola_parity(self):
        # Fuzzy typo fallback recovers misspellings.
        typo = self.search_products("бимилкк", page=1, per_page=12)
        self.assertGreater(typo["total"], 0)

        # Pure quantity query returns matching sizes without fallback.
        pure_qty = self.search_products("1л", page=1, per_page=12)
        self.assertGreater(pure_qty["total"], 50)
        self.assertEqual(pure_qty["quantity_requested"], "1л")
        self.assertFalse(pure_qty["quantity_fallback"])

        # 1-char text query short-circuits cleanly without full-table regex scan.
        one_char = self.search_products("м", page=1, per_page=12)
        self.assertEqual(one_char["total"], 0)

        # Huge quantity does not crash with OverflowError.
        huge = self.search_products("млеко " + "9" * 400 + "л", page=1, per_page=12)
        self.assertIsNone(huge["quantity_requested"])

        # Cyrillic "кока кола" matches Latin-titled Coca-Cola products too.
        cyr = self.search_products("кока кола", page=1, per_page=12)
        lat = self.search_products("coca cola", page=1, per_page=12)
        self.assertGreater(cyr["total"], 0)
        self.assertEqual(cyr["total"], lat["total"])


if __name__ == "__main__":
    unittest.main()
