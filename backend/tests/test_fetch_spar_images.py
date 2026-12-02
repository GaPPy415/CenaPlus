"""Unit tests for `backend.data.tools.fetch_spar_images`.

Run:
    python -m unittest backend.tests.test_fetch_spar_images
"""

from __future__ import annotations

import io
import unittest

from backend.data.tools.fetch_spar_images import (
    VerifiedMatch,
    align_verified_matches,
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


class HillcrestParsingTests(unittest.TestCase):
    def test_spar_brand_filter_rejects_false_substrings(self):
        self.assertTrue(is_spar_brand_hillcrest_title("GOUDA CHEESE 400G SPAR SK6001008684029"))
        self.assertTrue(is_spar_brand_hillcrest_title("SPAR CORN FLAKES 1KG SK6001008742354"))
        self.assertFalse(is_spar_brand_hillcrest_title("SPAR-LETTA CREME SODA 2L SK6001134087305"))
        self.assertFalse(is_spar_brand_hillcrest_title("AQUELLE APPLE SPARKLING DRINK 500ML"))
        self.assertFalse(is_spar_brand_hillcrest_title("WHITE CHEDDER CHEESE 400G PARMALAT"))
        self.assertFalse(is_spar_brand_hillcrest_title("ASPARAGUS SPEARS 400G"))

    def test_full_image_url_strips_thumb_prefix(self):
        thumb = "https://hillcrestkwikspar.co.za/shop/public/6/images/products/thumb_abc_123.jpg"
        self.assertEqual(
            hillcrest_full_image_url(thumb),
            "https://hillcrestkwikspar.co.za/shop/public/6/images/products/abc_123.jpg",
        )
        direct = "https://hillcrestkwikspar.co.za/shop/public/6/images/products/2018/08/item.jpg"
        self.assertEqual(hillcrest_full_image_url(direct), direct)

    def test_parse_hillcrest_html_filters_to_spar_brand(self):
        html = """
        <div class="product-box">
          <a href="https://hillcrestkwikspar.co.za/shop/product/gouda-spar" id="special-link-1">
            <figure><img src="https://hillcrestkwikspar.co.za/shop/public/6/images/products/thumb_g1.jpg"></figure>
            <h2>GOUDA CHEESE 400G SPAR SK6001008684029</h2>
          </a>
        </div>
        <div class="product-box">
          <a href="https://hillcrestkwikspar.co.za/shop/product/parmalat-cheddar" id="special-link-2">
            <figure><img src="https://hillcrestkwikspar.co.za/shop/public/6/images/products/thumb_p1.jpg"></figure>
            <h2>CHEDDAR CHEESE 400G PARMALAT SK6001049014113</h2>
          </a>
        </div>
        <div class="product-box">
          <a href="https://hillcrestkwikspar.co.za/shop/product/sparletta" id="special-link-3">
            <figure><img src="https://hillcrestkwikspar.co.za/shop/public/6/images/products/thumb_s1.jpg"></figure>
            <h2>SPAR-LETTA CREME SODA 2L SK6001134087305</h2>
          </a>
        </div>
        """
        items = parse_hillcrest_html(html)
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["title"], "GOUDA CHEESE 400G SPAR SK6001008684029")
        self.assertEqual(
            items[0]["image_url"],
            "https://hillcrestkwikspar.co.za/shop/public/6/images/products/g1.jpg",
        )


class QuantityAndScoringTests(unittest.TestCase):
    def test_parse_base_qty(self):
        self.assertEqual(parse_base_qty("SPAR CORN FLAKES 1KG"), ("mass_vol", 1000.0))
        self.assertEqual(parse_base_qty("PASSATA 500 ml"), ("mass_vol", 500.0))
        self.assertEqual(parse_base_qty("1,5 l"), ("mass_vol", 1500.0))
        self.assertEqual(parse_base_qty("30 pcs"), ("pcs", 30.0))
        self.assertEqual(parse_base_qty("no qty"), (None, None))

    def test_group_base_qty_prefers_structured_fields(self):
        g = {"qty_val": 1.5, "qty_unit": "l", "raw_names": ["ЛЕДЕН ЧАЈ 1.5Л СПАР"]}
        self.assertEqual(group_base_qty(g), ("mass_vol", 1500.0))

    def test_score_candidate_rewards_name_and_qty_match(self):
        q = tokenize("provolone piccante cheese")
        qp = {t[:5] for t in q if len(t) >= 5}
        good = tokenize("Provolone valpadana dop")
        good_p = {t[:5] for t in good if len(t) >= 5}
        weak = tokenize("Biscotti al cacao")
        weak_p = {t[:5] for t in weak if len(t) >= 5}
        s_good = score_candidate(q, qp, good, good_p, set(), ("mass_vol", 250.0), ("mass_vol", 250.0))
        s_weak = score_candidate(q, qp, weak, weak_p, set(), ("mass_vol", 250.0), ("mass_vol", 250.0))
        self.assertGreater(s_good, s_weak)


class AlignmentGuardTests(unittest.TestCase):
    def test_alignment_is_keyed_by_group_id_and_rejects_cross_item_codes(self):
        g1 = {
            "group_id": "g-1",
            "name": "Спар – Њоки 500g",
            "raw_names": ["СВЕЖИ ЊОКИ 500ГР ДЕСПАР"],
            "main_category": "Пекара",
            "sub_category": "Кроасани и пецива",
            "in_stock": True,
            "product_ids": ["p-1"],
        }
        g2 = {
            "group_id": "g-2",
            "name": "Спар – Фусили 500g",
            "raw_names": ["ФУСИЛИ 500ГР ДЕСПАР"],
            "main_category": "Пекара",
            "sub_category": "Кроасани и пецива",
            "in_stock": True,
            "product_ids": ["p-2"],
        }
        off1 = [{"code": "9100000099965", "product_name": "Gnocchi", "brands": ["xx:Despar"], "quantity": "500 g"}]
        off2 = [{"code": "9100000203065", "product_name": "Fusilli", "brands": ["xx:despar"], "quantity": "500 g"}]
        batch = [(g1, None, [], off1), (g2, None, [], off2)]

        # Model skipped g-1 and returned only g-2, plus tried to assign g-2's code to g-1 if confused
        parsed = [
            VerifiedMatch(
                group_id="g-2",
                source="openfoodfacts",
                off_codes=["9100000203065"],
                confidence="high",
                reason="Exact match",
            ),
            VerifiedMatch(
                group_id="g-1",
                source="openfoodfacts",
                off_codes=["9100000203065"],  # belongs to g-2, NOT g-1!
                confidence="high",
                reason="Wrong item code",
            ),
        ]
        aligned = align_verified_matches(batch, parsed)
        by_id = {r["group_id"]: r for r in aligned}
        self.assertEqual(by_id["g-2"]["source"], "openfoodfacts")
        self.assertEqual(by_id["g-2"]["off_candidates"][0]["code"], "9100000203065")
        # g-1 MUST be rejected because 9100000203065 is not in g-1's own shortlist!
        self.assertEqual(by_id["g-1"]["source"], "none")


class ImageNormalizationTests(unittest.TestCase):
    @unittest.skipIf(Image is None, "Pillow not installed")
    def test_converts_and_downscales_to_webp(self):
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
