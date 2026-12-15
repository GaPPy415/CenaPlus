"""Unit tests for Layers 1-5 non-LLM product grouping, display titles, and token aliases."""

from __future__ import annotations

import unittest

import numpy as np

from backend.data.group_products import (
    build_components,
    build_group_rows,
    choose_display_name,
    pick_stable_group_id,
    prepare_rows_layer1,
)
from backend.data.grouping_matcher import (
    layer5_merge_block,
    merge_bare_brand_clusters,
    smart_merge_block,
)
from backend.data.grouping_rules import (
    BARE_BRAND_SENTINEL,
    clean_name_tokens,
    clean_variant_allowlist,
    consonant_skeleton,
    extract_raw_safety_sig,
    guarded_fuzzy_merge,
    recover_qty_from_singular_price,
    safety_sigs_compatible,
    tokens_align,
    unified_base_qty,
)
from backend.data.tools.product_name_aliases import propose_tokens, token_pair_ok


def _row(
    idx: int,
    market: str,
    name: str,
    sorted_key: str,
    price: int = 100,
    in_stock: bool = True,
    main_cat: str = "Слатки и грицки",
    sub_cat: str = "Чоколади и чоколадни барови",
    variant: dict | None = None,
    product_name: str | None = None,
) -> dict:
    raw_sig = extract_raw_safety_sig(name)
    return {
        "id": f"00000000-0000-0000-0000-{idx:012d}",
        "market": market,
        "manufacturer_id": 1,
        "name": name,
        "product_name": product_name or sorted_key,
        "product_name_key": sorted_key,
        "product_name_sorted": " ".join(sorted(sorted_key.split())),
        "price": price,
        "in_stock": in_stock,
        "main_category": main_cat,
        "sub_category": sub_cat,
        "variant": clean_variant_allowlist(variant, raw_sig),
        "_raw_sig": raw_sig,
    }


class Layer1RulesTests(unittest.TestCase):
    def test_negation_and_singular_price_and_base_qty(self):
        self.assertFalse(guarded_fuzzy_merge("вода газирана", "вода негазирана"))
        self.assertFalse(guarded_fuzzy_merge("бадем печен", "бадем непечен"))
        self.assertFalse(tokens_align("газирана", "негазирана"))

        self.assertEqual(
            recover_qty_from_singular_price(665, "665 ден/кг"), (1000.0, "mv")
        )
        self.assertEqual(
            recover_qty_from_singular_price(505, "100 ГР: =50.5ДЕН"), (1000.0, "mv")
        )
        self.assertEqual(
            recover_qty_from_singular_price(179, "1 ПАРЧЕ =89.5ДЕН"), (2.0, "pcs")
        )
        self.assertEqual(
            recover_qty_from_singular_price(82, "17.08 100 ГР"), (480.0, "mv")
        )
        self.assertEqual(
            recover_qty_from_singular_price(137, "100gr = 100.00 ден."), (None, None)
        )

        self.assertEqual(unified_base_qty(400, "g"), unified_base_qty(400, "ml"))
        self.assertEqual(unified_base_qty(1, "l"), ("mv", 1000.0))
        self.assertEqual(unified_base_qty(6, "pcs"), ("pcs", 6.0))

    def test_cleanup_repairs_zur_glued_pct_and_bare_brand(self):
        self.assertIn(
            "кожа", clean_name_tokens("а вода ко мицеларна", "НИВЕА КО`А 400МЛ", 10)
        )
        self.assertIn(
            "сензитив", clean_name_tokens("висаж вода", "НИВЕА 400М СЕНЗИТИВ550166", 10)
        )
        self.assertIn(
            "шеќер", clean_name_tokens("во ер прав ше", "ШЕ]ЕР ВО ПРАВ 250Г", 279)
        )
        self.assertIn(
            "жолта", clean_name_tokens("олта лозова", "ЛОЗОВА `ОЛТА 0.2Л", 12)
        )
        self.assertEqual(
            clean_name_tokens(
                "крем чокол со 13%лешник крем", "КРЕМ 13%ЛЕШНИК 750гр", 709
            ),
            ["крем", "чокол", "со", "13%", "лешник"],
        )
        self.assertEqual(
            clean_name_tokens(
                "битолско јогурт 2.8%",
                "Јогурт Битолско 2.8% 1кг",
                42,
                mfr_own_tokens={42: {"бимилк", "битолско"}},
            ),
            ["јогурт", "2.8%"],
        )
        self.assertEqual(
            clean_name_tokens(
                "кока кола 1.75l пет",
                "КОКА КОЛА ПЕТ 1.75L",
                50,
                mfr_own_tokens={50: {"кока", "кола"}},
                is_null_product_name=True,
                has_qty=True,
                variant={"packaging": "|пет"},
            ),
            [BARE_BRAND_SENTINEL],
        )
        self.assertEqual(
            clean_name_tokens(
                "ајакс стакло 750ml",
                "АЈАКС СТАКЛО ПУМПА 750мл",
                60,
                mfr_own_tokens={60: {"ајакс"}},
                is_null_product_name=True,
                has_qty=True,
                variant={"packaging": "|пумпа"},
            ),
            ["стакло"],
        )

    def test_variant_allowlist_and_raw_safety_vetoes(self):
        erp_sig = extract_raw_safety_sig("НИВЕА ВОДА 550166")
        self.assertNotIn("code", clean_variant_allowlist({"code": "|550166"}, erp_sig))
        pasta_sig = extract_raw_safety_sig("Макарони Divella 500гр no.48")
        self.assertEqual(
            clean_variant_allowlist({"code": "|48"}, pasta_sig).get("code"), "|48"
        )

        blocked = [
            ("Варта батерија 4/1 АА", "Варта батерија 4/1 ААА"),
            ("Амбре солер масло Ф30 150мл", "Амбре солер масло Ф15 150мл"),
            ("Јогурт Кри Кри 150гр 0%автентичен", "Јогурт Кри Кри 150гр 2%автентичен"),
            ("Крема Нивеа 45+ 50мл", "Крема Нивеа 65+ 50мл"),
            ("Fino – Алуминиумска фолија 10m", "Fino – Алуминиумска фолија 20m"),
            ("НИВЕА МЛЕКО ЗА ТЕЛО К10 400МЛ", "МЛЕКО НИВЕА ЗА ТЕЛО 400МЛ"),
            ("Јајца Голден Ег М-10/1", "ЈАЈЦА ГОЛДЕН Л 10/1"),
            ("БЕКУТАН ВЛАЖНИ МАРАМЧИЊА 72/1 1/2", "БЕКУТАН ВЛАЖНИ МАРАМЧИЊА 72/1 1/3"),
            ("БРИСАЧИ ВИОЛЕТА 2/1", "БРИСАЧИ ТЕТА ВИОЛЕТА 2/1 ХХЛ"),
        ]
        for a, b in blocked:
            with self.subTest(a=a, b=b):
                self.assertFalse(
                    safety_sigs_compatible(
                        extract_raw_safety_sig(a), extract_raw_safety_sig(b)
                    )
                )

        self.assertTrue(
            safety_sigs_compatible(
                extract_raw_safety_sig("Јогурт Дукат 2.8% 330g"),
                extract_raw_safety_sig("Јогурт Дукат 2,8% 330гр"),
            )
        )
        self.assertTrue(
            safety_sigs_compatible(
                extract_raw_safety_sig("НИВЕА МЛЕКО К10 400МЛ"),
                extract_raw_safety_sig("Nivea Q10 – Млеко 400ml"),
            )
        )


class MatcherAndDisplayTests(unittest.TestCase):
    def test_phonetic_prefix_and_same_market_differentiator_and_mnn(self):
        self.assertEqual(consonant_skeleton("алпен"), consonant_skeleton("алпин"))
        self.assertTrue(tokens_align("алпен", "алпине"))
        self.assertTrue(tokens_align("зејтин", "масло"))
        self.assertTrue(tokens_align("лешник", "лешници"))
        self.assertFalse(tokens_align("бонбони", "бонбониера"))

        r1 = _row(
            1,
            "vero",
            "ГРАНОЛА ВИТАЛИА КОКОС БАДЕМ 60Г",
            "бадем гранола кокос",
            price=45,
        )
        r2 = _row(
            2,
            "vero",
            "ГРАНОЛА ВИТАЛИА ПРОТЕИН КОКОС БАДЕМ 60Г",
            "бадем гранола кокос протеин",
            price=66,
        )
        r3 = _row(
            3,
            "spar",
            "МУСЛИ ВИТАЛИА 60ГР ГРАНОЛА КОКОС БАДЕМ",
            "бадем гранола кокос мусли",
            price=45,
        )
        comps, _ = smart_merge_block([[r1], [r2], [r3]], brand_idf={})
        groups = [sorted(r["id"] for r in c) for c in comps]
        self.assertIn(sorted([r1["id"], r3["id"]]), groups)
        self.assertIn([r2["id"]], groups)

        m1 = _row(
            4,
            "ramstore",
            "ВИТАЛИА БАР СПОРТ АНАНАС БЕЛО ЧОКОЛАДО 60Г",
            "ананас бар бело спорт чоколадо",
            price=105,
        )
        m2 = _row(
            5,
            "vero",
            "ПЛОЧКА ВИТАЛИА СПОРТ АНАНАС БЕЛО ЧОКОЛАДО 60Г",
            "ананас бело плочка спорт чоколадо",
            price=105,
        )
        comps2, merges2 = smart_merge_block([[m1], [m2]], brand_idf={})
        self.assertEqual((len(comps2), len(merges2)), (1, 1))

    def test_hard_negatives_and_bare_brand_guards(self):
        pairs = [
            (
                _row(1, "vero", "Формула 1 400г", "млечна формула 1", 500),
                _row(2, "zito", "Формула 2 400г", "млечна формула 2", 500),
            ),
            (
                _row(3, "vero", "Милка лешник 250г", "чоколадо лешник", 200),
                _row(4, "zito", "Милка цел лешник 250г", "чоколадо цел лешник", 200),
            ),
            (
                _row(5, "vero", "Ариел прашок 2кг", "детергент прашок", 400),
                _row(6, "zito", "Ариел гел 2л", "детергент гел", 400),
            ),
            (
                _row(7, "vero", "Милка бело 100г", "бело чоколадо", 90),
                _row(8, "zito", "Милка темно 100г", "темно чоколадо", 90),
            ),
            (
                _row(
                    9,
                    "spar",
                    "Пиво Горско 0.5л",
                    "пиво",
                    48,
                    main_cat="Алкохолни пијалоци",
                    sub_cat="Пиво",
                ),
                _row(
                    10,
                    "bigshop",
                    "Пиво Горско 0.5л Light",
                    "лигхт пиво",
                    49,
                    main_cat="Алкохолни пијалоци",
                    sub_cat="Пиво",
                ),
            ),
            (
                _row(
                    11,
                    "vero",
                    "Јогурт Дукат 1л 2.8%",
                    "2.8% јогурт",
                    80,
                    main_cat="Млечни производи",
                    sub_cat="Јогурт и кисело млеко",
                ),
                _row(
                    12,
                    "zito",
                    "Јогурт Дукат 1л",
                    "јогурт",
                    80,
                    main_cat="Млечни производи",
                    sub_cat="Јогурт и кисело млеко",
                ),
            ),
        ]
        for a, b in pairs:
            with self.subTest(a=a["name"], b=b["name"]):
                comps, merges = smart_merge_block([[a], [b]], brand_idf={})
                self.assertEqual((len(comps), len(merges)), (2, 0))

        bare = _row(
            13,
            "ramstore",
            "КОКА КОЛА 1.75Л",
            BARE_BRAND_SENTINEL,
            83,
            main_cat="Безалкохолни пијалоци",
            sub_cat="Газирани сокови",
        )
        bare["_bare_brand"] = True
        zero = _row(
            14,
            "vero",
            "КОКА КОЛА ЗЕРО 1.75Л",
            "зеро",
            84,
            main_cat="Безалкохолни пијалоци",
            sub_cat="Газирани сокови",
        )
        self.assertEqual(len(merge_bare_brand_clusters([[bare], [zero]])[0]), 2)

        pk_bare = _row(15, "spar", "ПОП КЕК 35ГР", BARE_BRAND_SENTINEL, 15)
        pk_bare["_bare_brand"] = True
        pk_a = _row(16, "vero", "КОЛАЧИ ПОП КЕК КАКАО 35ГР", "какао колачи", 16)
        pk_b = _row(17, "vero", "КОЛАЧИ ПОП КЕК ЛИМОН 35ГР", "колачи лимон", 17)
        self.assertEqual(
            len(merge_bare_brand_clusters([[pk_bare], [pk_a], [pk_b]])[0]), 3
        )

    def test_nutella_400g_end_to_end_and_display_titles_and_stable_id(self):
        raw_rows = [
            {
                "id": "00000000-0000-0000-0000-000000000001",
                "market": "elida",
                "manufacturer_id": 709,
                "name": "Крем Нутела 400гр",
                "product_name": "крем",
                "product_name_key": "крем",
                "product_name_sorted": "крем",
                "quantity_value": 400.0,
                "quantity_unit": "g",
                "is_fluid": False,
                "variant": {},
                "metadata": None,
                "price": 265,
                "singular_price": None,
                "in_stock": True,
                "main_category": "Сосови, намази и конзерви",
                "sub_category": "Слатки намази (мед, џем, нутела)",
            },
            {
                "id": "00000000-0000-0000-0000-000000000002",
                "market": "ramstore",
                "manufacturer_id": 709,
                "name": "НУТЕЛА 400 Г",
                "product_name": None,
                "product_name_key": "нутела 400g",
                "product_name_sorted": "400g нутела",
                "quantity_value": 400.0,
                "quantity_unit": "g",
                "is_fluid": False,
                "variant": {},
                "metadata": None,
                "price": 249,
                "singular_price": None,
                "in_stock": True,
                "main_category": "Сосови, намази и конзерви",
                "sub_category": "Слатки намази (мед, џем, нутела)",
            },
            {
                "id": "00000000-0000-0000-0000-000000000003",
                "market": "reptil",
                "manufacturer_id": 709,
                "name": "Nutella- еурокрем 400g",
                "product_name": "еурокрем",
                "product_name_key": "еурокрем",
                "product_name_sorted": "еурокрем",
                "quantity_value": 400.0,
                "quantity_unit": "g",
                "is_fluid": False,
                "variant": {},
                "metadata": None,
                "price": 279,
                "singular_price": None,
                "in_stock": True,
                "main_category": "Сосови, намази и конзерви",
                "sub_category": "Слатки намази (мед, џем, нутела)",
            },
            {
                "id": "00000000-0000-0000-0000-000000000004",
                "market": "kam",
                "manufacturer_id": 709,
                "name": "КРЕМ НУТЕЛА 400ГР 13% ЛЕШНИК",
                "product_name": "крем 13% лешник",
                "product_name_key": "крем 13% лешник",
                "product_name_sorted": "13% крем лешник",
                "quantity_value": 400.0,
                "quantity_unit": "g",
                "is_fluid": False,
                "variant": {},
                "metadata": None,
                "price": 239,
                "singular_price": None,
                "in_stock": True,
                "main_category": "Слатки и грицки",
                "sub_category": "Кекси, вафли и бисквити",
            },
        ]
        prepared, singletons, _ = prepare_rows_layer1(raw_rows, {}, {709: {"нутела"}})
        self.assertEqual(singletons, [])
        c3, _ = merge_bare_brand_clusters(
            smart_merge_block(build_components(prepared), brand_idf={})[0]
        )
        self.assertEqual((len(c3), len(c3[0])), (1, 4))
        built = build_group_rows(c3, 709, mfr_display_names={709: "Нутела"})
        self.assertNotEqual(built[0][0]["product_name"], BARE_BRAND_SENTINEL)
        self.assertEqual(
            built[0][0]["sub_category"], "Слатки намази (мед, џем, нутела)"
        )

        claimed: set[str] = set()
        self.assertEqual(
            pick_stable_group_id(
                [{"group_id": "aaa"}, {"group_id": "bbb"}, {"group_id": "aaa"}], claimed
            ),
            "aaa",
        )
        self.assertNotEqual(pick_stable_group_id([{"group_id": "aaa"}], claimed), "aaa")

        r_zur = _row(
            1,
            "zur",
            "ПОДРАВКА? СУПА ГОВЕДСКА 65Г",
            "супа говедска",
            product_name="супа говедска",
        )
        r_zur["quantity_value"] = 65.0
        r_zur["quantity_unit"] = "g"
        self.assertEqual(
            choose_display_name(
                [r_zur], manufacturer_id=5, mfr_display_names={5: "Подравка"}
            ),
            "Подравка – Супа говедска 65g",
        )
        r_rep = _row(
            2, "reptil", "Intesa Styling – Лак 300ml", "лак", product_name="лак"
        )
        r_big = _row(3, "bigshop", "Лак Intesa 300мл", "лак", product_name="лак")
        self.assertEqual(
            choose_display_name([r_zur, r_big, r_rep]), "Intesa Styling – Лак 300ml"
        )
        self.assertEqual(choose_display_name([r_zur, r_big]), "Лак Intesa 300мл")
        self.assertEqual(
            choose_display_name(
                [_row(4, "elida", "Циф лимон 500мл   12#", "лимон", product_name="")]
            ),
            "Циф лимон 500мл",
        )

    def test_layer5_embeddings_and_token_aliases(self):
        unit = lambda vals: (
            (v := np.asarray(vals, dtype=np.float32)) / np.linalg.norm(v)
        )
        a = _row(
            1,
            "bigshop",
            "Pepsi 330ml Lime",
            "сок лиме",
            35,
            main_cat="Безалкохолни пијалоци",
            sub_cat="Газирани сокови",
            product_name="pepsi lime",
        )
        b = _row(
            2,
            "vero",
            "Пепси Лимета 0.33л",
            "пијалок лимета",
            34,
            main_cat="Безалкохолни пијалоци",
            sub_cat="Газирани сокови",
            product_name="пепси лимета",
        )
        comps, merges = layer5_merge_block(
            [[a], [b]],
            {"pepsi lime": unit([1.0, 0.0]), "пепси лимета": unit([0.96, 0.28])},
            cos_thresh=0.72,
            max_price_ratio=1.80,
        )
        self.assertEqual((len(comps), len(merges)), (1, 1))

        # Non-food and price_ratio > 1.80 stay blocked
        nf1 = _row(
            3,
            "ramstore",
            "Нурди хеланки",
            "хеланки",
            269,
            main_cat="Облека",
            sub_cat="Чорапи",
            product_name="хеланки",
        )
        nf2 = _row(
            4,
            "stokomak",
            "Чорапи Нурди",
            "чорапи",
            269,
            main_cat="Облека",
            sub_cat="Чорапи",
            product_name="чорапи",
        )
        self.assertEqual(
            len(
                layer5_merge_block(
                    [[nf1], [nf2]],
                    {"хеланки": unit([1.0, 0.0]), "чорапи": unit([0.99, 0.14])},
                    0.72,
                    1.80,
                )[0]
            ),
            2,
        )

        self.assertTrue(token_pair_ok("алпен", "алпин"))
        self.assertFalse(token_pair_ok("бонбони", "бонбониера"))
        self.assertFalse(token_pair_ok("алпин", "алпин"))
        proposals = {
            p["alias_token"]: p["canonical_token"]
            for p in propose_tokens(
                [
                    {
                        "product_name_key": "чоколадо алпин милк",
                        "rows": 10,
                        "markets": 4,
                    },
                    {
                        "product_name_key": "чоколадо алпен милк",
                        "rows": 2,
                        "markets": 1,
                    },
                ]
            )
        }
        self.assertEqual(proposals, {"алпен": "алпин"})

    def test_egg_size_margarine_and_erp_placeholder_rules(self):
        self.assertTrue(
            safety_sigs_compatible(
                extract_raw_safety_sig("ЈАЈЦЕ СУПЕР 10/1 ХЛ"),
                extract_raw_safety_sig("Супер Јајце – Јајца XL 10/1"),
            )
        )
        self.assertEqual(
            extract_raw_safety_sig('ЈАЈЦА "Л" 10/1 ЖИВИНО').get("egg_size"), "l"
        )
        self.assertTrue(
            all(
                tokens_align(a, b)
                for a, b in (("цлассиц", "класик"), ("зеј", "масло"), ("зеј", "зејтин"))
            )
        )
        self.assertNotIn(
            "code",
            clean_variant_allowlist(
                {"code": "|12"},
                {},
                raw_name="Маргарин Бордс еве маслиново 500гр  12",
                market="elida",
            ),
        )

        mc = "Основни намирници"
        sc = "Маргарин и масти за готвење"
        reg = _row(
            1,
            "reptil",
            "Dobro Jutro – Маргарин 250g",
            "маргарин",
            79,
            main_cat=mc,
            sub_cat=sc,
        )
        diet = _row(
            2,
            "vero",
            "МАРГАРИН ДОБРО УТРО ДИЕТ 250Г",
            "диет маргарин",
            65,
            main_cat=mc,
            sub_cat=sc,
        )
        soft_in = _row(
            3,
            "vero",
            "МАРГАРИН ДОБРО УТРО СОФТ 250Г",
            "маргарин софт",
            75,
            main_cat=mc,
            sub_cat=sc,
        )
        soft_oos = _row(
            4,
            "vero",
            "МАРГАРИН ДОБРО УТРО СОФТ 250Г (КРАТОК РОК)",
            "маргарин софт",
            70,
            in_stock=False,
            main_cat=mc,
            sub_cat=sc,
        )
        self.assertEqual(
            len(
                smart_merge_block([[reg], [diet], [soft_in, soft_oos]], brand_idf={})[0]
            ),
            3,
        )

        u1 = _row(
            5,
            "zur",
            "КРИСТАЛ УНИВЕРЗАЛ 250Г",
            "универзален",
            42,
            main_cat=mc,
            sub_cat=sc,
        )
        u2 = _row(
            6,
            "ramstore",
            "КРИСТАЛ УНИВЕРЗАЛЕН МАРГАРИН 250Г",
            "маргарин универзален",
            38,
            main_cat=mc,
            sub_cat=sc,
        )
        self.assertEqual(len(smart_merge_block([[u1], [u2]], brand_idf={})[0]), 1)

        d1 = _row(
            7,
            "reptil",
            "Dijamant – Маргарин 250g",
            "маргарин",
            55,
            main_cat=mc,
            sub_cat=sc,
        )
        d2 = _row(
            8,
            "bigshop",
            "Маргарин Dijamant 250гр Classic",
            "маргарин цлассиц",
            54,
            main_cat=mc,
            sub_cat=sc,
        )
        d3 = _row(
            9,
            "vero",
            "МАРГАРИН ДИЈАМАНТ КЛАСИК 250Г",
            "класик маргарин",
            54,
            main_cat=mc,
            sub_cat=sc,
        )
        self.assertEqual(len(smart_merge_block([[d1], [d2], [d3]], brand_idf={})[0]), 1)

        e1 = _row(
            10,
            "elida",
            "Производ композит Бордс еве 250гр  24",
            "композит производ",
            82,
            main_cat=mc,
            sub_cat=sc,
        )
        e2 = _row(
            11,
            "reptil",
            "Bords Eve – Маргарин 250g",
            "маргарин",
            67,
            main_cat=mc,
            sub_cat=sc,
        )
        self.assertEqual(len(merge_bare_brand_clusters([[e1], [e2]])[0]), 1)


if __name__ == "__main__":
    unittest.main()
