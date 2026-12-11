"""Unit tests for Layers 1-5 non-LLM product grouping rules and safety vetoes.

Pure in-memory suite (no Postgres or Ollama connection required).
"""

from __future__ import annotations

import unittest

import numpy as np

from backend.data.grouping_display import build_group_rows, choose_display_name, pick_stable_group_id
from backend.data.grouping_matcher import merge_bare_brand_clusters, smart_merge_block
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
from backend.data.group_products import build_components, prepare_rows_layer1
from backend.data.local_embeddings import layer5_merge_block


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


class Layer1HelpersTests(unittest.TestCase):
    def test_negation_opposites_never_fuzzy_merge(self):
        self.assertFalse(guarded_fuzzy_merge("вода газирана", "вода негазирана"))
        self.assertFalse(guarded_fuzzy_merge("бадем печен", "бадем непечен"))
        self.assertFalse(tokens_align("газирана", "негазирана"))
        self.assertFalse(tokens_align("печен", "непечен"))

    def test_singular_price_quantity_recovery(self):
        self.assertEqual(recover_qty_from_singular_price(665, "665 ден/кг"), (1000.0, "mv"))
        self.assertEqual(recover_qty_from_singular_price(505, "100 ГР: =50.5ДЕН"), (1000.0, "mv"))
        self.assertEqual(recover_qty_from_singular_price(387, "100ml = 387.00 ден."), (100.0, "mv"))
        self.assertEqual(recover_qty_from_singular_price(179, "1 ПАРЧЕ =89.5ДЕН"), (2.0, "pcs"))
        # Zur/Dim space-separated format ("17.08 100 ГР", "43.60 100ГР")
        self.assertEqual(recover_qty_from_singular_price(82, "17.08 100 ГР"), (480.0, "mv"))
        self.assertEqual(recover_qty_from_singular_price(109, "43.60 100ГР"), (250.0, "mv"))
        # Far outside +/-4% of any standard size -> None
        self.assertEqual(recover_qty_from_singular_price(137, "100gr = 100.00 ден."), (None, None))

    def test_unified_base_qty_folds_mass_and_volume(self):
        self.assertEqual(unified_base_qty(400, "g"), unified_base_qty(400, "ml"))
        self.assertEqual(unified_base_qty(1, "kg"), unified_base_qty(1000, "ml"))
        self.assertEqual(unified_base_qty(1, "l"), ("mv", 1000.0))
        self.assertEqual(unified_base_qty(6, "pcs"), ("pcs", 6.0))

    def test_zur_backtick_and_glued_erp_code_and_brand_alias_cleanup(self):
        toks = clean_name_tokens(
            "а вода ко мицеларна нормална",
            "НИВЕА МИЦЕЛАРНА ВОДА НОРМАЛНА КО`А 400МЛ",
            manufacturer_id=10,
        )
        self.assertIn("кожа", toks)
        self.assertNotIn("ко", toks)

        toks2 = clean_name_tokens(
            "висаж вода",
            "НИВЕА ВИСАЖ МИЦ.ВОДА 400М СЕНЗИТИВ550166",
            manufacturer_id=10,
        )
        self.assertIn("сензитив", toks2)

        toks3 = clean_name_tokens(
            "битолско јогурт 2.8%",
            "Јогурт Битолско 2.8% 1кг",
            manufacturer_id=42,
            mfr_own_tokens={42: {"бимилк", "битолско"}},
        )
        self.assertEqual(toks3, ["јогурт", "2.8%"])

        # Zur/Dim ]-for-ќ leak ("ШЕ]ЕР") and зејтин<->масло synonym
        toks4 = clean_name_tokens(
            "во ер прав ше",
            "ШЕ]ЕР ВО ПРАВ 250Г КРИСТАЛ",
            manufacturer_id=279,
        )
        self.assertIn("шеќер", toks4)
        self.assertTrue(tokens_align("зејтин", "масло"))

    def test_pick_stable_group_id_reuses_majority_and_prevents_collisions(self):
        claimed: set[str] = set()
        gid1 = pick_stable_group_id(
            [{"group_id": "aaa"}, {"group_id": "bbb"}, {"group_id": "aaa"}, {"group_id": None}],
            claimed,
        )
        self.assertEqual(gid1, "aaa")
        gid2 = pick_stable_group_id([{"group_id": "aaa"}], claimed)
        self.assertNotEqual(gid2, "aaa")
        self.assertIn(gid2, claimed)

    def test_variant_allowlist_keeps_model_codes_drops_erp_codes(self):
        erp_sig = extract_raw_safety_sig("НИВЕА ВОДА 550166")
        self.assertNotIn("code", clean_variant_allowlist({"code": "|550166", "note": "|abc"}, erp_sig))

        pasta_sig = extract_raw_safety_sig("Макарони Divella 500гр no.48")
        self.assertEqual(clean_variant_allowlist({"code": "|48"}, pasta_sig).get("code"), "|48")

        shoe_sig = extract_raw_safety_sig("ПАТИКИ С126-6")
        self.assertEqual(clean_variant_allowlist({"code": "|с1266"}, shoe_sig).get("code"), "|с1266")

    def test_raw_safety_signature_blocks_battery_spf_pct_age(self):
        self.assertFalse(safety_sigs_compatible(
            extract_raw_safety_sig("Варта батерија 4/1 АА"),
            extract_raw_safety_sig("Варта батерија 4/1 ААА"),
        ))
        self.assertFalse(safety_sigs_compatible(
            extract_raw_safety_sig("Амбре солер масло Ф30 150мл"),
            extract_raw_safety_sig("Амбре солер масло Ф15 150мл"),
        ))
        self.assertFalse(safety_sigs_compatible(
            extract_raw_safety_sig("Јогурт грчки Кри Кри 150гр 0%автентичен"),
            extract_raw_safety_sig("Јогурт грчки Кри Кри 150гр 2%автентичен"),
        ))
        self.assertFalse(safety_sigs_compatible(
            extract_raw_safety_sig("Крема Нивеа 45+ 50мл"),
            extract_raw_safety_sig("Крема Нивеа 65+ 50мл"),
        ))
        # Comma vs dot fat % is compatible!
        self.assertTrue(safety_sigs_compatible(
            extract_raw_safety_sig("Јогурт Дукат 2.8% 330g"),
            extract_raw_safety_sig("Јогурт Дукат 2,8% 330гр"),
        ))
        # Foil roll lengths, Q10, egg sizes M/L, multi-pack wipes, and XXL never cross-merge
        self.assertFalse(safety_sigs_compatible(
            extract_raw_safety_sig("Fino – Алуминиумска фолија 10m"),
            extract_raw_safety_sig("Fino – Алуминиумска фолија 20m"),
        ))
        self.assertFalse(safety_sigs_compatible(
            extract_raw_safety_sig("НИВЕА МЛЕКО ЗА ТЕЛО К10 400МЛ"),
            extract_raw_safety_sig("МЛЕКО НИВЕА ЗА ТЕЛО 400МЛ"),
        ))
        self.assertTrue(safety_sigs_compatible(
            extract_raw_safety_sig("НИВЕА МЛЕКО ЗА ТЕЛО К10 400МЛ"),
            extract_raw_safety_sig("Nivea Q10 – Млеко за тело 400ml"),
        ))
        self.assertFalse(safety_sigs_compatible(
            extract_raw_safety_sig("Јајца Голден Ег М-10/1"),
            extract_raw_safety_sig("ЈАЈЦА ГОЛДЕН Л 10/1"),
        ))
        self.assertTrue(safety_sigs_compatible(
            extract_raw_safety_sig("ЈАЈЦЕ СУПЕР 10/1 ХЛ"),
            extract_raw_safety_sig("Супер Јајце – Јајца XL 10/1"),
        ))
        self.assertEqual(
            extract_raw_safety_sig('ЈАЈЦА "Л" 10/1 ЖИВИНО').get("egg_size"),
            "l",
        )
        self.assertFalse(safety_sigs_compatible(
            extract_raw_safety_sig("БЕКУТАН ВЛАЖНИ МАРАМЧИЊА 72/1 1/2"),
            extract_raw_safety_sig("БЕКУТАН ВЛАЖНИ МАРАМЧИЊА 72/1 1/3"),
        ))
        self.assertFalse(safety_sigs_compatible(
            extract_raw_safety_sig("БРИСАЧИ ВИОЛЕТА 2/1"),
            extract_raw_safety_sig("БРИСАЧИ ТЕТА ВИОЛЕТА 2/1 ХХЛ"),
        ))

    def test_glued_pct_split_edge_backtick_and_bare_brand_cleanup(self):
        # Glued %word splits into separate tokens; duplicates collapsed
        toks = clean_name_tokens(
            "крем чокол со 13%лешник крем",
            "КРЕМ ЧОКОЛ. СО 13%ЛЕШНИК 750гр. НУТЕЛА",
            manufacturer_id=709,
        )
        self.assertEqual(toks, ["крем", "чокол", "со", "13%", "лешник"])

        # Leading/trailing Zur backtick=ж
        toks_zur = clean_name_tokens(
            "олта лозова ракија",
            "ЛОЗОВА `ОЛТА КУМОВА РАКИЈА 0.2Л ТИКВЕШ",
            manufacturer_id=12,
        )
        self.assertIn("жолта", toks_zur)
        self.assertNotIn("олта", toks_zur)

        toks_zur2 = clean_name_tokens(
            "оран",
            "ФАНТА ОРАН` ДУО ПАК 2Х1.250МЛ",
            manufacturer_id=13,
        )
        self.assertEqual(toks_zur2, ["оранж"])

        # Bare-brand fallback (product_name=None on branded+sized item) strips qty & tracked packaging
        bare = clean_name_tokens(
            "нутела 400g",
            "НУТЕЛА 400 Г",
            manufacturer_id=709,
            mfr_own_tokens={709: {"нутела"}},
            is_null_product_name=True,
            has_qty=True,
            variant={},
        )
        self.assertEqual(bare, [BARE_BRAND_SENTINEL])

        bare_pet = clean_name_tokens(
            "кока кола 1.75l пет",
            "КОКА КОЛА ПЕТ 1.75L",
            manufacturer_id=50,
            mfr_own_tokens={50: {"кока", "кола"}},
            is_null_product_name=True,
            has_qty=True,
            variant={"packaging": "|пет"},
        )
        self.assertEqual(bare_pet, [BARE_BRAND_SENTINEL])

        # Non-packaging words (e.g. Ajax glass cleaner where packaging=пумпа) are NOT stripped
        not_bare = clean_name_tokens(
            "ајакс стакло 750ml",
            "АЈАКС СТАКЛО ПУМПА 750мл",
            manufacturer_id=60,
            mfr_own_tokens={60: {"ајакс"}},
            is_null_product_name=True,
            has_qty=True,
            variant={"packaging": "|пумпа"},
        )
        self.assertEqual(not_bare, ["стакло"])


class Layers2To4MatcherTests(unittest.TestCase):
    def test_phonetic_and_prefix_alignment(self):
        self.assertEqual(consonant_skeleton("алпен"), consonant_skeleton("алпин"))
        self.assertEqual(consonant_skeleton("алпине"), consonant_skeleton("алпин"))
        self.assertTrue(tokens_align("алпен", "алпине"))
        self.assertTrue(tokens_align("брајтенинг", "брајтинг"))
        self.assertTrue(tokens_align("каптаин", "кептан"))
        self.assertTrue(tokens_align("чок", "чоколадо"))
        self.assertTrue(tokens_align("детер", "детергент"))
        self.assertTrue(tokens_align("лешник", "лешници"))
        # Hard negatives never align
        self.assertFalse(tokens_align("аа", "ааа"))
        self.assertFalse(tokens_align("бонбони", "бонбониера"))
        self.assertFalse(tokens_align("бело", "темно"))

    def test_merges_dropped_generic_noun_but_blocks_same_market_protein_variant(self):
        # Vero sells BOTH regular granola (45) and protein granola (66).
        # Spar sells regular granola with extra generic word "мусли" (45).
        r_vero_reg = _row(1, "vero", "ГРАНОЛА ВИТАЛИА КОКОС БАДЕМ 60Г", "бадем гранола кокос", price=45)
        r_vero_pro = _row(2, "vero", "ГРАНОЛА ВИТАЛИА ПРОТЕИН КОКОС БАДЕМ 60Г", "бадем гранола кокос протеин", price=66)
        r_spar_reg = _row(3, "spar", "МУСЛИ ВИТАЛИА 60ГР ГРАНОЛА КОКОС БАДЕМ", "бадем гранола кокос мусли", price=45)

        comps, _ = smart_merge_block([[r_vero_reg], [r_vero_pro], [r_spar_reg]], brand_idf={})
        groups_by_id = [sorted(r["id"] for r in c) for c in comps]
        self.assertIn(sorted([r_vero_reg["id"], r_spar_reg["id"]]), groups_by_id)
        self.assertIn([r_vero_pro["id"]], groups_by_id)

    def test_mnn_merges_bar_and_plochka_at_same_price(self):
        r_ram = _row(1, "ramstore", "ВИТАЛИА БАР СПОРТ АНАНАС БЕЛО ЧОКОЛАДО 60Г", "ананас бар бело спорт чоколадо", price=105)
        r_ver = _row(2, "vero", "ПЛОЧКА ВИТАЛИА СПОРТ АНАНАС БЕЛО ЧОКОЛАДО 60Г", "ананас бело плочка спорт чоколадо", price=105)
        comps, merges = smart_merge_block([[r_ram], [r_ver]], brand_idf={})
        self.assertEqual(len(comps), 1)
        self.assertEqual(len(merges), 1)

    def test_blocks_all_core_hard_negatives(self):
        pairs = [
            (_row(1, "vero", "Формула 1 400г", "млечна формула 1", price=500),
             _row(2, "zito", "Формула 2 400г", "млечна формула 2", price=500)),
            (_row(3, "vero", "Милка лешник 250г", "чоколадо лешник", price=200),
             _row(4, "zito", "Милка цел лешник 250г", "чоколадо цел лешник", price=200)),
            (_row(5, "vero", "Ариел прашок 2кг", "детергент прашок", price=400),
             _row(6, "zito", "Ариел гел 2л", "детергент гел", price=400)),
            (_row(7, "vero", "Милка бело чоколадо 100г", "бело чоколадо", price=90),
             _row(8, "zito", "Милка темно чоколадо 100г", "темно чоколадо", price=90)),
            (_row(9, "vero", "Бонбони лешник 200г", "бонбони лешник", price=180),
             _row(10, "zito", "Бонбониера лешник 200г", "бонбониера лешник", price=180)),
            (_row(11, "spar", "Пиво Горско 0.5л", "пиво", price=48,
                  main_cat="Алкохолни пијалоци", sub_cat="Пиво"),
             _row(12, "bigshop", "Пиво Горско 0.5л Light", "лигхт пиво", price=49,
                  main_cat="Алкохолни пијалоци", sub_cat="Пиво")),
            # Dairy fat % stays strict even if only one side specifies it
            (_row(13, "vero", "Јогурт Дукат 1л 2.8%", "2.8% јогурт", price=80,
                  main_cat="Млечни производи", sub_cat="Јогурт и кисело млеко"),
             _row(14, "zito", "Јогурт Дукат 1л", "јогурт", price=80,
                  main_cat="Млечни производи", sub_cat="Јогурт и кисело млеко")),
            # 0% stays strict in any category
            (_row(15, "vero", "Пиво Хајнекен 0% 0.33л", "0% пиво", price=60,
                  main_cat="Алкохолни пијалоци", sub_cat="Пиво"),
             _row(16, "zito", "Пиво Хајнекен 0.33л", "пиво", price=60,
                  main_cat="Алкохолни пијалоци", sub_cat="Пиво")),
        ]
        for a, b in pairs:
            with self.subTest(a=a["name"], b=b["name"]):
                comps, merges = smart_merge_block([[a], [b]], brand_idf={})
                self.assertEqual(len(comps), 2)
                self.assertEqual(len(merges), 0)

    def test_nutella_400g_end_to_end_merges_bare_eurocrem_pct_and_xsubcat(self):
        """Bare-brand, еурокрем, sole-block 13% лешник, and cross-subcat Nutella 400g all unify."""
        raw_rows = [
            {
                "id": "00000000-0000-0000-0000-000000000001", "market": "elida",
                "manufacturer_id": 709, "name": "Крем Нутела 400гр",
                "product_name": "крем", "product_name_key": "крем", "product_name_sorted": "крем",
                "quantity_value": 400.0, "quantity_unit": "g", "is_fluid": False,
                "variant": {}, "metadata": None, "price": 265, "singular_price": None, "in_stock": True,
                "main_category": "Сосови, намази и конзерви", "sub_category": "Слатки намази (мед, џем, нутела)",
            },
            {
                "id": "00000000-0000-0000-0000-000000000002", "market": "ramstore",
                "manufacturer_id": 709, "name": "НУТЕЛА 400 Г",
                "product_name": None, "product_name_key": "нутела 400g", "product_name_sorted": "400g нутела",
                "quantity_value": 400.0, "quantity_unit": "g", "is_fluid": False,
                "variant": {}, "metadata": None, "price": 249, "singular_price": None, "in_stock": True,
                "main_category": "Сосови, намази и конзерви", "sub_category": "Слатки намази (мед, џем, нутела)",
            },
            {
                "id": "00000000-0000-0000-0000-000000000003", "market": "reptil",
                "manufacturer_id": 709, "name": "Nutella- еурокрем 400g",
                "product_name": "еурокрем", "product_name_key": "еурокрем", "product_name_sorted": "еурокрем",
                "quantity_value": 400.0, "quantity_unit": "g", "is_fluid": False,
                "variant": {}, "metadata": None, "price": 279, "singular_price": None, "in_stock": True,
                "main_category": "Сосови, намази и конзерви", "sub_category": "Слатки намази (мед, џем, нутела)",
            },
            {
                "id": "00000000-0000-0000-0000-000000000004", "market": "kam",
                "manufacturer_id": 709, "name": "КРЕМ НУТЕЛА 400ГР - NUTELLA КРЕМ 13% ЛЕШНИК",
                "product_name": "крем 13% лешник", "product_name_key": "крем 13% лешник",
                "product_name_sorted": "13% крем лешник",
                "quantity_value": 400.0, "quantity_unit": "g", "is_fluid": False,
                "variant": {}, "metadata": None, "price": 239, "singular_price": None, "in_stock": True,
                "main_category": "Слатки и грицки", "sub_category": "Кекси, вафли и бисквити",
            },
        ]
        prepared, singletons, _ = prepare_rows_layer1(raw_rows, {}, {709: {"нутела"}})
        self.assertEqual(singletons, [])
        c1 = build_components(prepared)
        c2, _ = smart_merge_block(c1, brand_idf={})
        c3, _ = merge_bare_brand_clusters(c2)
        self.assertEqual(len(c3), 1)
        self.assertEqual(len(c3[0]), 4)
        # build_group_rows must never persist the __bare__ sentinel
        built = build_group_rows(c3, 709, mfr_display_names={709: "Нутела"})
        self.assertNotEqual(built[0][0]["product_name"], BARE_BRAND_SENTINEL)
        self.assertEqual(built[0][0]["sub_category"], "Слатки намази (мед, џем, нутела)")

    def test_bare_brand_never_merges_with_zero_or_ambiguous_flavors(self):
        bare = _row(1, "ramstore", "КОКА КОЛА 1.75Л", BARE_BRAND_SENTINEL, price=83,
                    main_cat="Безалкохолни пијалоци", sub_cat="Газирани сокови")
        bare["_bare_brand"] = True
        zero = _row(2, "vero", "КОКА КОЛА ЗЕРО 1.75Л", "зеро", price=84,
                    main_cat="Безалкохолни пијалоци", sub_cat="Газирани сокови")
        comps, merges = merge_bare_brand_clusters([[bare], [zero]])
        self.assertEqual(len(comps), 2)
        self.assertEqual(len(merges), 0)

        # Pop Kek bare-brand must NOT merge when Vero sells two flavors (какао & лимон)
        pk_bare = _row(3, "spar", "ПОП КЕК 35ГР", BARE_BRAND_SENTINEL, price=15)
        pk_bare["_bare_brand"] = True
        pk_cocoa = _row(4, "vero", "КОЛАЧИ ПОП КЕК КАКАО 35ГР", "какао колачи", price=16)
        pk_lemon = _row(5, "vero", "КОЛАЧИ ПОП КЕК ЛИМОН 35ГР", "колачи лимон", price=17)
        comps2, merges2 = merge_bare_brand_clusters([[pk_bare], [pk_cocoa], [pk_lemon]])
        self.assertEqual(len(comps2), 3)
        self.assertEqual(len(merges2), 0)

    def test_margarine_synonyms_diet_protection_and_elida_code_stripping(self):
        self.assertTrue(tokens_align("цлассиц", "класик"))
        self.assertTrue(tokens_align("зеј", "масло"))
        self.assertTrue(tokens_align("зеј", "зејтин"))

        # Elida trailing carton count code ("  12") is stripped, while real model codes stay
        self.assertNotIn(
            "code",
            clean_variant_allowlist(
                {"code": "|12"}, {}, raw_name="Маргарин Бордс еве маслиново 500гр  12", market="elida"
            ),
        )

        # Diet margarine must never merge with regular margarine
        reg = _row(1, "reptil", "Dobro Jutro – Маргарин 250g", "маргарин", price=79,
                   main_cat="Основни намирници", sub_cat="Маргарин и масти за готвење")
        diet = _row(2, "vero", "МАРГАРИН ДОБРО УТРО ДИЕТ 250Г", "диет маргарин", price=65,
                    main_cat="Основни намирници", sub_cat="Маргарин и масти за готвење")
        comps, merges = smart_merge_block([[reg], [diet]], brand_idf={})
        self.assertEqual(len(comps), 2)
        self.assertEqual(len(merges), 0)

        # Archived OOS (КРАТОК РОК) row in a Vero cluster must not disable differentiator discovery
        soft_in = _row(3, "vero", "МАРГАРИН ДОБРО УТРО СОФТ 250Г", "маргарин софт", price=75,
                       main_cat="Основни намирници", sub_cat="Маргарин и масти за готвење")
        soft_oos = _row(4, "vero", "МАРГАРИН ДОБРО УТРО СОФТ 250Г (КРАТОК РОК)", "маргарин софт",
                        price=70, in_stock=False,
                        main_cat="Основни намирници", sub_cat="Маргарин и масти за готвење")
        comps_s, merges_s = smart_merge_block([[reg], [diet], [soft_in, soft_oos]], brand_idf={})
        self.assertEqual(len(comps_s), 3)
        self.assertEqual(len(merges_s), 0)

    def test_generic_diff_mono_default_variant_and_erp_placeholder_attachment(self):
        # Generic-only diff ("универзал" vs "маргарин универзален", and ERP "производ композит млечен" vs "маргарин млечен")
        a = _row(1, "zur", "КРИСТАЛ УНИВЕРЗАЛ 250Г", "универзален", price=42,
                 main_cat="Основни намирници", sub_cat="Маргарин и масти за готвење")
        b = _row(2, "ramstore", "КРИСТАЛ УНИВЕРЗАЛЕН МАРГАРИН 250Г", "маргарин универзален", price=38,
                 main_cat="Основни намирници", sub_cat="Маргарин и масти за готвење")
        comps, merges = smart_merge_block([[a], [b]], brand_idf={})
        self.assertEqual(len(comps), 1)
        self.assertEqual(len(merges), 1)

        m1 = _row(8, "elida", "Производ композит Добро утро млечен 250г", "композит млечен производ", price=72,
                  main_cat="Основни намирници", sub_cat="Маргарин и масти за готвење")
        m2 = _row(9, "kam", "МАРГАРИН ДОБРО ЈУТРО 250 Г - DOBRO JUTRO МАРГАРИН МЛЕЧЕН", "маргарин млечен", price=62,
                  main_cat="Основни намирници", sub_cat="Маргарин и масти за готвење")
        comps_m, merges_m = smart_merge_block([[m1], [m2]], brand_idf={})
        self.assertEqual(len(comps_m), 1)
        self.assertEqual(len(merges_m), 1)

        # Mono-SKU default variant ("Classic"/"Класик") unifies with bare generic head
        d1 = _row(3, "reptil", "Dijamant – Маргарин 250g", "маргарин", price=55,
                  main_cat="Основни намирници", sub_cat="Маргарин и масти за готвење")
        d2 = _row(4, "bigshop", "Маргарин Dijamant 250гр Classic", "маргарин цлассиц", price=54,
                  main_cat="Основни намирници", sub_cat="Маргарин и масти за готвење")
        d3 = _row(5, "vero", "МАРГАРИН ДИЈАМАНТ КЛАСИК 250Г", "класик маргарин", price=54,
                  main_cat="Основни намирници", sub_cat="Маргарин и масти за готвење")
        comps_d, _ = smart_merge_block([[d1], [d2], [d3]], brand_idf={})
        self.assertEqual(len(comps_d), 1)
        self.assertEqual(len(comps_d[0]), 3)

        # Pure ERP placeholder ("производ композит") attaches to unique generic head ("маргарин")
        e1 = _row(6, "elida", "Производ композит Бордс еве 250гр  24", "композит производ", price=82,
                  main_cat="Основни намирници", sub_cat="Маргарин и масти за готвење")
        e2 = _row(7, "reptil", "Bords Eve – Маргарин 250g", "маргарин", price=67,
                  main_cat="Основни намирници", sub_cat="Маргарин и масти за готвење")
        comps_e, merges_e = merge_bare_brand_clusters([[e1], [e2]])
        self.assertEqual(len(comps_e), 1)
        self.assertEqual(len(merges_e), 1)


class Layer5EmbeddingGuardTests(unittest.TestCase):
    def _unit(self, vals: list[float]) -> np.ndarray:
        v = np.asarray(vals, dtype=np.float32)
        return v / np.linalg.norm(v)

    def test_merges_bilingual_pair_in_same_subcategory(self):
        a = _row(1, "bigshop", "Pepsi 330ml Lime", "сок лиме", price=35,
                 main_cat="Безалкохолни пијалоци", sub_cat="Газирани сокови", product_name="pepsi lime")
        b = _row(2, "vero", "Пепси Лимета 0.33л", "пијалок лимета", price=34,
                 main_cat="Безалкохолни пијалоци", sub_cat="Газирани сокови", product_name="пепси лимета")
        vecs = {
            "pepsi lime": self._unit([1.0, 0.0, 0.0]),
            "пепси лимета": self._unit([0.96, 0.28, 0.0]),  # cos = 0.96
        }
        comps, merges = layer5_merge_block([[a], [b]], vecs, cos_thresh=0.72, max_price_ratio=1.80)
        self.assertEqual(len(comps), 1)
        self.assertEqual(len(merges), 1)

    def test_blocks_different_subcategory_without_token_overlap_and_merges_with_shared_head(self):
        # Different sub_category with ZERO token overlap (Кафе vs Какао) stays blocked
        a = _row(1, "vero", "Кафе Агроплод 100г", "кафе", price=115,
                 main_cat="Топли пијалоци", sub_cat="Кафе", product_name="кафе")
        b = _row(2, "zur", "Какао Агроплод 100г", "какао", price=89,
                 main_cat="Топли пијалоци", sub_cat="Какао", product_name="какао")
        vecs = {"кафе": self._unit([1.0, 0.0]), "какао": self._unit([0.99, 0.14])}
        comps, merges = layer5_merge_block([[a], [b]], vecs, cos_thresh=0.72, max_price_ratio=1.80)
        self.assertEqual(len(comps), 2)
        self.assertEqual(len(merges), 0)

        # Different sub_category WITH shared aligned token ("крем") + high cosine + tight price merges
        c = _row(3, "vero", "КАКАО КРЕМ НУТЕЛА 400Г", "какао крем", price=265,
                 main_cat="Сосови, намази и конзерви", sub_cat="Слатки намази (мед, џем, нутела)",
                 product_name="какао крем")
        d = _row(4, "bigshop", "Чоколаден крем Nutella 400гр", "крем чоколаден", price=246,
                 main_cat="Слатки и грицки", sub_cat="Чоколади и чоколадни барови",
                 product_name="чоколаден крем")
        vecs2 = {
            "какао крем": self._unit([1.0, 0.0]),
            "чоколаден крем": self._unit([0.80, 0.60]),  # cos = 0.80 >= 0.75
        }
        comps2, merges2 = layer5_merge_block([[c], [d]], vecs2, cos_thresh=0.72, max_price_ratio=1.80)
        self.assertEqual(len(comps2), 1)
        self.assertEqual(len(merges2), 1)

    def test_skips_non_food_categories(self):
        a = _row(1, "ramstore", "Нурди женски хеланки", "женски хеланки", price=269,
                 main_cat="Облека", sub_cat="Чорапи и долна облека", product_name="женски хеланки")
        b = _row(2, "stokomak", "Женски чорапи Нурди", "женски чорапи", price=269,
                 main_cat="Облека", sub_cat="Чорапи и долна облека", product_name="женски чорапи")
        vecs = {"женски хеланки": self._unit([1.0, 0.0]), "женски чорапи": self._unit([0.99, 0.14])}
        comps, merges = layer5_merge_block([[a], [b]], vecs, cos_thresh=0.72, max_price_ratio=1.80)
        self.assertEqual(len(comps), 2)
        self.assertEqual(len(merges), 0)

    def test_respects_hard_vetoes_and_price_ratio(self):
        a = _row(1, "vero", "Милка лешник 250г", "лешник", price=200, product_name="лешник")
        b = _row(2, "zito", "Милка цел лешник 250г", "цел лешник", price=200, product_name="цел лешник")
        vecs = {"лешник": self._unit([1.0, 0.0]), "цел лешник": self._unit([0.99, 0.14])}
        comps, merges = layer5_merge_block([[a], [b]], vecs, cos_thresh=0.72, max_price_ratio=1.80)
        self.assertEqual(len(comps), 2)
        self.assertEqual(len(merges), 0)

        # Price ratio > 1.80 blocked
        c = _row(3, "vero", "Сок портокал 1л", "портокал", price=60,
                 main_cat="Безалкохолни пијалоци", sub_cat="Негазирани сокови", product_name="портокал")
        d = _row(4, "zito", "Сок orange 1л", "оранж", price=130,
                 main_cat="Безалкохолни пијалоци", sub_cat="Негазирани сокови", product_name="оранж")
        vecs2 = {"портокал": self._unit([1.0, 0.0]), "оранж": self._unit([0.99, 0.14])}
        comps2, merges2 = layer5_merge_block([[c], [d]], vecs2, cos_thresh=0.72, max_price_ratio=1.80)
        self.assertEqual(len(comps2), 2)
        self.assertEqual(len(merges2), 0)


class DisplayTitleTests(unittest.TestCase):
    def test_prefers_reptil_then_bigshop(self):
        rows = [
            _row(1, "zur", "ИНТЕСА?!!!ЛАК ЗА КОСА 300МЛ", "лак за коса", product_name="лак за коса"),
            _row(2, "bigshop", "Лак за коса Intesa 300мл", "лак за коса", product_name="лак за коса"),
            _row(3, "reptil", "Intesa Styling – Лак за коса 300ml", "лак за коса", product_name="лак за коса"),
        ]
        self.assertEqual(
            choose_display_name(rows, manufacturer_id=1, mfr_display_names={1: "Intesa"}),
            "Intesa Styling – Лак за коса 300ml",
        )
        # Without reptil -> picks bigshop
        self.assertEqual(
            choose_display_name(rows[:2], manufacturer_id=1, mfr_display_names={1: "Intesa"}),
            "Лак за коса Intesa 300мл",
        )

    def test_synthesizes_latin_unit_title_when_no_reptil_or_bigshop(self):
        r1 = _row(1, "zur", "ПОДРАВКА? СУПА ГОВЕДСКА 65Г", "супа говедска", product_name="супа говедска со тестенини")
        r1["quantity_value"], r1["quantity_unit"] = 65.000, "g"
        r2 = _row(2, "vero", "СУПА ПОДРАВКА ГОВЕДСКА 65Г", "супа говедска", product_name="супа говедска со тестенини")
        r2["quantity_value"], r2["quantity_unit"] = 65.000, "g"
        self.assertEqual(
            choose_display_name([r1, r2], manufacturer_id=5, mfr_display_names={5: "Подравка"}),
            "Подравка – Супа говедска со тестенини 65g",
        )

    def test_fallback_prefers_clean_raw_name_and_strips_elida_code(self):
        r1 = _row(1, "zur", "ЦИФ?! ЛИМОН 500МЛ", "лимон", product_name="")
        r2 = _row(2, "elida", "Циф лимон 500мл   12#", "лимон", product_name="")
        self.assertEqual(choose_display_name([r1, r2]), "Циф лимон 500мл")


if __name__ == "__main__":
    unittest.main()
