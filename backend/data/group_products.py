"""Non-LLM cross-market product grouping (Layers 1-5).

Algorithm:
  Layer 1 (Blocking & Safety):
    - Repair Zur backtick-for-ж leaks, recover words glued to ERP codes, apply
      reviewed `product_name_token_aliases`, strip leaked own-brand tokens.
    - Filter `variant` to physical keys + short/alphanumeric model codes + raw
      safety specs (battery AA/AAA, SPF, fat %, age 45+/65+).
    - Recover missing quantities from `price / singular_price` (+/-4% snap).
    - Block by `(manufacturer_id, qty_kind, base_qty)` folding g=ml and dropping
      `is_fluid` from the block key; run `build_components()` inside each block.
  Layers 2-4 (Pure-IR Matcher inside each `(manufacturer_id, base_qty)` block):
    - Self-supervised same-market differentiator discovery.
    - Block/brand IDF-weighted matching with Cyrillic consonant-skeleton, stem,
      and prefix-abbreviation alignment.
    - Hard vetoes (numeric, form words, protected modifiers, raw safety, price
      ratio) + Mutual-Nearest-Neighbor margin with non-transitive clustering.
  Layer 5 (Optional Local Embeddings via Ollama `bge-m3` cache):
    - Strictly inside multi-market Core Grocery `(manufacturer_id, base_qty)`
      blocks, requiring same `sub_category`, all Layer 1-4 hard vetoes, MNN
      margin, and `cos >= --bge-threshold` (default 0.72, `price_ratio <= 1.8`).
    - Skips gracefully when Ollama is unavailable or `--no-embeddings` is set.

Usage:
    python -m backend.data.group_products --dry-run                      # preview incremental grouping
    python -m backend.data.group_products --apply                        # incremental: only dirty blocks
    python -m backend.data.group_products --dry-run --full-rebuild       # preview full rebuild
    python -m backend.data.group_products --apply --full-rebuild         # full rebuild + re-attach images
"""

from __future__ import annotations

import argparse
import difflib
import itertools
import math
import random
import re
import sys
import time
import uuid
from collections import Counter, defaultdict

from dotenv import find_dotenv, load_dotenv
from psycopg2.extras import RealDictCursor, execute_values

from backend.data.db_utils import connect_to_db, refresh_read_views
from backend.data.grouping_display import build_group_rows, pick_stable_group_id, representative
from backend.data.grouping_matcher import merge_bare_brand_clusters, smart_merge_block
from backend.data.grouping_rules import (
    BARE_BRAND_SENTINEL,
    CORE_GROCERY_CATEGORIES,
    NON_FOOD_CATEGORIES,
    STRICT_RAW_VARIANT_KEYS,
    SYNONYM_INDEX_CANON,
    clean_name_tokens,
    clean_variant_allowlist,
    compute_keys,
    extract_raw_safety_sig,
    guarded_fuzzy_merge,
    recover_qty_from_singular_price,
    unified_base_qty,
    variant_dict,
)
from backend.data.local_embeddings import (
    DEFAULT_BGE_MARGIN,
    DEFAULT_BGE_MAX_PRICE_RATIO,
    DEFAULT_BGE_THRESHOLD,
    fetch_or_compute_embeddings,
    layer5_merge_block,
)

FEATURE_ROWS_SQL = """
    SELECT id, group_id, market, manufacturer_id, product_name, product_name_key, product_name_sorted,
           quantity_value, quantity_unit, is_fluid, variant, metadata, price, singular_price, in_stock,
           main_category, sub_category, name
    FROM products
    WHERE features_extracted_at IS NOT NULL
"""

UNEXTRACTED_SQL = """
    SELECT id, group_id, market, name, main_category, sub_category
    FROM products
    WHERE features_extracted_at IS NULL
"""

PENDING_PRODUCTS_SQL = """
    SELECT p.id, p.group_id, p.market, p.manufacturer_id, p.product_name, p.product_name_key,
           p.product_name_sorted, p.quantity_value, p.quantity_unit, p.is_fluid, p.variant,
           p.metadata, p.price, p.singular_price, p.in_stock, p.main_category, p.sub_category,
           p.name, p.features_extracted_at
    FROM products p
    WHERE p.group_id IS NULL
       OR NOT EXISTS (SELECT 1 FROM groups g WHERE g.id = p.group_id)
"""

INSERT_GROUPS_SQL = """
    INSERT INTO groups (id, name, main_category, sub_category, manufacturer_id,
                        product_name, product_name_sorted, quantity_value, quantity_unit,
                        is_fluid, variant_key, clean_name)
    VALUES %s
"""

UPSERT_GROUPS_SQL = """
    INSERT INTO groups (id, name, main_category, sub_category, manufacturer_id,
                        product_name, product_name_sorted, quantity_value, quantity_unit,
                        is_fluid, variant_key, clean_name)
    VALUES %s
    ON CONFLICT (id) DO UPDATE SET
        name                = EXCLUDED.name,
        main_category       = EXCLUDED.main_category,
        sub_category        = EXCLUDED.sub_category,
        manufacturer_id     = EXCLUDED.manufacturer_id,
        product_name        = EXCLUDED.product_name,
        product_name_sorted = EXCLUDED.product_name_sorted,
        quantity_value      = EXCLUDED.quantity_value,
        quantity_unit       = EXCLUDED.quantity_unit,
        is_fluid            = EXCLUDED.is_fluid,
        variant_key         = EXCLUDED.variant_key,
        clean_name          = EXCLUDED.clean_name
"""

GROUP_COLUMNS = (
    "id", "name", "main_category", "sub_category", "manufacturer_id",
    "product_name", "product_name_sorted", "quantity_value", "quantity_unit",
    "is_fluid", "variant_key", "clean_name",
)

UPDATE_PRODUCTS_SQL = """
    UPDATE products AS p
    SET group_id = v.group_id::uuid,
        main_category = v.main_category,
        sub_category = v.sub_category
    FROM (VALUES %s) AS v(id, group_id, main_category, sub_category)
    WHERE p.id = v.id::uuid
"""


def load_name_aliases(conn) -> dict[int, dict[str, str]]:
    """Token alias map from `product_name_token_aliases`, or {} when absent."""
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass('public.product_name_token_aliases')")
        if cur.fetchone()[0] is None:
            return {}
        cur.execute("""
            SELECT manufacturer_id, alias_token, canonical_token
            FROM product_name_token_aliases
        """)
        aliases: dict[int, dict[str, str]] = defaultdict(dict)
        for manufacturer_id, alias_token, canonical_token in cur.fetchall():
            aliases[manufacturer_id][alias_token] = canonical_token
        return dict(aliases)


def load_manufacturer_info(conn) -> tuple[dict[int, set[str]], dict[int, str]]:
    """Return (own_tokens_map, display_name_map) from manufacturers + manufacturer_aliases.

    Only canonical brand tokens and spelling-variant alias tokens are added to
    `own_tokens_map` so distinct sub-brand tokens merged under a parent brand
    (e.g. 'рафаело', 'рошер', 'лада', 'мен') are never stripped from product names.
    """
    own: dict[int, set[str]] = defaultdict(set)
    canon_by_id: dict[int, str] = {}
    display_names: dict[int, str] = {}
    with conn.cursor() as cur:
        cur.execute("SELECT id, canonical_name, display_name FROM manufacturers")
        for mfr_id, cname, dname in cur.fetchall():
            canon_by_id[mfr_id] = cname or ""
            for tok in (cname or "").split():
                if len(tok) >= 4:
                    own[mfr_id].add(tok)
            label = (dname or cname or "").strip()
            if label:
                # Preserve existing mixed casing (e.g. "Bimilk", "Nivea"); title-case if all-lower or all-upper
                if label.islower() or label.isupper():
                    label = label.title()
                display_names[mfr_id] = label
        cur.execute("SELECT manufacturer_id, alias FROM manufacturer_aliases")
        for mfr_id, alias in cur.fetchall():
            cname = canon_by_id.get(mfr_id, "")
            if not alias or not cname:
                continue
            cname_toks = [t for t in cname.split() if len(t) >= 4]
            if not cname_toks:
                continue
            # Only add an alias token when that token itself is a close spelling
            # variant of a token in canonical_name (never strip sub-brand tokens
            # like 'веритас', 'рафаело', 'рошер', 'лада', 'мен').
            for tok in alias.split():
                if len(tok) < 4:
                    continue
                if any(difflib.SequenceMatcher(None, tok, ctok).ratio() >= 0.80 for ctok in cname_toks):
                    own[mfr_id].add(tok)
    return dict(own), display_names


def build_components(rows: list[dict]) -> list[list[dict]]:
    """Cluster one block into groups (Layer 1 deterministic + guarded fuzzy)."""
    generic_block = rows[0]["manufacturer_id"] is None and rows[0].get("_base_qty", rows[0].get("quantity_value")) is None

    by_name: dict[str, list[dict]] = defaultdict(list)
    for row in rows:
        by_name[row["product_name_sorted"]].append(row)

    # --- fuzzy merge of names ------------------------------------------------
    name_parent = {name: name for name in by_name}

    def find_name(name: str) -> str:
        while name_parent[name] != name:
            name_parent[name] = name_parent[name_parent[name]]
            name = name_parent[name]
        return name

    def union_name(a: str, b: str) -> None:
        ra, rb = find_name(a), find_name(b)
        if ra != rb:
            name_parent[rb] = ra

    summaries: dict[str, dict[str, set]] = {}
    for name, name_rows in by_name.items():
        summary: dict[str, set] = {}
        for row in name_rows:
            for key, value in (row["variant"] or {}).items():
                summary.setdefault(key, set()).add(value)
        summaries[name] = summary

    def summaries_compatible(a: dict, b: dict) -> bool:
        for key in STRICT_RAW_VARIANT_KEYS:
            if (key in a or key in b) and a.get(key) != b.get(key):
                return False
        return all(a[key] == b[key] for key in a.keys() & b.keys())

    if len(by_name) > 1:
        token_index: dict[str, list[str]] = defaultdict(list)
        for name in by_name:
            for token in set(name.split()):
                if len(token) >= 3:
                    token_index[SYNONYM_INDEX_CANON.get(token, token)].append(name)

        seen = set()
        for owners in token_index.values():
            if not 2 <= len(owners) <= 200:
                continue
            for name_a, name_b in itertools.combinations(sorted(owners), 2):
                if (name_a, name_b) in seen:
                    continue
                seen.add((name_a, name_b))
                if generic_block and not (summaries[name_a] and summaries[name_b]):
                    continue
                if not summaries_compatible(summaries[name_a], summaries[name_b]):
                    continue
                if guarded_fuzzy_merge(name_a, name_b):
                    union_name(name_a, name_b)

    merged: dict[str, list[dict]] = defaultdict(list)
    for name, name_rows in by_name.items():
        merged[find_name(name)].extend(name_rows)

    # --- greedy variant clustering inside each name component ---------------
    groups: list[list[dict]] = []
    for name_rows in merged.values():
        clusters: list[tuple[dict, list[dict]]] = []
        for row in sorted(name_rows, key=lambda item: str(item["id"])):
            variant = row["variant"] or {}
            if generic_block and not variant:
                clusters.append(({}, [row]))  # unbranded + unsized: stays alone
                continue
            placed = False
            for summary, members in clusters:
                strict_ok = all(
                    summary.get(key) == variant.get(key)
                    for key in STRICT_RAW_VARIANT_KEYS
                    if key in summary or key in variant
                )
                shared_ok = all(summary[key] == variant[key] for key in summary.keys() & variant.keys())
                if strict_ok and shared_ok:
                    for key, value in variant.items():
                        summary.setdefault(key, value)
                    members.append(row)
                    placed = True
                    break
            if not placed:
                clusters.append((dict(variant), [row]))
        groups.extend(members for _, members in clusters)
    return groups


def prepare_rows_layer1(
    featured: list[dict],
    alias_map: dict[int, dict[str, str]],
    mfr_own_tokens: dict[int, set[str]],
) -> tuple[list[dict], list[dict], int]:
    """Apply Layer 1 cleaning, safety variant allowlist, and singular_price qty recovery."""
    rows: list[dict] = []
    singletons: list[dict] = []
    recovered_sp = 0

    for row in featured:
        d = dict(row)
        if not d.get("product_name_sorted") or not d.get("product_name_key"):
            name_key, name_sorted, _ = compute_keys(
                d.get("product_name"), d.get("name"), d.get("metadata")
            )
            if not name_sorted:
                singletons.append(row)
                continue
            d["product_name_key"] = name_key
            d["product_name_sorted"] = name_sorted
            if d.get("variant") is None:
                d["variant"] = variant_dict(d.get("metadata"))
        raw_sig = extract_raw_safety_sig(d["name"])
        d["_raw_sig"] = raw_sig
        d["variant"] = clean_variant_allowlist(
            d["variant"], raw_sig, raw_name=d["name"], market=d.get("market")
        )

        kind, base_q = unified_base_qty(d["quantity_value"], d["quantity_unit"])
        if base_q is None:
            sp_q, sp_kind = recover_qty_from_singular_price(d["price"], d["singular_price"])
            if sp_q is not None:
                kind, base_q = sp_kind, sp_q
                recovered_sp += 1
        # Recover N/1 egg/pack count (e.g. "Јајца Голден Ег М 10/1") when quantity is NULL
        # and raw name has a single explicit N/1 count (not a multi-pack like "72/1 1/2").
        if base_q is None:
            raw_name_s = d.get("name") or ""
            pk_val = (d["variant"] or {}).get("pack_count", "").lstrip("|")
            if pk_val.isdigit():
                pk_int = int(pk_val)
                if 2 <= pk_int <= 100 and re.search(rf"(?<!\d){pk_int}\s*/\s*1(?![\d/])", raw_name_s):
                    if not re.search(r"\b1\s*/\s*[2-9]\b", raw_name_s):
                        kind, base_q = "pcs", float(pk_int)
        d["_qty_kind"] = kind
        d["_base_qty"] = base_q
        d["_has_qty"] = base_q is not None

        toks = clean_name_tokens(
            d["product_name_key"],
            d["name"],
            d["manufacturer_id"],
            alias_map,
            mfr_own_tokens,
            is_null_product_name=d.get("product_name") is None,
            has_qty=base_q is not None,
            variant=d["variant"],
            market=d.get("market"),
        )
        if not toks:
            singletons.append(row)
            continue
        d["_bare_brand"] = toks == [BARE_BRAND_SENTINEL]
        d["product_name_key"] = " ".join(toks)
        d["product_name_sorted"] = " ".join(sorted(toks))
        rows.append(d)

    return rows, singletons, recovered_sp


def compute_brand_idf(block_comps: dict[tuple, list[list[dict]]]) -> dict[int, dict[str, float]]:
    brand_df: dict[int, Counter[str]] = defaultdict(Counter)
    brand_n: Counter[int] = Counter()
    for (mfr_id, _, _), clist in block_comps.items():
        if mfr_id is None:
            continue
        for comp in clist:
            brand_n[mfr_id] += 1
            for tok in set(comp[0]["product_name_sorted"].split()):
                brand_df[mfr_id][tok] += 1
    return {
        mfr_id: {tok: math.log((n_c + 1.0) / (cnt + 1.0)) + 1.0 for tok, cnt in brand_df[mfr_id].items()}
        for mfr_id, n_c in brand_n.items()
    }


def _collect_layer5_texts(block_comps: dict[tuple, list[list[dict]]]) -> list[str]:
    """Collect unique original-script embed texts ONLY for multi-market Core Grocery blocks."""
    texts: set[str] = set()
    for (mfr_id, _, base_q), clist in block_comps.items():
        if mfr_id is None or base_q is None or len(clist) < 2 or len(clist) > 250:
            continue
        all_rows = [r for comp in clist for r in comp]
        top_cat = Counter(r.get("main_category") for r in all_rows).most_common(1)[0][0]
        if top_cat not in CORE_GROCERY_CATEGORIES:
            continue
        mkts = {r["market"] for r in all_rows}
        if len(mkts) < 2:
            continue
        for comp in clist:
            txt = (comp[0].get("product_name") or comp[0].get("product_name_key") or comp[0].get("name") or "").strip()
            if txt:
                texts.add(txt)
    return sorted(texts)


def print_coverage_summary(all_components: list[list[dict]], label: str) -> None:
    in_stock_total = in_stock_multi = multi_mkt_groups = 0
    core_total = core_multi = core_bq_total = core_bq_multi = 0
    nonfood_total = nonfood_multi = 0
    max_group_size = max_group_mkts = mkts_sum = 0

    for comp in all_components:
        if len(comp) > max_group_size:
            max_group_size = len(comp)
        mkts = {r["market"] for r in comp if r["in_stock"]}
        n_mkts = len(mkts)
        if n_mkts > max_group_mkts:
            max_group_mkts = n_mkts
        is_multi = n_mkts >= 2
        if is_multi:
            multi_mkt_groups += 1
            mkts_sum += n_mkts

        for r in comp:
            if not r["in_stock"]:
                continue
            in_stock_total += 1
            if is_multi:
                in_stock_multi += 1
            cat = r["main_category"]
            if cat in CORE_GROCERY_CATEGORIES:
                core_total += 1
                if is_multi:
                    core_multi += 1
                if r["manufacturer_id"] is not None and r.get("_has_qty"):
                    core_bq_total += 1
                    if is_multi:
                        core_bq_multi += 1
            elif cat in NON_FOOD_CATEGORIES:
                nonfood_total += 1
                if is_multi:
                    nonfood_multi += 1

    avg_m = mkts_sum / multi_mkt_groups if multi_mkt_groups else 0.0
    print(f"\n[{label}]")
    print(f"  featured groups       : {len(all_components):,} | multi-market (in-stock >=2 mkts): {multi_mkt_groups:,} (avg {avg_m:.2f} mkts)")
    print(f"  all in-stock featured : {in_stock_multi:,} / {in_stock_total:,} ({100*in_stock_multi/max(1,in_stock_total):.1f}%)")
    print(f"  core groceries (all)  : {core_multi:,} / {core_total:,} ({100*core_multi/max(1,core_total):.1f}%)")
    print(f"  core groceries (b+qty): {core_bq_multi:,} / {core_bq_total:,} ({100*core_bq_multi/max(1,core_bq_total):.1f}%)")
    print(f"  non-food hypermarket  : {nonfood_multi:,} / {nonfood_total:,} ({100*nonfood_multi/max(1,nonfood_total):.1f}%)")
    print(f"  max group size        : {max_group_size} rows | max markets in one group: {max_group_mkts}")


def _has_product_images_table(conn) -> bool:
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass('public.product_images')")
        return cur.fetchone()[0] is not None


def _attach_product_images(conn, group_ids: list[str] | None = None) -> None:
    """Attach `product_images` blobs to groups (Priority 1: Reptil; fallback: Hillcrest/OFF)."""
    if not _has_product_images_table(conn):
        return
    scope_clause = "WHERE p.group_id = ANY(%s::uuid[])" if group_ids is not None else "WHERE p.group_id IS NOT NULL"
    params = (group_ids,) if group_ids is not None else ()
    with conn.cursor() as cur:
        # Priority 1: Reptil product images always win
        cur.execute(
            f"""
            UPDATE groups AS g
            SET image_sha256 = r.blob_sha256,
                image_source = 'reptil'
            FROM (
                SELECT DISTINCT ON (p.group_id)
                       p.group_id,
                       pi.blob_sha256
                FROM products p
                JOIN product_images pi ON pi.product_id = p.id AND pi.source = 'reptil'
                {scope_clause}
                ORDER BY p.group_id, (NOT COALESCE(p.in_stock, false)), p.id
            ) AS r
            WHERE g.id = r.group_id
              AND g.image_source IS DISTINCT FROM 'reptil'
            """,
            params,
        )
        # Fallback for unimaged groups: SPAR catalog images (Hillcrest Kwikspar before OpenFoodFacts)
        cur.execute(
            f"""
            UPDATE groups AS g
            SET image_sha256 = s.blob_sha256,
                image_source = s.source
            FROM (
                SELECT DISTINCT ON (p.group_id)
                       p.group_id,
                       pi.blob_sha256,
                       pi.source
                FROM products p
                JOIN product_images pi
                  ON pi.product_id = p.id
                 AND pi.source IN ('hillcrest_spar', 'openfoodfacts')
                {scope_clause}
                ORDER BY p.group_id,
                         CASE pi.source WHEN 'hillcrest_spar' THEN 0 ELSE 1 END,
                         (NOT COALESCE(p.in_stock, false)),
                         p.id
            ) AS s
            WHERE g.id = s.group_id
              AND g.image_sha256 IS NULL
            """,
            params,
        )
    conn.commit()


def _run_layers_2_to_5(
    conn,
    block_comps1: dict[tuple, list[list[dict]]],
    brand_idf: dict[int, dict[str, float]],
    args,
) -> tuple[dict[tuple, list[list[dict]]], list[dict], list[dict], list[dict]]:
    """Run Layers 2-4 IR matching, optional Layer 5 bge-m3 merge, and bare-brand attachment."""
    block_comps2: dict[tuple, list[list[dict]]] = {}
    l24_merges: list[dict] = []

    for bk, clist in block_comps1.items():
        mfr_id, _, base_q = bk
        if mfr_id is None or base_q is None:
            block_comps2[bk] = clist
            continue
        merged_c, acc = smart_merge_block(
            clist,
            brand_idf.get(mfr_id, {}),
            max_price_ratio=args.bge_max_price_ratio,
            mnn_max_price_ratio=min(1.40, args.bge_max_price_ratio),
        )
        block_comps2[bk] = merged_c
        l24_merges.extend(acc)

    l24_by_rule = dict(Counter(m["rule"] for m in l24_merges))
    print(f"Layers 2-4 merges: {len(l24_merges):,} {l24_by_rule}")

    block_comps_final: dict[tuple, list[list[dict]]] = {}
    l5_merges: list[dict] = []

    if args.no_embeddings:
        block_comps_final = block_comps2
        print("Layer 5 skipped (--no-embeddings)")
    else:
        needed_texts = _collect_layer5_texts(block_comps2)
        write_cache = args.apply or args.warm_cache
        vec_lookup = fetch_or_compute_embeddings(conn, needed_texts, write_cache=write_cache)
        if not vec_lookup:
            block_comps_final = block_comps2
            print("Layer 5 skipped (no bge-m3 vectors available)")
        else:
            for bk, clist in block_comps2.items():
                mfr_id, _, base_q = bk
                if mfr_id is None or base_q is None:
                    block_comps_final[bk] = clist
                    continue
                merged_c, acc = layer5_merge_block(
                    clist,
                    vec_lookup,
                    cos_thresh=args.bge_threshold,
                    margin_min=args.bge_margin,
                    max_price_ratio=args.bge_max_price_ratio,
                )
                block_comps_final[bk] = merged_c
                l5_merges.extend(acc)
            print(
                f"Layer 5 merges (bge-m3 cos>={args.bge_threshold:.2f}, pr<={args.bge_max_price_ratio:.2f}): "
                f"{len(l5_merges):,}"
            )

    bare_merges: list[dict] = []
    for bk, clist in list(block_comps_final.items()):
        mfr_id, _, base_q = bk
        if mfr_id is None or base_q is None:
            continue
        merged_c, acc = merge_bare_brand_clusters(
            clist,
            max_price_ratio=min(1.40, args.bge_max_price_ratio),
            mono_max_price_ratio=min(1.35, args.bge_max_price_ratio),
        )
        block_comps_final[bk] = merged_c
        bare_merges.extend(acc)
    if bare_merges:
        print(f"Bare-brand merges: {len(bare_merges):,} {dict(Counter(m['rule'] for m in bare_merges))}")

    return block_comps_final, l24_merges, l5_merges, bare_merges


def _make_singleton_rows(
    unextracted: list[dict],
    claimed_ids: set[str],
    existing_by_mkt_name: dict[tuple[str | None, str | None], str] | None = None,
) -> tuple[list[dict], list[tuple]]:
    group_rows: list[dict] = []
    member_updates: list[tuple] = []
    singleton_buckets: dict[tuple, list[dict]] = defaultdict(list)
    for row in unextracted:
        singleton_buckets[(row["market"], row["name"])].append(row)

    for (market, name), bucket in singleton_buckets.items():
        info = representative(bucket)
        reused = (existing_by_mkt_name or {}).get((market, name))
        if reused and reused not in claimed_ids:
            group_id = reused
            claimed_ids.add(group_id)
        else:
            group_id = pick_stable_group_id(bucket, claimed_ids)
        group_rows.append({
            "id": group_id,
            "name": (name or "")[:200],
            "main_category": info["category"][0],
            "sub_category": info["category"][1],
            "manufacturer_id": None,
            "product_name": None,
            "product_name_sorted": None,
            "quantity_value": None,
            "quantity_unit": None,
            "is_fluid": None,
            "variant_key": None,
            "clean_name": (name or "")[:200],
        })
        member_updates.extend(
            (str(r["id"]), group_id, info["category"][0], info["category"][1])
            for r in bucket
        )
    return group_rows, member_updates


def _run_incremental(
    conn,
    args,
    aliases: dict[int, dict[str, str]],
    mfr_own_tokens: dict[int, set[str]],
    mfr_display_names: dict[int, str],
) -> int:
    """True incremental grouping: only re-cluster blocks containing ungrouped products."""
    started = time.perf_counter()
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(PENDING_PRODUCTS_SQL)
        pending = [dict(r) for r in cur.fetchall()]

    if not pending:
        print("Incremental grouping: 0 ungrouped products — nothing to regroup.")
        if args.apply:
            refresh_read_views(conn)
        return 0

    pending_featured = [r for r in pending if r["features_extracted_at"] is not None]
    pending_unextracted = [r for r in pending if r["features_extracted_at"] is None]

    # Discover exact dirty (manufacturer_id, qty_kind, base_qty) blocks
    prep_pending, extra_singletons, _ = prepare_rows_layer1(pending_featured, aliases, mfr_own_tokens)
    pending_unextracted.extend(extra_singletons)

    dirty_blocks: set[tuple] = {
        (r["manufacturer_id"], r["_qty_kind"], r["_base_qty"]) for r in prep_pending
    }
    dirty_mfrs = sorted({bk[0] for bk in dirty_blocks if bk[0] is not None})
    has_null_mfr_dirty = any(bk[0] is None for bk in dirty_blocks)

    print(
        f"[INCREMENTAL] pending: {len(pending):,} "
        f"(featured: {len(prep_pending):,}, unextracted: {len(pending_unextracted):,}) | "
        f"dirty blocks: {len(dirty_blocks):,} across {len(dirty_mfrs):,} manufacturers"
    )

    block_comps_final: dict[tuple, list[list[dict]]] = {}
    old_gids_touched: set[str] = set()
    l5_merges: list[dict] = []

    if dirty_blocks:
        # Fetch all featured rows for affected manufacturers so brand_idf & block clustering
        # match a full rebuild identically, without touching unrelated manufacturers.
        scope_featured: list[dict] = []
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            if dirty_mfrs:
                cur.execute(
                    FEATURE_ROWS_SQL + " AND manufacturer_id = ANY(%s)",
                    (dirty_mfrs,),
                )
                scope_featured.extend(dict(r) for r in cur.fetchall())
            if has_null_mfr_dirty:
                cur.execute(FEATURE_ROWS_SQL + " AND manufacturer_id IS NULL")
                scope_featured.extend(dict(r) for r in cur.fetchall())

        scope_rows, _, recovered_sp = prepare_rows_layer1(scope_featured, aliases, mfr_own_tokens)
        all_mfr_blocks: dict[tuple, list[dict]] = defaultdict(list)
        for row in scope_rows:
            all_mfr_blocks[(row["manufacturer_id"], row["_qty_kind"], row["_base_qty"])].append(row)

        all_mfr_comps1 = {bk: build_components(b_rows) for bk, b_rows in all_mfr_blocks.items()}
        brand_idf = compute_brand_idf(all_mfr_comps1)

        dirty_comps1 = {bk: all_mfr_comps1[bk] for bk in dirty_blocks if bk in all_mfr_comps1}
        for bk in dirty_comps1:
            for r in all_mfr_blocks[bk]:
                if r.get("group_id"):
                    old_gids_touched.add(str(r["group_id"]))

        print(
            f"  scoped rows in dirty blocks: {sum(len(all_mfr_blocks[bk]) for bk in dirty_comps1):,} "
            f"| singular_price recovered: {recovered_sp:,}"
        )
        block_comps_final, _, l5_merges, _ = _run_layers_2_to_5(conn, dirty_comps1, brand_idf, args)

    claimed_ids: set[str] = set()
    group_rows: list[dict] = []
    member_updates: list[tuple] = []

    for (mfr_id, _, _), components in block_comps_final.items():
        for group_row, members in build_group_rows(
            components, mfr_id, mfr_display_names=mfr_display_names, claimed_ids=claimed_ids
        ):
            group_rows.append(group_row)
            member_updates.extend(members)

    # Reuse existing singleton group_id if another already-grouped unextracted row shares (market, name)
    existing_singletons: dict[tuple[str | None, str | None], str] = {}
    if pending_unextracted:
        pair_markets = list({r["market"] for r in pending_unextracted if r.get("market")})
        pair_names = list({r["name"] for r in pending_unextracted if r.get("name")})
        if pair_markets and pair_names:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT p.market, p.name, p.group_id::text
                    FROM products p
                    JOIN groups g ON g.id = p.group_id
                    WHERE p.features_extracted_at IS NULL
                      AND p.market = ANY(%s)
                      AND p.name = ANY(%s)
                """, (pair_markets, pair_names))
                for mkt, nm, gid in cur.fetchall():
                    existing_singletons.setdefault((mkt, nm), gid)

    sing_groups, sing_members = _make_singleton_rows(pending_unextracted, claimed_ids, existing_singletons)
    group_rows.extend(sing_groups)
    member_updates.extend(sing_members)

    kept_gids = {row["id"] for row in group_rows}
    reused_gids = kept_gids & old_gids_touched
    new_gids = kept_gids - old_gids_touched
    orphan_candidates = sorted(old_gids_touched - kept_gids)

    elapsed = time.perf_counter() - started
    print(
        f"computed in {elapsed:.1f}s | upserting groups: {len(group_rows):,} "
        f"(reused={len(reused_gids):,}, new={len(new_gids):,}, orphan_check={len(orphan_candidates):,}) "
        f"| products updated: {len(member_updates):,}"
    )

    if args.dry_run:
        print("\nDRY RUN (incremental) - groups/products untouched.")
        return 0

    with conn.cursor() as write_cur:
        if group_rows:
            payload = [tuple(row[col] for col in GROUP_COLUMNS) for row in group_rows]
            execute_values(write_cur, UPSERT_GROUPS_SQL, payload, page_size=1000)
        if member_updates:
            execute_values(write_cur, UPDATE_PRODUCTS_SQL, member_updates, page_size=1000)
        deleted_orphans = 0
        if orphan_candidates:
            write_cur.execute("""
                DELETE FROM groups g
                WHERE g.id = ANY(%s::uuid[])
                  AND NOT EXISTS (SELECT 1 FROM products p WHERE p.group_id = g.id)
            """, (orphan_candidates,))
            deleted_orphans = write_cur.rowcount
    conn.commit()
    print(f"[incremental saved] upserted={len(group_rows):,}, deleted_orphans={deleted_orphans:,}")

    # Attach Priority-1 Reptil images + fallback SPAR catalog images for kept groups
    if kept_gids:
        _attach_product_images(conn, sorted(kept_gids))

    refresh_read_views(conn)
    return 0


def _run_full_rebuild(
    conn,
    args,
    aliases: dict[int, dict[str, str]],
    mfr_own_tokens: dict[int, set[str]],
    mfr_display_names: dict[int, str],
) -> int:
    """Full rebuild of `groups`, preserving stable UUIDs and re-attaching images from `product_images`."""
    cur = conn.cursor(cursor_factory=RealDictCursor)
    cur.execute(FEATURE_ROWS_SQL)
    featured = [dict(row) for row in cur.fetchall()]
    cur.execute(UNEXTRACTED_SQL)
    unextracted = [dict(row) for row in cur.fetchall()]
    cur.close()

    started = time.perf_counter()
    rows, extra_singletons, recovered_sp = prepare_rows_layer1(featured, aliases, mfr_own_tokens)
    unextracted.extend(extra_singletons)

    print(
        f"[FULL REBUILD] featured rows: {len(rows):,} | singleton rows: {len(unextracted):,} | "
        f"aliases: {sum(len(t) for t in aliases.values()):,} | singular_price recovered: {recovered_sp:,}"
    )

    blocks1: dict[tuple, list[dict]] = defaultdict(list)
    for row in rows:
        blocks1[(row["manufacturer_id"], row["_qty_kind"], row["_base_qty"])].append(row)

    block_comps1: dict[tuple, list[list[dict]]] = {
        bk: build_components(b_rows) for bk, b_rows in blocks1.items()
    }
    brand_idf = compute_brand_idf(block_comps1)
    block_comps_final, _, l5_merges, _ = _run_layers_2_to_5(conn, block_comps1, brand_idf, args)

    claimed_ids: set[str] = set()
    all_featured_components: list[list[dict]] = []
    group_rows: list[dict] = []
    member_updates: list[tuple] = []

    for (mfr_id, _, _), components in block_comps_final.items():
        all_featured_components.extend(components)
        for group_row, members in build_group_rows(
            components, mfr_id, mfr_display_names=mfr_display_names, claimed_ids=claimed_ids
        ):
            group_rows.append(group_row)
            member_updates.extend(members)

    sing_groups, sing_members = _make_singleton_rows(unextracted, claimed_ids)
    group_rows.extend(sing_groups)
    member_updates.extend(sing_members)

    elapsed = time.perf_counter() - started
    print(f"computed in {elapsed:.1f}s | total groups: {len(group_rows):,} | products to assign: {len(member_updates):,}")
    print_coverage_summary(all_featured_components, "FINAL COVERAGE")

    rng = random.Random(42)
    if args.sample > 0 and l5_merges:
        print(f"\n=== {min(args.sample, len(l5_merges))} sample Layer 5 (bge-m3) merges ===")
        for m in rng.sample(l5_merges, min(args.sample, len(l5_merges))):
            print(f"  [cos={m['cos']:.3f} pr={m['pr']:.2f} | {m['sub_cat']}]")
            print(f"    A [{m['a_mkt']:8s} {m['a_price']}]: {m['a_raw']}")
            print(f"    B [{m['b_mkt']:8s} {m['b_price']}]: {m['b_raw']}")

    if args.dry_run:
        print("\nDRY RUN (full rebuild) - groups/products untouched.")
        return 0

    print("\nrebuilding groups table (preserving existing group images and product_images)...")
    existing_images: dict[str, tuple[str, str | None]] = {}
    with conn.cursor() as cur:
        cur.execute("SELECT id::text, image_sha256, image_source FROM groups WHERE image_sha256 IS NOT NULL")
        for gid, sha, src in cur.fetchall():
            existing_images[gid] = (sha, src)

    with conn.cursor() as write_cur:
        write_cur.execute("TRUNCATE TABLE groups")
        write_cur.execute("UPDATE products SET group_id = NULL")
        payload = [tuple(row[column] for column in GROUP_COLUMNS) for row in group_rows]
        execute_values(write_cur, INSERT_GROUPS_SQL, payload, page_size=1000)
        execute_values(write_cur, UPDATE_PRODUCTS_SQL, member_updates, page_size=1000)
        restored = [
            (row["id"], existing_images[row["id"]][0], existing_images[row["id"]][1])
            for row in group_rows
            if row["id"] in existing_images
        ]
        if restored:
            execute_values(
                write_cur,
                """
                UPDATE groups AS g
                SET image_sha256 = v.sha,
                    image_source = v.src
                FROM (VALUES %s) AS v(id, sha, src)
                WHERE g.id = v.id::uuid
                """,
                restored,
                page_size=2000,
            )
    conn.commit()
    _attach_product_images(conn)
    refresh_read_views(conn)

    with conn.cursor(cursor_factory=RealDictCursor) as check:
        check.execute("""
            SELECT (SELECT count(*) FROM groups) AS groups,
                   (SELECT count(*) FROM products WHERE group_id IS NOT NULL) AS assigned,
                   (SELECT count(*) FROM products) AS total,
                   (SELECT count(*) FROM grouped_products) AS visible
        """)
        print("[saved]", dict(check.fetchone()))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Non-LLM product grouping (Layers 1-5).")
    parser.add_argument("--dry-run", action="store_true", help="Compute and print, write nothing to groups/products")
    parser.add_argument("--apply", action="store_true", help="Write grouped results (incremental by default)")
    parser.add_argument(
        "--full-rebuild",
        action="store_true",
        help="Rebuild all groups from scratch (truncates groups, preserves product_images and re-attaches images)",
    )
    parser.add_argument("--sample", type=int, default=6, help="How many sample merges/groups to print")
    parser.add_argument("--no-embeddings", action="store_true", help="Skip Layer 5 Ollama bge-m3 semantic merge")
    parser.add_argument("--bge-threshold", type=float, default=DEFAULT_BGE_THRESHOLD, help="Layer 5 cosine threshold (default 0.72)")
    parser.add_argument("--bge-margin", type=float, default=DEFAULT_BGE_MARGIN, help="Layer 5 MNN margin (default 0.04)")
    parser.add_argument("--bge-max-price-ratio", type=float, default=DEFAULT_BGE_MAX_PRICE_RATIO, help="Max in-stock price ratio (default 1.8)")
    parser.add_argument("--warm-cache", action="store_true", help="Persist newly computed bge-m3 embeddings into bge_text_embeddings even on --dry-run")
    args = parser.parse_args(argv)

    if not args.dry_run and not args.apply:
        parser.error("choose --dry-run or --apply")

    load_dotenv(find_dotenv())
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except (AttributeError, OSError):
        pass

    conn = connect_to_db()
    try:
        aliases = load_name_aliases(conn)
        mfr_own_tokens, mfr_display_names = load_manufacturer_info(conn)

        force_full = args.full_rebuild
        if not force_full:
            with conn.cursor() as cur:
                cur.execute("SELECT NOT EXISTS (SELECT 1 FROM groups)")
                if cur.fetchone()[0]:
                    print("groups table is empty — falling back to full rebuild.")
                    force_full = True

        if force_full:
            return _run_full_rebuild(conn, args, aliases, mfr_own_tokens, mfr_display_names)
        return _run_incremental(conn, args, aliases, mfr_own_tokens, mfr_display_names)
    finally:
        conn.close()


if __name__ == "__main__":
    raise SystemExit(main())
