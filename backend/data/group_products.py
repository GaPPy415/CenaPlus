"""Non-LLM cross-market product grouping (Layers 1-5) and 4-tier display titles."""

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
from backend.data.grouping_matcher import (
    DEFAULT_BGE_MARGIN,
    DEFAULT_BGE_MAX_PRICE_RATIO,
    DEFAULT_BGE_THRESHOLD,
    fetch_or_compute_embeddings,
    layer5_merge_block,
    merge_bare_brand_clusters,
    smart_merge_block,
)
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
    variants_compatible,
)

FEATURE_COLS = "id, group_id, market, manufacturer_id, product_name, product_name_key, product_name_sorted, quantity_value, quantity_unit, is_fluid, variant, metadata, price, singular_price, in_stock, main_category, sub_category, name"
FEATURE_ROWS_SQL = (
    f"SELECT {FEATURE_COLS} FROM products WHERE features_extracted_at IS NOT NULL"
)
UNEXTRACTED_SQL = "SELECT id, group_id, market, name, main_category, sub_category FROM products WHERE features_extracted_at IS NULL"
PENDING_PRODUCTS_SQL = f"SELECT {FEATURE_COLS}, features_extracted_at FROM products p WHERE p.group_id IS NULL OR NOT EXISTS (SELECT 1 FROM groups g WHERE g.id = p.group_id)"
GROUP_COLUMNS = (
    "id",
    "name",
    "main_category",
    "sub_category",
    "manufacturer_id",
    "product_name",
    "product_name_sorted",
    "quantity_value",
    "quantity_unit",
    "is_fluid",
    "variant_key",
    "clean_name",
)
INSERT_GROUPS_SQL = f"INSERT INTO groups ({', '.join(GROUP_COLUMNS)}) VALUES %s"
UPSERT_GROUPS_SQL = (
    INSERT_GROUPS_SQL
    + " ON CONFLICT (id) DO UPDATE SET "
    + ", ".join(f"{c} = EXCLUDED.{c}" for c in GROUP_COLUMNS[1:])
)
UPDATE_PRODUCTS_SQL = "UPDATE products AS p SET group_id = v.group_id::uuid, main_category = v.main_category, sub_category = v.sub_category FROM (VALUES %s) AS v(id, group_id, main_category, sub_category) WHERE p.id = v.id::uuid"
_FALLBACK_MARKET_RANK = {
    m: i
    for i, m in enumerate(
        (
            "reptil",
            "bigshop",
            "elida",
            "ramstore",
            "vero",
            "zito",
            "stokomak",
            "spar",
            "kipper",
            "kam",
            "dim",
            "zur",
        )
    )
}
_ELIDA_TRAILING_NOISE_RE = re.compile(r"\s{2,}\d+#?\s*$")
_ERP_TRAILING_RE = re.compile(r"\b\d{5,8}\b")


def _format_latin_qty(qty_value, qty_unit: str | None) -> str:
    if qty_value is None or not qty_unit or (val := float(qty_value)) <= 0:
        return ""
    if qty_unit in ("g", "ml") and val >= 1000 and val % 100 == 0:
        return f"{val / 1000.0:g}{'kg' if qty_unit == 'g' else 'l'}"
    return f"{val:g}{qty_unit}"


def _sentence_case(text: str) -> str:
    s = " ".join(text.strip(" -–—.,;/").split())
    s = s.lower() if s.isupper() else s
    i = next((idx for idx, ch in enumerate(s) if ch.isalpha()), None)
    return s if i is None else s[:i] + s[i].upper() + s[i + 1 :]


def _raw_noise_score(name: str) -> int:
    return (
        (3 if any(c in name for c in "?!`") else 0)
        + (2 if "краток рок" in name.lower() else 0)
        + (2 if " - " in name else 0)
        + (1 if _ERP_TRAILING_RE.search(name) or name.rstrip().endswith("#") else 0)
    )


def _strict_compatible(a: dict, b: dict) -> bool:
    return variants_compatible(a, b) and all(
        a.get(k) == b.get(k) for k in STRICT_RAW_VARIANT_KEYS if k in a or k in b
    )


def choose_display_name(
    rows: list[dict],
    manufacturer_id: int | None = None,
    mfr_display_names: dict[int, str] | None = None,
) -> str:
    ordered = sorted(
        rows, key=lambda r: (not bool(r.get("in_stock")), str(r.get("id", "")))
    )
    for mkt in ("reptil", "bigshop"):
        for r in ordered:
            if r.get("market") == mkt and (r.get("name") or "").strip():
                return " ".join(r["name"].split())[:200]
    brand = (
        (mfr_display_names or {}).get(manufacturer_id)
        if manufacturer_id is not None
        else None
    )
    if brand and (
        prod_cands := [
            " ".join((r.get("product_name") or "").split())
            for r in ordered
            if (r.get("product_name") or "").strip()
        ]
    ):
        counts = Counter(p.lower() for p in prod_cands)
        top_cnt = max(counts.values())
        prod_title = _sentence_case(
            next(p for p in prod_cands if counts[p.lower()] == top_cnt)
        )
        if len(prod_title) >= 3:
            qty_pairs = [
                (r.get("quantity_value"), r.get("quantity_unit"))
                for r in ordered
                if r.get("quantity_value") is not None and r.get("quantity_unit")
            ]
            qty_str = (
                _format_latin_qty(*Counter(qty_pairs).most_common(1)[0][0])
                if qty_pairs
                else ""
            )
            if not qty_str and (
                rec := next(
                    (
                        (r.get("_base_qty"), r.get("_qty_kind"), r.get("is_fluid"))
                        for r in ordered
                        if r.get("_base_qty") is not None
                    ),
                    None,
                )
            ):
                qty_str = _format_latin_qty(
                    rec[0], "pcs" if rec[1] == "pcs" else ("ml" if rec[2] else "g")
                )
            return (
                f"{brand} – {prod_title} {qty_str}".strip()
                if qty_str
                else f"{brand} – {prod_title}"
            )[:200]
    valid = [r for r in ordered if (r.get("name") or "").strip()]
    if not valid:
        return ""
    best = min(
        valid,
        key=lambda r: (
            not bool(r.get("in_stock")),
            _raw_noise_score(r["name"]),
            _FALLBACK_MARKET_RANK.get(r.get("market") or "", 99),
            str(r.get("id", "")),
        ),
    )
    text = (
        _ELIDA_TRAILING_NOISE_RE.sub("", best["name"].strip())
        if best.get("market") == "elida"
        else best["name"].strip()
    )
    return " ".join(text.split())[:200]


def representative(
    rows: list[dict],
    manufacturer_id: int | None = None,
    mfr_display_names: dict[int, str] | None = None,
) -> dict:
    ordered = sorted(rows, key=lambda r: str(r["id"]))
    cats = Counter((r["main_category"], r["sub_category"]) for r in rows)
    top = max(cats.values())
    cat = next(
        (r["main_category"], r["sub_category"])
        for r in ordered
        if cats[(r["main_category"], r["sub_category"])] == top
    )
    return {
        "category": cat,
        "name": choose_display_name(rows, manufacturer_id, mfr_display_names) or "",
        "seed": ordered[0],
    }


def pick_stable_group_id(
    members: list[dict], claimed_ids: set[str] | None = None
) -> str:
    if claimed_ids is not None and (
        counts := Counter(
            str(r["group_id"])
            for r in members
            if r.get("group_id") and str(r["group_id"]) not in claimed_ids
        )
    ):
        gid = min(counts, key=lambda g: (-counts[g], g))
    else:
        gid = str(uuid.uuid4())
    if claimed_ids is not None:
        claimed_ids.add(gid)
    return gid


def build_group_rows(
    components: list[list[dict]],
    manufacturer_id,
    mfr_display_names: dict[int, str] | None = None,
    claimed_ids: set[str] | None = None,
):
    out = []
    for members in components:
        info = representative(
            members,
            manufacturer_id=manufacturer_id,
            mfr_display_names=mfr_display_names,
        )
        seed = next(
            (
                r
                for r in sorted(members, key=lambda r: str(r["id"]))
                if not r.get("_bare_brand")
            ),
            info["seed"],
        )
        group_id = pick_stable_group_id(members, claimed_ids)
        variant = {
            k: v
            for k, v in (seed["variant"] or {}).items()
            if not k.startswith("_raw_")
        }
        sorted_name = (
            None
            if seed.get("product_name_sorted") == BARE_BRAND_SENTINEL
            else seed.get("product_name_sorted")
        )
        out.append(
            (
                {
                    "id": group_id,
                    "name": info["name"][:200],
                    "main_category": info["category"][0],
                    "sub_category": info["category"][1],
                    "manufacturer_id": manufacturer_id,
                    "product_name": sorted_name,
                    "product_name_sorted": sorted_name,
                    "quantity_value": seed.get("quantity_value"),
                    "quantity_unit": seed.get("quantity_unit"),
                    "is_fluid": seed.get("is_fluid"),
                    "variant_key": str(sorted(variant.items()))[:400]
                    if variant
                    else None,
                    "clean_name": info["name"][:200],
                },
                [
                    (str(r["id"]), group_id, info["category"][0], info["category"][1])
                    for r in members
                ],
            )
        )
    return out


def load_name_aliases(conn) -> dict[int, dict[str, str]]:
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass('public.product_name_token_aliases')")
        if cur.fetchone()[0] is None:
            return {}
        cur.execute(
            "SELECT manufacturer_id, alias_token, canonical_token FROM product_name_token_aliases"
        )
        aliases: dict[int, dict[str, str]] = defaultdict(dict)
        for mfr_id, alias_token, canon in cur.fetchall():
            aliases[mfr_id][alias_token] = canon
        return dict(aliases)


def load_manufacturer_info(conn) -> tuple[dict[int, set[str]], dict[int, str]]:
    own = defaultdict(set)
    canon_by_id = {}
    display_names = {}
    with conn.cursor() as cur:
        cur.execute("SELECT id, canonical_name, display_name FROM manufacturers")
        for mfr_id, cname, dname in cur.fetchall():
            canon_by_id[mfr_id] = cname or ""
            own[mfr_id].update(tok for tok in (cname or "").split() if len(tok) >= 4)
            if label := (dname or cname or "").strip():
                display_names[mfr_id] = (
                    label.title() if (label.islower() or label.isupper()) else label
                )
        cur.execute("SELECT manufacturer_id, alias FROM manufacturer_aliases")
        for mfr_id, alias in cur.fetchall():
            if alias and (
                ctoks := [t for t in canon_by_id.get(mfr_id, "").split() if len(t) >= 4]
            ):
                own[mfr_id].update(
                    tok
                    for tok in alias.split()
                    if len(tok) >= 4
                    and any(
                        difflib.SequenceMatcher(None, tok, ct).ratio() >= 0.80
                        for ct in ctoks
                    )
                )
    return dict(own), display_names


def build_components(rows: list[dict]) -> list[list[dict]]:
    generic_block = (
        rows[0]["manufacturer_id"] is None
        and rows[0].get("_base_qty", rows[0].get("quantity_value")) is None
    )
    by_name: dict[str, list[dict]] = defaultdict(list)
    for row in rows:
        by_name[row["product_name_sorted"]].append(row)
    parent = {name: name for name in by_name}

    def find(x: str) -> str:
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    summaries = {
        name: {
            k: {r["variant"][k] for r in nr if r["variant"] and k in r["variant"]}
            for r in nr
            for k in (r["variant"] or ())
        }
        for name, nr in by_name.items()
    }
    if len(by_name) > 1:
        tok_idx: dict[str, list[str]] = defaultdict(list)
        for name in by_name:
            for tok in {
                SYNONYM_INDEX_CANON.get(t, t) for t in name.split() if len(t) >= 3
            }:
                tok_idx[tok].append(name)
        seen = set()
        for owners in tok_idx.values():
            for na, nb in (
                itertools.combinations(sorted(owners), 2)
                if 2 <= len(owners) <= 200
                else ()
            ):
                if (na, nb) not in seen:
                    seen.add((na, nb))
                    if (
                        (not generic_block or (summaries[na] and summaries[nb]))
                        and _strict_compatible(summaries[na], summaries[nb])
                        and guarded_fuzzy_merge(na, nb)
                        and (ra := find(na)) != (rb := find(nb))
                    ):
                        parent[rb] = ra
    merged: dict[str, list[dict]] = defaultdict(list)
    for name, name_rows in by_name.items():
        merged[find(name)].extend(name_rows)
    groups: list[list[dict]] = []
    for name_rows in merged.values():
        clusters: list[tuple[dict, list[dict]]] = []
        for row in sorted(name_rows, key=lambda r: str(r["id"])):
            variant = row["variant"] or {}
            if generic_block and not variant:
                clusters.append(({}, [row]))
                continue
            for summary, members in clusters:
                if _strict_compatible(summary, variant):
                    for k, v in variant.items():
                        summary.setdefault(k, v)
                    members.append(row)
                    break
            else:
                clusters.append((dict(variant), [row]))
        groups.extend(members for _, members in clusters)
    return groups


def prepare_rows_layer1(
    featured: list[dict],
    alias_map: dict[int, dict[str, str]],
    mfr_own_tokens: dict[int, set[str]],
) -> tuple[list[dict], list[dict], int]:
    rows = []
    singletons = []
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
        d["_raw_sig"] = raw_sig = extract_raw_safety_sig(d["name"])
        d["variant"] = clean_variant_allowlist(
            d["variant"], raw_sig, raw_name=d["name"], market=d.get("market")
        )
        kind, base_q = unified_base_qty(d["quantity_value"], d["quantity_unit"])
        if (
            base_q is None
            and (
                sp := recover_qty_from_singular_price(d["price"], d["singular_price"])
            )[0]
            is not None
        ):
            base_q, kind, recovered_sp = sp[0], sp[1], recovered_sp + 1
        if base_q is None:
            raw_s = d.get("name") or ""
            pk_val = (d["variant"] or {}).get("pack_count", "").lstrip("|")
            if (
                pk_val.isdigit()
                and 2 <= (pk_int := int(pk_val)) <= 100
                and re.search(rf"(?<!\d){pk_int}\s*/\s*1(?![\d/])", raw_s)
                and not re.search(r"\b1\s*/\s*[2-9]\b", raw_s)
            ):
                kind = "pcs"
                base_q = float(pk_int)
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


def compute_brand_idf(
    block_comps: dict[tuple, list[list[dict]]],
) -> dict[int, dict[str, float]]:
    brand_df = defaultdict(Counter)
    brand_n = Counter()
    for (mfr_id, _, _), clist in block_comps.items():
        if mfr_id is not None:
            for comp in clist:
                brand_n[mfr_id] += 1
                brand_df[mfr_id].update(set(comp[0]["product_name_sorted"].split()))
    return {
        m: {t: math.log((n + 1.0) / (c + 1.0)) + 1.0 for t, c in brand_df[m].items()}
        for m, n in brand_n.items()
    }


def _collect_layer5_texts(block_comps: dict[tuple, list[list[dict]]]) -> list[str]:
    texts: set[str] = set()
    for (mfr_id, _, base_q), clist in block_comps.items():
        if mfr_id is not None and base_q is not None and 2 <= len(clist) <= 250:
            all_rows = [r for comp in clist for r in comp]
            if (
                Counter(r.get("main_category") for r in all_rows).most_common(1)[0][0]
                in CORE_GROCERY_CATEGORIES
                and len({r["market"] for r in all_rows}) >= 2
            ):
                texts.update(
                    txt
                    for comp in clist
                    if (
                        txt := (
                            comp[0].get("product_name")
                            or comp[0].get("product_name_key")
                            or comp[0].get("name")
                            or ""
                        ).strip()
                    )
                )
    return sorted(texts)


def print_coverage_summary(all_components: list[list[dict]], label: str) -> None:
    tot = mul = mg = ct = cm = cbt = cbm = nt = nm = msz = mmk = msum = 0
    for comp in all_components:
        msz, nmk = (
            max(msz, len(comp)),
            len({r["market"] for r in comp if r["in_stock"]}),
        )
        mmk, is_m = max(mmk, nmk), nmk >= 2
        mg, msum = mg + is_m, msum + (nmk if is_m else 0)
        for r in comp:
            if r["in_stock"]:
                tot, mul = tot + 1, mul + is_m
                if r["main_category"] in CORE_GROCERY_CATEGORIES:
                    ct, cm = ct + 1, cm + is_m
                    if r["manufacturer_id"] is not None and r.get("_has_qty"):
                        cbt, cbm = cbt + 1, cbm + is_m
                elif r["main_category"] in NON_FOOD_CATEGORIES:
                    nt, nm = nt + 1, nm + is_m
    print(
        f"\n[{label}]\n  featured groups       : {len(all_components):,} | multi-market (in-stock >=2 mkts): {mg:,} (avg {msum / max(1, mg) if mg else 0:.2f} mkts)\n  all in-stock featured : {mul:,} / {tot:,} ({100 * mul / max(1, tot):.1f}%)\n  core groceries (all)  : {cm:,} / {ct:,} ({100 * cm / max(1, ct):.1f}%)\n  core groceries (b+qty): {cbm:,} / {cbt:,} ({100 * cbm / max(1, cbt):.1f}%)\n  non-food hypermarket  : {nm:,} / {nt:,} ({100 * nm / max(1, nt):.1f}%)\n  max group size        : {msz} rows | max markets in one group: {mmk}"
    )


def _attach_product_images(conn, group_ids: list[str] | None = None) -> None:
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass('public.product_images')")
        if cur.fetchone()[0] is None:
            return
        scope, params = (
            ("WHERE p.group_id = ANY(%s::uuid[])", (group_ids,))
            if group_ids is not None
            else ("WHERE p.group_id IS NOT NULL", ())
        )
        cur.execute(
            f"UPDATE groups AS g SET image_sha256 = r.blob_sha256, image_source = 'reptil' FROM (SELECT DISTINCT ON (p.group_id) p.group_id, pi.blob_sha256 FROM products p JOIN product_images pi ON pi.product_id = p.id AND pi.source = 'reptil' {scope} ORDER BY p.group_id, (NOT COALESCE(p.in_stock, false)), p.id) AS r WHERE g.id = r.group_id AND g.image_source IS DISTINCT FROM 'reptil'",
            params,
        )
        cur.execute(
            f"UPDATE groups AS g SET image_sha256 = s.blob_sha256, image_source = s.source FROM (SELECT DISTINCT ON (p.group_id) p.group_id, pi.blob_sha256, pi.source FROM products p JOIN product_images pi ON pi.product_id = p.id AND pi.source IN ('hillcrest_spar', 'openfoodfacts') {scope} ORDER BY p.group_id, CASE pi.source WHEN 'hillcrest_spar' THEN 0 ELSE 1 END, (NOT COALESCE(p.in_stock, false)), p.id) AS s WHERE g.id = s.group_id AND g.image_sha256 IS NULL",
            params,
        )
    conn.commit()


def _run_layers_2_to_5(
    conn,
    block_comps1: dict[tuple, list[list[dict]]],
    brand_idf: dict[int, dict[str, float]],
    args,
):
    block_comps2 = {}
    l24 = []
    for bk, clist in block_comps1.items():
        block_comps2[bk], acc = (
            (clist, [])
            if (bk[0] is None or bk[2] is None)
            else smart_merge_block(
                clist,
                brand_idf.get(bk[0], {}),
                max_price_ratio=args.bge_max_price_ratio,
                mnn_max_price_ratio=min(1.40, args.bge_max_price_ratio),
            )
        )
        l24.extend(acc)
    print(f"Layers 2-4 merges: {len(l24):,} {dict(Counter(m['rule'] for m in l24))}")
    vec_lookup = (
        {}
        if args.no_embeddings
        else fetch_or_compute_embeddings(
            conn,
            _collect_layer5_texts(block_comps2),
            write_cache=args.apply or args.warm_cache,
        )
    )
    block_comps_final, l5 = (block_comps2, []) if not vec_lookup else ({}, [])
    if not vec_lookup:
        print(
            "Layer 5 skipped (--no-embeddings)"
            if args.no_embeddings
            else "Layer 5 skipped (no bge-m3 vectors available)"
        )
    else:
        for bk, clist in block_comps2.items():
            block_comps_final[bk], acc = (
                (clist, [])
                if (bk[0] is None or bk[2] is None)
                else layer5_merge_block(
                    clist,
                    vec_lookup,
                    cos_thresh=args.bge_threshold,
                    margin_min=args.bge_margin,
                    max_price_ratio=args.bge_max_price_ratio,
                )
            )
            l5.extend(acc)
        print(
            f"Layer 5 merges (bge-m3 cos>={args.bge_threshold:.2f}, pr<={args.bge_max_price_ratio:.2f}): {len(l5):,}"
        )
    bare = []
    for bk, clist in list(block_comps_final.items()):
        if bk[0] is not None and bk[2] is not None:
            block_comps_final[bk], acc = merge_bare_brand_clusters(
                clist,
                max_price_ratio=min(1.40, args.bge_max_price_ratio),
                mono_max_price_ratio=min(1.35, args.bge_max_price_ratio),
            )
            bare.extend(acc)
    if bare:
        print(
            f"Bare-brand merges: {len(bare):,} {dict(Counter(m['rule'] for m in bare))}"
        )
    return block_comps_final, l24, l5, bare


def _make_singleton_rows(
    unextracted: list[dict],
    claimed_ids: set[str],
    existing_by_mkt_name: dict | None = None,
):
    group_rows = []
    member_updates = []
    buckets = defaultdict(list)
    for row in unextracted:
        buckets[(row["market"], row["name"])].append(row)
    for (market, name), bucket in buckets.items():
        info = representative(bucket)
        reused = (existing_by_mkt_name or {}).get((market, name))
        group_id = (
            reused
            if (reused and reused not in claimed_ids)
            else pick_stable_group_id(bucket, claimed_ids)
        )
        claimed_ids.add(group_id)
        group_rows.append(
            {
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
            }
        )
        member_updates.extend(
            (str(r["id"]), group_id, info["category"][0], info["category"][1])
            for r in bucket
        )
    return group_rows, member_updates


def _cluster_and_build(
    conn,
    scope_rows: list[dict],
    unextracted: list[dict],
    args,
    mfr_display_names: dict[int, str],
    dirty_blocks: set[tuple] | None = None,
    existing_singletons: dict | None = None,
):
    blocks: dict[tuple, list[dict]] = defaultdict(list)
    for row in scope_rows:
        blocks[(row["manufacturer_id"], row["_qty_kind"], row["_base_qty"])].append(row)
    all_comps1 = {bk: build_components(b_rows) for bk, b_rows in blocks.items()}
    brand_idf = compute_brand_idf(all_comps1)
    old_gids = {
        str(r["group_id"])
        for bk in (dirty_blocks or ())
        if bk in blocks
        for r in blocks[bk]
        if r.get("group_id")
    }
    target_comps1 = (
        {bk: all_comps1[bk] for bk in dirty_blocks if bk in all_comps1}
        if dirty_blocks is not None
        else all_comps1
    )
    block_comps_final, _, l5_merges, _ = (
        _run_layers_2_to_5(conn, target_comps1, brand_idf, args)
        if target_comps1
        else ({}, [], [], [])
    )
    claimed_ids = set()
    all_featured = []
    group_rows = []
    member_updates = []
    for (mfr_id, _, _), components in block_comps_final.items():
        all_featured.extend(components)
        for group_row, members in build_group_rows(
            components,
            mfr_id,
            mfr_display_names=mfr_display_names,
            claimed_ids=claimed_ids,
        ):
            group_rows.append(group_row)
            member_updates.extend(members)
    sing_groups, sing_members = _make_singleton_rows(
        unextracted, claimed_ids, existing_singletons
    )
    return (
        group_rows + sing_groups,
        member_updates + sing_members,
        all_featured,
        l5_merges,
        old_gids,
    )


def _fetch_dicts(cur, sql: str, params: tuple = ()) -> list[dict]:
    cur.execute(sql, params)
    return [dict(r) for r in cur.fetchall()]


def _run_grouping(
    conn, args, aliases, mfr_own_tokens, mfr_display_names, *, full_rebuild: bool
) -> int:
    started = time.perf_counter()
    dirty_blocks = None
    existing_singletons = {}
    if full_rebuild:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            featured = _fetch_dicts(cur, FEATURE_ROWS_SQL)
            unextracted = _fetch_dicts(cur, UNEXTRACTED_SQL)
        scope_rows, extra, recovered_sp = prepare_rows_layer1(
            featured, aliases, mfr_own_tokens
        )
        unextracted.extend(extra)
        print(
            f"[FULL REBUILD] featured rows: {len(scope_rows):,} | singleton rows: {len(unextracted):,} | aliases: {sum(len(t) for t in aliases.values()):,} | singular_price recovered: {recovered_sp:,}"
        )
    else:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            pending = _fetch_dicts(cur, PENDING_PRODUCTS_SQL)
        if not pending:
            print("Incremental grouping: 0 ungrouped products, nothing to regroup.")
            if args.apply:
                refresh_read_views(conn)
            return 0
        prep_pending, extra, _ = prepare_rows_layer1(
            [r for r in pending if r["features_extracted_at"] is not None],
            aliases,
            mfr_own_tokens,
        )
        unextracted = [r for r in pending if r["features_extracted_at"] is None] + extra
        dirty_blocks = {
            (r["manufacturer_id"], r["_qty_kind"], r["_base_qty"]) for r in prep_pending
        }
        dirty_mfrs = sorted({bk[0] for bk in dirty_blocks if bk[0] is not None})
        print(
            f"[INCREMENTAL] pending: {len(pending):,} (featured: {len(prep_pending):,}, unextracted: {len(unextracted):,}) | dirty blocks: {len(dirty_blocks):,} across {len(dirty_mfrs):,} manufacturers"
        )
        scope_rows = []
        if dirty_blocks:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                scope_featured = (
                    _fetch_dicts(
                        cur,
                        FEATURE_ROWS_SQL + " AND manufacturer_id = ANY(%s)",
                        (dirty_mfrs,),
                    )
                    if dirty_mfrs
                    else []
                ) + (
                    _fetch_dicts(cur, FEATURE_ROWS_SQL + " AND manufacturer_id IS NULL")
                    if any(bk[0] is None for bk in dirty_blocks)
                    else []
                )
            scope_rows, _, recovered_sp = prepare_rows_layer1(
                scope_featured, aliases, mfr_own_tokens
            )
            print(
                f"  scoped rows loaded: {len(scope_rows):,} | singular_price recovered: {recovered_sp:,}"
            )
        pair_mkts = list({r["market"] for r in unextracted if r.get("market")})
        pair_names = list({r["name"] for r in unextracted if r.get("name")})
        if pair_mkts and pair_names:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT p.market, p.name, p.group_id::text FROM products p JOIN groups g ON g.id = p.group_id WHERE p.features_extracted_at IS NULL AND p.market = ANY(%s) AND p.name = ANY(%s)",
                    (pair_mkts, pair_names),
                )
                for mkt, nm, gid in cur.fetchall():
                    existing_singletons.setdefault((mkt, nm), gid)
    group_rows, member_updates, all_featured, l5_merges, old_gids = _cluster_and_build(
        conn,
        scope_rows,
        unextracted,
        args,
        mfr_display_names,
        dirty_blocks=dirty_blocks,
        existing_singletons=existing_singletons or None,
    )
    kept_gids = {r["id"] for r in group_rows}
    elapsed = time.perf_counter() - started
    orphans = sorted(old_gids - kept_gids)
    if full_rebuild:
        print(
            f"computed in {elapsed:.1f}s | total groups: {len(group_rows):,} | products to assign: {len(member_updates):,}"
        )
        print_coverage_summary(all_featured, "FINAL COVERAGE")
        if args.sample > 0 and l5_merges:
            print(
                f"\n=== {min(args.sample, len(l5_merges))} sample Layer 5 (bge-m3) merges ==="
            )
            for m in random.Random(42).sample(
                l5_merges, min(args.sample, len(l5_merges))
            ):
                print(
                    f"  [cos={m['cos']:.3f} pr={m['pr']:.2f} | {m['sub_cat']}]\n    A [{m['a_mkt']:8s} {m['a_price']}]: {m['a_raw']}\n    B [{m['b_mkt']:8s} {m['b_price']}]: {m['b_raw']}"
                )
    else:
        print(
            f"computed in {elapsed:.1f}s | upserting groups: {len(group_rows):,} (reused={len(kept_gids & old_gids):,}, new={len(kept_gids - old_gids):,}, orphan_check={len(orphans):,}) | products updated: {len(member_updates):,}"
        )
    if args.dry_run:
        print(
            f"\nDRY RUN ({'full rebuild' if full_rebuild else 'incremental'}) - groups/products untouched."
        )
        return 0
    payload = [tuple(r[c] for c in GROUP_COLUMNS) for r in group_rows]
    with conn.cursor() as cur:
        if full_rebuild:
            print(
                "\nrebuilding groups table (preserving existing group images and product_images)..."
            )
            cur.execute(
                "SELECT id::text, image_sha256, image_source FROM groups WHERE image_sha256 IS NOT NULL"
            )
            existing_images = {gid: (sha, src) for gid, sha, src in cur.fetchall()}
            cur.execute("TRUNCATE TABLE groups")
            cur.execute("UPDATE products SET group_id = NULL")
            execute_values(cur, INSERT_GROUPS_SQL, payload, page_size=1000)
            execute_values(cur, UPDATE_PRODUCTS_SQL, member_updates, page_size=1000)
            if restored := [
                (r["id"], *existing_images[r["id"]])
                for r in group_rows
                if r["id"] in existing_images
            ]:
                execute_values(
                    cur,
                    "UPDATE groups AS g SET image_sha256 = v.sha, image_source = v.src FROM (VALUES %s) AS v(id, sha, src) WHERE g.id = v.id::uuid",
                    restored,
                    page_size=2000,
                )
        else:
            if payload:
                execute_values(cur, UPSERT_GROUPS_SQL, payload, page_size=1000)
            if member_updates:
                execute_values(cur, UPDATE_PRODUCTS_SQL, member_updates, page_size=1000)
            deleted = 0
            if orphans:
                cur.execute(
                    "DELETE FROM groups g WHERE g.id = ANY(%s::uuid[]) AND NOT EXISTS (SELECT 1 FROM products p WHERE p.group_id = g.id)",
                    (orphans,),
                )
                deleted = cur.rowcount
            print(
                f"[incremental saved] upserted={len(group_rows):,}, deleted_orphans={deleted:,}"
            )
    conn.commit()
    if full_rebuild or kept_gids:
        _attach_product_images(conn, None if full_rebuild else sorted(kept_gids))
    refresh_read_views(conn)
    if full_rebuild:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            print(
                "[saved]",
                _fetch_dicts(
                    cur,
                    "SELECT (SELECT count(*) FROM groups) AS groups, (SELECT count(*) FROM products WHERE group_id IS NOT NULL) AS assigned, (SELECT count(*) FROM products) AS total, (SELECT count(*) FROM grouped_products) AS visible",
                )[0],
            )
    return 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Non-LLM product grouping (Layers 1-5).")
    for fl, kw in (
        ("--dry-run", {"action": "store_true"}),
        ("--apply", {"action": "store_true"}),
        ("--full-rebuild", {"action": "store_true"}),
        ("--sample", {"type": int, "default": 6}),
        ("--no-embeddings", {"action": "store_true"}),
        ("--bge-threshold", {"type": float, "default": DEFAULT_BGE_THRESHOLD}),
        ("--bge-margin", {"type": float, "default": DEFAULT_BGE_MARGIN}),
        (
            "--bge-max-price-ratio",
            {"type": float, "default": DEFAULT_BGE_MAX_PRICE_RATIO},
        ),
        ("--warm-cache", {"action": "store_true"}),
    ):
        p.add_argument(fl, **kw)
    args = p.parse_args(argv)
    if not args.dry_run and not args.apply:
        p.error("choose --dry-run or --apply")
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
                    print("groups table is empty, falling back to full rebuild.")
                    force_full = True
        return _run_grouping(
            conn,
            args,
            aliases,
            mfr_own_tokens,
            mfr_display_names,
            full_rebuild=force_full,
        )
    finally:
        conn.close()


if __name__ == "__main__":
    raise SystemExit(main())
