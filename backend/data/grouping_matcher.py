"""Layers 2-4 cluster matching, hard vetoes, bare-brand merging, and shared union-find."""

from __future__ import annotations

import itertools
import math
from collections import Counter, defaultdict
from statistics import median
from typing import Callable

from backend.data.grouping_rules import (
    ALL_FORM_WORDS,
    BARE_BRAND_SENTINEL,
    CORE_GROCERY_CATEGORIES,
    DEFAULT_VARIANT_TOKENS,
    ERP_PLACEHOLDER_TOKENS,
    GENERIC_HEAD_NOUNS,
    PROTECTED_MODIFIERS,
    SOFT_TOKENS,
    SYNONYM_INDEX_CANON,
    extract_raw_safety_sig,
    has_digit,
    pct_value,
    safety_sigs_compatible,
    tokens_align,
    variants_compatible,
)

_BARE_GENERIC_ALLOWED = GENERIC_HEAD_NOUNS | {"газиран"}


class ClusterUnionFind:
    """Non-transitive union-find over cluster indices: merges only when all cross-pairs pass."""

    def __init__(self, clusters: list[dict]) -> None:
        self._clusters = clusters
        self._parent = {c["idx"]: c["idx"] for c in clusters}
        self._members: dict[int, list[int]] = {c["idx"]: [c["idx"]] for c in clusters}

    def find(self, x: int) -> int:
        while self._parent[x] != x:
            self._parent[x] = self._parent[self._parent[x]]
            x = self._parent[x]
        return x

    def try_merge(self, i: int, j: int, pair_ok: Callable[[int, int], bool]) -> bool:
        ri, rj = self.find(i), self.find(j)
        if ri == rj:
            return False
        for a_idx in self._members[ri]:
            for b_idx in self._members[rj]:
                if not pair_ok(a_idx, b_idx):
                    return False
        self._parent[rj] = ri
        self._members[ri].extend(self._members[rj])
        del self._members[rj]
        return True

    def components(self) -> list[list[dict]]:
        return [
            [row for idx in idxs for row in self._clusters[idx]["rows"]]
            for idxs in self._members.values()
        ]


def is_mutual_nearest_neighbor(
    i: int,
    j: int,
    ci: dict,
    cj: dict,
    best_per_node_mkt: dict[tuple[int, str], list[tuple[float, int]]],
    margin_min: float,
) -> bool:
    """True when i and j are mutual best cross-market matches by at least `margin_min`."""
    for ma in ci["all_markets"]:
        for mb in cj["all_markets"]:
            if ma == mb:
                continue
            la = best_per_node_mkt.get((i, mb), [])
            lb = best_per_node_mkt.get((j, ma), [])
            if la and lb and la[0][1] == j and lb[0][1] == i:
                margin_a = la[0][0] - (la[1][0] if len(la) > 1 else 0.0)
                margin_b = lb[0][0] - (lb[1][0] if len(lb) > 1 else 0.0)
                if min(margin_a, margin_b) >= margin_min:
                    return True
    return False


def is_mono_sku_block(components: list[list[dict]]) -> tuple[bool, str | None]:
    """Return (is_mono_sku, top_main_category) for a block's components."""
    all_rows = [r for comp in components for r in comp]
    top_cat = Counter(r.get("main_category") for r in all_rows).most_common(1)[0][0]
    in_stock_mkt_counts = Counter(r["market"] for r in all_rows if r.get("in_stock"))
    mono = (
        bool(in_stock_mkt_counts)
        and max(in_stock_mkt_counts.values()) == 1
        and len(in_stock_mkt_counts) >= 2
    )
    return mono, top_cat


def merge_record(ci: dict, cj: dict, pr: float, **extra) -> dict:
    """Build a diagnostic record for an accepted merge."""
    rec = {
        "pr": round(pr, 2),
        "a_raw": ci["rows"][0].get("name"),
        "b_raw": cj["rows"][0].get("name"),
        "a_mkt": ci["rows"][0].get("market"),
        "b_mkt": cj["rows"][0].get("market"),
        "a_price": ci["median_price"],
        "b_price": cj["median_price"],
    }
    rec.update(extra)
    return rec


def collect_block_pcts(clusters: list[dict]) -> set[str]:
    """Return all distinct normalized % values present across a block's clusters."""
    pcts: set[str] = set()
    for c in clusters:
        for tok in c.get("content_tokens") or ():
            pv = pct_value(tok)
            if pv is not None:
                pcts.add(pv)
    return pcts


def build_cluster_summary(idx: int, rows: list[dict]) -> dict:
    """Build a compact descriptor for one cluster of rows inside a block."""
    in_stock_mkts = {r["market"] for r in rows if r.get("in_stock")}
    all_mkts = {r["market"] for r in rows}
    prices = [r["price"] for r in rows if r.get("in_stock") and r.get("price") and r["price"] > 0]
    var: dict[str, str] = {}
    raw_sig: dict[str, str] = {}
    for r in rows:
        for k, v in (r.get("variant") or {}).items():
            var.setdefault(k, v)
        for k, v in (r.get("_raw_sig") or extract_raw_safety_sig(r.get("name"))).items():
            raw_sig.setdefault(k, v)
    rep_key = Counter(r.get("product_name_sorted") or "" for r in rows).most_common(1)[0][0]
    main_cat = Counter(r.get("main_category") for r in rows).most_common(1)[0][0]
    sub_cat = Counter(r.get("sub_category") for r in rows).most_common(1)[0][0]
    embed_text = (rows[0].get("product_name") or rows[0].get("product_name_key") or rows[0].get("name") or "").strip()
    is_bare = all(r.get("_bare_brand") for r in rows) or rep_key == BARE_BRAND_SENTINEL
    content_tokens = [] if is_bare else [t for t in rep_key.split() if t != BARE_BRAND_SENTINEL]
    vero_in_stock = [r for r in rows if r.get("market") == "vero" and r.get("in_stock")]
    has_kratok_rok = bool(vero_in_stock) and all(
        "краток рок" in (r.get("name") or "").lower() for r in vero_in_stock
    )
    return {
        "idx": idx,
        "rows": list(rows),
        "in_stock_markets": in_stock_mkts,
        "all_markets": all_mkts,
        "median_price": median(prices) if prices else None,
        "variant": var,
        "raw_sig": raw_sig,
        "main_category": main_cat,
        "sub_category": sub_cat,
        "rep_key": rep_key,
        "content_tokens": content_tokens,
        "is_bare_brand": is_bare,
        "embed_text": embed_text,
        "has_kratok_rok": has_kratok_rok,
    }


def discover_same_market_differentiators(clusters: list[dict]) -> set[str]:
    """Layer 2: Tokens separating distinct in-stock clusters at the SAME market."""
    by_market: dict[str, list[dict]] = defaultdict(list)
    for cl in clusters:
        for mkt in cl["in_stock_markets"]:
            by_market[mkt].append(cl)

    protected: set[str] = set()
    for mkt, mkt_clusters in by_market.items():
        if len(mkt_clusters) < 2 or len(mkt_clusters) > 80:
            continue
        for c1, c2 in itertools.combinations(mkt_clusters, 2):
            if mkt == "vero" and (c1["has_kratok_rok"] or c2["has_kratok_rok"]):
                continue
            t1, t2 = c1["content_tokens"], c2["content_tokens"]
            if not t1 or not t2:
                continue
            shared = [x for x in t1 if any(tokens_align(x, y) for y in t2)]
            if not shared:
                continue
            only1 = [x for x in t1 if not any(tokens_align(x, y) for y in t2)]
            only2 = [y for y in t2 if not any(tokens_align(y, x) for x in t1)]
            if 1 <= len(only1) + len(only2) <= 3:
                for tok in only1 + only2:
                    if tok not in SOFT_TOKENS and tok not in GENERIC_HEAD_NOUNS and len(tok) >= 2:
                        protected.add(tok)
    return protected


def hard_veto_check(
    ca: dict,
    cb: dict,
    block_protected: set[str],
    max_price_ratio: float = 2.0,
    block_pcts: set[str] | None = None,
    allow_default_variants: bool = False,
) -> tuple[bool, float, list[tuple[str, str]], list[str], list[str], str]:
    """Shared hard-veto guard for Layers 2-4 and Layer 5.

    Returns (passed, price_ratio, aligned_pairs, unmatched_a, unmatched_b, veto_reason).
    """
    if ca["in_stock_markets"] & cb["in_stock_markets"]:
        return False, 99.0, [], [], [], "same_market"

    if not variants_compatible(ca["variant"], cb["variant"]):
        return False, 99.0, [], [], [], "variant"

    if not safety_sigs_compatible(ca["raw_sig"], cb["raw_sig"]):
        return False, 99.0, [], [], [], "raw_safety"

    price_ratio = 1.0
    if ca["median_price"] and cb["median_price"]:
        hi = max(ca["median_price"], cb["median_price"])
        lo = min(ca["median_price"], cb["median_price"])
        price_ratio = hi / lo if lo > 0 else 99.0
        if price_ratio > max_price_ratio:
            return False, price_ratio, [], [], [], "price_ratio"

    ta_raw = [t for t in ca["content_tokens"] if t not in SOFT_TOKENS and t != BARE_BRAND_SENTINEL]
    tb_raw = [t for t in cb["content_tokens"] if t not in SOFT_TOKENS and t != BARE_BRAND_SENTINEL]

    # Non-% numeric tokens (e.g. "формула 1" vs "2", "4-8" vs "0-4") are always strict.
    # Percentage tokens stay strict when both sides state a %, when 0% appears, in
    # dairy (fat % is always a variant), when >1 distinct % exists in the block, or
    # when a % is a same-market differentiator; sole non-zero non-dairy label %
    # (e.g. Nutella "13% лешник", Gorsko "3.5%", Tikves "40%") is treated as optional.
    pct_a = [t for t in ta_raw if pct_value(t) is not None]
    pct_b = [t for t in tb_raw if pct_value(t) is not None]
    non_pct_nums_a = sorted(t for t in ta_raw if has_digit(t) and pct_value(t) is None)
    non_pct_nums_b = sorted(t for t in tb_raw if has_digit(t) and pct_value(t) is None)
    if non_pct_nums_a != non_pct_nums_b:
        return False, price_ratio, [], [], [], "numeric"

    pct_vals_a = sorted({pct_value(t) for t in pct_a})
    pct_vals_b = sorted({pct_value(t) for t in pct_b})
    ignore_pct = False
    if pct_vals_a != pct_vals_b:
        if pct_vals_a and pct_vals_b:
            return False, price_ratio, [], [], [], "numeric_pct"
        one_vals = pct_vals_a or pct_vals_b
        one_toks = pct_a or pct_b
        is_dairy = (
            ca["main_category"] == "Млечни производи"
            or cb["main_category"] == "Млечни производи"
        )
        if (
            is_dairy
            or "0.0" in one_vals
            or block_pcts is None
            or len(block_pcts) > 1
            or any(t in block_protected for t in one_toks)
        ):
            return False, price_ratio, [], [], [], "numeric_pct"
        ignore_pct = True

    ta = [t for t in ta_raw if not (ignore_pct and pct_value(t) is not None)]
    tb = [t for t in tb_raw if not (ignore_pct and pct_value(t) is not None)]

    if not ta and not tb:
        return False, price_ratio, [], [], [], "empty"

    # Bare-brand cluster vs named cluster: veto if the named side carries any
    # protected modifier, same-market differentiator, or form word.
    if not ta or not tb:
        other = ta or tb
        for tok in other:
            if tok in PROTECTED_MODIFIERS:
                return False, price_ratio, [], ta, tb, f"protected_mod:{tok}"
            if tok in block_protected:
                return False, price_ratio, [], ta, tb, f"same_mkt_diff:{tok}"
            if tok in ALL_FORM_WORDS:
                return False, price_ratio, [], ta, tb, "form_word"
        return True, price_ratio, [], ta, tb, ""

    forms_a = {t for t in ta if t in ALL_FORM_WORDS}
    forms_b = {t for t in tb if t in ALL_FORM_WORDS}
    if forms_a != forms_b:
        return False, price_ratio, [], [], [], "form_word"

    unmatched_a = list(ta)
    unmatched_b = list(tb)
    aligned_pairs: list[tuple[str, str]] = []

    for tok in list(unmatched_a):
        if tok in unmatched_b:
            aligned_pairs.append((tok, tok))
            unmatched_a.remove(tok)
            unmatched_b.remove(tok)

    for tok in list(unmatched_a):
        hit = next((cand for cand in unmatched_b if tokens_align(tok, cand)), None)
        if hit is not None:
            aligned_pairs.append((tok, hit))
            unmatched_a.remove(tok)
            unmatched_b.remove(hit)

    for tok in unmatched_a + unmatched_b:
        if tok in PROTECTED_MODIFIERS:
            if allow_default_variants and tok in DEFAULT_VARIANT_TOKENS and tok not in block_protected:
                continue
            return False, price_ratio, aligned_pairs, unmatched_a, unmatched_b, f"protected_mod:{tok}"

    if ca["main_category"] == "Топли пијалоци" or cb["main_category"] == "Топли пијалоци":
        if "инстант" in unmatched_a or "инстант" in unmatched_b:
            return False, price_ratio, aligned_pairs, unmatched_a, unmatched_b, "protected_mod:инстант_coffee"

    for tok in unmatched_a + unmatched_b:
        if tok in block_protected:
            return False, price_ratio, aligned_pairs, unmatched_a, unmatched_b, f"same_mkt_diff:{tok}"

    return True, price_ratio, aligned_pairs, unmatched_a, unmatched_b, ""


def score_cluster_pair(
    ca: dict,
    cb: dict,
    idf_map: dict[str, float],
    block_protected: set[str],
    max_price_ratio: float = 2.2,
    block_pcts: set[str] | None = None,
) -> tuple[float, float, int, str]:
    """Compute (idf_sim, price_ratio, aligned_count, veto_reason) for Layers 2-4."""
    passed, price_ratio, aligned_pairs, unmatched_a, unmatched_b, veto = hard_veto_check(
        ca, cb, block_protected, max_price_ratio=max_price_ratio, block_pcts=block_pcts
    )
    if not passed:
        return 0.0, price_ratio, len(aligned_pairs), veto
    if not aligned_pairs:
        return 0.0, price_ratio, 0, "no_overlap"

    non_generic_aligned = sum(
        1 for x, y in aligned_pairs
        if x not in GENERIC_HEAD_NOUNS or y not in GENERIC_HEAD_NOUNS
    )
    if non_generic_aligned == 0 and any(t not in ERP_PLACEHOLDER_TOKENS for t in unmatched_a + unmatched_b):
        return 0.0, price_ratio, len(aligned_pairs), "only_generic_overlap"

    w_match = sum(0.5 * (idf_map.get(x, 2.0) + idf_map.get(y, 2.0)) for x, y in aligned_pairs)
    w_a = sum(idf_map.get(x, 2.0) for x, _ in aligned_pairs) + sum(idf_map.get(x, 2.0) for x in unmatched_a)
    w_b = sum(idf_map.get(y, 2.0) for _, y in aligned_pairs) + sum(idf_map.get(y, 2.0) for y in unmatched_b)
    idf_sim = (2.0 * w_match) / (w_a + w_b) if (w_a + w_b) > 0 else 0.0

    if ca["median_price"] and cb["median_price"]:
        if price_ratio <= 1.15:
            idf_sim = min(1.0, idf_sim + 0.03)
        elif price_ratio >= 1.65:
            idf_sim = max(0.0, idf_sim - 0.05)

    return idf_sim, price_ratio, len(aligned_pairs), ""


def smart_merge_block(
    initial_components: list[list[dict]],
    brand_idf: dict[str, float],
    max_price_ratio: float = 1.80,
    mnn_max_price_ratio: float = 1.40,
) -> tuple[list[list[dict]], list[dict]]:
    """Run Layers 2-4 on initial Layer-1 clusters inside one (manufacturer, base_qty) block."""
    if len(initial_components) < 2:
        return initial_components, []

    clusters = [build_cluster_summary(i, comp) for i, comp in enumerate(initial_components)]

    all_block_markets = set().union(*(c["all_markets"] for c in clusters))
    if len(all_block_markets) < 2 or len(clusters) > 250:
        return initial_components, []

    block_protected = discover_same_market_differentiators(clusters)
    block_pcts = collect_block_pcts(clusters)
    mono_sku, top_cat = is_mono_sku_block(initial_components)

    n_cl = len(clusters)
    df: Counter[str] = Counter()
    for c in clusters:
        for t in set(c["content_tokens"]):
            df[t] += 1
    idf_map: dict[str, float] = {}
    for t, cnt in df.items():
        local_idf = math.log((n_cl + 1.0) / (cnt + 1.0)) + 1.0
        b_idf = brand_idf.get(t, local_idf)
        w = 0.6 * local_idf + 0.4 * b_idf
        if t in GENERIC_HEAD_NOUNS:
            w *= 0.35
        idf_map[t] = w

    prefix_idx: dict[str, list[int]] = defaultdict(list)
    for c in clusters:
        seen_p = {
            SYNONYM_INDEX_CANON.get(t, t)[:3]
            for t in c["content_tokens"]
            if len(t) >= 3 and t not in SOFT_TOKENS
        }
        for p in seen_p:
            prefix_idx[p].append(c["idx"])

    cand_pairs: set[tuple[int, int]] = set()
    for idxs in prefix_idx.values():
        if 2 <= len(idxs) <= 150:
            for i, j in itertools.combinations(idxs, 2):
                cand_pairs.add((min(i, j), max(i, j)))

    hard_pr_cap = max(2.2, max_price_ratio)
    pair_scores: dict[tuple[int, int], tuple[float, float, int, bool]] = {}
    best_per_node_mkt: dict[tuple[int, str], list[tuple[float, int]]] = defaultdict(list)

    for i, j in cand_pairs:
        ca, cb = clusters[i], clusters[j]
        passed, pr, aligned_pairs, ua, ub, veto = hard_veto_check(
            ca, cb, block_protected, max_price_ratio=hard_pr_cap, block_pcts=block_pcts
        )
        if not passed or not aligned_pairs:
            continue
        non_generic_aligned = sum(
            1 for x, y in aligned_pairs
            if x not in GENERIC_HEAD_NOUNS or y not in GENERIC_HEAD_NOUNS
        )
        all_unmatched_erp = bool(ua or ub) and all(t in ERP_PLACEHOLDER_TOKENS for t in ua + ub)
        if non_generic_aligned == 0 and (ua or ub) and not all_unmatched_erp:
            continue
        all_unmatched_generic = all_unmatched_erp or (
            non_generic_aligned >= 1 and all(t in GENERIC_HEAD_NOUNS for t in ua + ub)
        )
        sim, pr, aligned, veto = score_cluster_pair(
            ca, cb, idf_map, block_protected, max_price_ratio=hard_pr_cap, block_pcts=block_pcts
        )
        if veto:
            continue
        if sim >= 0.65 or all_unmatched_generic:
            pair_scores[(i, j)] = (sim, pr, aligned, all_unmatched_generic)
            for m in cb["all_markets"]:
                best_per_node_mkt[(i, m)].append((sim, j))
            for m in ca["all_markets"]:
                best_per_node_mkt[(j, m)].append((sim, i))

    for k in best_per_node_mkt:
        best_per_node_mkt[k].sort(reverse=True)

    qualifying: list[tuple[float, int, int, str, float]] = []
    for (i, j), (sim, pr, aligned, all_unmatched_generic) in pair_scores.items():
        ca, cb = clusters[i], clusters[j]
        min_toks = min(
            len([t for t in ca["content_tokens"] if t not in SOFT_TOKENS]),
            len([t for t in cb["content_tokens"] if t not in SOFT_TOKENS]),
        )

        if sim >= 0.84 and pr <= max_price_ratio and (aligned >= 2 or (aligned == 1 and min_toks == 1 and sim >= 0.92)):
            qualifying.append((sim, i, j, "idf_high", pr))
            continue

        if all_unmatched_generic and pr <= max_price_ratio:
            qualifying.append((max(sim, 0.84), i, j, "generic_diff_only", pr))
            continue

        if (
            sim >= 0.72
            and aligned >= 2
            and pr <= mnn_max_price_ratio
            and is_mutual_nearest_neighbor(i, j, ca, cb, best_per_node_mkt, 0.12)
        ):
            qualifying.append((sim, i, j, "mnn_margin", pr))

    qualifying.sort(key=lambda x: x[0], reverse=True)
    uf = ClusterUnionFind(clusters)
    accepted: list[dict] = []

    def _pair_scores_ok(a_idx: int, b_idx: int) -> bool:
        _, _, _, veto = score_cluster_pair(
            clusters[a_idx], clusters[b_idx], idf_map, block_protected,
            max_price_ratio=hard_pr_cap, block_pcts=block_pcts,
        )
        return not veto

    for sim, i, j, rule, pr in qualifying:
        if uf.try_merge(i, j, _pair_scores_ok):
            accepted.append(merge_record(clusters[i], clusters[j], pr, sim=round(sim, 3), rule=rule))

    # Mono-SKU-per-market Core Grocery strict-subset pass: when every market in a
    # (brand, qty) block stocks at most one SKU, allow a generic/short cluster to
    # merge with a strict superset (e.g. Nutella "крем" + "крем 13% лешник")
    # when both are in-stock priced within 1.35x and pass every hard veto.
    if mono_sku and top_cat in CORE_GROCERY_CATEGORIES:
        mono_pr_cap = min(1.35, max_price_ratio)
        mono_pairs: list[tuple[float, int, int]] = []
        for i, j in cand_pairs:
            if uf.find(i) == uf.find(j):
                continue
            ca, cb = clusters[i], clusters[j]
            if ca["median_price"] is None or cb["median_price"] is None:
                continue
            passed, pr, aligned_pairs, ua, ub, _ = hard_veto_check(
                ca, cb, block_protected, max_price_ratio=mono_pr_cap, block_pcts=block_pcts,
                allow_default_variants=True,
            )
            if not passed or not aligned_pairs or pr > mono_pr_cap:
                continue
            if not ua or not ub:
                extra = ub if not ua else ua
                if 1 <= len(extra) <= 3:
                    mono_pairs.append((pr, i, j))

        mono_pairs.sort()
        for pr, i, j in mono_pairs:
            if uf.try_merge(
                i,
                j,
                lambda a, b: hard_veto_check(
                    clusters[a], clusters[b], block_protected,
                    max_price_ratio=mono_pr_cap, block_pcts=block_pcts,
                    allow_default_variants=True,
                )[0],
            ):
                accepted.append(merge_record(clusters[i], clusters[j], pr, sim=1.0, rule="mono_subset"))

    return uf.components(), accepted


def merge_bare_brand_clusters(
    components: list[list[dict]],
    max_price_ratio: float = 1.40,
    mono_max_price_ratio: float = 1.35,
) -> tuple[list[list[dict]], list[dict]]:
    """Attach bare-brand clusters (e.g. 'НУТЕЛА 400 Г', 'КОКА КОЛА 1.75Л') to their
    unique generic-head counterpart inside the same (manufacturer, base_qty) block.

    Runs after Layers 2-5 so named clusters have already consolidated before
    bare-brand rows look for a unique target.
    """
    if len(components) < 2 or len(components) > 250:
        return components, []

    clusters = [build_cluster_summary(i, comp) for i, comp in enumerate(components)]

    def _is_erp_placeholder(c: dict) -> bool:
        toks = [t for t in c["content_tokens"] if t not in SOFT_TOKENS]
        return bool(toks) and all(t in ERP_PLACEHOLDER_TOKENS for t in toks)

    bare_idxs = [c["idx"] for c in clusters if c["is_bare_brand"] or _is_erp_placeholder(c)]
    if not bare_idxs:
        return components, []

    block_protected = discover_same_market_differentiators(clusters)
    block_pcts = collect_block_pcts(clusters)
    mono_sku, top_cat = is_mono_sku_block(components)
    bare_set = set(bare_idxs)
    non_bare_idxs = [c["idx"] for c in clusters if c["idx"] not in bare_set]

    uf = ClusterUnionFind(clusters)
    accepted: list[dict] = []

    for bi in bare_idxs:
        cbare = clusters[bi]
        cands: list[tuple[float, int, str]] = []

        for j in non_bare_idxs:
            if uf.find(bi) == uf.find(j):
                continue
            cj = clusters[j]
            toks_j = [
                t for t in cj["content_tokens"]
                if t not in SOFT_TOKENS and pct_value(t) is None
            ]
            if not toks_j:
                continue

            if all(t in _BARE_GENERIC_ALLOWED for t in toks_j):
                passed, pr, _, _, _, _ = hard_veto_check(
                    cbare, cj, block_protected, max_price_ratio=max_price_ratio, block_pcts=block_pcts
                )
                if passed and pr <= max_price_ratio:
                    cands.append((pr, j, "bare_generic"))
            elif (
                mono_sku
                and top_cat in CORE_GROCERY_CATEGORIES
                and len(non_bare_idxs) == 1
                and len(toks_j) <= 2
                and any(t in GENERIC_HEAD_NOUNS for t in toks_j)
                and cbare["median_price"] is not None
                and cj["median_price"] is not None
            ):
                passed, pr, _, _, _, _ = hard_veto_check(
                    cbare, cj, block_protected, max_price_ratio=mono_max_price_ratio, block_pcts=block_pcts
                )
                if passed and pr <= mono_max_price_ratio:
                    cands.append((pr, j, "bare_mono"))

        if len({uf.find(j) for _, j, _ in cands}) != 1:
            continue

        pr, j, rule = min(cands)
        pr_cap = mono_max_price_ratio if rule == "bare_mono" else max_price_ratio
        if uf.try_merge(
            bi,
            j,
            lambda a, b: hard_veto_check(
                clusters[a], clusters[b], block_protected,
                max_price_ratio=pr_cap, block_pcts=block_pcts,
            )[0],
        ):
            accepted.append(merge_record(cbare, clusters[j], pr, sim=1.0, rule=rule))

    return uf.components(), accepted
