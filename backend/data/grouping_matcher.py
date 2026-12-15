"""Layers 2-5 cluster matching, hard vetoes, bare-brand merging, and local bge-m3 cache."""

from __future__ import annotations

import itertools
import math
import os
import time
from collections import Counter, defaultdict
from statistics import median
from typing import Callable

import numpy as np
import requests
from psycopg2.extras import execute_values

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
OLLAMA_BASE_URL = os.getenv("OLLAMA_BASE_URL", "http://127.0.0.1:11434").rstrip("/")
OLLAMA_EMBED_MODEL = os.getenv("OLLAMA_EMBED_MODEL", "bge-m3:latest")
OLLAMA_EMBED_BATCH_SIZE = int(os.getenv("OLLAMA_EMBED_BATCH_SIZE", "128"))
DEFAULT_BGE_THRESHOLD = 0.72
DEFAULT_BGE_MARGIN = 0.04
DEFAULT_BGE_MAX_PRICE_RATIO = 1.80
CREATE_CACHE_TABLE_SQL = (
    "CREATE TABLE IF NOT EXISTS public.bge_text_embeddings (text_key text PRIMARY KEY, "
    "embedding vector(1024) NOT NULL, model text NOT NULL DEFAULT 'bge-m3:latest', created_at timestamptz NOT NULL DEFAULT now())"
)


class ClusterUnionFind:
    def __init__(self, clusters: list[dict]) -> None:
        self._clusters = clusters
        self._parent = {c["idx"]: c["idx"] for c in clusters}
        self._members = {c["idx"]: [c["idx"]] for c in clusters}

    def find(self, x: int) -> int:
        while self._parent[x] != x:
            self._parent[x] = self._parent[self._parent[x]]
            x = self._parent[x]
        return x

    def try_merge(self, i: int, j: int, pair_ok: Callable[[int, int], bool]) -> bool:
        ri = self.find(i)
        rj = self.find(j)
        if ri == rj or any(
            not pair_ok(a, b) for a in self._members[ri] for b in self._members[rj]
        ):
            return False
        self._parent[rj] = ri
        self._members[ri].extend(self._members[rj])
        del self._members[rj]
        return True

    def components(self) -> list[list[dict]]:
        return [
            [r for idx in idxs for r in self._clusters[idx]["rows"]]
            for idxs in self._members.values()
        ]


def is_mutual_nearest_neighbor(
    i: int, j: int, ci: dict, cj: dict, best_per_node_mkt: dict, margin_min: float
) -> bool:
    for ma in ci["all_markets"]:
        for mb in cj["all_markets"]:
            if ma != mb:
                la = best_per_node_mkt.get((i, mb), [])
                lb = best_per_node_mkt.get((j, ma), [])
                if (
                    la
                    and lb
                    and la[0][1] == j
                    and lb[0][1] == i
                    and min(
                        la[0][0] - (la[1][0] if len(la) > 1 else 0.0),
                        lb[0][0] - (lb[1][0] if len(lb) > 1 else 0.0),
                    )
                    >= margin_min
                ):
                    return True
    return False


def is_mono_sku_block(components: list[list[dict]]) -> tuple[bool, str | None]:
    all_rows = [r for comp in components for r in comp]
    top_cat = Counter(r.get("main_category") for r in all_rows).most_common(1)[0][0]
    counts = Counter(r["market"] for r in all_rows if r.get("in_stock"))
    return bool(counts) and max(counts.values()) == 1 and len(counts) >= 2, top_cat


def merge_record(ci: dict, cj: dict, pr: float, **extra) -> dict:
    return {
        "pr": round(pr, 2),
        "a_raw": ci["rows"][0].get("name"),
        "b_raw": cj["rows"][0].get("name"),
        "a_mkt": ci["rows"][0].get("market"),
        "b_mkt": cj["rows"][0].get("market"),
        "a_price": ci["median_price"],
        "b_price": cj["median_price"],
        **extra,
    }


def collect_block_pcts(clusters: list[dict]) -> set[str]:
    return {
        pv
        for c in clusters
        for tok in (c.get("content_tokens") or ())
        if (pv := pct_value(tok)) is not None
    }


def build_cluster_summary(idx: int, rows: list[dict]) -> dict:
    prices = [
        r["price"]
        for r in rows
        if r.get("in_stock") and r.get("price") and r["price"] > 0
    ]
    var = {}
    raw_sig = {}
    for r in rows:
        for k, v in (r.get("variant") or {}).items():
            var.setdefault(k, v)
        for k, v in (
            r.get("_raw_sig") or extract_raw_safety_sig(r.get("name"))
        ).items():
            raw_sig.setdefault(k, v)
    rep_key = Counter(r.get("product_name_sorted") or "" for r in rows).most_common(1)[
        0
    ][0]
    is_bare = all(r.get("_bare_brand") for r in rows) or rep_key == BARE_BRAND_SENTINEL
    vero_in_stock = [r for r in rows if r.get("market") == "vero" and r.get("in_stock")]
    has_kratok_rok = bool(vero_in_stock) and all(
        "краток рок" in (r.get("name") or "").lower() for r in vero_in_stock
    )
    return {
        "idx": idx,
        "rows": list(rows),
        "in_stock_markets": {r["market"] for r in rows if r.get("in_stock")},
        "all_markets": {r["market"] for r in rows},
        "median_price": median(prices) if prices else None,
        "variant": var,
        "raw_sig": raw_sig,
        "main_category": Counter(r.get("main_category") for r in rows).most_common(1)[
            0
        ][0],
        "sub_category": Counter(r.get("sub_category") for r in rows).most_common(1)[0][
            0
        ],
        "rep_key": rep_key,
        "content_tokens": []
        if is_bare
        else [t for t in rep_key.split() if t != BARE_BRAND_SENTINEL],
        "is_bare_brand": is_bare,
        "embed_text": (
            rows[0].get("product_name")
            or rows[0].get("product_name_key")
            or rows[0].get("name")
            or ""
        ).strip(),
        "has_kratok_rok": has_kratok_rok,
    }


def discover_same_market_differentiators(clusters: list[dict]) -> set[str]:
    by_market: dict[str, list[dict]] = defaultdict(list)
    for cl in clusters:
        for mkt in cl["in_stock_markets"]:
            by_market[mkt].append(cl)
    protected: set[str] = set()
    for mkt, mkt_clusters in by_market.items():
        if 2 <= len(mkt_clusters) <= 80:
            for c1, c2 in itertools.combinations(mkt_clusters, 2):
                t1 = c1["content_tokens"]
                t2 = c2["content_tokens"]
                if (
                    (mkt == "vero" and (c1["has_kratok_rok"] or c2["has_kratok_rok"]))
                    or not t1
                    or not t2
                    or not any(tokens_align(x, y) for x in t1 for y in t2)
                ):
                    continue
                diff = [x for x in t1 if not any(tokens_align(x, y) for y in t2)] + [
                    y for y in t2 if not any(tokens_align(y, x) for x in t1)
                ]
                if 1 <= len(diff) <= 3:
                    protected.update(
                        t
                        for t in diff
                        if t not in SOFT_TOKENS
                        and t not in GENERIC_HEAD_NOUNS
                        and len(t) >= 2
                    )
    return protected


def _block_context(components: list[list[dict]]):
    clusters = [build_cluster_summary(i, comp) for i, comp in enumerate(components)]
    return (
        clusters,
        discover_same_market_differentiators(clusters),
        collect_block_pcts(clusters),
    )


def _index_mkt_neighbors(
    best: dict,
    i: int,
    j: int,
    ci: dict,
    cj: dict,
    score: float,
    diff_only: bool = False,
) -> None:
    for m in cj["all_markets"] - ci["all_markets"] if diff_only else cj["all_markets"]:
        best[(i, m)].append((score, j))
    for m in ci["all_markets"] - cj["all_markets"] if diff_only else ci["all_markets"]:
        best[(j, m)].append((score, i))


def hard_veto_check(
    ca: dict,
    cb: dict,
    block_protected: set[str],
    max_price_ratio: float = 2.0,
    block_pcts: set[str] | None = None,
    allow_default_variants: bool = False,
) -> tuple[bool, float, list[tuple[str, str]], list[str], list[str], str]:
    if ca["in_stock_markets"] & cb["in_stock_markets"]:
        return False, 99.0, [], [], [], "same_market"
    if not variants_compatible(ca["variant"], cb["variant"]):
        return False, 99.0, [], [], [], "variant"
    if not safety_sigs_compatible(ca["raw_sig"], cb["raw_sig"]):
        return False, 99.0, [], [], [], "raw_safety"
    pr = 1.0
    if ca["median_price"] and cb["median_price"]:
        hi = max(ca["median_price"], cb["median_price"])
        lo = min(ca["median_price"], cb["median_price"])
        if (pr := hi / lo if lo > 0 else 99.0) > max_price_ratio:
            return False, pr, [], [], [], "price_ratio"
    ta_raw = [
        t
        for t in ca["content_tokens"]
        if t not in SOFT_TOKENS and t != BARE_BRAND_SENTINEL
    ]
    tb_raw = [
        t
        for t in cb["content_tokens"]
        if t not in SOFT_TOKENS and t != BARE_BRAND_SENTINEL
    ]
    if sorted(t for t in ta_raw if has_digit(t) and pct_value(t) is None) != sorted(
        t for t in tb_raw if has_digit(t) and pct_value(t) is None
    ):
        return False, pr, [], [], [], "numeric"
    pct_a = [t for t in ta_raw if pct_value(t) is not None]
    pct_b = [t for t in tb_raw if pct_value(t) is not None]
    pct_va = sorted({pct_value(t) for t in pct_a})
    pct_vb = sorted({pct_value(t) for t in pct_b})
    ignore_pct = False
    if pct_va != pct_vb:
        if (
            pct_va
            and pct_vb
            or "Млечни производи" in (ca["main_category"], cb["main_category"])
            or "0.0" in (pct_va or pct_vb)
            or block_pcts is None
            or len(block_pcts) > 1
            or any(t in block_protected for t in (pct_a or pct_b))
        ):
            return False, pr, [], [], [], "numeric_pct"
        ignore_pct = True
    ta = [t for t in ta_raw if not (ignore_pct and pct_value(t) is not None)]
    tb = [t for t in tb_raw if not (ignore_pct and pct_value(t) is not None)]
    if not ta and not tb:
        return False, pr, [], [], [], "empty"
    if not ta or not tb:
        other = ta or tb
        veto = (
            next(
                (f"protected_mod:{t}" for t in other if t in PROTECTED_MODIFIERS), None
            )
            or next((f"same_mkt_diff:{t}" for t in other if t in block_protected), None)
            or ("form_word" if any(t in ALL_FORM_WORDS for t in other) else "")
        )
        return not veto, pr, [], ta, tb, veto
    if {t for t in ta if t in ALL_FORM_WORDS} != {t for t in tb if t in ALL_FORM_WORDS}:
        return False, pr, [], [], [], "form_word"
    ua = list(ta)
    ub = list(tb)
    aligned = []
    for tok in list(ua):
        if tok in ub:
            aligned.append((tok, tok))
            ua.remove(tok)
            ub.remove(tok)
    for tok in list(ua):
        if (hit := next((c for c in ub if tokens_align(tok, c)), None)) is not None:
            aligned.append((tok, hit))
            ua.remove(tok)
            ub.remove(hit)
    unmatched = ua + ub
    veto = (
        next(
            (
                f"protected_mod:{t}"
                for t in unmatched
                if t in PROTECTED_MODIFIERS
                and not (
                    allow_default_variants
                    and t in DEFAULT_VARIANT_TOKENS
                    and t not in block_protected
                )
            ),
            None,
        )
        or (
            "protected_mod:инстант_coffee"
            if "Топли пијалоци" in (ca["main_category"], cb["main_category"])
            and "инстант" in unmatched
            else None
        )
        or next((f"same_mkt_diff:{t}" for t in unmatched if t in block_protected), None)
        or ""
    )
    return not veto, pr, aligned, ua, ub, veto


def score_cluster_pair(
    ca: dict,
    cb: dict,
    idf_map: dict[str, float],
    block_protected: set[str],
    max_price_ratio: float = 2.2,
    block_pcts: set[str] | None = None,
) -> tuple[float, float, int, str]:
    passed, pr, aligned, ua, ub, veto = hard_veto_check(
        ca, cb, block_protected, max_price_ratio=max_price_ratio, block_pcts=block_pcts
    )
    if not passed:
        return 0.0, pr, len(aligned), veto
    if not aligned:
        return 0.0, pr, 0, "no_overlap"
    if not any(
        x not in GENERIC_HEAD_NOUNS or y not in GENERIC_HEAD_NOUNS for x, y in aligned
    ) and any(t not in ERP_PLACEHOLDER_TOKENS for t in ua + ub):
        return 0.0, pr, len(aligned), "only_generic_overlap"
    w_match = sum(0.5 * (idf_map.get(x, 2.0) + idf_map.get(y, 2.0)) for x, y in aligned)
    w_tot = (
        sum(idf_map.get(x, 2.0) for x, _ in aligned)
        + sum(idf_map.get(x, 2.0) for x in ua)
        + sum(idf_map.get(y, 2.0) for _, y in aligned)
        + sum(idf_map.get(y, 2.0) for y in ub)
    )
    sim = (2.0 * w_match) / w_tot if w_tot > 0 else 0.0
    if ca["median_price"] and cb["median_price"]:
        sim = (
            min(1.0, sim + 0.03)
            if pr <= 1.15
            else (max(0.0, sim - 0.05) if pr >= 1.65 else sim)
        )
    return sim, pr, len(aligned), ""


def smart_merge_block(
    initial_components: list[list[dict]],
    brand_idf: dict[str, float],
    max_price_ratio: float = 1.80,
    mnn_max_price_ratio: float = 1.40,
) -> tuple[list[list[dict]], list[dict]]:
    if not 2 <= len(initial_components) <= 250:
        return initial_components, []
    clusters, block_protected, block_pcts = _block_context(initial_components)
    if len(set().union(*(c["all_markets"] for c in clusters))) < 2:
        return initial_components, []
    mono_sku, top_cat = is_mono_sku_block(initial_components)
    n_cl = len(clusters)
    df = Counter(t for c in clusters for t in set(c["content_tokens"]))
    idf_map = {
        t: (
            0.6 * (loc := math.log((n_cl + 1.0) / (cnt + 1.0)) + 1.0)
            + 0.4 * brand_idf.get(t, loc)
        )
        * (0.35 if t in GENERIC_HEAD_NOUNS else 1.0)
        for t, cnt in df.items()
    }
    prefix_idx: dict[str, list[int]] = defaultdict(list)
    for c in clusters:
        for p in {
            SYNONYM_INDEX_CANON.get(t, t)[:3]
            for t in c["content_tokens"]
            if len(t) >= 3 and t not in SOFT_TOKENS
        }:
            prefix_idx[p].append(c["idx"])
    cand_pairs = {
        (min(i, j), max(i, j))
        for idxs in prefix_idx.values()
        if 2 <= len(idxs) <= 150
        for i, j in itertools.combinations(idxs, 2)
    }

    hard_pr_cap = max(2.2, max_price_ratio)
    pair_scores = {}
    best_mkt = defaultdict(list)
    for i, j in cand_pairs:
        ca = clusters[i]
        cb = clusters[j]
        passed, _, aligned_pairs, ua, ub, _ = hard_veto_check(
            ca, cb, block_protected, max_price_ratio=hard_pr_cap, block_pcts=block_pcts
        )
        if not passed or not aligned_pairs:
            continue
        non_generic_aligned = sum(
            1
            for x, y in aligned_pairs
            if x not in GENERIC_HEAD_NOUNS or y not in GENERIC_HEAD_NOUNS
        )
        all_unmatched_erp = bool(ua or ub) and all(
            t in ERP_PLACEHOLDER_TOKENS for t in ua + ub
        )
        if non_generic_aligned == 0 and (ua or ub) and not all_unmatched_erp:
            continue
        all_unmatched_generic = all_unmatched_erp or (
            non_generic_aligned >= 1 and all(t in GENERIC_HEAD_NOUNS for t in ua + ub)
        )
        sim, pr, aligned, veto = score_cluster_pair(
            ca,
            cb,
            idf_map,
            block_protected,
            max_price_ratio=hard_pr_cap,
            block_pcts=block_pcts,
        )
        if not veto and (sim >= 0.65 or all_unmatched_generic):
            pair_scores[(i, j)] = (sim, pr, aligned, all_unmatched_generic)
            _index_mkt_neighbors(best_mkt, i, j, ca, cb, sim)
    for lst in best_mkt.values():
        lst.sort(reverse=True)
    qualifying = []
    for (i, j), (sim, pr, aligned, all_unmatched_generic) in pair_scores.items():
        ca = clusters[i]
        cb = clusters[j]
        min_toks = min(
            sum(t not in SOFT_TOKENS for t in ca["content_tokens"]),
            sum(t not in SOFT_TOKENS for t in cb["content_tokens"]),
        )
        if (
            sim >= 0.84
            and pr <= max_price_ratio
            and (aligned >= 2 or (aligned == 1 and min_toks == 1 and sim >= 0.92))
        ):
            qualifying.append((sim, i, j, "idf_high", pr))
        elif all_unmatched_generic and pr <= max_price_ratio:
            qualifying.append((max(sim, 0.84), i, j, "generic_diff_only", pr))
        elif (
            sim >= 0.72
            and aligned >= 2
            and pr <= mnn_max_price_ratio
            and is_mutual_nearest_neighbor(i, j, ca, cb, best_mkt, 0.12)
        ):
            qualifying.append((sim, i, j, "mnn_margin", pr))
    uf = ClusterUnionFind(clusters)
    accepted = []
    for sim, i, j, rule, pr in sorted(qualifying, key=lambda x: x[0], reverse=True):
        if uf.try_merge(
            i,
            j,
            lambda a, b: (
                not score_cluster_pair(
                    clusters[a],
                    clusters[b],
                    idf_map,
                    block_protected,
                    max_price_ratio=hard_pr_cap,
                    block_pcts=block_pcts,
                )[3]
            ),
        ):
            accepted.append(
                merge_record(clusters[i], clusters[j], pr, sim=round(sim, 3), rule=rule)
            )
    if mono_sku and top_cat in CORE_GROCERY_CATEGORIES:
        mono_pr_cap = min(1.35, max_price_ratio)
        mono_pairs = []
        for i, j in cand_pairs:
            if (
                uf.find(i) != uf.find(j)
                and clusters[i]["median_price"] is not None
                and clusters[j]["median_price"] is not None
            ):
                passed, pr, aligned_pairs, ua, ub, _ = hard_veto_check(
                    clusters[i],
                    clusters[j],
                    block_protected,
                    max_price_ratio=mono_pr_cap,
                    block_pcts=block_pcts,
                    allow_default_variants=True,
                )
                if (
                    passed
                    and aligned_pairs
                    and pr <= mono_pr_cap
                    and (not ua or not ub)
                    and 1 <= len(ub if not ua else ua) <= 3
                ):
                    mono_pairs.append((pr, i, j))
        for pr, i, j in sorted(mono_pairs):
            if uf.try_merge(
                i,
                j,
                lambda a, b: hard_veto_check(
                    clusters[a],
                    clusters[b],
                    block_protected,
                    max_price_ratio=mono_pr_cap,
                    block_pcts=block_pcts,
                    allow_default_variants=True,
                )[0],
            ):
                accepted.append(
                    merge_record(
                        clusters[i], clusters[j], pr, sim=1.0, rule="mono_subset"
                    )
                )
    return uf.components(), accepted


def merge_bare_brand_clusters(
    components: list[list[dict]],
    max_price_ratio: float = 1.40,
    mono_max_price_ratio: float = 1.35,
) -> tuple[list[list[dict]], list[dict]]:
    if not 2 <= len(components) <= 250:
        return components, []
    clusters, block_protected, block_pcts = _block_context(components)
    bare_idxs = [
        c["idx"]
        for c in clusters
        if c["is_bare_brand"]
        or (
            (toks := [t for t in c["content_tokens"] if t not in SOFT_TOKENS])
            and all(t in ERP_PLACEHOLDER_TOKENS for t in toks)
        )
    ]
    if not bare_idxs:
        return components, []
    mono_sku, top_cat = is_mono_sku_block(components)
    bare_set = set(bare_idxs)
    non_bare_idxs = [c["idx"] for c in clusters if c["idx"] not in bare_set]
    uf = ClusterUnionFind(clusters)
    accepted = []
    for bi in bare_idxs:
        cbare = clusters[bi]
        cands = []
        for j in non_bare_idxs:
            if uf.find(bi) == uf.find(j):
                continue
            cj = clusters[j]
            toks_j = [
                t
                for t in cj["content_tokens"]
                if t not in SOFT_TOKENS and pct_value(t) is None
            ]
            if not toks_j:
                continue
            if all(t in _BARE_GENERIC_ALLOWED for t in toks_j):
                cap = max_price_ratio
                rule = "bare_generic"
            elif (
                mono_sku
                and top_cat in CORE_GROCERY_CATEGORIES
                and len(non_bare_idxs) == 1
                and len(toks_j) <= 2
                and any(t in GENERIC_HEAD_NOUNS for t in toks_j)
                and cbare["median_price"] is not None
                and cj["median_price"] is not None
            ):
                cap = mono_max_price_ratio
                rule = "bare_mono"
            else:
                continue
            passed, pr, _, _, _, _ = hard_veto_check(
                cbare, cj, block_protected, max_price_ratio=cap, block_pcts=block_pcts
            )
            if passed and pr <= cap:
                cands.append((pr, j, rule, cap))
        if len({uf.find(j) for _, j, _, _ in cands}) == 1:
            pr, j, rule, cap = min(cands)
            if uf.try_merge(
                bi,
                j,
                lambda a, b: hard_veto_check(
                    clusters[a],
                    clusters[b],
                    block_protected,
                    max_price_ratio=cap,
                    block_pcts=block_pcts,
                )[0],
            ):
                accepted.append(
                    merge_record(cbare, clusters[j], pr, sim=1.0, rule=rule)
                )
    return uf.components(), accepted


def parse_pgvector(val) -> np.ndarray | None:
    if val is None:
        return None
    arr = (
        np.asarray(val, dtype=np.float32)
        if isinstance(val, (list, tuple))
        else (
            np.fromstring(s[1:-1], sep=",", dtype=np.float32)
            if (s := str(val).strip()) and s[0] == "["
            else np.empty(0, dtype=np.float32)
        )
    )
    n = np.linalg.norm(arr) if arr.size else 0.0
    return arr / n if n > 0 else None


def is_ollama_available(
    model: str = OLLAMA_EMBED_MODEL,
    base_url: str = OLLAMA_BASE_URL,
    timeout: float = 3.0,
) -> bool:
    try:
        resp = requests.get(f"{base_url}/api/tags", timeout=timeout)
        names = (
            {m.get("name", "") for m in resp.json().get("models", [])}
            if resp.status_code == 200
            else set()
        )
        base = model.split(":")[0]
        return model in names or any(
            n == base or n.startswith(f"{base}:") for n in names
        )
    except requests.RequestException:
        return False


def embed_texts_ollama(
    texts: list[str],
    model: str = OLLAMA_EMBED_MODEL,
    batch_size: int = OLLAMA_EMBED_BATCH_SIZE,
    base_url: str = OLLAMA_BASE_URL,
) -> np.ndarray:
    if not texts:
        return np.empty((0, 1024), dtype=np.float32)
    session = requests.Session()
    url = f"{base_url}/api/embed"
    chunks = []
    started = time.perf_counter()
    total = len(texts)
    for i in range(0, total, batch_size):
        resp = session.post(
            url,
            json={"model": model, "input": texts[i : i + batch_size], "truncate": True},
            timeout=300,
        )
        resp.raise_for_status()
        embs = np.asarray(resp.json()["embeddings"], dtype=np.float32)
        norms = np.linalg.norm(embs, axis=1, keepdims=True)
        chunks.append(embs / np.where(norms == 0, 1.0, norms))
        done = min(i + batch_size, total)
        if total >= 2000 and (done == total or (i // batch_size) % 20 == 19):
            print(
                f"  [bge-m3] embedded {done:,}/{total:,} ({done / max(1e-6, time.perf_counter() - started):.1f} str/s)",
                flush=True,
            )
    return np.vstack(chunks)


def fetch_or_compute_embeddings(
    conn,
    texts: list[str],
    model: str = OLLAMA_EMBED_MODEL,
    write_cache: bool = True,
    base_url: str = OLLAMA_BASE_URL,
) -> dict[str, np.ndarray]:
    unique_texts = sorted({t for t in texts if t})
    if not unique_texts:
        return {}
    vectors: dict[str, np.ndarray] = {}
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass('public.bge_text_embeddings')")
        table_exists = cur.fetchone()[0] is not None
        if table_exists:
            for i in range(0, len(unique_texts), 5000):
                cur.execute(
                    "SELECT text_key, embedding::text FROM public.bge_text_embeddings WHERE text_key = ANY(%s)",
                    (unique_texts[i : i + 5000],),
                )
                for k, emb in cur.fetchall():
                    if (vec := parse_pgvector(emb)) is not None:
                        vectors[k] = vec
    missing = [t for t in unique_texts if t not in vectors]
    print(
        f"bge-m3 cache: {len(vectors):,} hit | {len(missing):,} missing (of {len(unique_texts):,} unique texts)"
    )
    if not missing or not is_ollama_available(model=model, base_url=base_url):
        if missing:
            print(
                f"  [bge-m3] Ollama ({base_url}) unavailable or '{model}' not pulled; using cached vectors only."
            )
        return vectors
    t0 = time.perf_counter()
    new_vecs = embed_texts_ollama(missing, model=model, base_url=base_url)
    elapsed = time.perf_counter() - t0
    print(
        f"  [bge-m3] computed {len(missing):,} vectors in {elapsed:.1f}s ({len(missing) / max(elapsed, 1e-6):.1f} str/s)"
    )
    vectors.update(zip(missing, new_vecs))
    if write_cache:
        with conn.cursor() as cur:
            if not table_exists:
                cur.execute(CREATE_CACHE_TABLE_SQL)
            payload = [
                (k, "[" + ",".join(f"{float(x):.6f}" for x in v) + "]", model)
                for k, v in zip(missing, new_vecs)
            ]
            execute_values(
                cur,
                "INSERT INTO public.bge_text_embeddings (text_key, embedding, model) VALUES %s ON CONFLICT (text_key) DO NOTHING",
                payload,
                template="(%s, %s::vector, %s)",
                page_size=500,
            )
        conn.commit()
        print(
            f"  [bge-m3] cached {len(missing):,} new vectors into public.bge_text_embeddings"
        )
    return vectors


def layer5_merge_block(
    components: list[list[dict]],
    vec_lookup: dict[str, np.ndarray],
    cos_thresh: float = DEFAULT_BGE_THRESHOLD,
    margin_min: float = DEFAULT_BGE_MARGIN,
    max_price_ratio: float = DEFAULT_BGE_MAX_PRICE_RATIO,
) -> tuple[list[list[dict]], list[dict]]:
    if (
        not 2 <= len(components) <= 250
        or Counter(
            r.get("main_category") for comp in components for r in comp
        ).most_common(1)[0][0]
        not in CORE_GROCERY_CATEGORIES
    ):
        return components, []
    clusters, block_protected, block_pcts = _block_context(components)
    emb_indices = [c["idx"] for c in clusters if c["embed_text"] in vec_lookup]
    if (
        len(emb_indices) < 2
        or len(set().union(*(clusters[i]["all_markets"] for i in emb_indices))) < 2
    ):
        return components, []
    xsub_al = max(cos_thresh, 0.75)
    xsub_no = max(cos_thresh, 0.80)
    xsub_pr = min(max_price_ratio, 1.50)

    def _xsub_allowed(
        ca: dict, cb: dict, cos_val: float | None, pr_val: float, aligned_pairs: list
    ) -> bool:
        if ca["sub_category"] == cb["sub_category"]:
            return True
        if {ca["sub_category"], cb["sub_category"]} == {"Кафе", "Какао"}:
            return False
        return (
            ((cos_val is None or cos_val >= xsub_al) and pr_val <= xsub_pr)
            if aligned_pairs
            else (
                (cos_val is None or cos_val >= xsub_no) and pr_val <= min(1.40, xsub_pr)
            )
        )

    mat = np.stack([vec_lookup[clusters[i]["embed_text"]] for i in emb_indices])
    sim_mat = mat @ mat.T
    best_mkt = defaultdict(list)
    cand_edges = []
    for a_pos, i in enumerate(emb_indices):
        ci = clusters[i]
        for b_pos in range(a_pos + 1, len(emb_indices)):
            j = emb_indices[b_pos]
            cj = clusters[emb_indices[b_pos]]
            if (
                ci["is_bare_brand"]
                or cj["is_bare_brand"]
                or (cos := float(sim_mat[a_pos, b_pos])) < 0.55
            ):
                continue
            _index_mkt_neighbors(best_mkt, i, j, ci, cj, cos, diff_only=True)
            if cos >= cos_thresh:
                pr_cap = (
                    max_price_ratio
                    if ci["sub_category"] == cj["sub_category"]
                    else xsub_pr
                )
                passed, pr, aligned_pairs, _, _, _ = hard_veto_check(
                    ci,
                    cj,
                    block_protected,
                    max_price_ratio=pr_cap,
                    block_pcts=block_pcts,
                )
                if (
                    passed
                    and pr <= pr_cap
                    and _xsub_allowed(ci, cj, cos, pr, aligned_pairs)
                ):
                    cand_edges.append((cos, i, j, pr))
    for lst in best_mkt.values():
        lst.sort(reverse=True)
    uf = ClusterUnionFind(clusters)
    accepted = []

    def _pair_ok(a_idx: int, b_idx: int) -> bool:
        ca = clusters[a_idx]
        cb = clusters[b_idx]
        pr_cap = (
            max_price_ratio if ca["sub_category"] == cb["sub_category"] else xsub_pr
        )
        passed, pr_m, aligned_pairs, _, _, _ = hard_veto_check(
            ca, cb, block_protected, max_price_ratio=pr_cap, block_pcts=block_pcts
        )
        return passed and _xsub_allowed(ca, cb, None, pr_m, aligned_pairs)

    for cos, i, j, pr in sorted(
        [
            (cos, i, j, pr)
            for cos, i, j, pr in cand_edges
            if is_mutual_nearest_neighbor(
                i, j, clusters[i], clusters[j], best_mkt, margin_min
            )
        ],
        key=lambda x: x[0],
        reverse=True,
    ):
        if uf.try_merge(i, j, _pair_ok):
            accepted.append(
                merge_record(
                    clusters[i],
                    clusters[j],
                    pr,
                    cos=round(cos, 3),
                    sub_cat=clusters[i]["sub_category"],
                )
            )
    return uf.components(), accepted
