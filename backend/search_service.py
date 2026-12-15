"""Dual-script tokenized product search and live autocomplete query engine."""

from __future__ import annotations
import re

from backend.catalog_queries import build_listing_filters
from backend.data.constants import CATEGORIES
from backend.data.text_utils import (
    extract_search_quantity,
    to_search_latin,
    tokenize_search_query,
)

SEARCH_WORD_SIMILARITY_THRESHOLD = 0.45
SEARCH_MAX_RESULTS = 500
QTY_TOLERANCE_RATIO = 0.05

_CATEGORY_INDEX: list[dict] = [
    {
        "main_category": mc,
        "sub_category": sc,
        "label_latin": to_search_latin(sc or mc),
        "words": to_search_latin(sc or mc).split(),
    }
    for mc, subs in CATEGORIES.items()
    for sc in (None, *subs)
]


def _escape_like(value: str) -> str:
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _qty_range_bounds(qty: dict) -> tuple[str, float, float]:
    return (
        qty["qty_kind"],
        qty["base_qty"] * (1.0 - QTY_TOLERANCE_RATIO),
        qty["base_qty"] * (1.0 + QTY_TOLERANCE_RATIO),
    )


def _tok_variants(tok: dict) -> list[str]:
    return [tok["lat"], tok["lat_alt"]] if tok["lat_alt"] else [tok["lat"]]


def _or_variants(template: str, values: list[str]) -> tuple[str, list[str]]:
    return (
        (template, values)
        if len(values) == 1
        else ("(" + " OR ".join(template for _ in values) + ")", values)
    )


def _build_token_match_clauses(
    tokens: list[dict], *, fuzzy: bool = False
) -> tuple[list[str], list]:
    clauses = []
    params = []
    for tok in tokens:
        lat = tok["lat"]
        lat_alt = tok["lat_alt"]
        cyr = tok["cyr"]
        variants = _tok_variants(tok)
        if fuzzy and len(lat) >= 4:
            c, p = _or_variants("%s <%% gp.search_latin", variants)
            clauses.append(c)
            params.extend(p)
        elif len(lat) <= 2:
            pats = (
                [rf"\y{re.escape(v)}" for v in variants]
                if (lat.isalpha() and len(lat) == 2)
                else [rf"\y{re.escape(lat)}\y"]
            )
            c, p = _or_variants("gp.search_latin ~ %s", pats)
            clauses.append(c)
            params.extend(p)
        else:
            parts = ["gp.search_latin LIKE %s"]
            params.append(f"%{_escape_like(lat)}%")
            if lat_alt:
                parts.append("gp.search_latin LIKE %s")
                params.append(f"%{_escape_like(lat_alt)}%")
            if tok["has_cyr"] and len(cyr) >= 3:
                parts.append("gp.search_text LIKE %s")
                params.append(f"%{_escape_like(cyr)}%")
            clauses.append("(" + " OR ".join(parts) + ")")
    return clauses, params


def _build_relevance_score_sql(tokens: list[dict]) -> tuple[str, list]:
    if not tokens:
        return "(0.15 * LEAST(gp.market_count, 10))", []

    terms = []
    params = []
    q_lat = " ".join(t["lat"] for t in tokens)
    q_lat_alt = " ".join((t["lat_alt"] or t["lat"]) for t in tokens)
    q_cyr = " ".join(t["cyr"] for t in tokens if t["cyr"])
    like_prefix = f"{_escape_like(q_lat)}%"

    terms.append(
        "(CASE WHEN public.mk_to_search_latin(COALESCE(gp.product_name, '')) = %s OR gp.manufacturer_latin = %s THEN 2.5 ELSE 0.0 END)"
    )
    params.extend([q_lat, q_lat])
    terms.append(
        "(CASE WHEN gp.group_name_latin LIKE %s OR gp.manufacturer_latin LIKE %s THEN 1.1 ELSE 0.0 END)"
    )
    params.extend([like_prefix, like_prefix])

    long_tokens = [t for t in tokens if len(t["lat"]) >= 3]
    if long_tokens:
        sub_ex = " OR ".join("gp.sub_category_latin ~ %s" for _ in long_tokens)
        sub_pr = " OR ".join("gp.sub_category_latin ~ %s" for _ in long_tokens)
        terms.append(
            f"(CASE WHEN ({sub_ex}) THEN 3.0 WHEN ({sub_pr}) THEN 1.6 ELSE 0.0 END)"
        )
        params.extend(rf"\y{re.escape(t['lat'])}\y" for t in long_tokens)
        params.extend(rf"\y{re.escape(t['lat'])}" for t in long_tokens)

    w_ex = round(1.8 / len(tokens), 4)
    w_pr = round(0.9 / len(tokens), 4)
    for tok in tokens:
        variants = _tok_variants(tok)
        ex_pats = [rf"\y{re.escape(v)}\y" for v in variants]
        pr_pats = [rf"\y{re.escape(v)}" for v in variants]
        ex_cond = " OR ".join(
            "gp.group_name_latin ~ %s OR gp.manufacturer_latin ~ %s" for _ in variants
        )
        pr_cond = " OR ".join("gp.group_name_latin ~ %s" for _ in variants)
        terms.append(
            f"(CASE WHEN {ex_cond} THEN {w_ex} WHEN {pr_cond} THEN {w_pr} ELSE 0.0 END)"
        )
        for pat in ex_pats:
            params.extend([pat, pat])
        params.extend(pr_pats)
        if len(tok["lat"]) >= 3:
            mfr_ex = " OR ".join("gp.manufacturer_latin ~ %s" for _ in variants)
            mfr_pr = " OR ".join("gp.manufacturer_latin ~ %s" for _ in variants)
            terms.append(
                f"(CASE WHEN {mfr_ex} THEN 1.0 WHEN {mfr_pr} THEN 0.4 ELSE 0.0 END)"
            )
            params.extend(ex_pats + pr_pats)

    if not any(t["lat"] == "za" for t in tokens):
        for tok in long_tokens:
            terms.append(
                "(CASE WHEN gp.group_name_latin LIKE %s THEN -1.5 ELSE 0.0 END)"
            )
            params.append(f"% za {_escape_like(tok['lat'])}%")
    if any(t["has_cyr"] for t in tokens) and len(q_cyr) >= 2:
        terms.append("(CASE WHEN gp.search_text LIKE %s THEN 0.5 ELSE 0.0 END)")
        params.append(f"%{_escape_like(q_cyr)}%")
    if q_lat_alt != q_lat:
        terms.append(
            "(0.8 * GREATEST(word_similarity(%s, gp.search_latin), word_similarity(%s, gp.search_latin)))"
        )
        params.extend([q_lat, q_lat_alt])
    else:
        terms.append("(0.8 * word_similarity(%s, gp.search_latin))")
        params.append(q_lat)
    terms.append("(0.15 * LEAST(gp.market_count, 10))")
    return "(" + " + ".join(terms) + ")", params


def _build_search_core(
    tokens: list[dict],
    qty: dict | None,
    *,
    fuzzy: bool = False,
    markets: list[str] | None = None,
    on_sale: bool = False,
) -> tuple[str, list, str, list, str, list, bool]:
    """Shared WHERE, relevance score, and quantity-preference SQL builder for search & suggest."""
    base_clauses = []
    base_params = []
    if tokens:
        base_clauses, base_params = _build_token_match_clauses(tokens, fuzzy=fuzzy)
    elif qty is not None:
        qk, lo, hi = _qty_range_bounds(qty)
        base_clauses.append("gp.qty_kind = %s AND gp.base_qty BETWEEN %s AND %s")
        base_params.extend([qk, lo, hi])

    where_sql, filter_params = build_listing_filters(
        base_clauses, base_params, markets=markets or [], on_sale=on_sale
    )
    where_clause = f"WHERE {where_sql}" if where_sql else ""
    score_sql, score_params = _build_relevance_score_sql(tokens)
    has_qty_pref = bool(qty is not None and tokens)
    if has_qty_pref:
        qk, lo, hi = _qty_range_bounds(qty)
        qty_match_sql = (
            "COALESCE(gp.qty_kind = %s AND gp.base_qty BETWEEN %s AND %s, false)"
        )
        qty_match_params = [qk, lo, hi]
    else:
        qty_match_sql = "false"
        qty_match_params = []
    return (
        where_clause,
        filter_params,
        score_sql,
        score_params,
        qty_match_sql,
        qty_match_params,
        has_qty_pref,
    )


def _execute_search_query(
    cur,
    *,
    tokens: list[dict],
    qty: dict | None,
    active_markets: list[str],
    only_on_sale: bool,
    order_by_sql: str,
    per_page_value: int,
    offset: int,
    fuzzy: bool = False,
) -> dict:
    wc, fp, ss, sp, qms, qmp, hqp = _build_search_core(
        tokens, qty, fuzzy=fuzzy, markets=active_markets, on_sale=only_on_sale
    )
    sql = (
        f"WITH text_matched AS MATERIALIZED ("
        f"SELECT gp.group_id, gp.group_name, gp.main_category, gp.sub_category, gp.min_price, gp.max_discount_pct, "
        f"gp.max_discount_amount, gp.market_count, gp.products, ({ss})::double precision AS similarity, ({qms}) AS qty_matched "
        f"FROM grouped_products gp {wc} ORDER BY qty_matched DESC, similarity DESC, gp.market_count DESC, gp.group_name ASC LIMIT %s"
        f"), qty_stats AS ("
        f"SELECT COALESCE(bool_or(qty_matched), false) AS has_qty_match, count(*)::int AS text_total FROM text_matched"
        f"), filtered AS MATERIALIZED ("
        f"SELECT tm.* FROM text_matched tm, qty_stats qs WHERE (NOT %s) OR (NOT qs.has_qty_match) OR tm.qty_matched"
        f") SELECT (SELECT count(*)::int FROM filtered) AS total, "
        f"(SELECT (%s AND qs.text_total > 0 AND NOT qs.has_qty_match) FROM qty_stats qs) AS quantity_fallback, "
        f"COALESCE((SELECT json_agg(row_to_json(p)) FROM ("
        f"SELECT group_id, group_name, main_category, sub_category, similarity, products FROM filtered ORDER BY {order_by_sql} LIMIT %s OFFSET %s"
        f") p), '[]'::json) AS data"
    )
    cur.execute(
        sql, [*sp, *qmp, *fp, SEARCH_MAX_RESULTS, hqp, hqp, per_page_value, offset]
    )
    return cur.fetchone()


def run_product_search(
    cur,
    *,
    query: str,
    page: int,
    per_page: int,
    markets: list[str],
    on_sale: bool,
    order_by_sql: str,
) -> dict:
    """Execute dual-script product search with quantity preference and typo fallback."""
    text_part, qty = extract_search_quantity(query)
    tokens = tokenize_search_query(text_part)
    offset = per_page * (page - 1)
    if (not tokens and qty is None) or (
        qty is None and all(len(t["lat"]) < 2 for t in tokens)
    ):
        return {
            "total": 0,
            "page": page,
            "per_page": per_page,
            "quantity_requested": None,
            "quantity_fallback": False,
            "data": [],
        }

    common = dict(
        tokens=tokens,
        qty=qty,
        active_markets=markets,
        only_on_sale=on_sale,
        order_by_sql=order_by_sql,
        per_page_value=per_page,
        offset=offset,
    )
    result = _execute_search_query(cur, **common, fuzzy=False)
    if result["total"] == 0 and any(len(t["lat"]) >= 4 for t in tokens):
        result = _execute_search_query(cur, **common, fuzzy=True)
    return {
        "total": result["total"],
        "page": page,
        "per_page": per_page,
        "quantity_requested": qty["display"] if qty else None,
        "quantity_fallback": bool(result["quantity_fallback"]),
        "data": result["data"],
    }


def _match_category_suggestions(tokens: list[dict], limit: int = 3) -> list[dict]:
    if not tokens:
        return []
    scored = []
    q_lat = " ".join(t["lat"] for t in tokens)
    for entry in _CATEGORY_INDEX:
        lbl = entry["label_latin"]
        words = entry["words"]
        score = 0.0
        matched = True
        for tok in tokens:
            lat = tok["lat"]
            alt = tok["lat_alt"]
            if any(w == lat or (alt and w == alt) for w in words):
                score += 3.0
            elif any(w.startswith(lat) or (alt and w.startswith(alt)) for w in words):
                score += 2.0
            elif len(lat) >= 3 and (lat in lbl or (alt and alt in lbl)):
                score += 1.0
            else:
                matched = False
                break
        if matched:
            score += (
                4.0 if lbl == q_lat else (1.5 if lbl.startswith(q_lat) else 0.0)
            ) + (0.2 if entry["sub_category"] else 0.0)
            scored.append(
                (
                    score,
                    {
                        "main_category": entry["main_category"],
                        "sub_category": entry["sub_category"],
                    },
                )
            )
    scored.sort(
        key=lambda x: (-x[0], x[1]["sub_category"] or "", x[1]["main_category"])
    )
    return [item[1] for item in scored[:limit]]


def _fetch_manufacturer_suggestions(
    cur, tokens: list[dict], limit: int = 4
) -> list[dict]:
    usable = [t for t in tokens if len(t["lat"]) >= 2]
    if not usable:
        return []
    q_lat = " ".join(t["lat"] for t in usable)
    first_tok = usable[0]["lat"]
    cands = list(
        dict.fromkeys(
            c
            for c in [
                q_lat,
                *(t["lat"] for t in usable),
                *(t["lat_alt"] for t in usable if t["lat_alt"]),
            ]
            if len(c) >= 2
        )
    )
    pats = [
        f"{_escape_like(c)}%" if len(c) == 2 else f"%{_escape_like(c)}%" for c in cands
    ]
    mfr_or = " OR ".join(
        "public.mk_to_search_latin(m.canonical_name || ' ' || COALESCE(m.display_name, '')) LIKE %s"
        for _ in pats
    )
    alias_or = " OR ".join("public.mk_to_search_latin(a.alias) LIKE %s" for _ in pats)
    cur.execute(
        f"WITH matched_ids AS ("
        f"SELECT m.id FROM manufacturers m WHERE m.merged_into IS NULL AND ({mfr_or}) "
        f"UNION SELECT a.manufacturer_id AS id FROM manufacturer_aliases a WHERE {alias_or}"
        f") SELECT m.canonical_name AS name, COALESCE(m.display_name, m.canonical_name) AS display_name, m.logo_sha256, ms.groups, "
        f"(CASE WHEN public.mk_to_search_latin(m.canonical_name) = %s THEN 10.0 ELSE 0.0 END "
        f"+ CASE WHEN public.mk_to_search_latin(m.canonical_name) LIKE %s THEN 5.0 ELSE 0.0 END "
        f"+ CASE WHEN public.mk_to_search_latin(m.canonical_name) = %s THEN 4.0 ELSE 0.0 END "
        f"+ CASE WHEN public.mk_to_search_latin(m.canonical_name) LIKE %s THEN 2.5 ELSE 0.0 END "
        f"+ LEAST(ms.groups, 200) * 0.01) AS rank_score "
        f"FROM matched_ids mi JOIN manufacturers m ON m.id = mi.id AND m.merged_into IS NULL "
        f"JOIN manufacturer_stats ms ON ms.manufacturer_id = m.id WHERE ms.groups > 0 "
        f"ORDER BY rank_score DESC, ms.groups DESC, m.canonical_name ASC LIMIT %s",
        [
            *pats,
            *pats,
            q_lat,
            f"{_escape_like(q_lat)}%",
            first_tok,
            f"{_escape_like(first_tok)}%",
            limit,
        ],
    )
    return [
        {
            "name": r["name"],
            "display_name": r["display_name"],
            "groups": int(r["groups"]),
            "logo": f"/api/images/{r['logo_sha256']}" if r.get("logo_sha256") else None,
        }
        for r in cur.fetchall()
    ]


def _query_suggest_products(
    cur, *, tokens: list[dict], qty: dict | None, limit: int, fuzzy: bool = False
) -> list[dict]:
    wc, fp, ss, sp, qms, qmp, _ = _build_search_core(tokens, qty, fuzzy=fuzzy)
    cur.execute(
        f"SELECT gp.group_id, gp.group_name, gp.main_category, gp.sub_category, gp.min_price, gp.market_count, gp.on_sale, "
        f"(SELECT p_elem->>'image' FROM json_array_elements(gp.products) p_elem WHERE NULLIF(p_elem->>'image', '') IS NOT NULL LIMIT 1) AS image, "
        f"({ss})::double precision AS score, ({qms}) AS qty_matched "
        f"FROM grouped_products gp {wc} ORDER BY qty_matched DESC, score DESC, gp.market_count DESC, gp.group_name ASC LIMIT %s",
        [*sp, *qmp, *fp, limit],
    )
    return cur.fetchall()


def run_suggestions(cur, *, query: str, limit: int = 6) -> dict:
    """Return live autocomplete suggestions (manufacturers, categories, top products)."""
    raw = (query or "").strip()
    text_part, qty = extract_search_quantity(raw)
    tokens = tokenize_search_query(text_part)
    if not tokens and qty is None:
        return {
            "query": raw,
            "quantity_requested": None,
            "manufacturers": [],
            "categories": [],
            "products": [],
        }

    categories = _match_category_suggestions(tokens, limit=3)
    manufacturers = _fetch_manufacturer_suggestions(cur, tokens, limit=4)
    rows: list[dict] = []
    # Skip 107k-row product regex scan on 1-2 char inputs (GIN trigrams need >=3 chars).
    if qty is not None or any(len(t["lat"]) >= 3 for t in tokens):
        rows = _query_suggest_products(
            cur, tokens=tokens, qty=qty, limit=limit, fuzzy=False
        )
        if not rows and any(len(t["lat"]) >= 4 for t in tokens):
            rows = _query_suggest_products(
                cur, tokens=tokens, qty=qty, limit=limit, fuzzy=True
            )

    return {
        "query": raw,
        "quantity_requested": qty["display"] if qty else None,
        "manufacturers": manufacturers,
        "categories": categories,
        "products": [
            {
                "group_id": str(r["group_id"]),
                "group_name": r["group_name"],
                "main_category": r["main_category"],
                "sub_category": r["sub_category"],
                "min_price": r["min_price"],
                "market_count": r["market_count"],
                "on_sale": bool(r["on_sale"]),
                "image": r["image"],
            }
            for r in rows
        ],
    }
