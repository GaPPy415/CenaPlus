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

# Precomputed dual-script category index for <1ms `/suggest` category matches.
_CATEGORY_INDEX: list[dict] = []
for _main_cat, _subs in CATEGORIES.items():
    _main_lat = to_search_latin(_main_cat)
    _CATEGORY_INDEX.append(
        {
            "main_category": _main_cat,
            "sub_category": None,
            "label_latin": _main_lat,
            "words": _main_lat.split(),
        }
    )
    for _sub_cat in _subs:
        _sub_lat = to_search_latin(_sub_cat)
        _CATEGORY_INDEX.append(
            {
                "main_category": _main_cat,
                "sub_category": _sub_cat,
                "label_latin": _sub_lat,
                "words": _sub_lat.split(),
            }
        )


def _escape_like(value: str) -> str:
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _escape_pg_regex(value: str) -> str:
    return re.escape(value)


def _qty_range_bounds(qty: dict) -> tuple[str, float, float]:
    lo = qty["base_qty"] * (1.0 - QTY_TOLERANCE_RATIO)
    hi = qty["base_qty"] * (1.0 + QTY_TOLERANCE_RATIO)
    return qty["qty_kind"], lo, hi


def _build_token_match_clauses(
    tokens: list[dict],
    *,
    fuzzy: bool = False,
) -> tuple[list[str], list]:
    """Build parameterized WHERE clauses requiring every query token to match.

    In fast mode (``fuzzy=False``), tokens use GIN-accelerated ``LIKE '%tok%'``
    (or word-boundary regex for 1-2 char tokens) across ``search_latin`` and
    ``search_text``. When fast mode finds 0 rows, ``fuzzy=True`` falls back to
    ``pg_trgm`` ``word_similarity`` (``<%``) for typo tolerance.
    """
    clauses: list[str] = []
    params: list = []
    for tok in tokens:
        lat = tok["lat"]
        lat_alt = tok["lat_alt"]
        cyr = tok["cyr"]

        if fuzzy and len(lat) >= 4:
            if lat_alt:
                clauses.append("(%s <%% gp.search_latin OR %s <%% gp.search_latin)")
                params.extend([lat, lat_alt])
            else:
                clauses.append("%s <%% gp.search_latin")
                params.append(lat)
            continue

        if len(lat) <= 2:
            if lat.isalpha() and len(lat) == 2:
                if lat_alt:
                    clauses.append("(gp.search_latin ~ %s OR gp.search_latin ~ %s)")
                    params.extend(
                        [rf"\y{_escape_pg_regex(lat)}", rf"\y{_escape_pg_regex(lat_alt)}"]
                    )
                else:
                    clauses.append("gp.search_latin ~ %s")
                    params.append(rf"\y{_escape_pg_regex(lat)}")
            else:
                clauses.append("gp.search_latin ~ %s")
                params.append(rf"\y{_escape_pg_regex(lat)}\y")
        else:
            sub_parts = ["gp.search_latin LIKE %s"]
            params.append(f"%{_escape_like(lat)}%")
            if lat_alt:
                sub_parts.append("gp.search_latin LIKE %s")
                params.append(f"%{_escape_like(lat_alt)}%")
            if tok["has_cyr"] and len(cyr) >= 3:
                sub_parts.append("gp.search_text LIKE %s")
                params.append(f"%{_escape_like(cyr)}%")
            clauses.append("(" + " OR ".join(sub_parts) + ")")

    return clauses, params


def _build_relevance_score_sql(tokens: list[dict]) -> tuple[str, list]:
    """Build parameterized SQL expression ranking matched `grouped_products` rows."""
    if not tokens:
        return "(0.15 * LEAST(gp.market_count, 10))", []

    terms: list[str] = []
    params: list = []

    q_lat = " ".join(t["lat"] for t in tokens)
    q_lat_alt = " ".join((t["lat_alt"] or t["lat"]) for t in tokens)
    q_cyr = " ".join(t["cyr"] for t in tokens if t["cyr"])
    has_cyr = any(t["has_cyr"] for t in tokens)
    has_za = any(t["lat"] == "za" for t in tokens)

    # 1. Exact product_name or manufacturer match
    terms.append(
        "(CASE WHEN public.mk_to_search_latin(COALESCE(gp.product_name, '')) = %s "
        "OR gp.manufacturer_latin = %s THEN 2.5 ELSE 0.0 END)"
    )
    params.extend([q_lat, q_lat])

    # 2. Prefix match on display name or manufacturer
    terms.append(
        "(CASE WHEN gp.group_name_latin LIKE %s OR gp.manufacturer_latin LIKE %s "
        "THEN 1.1 ELSE 0.0 END)"
    )
    like_prefix = f"{_escape_like(q_lat)}%"
    params.extend([like_prefix, like_prefix])

    # 3. Subcategory alignment (exact word +3.0, prefix +1.6)
    sub_exact: list[str] = []
    sub_prefix: list[str] = []
    for tok in tokens:
        if len(tok["lat"]) >= 3:
            sub_exact.append("gp.sub_category_latin ~ %s")
            params.append(rf"\y{_escape_pg_regex(tok['lat'])}\y")
            sub_prefix.append("gp.sub_category_latin ~ %s")
            params.append(rf"\y{_escape_pg_regex(tok['lat'])}")
    if sub_exact:
        terms.append(
            f"(CASE WHEN ({' OR '.join(sub_exact)}) THEN 3.0 "
            f"WHEN ({' OR '.join(sub_prefix)}) THEN 1.6 ELSE 0.0 END)"
        )

    # 4. Whole-word / prefix token matches in display title + manufacturer
    per_tok_weight = round(1.8 / len(tokens), 4)
    per_tok_prefix = round(0.9 / len(tokens), 4)
    for tok in tokens:
        pat = rf"\y{_escape_pg_regex(tok['lat'])}\y"
        pat_pre = rf"\y{_escape_pg_regex(tok['lat'])}"
        if tok["lat_alt"]:
            pat_alt = rf"\y{_escape_pg_regex(tok['lat_alt'])}\y"
            pat_alt_pre = rf"\y{_escape_pg_regex(tok['lat_alt'])}"
            terms.append(
                f"(CASE WHEN gp.group_name_latin ~ %s OR gp.group_name_latin ~ %s "
                f"OR gp.manufacturer_latin ~ %s OR gp.manufacturer_latin ~ %s "
                f"THEN {per_tok_weight} "
                f"WHEN gp.group_name_latin ~ %s OR gp.group_name_latin ~ %s "
                f"THEN {per_tok_prefix} ELSE 0.0 END)"
            )
            params.extend([pat, pat_alt, pat, pat_alt, pat_pre, pat_alt_pre])
        else:
            terms.append(
                f"(CASE WHEN gp.group_name_latin ~ %s OR gp.manufacturer_latin ~ %s "
                f"THEN {per_tok_weight} "
                f"WHEN gp.group_name_latin ~ %s THEN {per_tok_prefix} ELSE 0.0 END)"
            )
            params.extend([pat, pat, pat_pre])

        # Brand match boost when query includes a manufacturer (exact word +1.0, prefix +0.4)
        if len(tok["lat"]) >= 3:
            mfr_exact = rf"\y{_escape_pg_regex(tok['lat'])}\y"
            mfr_pre = rf"\y{_escape_pg_regex(tok['lat'])}"
            if tok["lat_alt"]:
                mfr_exact_alt = rf"\y{_escape_pg_regex(tok['lat_alt'])}\y"
                mfr_pre_alt = rf"\y{_escape_pg_regex(tok['lat_alt'])}"
                terms.append(
                    "(CASE WHEN gp.manufacturer_latin ~ %s OR gp.manufacturer_latin ~ %s THEN 1.0 "
                    "WHEN gp.manufacturer_latin ~ %s OR gp.manufacturer_latin ~ %s THEN 0.4 ELSE 0.0 END)"
                )
                params.extend([mfr_exact, mfr_exact_alt, mfr_pre, mfr_pre_alt])
            else:
                terms.append(
                    "(CASE WHEN gp.manufacturer_latin ~ %s THEN 1.0 "
                    "WHEN gp.manufacturer_latin ~ %s THEN 0.4 ELSE 0.0 END)"
                )
                params.extend([mfr_exact, mfr_pre])

    # 5. Penalize "X за <token>" accessory noise (e.g. "шоља за млеко") unless user typed "за"
    if not has_za:
        for tok in tokens:
            if len(tok["lat"]) >= 3:
                terms.append("(CASE WHEN gp.group_name_latin LIKE %s THEN -1.5 ELSE 0.0 END)")
                params.append(f"% za {_escape_like(tok['lat'])}%")

    # 6. Exact Cyrillic tie-breaker
    if has_cyr and len(q_cyr) >= 2:
        terms.append("(CASE WHEN gp.search_text LIKE %s THEN 0.5 ELSE 0.0 END)")
        params.append(f"%{_escape_like(q_cyr)}%")

    # 7. Fine-grained trigram word similarity + multi-store popularity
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
    base_clauses: list[str] = []
    base_params: list = []

    if tokens:
        tok_clauses, tok_params = _build_token_match_clauses(tokens, fuzzy=fuzzy)
        base_clauses.extend(tok_clauses)
        base_params.extend(tok_params)
    elif qty is not None:
        qty_kind, lo, hi = _qty_range_bounds(qty)
        base_clauses.append("gp.qty_kind = %s AND gp.base_qty BETWEEN %s AND %s")
        base_params.extend([qty_kind, lo, hi])

    where_sql, filter_params = build_listing_filters(
        base_clauses,
        base_params,
        markets=active_markets,
        on_sale=only_on_sale,
    )
    where_clause = f"WHERE {where_sql}" if where_sql else ""
    score_sql, score_params = _build_relevance_score_sql(tokens)

    has_qty_pref = bool(qty is not None and tokens)
    if has_qty_pref:
        qty_kind, lo, hi = _qty_range_bounds(qty)
        qty_match_sql = "COALESCE(gp.qty_kind = %s AND gp.base_qty BETWEEN %s AND %s, false)"
        qty_match_params: list = [qty_kind, lo, hi]
    else:
        qty_match_sql = "false"
        qty_match_params = []

    sql = f"""
        WITH text_matched AS MATERIALIZED (
            SELECT gp.group_id,
                   gp.group_name,
                   gp.main_category,
                   gp.sub_category,
                   gp.min_price,
                   gp.max_discount_pct,
                   gp.max_discount_amount,
                   gp.market_count,
                   gp.products,
                   ({score_sql})::double precision AS similarity,
                   ({qty_match_sql}) AS qty_matched
            FROM grouped_products gp
            {where_clause}
            ORDER BY qty_matched DESC, similarity DESC, gp.market_count DESC, gp.group_name ASC
            LIMIT %s
        ),
        qty_stats AS (
            SELECT COALESCE(bool_or(qty_matched), false) AS has_qty_match,
                   count(*)::int AS text_total
            FROM text_matched
        ),
        filtered AS MATERIALIZED (
            SELECT tm.*
            FROM text_matched tm, qty_stats qs
            WHERE (NOT %s) OR (NOT qs.has_qty_match) OR tm.qty_matched
        )
        SELECT (SELECT count(*)::int FROM filtered) AS total,
               (SELECT (%s AND qs.text_total > 0 AND NOT qs.has_qty_match) FROM qty_stats qs) AS quantity_fallback,
               COALESCE(
                   (SELECT json_agg(row_to_json(p))
                    FROM (
                        SELECT group_id,
                               group_name,
                               main_category,
                               sub_category,
                               similarity,
                               products
                        FROM filtered
                        ORDER BY {order_by_sql}
                        LIMIT %s OFFSET %s
                    ) p),
                   '[]'::json
               ) AS data
    """

    params = [
        *score_params,
        *qty_match_params,
        *filter_params,
        SEARCH_MAX_RESULTS,
        has_qty_pref,
        has_qty_pref,
        per_page_value,
        offset,
    ]
    cur.execute(sql, params)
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

    if (not tokens and qty is None) or (qty is None and all(len(t["lat"]) < 2 for t in tokens)):
        return {
            "total": 0,
            "page": page,
            "per_page": per_page,
            "quantity_requested": None,
            "quantity_fallback": False,
            "data": [],
        }

    result = _execute_search_query(
        cur,
        tokens=tokens,
        qty=qty,
        active_markets=markets,
        only_on_sale=on_sale,
        order_by_sql=order_by_sql,
        per_page_value=per_page,
        offset=offset,
        fuzzy=False,
    )
    if result["total"] == 0 and any(len(t["lat"]) >= 4 for t in tokens):
        result = _execute_search_query(
            cur,
            tokens=tokens,
            qty=qty,
            active_markets=markets,
            only_on_sale=on_sale,
            order_by_sql=order_by_sql,
            per_page_value=per_page,
            offset=offset,
            fuzzy=True,
        )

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
    scored: list[tuple[float, dict]] = []
    q_lat = " ".join(t["lat"] for t in tokens)
    for entry in _CATEGORY_INDEX:
        lbl = entry["label_latin"]
        words = entry["words"]
        matched_all = True
        score = 0.0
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
                matched_all = False
                break
        if not matched_all:
            continue
        if lbl == q_lat:
            score += 4.0
        elif lbl.startswith(q_lat):
            score += 1.5
        if entry["sub_category"] is not None:
            score += 0.2
        scored.append(
            (
                score,
                {
                    "main_category": entry["main_category"],
                    "sub_category": entry["sub_category"],
                },
            )
        )
    scored.sort(key=lambda item: (-item[0], item[1]["sub_category"] or "", item[1]["main_category"]))
    return [item[1] for item in scored[:limit]]


def _fetch_manufacturer_suggestions(cur, tokens: list[dict], limit: int = 4) -> list[dict]:
    """Find matching manufacturers via GIN-indexed union over manufacturers + aliases."""
    usable = [t for t in tokens if len(t["lat"]) >= 2]
    if not usable:
        return []

    q_lat = " ".join(t["lat"] for t in usable)
    candidates_to_check: list[str] = []
    for cand in [q_lat, *(t["lat"] for t in usable), *(t["lat_alt"] for t in usable if t["lat_alt"])]:
        if cand and len(cand) >= 2 and cand not in candidates_to_check:
            candidates_to_check.append(cand)

    mfr_parts: list[str] = []
    mfr_params: list = []
    alias_parts: list[str] = []
    alias_params: list = []

    for cand in candidates_to_check:
        esc = _escape_like(cand)
        pat = f"{esc}%" if len(cand) == 2 else f"%{esc}%"
        mfr_parts.append(
            "public.mk_to_search_latin(m.canonical_name || ' ' || COALESCE(m.display_name, '')) LIKE %s"
        )
        mfr_params.append(pat)
        alias_parts.append("public.mk_to_search_latin(a.alias) LIKE %s")
        alias_params.append(pat)

    first_tok = usable[0]["lat"]
    sql = f"""
        WITH matched_ids AS (
            SELECT m.id
            FROM manufacturers m
            WHERE m.merged_into IS NULL
              AND ({' OR '.join(mfr_parts)})
            UNION
            SELECT a.manufacturer_id AS id
            FROM manufacturer_aliases a
            WHERE {' OR '.join(alias_parts)}
        )
        SELECT m.canonical_name AS name,
               COALESCE(m.display_name, m.canonical_name) AS display_name,
               m.logo_sha256,
               ms.groups,
               (
                   CASE WHEN public.mk_to_search_latin(m.canonical_name) = %s THEN 10.0 ELSE 0.0 END
                   + CASE WHEN public.mk_to_search_latin(m.canonical_name) LIKE %s THEN 5.0 ELSE 0.0 END
                   + CASE WHEN public.mk_to_search_latin(m.canonical_name) = %s THEN 4.0 ELSE 0.0 END
                   + CASE WHEN public.mk_to_search_latin(m.canonical_name) LIKE %s THEN 2.5 ELSE 0.0 END
                   + LEAST(ms.groups, 200) * 0.01
               ) AS rank_score
        FROM matched_ids mi
        JOIN manufacturers m ON m.id = mi.id AND m.merged_into IS NULL
        JOIN manufacturer_stats ms ON ms.manufacturer_id = m.id
        WHERE ms.groups > 0
        ORDER BY rank_score DESC, ms.groups DESC, m.canonical_name ASC
        LIMIT %s
    """
    params = [
        *mfr_params,
        *alias_params,
        q_lat,
        f"{_escape_like(q_lat)}%",
        first_tok,
        f"{_escape_like(first_tok)}%",
        limit,
    ]
    cur.execute(sql, params)
    return [
        {
            "name": row["name"],
            "display_name": row["display_name"],
            "groups": int(row["groups"]),
            "logo": f"/api/images/{row['logo_sha256']}" if row.get("logo_sha256") else None,
        }
        for row in cur.fetchall()
    ]


def _query_suggest_products(
    cur,
    *,
    tokens: list[dict],
    qty: dict | None,
    limit: int,
    fuzzy: bool = False,
) -> list[dict]:
    base_clauses: list[str] = []
    base_params: list = []
    if tokens:
        tok_clauses, tok_params = _build_token_match_clauses(tokens, fuzzy=fuzzy)
        base_clauses.extend(tok_clauses)
        base_params.extend(tok_params)
    elif qty is not None:
        qty_kind, lo, hi = _qty_range_bounds(qty)
        base_clauses.append("gp.qty_kind = %s AND gp.base_qty BETWEEN %s AND %s")
        base_params.extend([qty_kind, lo, hi])

    where_clause = f"WHERE {' AND '.join(base_clauses)}" if base_clauses else ""
    score_sql, score_params = _build_relevance_score_sql(tokens)

    has_qty_pref = bool(qty is not None and tokens)
    if has_qty_pref:
        qty_kind, lo, hi = _qty_range_bounds(qty)
        qty_match_sql = "COALESCE(gp.qty_kind = %s AND gp.base_qty BETWEEN %s AND %s, false)"
        qty_match_params: list = [qty_kind, lo, hi]
    else:
        qty_match_sql = "false"
        qty_match_params = []

    cur.execute(
        f"""
        SELECT gp.group_id,
               gp.group_name,
               gp.main_category,
               gp.sub_category,
               gp.min_price,
               gp.market_count,
               gp.on_sale,
               (
                   SELECT p_elem->>'image'
                   FROM json_array_elements(gp.products) p_elem
                   WHERE NULLIF(p_elem->>'image', '') IS NOT NULL
                   LIMIT 1
               ) AS image,
               ({score_sql})::double precision AS score,
               ({qty_match_sql}) AS qty_matched
        FROM grouped_products gp
        {where_clause}
        ORDER BY qty_matched DESC, score DESC, gp.market_count DESC, gp.group_name ASC
        LIMIT %s
        """,
        [*score_params, *qty_match_params, *base_params, limit],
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

    # Skip the 107k-row product regex scan on 1-2 char inputs (GIN trigrams need >=3 chars).
    has_indexed_term = qty is not None or any(len(t["lat"]) >= 3 for t in tokens)
    if has_indexed_term:
        rows = _query_suggest_products(cur, tokens=tokens, qty=qty, limit=limit, fuzzy=False)
        if not rows and any(len(t["lat"]) >= 4 for t in tokens):
            rows = _query_suggest_products(cur, tokens=tokens, qty=qty, limit=limit, fuzzy=True)
    else:
        rows = []

    products = [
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
    ]

    return {
        "query": raw,
        "quantity_requested": qty["display"] if qty else None,
        "manufacturers": manufacturers,
        "categories": categories,
        "products": products,
    }
