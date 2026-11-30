"""4-tier display title selector and group-row formatting for product groups."""

from __future__ import annotations

import re
import uuid
from collections import Counter

from backend.data.grouping_rules import BARE_BRAND_SENTINEL

_FALLBACK_MARKET_RANK = {
    "reptil": 0,
    "bigshop": 1,
    "elida": 2,
    "ramstore": 3,
    "vero": 4,
    "zito": 5,
    "stokomak": 6,
    "spar": 7,
    "kipper": 8,
    "kam": 9,
    "dim": 10,
    "zur": 11,
}
_ELIDA_TRAILING_NOISE_RE = re.compile(r"\s{2,}\d+#?\s*$")
_ERP_TRAILING_RE = re.compile(r"\b\d{5,8}\b")


def _format_latin_qty(qty_value, qty_unit: str | None) -> str:
    if qty_value is None or not qty_unit:
        return ""
    val = float(qty_value)
    if val <= 0:
        return ""
    unit = qty_unit
    if unit == "g" and val >= 1000 and val % 100 == 0:
        val, unit = val / 1000.0, "kg"
    elif unit == "ml" and val >= 1000 and val % 100 == 0:
        val, unit = val / 1000.0, "l"
    return f"{val:g}{unit}"


def _sentence_case(text: str) -> str:
    cleaned = " ".join(text.strip(" -–—.,;/").split())
    if not cleaned:
        return ""
    if cleaned.isupper():
        cleaned = cleaned.lower()
    for i, ch in enumerate(cleaned):
        if ch.isalpha():
            return cleaned[:i] + ch.upper() + cleaned[i + 1 :]
    return cleaned


def _clean_raw_fallback(name: str, market: str | None) -> str:
    text = (name or "").strip()
    if market == "elida":
        text = _ELIDA_TRAILING_NOISE_RE.sub("", text)
    return " ".join(text.split())


def _raw_noise_score(name: str) -> int:
    score = 0
    if any(ch in name for ch in ("?", "!", "`")):
        score += 3
    if "краток рок" in name.lower():
        score += 2
    if " - " in name:
        score += 2
    if _ERP_TRAILING_RE.search(name) or name.rstrip().endswith("#"):
        score += 1
    return score


def choose_display_name(
    rows: list[dict],
    manufacturer_id: int | None = None,
    mfr_display_names: dict[int, str] | None = None,
) -> str:
    """4-tier display title selector for a product group:
      1. Reptil raw name (prefer in-stock)
      2. BigShop raw name (prefer in-stock)
      3. Synthesized '{Brand} – {Product name} {qty}' with Latin units
      4. Cleanest raw name fallback (penalising noisy punctuation / ERP codes)
    """
    ordered = sorted(rows, key=lambda r: (not bool(r.get("in_stock")), str(r.get("id", ""))))

    for preferred_mkt in ("reptil", "bigshop"):
        for r in ordered:
            if r.get("market") == preferred_mkt and (r.get("name") or "").strip():
                return " ".join(r["name"].split())[:200]

    brand = (mfr_display_names or {}).get(manufacturer_id) if manufacturer_id is not None else None
    if brand:
        prod_candidates = [
            " ".join((r.get("product_name") or "").split())
            for r in ordered
            if (r.get("product_name") or "").strip()
        ]
        if prod_candidates:
            counts = Counter(p.lower() for p in prod_candidates)
            top_cnt = max(counts.values())
            chosen_prod = next(p for p in prod_candidates if counts[p.lower()] == top_cnt)
            prod_title = _sentence_case(chosen_prod)
            if len(prod_title) >= 3:
                qty_pairs = [
                    (r.get("quantity_value"), r.get("quantity_unit"))
                    for r in ordered
                    if r.get("quantity_value") is not None and r.get("quantity_unit")
                ]
                qty_str = ""
                if qty_pairs:
                    qv, qu = Counter(qty_pairs).most_common(1)[0][0]
                    qty_str = _format_latin_qty(qv, qu)
                else:
                    rec = next(
                        (
                            (r.get("_base_qty"), r.get("_qty_kind"), r.get("is_fluid"))
                            for r in ordered
                            if r.get("_base_qty") is not None
                        ),
                        None,
                    )
                    if rec:
                        bq, kind, is_fl = rec
                        unit = "pcs" if kind == "pcs" else ("ml" if is_fl else "g")
                        qty_str = _format_latin_qty(bq, unit)

                title = f"{brand} – {prod_title} {qty_str}".strip() if qty_str else f"{brand} – {prod_title}"
                return title[:200]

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
    return _clean_raw_fallback(best["name"], best.get("market"))[:200]


def representative(
    rows: list[dict],
    manufacturer_id: int | None = None,
    mfr_display_names: dict[int, str] | None = None,
) -> dict:
    """Majority category and 4-tier display name; ties resolved deterministically by id."""
    ordered = sorted(rows, key=lambda row: str(row["id"]))
    categories = Counter((row["main_category"], row["sub_category"]) for row in rows)
    top = max(categories.values())
    category = next(
        (row["main_category"], row["sub_category"])
        for row in ordered
        if categories[(row["main_category"], row["sub_category"])] == top
    )
    name = choose_display_name(rows, manufacturer_id=manufacturer_id, mfr_display_names=mfr_display_names)
    return {"category": category, "name": name or "", "seed": ordered[0]}


def pick_stable_group_id(members: list[dict], claimed_ids: set[str] | None = None) -> str:
    """Reuse the majority existing group_id among members when available and unclaimed."""
    if claimed_ids is not None:
        counts = Counter(
            str(r["group_id"])
            for r in members
            if r.get("group_id") and str(r["group_id"]) not in claimed_ids
        )
        if counts:
            gid = min(counts.keys(), key=lambda g: (-counts[g], g))
            claimed_ids.add(gid)
            return gid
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
    """Turn components into (group row, member updates)."""
    out = []
    for members in components:
        info = representative(members, manufacturer_id=manufacturer_id, mfr_display_names=mfr_display_names)
        ordered = sorted(members, key=lambda row: str(row["id"]))
        seed = next((r for r in ordered if not r.get("_bare_brand")), info["seed"])
        group_id = pick_stable_group_id(members, claimed_ids)
        variant = {k: v for k, v in (seed["variant"] or {}).items() if not k.startswith("_raw_")}
        sorted_name = seed.get("product_name_sorted")
        if sorted_name == BARE_BRAND_SENTINEL:
            sorted_name = None
        out.append((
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
                "variant_key": str(sorted(variant.items()))[:400] if variant else None,
                "clean_name": info["name"][:200],
            },
            [
                (str(row["id"]), group_id, info["category"][0], info["category"][1])
                for row in members
            ],
        ))
    return out
