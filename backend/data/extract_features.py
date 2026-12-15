"""Extract structured, normalised features from raw supermarket product names."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import sys
import time
from datetime import datetime
from typing import List, Optional

from dotenv import find_dotenv, load_dotenv
from google import genai
from psycopg2.extras import RealDictCursor, execute_values
from pydantic import BaseModel, Field

from backend.data.RateLimiter import (
    TEXT_MODEL_RPM_LIMIT,
    TEXT_MODEL_SCOPE,
    TEXT_MODEL_TPM_LIMIT,
    call_with_retries,
    get_rate_limiter,
)
from backend.data.db_utils import connect_to_db
from backend.data.grouping_rules import KEY_VERSION, compute_keys, variant_dict
from backend.data.text_utils import normalize_string

FEATURES_VERSION = 1
DEFAULT_MODEL = os.getenv("GEMINI_MODEL", "gemini-3.1-flash-lite")
DEFAULT_BATCH_SIZE = 20
DEFAULT_CONCURRENCY = 128
RETRY_ATTEMPTS = 5
SKIP_MAIN_CATEGORIES = ("Разно",)
SKIP_SUB_CATEGORIES = ("Останато",)

rate_limiter = get_rate_limiter(
    TEXT_MODEL_RPM_LIMIT, TEXT_MODEL_TPM_LIMIT, scope=TEXT_MODEL_SCOPE
)


class MetadataEntry(BaseModel):
    key: str
    value: str


class ProductFeatures(BaseModel):
    index: int
    manufacturer: Optional[str] = None
    product_name: str
    quantity_value: Optional[float] = None
    quantity_unit: Optional[str] = None
    pack_count: Optional[int] = 1
    is_fluid: bool = False
    metadata: Optional[List[MetadataEntry]] = None
    confidence: float = Field(ge=0.0, le=1.0)


class BatchFeatures(BaseModel):
    products: List[ProductFeatures]


PROMPT = """You extract structured product data from Macedonian supermarket product names.
For EACH product, return:
- index: 1-based position of the product in the input list (must match input order)
- manufacturer: brand or producer as written, or null if absent. Omit legal forms (АД, ДОО, ДООЕЛ, ЕМ).
- product_name: product description with manufacturer, quantity, pack-size, and multipack tokens REMOVED. Keep distinguishing traits (fat %, flavour, variant words like light, без лактоза, интегрален). Do not translate.
- quantity_value: size of ONE unit as a number (no pack multiplication). "1,5" -> 1.5. Never percentages or dimensions.
- quantity_unit: one of g, gr, kg, ml, l, pcs, or null. "гр"/"г"/"g"->g; "кг"/"kg"->kg; "мл"/"ml"->ml; "л"/"l"->l; "ком"/"пар"/"парчиња"->pcs.
- pack_count: units in package ("6x2" -> 6 with value 2; "2+1" -> 3; "3x330ml" -> 3 with value 330 ml). Single items -> 1.
- is_fluid: true ONLY for pourable liquids (milk, water, juice, oil, vinegar, liquid detergent, shampoo, soft drinks). FALSE for solids/semi-solids (yogurt, sour cream, ice cream, butter, cheese, honey, jam, dough, tea, coffee, flour, spices).
- metadata: promo text, packaging (стакло, лименка, тетрапак, вакум, ПЕТ, пластика, картон), dimensions, shop codes.
- confidence: 0.9-1.0 clear, 0.7-0.89 minor guessing, <0.7 unclear.

RULES: 1. Never invent quantity; null if absent. 2. Percentages ("2.8%") are fat content, not quantity.
3. Physical dimensions (20см, 30Х45СМ, 175/165/55) go in metadata with null quantity.
4. Strip duplicated fragments ("NAME - NAME") and packaging words from product_name.
5. Keep multi-word brands together in manufacturer ("БИБИ И БОБИ"). 6. One entry per input product in order.

EXAMPLES:
1) "Сок Schweppes 1л Bitter Lemon" -> manufacturer "Schweppes", product_name "сок bitter lemon", quantity_value 1, quantity_unit l, pack_count 1, is_fluid true
2) "ВОДА ПЕЛИСТЕРКА 2.5л ОБИЧНА" -> manufacturer null, product_name "вода пелистерка обична", quantity_value 2.5, quantity_unit l, is_fluid true
3) "КОКА КОЛА 6x330ml" -> manufacturer "Кока Кола", product_name "", quantity_value 330, quantity_unit ml, pack_count 6, is_fluid true
4) "КИСЕЛО МЛЕКО БИТОЛСКО 400гр 2.8%" -> manufacturer "Битолско", product_name "кисело млеко 2.8%", quantity_value 400, quantity_unit g, is_fluid false
5) "ЊОКИ РЕГИА 500ГР - REGGIA ЊОКИ ОД КОМПИР 70% КОМПИР" -> manufacturer "Региа", product_name "њоки од компир 70% компир", quantity_value 500, quantity_unit g, is_fluid false"""

_UNIT_MAP = {
    "g": "g",
    "gr": "g",
    "grs": "g",
    "gram": "g",
    "grams": "g",
    "г": "g",
    "гр": "g",
    "грам": "g",
    "грама": "g",
    "kg": "kg",
    "kgs": "kg",
    "килограм": "kg",
    "килограми": "kg",
    "кг": "kg",
    "ml": "ml",
    "mls": "ml",
    "мл": "ml",
    "милилитар": "ml",
    "милилитри": "ml",
    "l": "l",
    "lt": "l",
    "ltr": "l",
    "литар": "l",
    "литри": "l",
    "л": "l",
    "pcs": "pcs",
    "pc": "pcs",
    "piece": "pcs",
    "pieces": "pcs",
    "ком": "pcs",
    "ком.": "pcs",
    "пар": "pcs",
    "парчиња": "pcs",
    "ед": "pcs",
}
_LEGAL_SUFFIX_RE = re.compile(
    r"\b(?:а\.?\s?д\.?|дооел|доо|дпт|еоод|ем)\b", re.IGNORECASE
)
_MULTIPACK_RE = re.compile(r"\b(\d{1,3})\s*[xх×]\s*(\d+(?:[.,]\d+)?)", re.IGNORECASE)
_PROMO_SUM_RE = re.compile(r"\b(\d{1,3})\s*\+\s*(\d{1,3})\b")
_QTY_TOKEN_RE = re.compile(
    r"\b\d+(?:[.,]\d+)?\s*(?:кг|kg|kgs|гр|г|g|grs|мл|ml|mls|л|l|lt|ком|пар|парчиња|pcs)\b\.?",
    re.IGNORECASE,
)
_GLUED_QTY_SPLIT_RE = re.compile(
    r"(?<=[А-Яа-яЃѓЅѕЈјЉљЊњЌќЏџA-Za-z])(?=\d+(?:[.,]\d+)?\s*(?:кг|kg|kgs|гр|г|g|grs|мл|ml|mls|л|l|lt|ком|пар|парчиња|pcs)\b)",
    re.IGNORECASE,
)
_DIMENSION_RE = re.compile(
    r"\b\d+(?:[.,]\d+)?\s*[xXхХ×]\s*\d+(?:[.,]\d+)?\s*(?:см|цм|mm|мм|cm|m|м)\b",
    re.IGNORECASE,
)
_MULTIPLIER_RE = re.compile(r"\b\d{1,4}\s*[xXхХ×]\s*\d{1,4}(?!\d)")
_EXPLICIT_COUNT_RE = re.compile(r"\b(\d{1,4})\s*(?:пар|ком|парчиња|pcs)\b")
_DRY_GOODS_RE = re.compile(
    r"\b(?:чај|чаеви|кафе|прашок|брашно|шеќер|сол|зачин|бибер|ориз|тестенини|гриз|какао|желатин|квасец|супа|засладувач|цикорија|овес|жито|леќа|грав|компир|сладолед)\b",
    re.IGNORECASE,
)
_PACKAGING_RE = re.compile(
    r"\b(?:вакум|вакуум|вакуумско|вакумско|стакло|стаклена|лименка|тетрапак|пластика|пластична|картон|картонска)\b|\bпет\b(?=\s+\d)",
    re.IGNORECASE,
)


def _dedupe_fragments(text: str) -> str:
    kept: List[str] = []
    for part in re.split(r"\s*[-–—/]\s*", text):
        part = part.strip()
        if part and part not in kept:
            kept.append(part)
    return " ".join(kept)


def _collapse_repeats(text: str) -> str:
    tokens = text.split()
    out = []
    i = 0
    while i < len(tokens):
        for size in (3, 2, 1):
            if (
                i + 2 * size <= len(tokens)
                and tokens[i : i + size] == tokens[i + size : i + 2 * size]
            ):
                out.extend(tokens[i : i + size])
                i += 2 * size
                break
        else:
            out.append(tokens[i])
            i += 1
    return " ".join(out)


def _strip_noise_tokens(text: str, metadata: Optional[dict] = None) -> str:
    for rx in (
        _MULTIPACK_RE,
        _PROMO_SUM_RE,
        _QTY_TOKEN_RE,
        _PACKAGING_RE,
        _LEGAL_SUFFIX_RE,
    ):
        text = rx.sub(" ", text)
    text = re.sub(r"\b\d{4,}\b", " ", text)
    for value in (metadata or {}).values():
        cleaned = normalize_string(value)
        if cleaned and len(cleaned) > 2:
            text = re.sub(rf"(?<!\w){re.escape(cleaned)}(?!\w)", " ", text)
    return re.sub(r"\s+", " ", text).strip(" .-")


def clean_product_name(
    llm_name: Optional[str],
    raw_name: Optional[str],
    manufacturer: Optional[str],
    metadata: Optional[dict] = None,
) -> Optional[str]:
    raw_pre = _GLUED_QTY_SPLIT_RE.sub(" ", raw_name or "")
    raw_tokens = (normalize_string(raw_pre) or "").split()
    brand_tokens = (
        set((normalize_string(manufacturer) or "").split()) if manufacturer else set()
    )
    wanted = set((normalize_string(llm_name) or "").split()) - brand_tokens
    meta_tokens = {
        tok
        for v in (metadata or {}).values()
        for tok in (normalize_string(str(v)) or "").split()
    }
    kept = [
        t
        for t in raw_tokens
        if t in wanted
        or (
            len(t) >= 4
            and t not in brand_tokens
            and t not in meta_tokens
            and not any(b.startswith(t) for b in brand_tokens)
            and not any(m.startswith(t) for m in meta_tokens)
            and any(w.startswith(t) and len(w) > len(t) for w in wanted)
        )
    ]
    text = _strip_noise_tokens(" ".join(kept), metadata)
    if not text:
        fallback = normalize_string(raw_pre) or ""
        if manufacturer and (brand := normalize_string(manufacturer)):
            fallback = re.sub(rf"(?<!\w){re.escape(brand)}(?!\w)", " ", fallback)
        text = _strip_noise_tokens(fallback, metadata)
    text = re.sub(
        r"^(?:и|and)\s+",
        "",
        re.sub(r"\s+", " ", _collapse_repeats(_dedupe_fragments(text))).strip(" .-"),
    )
    return text if (text and any(len(tok) >= 3 for tok in text.split())) else None


def canonical_quantity(
    value: Optional[float],
    unit: Optional[str],
    pack_count: Optional[int],
    is_fluid: bool,
) -> tuple[Optional[float], Optional[str]]:
    if value is None or unit is None:
        return None, None
    try:
        amount = float(value)
    except (TypeError, ValueError):
        return None, None
    mapped = _UNIT_MAP.get(str(unit).strip().lower().strip("."))
    if mapped is None or (amount := amount * max(pack_count or 1, 1)) <= 0:
        return None, None
    if mapped == "pcs":
        return (int(amount) if float(amount).is_integer() else round(amount, 3)), "pcs"
    if mapped == "kg":
        amount, mapped = amount * 1000, "g"
    elif mapped == "l":
        amount, mapped = amount * 1000, "ml"
    if is_fluid and mapped == "g":
        mapped = "ml"
    if mapped in ("g", "ml") and amount >= 1000:
        amount, mapped = amount / 1000, ("kg" if mapped == "g" else "l")
    return round(amount, 3), mapped


def parse_multipack_from_name(raw_name: str) -> tuple[Optional[float], Optional[int]]:
    if not raw_name:
        return None, None
    if promo := _PROMO_SUM_RE.search(raw_name):
        return int(promo.group(1)) + int(promo.group(2)), 1
    if multi := _MULTIPACK_RE.search(raw_name):
        return float(multi.group(2).replace(",", ".")), int(multi.group(1))
    return None, None


def _follow_merged_into(cur, manufacturer_id: int) -> int:
    cur.execute(
        """WITH RECURSIVE chain AS (
            SELECT id, merged_into, 0 AS depth FROM manufacturers WHERE id = %s
            UNION ALL
            SELECT m.id, m.merged_into, c.depth + 1 FROM manufacturers m JOIN chain c ON m.id = c.merged_into
            WHERE c.merged_into IS NOT NULL AND c.depth < 16
        ) SELECT id FROM chain WHERE merged_into IS NULL ORDER BY depth DESC LIMIT 1""",
        (manufacturer_id,),
    )
    row = cur.fetchone()
    return row[0] if row else manufacturer_id


def resolve_manufacturer_id(
    conn, raw_manufacturer: Optional[str], cache: Optional[dict] = None
) -> Optional[int]:
    alias = normalize_string(raw_manufacturer)
    if not alias or not (
        alias := re.sub(r"\s+", " ", _LEGAL_SUFFIX_RE.sub(" ", alias)).strip()
    ):
        return None
    if cache is not None and alias in cache:
        return cache[alias]
    with conn.cursor() as cur:
        cur.execute(
            "SELECT manufacturer_id FROM manufacturer_aliases WHERE alias = %s",
            (alias,),
        )
        if row := cur.fetchone():
            cid = _follow_merged_into(cur, row[0])
            if cid != row[0]:
                cur.execute(
                    "UPDATE manufacturer_aliases SET manufacturer_id = %s WHERE alias = %s",
                    (cid, alias),
                )
            if cache is not None:
                cache[alias] = cid
            return cid
        cur.execute(
            "INSERT INTO manufacturers (canonical_name, display_name) VALUES (%s, %s) "
            "ON CONFLICT (canonical_name) DO UPDATE SET canonical_name = EXCLUDED.canonical_name RETURNING id",
            (alias, str(raw_manufacturer).strip()),
        )
        mfr_id = _follow_merged_into(cur, cur.fetchone()[0])
        cur.execute(
            "INSERT INTO manufacturer_aliases (alias, manufacturer_id) VALUES (%s, %s) "
            "ON CONFLICT (alias) DO UPDATE SET manufacturer_id = EXCLUDED.manufacturer_id",
            (alias, mfr_id),
        )
    if cache is not None:
        cache[alias] = mfr_id
    return mfr_id


def estimate_tokens(batch: List[dict]) -> int:
    return (
        900
        + sum(len(f"{i + 1}. {p['name']}\n") for i, p in enumerate(batch)) // 4
        + len(batch) * 120
    )


async def extract_batch(
    batch: List[dict], client: genai.Client, model_id: str, estimated_tokens: int
) -> List[ProductFeatures]:
    body = "\n".join(
        f"{i}. Name: {p['name']}\n   Context: {' / '.join(x for x in (p.get('market'), p.get('sub_category')) if x) or 'n/a'}"
        for i, p in enumerate(batch, 1)
    )
    response = await call_with_retries(
        lambda: asyncio.to_thread(
            client.models.generate_content,
            model=model_id,
            contents=f"{PROMPT}\n\nPRODUCTS ({len(batch)}):\n{body}",
            config=genai.types.GenerateContentConfig(
                temperature=0.0,
                response_mime_type="application/json",
                response_schema=BatchFeatures,
            ),
        ),
        rate_limiter=rate_limiter,
        estimated_tokens=estimated_tokens,
        attempts=RETRY_ATTEMPTS,
        label="extract-features",
    )
    parsed = BatchFeatures(**json.loads(response.text))
    by_index = {item.index: item for item in parsed.products}
    return [
        by_index.get(pos)
        or (parsed.products[pos - 1] if len(parsed.products) == len(batch) else None)
        for pos in range(1, len(batch) + 1)
    ]  # type: ignore[misc]


def build_row(product: dict, features: Optional[ProductFeatures]) -> dict:
    raw_name = product.get("name") or ""
    if features is None:
        return {
            "id": product["id"],
            "manufacturer_raw": None,
            "product_name": None,
            "quantity_value": None,
            "quantity_unit": None,
            "quantity_raw": None,
            "is_fluid": None,
            "metadata": None,
            "features_confidence": 0.0,
            "failed": True,
        }
    qval = features.quantity_value
    qunit = features.quantity_unit
    pack = features.pack_count or 1
    if qval is None:
        fb_val, fb_pack = parse_multipack_from_name(raw_name)
        if fb_val is not None:
            qval = fb_val
            pack = fb_pack or 1
            m1 = _QTY_TOKEN_RE.search(raw_name)
            m2 = _MULTIPACK_RE.search(raw_name)
            src = m1.group(0) if m1 else (raw_name[m2.end() :] if m2 else "")
            um = re.search(
                r"(?:^\s*|\b)(кг|kg|kgs|гр|г|g|grs|мл|ml|mls|л|l|lt|ком|пар|парчиња|pcs)\b",
                src,
                re.IGNORECASE,
            )
            qunit = um.group(1) if um else "pcs"

    is_fluid = (
        False
        if (
            features.is_fluid
            and str(qunit or "").lower().strip(".")
            in ("g", "gr", "г", "гр", "kg", "кг")
            and _DRY_GOODS_RE.search(raw_name)
        )
        else features.is_fluid
    )
    fval, funit = canonical_quantity(qval, qunit, pack, is_fluid)
    metadata = {
        e.key.strip(): e.value.strip() for e in (features.metadata or []) if e.key
    }
    if pack > 1:
        metadata.setdefault("pack_count", str(pack))

    norm_raw = normalize_string(raw_name) or ""
    explicit_count = _EXPLICIT_COUNT_RE.search(norm_raw)
    if explicit_count and funit in (None, "pcs"):
        fval = int(explicit_count.group(1))
        funit = "pcs"
        pack = 1
        qval = float(fval)
        qunit = "pcs"
        metadata.pop("pack_count", None) if fval == 1 else metadata.__setitem__(
            "pack_count", str(fval)
        )
    elif funit == "pcs" and (
        _DIMENSION_RE.search(norm_raw) or _MULTIPLIER_RE.search(norm_raw)
    ):
        fval = None
        funit = None
        pack = 1
        qval = None
        metadata.pop("pack_count", None)

    qraw = (
        f"{qval:g} {qunit or ''}{' x' + str(pack) if pack > 1 else ''}".strip()
        if (fval is not None and qval is not None)
        else None
    )
    return {
        "id": product["id"],
        "raw_name": raw_name,
        "manufacturer_raw": features.manufacturer,
        "product_name": clean_product_name(
            features.product_name or raw_name, raw_name, features.manufacturer, metadata
        ),
        "quantity_value": fval,
        "quantity_unit": funit,
        "quantity_raw": qraw,
        "is_fluid": is_fluid,
        "metadata": metadata or None,
        "features_confidence": float(features.confidence),
        "failed": False,
    }


async def extract_all(
    products: List[dict], model_id: str, batch_size: int, concurrency: int
) -> List[dict]:
    api_key = os.getenv("GOOGLE_API_KEY")
    if not api_key:
        raise ValueError("GOOGLE_API_KEY not found in environment")
    client = genai.Client(api_key=api_key)
    batches = [
        products[i : i + batch_size] for i in range(0, len(products), batch_size)
    ]
    sem = asyncio.Semaphore(concurrency)
    results = []
    done = 0
    failed = 0
    started = time.time()

    async def run(batch: List[dict]) -> None:
        nonlocal done, failed
        async with sem:
            try:
                features = await extract_batch(
                    batch, client, model_id, estimate_tokens(batch)
                )
            except Exception as exc:  # noqa: BLE001
                failed, done = failed + len(batch), done + len(batch)
                print(
                    f"   x batch failed ({len(batch)} products, left for retry): {exc}"
                )
                return
            rows = [build_row(p, item) for p, item in zip(batch, features)]
            failed, done = (
                failed + sum(1 for r in rows if r["failed"]),
                done + len(batch),
            )
            results.extend(rows)
            elapsed = time.time() - started
            print(
                f"   {done:,}/{len(products):,} ({done * 100 // max(len(products), 1)}%) | {done / elapsed if elapsed else 0:.1f}/s"
            )

    await asyncio.gather(*(run(b) for b in batches))
    print(f"\n   Batches: {len(batches)} | products failed/unaligned: {failed:,}")
    return results


def load_products(
    conn,
    limit: Optional[int],
    sample: Optional[int],
    ids: Optional[List[str]],
    reprocess: bool,
) -> List[dict]:
    where = [
        "name IS NOT NULL",
        "name <> ''",
        "COALESCE(main_category, '') <> ALL(%s::text[])",
        "COALESCE(sub_category, '') <> ALL(%s::text[])",
    ]
    params: list = [list(SKIP_MAIN_CATEGORIES), list(SKIP_SUB_CATEGORIES)]
    if not reprocess:
        where.append("features_extracted_at IS NULL")
    if ids:
        where.append("id = ANY(%s::uuid[])")
        params.append(ids)
    query = f"SELECT id, name, market, main_category, sub_category FROM products WHERE {' AND '.join(where)} {'ORDER BY random()' if sample else 'ORDER BY id'}"
    if row_limit := (sample or limit):
        query += " LIMIT %s"
        params.append(int(row_limit))
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(query, params)
        return [dict(row) for row in cur.fetchall()]


def load_manufacturer_cache(conn) -> dict[str, int]:
    with conn.cursor() as cur:
        cur.execute("SELECT id, canonical_name, merged_into FROM manufacturers")
        mfrs = cur.fetchall()
        cur.execute("SELECT alias, manufacturer_id FROM manufacturer_aliases")
        aliases = cur.fetchall()
    merged_into = {mfr_id: target for mfr_id, _, target in mfrs}

    def follow(mfr_id: int) -> int:
        curr = mfr_id
        for _ in range(16):
            if (nxt := merged_into.get(curr)) is None:
                break
            curr = nxt
        return curr

    cache = {canon: follow(mfr_id) for mfr_id, canon, _ in mfrs if canon}
    for alias, mfr_id in aliases:
        if alias:
            cache[alias] = follow(mfr_id)
    return cache


def save_features(conn, rows: List[dict]) -> int:
    if not rows:
        return 0
    now = datetime.now()
    cache = load_manufacturer_cache(conn)
    payload = []
    with conn.cursor() as cur:
        cur.execute(
            "SELECT id, canonical_name FROM manufacturers WHERE merged_into IS NULL"
        )
        canonical_by_id = {mfr_id: cname for mfr_id, cname in cur.fetchall() if cname}
    for row in rows:
        mfr_id = resolve_manufacturer_id(conn, row["manufacturer_raw"], cache)
        prod_name = row["product_name"]
        if prod_name and mfr_id in canonical_by_id and row["manufacturer_raw"]:
            raw_mfr_toks = set(
                (normalize_string(row["manufacturer_raw"]) or "").split()
            )
            canon_toks = set(canonical_by_id[mfr_id].split())
            if raw_mfr_toks and raw_mfr_toks < canon_toks:
                stripped = [
                    t for t in prod_name.split() if t not in (canon_toks - raw_mfr_toks)
                ]
                prod_name = (
                    " ".join(stripped) if any(len(t) >= 3 for t in stripped) else None
                )
        nk, ns, vk = compute_keys(
            prod_name, row.get("raw_name") or prod_name, row["metadata"]
        )
        payload.append(
            (
                str(row["id"]),
                mfr_id,
                prod_name,
                row["quantity_value"],
                row["quantity_unit"],
                row["quantity_raw"],
                row["is_fluid"],
                json.dumps(row["metadata"], ensure_ascii=False)
                if row["metadata"]
                else None,
                row["features_confidence"],
                FEATURES_VERSION,
                now,
                nk,
                ns,
                vk,
                json.dumps(
                    variant_dict(row["metadata"]), ensure_ascii=False, sort_keys=True
                ),
                KEY_VERSION,
            )
        )
    with conn.cursor() as cur:
        execute_values(
            cur,
            """UPDATE products AS p SET
                manufacturer_id = v.manufacturer_id, product_name = v.product_name, quantity_value = v.quantity_value,
                quantity_unit = v.quantity_unit, quantity_raw = v.quantity_raw, is_fluid = v.is_fluid,
                metadata = v.metadata::jsonb, features_confidence = v.features_confidence,
                features_version = v.features_version, features_extracted_at = v.extracted_at,
                product_name_key = v.product_name_key, product_name_sorted = v.product_name_sorted,
                variant_key = v.variant_key, variant = v.variant::jsonb, grouping_keys_version = v.grouping_keys_version, group_id = NULL
            FROM (VALUES %s) AS v(id, manufacturer_id, product_name, quantity_value, quantity_unit, quantity_raw, is_fluid,
                metadata, features_confidence, features_version, extracted_at, product_name_key, product_name_sorted, variant_key, variant, grouping_keys_version)
            WHERE p.id = v.id::uuid""",
            payload,
            page_size=500,
            template="(%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        )
    conn.commit()
    return len(payload)


def print_rows(products: List[dict], rows: List[dict], limit: int = 40) -> None:
    by_id = {str(p["id"]): p for p in products}
    print("\n" + "=" * 80)
    for row in rows[:limit]:
        src = by_id.get(str(row["id"]), {})
        print(
            f"\nRAW: {src.get('name')} ({src.get('market')} | {src.get('main_category')} / {src.get('sub_category')})"
        )
        if row["failed"]:
            print("  FAILED: left for retry")
        else:
            for f in (
                "manufacturer_raw",
                "product_name",
                "quantity_value",
                "quantity_unit",
                "quantity_raw",
                "is_fluid",
                "metadata",
                "features_confidence",
            ):
                print(f"  {f:<20}: {row[f]}")
    print("=" * 80 + f"\nshowing {min(len(rows), limit)} of {len(rows)} extracted rows")


async def main() -> int:
    p = argparse.ArgumentParser(
        description="Extract product features (manufacturer, name, quantity)."
    )
    p.add_argument("--limit", type=int, default=None, help="Process at most N products")
    p.add_argument("--sample", type=int, default=None, help="Process N random products")
    p.add_argument(
        "--ids", type=str, default=None, help="Comma-separated product UUIDs"
    )
    p.add_argument(
        "--dry-run", action="store_true", help="Print results without writing to DB"
    )
    p.add_argument(
        "--reprocess", action="store_true", help="Include already-extracted rows"
    )
    p.add_argument("--batch-size", type=int, default=DEFAULT_BATCH_SIZE)
    p.add_argument("--concurrency", type=int, default=DEFAULT_CONCURRENCY)
    p.add_argument("--model", type=str, default=DEFAULT_MODEL)
    args = p.parse_args()
    load_dotenv(find_dotenv())
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except (AttributeError, OSError):
        pass
    ids = [v.strip() for v in args.ids.split(",") if v.strip()] if args.ids else None
    conn = connect_to_db()
    try:
        if not (
            products := load_products(
                conn, args.limit, args.sample, ids, args.reprocess
            )
        ):
            print("Nothing to extract; every groupable product already has features.")
            return 0
        print(
            f"Extracting features for {len(products):,} products (model={args.model}, batch={args.batch_size}, concurrency={args.concurrency}, dry_run={args.dry_run})"
        )
        rows = [
            r
            for r in await extract_all(
                products, args.model, args.batch_size, args.concurrency
            )
            if not r["failed"]
        ]
        print_rows(products, rows)
        print(
            "\nDRY RUN: nothing written to database."
            if args.dry_run
            else f"\n[saved] Updated {save_features(conn, rows):,} rows (features_version={FEATURES_VERSION})"
        )
        stats = rate_limiter.get_stats()
        print(
            f"API requests: {stats['total_requests']:,} | tokens: {stats['total_tokens']:,}"
        )
        return 0
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
