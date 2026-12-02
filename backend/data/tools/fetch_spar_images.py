"""Fetch and attach product images for SPAR / DESPAR products.

Sources (in strict priority order):
  1. Hillcrest Kwikspar (`https://hillcrestkwikspar.co.za/shop/...`) — SPAR private-label catalog
  2. OpenFoodFacts (`https://search.openfoodfacts.org` + `https://world.openfoodfacts.org/api/v2/product/{code}`)
     plus OpenProductsFacts / OpenBeautyFacts for non-food SPAR items.

Matches are verified cross-lingually (Macedonian Cyrillic -> English / Italian / German / Dutch / Croatian)
via Gemini (`RateLimiter` + `call_with_retries`) with per-item candidate validation so index shifts or
hallucinated IDs are structurally impossible.

Downloaded images are normalized to WebP, stored content-addressed in `public.image_blobs`, linked in
`public.product_images` (with `source` = `'hillcrest_spar'` or `'openfoodfacts'`), attached to
`public.groups` (only when `image_sha256 IS NULL`), and surfaced via `refresh_read_views()`.

Optional `.env` settings for OpenFoodFacts if rate-limited:
  - `OFF_COOKIE`        — raw Cookie header string from a logged-in world.openfoodfacts.org session
  - `OFF_USER_ID` / `OFF_PASSWORD` — HTTP Basic credentials for OpenFoodFacts API

Usage:
    python -m backend.data.tools.fetch_spar_images --dry-run
    python -m backend.data.tools.fetch_spar_images --apply
    python -m backend.data.tools.fetch_spar_images --apply --cache-dir <dir>
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import io
import json
import os
import re
import time
import unicodedata
from collections import defaultdict
from pathlib import Path
from typing import Any, List, Literal, Optional

import requests
from bs4 import BeautifulSoup
from dotenv import find_dotenv, load_dotenv
from google import genai
from psycopg2.extras import RealDictCursor
from pydantic import BaseModel, Field

from backend.data.RateLimiter import (
    TEXT_MODEL_RPM_LIMIT,
    TEXT_MODEL_SCOPE,
    TEXT_MODEL_TPM_LIMIT,
    call_with_retries,
    get_rate_limiter,
)
from backend.data.db_utils import connect_to_db, refresh_read_views

try:
    from PIL import Image, ImageOps
except ImportError:  # pragma: no cover - optional fallback
    Image = None  # type: ignore[assignment]
    ImageOps = None  # type: ignore[assignment]

HILLCREST_CHEESE_URL = "https://hillcrestkwikspar.co.za/shop/product-category/cheese"
HILLCREST_SEARCH_URL = "https://hillcrestkwikspar.co.za/shop/searchproduct"
OFF_SAL_URL = "https://search.openfoodfacts.org/search"
OFF_PRODUCT_URL = "https://world.openfoodfacts.org/api/v2/product/{code}.json"

SOURCE_HILLCREST = "hillcrest_spar"
SOURCE_OFF = "openfoodfacts"

# Non-SPAR third-party brands whose raw `spar` ERP name includes `ДЕСПАР` (as importer)
# or a substring/abbreviation typo like `ПАЛМОЛИВ ГЕЛ ЗА СПАР. БЛУМ`.
EXCLUDED_THIRD_PARTY_MANUFACTURERS = ("палмолив", "балоко", "баули", "маина")

SPAR_WORD_RE = re.compile(r"\bspar\b", re.IGNORECASE)
SPARLETTA_RE = re.compile(r"\bspar[\s-]?letta\b", re.IGNORECASE)
_QTY_RE = re.compile(
    r"(\d+(?:[.,]\d+)?)\s*(kg|g|gr|gm|ml|cl|dl|l|lt|pcs|pack|s|'s|tabs?|tablets?|rolls?)\b",
    re.IGNORECASE,
)

_STOPWORDS = {
    "spar", "despar", "s", "budget", "home", "care", "good", "living", "goodliving",
    "in", "with", "and", "of", "the", "for", "a", "an", "de", "di", "al", "alla", "con",
    "da", "del", "della", "per", "e", "ed", "i", "il", "la", "le", "mit", "und", "aus",
    "von", "zu", "zum", "zur", "der", "die", "das", "sa", "od", "za", "na", "vo", "so",
    "sk", "by", "added", "style", "original", "classic", "premium", "extra", "bio",
    "organic", "eco", "fresh", "natural", "pack", "x", "en", "xx",
}

SAL_BRAND_QUERIES = (
    (
        'brands:"xx:despar" OR brands:"xx:Despar" OR brands:"despar" '
        'OR brands:"xx:despar-premium" OR brands:"xx:despar-vital" OR brands:"xx:despar-veggie"'
    ),
    (
        'brands:"xx:spar" OR brands:"spar" OR brands:"xx:Spar" '
        'OR brands:"xx:spar-natur-pur" OR brands:"xx:spar-premium" '
        'OR brands:"xx:s-budget" OR brands:"xx:spar-vital" OR brands:"xx:spar-enjoy"'
    ),
)

MAX_IMAGE_DIM = 800
WEBP_QUALITY = 85
MIN_IMAGE_BYTES = 1000
ALLOWED_IMAGE_TYPES = ("image/jpeg", "image/png", "image/webp", "image/avif")


def _default_model_id() -> str:
    model = os.getenv("GEMINI_MODEL", "gemini-3.1-flash-lite-preview")
    if model == "gemini-3.1-flash-lite":
        return "gemini-3.1-flash-lite-preview"
    return model


# ---------------------------------------------------------------------------
# Text & quantity normalization
# ---------------------------------------------------------------------------
def strip_accents(text: str) -> str:
    nfkd = unicodedata.normalize("NFKD", text or "")
    return "".join(ch for ch in nfkd if not unicodedata.combining(ch))


def tokenize(text: str) -> set[str]:
    s = strip_accents(text).lower()
    s = re.sub(r"\bsk\d{6,}\b", " ", s)
    s = re.sub(r"[^a-z0-9]+", " ", s)
    toks: set[str] = set()
    for t in s.split():
        if len(t) <= 1 or t in _STOPWORDS or t.isdigit():
            continue
        toks.add(t)
        if len(t) > 4 and t.endswith("es"):
            toks.add(t[:-2])
        elif len(t) > 3 and t.endswith("s"):
            toks.add(t[:-1])
        elif len(t) > 4 and t.endswith("i"):
            toks.add(t[:-1])
    return toks


def parse_base_qty(text: str) -> tuple[Optional[str], Optional[float]]:
    m = _QTY_RE.search(text or "")
    if not m:
        return None, None
    val = float(m.group(1).replace(",", "."))
    u = m.group(2).lower()
    if u == "kg":
        return "mass_vol", val * 1000.0
    if u in ("g", "gr", "gm"):
        return "mass_vol", val
    if u in ("l", "lt"):
        return "mass_vol", val * 1000.0
    if u == "dl":
        return "mass_vol", val * 100.0
    if u == "cl":
        return "mass_vol", val * 10.0
    if u == "ml":
        return "mass_vol", val
    return "pcs", val


def group_base_qty(group: dict) -> tuple[Optional[str], Optional[float]]:
    v = group.get("qty_val")
    u = (group.get("qty_unit") or "").lower()
    if v is not None and u:
        if u in ("kg", "l"):
            return "mass_vol", float(v) * 1000.0
        if u in ("g", "ml"):
            return "mass_vol", float(v)
        if u == "pcs":
            return "pcs", float(v)
    return parse_base_qty(" ".join(group.get("raw_names") or []))


def is_spar_brand_hillcrest_title(title: str) -> bool:
    """Return True only for SPAR private-label products on Hillcrest Kwikspar."""
    return bool(SPAR_WORD_RE.search(title or "")) and not bool(SPARLETTA_RE.search(title or ""))


def hillcrest_full_image_url(thumb_url: str) -> str:
    """Convert a Hillcrest `/thumb_<file>` URL into the full-size image URL."""
    if not thumb_url:
        return ""
    return thumb_url.replace("/thumb_", "/") if "/thumb_" in thumb_url else thumb_url


def parse_hillcrest_html(html_str: str) -> list[dict]:
    """Extract SPAR-brand product cards (title, url, thumb, full image_url) from Hillcrest HTML."""
    soup = BeautifulSoup(html_str or "", "html.parser")
    out: list[dict] = []
    for box in soup.select(".product-box"):
        a = box.find("a", id=lambda x: x and x.startswith("special-link")) or box.find(
            "a", href=lambda h: h and "/shop/product/" in h
        )
        if not a:
            continue
        href = (a.get("href") or "").strip()
        h2 = box.find("h2")
        title = h2.get_text(" ", strip=True) if h2 else ""
        img = box.find("img")
        thumb = ((img.get("src") or img.get("data-src") or "").strip()) if img else ""
        if not (href and title and thumb):
            continue
        if not is_spar_brand_hillcrest_title(title):
            continue
        out.append(
            {
                "title": title,
                "url": href,
                "thumb": thumb,
                "image_url": hillcrest_full_image_url(thumb),
            }
        )
    return out


# ---------------------------------------------------------------------------
# HTTP catalog fetchers
# ---------------------------------------------------------------------------
def _make_off_session() -> requests.Session:
    sess = requests.Session()
    headers = {"User-Agent": "CenaPlus/1.0 (https://cenaplus.net)"}
    cookie = (os.getenv("OFF_COOKIE") or "").strip()
    if cookie:
        headers["Cookie"] = cookie
    sess.headers.update(headers)
    user_id = (os.getenv("OFF_USER_ID") or "").strip()
    password = (os.getenv("OFF_PASSWORD") or "").strip()
    if user_id and password:
        sess.auth = (user_id, password)
    return sess


def fetch_hillcrest_catalog(timeout: tuple[int, int] = (10, 60)) -> list[dict]:
    """Fetch all SPAR-brand products from Hillcrest Kwikspar (global search + cheese category)."""
    sess = requests.Session()
    sess.headers.update({"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"})
    resp = sess.get(HILLCREST_CHEESE_URL, timeout=timeout)
    resp.raise_for_status()
    soup = BeautifulSoup(resp.text, "html.parser")
    meta = soup.find("meta", {"name": "csrf-token"})
    if not meta or not meta.get("content"):
        raise RuntimeError("Hillcrest Kwikspar CSRF token not found")
    headers = {
        "X-CSRF-TOKEN": meta["content"],
        "X-Requested-With": "XMLHttpRequest",
        "Referer": HILLCREST_CHEESE_URL,
    }

    by_url: dict[str, dict] = {}
    for label, payload in (
        ("global_spar", {"productname": "spar", "category_slug": "", "orderBy": "", "reference": "", "pageno": 20, "globalsearch": "true"}),
        ("cat_cheese", {"productname": "", "category_slug": "cheese", "orderBy": "", "reference": "", "pageno": 5, "globalsearch": "false"}),
    ):
        r = sess.post(HILLCREST_SEARCH_URL, headers=headers, data=payload, timeout=timeout)
        r.raise_for_status()
        d = r.json()
        parsed = parse_hillcrest_html(d.get("html", ""))
        for item in parsed:
            by_url[item["url"]] = item
        print(f"[hillcrest:{label}] totalProduct={d.get('totalProduct')} spar_kept={len(parsed)}", flush=True)

    return list(by_url.values())


def fetch_off_catalog() -> list[dict]:
    """Fetch all SPAR/Despar products with front photos from OpenFoodFacts Search-a-licious + OPF/OBF."""
    sess = _make_off_session()
    by_code: dict[str, dict] = {}

    for idx, bq in enumerate(SAL_BRAND_QUERIES, 1):
        q = f'({bq}) AND states:"en:front-photo-selected"'
        page = 1
        while page <= 20:
            r = sess.get(
                OFF_SAL_URL,
                params={
                    "q": q,
                    "page_size": 500,
                    "page": page,
                    "fields": "code,brands,product_name,generic_name,quantity,categories,lang",
                },
                timeout=30,
            )
            r.raise_for_status()
            d = r.json()
            hits = d.get("hits") or []
            for h in hits:
                code = str(h.get("code") or "").strip()
                if not code:
                    continue
                by_code[code] = {
                    "code": code,
                    "brands": h.get("brands") or [],
                    "product_name": h.get("product_name") or "",
                    "generic_name": h.get("generic_name") or "",
                    "quantity": h.get("quantity") or "",
                    "categories": h.get("categories") or [],
                    "lang": h.get("lang") or "",
                    "source_db": "off",
                }
            print(
                f"[off:sal#{idx} p={page}] hits={len(hits)} total={d.get('count')} unique={len(by_code)}",
                flush=True,
            )
            if len(hits) < 500 or page * 500 >= int(d.get("count") or 0):
                break
            page += 1
            time.sleep(0.15)

    for domain, db_tag in (
        ("world.openproductsfacts.org", "opf"),
        ("world.openbeautyfacts.org", "obf"),
    ):
        for btag in ("spar", "despar"):
            try:
                r = sess.get(
                    f"https://{domain}/api/v2/search",
                    params={
                        "brands_tags": btag,
                        "page_size": 100,
                        "fields": "code,brands,product_name,quantity,image_front_url,image_url,categories_tags",
                    },
                    timeout=20,
                )
                if r.status_code != 200:
                    continue
                for p in r.json().get("products") or []:
                    code = str(p.get("code") or "").strip()
                    img = p.get("image_front_url") or p.get("image_url") or ""
                    if code and img:
                        by_code[code] = {
                            "code": code,
                            "brands": [b.strip() for b in (p.get("brands") or "").split(",") if b.strip()],
                            "product_name": p.get("product_name") or "",
                            "generic_name": "",
                            "quantity": p.get("quantity") or "",
                            "categories": p.get("categories_tags") or [],
                            "lang": "",
                            "image_url": img,
                            "source_db": db_tag,
                        }
            except Exception as exc:
                print(f"[{db_tag}:{btag}] skipped: {exc}", flush=True)

    return list(by_code.values())


def resolve_off_image_url(sess: requests.Session, item: dict) -> Optional[str]:
    """Return the front image URL for an OFF/OPF/OBF item, querying `/api/v2/product/{code}` if needed."""
    if item.get("image_url"):
        return item["image_url"]
    code = str(item.get("code") or "").strip()
    if not code:
        return None
    url = OFF_PRODUCT_URL.format(code=code)
    time.sleep(0.55)  # stay comfortably under OFF's 100 req/min product-read limit
    for attempt in range(4):
        try:
            r = sess.get(url, params={"fields": "image_front_url,image_url"}, timeout=20)
            if r.status_code == 200:
                prod = r.json().get("product") or {}
                img = prod.get("image_front_url") or prod.get("image_url")
                return str(img).strip() if img else None
            if r.status_code in (429, 500, 502, 503, 504):
                wait = 2.0 * (attempt + 1)
                print(f"  [off:{code}] HTTP {r.status_code}, retrying in {wait:.0f}s...", flush=True)
                time.sleep(wait)
                continue
            return None
        except requests.RequestException:
            time.sleep(1.5 * (attempt + 1))
    return None


# ---------------------------------------------------------------------------
# Candidate scoring & Gemini verification schemas
# ---------------------------------------------------------------------------
def score_candidate(
    q_tokens: set[str],
    q_prefixes: set[str],
    name_tokens: set[str],
    name_prefixes: set[str],
    cat_tokens: set[str],
    q_qty: tuple[Optional[str], Optional[float]],
    c_qty: tuple[Optional[str], Optional[float]],
    brand_boost: float = 0.0,
) -> float:
    if not q_tokens or (not name_tokens and not cat_tokens):
        return 0.0
    name_exact = q_tokens & name_tokens
    cat_exact = (q_tokens - name_exact) & cat_tokens
    name_prefix_hits = len((q_prefixes & name_prefixes) - {t[:5] for t in name_exact if len(t) >= 5})
    score = len(name_exact) * 2.5 + name_prefix_hits * 0.8 + len(cat_exact) * 0.7
    if score <= 0:
        return 0.0
    score = score / (1.0 + 0.08 * len(name_tokens))
    qk, qv = q_qty
    ck, cv = c_qty
    if qk and ck and qk == ck and qv and cv:
        ratio = max(qv, cv) / max(1e-6, min(qv, cv))
        if ratio <= 1.05:
            score += 1.4
        elif ratio <= 1.25:
            score += 0.6
    score += brand_boost
    return score


class ExpandedItem(BaseModel):
    group_id: str = Field(description="Exact group_id echoed from input")
    english: str = Field(description="Concise English product name + flavor/variant (without SPAR/Despar)")
    keywords: List[str] = Field(
        description="8-16 lowercase search tokens in English, Italian, German, Dutch/Croatian"
    )
    brand_hint: Literal["despar", "spar"] = Field(description="'despar' if raw name says ДЕСПАР, else 'spar'")


class BatchExpanded(BaseModel):
    items: List[ExpandedItem]


class VerifiedMatch(BaseModel):
    group_id: str = Field(description="Exact group_id echoed from input")
    source: Literal["hillcrest", "openfoodfacts", "none"] = Field(
        description="Pick 'hillcrest' FIRST if a Hillcrest candidate genuinely matches. Otherwise 'openfoodfacts' if an OFF candidate genuinely matches. Otherwise 'none'."
    )
    hillcrest_id: Optional[int] = Field(
        default=None,
        description="Numeric H# ID from THAT item's Hillcrest candidates when source=='hillcrest', else null",
    )
    off_codes: List[str] = Field(
        default_factory=list,
        description="Up to 3 ordered matching OFF barcodes from THAT item's OFF candidates (best first) when source=='openfoodfacts', else []",
    )
    confidence: Literal["high", "medium", "low"] = Field(
        description="'high' = clear same product & variant/flavor; 'medium' = same product with minor size/wording difference; 'low' = none/uncertain"
    )
    reason: str = Field(description="Brief justification (<=15 words)")


class BatchVerified(BaseModel):
    matches: List[VerifiedMatch]


def align_verified_matches(
    batch: list[tuple[dict, Optional[ExpandedItem], list[tuple[int, dict]], list[dict]]],
    parsed_matches: list[VerifiedMatch],
) -> list[dict]:
    """Align model output strictly by `group_id` and validate candidate IDs against each item's OWN shortlist."""
    by_gid = {m.group_id.strip(): m for m in parsed_matches if m.group_id}
    out: list[dict] = []
    for g, exp, top_hc, top_off in batch:
        gid = g["group_id"]
        item_hc_map = {idx: it for idx, it in top_hc}
        item_off_map = {str(it["code"]): it for it in top_off}
        m = by_gid.get(gid)

        rec: dict[str, Any] = {
            "group_id": gid,
            "name": g["name"],
            "raw_names": g["raw_names"],
            "main_category": g["main_category"],
            "sub_category": g["sub_category"],
            "in_stock": g["in_stock"],
            "product_ids": g["product_ids"],
            "english": exp.english if exp else "",
            "source": "none",
            "confidence": "low",
            "reason": "no model output",
            "hillcrest": None,
            "off_candidates": [],
        }
        if m is None:
            out.append(rec)
            continue

        rec["confidence"] = m.confidence
        rec["reason"] = m.reason
        if m.source == "hillcrest" and m.hillcrest_id is not None and m.hillcrest_id in item_hc_map:
            rec["source"] = "hillcrest"
            rec["hillcrest"] = item_hc_map[m.hillcrest_id]
        elif m.source == "openfoodfacts":
            valid_off = [item_off_map[str(c)] for c in (m.off_codes or []) if str(c) in item_off_map]
            if valid_off:
                rec["source"] = "openfoodfacts"
                rec["off_candidates"] = valid_off
            else:
                rec["source"] = "none"
                rec["confidence"] = "low"
                rec["reason"] = "off code not in item shortlist"
        else:
            rec["source"] = "none"
            rec["confidence"] = "low"
        out.append(rec)
    return out


# ---------------------------------------------------------------------------
# DB query for target SPAR/DESPAR unimaged groups
# ---------------------------------------------------------------------------
def load_target_spar_groups(conn, *, include_imaged: bool = False) -> list[dict]:
    image_clause = "" if include_imaged else "AND g.image_sha256 IS NULL"
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(
            f"""
            WITH spar_mfr AS (
                SELECT id FROM manufacturers WHERE lower(canonical_name) = 'спар'
            ),
            target_groups AS (
                SELECT DISTINCT g.id
                FROM groups g
                JOIN products p ON p.group_id = g.id
                LEFT JOIN manufacturers m ON m.id = g.manufacturer_id
                WHERE TRUE
                  {image_clause}
                  AND (
                      g.manufacturer_id IN (SELECT id FROM spar_mfr)
                      OR (
                          p.market = 'spar'
                          AND lower(p.name) ~ '(^|[^а-шa-z])(спар|spar|деспар|despar)([^а-шa-z]|$)'
                          AND COALESCE(lower(m.canonical_name), '') <> ALL(%s)
                      )
                  )
            )
            SELECT g.id::text AS group_id,
                   g.name,
                   g.product_name,
                   g.quantity_value::float AS qty_val,
                   g.quantity_unit AS qty_unit,
                   g.main_category,
                   g.sub_category,
                   g.manufacturer_id,
                   m.canonical_name AS manufacturer,
                   bool_or(p.in_stock) AS in_stock,
                   array_agg(p.id::text ORDER BY p.in_stock DESC, p.id) AS product_ids,
                   array_agg(DISTINCT p.name ORDER BY p.name) AS raw_names
            FROM target_groups tg
            JOIN groups g ON g.id = tg.id
            JOIN products p ON p.group_id = g.id
            LEFT JOIN manufacturers m ON m.id = g.manufacturer_id
            GROUP BY g.id, g.name, g.product_name, g.quantity_value, g.quantity_unit,
                     g.main_category, g.sub_category, g.manufacturer_id, m.canonical_name
            ORDER BY g.main_category, g.sub_category, g.name
            """,
            (list(EXCLUDED_THIRD_PARTY_MANUFACTURERS),),
        )
        return [dict(row) for row in cur.fetchall()]


# ---------------------------------------------------------------------------
# Phase A + B + C matching pipeline
# ---------------------------------------------------------------------------
async def expand_targets(
    client: genai.Client,
    rate_limiter,
    targets: list[dict],
    cache_path: Optional[Path] = None,
) -> dict[str, ExpandedItem]:
    if cache_path and cache_path.exists():
        raw = json.loads(cache_path.read_text(encoding="utf-8"))
        # Accept cached dicts with or without group_id field
        loaded: dict[str, ExpandedItem] = {}
        for gid, val in raw.items():
            v = dict(val)
            v["group_id"] = gid
            loaded[gid] = ExpandedItem(**v)
        if all(t["group_id"] in loaded for t in targets):
            print(f"[phase-a] loaded {len(loaded)} cached multilingual expansions", flush=True)
            return loaded

    out: dict[str, ExpandedItem] = {}
    model_id = _default_model_id()
    batch_size = 60
    for start in range(0, len(targets), batch_size):
        batch = targets[start : start + batch_size]
        lines = [
            f"group_id={g['group_id']} | group={g['name']} | raw={' | '.join(g['raw_names'])} | cat={g['main_category']}/{g['sub_category']}"
            for g in batch
        ]
        prompt = (
            "Translate each Macedonian SPAR/DESPAR product into concise English plus 8-16 multilingual catalog "
            "search tokens (English, Italian, German, Dutch, Croatian). Echo `group_id` verbatim.\n"
            "Macedonian grocery glossary:\n"
            "- кашкавал = yellow semi-hard cheese (gouda/edam/emmental/maasdam); сирење = white cheese/cheese; урда = whey curd\n"
            "- виршли = frankfurters/wurstel; панцета = pancetta; шунка = ham/prosciutto cotto\n"
            "- блитва = swiss chard/bietole/mangold; карфиол = cauliflower/cavolfiore/blumenkohl\n"
            "- оризови галети = rice cakes/gallette di riso/reiswaffeln; овесни снегулки = oat flakes/haferflocken\n"
            "- пасирани домати = tomato passata; сецкани домати = diced/chopped tomatoes; доматно пире = tomato puree\n"
            "- песто сос = pesto; боранија = green beans/fagiolini; џем/мармалад = jam/confettura/konfiture\n"
            "- путер од кикиритки = peanut butter; кранчи = crunchy; фарситура карамел = caramel syrup/topping\n"
            "- лепчиња за хамбургер/хот дог = burger/hot dog buns/panini per hot dog; њоки = gnocchi; пишкоти = savoiardi\n"
            "- таблети за машина за садови = dishwasher tablets; сунгери за садови = sponge scourers\n"
            "- напиток од овес/соја/ориз = oat/soy/rice drink (bevanda di avena/soia/riso)\n\n"
            "Products:\n" + "\n".join(lines)
        )
        est_tokens = max(500, len(prompt) // 3 + len(batch) * 65)
        resp = await call_with_retries(
            lambda p=prompt: client.aio.models.generate_content(
                model=model_id,
                contents=p,
                config=genai.types.GenerateContentConfig(
                    temperature=0.0,
                    response_mime_type="application/json",
                    response_schema=BatchExpanded,
                ),
            ),
            rate_limiter=rate_limiter,
            estimated_tokens=est_tokens,
            attempts=5,
            label="spar-img-expand",
        )
        parsed = BatchExpanded(**json.loads(resp.text))
        for it in parsed.items:
            out[it.group_id.strip()] = it
        print(f"[phase-a] expanded {min(start + batch_size, len(targets))}/{len(targets)}", flush=True)

    if cache_path:
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        cache_path.write_text(
            json.dumps({k: v.model_dump() for k, v in out.items()}, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
    return out


async def match_targets(
    client: genai.Client,
    rate_limiter,
    targets: list[dict],
    expanded: dict[str, ExpandedItem],
    hc_items: list[dict],
    off_items: list[dict],
) -> list[dict]:
    hc_pre = []
    for i, it in enumerate(hc_items):
        toks = tokenize(it["title"])
        prefs = {t[:5] for t in toks if len(t) >= 5}
        hc_pre.append((i, toks, prefs, parse_base_qty(it["title"]), it))

    off_pre = []
    off_inv: dict[str, set[int]] = defaultdict(set)
    for idx, it in enumerate(off_items):
        name_txt = f"{it.get('product_name') or ''} {it.get('generic_name') or ''}"
        name_toks = tokenize(name_txt)
        name_prefs = {t[:5] for t in name_toks if len(t) >= 5}
        cat_toks = tokenize(" ".join(it.get("categories") or []))
        brands_lower = " ".join(it.get("brands") or []).lower()
        is_despar = "despar" in brands_lower
        qty = parse_base_qty(f"{it.get('quantity') or ''} {it.get('product_name') or ''}")
        off_pre.append((name_toks, name_prefs, cat_toks, qty, is_despar, it))
        for t in name_toks:
            off_inv[t].add(idx)
        for p in name_prefs:
            off_inv[f"p:{p}"].add(idx)

    shortlists = []
    for g in targets:
        exp = expanded.get(g["group_id"])
        q_toks: set[str] = set()
        if exp:
            q_toks |= tokenize(exp.english)
            for kw in exp.keywords:
                q_toks |= tokenize(kw)
        q_prefs = {t[:5] for t in q_toks if len(t) >= 5}
        q_qty = group_base_qty(g)
        want_despar = (exp.brand_hint == "despar") if exp else ("деспар" in " ".join(g["raw_names"]).lower())

        hc_scored = []
        for idx, c_toks, c_prefs, c_qty, it in hc_pre:
            sc = score_candidate(q_toks, q_prefs, c_toks, c_prefs, set(), q_qty, c_qty)
            if sc > 0.25:
                hc_scored.append((sc, idx, it))
        hc_scored.sort(key=lambda x: -x[0])
        top_hc = [(idx, it) for _, idx, it in hc_scored[:10]]

        cand_ids: set[int] = set()
        for t in q_toks:
            cand_ids |= off_inv.get(t, set())
        for p in q_prefs:
            cand_ids |= off_inv.get(f"p:{p}", set())

        off_scored = []
        for idx in cand_ids:
            n_toks, n_prefs, c_toks, c_qty, is_despar, it = off_pre[idx]
            b_boost = 0.8 if (want_despar and is_despar) else (0.15 if (not want_despar and not is_despar) else 0.0)
            sc = score_candidate(q_toks, q_prefs, n_toks, n_prefs, c_toks, q_qty, c_qty, brand_boost=b_boost)
            if sc > 0.65:
                off_scored.append((sc, it))
        off_scored.sort(key=lambda x: -x[0])
        top_off: list[dict] = []
        seen_sig: set[tuple] = set()
        for _, it in off_scored:
            sig = (
                (it.get("product_name") or "").strip().lower(),
                (it.get("quantity") or "").strip().lower(),
                "despar" in " ".join(it.get("brands") or []).lower(),
            )
            if sig in seen_sig:
                continue
            seen_sig.add(sig)
            top_off.append(it)
            if len(top_off) >= 16:
                break

        shortlists.append((g, exp, top_hc, top_off))

    model_id = _default_model_id()
    sem = asyncio.Semaphore(6)
    batch_size = 12
    batches = [shortlists[s : s + batch_size] for s in range(0, len(shortlists), batch_size)]

    async def verify_batch(b_idx: int, batch):
        blocks = []
        for g, exp, top_hc, top_off in batch:
            eng = exp.english if exp else ""
            raw = " | ".join(g["raw_names"])
            b = [
                f"=== group_id={g['group_id']} ===",
                f"MK Group: {g['name']} | Raw: {raw} | Cat: {g['main_category']}/{g['sub_category']} | EN: {eng}",
            ]
            if top_hc:
                b.append("Hillcrest Kwikspar candidates:")
                for hc_idx, it in top_hc:
                    b.append(f"  H{hc_idx}: {it['title']}")
            else:
                b.append("Hillcrest Kwikspar candidates: (none)")
            if top_off:
                b.append("OpenFoodFacts candidates:")
                for it in top_off:
                    br = ",".join(it.get("brands") or [])[:35]
                    pn = (it.get("product_name") or "").strip()
                    gn = (it.get("generic_name") or "").strip()
                    qt = (it.get("quantity") or "").strip()
                    cats = ",".join((it.get("categories") or [])[:3])
                    extra = f" ({gn})" if gn and gn.lower() != pn.lower() else ""
                    b.append(f"  OFF[{it['code']}]: [{br}] {pn}{extra} | qty={qt} | cats={cats}")
            else:
                b.append("OpenFoodFacts candidates: (none)")
            blocks.append("\n".join(b))

        prompt = (
            "Match each Macedonian SPAR/DESPAR product to the right product photo from:\n"
            "  1. Hillcrest Kwikspar (candidates H#)\n"
            "  2. OpenFoodFacts (candidates OFF[barcode])\n\n"
            "CRITICAL RULES:\n"
            "1. Echo `group_id` EXACTLY for every input item (one output entry per input group_id). Pick candidate IDs ONLY from that item's own candidate list.\n"
            "2. PRIORITY: Choose `source='hillcrest'` FIRST whenever a Hillcrest candidate is genuinely the SAME SPAR product (same food/item type & flavor/variety; moderate pack size difference is OK, e.g. SPAR Gouda 400g for SPAR Gouda, SPAR Corn Flakes 1kg for SPAR Corn Flakes 500g, SPAR Dishwasher Tablets 16s for SPAR Dishwasher Tablets 30s, SPAR Peach Slices in Syrup 410g for Peach Compote 425g, SPAR Caramel Flavoured Syrup 500g for Caramel Farsitura 500g, SPAR Whole Peeled Tomatoes, SPAR Diced Tomatoes, SPAR Peanut Butter, SPAR Jams, SPAR Stock Cubes, SPAR Foil/Clingwrap/Sponges/Tissues/Cotton Buds).\n"
            "3. FALLBACK: If NO Hillcrest candidate genuinely matches, choose `source='openfoodfacts'` ONLY if an OFF candidate is genuinely the SAME product (same type, flavor/variety, form; prefer Despar for ДЕСПАР items and matching size). Return up to 3 valid OFF barcodes ordered best-first.\n"
            "4. ZERO FALSE POSITIVES — return `source='none'` whenever no genuine match exists:\n"
            "   - NEVER match wrong flavor/scent/variant (strawberry != apricot != raspberry; lemon != peach; chili != original; milk != dark chocolate; mild != hot ketchup; chicken != pork; fajita seasoning != taco seasoning; plain olives != red-pepper-stuffed olives if plain exists on OFF).\n"
            "   - NEVER match wrong product form (e.g. ground coffee 250g != coffee capsules; instant cappuccino sachets != Dolce Gusto capsules; pancetta != pork sausages/wurstel; Spanish 'Tacos' canned squid/seafood != Mexican taco shells; cheese slices != butter).\n"
            "   - NEVER match local Macedonian bulk/vacuum cheeses (СИРЕЊЕ КРАВЈО/ОВЧО/КОЗЈО/МЕШАНО/БИЕНО, УРДА, КАШКАВАЛ КРАВЈИ/ОВЧИ/КОЗЈИ/МЕШАН, ДЕЛИКАТЕС РЕФУС) to Western fresh goat cheese / cheddar / mozzarella / ricotta. Only match explicit international cheese varieties (Gouda, Edam, Emmental, Maasdam, Provolone, Ricotta, Grated Parmesan Mix, Cream Cheese Spread).\n"
            "   - NEVER match non-food cleaning/toiletries unless the candidate is literally the same non-food item.\n"
            "5. Set confidence='high' for exact product+variant matches, 'medium' for same product with minor pack size/wording difference, 'low' for 'none'.\n\n"
            + "\n\n".join(blocks)
        )

        est_tokens = max(800, len(prompt) // 3 + len(batch) * 65)
        async with sem:
            resp = await call_with_retries(
                lambda p=prompt: client.aio.models.generate_content(
                    model=model_id,
                    contents=p,
                    config=genai.types.GenerateContentConfig(
                        temperature=0.0,
                        response_mime_type="application/json",
                        response_schema=BatchVerified,
                    ),
                ),
                rate_limiter=rate_limiter,
                estimated_tokens=est_tokens,
                attempts=5,
                label="spar-img-verify",
            )
        parsed = BatchVerified(**json.loads(resp.text))
        print(f"[phase-c] batch {b_idx + 1}/{len(batches)} done", flush=True)
        return align_verified_matches(batch, parsed.matches)

    nested = await asyncio.gather(*(verify_batch(i, b) for i, b in enumerate(batches)))
    return [r for sub in nested for r in sub]


# ---------------------------------------------------------------------------
# Image download, WebP conversion, and DB persistence
# ---------------------------------------------------------------------------
def normalize_image_to_webp(raw_bytes: bytes, content_type: str) -> tuple[bytes, str]:
    """Convert raster image bytes to WebP (max 800px) when Pillow is installed."""
    if Image is None:
        return raw_bytes, content_type
    with Image.open(io.BytesIO(raw_bytes)) as img:
        img = ImageOps.exif_transpose(img)
        if img.mode not in ("RGB", "RGBA"):
            img = img.convert("RGBA" if "A" in img.getbands() else "RGB")
        if max(img.size) > MAX_IMAGE_DIM:
            img.thumbnail((MAX_IMAGE_DIM, MAX_IMAGE_DIM), Image.Resampling.LANCZOS)
        buf = io.BytesIO()
        img.save(buf, format="WEBP", quality=WEBP_QUALITY, method=4)
        return buf.getvalue(), "image/webp"


def download_image(sess: requests.Session, urls: list[str]) -> Optional[tuple[str, bytes, str]]:
    """Try candidate image URLs in order; return (winning_url, bytes, content_type) or None."""
    for url in urls:
        if not url:
            continue
        for attempt in range(3):
            try:
                r = sess.get(url, timeout=(10, 30))
                if r.status_code == 200:
                    ct = (r.headers.get("content-type") or "").split(";")[0].strip().lower()
                    if any(ct.startswith(ok) for ok in ALLOWED_IMAGE_TYPES) and len(r.content) >= MIN_IMAGE_BYTES:
                        webp_bytes, final_ct = normalize_image_to_webp(r.content, ct)
                        return url, webp_bytes, final_ct
                    break
                if r.status_code in (429, 500, 502, 503, 504):
                    time.sleep(1.5 * (attempt + 1))
                    continue
                break
            except Exception:
                time.sleep(1.0 * (attempt + 1))
    return None


def persist_matches(conn, matches: list[dict], *, min_confidence: str = "medium") -> dict[str, int]:
    """Download matched images, store in `image_blobs` + `product_images`, update `groups`, refresh views."""
    allowed_conf = {"high"} if min_confidence == "high" else {"high", "medium"}
    hc_sess = requests.Session()
    hc_sess.headers.update({"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"})
    off_sess = _make_off_session()

    url_cache: dict[str, tuple[str, str, int, bytes]] = {}  # winning_url -> (sha256, ct, size, bytes)
    off_code_url_cache: dict[str, Optional[str]] = {}  # barcode -> resolved image_front_url
    stats = {
        "attempted": 0,
        "attached_hillcrest": 0,
        "attached_off": 0,
        "download_failed": 0,
        "blobs_inserted": 0,
    }

    for rec in matches:
        if rec["source"] not in ("hillcrest", "openfoodfacts"):
            continue
        if rec["confidence"] not in allowed_conf:
            continue
        stats["attempted"] += 1

        winning_source: Optional[str] = None
        source_key: Optional[str] = None
        source_name: Optional[str] = None
        downloaded: Optional[tuple[str, bytes, str]] = None

        if rec["source"] == "hillcrest" and rec.get("hillcrest"):
            hc = rec["hillcrest"]
            cand_urls = [hc.get("image_url") or "", hc.get("thumb") or ""]
            # Check cache first
            for u in cand_urls:
                if u in url_cache:
                    sha, ct, _, raw = url_cache[u]
                    downloaded = (u, raw, ct)
                    break
            if downloaded is None:
                downloaded = download_image(hc_sess, cand_urls)
            if downloaded is not None:
                winning_source = SOURCE_HILLCREST
                source_key = hc["url"].rstrip("/").split("/")[-1]
                source_name = hc["title"]

        if downloaded is None and rec.get("off_candidates"):
            for cand in rec["off_candidates"]:
                code = str(cand.get("code") or "").strip()
                if code in off_code_url_cache:
                    img_url = off_code_url_cache[code]
                else:
                    img_url = resolve_off_image_url(off_sess, cand)
                    if code:
                        off_code_url_cache[code] = img_url
                if not img_url:
                    continue
                if img_url in url_cache:
                    sha, ct, _, raw = url_cache[img_url]
                    downloaded = (img_url, raw, ct)
                else:
                    downloaded = download_image(off_sess, [img_url])
                if downloaded is not None:
                    winning_source = SOURCE_OFF
                    source_key = str(cand["code"])
                    source_name = (cand.get("product_name") or rec["name"]).strip()
                    break

        if downloaded is None or winning_source is None or source_key is None:
            stats["download_failed"] += 1
            print(f"  [download-failed] {rec['name']}", flush=True)
            continue

        win_url, blob_bytes, content_type = downloaded
        sha256 = hashlib.sha256(blob_bytes).hexdigest()
        url_cache[win_url] = (sha256, content_type, len(blob_bytes), blob_bytes)

        primary_product_id = rec["product_ids"][0] if rec.get("product_ids") else None
        # Keep product_images unique per (source, source_key) while also linking the group
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO public.image_blobs (sha256, content_type, byte_size, data)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (sha256) DO NOTHING
                """,
                (sha256, content_type, len(blob_bytes), blob_bytes),
            )
            stats["blobs_inserted"] += cur.rowcount

            # Store one product_images entry per (source, source_key + primary_product_id) so multiple
            # SPAR groups sharing the same generic OFF barcode each retain their own product_id link.
            scoped_key = f"{source_key}:{primary_product_id}" if primary_product_id else source_key
            cur.execute(
                """
                INSERT INTO public.product_images
                    (source, source_key, name, brand, category, source_url, product_id, blob_sha256, markets)
                VALUES (%s, %s, %s, %s, %s, %s, %s::uuid, %s, %s)
                ON CONFLICT (source, source_key) DO UPDATE SET
                    name        = EXCLUDED.name,
                    source_url  = EXCLUDED.source_url,
                    product_id  = EXCLUDED.product_id,
                    blob_sha256 = EXCLUDED.blob_sha256
                """,
                (
                    winning_source,
                    scoped_key,
                    source_name or rec["name"],
                    "Спар",
                    rec.get("main_category"),
                    win_url,
                    primary_product_id,
                    sha256,
                    ["spar"],
                ),
            )

            cur.execute(
                """
                UPDATE public.groups
                SET image_sha256 = %s,
                    image_source = %s
                WHERE id = %s::uuid
                  AND image_sha256 IS NULL
                """,
                (sha256, winning_source, rec["group_id"]),
            )
            if cur.rowcount:
                if winning_source == SOURCE_HILLCREST:
                    stats["attached_hillcrest"] += 1
                else:
                    stats["attached_off"] += 1
        conn.commit()

    refresh_read_views(conn)
    return stats


# ---------------------------------------------------------------------------
# CLI entrypoint
# ---------------------------------------------------------------------------
async def _run(args: argparse.Namespace) -> int:
    load_dotenv(find_dotenv())
    cache_dir = Path(args.cache_dir) if args.cache_dir else None
    if cache_dir:
        cache_dir.mkdir(parents=True, exist_ok=True)

    conn = connect_to_db()
    try:
        targets = load_target_spar_groups(conn, include_imaged=args.include_imaged)
        print(
            f"[targets] {len(targets)} SPAR/DESPAR groups "
            f"(in_stock={sum(1 for t in targets if t['in_stock'])})",
            flush=True,
        )
        if not targets:
            print("Nothing to match.")
            return 0

        # Load or fetch catalogs
        hc_cache = cache_dir / "hillcrest_spar_clean.json" if cache_dir else None
        if hc_cache and hc_cache.exists() and not args.refresh_catalogs:
            hc_items = json.loads(hc_cache.read_text(encoding="utf-8"))
            print(f"[hillcrest] loaded {len(hc_items)} cached items", flush=True)
        else:
            hc_items = fetch_hillcrest_catalog()
            if hc_cache:
                hc_cache.write_text(json.dumps(hc_items, ensure_ascii=False, indent=2), encoding="utf-8")

        off_cache = cache_dir / "off_spar_catalog.json" if cache_dir else None
        if off_cache and off_cache.exists() and not args.refresh_catalogs:
            off_items = json.loads(off_cache.read_text(encoding="utf-8"))
            print(f"[off] loaded {len(off_items)} cached items", flush=True)
        else:
            off_items = fetch_off_catalog()
            if off_cache:
                off_cache.write_text(json.dumps(off_items, ensure_ascii=False), encoding="utf-8")

        api_key = os.getenv("GOOGLE_API_KEY")
        if not api_key:
            raise RuntimeError("GOOGLE_API_KEY is required for cross-lingual matching")
        client = genai.Client(api_key=api_key)
        rate_limiter = get_rate_limiter(
            TEXT_MODEL_RPM_LIMIT, TEXT_MODEL_TPM_LIMIT, scope=TEXT_MODEL_SCOPE
        )

        matches_cache = cache_dir / "spar_matches_v2.json" if cache_dir else None
        if matches_cache and matches_cache.exists() and args.reuse_matches:
            matches = json.loads(matches_cache.read_text(encoding="utf-8"))
            print(f"[matches] loaded {len(matches)} cached matches from {matches_cache}", flush=True)
        else:
            exp_cache = cache_dir / "phase_a_expanded.json" if cache_dir else None
            expanded = await expand_targets(client, rate_limiter, targets, cache_path=exp_cache)
            matches = await match_targets(client, rate_limiter, targets, expanded, hc_items, off_items)
            if matches_cache:
                matches_cache.write_text(json.dumps(matches, ensure_ascii=False, indent=2), encoding="utf-8")

        hc_cnt = sum(1 for r in matches if r["source"] == "hillcrest")
        off_cnt = sum(1 for r in matches if r["source"] == "openfoodfacts")
        none_cnt = sum(1 for r in matches if r["source"] == "none")
        print(
            f"\n=== MATCH SUMMARY ({len(matches)} groups) ===\n"
            f"  Hillcrest Kwikspar : {hc_cnt}\n"
            f"  OpenFoodFacts      : {off_cnt}\n"
            f"  Unmatched (none)   : {none_cnt}\n"
            f"  Total matched      : {hc_cnt + off_cnt} ({100 * (hc_cnt + off_cnt) / max(1, len(matches)):.1f}%)",
            flush=True,
        )

        if not args.apply:
            print("\nDRY RUN — database untouched. Re-run with --apply to download and save images.")
            return 0

        stats = persist_matches(conn, matches, min_confidence=args.min_confidence)
        print("\n=== SAVED ===", stats, flush=True)
        return 0
    finally:
        conn.close()


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Fetch SPAR product images from Hillcrest Kwikspar & OpenFoodFacts.")
    parser.add_argument("--dry-run", action="store_true", help="Match and print summary without writing to DB (default)")
    parser.add_argument("--apply", action="store_true", help="Download images, store WebP blobs, update groups & refresh views")
    parser.add_argument("--cache-dir", type=str, default=None, help="Optional directory to cache fetched catalogs and matches")
    parser.add_argument("--refresh-catalogs", action="store_true", help="Ignore cached Hillcrest/OFF catalogs and re-fetch")
    parser.add_argument("--reuse-matches", action="store_true", help="Reuse cached spar_matches_v2.json in --cache-dir")
    parser.add_argument("--include-imaged", action="store_true", help="Also include already-imaged SPAR groups in matching")
    parser.add_argument(
        "--min-confidence",
        choices=("high", "medium"),
        default="medium",
        help="Minimum match confidence to persist (default: medium)",
    )
    args = parser.parse_args(argv)
    return asyncio.run(_run(args))


if __name__ == "__main__":
    raise SystemExit(main())
