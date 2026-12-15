"""Fetch and attach product images for SPAR / DESPAR products (Hillcrest Kwikspar first, OpenFoodFacts fallback)."""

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
from urllib.parse import urlparse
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
except ImportError:  # pragma: no cover
    Image = ImageOps = None  # type: ignore[assignment]

HILLCREST_CHEESE_URL = "https://hillcrestkwikspar.co.za/shop/product-category/cheese"
HILLCREST_SEARCH_URL = "https://hillcrestkwikspar.co.za/shop/searchproduct"
OFF_SAL_URL = "https://search.openfoodfacts.org/search"
OFF_PRODUCT_URL = "https://world.openfoodfacts.org/api/v2/product/{code}.json"
SOURCE_HILLCREST = "hillcrest_spar"
SOURCE_OFF = "openfoodfacts"
EXCLUDED_THIRD_PARTY_MANUFACTURERS = ("палмолив", "балоко", "баули", "маина")
SPAR_WORD_RE = re.compile(r"\bspar\b", re.I)
SPARLETTA_RE = re.compile(r"\bspar[\s-]?letta\b", re.I)
_QTY_RE = re.compile(
    r"(\d+(?:[.,]\d+)?)\s*(kg|g|gr|gm|ml|cl|dl|l|lt|pcs|pack|s|'s|tabs?|tablets?|rolls?)\b",
    re.I,
)
_STOPWORDS = {
    "spar",
    "despar",
    "s",
    "budget",
    "home",
    "care",
    "good",
    "living",
    "goodliving",
    "in",
    "with",
    "and",
    "of",
    "the",
    "for",
    "a",
    "an",
    "de",
    "di",
    "al",
    "alla",
    "con",
    "da",
    "del",
    "della",
    "per",
    "e",
    "ed",
    "i",
    "il",
    "la",
    "le",
    "mit",
    "und",
    "aus",
    "von",
    "zu",
    "zum",
    "zur",
    "der",
    "die",
    "das",
    "sa",
    "od",
    "za",
    "na",
    "vo",
    "so",
    "sk",
    "by",
    "added",
    "style",
    "original",
    "classic",
    "premium",
    "extra",
    "bio",
    "organic",
    "eco",
    "fresh",
    "natural",
    "pack",
    "x",
    "en",
    "xx",
}
SAL_BRAND_QUERIES = (
    'brands:"xx:despar" OR brands:"xx:Despar" OR brands:"despar" OR brands:"xx:despar-premium" OR brands:"xx:despar-vital" OR brands:"xx:despar-veggie"',
    'brands:"xx:spar" OR brands:"spar" OR brands:"xx:Spar" OR brands:"xx:spar-natur-pur" OR brands:"xx:spar-premium" OR brands:"xx:s-budget" OR brands:"xx:spar-vital" OR brands:"xx:spar-enjoy"',
)
MAX_IMAGE_DIM = 800
WEBP_QUALITY = 85
MIN_IMAGE_BYTES = 1000
MAX_IMAGE_BYTES = 10 * 1024 * 1024
ALLOWED_IMAGE_TYPES = ("image/jpeg", "image/png", "image/webp", "image/avif")
_UNIT_MULT = {
    "kg": 1000.0,
    "l": 1000.0,
    "lt": 1000.0,
    "dl": 100.0,
    "cl": 10.0,
    "g": 1.0,
    "gr": 1.0,
    "gm": 1.0,
    "ml": 1.0,
}


def _default_model_id() -> str:
    m = os.getenv("GEMINI_MODEL", "gemini-3.1-flash-lite-preview")
    return "gemini-3.1-flash-lite-preview" if m == "gemini-3.1-flash-lite" else m


def strip_accents(text: str) -> str:
    return "".join(
        c
        for c in unicodedata.normalize("NFKD", text or "")
        if not unicodedata.combining(c)
    )


def tokenize(text: str) -> set[str]:
    toks: set[str] = set()
    for t in re.sub(
        r"[^a-z0-9]+", " ", re.sub(r"\bsk\d{6,}\b", " ", strip_accents(text).lower())
    ).split():
        if len(t) > 1 and t not in _STOPWORDS and not t.isdigit():
            toks.add(t)
            if len(t) > 4 and t.endswith("es"):
                toks.add(t[:-2])
            elif (len(t) > 3 and t.endswith("s")) or (len(t) > 4 and t.endswith("i")):
                toks.add(t[:-1])
    return toks


def parse_base_qty(text: str) -> tuple[Optional[str], Optional[float]]:
    if not (m := _QTY_RE.search(text or "")):
        return None, None
    val = float(m.group(1).replace(",", "."))
    u = m.group(2).lower()
    return ("mass_vol", val * _UNIT_MULT[u]) if u in _UNIT_MULT else ("pcs", val)


def group_base_qty(group: dict) -> tuple[Optional[str], Optional[float]]:
    v = group.get("qty_val")
    u = (group.get("qty_unit") or "").lower()
    if v is not None and u:
        return (
            ("mass_vol", float(v) * _UNIT_MULT[u])
            if u in _UNIT_MULT
            else (("pcs", float(v)) if u == "pcs" else (None, None))
        )
    return parse_base_qty(" ".join(group.get("raw_names") or []))


def is_spar_brand_hillcrest_title(title: str) -> bool:
    return bool(SPAR_WORD_RE.search(title or "")) and not bool(
        SPARLETTA_RE.search(title or "")
    )


def hillcrest_full_image_url(thumb_url: str) -> str:
    return (
        thumb_url.replace("/thumb_", "/")
        if thumb_url and "/thumb_" in thumb_url
        else (thumb_url or "")
    )


def parse_hillcrest_html(html_str: str) -> list[dict]:
    out: list[dict] = []
    for box in BeautifulSoup(html_str or "", "html.parser").select(".product-box"):
        a = box.find("a", id=lambda x: x and x.startswith("special-link")) or box.find(
            "a", href=lambda h: h and "/shop/product/" in h
        )
        if not a:
            continue
        href = (a.get("href") or "").strip()
        h2 = box.find("h2")
        img = box.find("img")
        title = h2.get_text(" ", strip=True) if h2 else ""
        thumb = ((img.get("src") or img.get("data-src") or "").strip()) if img else ""
        if href and title and thumb and is_spar_brand_hillcrest_title(title):
            out.append(
                {
                    "title": title,
                    "url": href,
                    "thumb": thumb,
                    "image_url": hillcrest_full_image_url(thumb),
                }
            )
    return out


def _make_off_session() -> requests.Session:
    sess = requests.Session()
    sess.headers["User-Agent"] = "CenaPlus/1.0 (https://cenaplus.net)"
    if cookie := (os.getenv("OFF_COOKIE") or "").strip():
        sess.headers["Cookie"] = cookie
    uid = (os.getenv("OFF_USER_ID") or "").strip()
    pw = (os.getenv("OFF_PASSWORD") or "").strip()
    if uid and pw:
        sess.auth = (uid, pw)
    return sess


def fetch_hillcrest_catalog(timeout: tuple[int, int] = (10, 60)) -> list[dict]:
    sess = requests.Session()
    sess.headers["User-Agent"] = (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
    )
    resp = sess.get(HILLCREST_CHEESE_URL, timeout=timeout)
    resp.raise_for_status()
    meta = BeautifulSoup(resp.text, "html.parser").find("meta", {"name": "csrf-token"})
    if not meta or not meta.get("content"):
        raise RuntimeError("Hillcrest Kwikspar CSRF token not found")
    hdrs = {
        "X-CSRF-TOKEN": meta["content"],
        "X-Requested-With": "XMLHttpRequest",
        "Referer": HILLCREST_CHEESE_URL,
    }
    by_url = {}
    for payload in (
        {
            "productname": "spar",
            "category_slug": "",
            "orderBy": "",
            "reference": "",
            "pageno": 20,
            "globalsearch": "true",
        },
        {
            "productname": "",
            "category_slug": "cheese",
            "orderBy": "",
            "reference": "",
            "pageno": 5,
            "globalsearch": "false",
        },
    ):
        r = sess.post(HILLCREST_SEARCH_URL, headers=hdrs, data=payload, timeout=timeout)
        r.raise_for_status()
        for it in parse_hillcrest_html(r.json().get("html", "")):
            by_url[it["url"]] = it
    return list(by_url.values())


def fetch_off_catalog() -> list[dict]:
    sess = _make_off_session()
    by_code = {}
    for bq in SAL_BRAND_QUERIES:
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
            hits = r.json().get("hits") or []
            for h in hits:
                if code := str(h.get("code") or "").strip():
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
                if r.status_code == 200:
                    for p in r.json().get("products") or []:
                        code = str(p.get("code") or "").strip()
                        img = p.get("image_front_url") or p.get("image_url") or ""
                        if code and img:
                            by_code[code] = {
                                "code": code,
                                "brands": [
                                    b.strip()
                                    for b in (p.get("brands") or "").split(",")
                                    if b.strip()
                                ],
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
    if item.get("image_url") or not (code := str(item.get("code") or "").strip()):
        return item.get("image_url")
    time.sleep(0.55)
    for attempt in range(4):
        try:
            r = sess.get(
                OFF_PRODUCT_URL.format(code=code),
                params={"fields": "image_front_url,image_url"},
                timeout=20,
            )
            if r.status_code == 200:
                img = (r.json().get("product") or {}).get("image_front_url") or (
                    r.json().get("product") or {}
                ).get("image_url")
                return str(img).strip() if img else None
            if r.status_code not in (429, 500, 502, 503, 504):
                return None
            time.sleep(2.0 * (attempt + 1))
        except requests.RequestException:
            time.sleep(1.5 * (attempt + 1))
    return None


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
    pref_hits = len(
        (q_prefixes & name_prefixes) - {t[:5] for t in name_exact if len(t) >= 5}
    )
    score = (
        len(name_exact) * 2.5
        + pref_hits * 0.8
        + len((q_tokens - name_exact) & cat_tokens) * 0.7
    )
    if score <= 0:
        return 0.0
    score /= 1.0 + 0.08 * len(name_tokens)
    (qk, qv), (ck, cv) = q_qty, c_qty
    if qk and ck and qk == ck and qv and cv:
        ratio = max(qv, cv) / max(1e-6, min(qv, cv))
        score += 1.4 if ratio <= 1.05 else (0.6 if ratio <= 1.25 else 0.0)
    return score + brand_boost


class ExpandedItem(BaseModel):
    group_id: str
    english: str
    keywords: List[str]
    brand_hint: Literal["despar", "spar"]


class BatchExpanded(BaseModel):
    items: List[ExpandedItem]


class VerifiedMatch(BaseModel):
    group_id: str
    source: Literal["hillcrest", "openfoodfacts", "none"]
    hillcrest_id: Optional[int] = None
    off_codes: List[str] = Field(default_factory=list)
    confidence: Literal["high", "medium", "low"]
    reason: str


class BatchVerified(BaseModel):
    matches: List[VerifiedMatch]


def align_verified_matches(
    batch: list[
        tuple[dict, Optional[ExpandedItem], list[tuple[int, dict]], list[dict]]
    ],
    parsed_matches: list[VerifiedMatch],
) -> list[dict]:
    by_gid = {m.group_id.strip(): m for m in parsed_matches if m.group_id}
    out = []
    for g, exp, top_hc, top_off in batch:
        gid = g["group_id"]
        hc_map = dict(top_hc)
        off_map = {str(it["code"]): it for it in top_off}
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
        if (m := by_gid.get(gid)) is not None:
            rec["confidence"] = m.confidence
            rec["reason"] = m.reason
            if m.source == "hillcrest" and m.hillcrest_id in hc_map:
                rec["source"] = "hillcrest"
                rec["hillcrest"] = hc_map[m.hillcrest_id]
            elif m.source == "openfoodfacts":
                if valid := [
                    off_map[str(c)] for c in (m.off_codes or []) if str(c) in off_map
                ]:
                    rec["source"] = "openfoodfacts"
                    rec["off_candidates"] = valid
                else:
                    rec["confidence"] = "low"
                    rec["reason"] = "off code not in item shortlist"
            else:
                rec["confidence"] = "low"
        out.append(rec)
    return out


def load_target_spar_groups(conn, *, include_imaged: bool = False) -> list[dict]:
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(
            """WITH spar_mfr AS (SELECT id FROM manufacturers WHERE lower(canonical_name) = 'спар'),
            target_groups AS (SELECT DISTINCT g.id FROM groups g JOIN products p ON p.group_id = g.id LEFT JOIN manufacturers m ON m.id = g.manufacturer_id WHERE (%s OR g.image_sha256 IS NULL) AND (g.manufacturer_id IN (SELECT id FROM spar_mfr) OR (p.market = 'spar' AND lower(p.name) ~ '(^|[^а-шa-z])(спар|spar|деспар|despar)([^а-шa-z]|$)' AND COALESCE(lower(m.canonical_name), '') <> ALL(%s))))
            SELECT g.id::text AS group_id, g.name, g.product_name, g.quantity_value::float AS qty_val, g.quantity_unit AS qty_unit, g.main_category, g.sub_category, g.manufacturer_id, m.canonical_name AS manufacturer, bool_or(p.in_stock) AS in_stock, array_agg(p.id::text ORDER BY p.in_stock DESC, p.id) AS product_ids, array_agg(DISTINCT p.name ORDER BY p.name) AS raw_names
            FROM target_groups tg JOIN groups g ON g.id = tg.id JOIN products p ON p.group_id = g.id LEFT JOIN manufacturers m ON m.id = g.manufacturer_id GROUP BY g.id, g.name, g.product_name, g.quantity_value, g.quantity_unit, g.main_category, g.sub_category, g.manufacturer_id, m.canonical_name ORDER BY g.main_category, g.sub_category, g.name""",
            (include_imaged, list(EXCLUDED_THIRD_PARTY_MANUFACTURERS)),
        )
        return [dict(row) for row in cur.fetchall()]


async def _gen_json(
    client: genai.Client, rate_limiter, prompt: str, schema, est_tokens: int, label: str
):
    resp = await call_with_retries(
        lambda p=prompt: client.aio.models.generate_content(
            model=_default_model_id(),
            contents=p,
            config=genai.types.GenerateContentConfig(
                temperature=0.0,
                response_mime_type="application/json",
                response_schema=schema,
            ),
        ),
        rate_limiter=rate_limiter,
        estimated_tokens=est_tokens,
        attempts=5,
        label=label,
    )
    return schema(**json.loads(resp.text))


async def expand_targets(
    client: genai.Client,
    rate_limiter,
    targets: list[dict],
    cache_path: Optional[Path] = None,
) -> dict[str, ExpandedItem]:
    if cache_path and cache_path.exists():
        loaded = {
            gid: ExpandedItem(**{**val, "group_id": gid})
            for gid, val in json.loads(cache_path.read_text(encoding="utf-8")).items()
        }
        if all(t["group_id"] in loaded for t in targets):
            return loaded
    out: dict[str, ExpandedItem] = {}
    for start in range(0, len(targets), 60):
        batch = targets[start : start + 60]
        prompt = (
            "Translate each Macedonian SPAR/DESPAR product into English + 8-16 multilingual search tokens (EN/IT/DE/NL/HR). Echo `group_id`.\nGlossary: кашкавал=gouda/edam/emmental/maasdam; сирење=cheese; урда=whey curd; виршли=wurstel; панцета=pancetta; шунка=ham; блитва=swiss chard; карфиол=cauliflower; оризови галети=rice cakes; овесни снегулки=oat flakes; пасирани домати=passata; сецкани домати=diced tomatoes; доматно пире=tomato puree; боранија=green beans; џем=jam; путер од кикиритки=peanut butter; њоки=gnocchi; пишкоти=savoiardi; таблети за садови=dishwasher tablets.\nProducts:\n"
            + "\n".join(
                f"group_id={g['group_id']} | group={g['name']} | raw={' | '.join(g['raw_names'])} | cat={g['main_category']}/{g['sub_category']}"
                for g in batch
            )
        )
        for it in (
            await _gen_json(
                client,
                rate_limiter,
                prompt,
                BatchExpanded,
                max(500, len(prompt) // 3 + len(batch) * 65),
                "spar-img-expand",
            )
        ).items:
            out[it.group_id.strip()] = it
    if cache_path:
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        cache_path.write_text(
            json.dumps(
                {k: v.model_dump() for k, v in out.items()},
                ensure_ascii=False,
                indent=2,
            ),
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
    hc_pre = [
        (i, toks, {x[:5] for x in toks if len(x) >= 5}, parse_base_qty(it["title"]), it)
        for i, it in enumerate(hc_items)
        for toks in [tokenize(it["title"])]
    ]
    off_pre = []
    off_inv = defaultdict(set)
    for idx, it in enumerate(off_items):
        nt = tokenize(f"{it.get('product_name') or ''} {it.get('generic_name') or ''}")
        np = {t[:5] for t in nt if len(t) >= 5}
        off_pre.append(
            (
                nt,
                np,
                tokenize(" ".join(it.get("categories") or [])),
                parse_base_qty(
                    f"{it.get('quantity') or ''} {it.get('product_name') or ''}"
                ),
                "despar" in " ".join(it.get("brands") or []).lower(),
                it,
            )
        )
        for t in nt:
            off_inv[t].add(idx)
        for p in np:
            off_inv[f"p:{p}"].add(idx)
    shortlists = []
    for g in targets:
        exp = expanded.get(g["group_id"])
        q_toks = (
            (tokenize(exp.english) | {t for kw in exp.keywords for t in tokenize(kw)})
            if exp
            else set()
        )
        q_prefs = {t[:5] for t in q_toks if len(t) >= 5}
        q_qty = group_base_qty(g)
        want_despar = (
            (exp.brand_hint == "despar")
            if exp
            else ("деспар" in " ".join(g["raw_names"]).lower())
        )
        top_hc = [
            (idx, it)
            for _, idx, it in sorted(
                [
                    (sc, idx, it)
                    for idx, ct, cp, cq, it in hc_pre
                    for sc in [
                        score_candidate(q_toks, q_prefs, ct, cp, set(), q_qty, cq)
                    ]
                    if sc > 0.25
                ],
                key=lambda x: -x[0],
            )[:10]
        ]
        cands = {i for t in q_toks for i in off_inv.get(t, ())} | {
            i for p in q_prefs for i in off_inv.get(f"p:{p}", ())
        }
        off_scored = sorted(
            [
                (sc, it)
                for i in cands
                for nt, np, ct, cq, is_d, it in [off_pre[i]]
                for sc in [
                    score_candidate(
                        q_toks,
                        q_prefs,
                        nt,
                        np,
                        ct,
                        q_qty,
                        cq,
                        0.8
                        if (want_despar and is_d)
                        else (0.15 if not want_despar and not is_d else 0.0),
                    )
                ]
                if sc > 0.65
            ],
            key=lambda x: -x[0],
        )
        top_off = []
        seen_sig = set()
        for _, it in off_scored:
            sig = (
                (it.get("product_name") or "").strip().lower(),
                (it.get("quantity") or "").strip().lower(),
                "despar" in " ".join(it.get("brands") or []).lower(),
            )
            if sig not in seen_sig and len(top_off) < 16:
                seen_sig.add(sig)
                top_off.append(it)
        shortlists.append((g, exp, top_hc, top_off))
    sem = asyncio.Semaphore(6)
    batches = [shortlists[s : s + 12] for s in range(0, len(shortlists), 12)]

    async def verify_batch(b_idx: int, batch):
        blocks = [
            "\n".join(
                [
                    f"=== group_id={g['group_id']} ===",
                    f"MK: {g['name']} | Raw: {' | '.join(g['raw_names'])} | Cat: {g['main_category']}/{g['sub_category']} | EN: {exp.english if exp else ''}",
                    *(
                        ["Hillcrest:"] + [f"  H{i}: {it['title']}" for i, it in top_hc]
                        if top_hc
                        else ["Hillcrest: (none)"]
                    ),
                    *(
                        ["OFF:"]
                        + [
                            f"  OFF[{it['code']}]: [{','.join(it.get('brands') or [])[:35]}] {(it.get('product_name') or '').strip()} | qty={(it.get('quantity') or '').strip()}"
                            for it in top_off
                        ]
                        if top_off
                        else ["OFF: (none)"]
                    ),
                ]
            )
            for g, exp, top_hc, top_off in batch
        ]
        prompt = (
            "Match each SPAR/DESPAR product to Hillcrest (H#) FIRST, or OFF[barcode] fallback, or 'none'. Echo group_id verbatim; pick IDs only from that item's list; zero false positives (never mismatch flavor/form/local bulk cheese vs Western cheese).\n\n"
            + "\n\n".join(blocks)
        )
        async with sem:
            parsed = await _gen_json(
                client,
                rate_limiter,
                prompt,
                BatchVerified,
                max(800, len(prompt) // 3 + len(batch) * 65),
                "spar-img-verify",
            )
        return align_verified_matches(batch, parsed.matches)

    return [
        r
        for sub in await asyncio.gather(
            *(verify_batch(i, b) for i, b in enumerate(batches))
        )
        for r in sub
    ]


def normalize_image_to_webp(raw_bytes: bytes, content_type: str) -> tuple[bytes, str]:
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


def download_image(
    sess: requests.Session, urls: list[str]
) -> Optional[tuple[str, bytes, str]]:
    for url in urls:
        if not url or urlparse(url).scheme.lower() not in ("http", "https"):
            continue
        for attempt in range(3):
            try:
                with sess.get(url, timeout=(10, 30), stream=True) as r:
                    if r.status_code == 200:
                        ct = (
                            (r.headers.get("content-type") or "")
                            .split(";")[0]
                            .strip()
                            .lower()
                        )
                        cl = r.headers.get("content-length")
                        if not any(ct.startswith(ok) for ok in ALLOWED_IMAGE_TYPES) or (
                            cl and cl.isdigit() and int(cl) > MAX_IMAGE_BYTES
                        ):
                            break
                        buf = bytearray()
                        for chunk in r.iter_content(65536):
                            buf.extend(chunk)
                            if len(buf) > MAX_IMAGE_BYTES:
                                break
                        if MIN_IMAGE_BYTES <= len(buf) <= MAX_IMAGE_BYTES:
                            return url, *normalize_image_to_webp(bytes(buf), ct)
                        break
                    if r.status_code not in (429, 500, 502, 503, 504):
                        break
                    time.sleep(1.5 * (attempt + 1))
            except Exception:
                time.sleep(1.0 * (attempt + 1))
    return None


def persist_matches(
    conn, matches: list[dict], *, min_confidence: str = "medium"
) -> dict[str, int]:
    allowed = {"high"} if min_confidence == "high" else {"high", "medium"}
    hc_sess = requests.Session()
    off_sess = _make_off_session()
    hc_sess.headers["User-Agent"] = (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
    )
    url_cache = {}
    off_url_cache = {}
    stats = {
        "attempted": 0,
        "attached_hillcrest": 0,
        "attached_off": 0,
        "download_failed": 0,
        "blobs_inserted": 0,
    }
    for rec in matches:
        if (
            rec["source"] not in ("hillcrest", "openfoodfacts")
            or rec["confidence"] not in allowed
        ):
            continue
        stats["attempted"] += 1
        win_src = src_key = src_name = dl = None
        if rec["source"] == "hillcrest" and (hc := rec.get("hillcrest")):
            urls = [hc.get("image_url") or "", hc.get("thumb") or ""]
            if dl := next(
                ((u, url_cache[u][2], url_cache[u][1]) for u in urls if u in url_cache),
                None,
            ) or download_image(hc_sess, urls):
                win_src = SOURCE_HILLCREST
                src_key = hc["url"].rstrip("/").split("/")[-1]
                src_name = hc["title"]
        if dl is None and rec.get("off_candidates"):
            for cand in rec["off_candidates"]:
                code = str(cand.get("code") or "").strip()
                img_url = (
                    off_url_cache[code]
                    if code in off_url_cache
                    else off_url_cache.setdefault(
                        code, resolve_off_image_url(off_sess, cand)
                    )
                )
                if img_url and (
                    dl := (img_url, url_cache[img_url][2], url_cache[img_url][1])
                    if img_url in url_cache
                    else download_image(off_sess, [img_url])
                ):
                    win_src = SOURCE_OFF
                    src_key = code
                    src_name = (cand.get("product_name") or rec["name"]).strip()
                    break
        if not (dl and win_src and src_key):
            stats["download_failed"] += 1
            continue
        win_url, blob, ct = dl
        sha256 = hashlib.sha256(blob).hexdigest()
        pid = rec["product_ids"][0] if rec.get("product_ids") else None
        url_cache[win_url] = (sha256, ct, blob)
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO public.image_blobs (sha256, content_type, byte_size, data) VALUES (%s, %s, %s, %s) ON CONFLICT (sha256) DO NOTHING",
                (sha256, ct, len(blob), blob),
            )
            stats["blobs_inserted"] += cur.rowcount
            cur.execute(
                "INSERT INTO public.product_images (source, source_key, name, brand, category, source_url, product_id, blob_sha256, markets) VALUES (%s, %s, %s, %s, %s, %s, %s::uuid, %s, %s) ON CONFLICT (source, source_key) DO UPDATE SET name=EXCLUDED.name, source_url=EXCLUDED.source_url, product_id=EXCLUDED.product_id, blob_sha256=EXCLUDED.blob_sha256",
                (
                    win_src,
                    f"{src_key}:{pid}" if pid else src_key,
                    src_name or rec["name"],
                    "Спар",
                    rec.get("main_category"),
                    win_url,
                    pid,
                    sha256,
                    ["spar"],
                ),
            )
            cur.execute(
                "UPDATE public.groups SET image_sha256 = %s, image_source = %s WHERE id = %s::uuid AND image_sha256 IS NULL",
                (sha256, win_src, rec["group_id"]),
            )
            if cur.rowcount:
                stats[
                    "attached_hillcrest"
                    if win_src == SOURCE_HILLCREST
                    else "attached_off"
                ] += 1
        conn.commit()
    refresh_read_views(conn)
    return stats


async def _run(args: argparse.Namespace) -> int:
    load_dotenv(find_dotenv())
    cache_dir = Path(args.cache_dir) if args.cache_dir else None
    if cache_dir:
        cache_dir.mkdir(parents=True, exist_ok=True)
    conn = connect_to_db()
    try:
        targets = load_target_spar_groups(conn, include_imaged=args.include_imaged)
        print(f"[targets] {len(targets)} SPAR/DESPAR groups", flush=True)
        if not targets:
            return 0

        def load_or_fetch(fname: str, fn, indent=None):
            p = cache_dir / fname if cache_dir else None
            if p and p.exists() and not args.refresh_catalogs:
                return json.loads(p.read_text(encoding="utf-8"))
            data = fn()
            if p:
                p.write_text(
                    json.dumps(data, ensure_ascii=False, indent=indent),
                    encoding="utf-8",
                )
            return data

        hc_items = load_or_fetch(
            "hillcrest_spar_clean.json", fetch_hillcrest_catalog, 2
        )
        off_items = load_or_fetch("off_spar_catalog.json", fetch_off_catalog)
        if not (api_key := os.getenv("GOOGLE_API_KEY")):
            raise RuntimeError("GOOGLE_API_KEY is required")
        client = genai.Client(api_key=api_key)
        rl = get_rate_limiter(
            TEXT_MODEL_RPM_LIMIT, TEXT_MODEL_TPM_LIMIT, scope=TEXT_MODEL_SCOPE
        )
        m_cache = cache_dir / "spar_matches_v2.json" if cache_dir else None
        matches = (
            json.loads(m_cache.read_text(encoding="utf-8"))
            if (m_cache and m_cache.exists() and args.reuse_matches)
            else await match_targets(
                client,
                rl,
                targets,
                await expand_targets(
                    client,
                    rl,
                    targets,
                    cache_path=cache_dir / "phase_a_expanded.json"
                    if cache_dir
                    else None,
                ),
                hc_items,
                off_items,
            )
        )
        if m_cache and not (m_cache.exists() and args.reuse_matches):
            m_cache.write_text(
                json.dumps(matches, ensure_ascii=False, indent=2), encoding="utf-8"
            )
        hc_cnt = sum(1 for r in matches if r["source"] == "hillcrest")
        off_cnt = sum(1 for r in matches if r["source"] == "openfoodfacts")
        print(
            f"Matched {hc_cnt + off_cnt}/{len(matches)} (hillcrest={hc_cnt}, off={off_cnt})",
            flush=True,
        )
        if not args.apply:
            print("DRY RUN: database untouched.")
            return 0
        print(
            "Saved:",
            persist_matches(conn, matches, min_confidence=args.min_confidence),
            flush=True,
        )
        return 0
    finally:
        conn.close()


def main(argv: Optional[list[str]] = None) -> int:
    p = argparse.ArgumentParser(
        description="Fetch SPAR product images from Hillcrest Kwikspar & OpenFoodFacts."
    )
    p.add_argument(
        "--dry-run",
        action="store_true",
        help="Match and print summary without writing to DB (default)",
    )
    p.add_argument(
        "--apply",
        action="store_true",
        help="Download images, store WebP blobs, update groups & refresh views",
    )
    p.add_argument(
        "--cache-dir",
        type=str,
        default=None,
        help="Directory to cache fetched catalogs and matches",
    )
    p.add_argument(
        "--refresh-catalogs",
        action="store_true",
        help="Ignore cached catalogs and re-fetch",
    )
    p.add_argument(
        "--reuse-matches",
        action="store_true",
        help="Reuse cached spar_matches_v2.json in --cache-dir",
    )
    p.add_argument(
        "--include-imaged",
        action="store_true",
        help="Include already-imaged SPAR groups",
    )
    p.add_argument(
        "--min-confidence",
        choices=("high", "medium"),
        default="medium",
        help="Minimum match confidence (default: medium)",
    )
    return asyncio.run(_run(p.parse_args(argv)))


if __name__ == "__main__":
    raise SystemExit(main())
