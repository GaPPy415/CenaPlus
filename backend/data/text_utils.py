"""Shared text normalization helpers used by the API and data pipeline."""

import re

from cyrtranslit import to_cyrillic, to_latin

_DECIMAL_RE = re.compile(r"(\d)\s*[.,]\s*(\d)")

# quantity/pack tokens, stripped from legacy product-name extraction queries
_QUANTITY_TOKEN_RE = re.compile(
    r"\b\d+(?:[.,]\d+)?\s*(?:кг|kg|kgs|гр|г|g|grs|мл|ml|mls|л|l|lt|ком|пар|парчиња|pcs)\b\.?",
    re.IGNORECASE,
)

# Search quantity parser: captures numeric value + unit (Cyrillic or Latin,
# optional space, optional trailing dot). Percentages (e.g. 3.2%) are excluded.
_SEARCH_QTY_RE = re.compile(
    r"(?<!\w)(\d+(?:[.,]\d+)?)\s*"
    r"(кг|kg|kgs|гр|г|g|gr|grs|мл|ml|mls|литри|литар|лит|л|l|lt|парчиња|пар|ком|бр|pcs|kom|par)"
    r"(?!\w|%)\.?",
    re.IGNORECASE,
)

_QTY_UNIT_MAP: dict[str, tuple[str, float, str, str]] = {
    # raw unit -> (qty_kind, multiplier_to_base, canonical_unit, mk_display_unit)
    "g": ("mass_vol", 1.0, "g", "г"),
    "gr": ("mass_vol", 1.0, "g", "г"),
    "grs": ("mass_vol", 1.0, "g", "г"),
    "г": ("mass_vol", 1.0, "g", "г"),
    "гр": ("mass_vol", 1.0, "g", "г"),
    "kg": ("mass_vol", 1000.0, "kg", "кг"),
    "kgs": ("mass_vol", 1000.0, "kg", "кг"),
    "кг": ("mass_vol", 1000.0, "kg", "кг"),
    "ml": ("mass_vol", 1.0, "ml", "мл"),
    "mls": ("mass_vol", 1.0, "ml", "мл"),
    "мл": ("mass_vol", 1.0, "ml", "мл"),
    "l": ("mass_vol", 1000.0, "l", "л"),
    "lt": ("mass_vol", 1000.0, "l", "л"),
    "л": ("mass_vol", 1000.0, "l", "л"),
    "лит": ("mass_vol", 1000.0, "l", "л"),
    "литар": ("mass_vol", 1000.0, "l", "л"),
    "литри": ("mass_vol", 1000.0, "l", "л"),
    "pcs": ("pcs", 1.0, "pcs", "пар"),
    "kom": ("pcs", 1.0, "pcs", "пар"),
    "par": ("pcs", 1.0, "pcs", "пар"),
    "ком": ("pcs", 1.0, "pcs", "пар"),
    "пар": ("pcs", 1.0, "pcs", "пар"),
    "парчиња": ("pcs", 1.0, "pcs", "пар"),
    "бр": ("pcs", 1.0, "pcs", "пар"),
}

_CYRILLIC_RE = re.compile(r"[\u0400-\u04FF]")

# Multi-char & Slavic Cyrillic normalizations mirrored by SQL `public.mk_to_search_latin`.
_LATIN_FOLD_REPLACERS: tuple[tuple[str, str], ...] = (
    ("dž", "dz"),
    ("lj", "lj"),
    ("nj", "nj"),
    ("sh", "s"),
    ("ch", "c"),
    ("zh", "z"),
    ("gj", "g"),
    ("dj", "g"),
    ("kj", "k"),
    ("š", "s"),
    ("č", "c"),
    ("ć", "c"),
    ("ž", "z"),
    ("đ", "g"),
    ("ǵ", "g"),
    ("ḱ", "k"),
    ("w", "v"),
    ("y", "i"),
    ("x", "ks"),
    ("q", "k"),
)

# Extra non-Macedonian Cyrillic letters occasionally scraped from regional brands.
_EXTRA_CYR_TO_LATIN: tuple[tuple[str, str], ...] = (
    ("ћ", "c"),
    ("ђ", "g"),
    ("й", "j"),
    ("щ", "st"),
    ("ю", "ju"),
    ("я", "ja"),
    ("ъ", "a"),
    ("ы", "i"),
    ("э", "e"),
    ("ё", "e"),
)


def strip_quantity_tokens(text: str | None) -> str | None:
    if not text:
        return None
    cleaned = _QUANTITY_TOKEN_RE.sub(" ", text)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return cleaned or None


def normalize_string(value: str | None) -> str | None:
    """Lowercase, transliterate to Cyrillic, flatten punctuation and spacing.

    Must stay identical to the rules used when product names were extracted,
    otherwise a search query will not match the stored `groups.product_name`.
    """
    if not value:
        return None
    text = str(value).strip().lower()
    # cyrtranslit leaves a few Latin letters untouched; map them first so the
    # transliteration is consistent across shops.
    text = text.replace("w", "в").replace("y", "и")
    text = to_cyrillic(text, "mk")
    text = text.replace("’", "'").replace("`", "'")
    text = _DECIMAL_RE.sub(r"\1.\2", text)          # 2,8 -> 2.8 (before , becomes space)
    text = re.sub(r"[^\w\s%.]", " ", text, flags=re.UNICODE)
    text = re.sub(r"\s*%", "%", text)                # keep a space AFTER the percent sign
    # dots are only meaningful between digits (2.8); elsewhere they are separators
    text = re.sub(r"(?<!\d)\.|\.(?!\d)", " ", text)
    text = re.sub(r"\s+", " ", text).strip(" .")
    return text or None


def to_search_latin(value: str | None) -> str:
    """Fold Macedonian Cyrillic or Latin text into a canonical ASCII search slug.

    Must stay 100% identical to SQL `public.mk_to_search_latin(text)` so queries
    like "кашкавал", "kaškaval", "kashkaval", and "kaskaval" all map to "kaskaval".
    """
    if not value:
        return ""
    text = str(value).strip().lower()
    if not text:
        return ""
    for src, dst in _EXTRA_CYR_TO_LATIN:
        if src in text:
            text = text.replace(src, dst)
    text = to_latin(text, "mk")
    for src, dst in _LATIN_FOLD_REPLACERS:
        if src in text:
            text = text.replace(src, dst)
    text = _DECIMAL_RE.sub(r"\1.\2", text)
    text = re.sub(r"[^a-z0-9%.]", " ", text)
    text = re.sub(r"\s*%", "%", text)
    text = re.sub(r"(?<!\d)\.|\.(?!\d)", " ", text)
    text = re.sub(r"\s+", " ", text).strip(" .")
    return text


def _format_qty_number(val: float) -> str:
    if val == int(val):
        return str(int(val))
    return f"{val:g}"


def extract_search_quantity(raw_query: str) -> tuple[str, dict | None]:
    """Extract a quantity specification (e.g. '1л', '500ml', '0.5 kg') from a search query.

    Returns ``(remaining_text, qty_info)``. When multiple quantities appear, the
    last one is preferred (most users write "<product> <qty>").
    """
    if not raw_query:
        return "", None
    matches = list(_SEARCH_QTY_RE.finditer(raw_query))
    if not matches:
        return raw_query.strip(), None

    match = matches[-1]
    raw_num = match.group(1).replace(",", ".")
    raw_unit = match.group(2).lower()
    spec = _QTY_UNIT_MAP.get(raw_unit)
    if not spec:
        return raw_query.strip(), None

    try:
        num = float(raw_num)
    except ValueError:
        return raw_query.strip(), None
    if num <= 0:
        return raw_query.strip(), None

    qty_kind, mult, canon_unit, mk_unit = spec
    base_qty = round(num * mult, 3)
    num_str = _format_qty_number(num)
    display = f"{num_str} {mk_unit}" if mk_unit == "пар" else f"{num_str}{mk_unit}"

    remaining = (raw_query[: match.start()] + " " + raw_query[match.end() :]).strip()
    remaining = re.sub(r"\s+", " ", remaining)
    return remaining, {
        "value": num,
        "unit": canon_unit,
        "base_qty": base_qty,
        "qty_kind": qty_kind,
        "display": display,
    }


def tokenize_search_query(text: str, *, max_tokens: int = 8) -> list[dict]:
    """Split text into deduplicated dual-script search tokens.

    Each token carries:
      - ``raw``: cleaned raw token
      - ``lat``: canonical ASCII-folded Latin form (matches `search_latin`)
      - ``lat_alt``: optional English `c->k` variant for Latin-typed brands
        (e.g. "coca" -> "koka", "nescafe" -> "neskafe")
      - ``cyr``: Cyrillic normalized form (matches `search_text`)
      - ``has_cyr``: True if the user typed Cyrillic characters in this token
    """
    if not text:
        return []
    # Normalize decimal commas and split on whitespace/separators while keeping
    # dots inside numbers (3.2%) and % signs attached.
    cleaned = _DECIMAL_RE.sub(r"\1.\2", text.strip())
    cleaned = re.sub(r"[^\w\s%.]", " ", cleaned, flags=re.UNICODE)
    cleaned = re.sub(r"\s*%", "%", cleaned)
    cleaned = re.sub(r"(?<!\d)\.|\.(?!\d)", " ", cleaned)

    seen: set[str] = set()
    tokens: list[dict] = []
    for part in cleaned.split():
        raw = part.strip(" .")
        if not raw:
            continue
        lat = to_search_latin(raw)
        if not lat or lat in seen:
            continue
        seen.add(lat)
        has_cyr = bool(_CYRILLIC_RE.search(raw))
        cyr = normalize_string(raw) or ""
        # English-spelled brands typed in Latin (e.g. "coca cola", "nescafe",
        # "jacobs") map `c` to Cyrillic `к` (`koka`, `neskafe`, `jakobs`), while
        # Macedonian `c` (`cokolado`, `cips`) stays `c`. Offer `c->k` as an OR
        # alternative only when the user typed Latin `c` (not `ch`).
        lat_alt = ""
        if not has_cyr and "c" in lat and "ch" not in raw.lower():
            cand = lat.replace("c", "k")
            if cand != lat:
                lat_alt = cand
        tokens.append(
            {
                "raw": raw.lower(),
                "lat": lat,
                "lat_alt": lat_alt,
                "cyr": cyr,
                "has_cyr": has_cyr,
            }
        )
        if len(tokens) >= max_tokens:
            break
    return tokens
