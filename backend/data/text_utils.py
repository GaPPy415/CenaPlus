"""Shared text normalization helpers used by the API and data pipeline."""

import math
import re
from cyrtranslit import to_cyrillic, to_latin

_DECIMAL_RE = re.compile(r"(\d)\s*[.,]\s*(\d)")
_SEARCH_QTY_RE = re.compile(
    r"(?<!\w)(\d+(?:[.,]\d+)?)\s*"
    r"(кг|kg|kgs|гр|г|g|gr|grs|мл|ml|mls|литри|литар|лит|л|l|lt|парчиња|пар|ком|бр|pcs|kom|par)"
    r"(?!\w|%)\.?",
    re.IGNORECASE,
)
_QTY_UNIT_MAP: dict[str, tuple[str, float, str, str]] = {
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


def normalize_string(value: str | None) -> str | None:
    if not value:
        return None
    text = str(value).strip().lower().replace("w", "в").replace("y", "и")
    text = to_cyrillic(text, "mk").replace("’", "'").replace("`", "'")
    text = _DECIMAL_RE.sub(r"\1.\2", text)
    text = re.sub(r"[^\w\s%.]", " ", text, flags=re.UNICODE)
    text = re.sub(r"\s*%", "%", text)
    text = re.sub(r"(?<!\d)\.|\.(?!\d)", " ", text)
    return re.sub(r"\s+", " ", text).strip(" .") or None


def to_search_latin(value: str | None) -> str:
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
    return re.sub(r"\s+", " ", text).strip(" .")


def _format_qty_number(val: float) -> str:
    return str(int(val)) if val == int(val) else f"{val:g}"


def extract_search_quantity(raw_query: str) -> tuple[str, dict | None]:
    if not raw_query:
        return "", None
    matches = list(_SEARCH_QTY_RE.finditer(raw_query))
    if not matches:
        return raw_query.strip(), None
    match = matches[-1]
    spec = _QTY_UNIT_MAP.get(match.group(2).lower())
    if not spec:
        return raw_query.strip(), None
    try:
        num = float(match.group(1).replace(",", "."))
    except ValueError:
        return raw_query.strip(), None
    if not math.isfinite(num) or num <= 0 or num > 1_000_000:
        return raw_query.strip(), None
    qty_kind, mult, canon_unit, mk_unit = spec
    base_qty = round(num * mult, 3)
    num_str = _format_qty_number(num)
    display = f"{num_str} {mk_unit}" if mk_unit == "пар" else f"{num_str}{mk_unit}"
    remaining = re.sub(
        r"\s+",
        " ",
        (raw_query[: match.start()] + " " + raw_query[match.end() :]).strip(),
    )
    return remaining, {
        "value": num,
        "unit": canon_unit,
        "base_qty": base_qty,
        "qty_kind": qty_kind,
        "display": display,
    }


def tokenize_search_query(text: str, *, max_tokens: int = 8) -> list[dict]:
    if not text:
        return []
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
        lat_alt = ""
        if not has_cyr and "c" in lat and "ch" not in raw.lower():
            cand = lat.replace("c", "k")
            if cand != lat:
                lat_alt = cand
        elif has_cyr and "k" in lat and len(lat) >= 3:
            cand = lat.replace("k", "c")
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
