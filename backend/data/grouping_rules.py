"""Deterministic grouping rules — the single home for identity/variant logic.

Extracted from the collision study (`same_market_collisions.py`) so that both the
study and the grouper use exactly the same rules.

Vocabulary:
  identity key  = manufacturer_id + product_name_sorted + quantity + unit + is_fluid + variant_key
  variant       = anything that makes two same-named products different:
                  numbers+units (75М vs 100М), dimensions (24Х24СМ), gender (м/ж),
                  metadata leftovers (code, packaging, accessory, pack_count, shop…)
  promo         = wording that is NOT identity (гратис, промо, N+M, "со 2 чаши")
"""

from __future__ import annotations

import difflib
import hashlib
import json
import re

from backend.data.text_utils import normalize_string

# --------------------------------------------------------------------------
# metadata keys that describe the physical variant of the product
# --------------------------------------------------------------------------
VARIANT_KEY_ALIASES = {
    "dimensions": "dimensions", "dimension": "dimensions", "dimenzii": "dimensions",
    "size": "dimensions", "sizes": "dimensions", "dimensii": "dimensions",
    "packaging": "packaging", "pack": "packaging", "pakuvanje": "packaging",
    "packing": "packaging", "paket": "packaging", "pakovanje": "packaging",
    "code": "code", "model": "code", "sku": "code", "barcode": "code",
    "sifra": "code", "artikul": "code", "product_code": "code",
    "pack_count": "pack_count", "packcount": "pack_count", "units": "pack_count",
    "accessory": "accessory", "accessories": "accessory", "dodatok": "accessory",
}

# promo wording is not identity
PROMO_TOKENS = {
    "гратис", "промо", "акција", "акциja", "подарок", "бесплатно", "бонус",
    "попуст", "ново", "специјална", "специјална_понуда",
}
PROMO_KEYS = {"promo", "promotion", "акција", "промо"}

# unit-form words describe the physical form of the product
FORM_WORDS = {"парче", "парчиња", "цело", "цела", "рефус", "пакет", "пак", "сецкано", "лист"}

# unit spellings that are pure formatting
UNIT_CANON = {
    "г": "g", "гр": "g", "g": "g", "kg": "kg", "кг": "kg",
    "ml": "ml", "мл": "ml", "l": "l", "л": "l",
    "см": "cm", "cm": "cm", "мм": "mm", "mm": "mm", "m": "m", "м": "m",
}
NUMBER_UNIT_RE = re.compile(
    r"(\d+(?:[.,]\d+)?)\s*(гр|г|g|kg|кг|ml|мл|л|l|см|cm|мм|mm|m|м)\b",
    re.IGNORECASE,
)
DIMENSION_RE = re.compile(
    r"\b\d+(?:[.,]\d+)?\s*[xх×]\s*\d+(?:[.,]\d+)?(?:\s*[xх×]\s*\d+(?:[.,]\d+)?)?\b"
)

KEY_VERSION = 2


# --------------------------------------------------------------------------
# string helpers
# --------------------------------------------------------------------------
def canonicalize_units(name: str) -> str:
    """Fold unit spellings so "250 ГР" and "250Г" compare equal ("250g")."""
    def repl(match: re.Match) -> str:
        number = match.group(1).replace(",", ".")
        unit = UNIT_CANON.get(match.group(2).lower())
        return f"{number}{unit}" if unit else match.group(0)

    return NUMBER_UNIT_RE.sub(repl, name)


def strip_promo(name: str) -> str:
    """Drop promo wording and n+m patterns so campaigns don't look like variants."""
    text = re.sub(r"\b\d\s*\+\s*\d\b", " ", name)
    return " ".join(t for t in text.split() if t not in PROMO_TOKENS).strip()


def strip_metadata_promo(name: str, metadata) -> str:
    """Remove the tokens the model itself flagged as promo ("со 2 чаши")."""
    for key, value in (metadata or {}).items():
        if str(key).strip().lower() not in PROMO_KEYS or not value:
            continue
        for token in (normalize_string(str(value)) or "").split():
            name = re.sub(rf"(?<!\w){re.escape(token)}(?!\w)", " ", name)
    return " ".join(name.split())


def name_variant_signature(name: str) -> tuple:
    """Variant signals left inside the raw name: sizes (75М/100М), dimensions, gender."""
    signature = set()
    for number, unit in NUMBER_UNIT_RE.findall(name):
        signature.add(f"{number.replace(',', '.')}{UNIT_CANON.get(unit.lower(), unit.lower())}")
    for dims in DIMENSION_RE.findall(name):
        signature.add(re.sub(r"\s", "", dims))
    for token in re.findall(r"(?<!\d)\s(м|ж)\s", f" {name} "):
        signature.add(f"gender:{token}")
    for token in name.split():
        if token in {"машки", "женски"}:
            signature.add(f"gender:{token}")
    return tuple(sorted(signature))


def variant_dict(metadata) -> dict[str, str]:
    """Variant fingerprint as a dict (every key except promo wording is identity)."""
    out: dict[str, str] = {}
    for key, value in (metadata or {}).items():
        raw_key = str(key).strip().lower()
        if raw_key in PROMO_KEYS:
            continue
        canonical = VARIANT_KEY_ALIASES.get(raw_key, raw_key)
        text = normalize_string(str(value)) or ""
        text = re.sub(r"[\s×xх*.,-]", "", text)
        out[canonical] = out.get(canonical, "") + "|" + text
    return out


def canonical_variant(metadata) -> tuple:
    """Variant fingerprint from metadata: every key except promo wording is identity."""
    return tuple(sorted(variant_dict(metadata).items()))


def variants_compatible(a: dict[str, str], b: dict[str, str]) -> bool:
    """Compatible when no key present in both holds different values.

    A missing key means "unknown", not "different" — the model records leftovers
    inconsistently, so requiring identical key sets splits identical products.
    """
    return all(a[key] == b[key] for key in a.keys() & b.keys())


# --------------------------------------------------------------------------
# guarded fuzzy name merging
# --------------------------------------------------------------------------
# tokens that may differ without changing the product
SOFT_TOKENS = {"со", "и", "за", "од", "на", "во", "по", "до", "мм"}
# known spelling equivalences between shops (add as they are found)
TOKEN_SYNONYMS = {
    frozenset(("милк", "млеко")),
    frozenset(("концетрат", "концентрат")),
    frozenset(("еурокрем", "крем")),
    frozenset(("зејтин", "масло")),
    frozenset(("зеј", "масло")),
    frozenset(("зеј", "зејтин")),
    frozenset(("цлассиц", "класик")),
}
# Canonical key used only for candidate-pair indexing (so single-token synonyms
# like "еурокрем" and "крем" land in the same bucket before alignment runs).
SYNONYM_INDEX_CANON: dict[str, str] = {
    "милк": "млеко",
    "концетрат": "концентрат",
    "еурокрем": "крем",
    "зејтин": "масло",
    "зеј": "масло",
    "цлассиц": "класик",
}
BARE_BRAND_SENTINEL = "__bare__"


def _is_negation_pair(a: str, b: str) -> bool:
    """True for exact Macedonian negation opposites like газирана / негазирана."""
    return (a.startswith("не") and a[2:] == b) or (b.startswith("не") and b[2:] == a)


def _token_close(a: str, b: str) -> bool:
    if a == b or frozenset((a, b)) in TOKEN_SYNONYMS:
        return True
    if _is_negation_pair(a, b):
        return False
    return difflib.SequenceMatcher(None, a, b).ratio() >= 0.85


def has_digit(token: str) -> bool:
    return any(ch.isdigit() for ch in token)


def guarded_fuzzy_merge(name_a: str, name_b: str) -> bool:
    """Merge two names only when every difference is a typo or a soft word.

    Numeric/percentage/model tokens block the merge outright: `формула 1` vs
    `формула 2`, `батерии аа` vs `ааа`, `јогурт 0%` vs `10%` are different
    products even at 0.98 character similarity.
    """
    tokens_a, tokens_b = name_a.split(), name_b.split()
    if sorted(tokens_a) == sorted(tokens_b):
        return True

    counts_a, counts_b = {}, {}
    for token in tokens_a:
        counts_a[token] = counts_a.get(token, 0) + 1
    for token in tokens_b:
        counts_b[token] = counts_b.get(token, 0) + 1
    only_a = [t for t in counts_a for _ in range(counts_a[t] - counts_b.get(t, 0))]
    only_b = [t for t in counts_b for _ in range(counts_b[t] - counts_a.get(t, 0))]

    if not only_a and not only_b:
        return True
    if len(only_a) > 3 or len(only_b) > 3:
        return False
    if any(has_digit(t) for t in only_a + only_b):
        return False
    if not only_a or not only_b:
        # one name carries extra words: only soft words are acceptable
        return all(t in SOFT_TOKENS for t in (only_a or only_b))

    def all_match(source: list[str], target: list[str]) -> bool:
        pool = list(target)
        for token in source:
            match = next((cand for cand in pool if _token_close(token, cand)), None)
            if match is None:
                return False
            pool.remove(match)
        return True

    return all_match(only_a, only_b) and all_match(only_b, only_a)


# --------------------------------------------------------------------------
# identity key derivation
# --------------------------------------------------------------------------
def compute_keys(product_name: str | None, raw_name: str | None, metadata) -> tuple[str | None, str | None, str]:
    """Return (product_name_key, product_name_sorted, variant_key) for one product."""
    base = normalize_string(product_name) or ""
    base = canonicalize_units(strip_metadata_promo(strip_promo(base), metadata))
    if not base:
        # extraction produced no name: fall back to the cleaned raw name so these
        # rows keep an identity instead of all collapsing onto one NULL key
        base = canonicalize_units(strip_promo(normalize_string(raw_name) or ""))
    name_key = base or None
    name_sorted = " ".join(sorted(base.split())) or None

    signature = canonical_variant(metadata) + name_variant_signature(normalize_string(raw_name) or "")
    payload = json.dumps(signature, ensure_ascii=False, default=str)
    variant_key = hashlib.md5(payload.encode("utf-8")).hexdigest()
    return name_key, name_sorted, variant_key


# --------------------------------------------------------------------------
# Layers 1-4: Non-LLM cross-market blocking, safety guards, and IR matching
# --------------------------------------------------------------------------
CORE_GROCERY_CATEGORIES = {
    "Сосови, намази и конзерви",
    "Млечни производи",
    "Пекара",
    "Безалкохолни пијалоци",
    "Топли пијалоци",
    "Основни намирници",
    "Алкохолни пијалоци",
    "Слатки и грицки",
    "Замрзната храна",
    "Месо и ладна трпеза",
    "Здравје и исхрана",
    "Домашна хемија",
    "Лична хигиена",
    "Овошје и зеленчук",
    "Риба и морска храна",
    "Тутун и никотин",
    "Бебиња и деца",
    "Миленици",
}

NON_FOOD_CATEGORIES = {
    "Дом и домаќинство",
    "Облека",
    "Разно",
}

# Physical variant keys allowed to split cross-market groups (S2.3c allowlist).
# Shop-internal 4-10 digit ERP codes and descriptive LLM leftovers are dropped,
# while short/alphanumeric shade/pasta/model codes (e.g. no.48, 109, С126-6) are kept.
PHYSICAL_VARIANT_KEYS = {
    "dimensions",
    "packaging",
    "pack_count",
    "accessory",
    "shade",
    "color",
    "age",
    "weight_range",
    "alcohol",
    "layers",
    "power",
}

# Pure category/type boilerplate (never ingredients like кашкавал, сирење, путер, млеко, бисквит, житарици)
GENERIC_HEAD_NOUNS = {
    "чоколадо", "чоколада", "чок", "јогурт", "сок", "нектар", "пијалок", "пијалак", "вода",
    "кафе", "чај", "пиво", "вино", "аперитив", "ликер", "кекс", "наполитанки", "вафли",
    "мусли", "гранола", "каша", "чипс", "крекер", "крекери", "грицки",
    "паста", "шампон", "сапун", "крема", "крем", "еурокрем", "намаз", "лосион", "дезодоранс", "део",
    "детергент", "детер", "омекнувач", "средство", "освежувач", "чистач",
    "туна", "паштета", "салата", "сос", "кечап", "мајонез", "зачин", "супа",
    "маргарин", "марг", "масло", "зејтин", "зеј",
    "тестенини", "макарони", "шпагети", "леб", "пециво",
    "храна", "риба", "месо", "виршли", "салама", "кулен", "пршута",
    "бонбони", "бомбони", "гуми", "лижавка", "лижавче", "пудинг", "сладолед",
    "сет", "пакет", "производ", "композит", "композитен", "артикл", "вкус", "кондиционер", "регенератор",
}

# Pure ERP regulatory placeholder nouns (carry zero product/flavor identity)
ERP_PLACEHOLDER_TOKENS = frozenset(("производ", "композит", "композитен", "артикл"))

# Flagship/default modifiers that shops routinely omit on mono-SKU sizes
DEFAULT_VARIANT_TOKENS = frozenset(("класик", "класичен", "цлассиц", "оригинал", "оригинален"))

# Universal high-risk distinguishing modifiers (never silently dropped or swapped)
PROTECTED_MODIFIERS = {
    "протеин", "протеински", "протеинска", "протеинско",
    "без", "лактоза", "глутен", "шеќер", "шекер", "посна", "посен", "посно",
    "цел", "цели", "цело", "цела", "мелен", "мелена", "мелено", "сецкан", "сецкано",
    "кранчи", "crunchy", "црунцхи",
    "бел", "бела", "бело", "темен", "темна", "темно", "црн", "црна", "црно",
    "црвен", "црвена", "црвено", "зелен", "зелена", "зелено", "жолт", "жолта", "жолто",
    "син", "сина", "сино", "розев", "розева", "розево", "портокал",
    "лајт", "light", "лигхт", "диет", "дијет", "diet", "зиро", "зеро", "zero", "free", "фри", "фрее",
    "макс", "max", "мини", "mini", "микро", "xl", "xxl", "xxxl", "xs", "xxs", "хл", "ххл", "хххл", "хс",
    "аа", "ааа", "aa", "aaa", "lr6", "lr03",
    "сензитив", "сенситив", "нормал", "нормална", "сува", "масна", "интензив", "екстра", "ултра",
    "дневна", "ноќна", "ноќен", "дневен",
    "машки", "женски", "детски", "бебешки", "јуниор", "junior", "men", "women", "kids", "baby",
    "бонбониера", "бонбони", "прашок", "гел", "капсули", "таблети", "течен", "течна", "течно",
    "суво", "свежо", "дим", "димен", "димена", "димено", "лут", "лута", "луто", "благ", "блага", "благо",
    "газирана", "негазирана", "природна", "минерална", "изворска",
    "декаф", "безкофеинско", "турско", "еспресо", "филтер",
    "интегрален", "интегрална", "интегрално", "обичен", "обична", "обично",
    "класик", "класичен", "цлассиц", "оригинал", "оригинален",
    "голд", "gold", "премиум", "premium", "делукс", "deluxe",
    "резерва", "reserve", "барик", "barrique", "веритас", "селекшн", "селекшан", "селекција",
    "дуо", "трио", "мулти", "комбо", "рефил", "дополнување",
    "новогодишна", "новогодишен", "новогодишно",
}

APPLICATOR_FORMS = {
    "спреј": "spray",
    "стик": "stick",
    "рол": "rollon",
    "ролон": "rollon",
    "пена": "foam",
    "крема": "cream",
    "крем": "cream",
    "лосион": "lotion",
    "масло": "oil",
    "гел": "gel",
}

# Form/packaging words that never cross-align
ALL_FORM_WORDS = set(FORM_WORDS) | {
    "бонбони", "бонбониера", "колач", "колачи", "колачиња",
    "пакет", "пакетче", "стапче", "стапчиња", "снек", "млеко", "млечно",
}

_STANDARD_G_ML = (
    10, 15, 20, 25, 30, 35, 40, 45, 50, 60, 65, 70, 75, 80, 85, 90, 95, 100,
    110, 115, 120, 125, 130, 140, 150, 160, 170, 175, 180, 190, 200, 220, 225,
    240, 250, 270, 275, 280, 300, 320, 330, 350, 360, 375, 380, 400, 420, 450,
    480, 500, 550, 600, 650, 700, 720, 750, 800, 850, 900, 950, 1000,
    1200, 1250, 1500, 1750, 1800, 2000, 2500, 3000, 4000, 5000, 6000, 10000,
)
_STANDARD_PCS = (
    1, 2, 3, 4, 5, 6, 8, 10, 12, 15, 16, 18, 20, 24, 25, 30, 32, 36, 40, 48, 50, 60, 72, 80, 100,
)

_SP_PATTERN_A = re.compile(
    r"^\s*(\d+(?:[.,]\d+)?)\s*(?:ден\.?|д\.?)\s*/\s*(100\s*)?(кг|kg|гр|г|g|л|l|мл|ml|парче|пар|ком|pcs|ед)\b",
    re.IGNORECASE,
)
_SP_PATTERN_B = re.compile(
    r"^\s*(\d+(?:[.,]\d+)?)\s*(кг|kg|гр|г|g|л|l|мл|ml|парче|пар|par|ком|pcs|ед)\.?\s*:?\s*=\s*(\d+(?:[.,]\d+)?)",
    re.IGNORECASE,
)
# Zur / Dim format: "17.08 100 ГР", "43.60 100ГР", "9.70 100МЛ"
_SP_PATTERN_C = re.compile(
    r"^\s*(\d+(?:[.,]\d+)?)\s+(100\s*)?(кг|kg|гр|г|g|л|l|мл|ml|парче|пар|ком|pcs|ед)\b",
    re.IGNORECASE,
)
_GLUED_CODE_RE = re.compile(r"([А-Яа-яЃѓЅѕЈјЉљЊњЌќЏџA-Za-z]{4,})(\d{5,8})\b")
_ZUR_BACKTICK_RE = re.compile(r"(?<=[А-Яа-яЃѓЅѕЈјЉљЊњЌќЏџ])`(?=[А-Яа-яЃѓЅѕЈјЉљЊњЌќЏџ])")
_ZUR_RBRACKET_RE = re.compile(r"(?<=[А-Яа-яЃѓЅѕЈјЉљЊњЌќЏџ])\](?=[А-Яа-яЃѓЅѕЈјЉљЊњЌќЏџ])")
_ZUR_EDGE_BACKTICK_RE = re.compile(
    r"(?:^|[\s.,/])`([А-Яа-яЃѓЅѕЈјЉљЊњЌќЏџ]{2,})|([А-Яа-яЃѓЅѕЈјЉљЊњЌќЏџ]{2,})`(?:$|[\s.,/])"
)
_PCT_GLUED_RE = re.compile(r"^(\d+(?:\.\d+)?%)([^\s\d%]+)$")
_PCT_ONLY_RE = re.compile(r"^(\d+(?:\.\d+)?)%$")
_BARE_QTY_TOKEN_RE = re.compile(
    r"^\d+(?:[.,]\d+)?(?:g|kg|ml|l|pcs|гр|г|кг|мл|л)$",
    re.IGNORECASE,
)
_BARE_MULTIPACK_TOKEN_RE = re.compile(
    r"^\d+(?:[.,]\d+)?[xх×]\d+(?:[.,]\d+)?(?:g|kg|ml|l|pcs|гр|г|кг|мл|л)?$",
    re.IGNORECASE,
)
_ELIDA_TRAILING_CODE_RE = re.compile(r"\s{2,}(\d+)#?\s*$")
_ERP_ONLY_CODE_RE = re.compile(r"^\|?\d{4,10}$")

_RAW_BATTERY_RE = re.compile(
    r"(?<![А-Яа-яA-Za-z0-9])(ааа|аа|aaa|aa|lr03|lr6|cr\d{4}|9v|9в)(?![А-Яа-яA-Za-z0-9])",
    re.IGNORECASE,
)
_RAW_SPF_RE = re.compile(
    r"(?<![А-Яа-яA-Za-z0-9])(?:spf|спф|ф|f)\s*([0-9]{1,2}\+?)(?![А-Яа-яA-Za-z0-9])",
    re.IGNORECASE,
)
_RAW_FAT_RE = re.compile(r"(\d+(?:[.,]\d+)?)\s*%")
_RAW_AGE_PLUS_RE = re.compile(r"(?<![0-9])(\d{2})\+")
_RAW_LEN_M_RE = re.compile(r"(?<![0-9xх×*])(\d+(?:[.,]\d+)?)\s*(?:м|m)(?![а-яa-z0-9лl])", re.IGNORECASE)
_RAW_Q10_RE = re.compile(r"(?<![а-яa-z0-9])(?:q10|к10|ку10)(?![а-яa-z0-9])", re.IGNORECASE)
_RAW_EGG_SIZE_RE = re.compile(r"(?:^|[\s\-–—/\"“”„])(s|m|l|xl|с|м|л|хл)(?:$|[\s\-–—/\"“”„,.])", re.IGNORECASE)
_RAW_MULTIPACK_FRAC_RE = re.compile(r"(?<!\d)(1\s*/\s*[2-9])(?!\d)")
_RAW_XXL_RE = re.compile(r"(?<![а-яa-z0-9])(xxl|xxxl|ххл|хххл)(?![а-яa-z0-9])", re.IGNORECASE)
_EGG_SIZE_MAP = {"s": "s", "с": "s", "m": "m", "м": "m", "l": "l", "л": "l", "xl": "xl", "хл": "xl"}

_CYR_VOWELS = set("аеиоуaeiouy")
_PHONETIC_FOLD = str.maketrans({
    "з": "с", "ѕ": "с",
    "џ": "ч", "ѓ": "к", "ќ": "к",
    "њ": "н", "љ": "л",
    "ј": "и",
})
_MK_SUFFIXES = ("ски", "ска", "ско", "ени", "ена", "ено", "ен", "на", "но", "ни", "ци", "и", "а", "о")


def extract_raw_safety_sig(raw_name: str | None) -> dict[str, str]:
    """Critical physical specs pulled from raw name so metadata pruning can never lose them."""
    if not raw_name:
        return {}
    s = raw_name.lower()
    sig: dict[str, str] = {}

    bats = sorted({m.group(1).replace("a", "а") for m in _RAW_BATTERY_RE.finditer(s)})
    if bats:
        sig["battery"] = "|".join(bats)

    spfs = sorted({m.group(1) for m in _RAW_SPF_RE.finditer(s)})
    if spfs:
        sig["spf"] = "|".join(spfs)

    fats = sorted({str(float(m.group(1).replace(",", "."))) for m in _RAW_FAT_RE.finditer(s)})
    if fats:
        sig["pct"] = "|".join(fats)

    ages = sorted({m.group(1) for m in _RAW_AGE_PLUS_RE.finditer(s)})
    if ages:
        sig["age_plus"] = "|".join(ages)

    # Meter lengths (e.g. Fino foil 10m vs 20m vs 30m, baking paper 8m)
    # Only capture roll lengths >= 2m (skip 0.5m/1m misc) when no volume/mass unit follows
    lens = sorted({
        f"{float(m.group(1).replace(',', '.')):g}"
        for m in _RAW_LEN_M_RE.finditer(s)
        if 2.0 <= float(m.group(1).replace(",", ".")) <= 500.0
    })
    if lens and any(w in s for w in ("фолиј", "хартиј", "ролна", "кеси", "лента", "метар")):
        sig["len_m"] = "|".join(lens)

    if _RAW_Q10_RE.search(s):
        sig["q10"] = "1"

    if "јајц" in s or "jajc" in s:
        egg_sizes = sorted({_EGG_SIZE_MAP[m.group(1).lower()] for m in _RAW_EGG_SIZE_RE.finditer(s)})
        if egg_sizes:
            sig["egg_size"] = "|".join(egg_sizes)

    # Multi-pack suffixes like "72/1 1/2" vs "72/1 1/3" (wet wipes multi-packs)
    mpacks = sorted({re.sub(r"\s+", "", m.group(1)) for m in _RAW_MULTIPACK_FRAC_RE.finditer(s)})
    if mpacks and re.search(r"\b\d{2,3}\s*/\s*1\b", s):
        sig["mpack"] = "|".join(mpacks)

    if _RAW_XXL_RE.search(s):
        sig["xxl"] = "1"

    norm_toks = set((normalize_string(raw_name) or "").split())
    apps = sorted({APPLICATOR_FORMS[t] for t in norm_toks if t in APPLICATOR_FORMS})
    if len(apps) == 1:
        sig["app"] = apps[0]

    return sig


STRICT_RAW_SIG_KEYS = ("battery", "spf", "age_plus", "len_m", "q10", "egg_size", "mpack", "xxl")
STRICT_RAW_VARIANT_KEYS = frozenset(f"_raw_{k}" for k in STRICT_RAW_SIG_KEYS)


def safety_sigs_compatible(a: dict[str, str], b: dict[str, str]) -> bool:
    for strict_k in STRICT_RAW_SIG_KEYS:
        if (strict_k in a or strict_k in b) and a.get(strict_k) != b.get(strict_k):
            return False
    for both_k in ("pct", "app"):
        if both_k in a and both_k in b and a[both_k] != b[both_k]:
            return False
    return True


def recover_qty_from_singular_price(price: int | None, singular_price: str | None) -> tuple[float | None, str | None]:
    """Derive (base_qty, kind) from price / singular_price when within +/-4% of a standard size."""
    if not price or price <= 0 or not singular_price:
        return None, None
    s = singular_price.strip()
    ref_val = None
    unit_raw = None
    unit_price = None

    m = _SP_PATTERN_A.match(s)
    if m:
        unit_price = float(m.group(1).replace(",", "."))
        ref_val = 100.0 if m.group(2) else 1.0
        unit_raw = m.group(3).lower()
    else:
        m = _SP_PATTERN_B.match(s)
        if m:
            ref_val = float(m.group(1).replace(",", "."))
            unit_raw = m.group(2).lower()
            unit_price = float(m.group(3).replace(",", "."))
        else:
            m = _SP_PATTERN_C.match(s)
            if m:
                unit_price = float(m.group(1).replace(",", "."))
                ref_val = 100.0 if m.group(2) else 1.0
                unit_raw = m.group(3).lower()

    if not unit_price or unit_price <= 0 or not unit_raw:
        return None, None

    ratio = price / unit_price
    if unit_raw in ("кг", "kg", "л", "l"):
        raw_base = ratio * ref_val * 1000.0
        kind = "mv"
        standards = _STANDARD_G_ML
    elif unit_raw in ("гр", "г", "g", "мл", "ml"):
        raw_base = ratio * ref_val
        kind = "mv"
        standards = _STANDARD_G_ML
    elif unit_raw in ("парче", "пар", "par", "ком", "pcs", "ед"):
        raw_base = ratio * ref_val
        kind = "pcs"
        standards = _STANDARD_PCS
    else:
        return None, None

    best = min(standards, key=lambda x: abs(x - raw_base))
    if best > 0 and abs(raw_base - best) / best <= 0.04:
        return float(best), kind
    return None, None


def unified_base_qty(qty_val, qty_unit: str | None) -> tuple[str | None, float | None]:
    """Fold g/kg/ml/l onto one numeric base scale (grams/ml) so 400g == 400ml and 1kg == 1000g."""
    if qty_val is None or not qty_unit:
        return None, None
    val = float(qty_val)
    if qty_unit in ("g", "ml"):
        return "mv", round(val, 2)
    if qty_unit in ("kg", "l"):
        return "mv", round(val * 1000.0, 2)
    if qty_unit == "pcs":
        return "pcs", round(val, 2)
    return qty_unit, round(val, 2)


def clean_variant_allowlist(
    variant: dict | None,
    raw_sig: dict[str, str],
    *,
    raw_name: str | None = None,
    market: str | None = None,
) -> dict[str, str]:
    """Filter variant dict to physical keys + short/alphanumeric model codes + raw safety specs."""
    out = {k: v for k, v in (variant or {}).items() if k in PHYSICAL_VARIANT_KEYS}
    code_val = (variant or {}).get("code")
    if code_val and not _ERP_ONLY_CODE_RE.match(str(code_val).strip()):
        drop_elida = False
        if market == "elida" and raw_name:
            em = _ELIDA_TRAILING_CODE_RE.search(raw_name)
            if em and str(code_val).strip().lstrip("|") == em.group(1):
                drop_elida = True
        if not drop_elida:
            out["code"] = code_val
    for k in (*STRICT_RAW_SIG_KEYS, "pct"):
        if k in raw_sig:
            out[f"_raw_{k}"] = raw_sig[k]
    return out


def pct_value(token: str) -> str | None:
    m = _PCT_ONLY_RE.match(token)
    if not m:
        return None
    return str(float(m.group(1)))


def clean_name_tokens(
    product_name_key: str | None,
    raw_name: str | None,
    manufacturer_id: int | None,
    alias_map: dict[int, dict[str, str]] | None = None,
    mfr_own_tokens: dict[int, set[str]] | None = None,
    *,
    is_null_product_name: bool = False,
    has_qty: bool = False,
    variant: dict[str, str] | None = None,
    market: str | None = None,
) -> list[str]:
    """Repair Zur backtick=ж leaks, split glued %word, recover glued-code words,
    apply token aliases, strip leaked brand tokens, and normalize bare-brand rows."""
    key = product_name_key or ""
    raw = raw_name or ""

    if "`" in raw and _ZUR_BACKTICK_RE.search(raw):
        for m in re.finditer(r"[А-Яа-яЃѓЅѕЈјЉљЊњЌќЏџ]+`[А-Яа-яЃѓЅѕЈјЉљЊњЌќЏџ]+", raw):
            bad_parts = m.group(0).lower().split("`")
            good_word = normalize_string(m.group(0).replace("`", "ж")) or ""
            if len(bad_parts) == 2 and good_word:
                p0 = normalize_string(bad_parts[0]) or ""
                p1 = normalize_string(bad_parts[1]) or ""
                toks = key.split()
                if p0 in toks and p1 in toks:
                    toks.remove(p0)
                    toks.remove(p1)
                    toks.append(good_word)
                    key = " ".join(toks)

    if "]" in raw and _ZUR_RBRACKET_RE.search(raw):
        for m in re.finditer(r"[А-Яа-яЃѓЅѕЈјЉљЊњЌќЏџ]+\][А-Яа-яЃѓЅѕЈјЉљЊњЌќЏџ]+", raw):
            bad_parts = m.group(0).lower().split("]")
            good_word = normalize_string(m.group(0).replace("]", "ќ")) or ""
            if len(bad_parts) == 2 and good_word:
                p0 = normalize_string(bad_parts[0]) or ""
                p1 = normalize_string(bad_parts[1]) or ""
                toks = key.split()
                if p0 in toks and p1 in toks:
                    toks.remove(p0)
                    toks.remove(p1)
                    toks.append(good_word)
                    key = " ".join(toks)

    toks = key.split()

    if "`" in raw:
        for m in _ZUR_EDGE_BACKTICK_RE.finditer(raw):
            if m.group(1):
                bad = normalize_string(m.group(1)) or ""
                good = normalize_string("ж" + m.group(1)) or ""
            else:
                bad = normalize_string(m.group(2)) or ""
                good = normalize_string(m.group(2) + "ж") or ""
            if bad and good and bad in toks:
                toks = [good if t == bad else t for t in toks]

    for m in _GLUED_CODE_RE.finditer(raw):
        word = normalize_string(m.group(1)) or ""
        if len(word) >= 4 and word not in toks:
            toks.append(word)

    # Split glued "%word" tokens like "13%лешник" -> ["13%", "лешник"]
    expanded: list[str] = []
    for t in toks:
        pm = _PCT_GLUED_RE.match(t)
        if pm:
            expanded.append(pm.group(1))
            expanded.append(pm.group(2))
        else:
            expanded.append(t)
    toks = expanded

    if alias_map and manufacturer_id is not None:
        mfr_aliases = alias_map.get(manufacturer_id)
        if mfr_aliases:
            toks = [mfr_aliases.get(t, t) for t in toks]

    if mfr_own_tokens and manufacturer_id is not None and len(toks) > 1:
        own = mfr_own_tokens.get(manufacturer_id)
        if own:
            filtered = [t for t in toks if t not in own]
            if filtered:
                toks = filtered

    # Deduplicate repeated tokens (e.g. KAM "short - long" duplicated words)
    toks = list(dict.fromkeys(toks))

    # Bare-brand fallback cleanup: when extraction produced product_name=None on a
    # branded+sized item (e.g. "НУТЕЛА 400 Г", "КОКА КОЛА ПЕТ 1.75L"), compute_keys()
    # fell back to the raw name which leaves "400g" / "1.75l" / "пет" in tokens and
    # causes false numeric vetoes against named counterparts.
    if is_null_product_name and manufacturer_id is not None and has_qty:
        own = (mfr_own_tokens or {}).get(manufacturer_id, set())
        pkg_val = (variant or {}).get("packaging", "")
        pack_cnt = (variant or {}).get("pack_count", "").lstrip("|")
        elida_code = None
        if market == "elida":
            em = _ELIDA_TRAILING_CODE_RE.search(raw)
            if em:
                elida_code = em.group(1)

        cleaned: list[str] = []
        for t in toks:
            if t in own:
                continue
            if _BARE_QTY_TOKEN_RE.match(t) or _BARE_MULTIPACK_TOKEN_RE.match(t):
                continue
            if pack_cnt and t == pack_cnt:
                continue
            if elida_code and t == elida_code:
                continue
            if pkg_val and len(t) >= 3 and t in pkg_val:
                continue
            cleaned.append(t)
        if not cleaned:
            return [BARE_BRAND_SENTINEL]
        toks = cleaned

    return toks


def consonant_skeleton(token: str) -> str:
    """Consonant skeleton for Cyrillic/transliterated tokens (алпен/алпин/алпине -> лпн)."""
    if not token:
        return ""
    folded = token.translate(_PHONETIC_FOLD)
    chars = [c for c in folded if c not in _CYR_VOWELS]
    out: list[str] = []
    for c in chars:
        if not out or out[-1] != c:
            out.append(c)
    return "".join(out)


def mk_stem(token: str) -> str:
    if len(token) < 6 or has_digit(token):
        return token
    for suf in _MK_SUFFIXES:
        if token.endswith(suf) and len(token) - len(suf) >= 4:
            return token[: -len(suf)]
    return token


def _levenshtein_bounded(a: str, b: str, max_d: int = 2) -> int:
    if a == b:
        return 0
    if abs(len(a) - len(b)) > max_d:
        return max_d + 1
    prev = list(range(len(b) + 1))
    for i, ca in enumerate(a, 1):
        curr = [i]
        row_min = i
        for j, cb in enumerate(b, 1):
            v = min(prev[j] + 1, curr[j - 1] + 1, prev[j - 1] + (ca != cb))
            curr.append(v)
            if v < row_min:
                row_min = v
        if row_min > max_d:
            return max_d + 1
        prev = curr
    return prev[-1]


def tokens_align(a: str, b: str) -> bool:
    """True when two tokens are strongly aligned (exact, synonym, phonetic, stem, or prefix abbrev)."""
    if a == b:
        return True
    if frozenset((a, b)) in TOKEN_SYNONYMS:
        return True
    if _is_negation_pair(a, b):
        return False
    if has_digit(a) or has_digit(b):
        return False
    if a in ALL_FORM_WORDS or b in ALL_FORM_WORDS:
        return False
    if a in PROTECTED_MODIFIERS or b in PROTECTED_MODIFIERS:
        return len(a) >= 5 and len(b) >= 5 and mk_stem(a) == mk_stem(b)

    short, long_ = (a, b) if len(a) <= len(b) else (b, a)
    if len(short) < 3:
        return False

    if len(short) >= 5 and mk_stem(a) == mk_stem(b):
        return True

    if long_.startswith(short):
        if len(short) >= 4 and len(long_) - len(short) <= 7:
            return True
        if len(short) == 3 and len(long_) >= 6:
            return True

    if len(short) >= 4 and a[0] == b[0]:
        sa, sb = consonant_skeleton(a), consonant_skeleton(b)
        if len(sa) >= 3 and sa == sb and abs(len(a) - len(b)) <= 2:
            return True
        if (
            len(short) >= 6
            and a[:2] == b[:2]
            and len(sa) >= 4
            and len(sb) >= 4
            and _levenshtein_bounded(sa, sb, 1) <= 1
            and _levenshtein_bounded(a, b, 2) <= 2
        ):
            return True

    if len(short) >= 5 and a[0] == b[0] and _levenshtein_bounded(a, b, 1) <= 1:
        return True

    return False
