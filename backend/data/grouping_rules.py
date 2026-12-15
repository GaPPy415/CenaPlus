"""Deterministic grouping rules, identity keys, safety signatures, and token alignment."""

from __future__ import annotations

import difflib
import hashlib
import json
import re
from collections import Counter

from backend.data.text_utils import normalize_string

KEY_VERSION = 2
BARE_BRAND_SENTINEL = "__bare__"
VARIANT_KEY_ALIASES = {
    a: c
    for c, xs in (
        ("dimensions", "dimensions dimension dimenzii size sizes dimensii"),
        ("packaging", "packaging pack pakuvanje packing paket pakovanje"),
        ("code", "code model sku barcode sifra artikul product_code"),
        ("pack_count", "pack_count packcount units"),
        ("accessory", "accessory accessories dodatok"),
    )
    for a in xs.split()
}
PROMO_TOKENS = set(
    "гратис промо акција акциja подарок бесплатно бонус попуст ново специјална специјална_понуда".split()
)
PROMO_KEYS = {"promo", "promotion", "акција", "промо"}
FORM_WORDS = set("парче парчиња цело цела рефус пакет пак сецкано лист".split())
UNIT_CANON = {
    "г": "g",
    "гр": "g",
    "g": "g",
    "kg": "kg",
    "кг": "kg",
    "ml": "ml",
    "мл": "ml",
    "l": "l",
    "л": "l",
    "см": "cm",
    "cm": "cm",
    "мм": "mm",
    "mm": "mm",
    "m": "m",
    "м": "m",
}
SOFT_TOKENS = set("со и за од на во по до мм".split())
SYNONYM_INDEX_CANON = {
    "милк": "млеко",
    "концетрат": "концентрат",
    "еурокрем": "крем",
    "зејтин": "масло",
    "зеј": "масло",
    "цлассиц": "класик",
}
TOKEN_SYNONYMS = {frozenset(p) for p in SYNONYM_INDEX_CANON.items()} | {
    frozenset(("зеј", "зејтин"))
}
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
NON_FOOD_CATEGORIES = {"Дом и домаќинство", "Облека", "Разно"}
PHYSICAL_VARIANT_KEYS = set(
    "dimensions packaging pack_count accessory shade color age weight_range alcohol layers power".split()
)
GENERIC_HEAD_NOUNS = set(
    "чоколадо чоколада чок јогурт сок нектар пијалок пијалак вода кафе чај пиво вино аперитив ликер кекс наполитанки вафли мусли гранола "
    "каша чипс крекер крекери грицки паста шампон сапун крема крем еурокрем намаз лосион дезодоранс део детергент детер омекнувач средство "
    "освежувач чистач туна паштета салата сос кечап мајонез зачин супа маргарин марг масло зејтин зеј тестенини макарони шпагети леб пециво храна риба месо виршли салама "
    "кулен пршута бонбони бомбони гуми лижавка лижавче пудинг сладолед сет пакет производ композит композитен артикл вкус кондиционер регенератор".split()
)
ERP_PLACEHOLDER_TOKENS = frozenset(("производ", "композит", "композитен", "артикл"))
DEFAULT_VARIANT_TOKENS = frozenset(
    ("класик", "класичен", "цлассиц", "оригинал", "оригинален")
)
PROTECTED_MODIFIERS = set(
    "протеин протеински протеинска протеинско без лактоза глутен шеќер шекер посна посен посно цел цели цело цела мелен мелена мелено "
    "сецкан сецкано кранчи crunchy црунцхи бел бела бело темен темна темно црн црна црно црвен црвена црвено зелен зелена зелено жолт жолта "
    "жолто син сина сино розев розева розево портокал лајт light лигхт диет дијет diet зиро зеро zero free фри фрее макс max мини mini микро xl xxl xxxl "
    "xs xxs хл ххл хххл хс аа ааа aa aaa lr6 lr03 сензитив сенситив нормал нормална сува масна интензив екстра ултра дневна ноќна ноќен "
    "дневен машки женски детски бебешки јуниор junior men women kids baby бонбониера бонбони прашок гел капсули таблети течен течна течно "
    "суво свежо дим димен димена димено лут лута луто благ блага благо газирана негазирана природна минерална изворска декаф безкофеинско "
    "турско еспресо филтер интегрален интегрална интегрално обичен обична обично класик класичен цлассиц оригинал оригинален голд gold премиум "
    "premium делукс deluxe резерва reserve барик barrique веритас селекшн селекшан селекција дуо трио мулти комбо рефил дополнување "
    "новогодишна новогодишен новогодишно".split()
)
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
ALL_FORM_WORDS = FORM_WORDS | set(
    "бонбони бонбониера колач колачи колачиња пакет пакетче стапче стапчиња снек млеко млечно".split()
)
STRICT_RAW_SIG_KEYS = (
    "battery",
    "spf",
    "age_plus",
    "len_m",
    "q10",
    "egg_size",
    "mpack",
    "xxl",
)
STRICT_RAW_VARIANT_KEYS = frozenset(f"_raw_{k}" for k in STRICT_RAW_SIG_KEYS)
_STANDARD_G_ML = (
    10,
    15,
    20,
    25,
    30,
    35,
    40,
    45,
    50,
    60,
    65,
    70,
    75,
    80,
    85,
    90,
    95,
    100,
    110,
    115,
    120,
    125,
    130,
    140,
    150,
    160,
    170,
    175,
    180,
    190,
    200,
    220,
    225,
    240,
    250,
    270,
    275,
    280,
    300,
    320,
    330,
    350,
    360,
    375,
    380,
    400,
    420,
    450,
    480,
    500,
    550,
    600,
    650,
    700,
    720,
    750,
    800,
    850,
    900,
    950,
    1000,
    1200,
    1250,
    1500,
    1750,
    1800,
    2000,
    2500,
    3000,
    4000,
    5000,
    6000,
    10000,
)
_STANDARD_PCS = (
    1,
    2,
    3,
    4,
    5,
    6,
    8,
    10,
    12,
    15,
    16,
    18,
    20,
    24,
    25,
    30,
    32,
    36,
    40,
    48,
    50,
    60,
    72,
    80,
    100,
)
_SP_UNIT_SCALE = {
    **{u: (1000.0, "mv", _STANDARD_G_ML) for u in ("кг", "kg", "л", "l")},
    **{u: (1.0, "mv", _STANDARD_G_ML) for u in ("гр", "г", "g", "мл", "ml")},
    **{
        u: (1.0, "pcs", _STANDARD_PCS)
        for u in ("парче", "пар", "par", "ком", "pcs", "ед")
    },
}
_CYR = "А-Яа-яЃѓЅѕЈјЉљЊњЌќЏџ"
NUMBER_UNIT_RE = re.compile(
    r"(\d+(?:[.,]\d+)?)\s*(гр|г|g|kg|кг|ml|мл|л|l|см|cm|мм|mm|m|м)\b", re.IGNORECASE
)
DIMENSION_RE = re.compile(
    r"\b\d+(?:[.,]\d+)?\s*[xх×]\s*\d+(?:[.,]\d+)?(?:\s*[xх×]\s*\d+(?:[.,]\d+)?)?\b"
)
_SP_PATTERN_B = re.compile(
    r"^\s*(\d+(?:[.,]\d+)?)\s*(кг|kg|гр|г|g|л|l|мл|ml|парче|пар|par|ком|pcs|ед)\.?\s*:?\s*=\s*(\d+(?:[.,]\d+)?)",
    re.IGNORECASE,
)
_SP_PATTERN_AC = re.compile(
    r"^\s*(\d+(?:[.,]\d+)?)(?:\s*(?:ден\.?|д\.?)\s*/\s*|\s+)(100\s*)?(кг|kg|гр|г|g|л|l|мл|ml|парче|пар|ком|pcs|ед)\b",
    re.IGNORECASE,
)
_GLUED_CODE_RE = re.compile(rf"([{_CYR}A-Za-z]{{4,}})(\d{{5,8}})\b")
_ZUR_REPAIRS = (
    (
        "`",
        "ж",
        re.compile(rf"(?<=[{_CYR}])`(?=[{_CYR}])"),
        re.compile(rf"[{_CYR}]+`[{_CYR}]+"),
    ),
    (
        "]",
        "ќ",
        re.compile(rf"(?<=[{_CYR}])\](?=[{_CYR}])"),
        re.compile(rf"[{_CYR}]+\][{_CYR}]+"),
    ),
)
_ZUR_EDGE_BACKTICK_RE = re.compile(
    rf"(?:^|[\s.,/])`([{_CYR}]{{2,}})|([{_CYR}]{{2,}})`(?:$|[\s.,/])"
)
_PCT_GLUED_RE = re.compile(r"^(\d+(?:\.\d+)?%)([^\s\d%]+)$")
_PCT_ONLY_RE = re.compile(r"^(\d+(?:\.\d+)?)%$")
_BARE_QTY_RE = re.compile(
    r"^\d+(?:[.,]\d+)?(?:g|kg|ml|l|pcs|гр|г|кг|мл|л)$|^\d+(?:[.,]\d+)?[xх×]\d+(?:[.,]\d+)?(?:g|kg|ml|l|pcs|гр|г|кг|мл|л)?$",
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
_RAW_LEN_M_RE = re.compile(
    r"(?<![0-9xх×*])(\d+(?:[.,]\d+)?)\s*(?:м|m)(?![а-яa-z0-9лl])", re.IGNORECASE
)
_RAW_Q10_RE = re.compile(
    r"(?<![а-яa-z0-9])(?:q10|к10|ку10)(?![а-яa-z0-9])", re.IGNORECASE
)
_RAW_EGG_SIZE_RE = re.compile(
    r"(?:^|[\s\-–—/\"“”„])(s|m|l|xl|с|м|л|хл)(?:$|[\s\-–—/\"“”„,.])", re.IGNORECASE
)
_RAW_MULTIPACK_FRAC_RE = re.compile(r"(?<!\d)(1\s*/\s*[2-9])(?!\d)")
_RAW_XXL_RE = re.compile(
    r"(?<![а-яa-z0-9])(xxl|xxxl|ххл|хххл)(?![а-яa-z0-9])", re.IGNORECASE
)
_EGG_SIZE_MAP = {
    "s": "s",
    "с": "s",
    "m": "m",
    "м": "m",
    "l": "l",
    "л": "l",
    "xl": "xl",
    "хл": "xl",
}
_CYR_VOWELS = set("аеиоуaeiouy")
_PHONETIC_FOLD = str.maketrans(
    {"з": "с", "ѕ": "с", "џ": "ч", "ѓ": "к", "ќ": "к", "њ": "н", "љ": "л", "ј": "и"}
)
_MK_SUFFIXES = (
    "ски",
    "ска",
    "ско",
    "ени",
    "ена",
    "ено",
    "ен",
    "на",
    "но",
    "ни",
    "ци",
    "и",
    "а",
    "о",
)


def canonicalize_units(name: str) -> str:
    return NUMBER_UNIT_RE.sub(
        lambda m: (
            f"{m.group(1).replace(',', '.')}{u}"
            if (u := UNIT_CANON.get(m.group(2).lower()))
            else m.group(0)
        ),
        name,
    )


def strip_promo(name: str) -> str:
    return " ".join(
        t
        for t in re.sub(r"\b\d\s*\+\s*\d\b", " ", name).split()
        if t not in PROMO_TOKENS
    ).strip()


def strip_metadata_promo(name: str, metadata) -> str:
    for key, value in (metadata or {}).items():
        if str(key).strip().lower() in PROMO_KEYS and value:
            for tok in (normalize_string(str(value)) or "").split():
                name = re.sub(rf"(?<!\w){re.escape(tok)}(?!\w)", " ", name)
    return " ".join(name.split())


def name_variant_signature(name: str) -> tuple:
    sig = {
        f"{n.replace(',', '.')}{UNIT_CANON.get(u.lower(), u.lower())}"
        for n, u in NUMBER_UNIT_RE.findall(name)
    }
    sig.update(re.sub(r"\s", "", d) for d in DIMENSION_RE.findall(name))
    sig.update(f"gender:{t}" for t in re.findall(r"(?<!\d)\s(м|ж)\s", f" {name} "))
    sig.update(f"gender:{t}" for t in name.split() if t in {"машки", "женски"})
    return tuple(sorted(sig))


def variant_dict(metadata) -> dict[str, str]:
    out: dict[str, str] = {}
    for key, value in (metadata or {}).items():
        if (rk := str(key).strip().lower()) not in PROMO_KEYS:
            c = VARIANT_KEY_ALIASES.get(rk, rk)
            out[c] = (
                out.get(c, "")
                + "|"
                + re.sub(r"[\s×xх*.,-]", "", normalize_string(str(value)) or "")
            )
    return out


def canonical_variant(metadata) -> tuple:
    return tuple(sorted(variant_dict(metadata).items()))


def variants_compatible(a: dict, b: dict) -> bool:
    return all(a[k] == b[k] for k in a.keys() & b.keys())


def _is_negation_pair(a: str, b: str) -> bool:
    return (a.startswith("не") and a[2:] == b) or (b.startswith("не") and b[2:] == a)


def _token_close(a: str, b: str) -> bool:
    return (
        a == b
        or frozenset((a, b)) in TOKEN_SYNONYMS
        or (
            not _is_negation_pair(a, b)
            and difflib.SequenceMatcher(None, a, b).ratio() >= 0.85
        )
    )


def has_digit(token: str) -> bool:
    return any(ch.isdigit() for ch in token)


def guarded_fuzzy_merge(name_a: str, name_b: str) -> bool:
    ca = Counter(name_a.split())
    cb = Counter(name_b.split())
    if ca == cb:
        return True
    only_a = list((ca - cb).elements())
    only_b = list((cb - ca).elements())
    if len(only_a) > 3 or len(only_b) > 3 or any(has_digit(t) for t in only_a + only_b):
        return False
    if not only_a or not only_b:
        return all(t in SOFT_TOKENS for t in (only_a or only_b))

    def all_match(src: list[str], dst: list[str]) -> bool:
        pool = list(dst)
        for tok in src:
            if (hit := next((c for c in pool if _token_close(tok, c)), None)) is None:
                return False
            pool.remove(hit)
        return True

    return all_match(only_a, only_b) and all_match(only_b, only_a)


def compute_keys(
    product_name: str | None, raw_name: str | None, metadata
) -> tuple[str | None, str | None, str]:
    base = canonicalize_units(
        strip_metadata_promo(
            strip_promo(normalize_string(product_name) or ""), metadata
        )
    ) or canonicalize_units(strip_promo(normalize_string(raw_name) or ""))
    sig = canonical_variant(metadata) + name_variant_signature(
        normalize_string(raw_name) or ""
    )
    return (
        (base or None),
        (" ".join(sorted(base.split())) or None),
        hashlib.md5(
            json.dumps(sig, ensure_ascii=False, default=str).encode("utf-8")
        ).hexdigest(),
    )


def extract_raw_safety_sig(raw_name: str | None) -> dict[str, str]:
    if not raw_name:
        return {}
    s = raw_name.lower()
    sig = {}
    for k, vals in (
        (
            "battery",
            sorted({m.group(1).replace("a", "а") for m in _RAW_BATTERY_RE.finditer(s)}),
        ),
        ("spf", sorted({m.group(1) for m in _RAW_SPF_RE.finditer(s)})),
        (
            "pct",
            sorted(
                {
                    str(float(m.group(1).replace(",", ".")))
                    for m in _RAW_FAT_RE.finditer(s)
                }
            ),
        ),
        ("age_plus", sorted({m.group(1) for m in _RAW_AGE_PLUS_RE.finditer(s)})),
    ):
        if vals:
            sig[k] = "|".join(vals)
    if (
        lens := sorted(
            {
                f"{v:g}"
                for m in _RAW_LEN_M_RE.finditer(s)
                if 2.0 <= (v := float(m.group(1).replace(",", "."))) <= 500.0
            }
        )
    ) and any(w in s for w in ("фолиј", "хартиј", "ролна", "кеси", "лента", "метар")):
        sig["len_m"] = "|".join(lens)
    if _RAW_Q10_RE.search(s):
        sig["q10"] = "1"
    if ("јајц" in s or "jajc" in s) and (
        eggs := sorted(
            {_EGG_SIZE_MAP[m.group(1).lower()] for m in _RAW_EGG_SIZE_RE.finditer(s)}
        )
    ):
        sig["egg_size"] = "|".join(eggs)
    if (
        mpacks := sorted(
            {re.sub(r"\s+", "", m.group(1)) for m in _RAW_MULTIPACK_FRAC_RE.finditer(s)}
        )
    ) and re.search(r"\b\d{2,3}\s*/\s*1\b", s):
        sig["mpack"] = "|".join(mpacks)
    if _RAW_XXL_RE.search(s):
        sig["xxl"] = "1"
    if (
        len(
            apps := sorted(
                {
                    APPLICATOR_FORMS[t]
                    for t in (normalize_string(raw_name) or "").split()
                    if t in APPLICATOR_FORMS
                }
            )
        )
        == 1
    ):
        sig["app"] = apps[0]
    return sig


def safety_sigs_compatible(a: dict[str, str], b: dict[str, str]) -> bool:
    return all(
        a.get(k) == b.get(k) for k in STRICT_RAW_SIG_KEYS if k in a or k in b
    ) and all(a[k] == b[k] for k in ("pct", "app") if k in a and k in b)


def pct_value(token: str) -> str | None:
    return str(float(m.group(1))) if (m := _PCT_ONLY_RE.match(token)) else None


def recover_qty_from_singular_price(
    price: int | None, singular_price: str | None
) -> tuple[float | None, str | None]:
    if not price or price <= 0 or not singular_price:
        return None, None
    s = singular_price.strip()
    if m := _SP_PATTERN_B.match(s):
        ref_val = float(m.group(1).replace(",", "."))
        unit_raw = m.group(2).lower()
        unit_price = float(m.group(3).replace(",", "."))
    elif m := _SP_PATTERN_AC.match(s):
        unit_price = float(m.group(1).replace(",", "."))
        ref_val = 100.0 if m.group(2) else 1.0
        unit_raw = m.group(3).lower()
    else:
        return None, None
    if unit_price <= 0 or unit_raw not in _SP_UNIT_SCALE:
        return None, None
    scale, kind, standards = _SP_UNIT_SCALE[unit_raw]
    raw_base = (price / unit_price) * ref_val * scale
    best = min(standards, key=lambda x: abs(x - raw_base))
    return (
        (float(best), kind)
        if best > 0 and abs(raw_base - best) / best <= 0.04
        else (None, None)
    )


def unified_base_qty(qty_val, qty_unit: str | None) -> tuple[str | None, float | None]:
    if qty_val is None or not qty_unit:
        return None, None
    val = float(qty_val)
    return (
        ("mv", round(val, 2))
        if qty_unit in ("g", "ml")
        else (
            ("mv", round(val * 1000.0, 2))
            if qty_unit in ("kg", "l")
            else (("pcs" if qty_unit == "pcs" else qty_unit), round(val, 2))
        )
    )


def clean_variant_allowlist(
    variant: dict | None,
    raw_sig: dict[str, str],
    *,
    raw_name: str | None = None,
    market: str | None = None,
) -> dict[str, str]:
    out = {k: v for k, v in (variant or {}).items() if k in PHYSICAL_VARIANT_KEYS}
    if (code_val := (variant or {}).get("code")) and not _ERP_ONLY_CODE_RE.match(
        str(code_val).strip()
    ):
        em = (
            _ELIDA_TRAILING_CODE_RE.search(raw_name)
            if (market == "elida" and raw_name)
            else None
        )
        if not (em and str(code_val).strip().lstrip("|") == em.group(1)):
            out["code"] = code_val
    out.update(
        {f"_raw_{k}": raw_sig[k] for k in (*STRICT_RAW_SIG_KEYS, "pct") if k in raw_sig}
    )
    return out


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
    key = product_name_key or ""
    raw = raw_name or ""
    for bad_ch, good_ch, check_rx, word_rx in _ZUR_REPAIRS:
        if bad_ch in raw and check_rx.search(raw):
            for m in word_rx.finditer(raw):
                parts = m.group(0).lower().split(bad_ch)
                good = normalize_string(m.group(0).replace(bad_ch, good_ch)) or ""
                if len(parts) == 2 and good:
                    p0 = normalize_string(parts[0]) or ""
                    p1 = normalize_string(parts[1]) or ""
                    toks = key.split()
                    if p0 in toks and p1 in toks:
                        toks.remove(p0)
                        toks.remove(p1)
                        toks.append(good)
                        key = " ".join(toks)
    toks = key.split()
    if "`" in raw:
        for m in _ZUR_EDGE_BACKTICK_RE.finditer(raw):
            src = m.group(1) or m.group(2)
            bad = normalize_string(src) or ""
            good = normalize_string(("ж" + src) if m.group(1) else (src + "ж")) or ""
            if bad and good and bad in toks:
                toks = [good if t == bad else t for t in toks]
    for m in _GLUED_CODE_RE.finditer(raw):
        if len(word := normalize_string(m.group(1)) or "") >= 4 and word not in toks:
            toks.append(word)
    expanded: list[str] = []
    for t in toks:
        pm = _PCT_GLUED_RE.match(t)
        expanded.extend(pm.groups() if pm else (t,))
    toks = expanded
    if (
        alias_map
        and manufacturer_id is not None
        and (mfr_aliases := alias_map.get(manufacturer_id))
    ):
        toks = [mfr_aliases.get(t, t) for t in toks]
    if (
        mfr_own_tokens
        and manufacturer_id is not None
        and len(toks) > 1
        and (own := mfr_own_tokens.get(manufacturer_id))
    ):
        toks = [t for t in toks if t not in own] or toks
    toks = list(dict.fromkeys(toks))
    if is_null_product_name and manufacturer_id is not None and has_qty:
        own = (mfr_own_tokens or {}).get(manufacturer_id, set())
        pkg_val = (variant or {}).get("packaging", "")
        pack_cnt = (variant or {}).get("pack_count", "").lstrip("|")
        elida_code = (
            m.group(1)
            if market == "elida" and (m := _ELIDA_TRAILING_CODE_RE.search(raw))
            else None
        )
        cleaned = [
            t
            for t in toks
            if t not in own
            and not _BARE_QTY_RE.match(t)
            and t != pack_cnt
            and t != elida_code
            and not (pkg_val and len(t) >= 3 and t in pkg_val)
        ]
        return cleaned or [BARE_BRAND_SENTINEL]
    return toks


def consonant_skeleton(token: str) -> str:
    out: list[str] = []
    for c in token.translate(_PHONETIC_FOLD):
        if c not in _CYR_VOWELS and (not out or out[-1] != c):
            out.append(c)
    return "".join(out)


def mk_stem(token: str) -> str:
    if len(token) >= 6 and not has_digit(token):
        for suf in _MK_SUFFIXES:
            if token.endswith(suf) and len(token) - len(suf) >= 4:
                return token[: -len(suf)]
    return token


def _levenshtein_bounded(a: str, b: str, max_d: int = 2) -> int:
    if a == b or abs(len(a) - len(b)) > max_d:
        return 0 if a == b else max_d + 1
    prev = list(range(len(b) + 1))
    for i, ca in enumerate(a, 1):
        curr = [i]
        for j, cb in enumerate(b, 1):
            curr.append(min(prev[j] + 1, curr[j - 1] + 1, prev[j - 1] + (ca != cb)))
        if min(curr) > max_d:
            return max_d + 1
        prev = curr
    return prev[-1]


def tokens_align(a: str, b: str) -> bool:
    if a == b or frozenset((a, b)) in TOKEN_SYNONYMS:
        return True
    if (
        _is_negation_pair(a, b)
        or has_digit(a)
        or has_digit(b)
        or a in ALL_FORM_WORDS
        or b in ALL_FORM_WORDS
    ):
        return False
    if a in PROTECTED_MODIFIERS or b in PROTECTED_MODIFIERS:
        return len(a) >= 5 and len(b) >= 5 and mk_stem(a) == mk_stem(b)
    short, long_ = (a, b) if len(a) <= len(b) else (b, a)
    if len(short) < 3:
        return False
    if len(short) >= 5 and mk_stem(a) == mk_stem(b):
        return True
    if long_.startswith(short) and (
        (len(short) >= 4 and len(long_) - len(short) <= 7)
        or (len(short) == 3 and len(long_) >= 6)
    ):
        return True
    if len(short) >= 4 and a[0] == b[0]:
        sa = consonant_skeleton(a)
        sb = consonant_skeleton(b)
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
    return len(short) >= 5 and a[0] == b[0] and _levenshtein_bounded(a, b, 1) <= 1
