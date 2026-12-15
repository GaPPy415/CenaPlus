"""SPAR price-list JSON API scraper (api.prod.spar.mk)."""

import re
from concurrent.futures import ThreadPoolExecutor, as_completed
import cyrtranslit
import requests
from backend.data.scrapers.scraper_base import MarketScraper, ScrapedProduct

MARKET_NAME = "spar"
API_URL = "https://api.prod.spar.mk/api/pricelists-web"
CITY = "Skopje"
PER_PAGE = 500
MAX_WORKERS = 4
STORE_WORKERS = 6
MAX_PAGES = 400
SESSION = requests.Session()
SESSION.headers.update(
    {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) CenaPlus/1.0",
        "Accept": "application/json",
        "Origin": "https://spar.mk",
        "Referer": "https://spar.mk/",
    }
)
KEYBOARD_SYMBOLS = {
    "[": "Ш",
    "{": "ш",
    "]": "Ќ",
    "}": "ќ",
    "\\": "Ѓ",
    "|": "ѓ",
    "^": "Ч",
    "~": "ч",
    "@": "Ж",
    "`": "ж",
}
WORD_LETTERS = {"w": "њ", "W": "Њ", "q": "љ", "Q": "Љ", "x": "џ", "X": "Џ"}
_PRICE_RE = re.compile(r"^\s*(\d+)(?:[.,]\d+)?\s*$")


def _replace_word_letters(text: str) -> str:
    chars = list(text)
    for idx, ch in enumerate(chars):
        if (rep := WORD_LETTERS.get(ch)) is None:
            continue
        if (idx and chars[idx - 1].isalpha()) or (
            idx + 1 < len(chars) and chars[idx + 1].isalpha()
        ):
            chars[idx] = rep
    return "".join(chars)


def to_cyrillic(text: str) -> str:
    for latin, cyrillic in KEYBOARD_SYMBOLS.items():
        text = text.replace(latin, cyrillic)
    return cyrtranslit.to_cyrillic(_replace_word_letters(text), "mk")


def parse_price(value) -> int | None:
    m = _PRICE_RE.match(str(value or ""))
    return int(m.group(1)) if m else None


def get_skopje_markets() -> list[dict]:
    resp = SESSION.get(API_URL, timeout=(10, 60))
    resp.raise_for_status()
    return [
        m
        for m in (resp.json().get("data") or [])
        if (m.get("city") or "").strip().lower() == CITY.lower()
    ]


def fetch_page(market_id: int, page: int) -> list[dict]:
    resp = SESSION.get(
        f"{API_URL}/{market_id}/products",
        params={"page": page, "per_page": PER_PAGE},
        timeout=(10, 120),
    )
    resp.raise_for_status()
    return resp.json().get("data") or []


def parse_row(row: dict) -> ScrapedProduct | None:
    price = parse_price(row.get("sale"))
    if price is None or price <= 0:
        return None
    name = to_cyrillic((row.get("name") or "").strip())
    if not name:
        return None
    return ScrapedProduct(
        name=name,
        price=price,
        regular_price=parse_price(row.get("regular")),
        description=(row.get("category") or "").strip() or None,
        in_stock=str(row.get("available")) == "1",
    )


class SparScraper(MarketScraper):
    market = MARKET_NAME
    probe_url = API_URL
    probe_headers = dict(SESSION.headers)
    keep_in_stock_on_duplicate = True
    only_available = True

    def get_source_marker(self) -> str | None:
        markets = get_skopje_markets()
        updated = [str(m["updated_at"]).strip() for m in markets if m.get("updated_at")]
        return f"{max(updated)}|stores={len(markets)}" if markets and updated else None

    def fetch_market(self, market: dict) -> list[ScrapedProduct]:
        mid = market["id"]
        print(f"[{MARKET_NAME}] store {mid} ({market.get('name')})")
        first = SESSION.get(
            f"{API_URL}/{mid}/products",
            params={"page": 1, "per_page": PER_PAGE},
            timeout=(10, 120),
        )
        first.raise_for_status()
        payload = first.json()
        last_page = min(int(payload["meta"]["last_page"]), MAX_PAGES)
        pages = {1: payload.get("data") or []}
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
            futs = {ex.submit(fetch_page, mid, p): p for p in range(2, last_page + 1)}
            for fut in as_completed(futs):
                p = futs[fut]
                try:
                    pages[p] = fut.result()
                except Exception as e:
                    print(f"[{MARKET_NAME}] store {mid} page {p} failed: {e}")
        products = [
            pr
            for p in sorted(pages)
            for row in pages[p]
            if (pr := parse_row(row)) is not None
            and (not self.only_available or pr.in_stock)
        ]
        print(f"[{MARKET_NAME}] store {mid}: {len(products)} products kept")
        return products

    def fetch(self) -> list[ScrapedProduct]:
        markets = get_skopje_markets()
        if not markets:
            print(f"[{MARKET_NAME}] no {CITY} markets found")
            return []
        print(
            f"[{MARKET_NAME}] {len(markets)} {CITY} stores: {[m['id'] for m in markets]}"
        )
        batches: dict[int, list[ScrapedProduct]] = {}
        with ThreadPoolExecutor(max_workers=min(STORE_WORKERS, len(markets))) as ex:
            futs = {ex.submit(self.fetch_market, m): m for m in markets}
            for fut in as_completed(futs):
                m = futs[fut]
                try:
                    batches[m["id"]] = fut.result()
                except Exception as e:
                    print(f"[{MARKET_NAME}] store {m['id']} failed: {e}")
        return [pr for mid in sorted(batches) for pr in batches[mid]]


if __name__ == "__main__":
    raise SystemExit(SparScraper().run())
