"""Ramstore per-store HTML price-table scraper."""

import io
import re
from concurrent.futures import ThreadPoolExecutor, as_completed
import pandas as pd
import requests
from tqdm import tqdm
from backend.data.scrapers.scraper_base import MarketScraper, ScrapedProduct

_UPDATED_RE = re.compile(
    r"Датум и време на последно ажурирање на цените:\s*([0-9./-]+\s+[0-9:]+\s*(?:AM|PM)?)",
    re.IGNORECASE,
)
MARKET_NAME = "ramstore"
MAX_WORKERS = 3
_BASE = "https://ramstore.com.mk/marketi/ramstore-"
stores = [
    f"{_BASE}{s}/"
    for s in (
        "vardar",
        "siti-mol",
        "taftalidhe",
        "karposh",
        "dhevahir",
        "park",
        "gorno-lisiche",
        "kapitol",
        "kapishtecz",
        "debar-maalo",
        "vodno",
        "aerodrom",
        "star-aerodrom",
        "michurin",
        "sever",
    )
]
DISCOUNT_PRICE_COLUMN = "ЦЕНА СО ПОПУСТ"
REGULAR_PRICE_COLUMN = "РЕДОВНА ЦЕНА"
_GROUPED_PRICE_RE = re.compile(r"(\d{1,3}(?:\.\d{3})+)(?:,\d+)?(?:\D|$)")
_PLAIN_PRICE_RE = re.compile(r"(\d+)(?:[.,]\d+)?")


def _parse_int_price(value) -> int | None:
    if value is None or pd.isna(value):
        return None
    if isinstance(value, (int, float)):
        p = int(value)
        return p if p > 0 else None
    text = str(value).strip()
    if not text:
        return None
    if g := _GROUPED_PRICE_RE.search(text):
        p = int(g.group(1).replace(".", ""))
        return p if p > 0 else None
    m = _PLAIN_PRICE_RE.search(text)
    p = int(m.group(1)) if m else 0
    return p if p > 0 else None


def scrape_store(store: str) -> list[ScrapedProduct]:
    resp = requests.get(store, headers={"User-Agent": "Mozilla/5.0"}, timeout=(10, 60))
    resp.raise_for_status()
    df_new = pd.read_html(io.StringIO(resp.text))[0]
    if df_new.empty:
        print(f"No data found for store: {store}")
        return []
    product_col = df_new.columns[0]
    products = []
    for _, row in df_new.iterrows():
        data = {
            c: (None if pd.isna(row[c]) else row[c])
            for c in df_new.columns
            if c != product_col
        }
        price = _parse_int_price(data.get("ПРОДАЖНА ЦЕНА"))
        if price is None:
            continue
        regular_price = _parse_int_price(data.get(REGULAR_PRICE_COLUMN))
        discount_price = _parse_int_price(data.get(DISCOUNT_PRICE_COLUMN))
        if discount_price is not None:
            regular_price = regular_price if regular_price is not None else price
            price = discount_price
        products.append(
            ScrapedProduct(
                name=str(row[product_col]).strip(),
                price=price,
                regular_price=regular_price,
                singular_price=data.get("ЕДИНЕЧНА ЦЕНА"),
                description=data.get("ОПИС НА ПРОИЗВОД"),
                in_stock=True,
            )
        )
    return products


class RamstoreScraper(MarketScraper):
    market = MARKET_NAME
    probe_url = stores[0] if stores else None

    def get_source_marker(self) -> str | None:
        if not stores:
            return None
        with requests.get(
            stores[0],
            headers={"User-Agent": "Mozilla/5.0"},
            timeout=(10, 30),
            stream=True,
        ) as resp:
            resp.raise_for_status()
            buf = bytearray()
            for chunk in resp.iter_content(chunk_size=16384):
                if not chunk:
                    continue
                buf.extend(chunk)
                if m := _UPDATED_RE.search(buf.decode("utf-8", errors="ignore")):
                    return " ".join(m.group(1).split())
                if len(buf) >= 262144:
                    break
        return None

    def fetch(self) -> list[ScrapedProduct]:
        results = {}
        failures = 0
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
            futs = {ex.submit(scrape_store, s): i for i, s in enumerate(stores)}
            for fut in tqdm(as_completed(futs), total=len(futs), desc=MARKET_NAME):
                i = futs[fut]
                try:
                    results[i] = fut.result()
                except Exception as e:
                    failures += 1
                    print(f"Failed to parse store {stores[i]}: {e}")
        products: list[ScrapedProduct] = []
        for i in sorted(results):
            products.extend(results[i])
        print(f"Products scraped: {len(products)} ({failures} stores failed)")
        return products


if __name__ == "__main__":
    raise SystemExit(RamstoreScraper().run())
