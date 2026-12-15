"""Kipper scraper using WP REST store posts and admin-ajax product payloads."""

import re
from concurrent.futures import ThreadPoolExecutor, as_completed
import requests
from bs4 import BeautifulSoup
from backend.data.scrapers.scraper_base import MarketScraper, ScrapedProduct

_UPDATED_RE = re.compile(
    r"Датум и време на последно ажурирање на цените:\s*([^\n<]{6,40}?)(?:\s+Име на артикал|$)"
)
MARKET_NAME = "kipper"
CITY_TERM = 563
POSTS_URL = "https://kipper.mk/mk/wp-json/wp/v2/posts"
AJAX_URL = "https://kipper.mk/wp-admin/admin-ajax.php"
PRODUCTS_ACTION = "get_products_data"
PER_PAGE = 100
MAX_PRODUCTS = 100000
MAX_WORKERS = 6
SESSION = requests.Session()
SESSION.headers.update(
    {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) CenaPlus/1.0",
        "Origin": "https://kipper.mk",
        "Referer": "https://kipper.mk/mk/marketet/",
    }
)
_PRICE_RE = re.compile(r"^\s*(\d+)(?:[.,]\d+)?\s*$")


def parse_price(value) -> int | None:
    m = _PRICE_RE.match(str(value if value is not None else ""))
    p = int(m.group(1)) if m else 0
    return p if p > 0 else None


def unit_price(row: dict) -> str | None:
    label = (row.get("product_type_alt") or "").strip()
    weight = (row.get("product_price_weight") or "").strip()
    if not weight:
        return None
    if label.startswith("="):
        label = f"{label[1:]}="
    return f"{label}{weight} ден"


def parse_row(row: dict) -> ScrapedProduct | None:
    name = (row.get("product_name") or "").strip()
    price = parse_price(row.get("product_price"))
    if not name or price is None:
        return None
    status = str(row.get("product_status") or "").strip().upper()
    return ScrapedProduct(
        name=name,
        price=price,
        regular_price=parse_price(row.get("product_price_normal")),
        singular_price=unit_price(row),
        description=(row.get("product_subgroup") or "").strip() or None,
        in_stock=status in ("", "D"),
    )


def get_skopje_stores() -> list[dict]:
    stores = []
    page = 1
    while True:
        resp = SESSION.get(
            POSTS_URL,
            params={
                "categories": CITY_TERM,
                "per_page": PER_PAGE,
                "page": page,
                "_fields": "id,title,link",
            },
            timeout=(10, 60),
        )
        resp.raise_for_status()
        batch = resp.json()
        if not batch:
            break
        stores.extend(batch)
        if len(batch) < PER_PAGE:
            break
        page += 1
    return stores


def fetch_store(store: dict) -> list[ScrapedProduct]:
    resp = SESSION.post(
        AJAX_URL,
        data={
            "action": PRODUCTS_ACTION,
            "post_id": store["id"],
            "draw": 1,
            "start": 0,
            "length": MAX_PRODUCTS,
            "search[value]": "",
        },
        timeout=(10, 240),
    )
    resp.raise_for_status()
    return [
        p
        for row in (resp.json().get("data") or [])
        if (p := parse_row(row)) is not None
    ]


class KipperScraper(MarketScraper):
    market = MARKET_NAME
    probe_url = f"{POSTS_URL}?categories={CITY_TERM}&per_page=1&page=1&_fields=id"
    probe_headers = dict(SESSION.headers)

    def get_source_marker(self) -> str | None:
        resp = SESSION.get(
            POSTS_URL,
            params={
                "categories": CITY_TERM,
                "per_page": 1,
                "page": 1,
                "_fields": "id,link",
            },
            timeout=(10, 30),
        )
        resp.raise_for_status()
        stores = resp.json()
        if not isinstance(stores, list) or not stores or not stores[0].get("link"):
            return None
        page = SESSION.get(stores[0]["link"], timeout=(10, 30))
        page.raise_for_status()
        m = _UPDATED_RE.search(
            BeautifulSoup(page.content, "html.parser").get_text(" ", strip=True)
        )
        return " ".join(m.group(1).split()) if m else None

    def fetch(self) -> list[ScrapedProduct]:
        stores = get_skopje_stores()
        if not stores:
            print(f"[{MARKET_NAME}] no stores found for city term {CITY_TERM}")
            return []
        print(f"[{MARKET_NAME}] {len(stores)} Skopje stores")
        batches = {}
        failed = 0
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
            futs = {ex.submit(fetch_store, s): s for s in stores}
            for fut in as_completed(futs):
                s = futs[fut]
                try:
                    batches[s["id"]] = fut.result()
                except Exception as e:
                    failed += 1
                    print(f"[{MARKET_NAME}] store {s['id']} failed: {e}")
        products: list[ScrapedProduct] = []
        for sid in sorted(batches):
            products.extend(batches[sid])
        if failed:
            print(f"[{MARKET_NAME}] {failed} of {len(stores)} stores failed")
        print(
            f"[{MARKET_NAME}] {sum(len(v) for v in batches.values())} rows from stores"
        )
        return products


if __name__ == "__main__":
    raise SystemExit(KipperScraper().run())
