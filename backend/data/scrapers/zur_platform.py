"""Shared client for ceni.zur.mk price-list markets."""

import re
from concurrent.futures import ThreadPoolExecutor, as_completed
import requests
from bs4 import BeautifulSoup
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from backend.data.scrapers.scraper_base import MarketScraper, ScrapedProduct

AJAX_URL = "https://ceni.zur.mk/wp-admin/admin-ajax.php"
PER_PAGE = 10000
MAX_PAGES = 20
MAX_WORKERS = 3
REQUEST_RETRIES = 3
POOL_SIZE = 6
ROW_CELLS = 10
SESSION = requests.Session()
SESSION.headers.update(
    {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) CenaPlus/1.0"}
)
_ADAPTER = HTTPAdapter(
    pool_connections=POOL_SIZE,
    pool_maxsize=POOL_SIZE,
    max_retries=Retry(
        total=REQUEST_RETRIES,
        connect=REQUEST_RETRIES,
        read=REQUEST_RETRIES,
        status=REQUEST_RETRIES,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset(["GET", "POST"]),
        backoff_factor=0,
    ),
)
SESSION.mount("https://", _ADAPTER)
SESSION.mount("http://", _ADAPTER)
_PRICE_RE = re.compile(r"^(\d+)(?:\.(\d+))?$")
_UPDATED_RE = re.compile(
    r"Датум и време на последното ажурирање:\s*(\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2})"
)


def parse_price(text: str) -> int | None:
    m = _PRICE_RE.match((text or "").strip().replace(",", "."))
    v = int(m.group(1)) if m else 0
    return v if v > 0 else None


def parse_row(cells) -> ScrapedProduct | None:
    if (
        len(cells) != ROW_CELLS
        or (price := parse_price(cells[2].get_text(" ", strip=True))) is None
    ):
        return None
    return ScrapedProduct(
        name=cells[1].get_text(" ", strip=True),
        price=price,
        regular_price=parse_price(cells[6].get_text(" ", strip=True)),
        singular_price=cells[3].get_text(" ", strip=True) or None,
        in_stock="да" in cells[5].get_text(" ", strip=True).lower(),
    )


def get_org_ids(index_url: str) -> list[str]:
    resp = SESSION.get(index_url, timeout=(10, 30))
    resp.raise_for_status()
    select = BeautifulSoup(resp.content, "html.parser").find("select", id="org-list")
    return (
        [opt["value"] for opt in select.find_all("option") if opt.get("value")]
        if select
        else []
    )


class ZurPlatformScraper(MarketScraper):
    index_url: str = ""
    ajax_action: str = ""

    def get_probe_url(self) -> str | None:
        return self.index_url or None

    def get_source_marker(self) -> str | None:
        if not self.index_url:
            return None
        resp = SESSION.get(self.index_url, timeout=(10, 30))
        resp.raise_for_status()
        m = _UPDATED_RE.search(
            BeautifulSoup(resp.content, "html.parser").get_text(" ", strip=True)
        )
        return m.group(1).strip() if m else None

    def fetch_org(self, org: str) -> list[ScrapedProduct]:
        products = []
        page = 1
        total_pages = 1
        while page <= total_pages and page <= MAX_PAGES:
            resp = SESSION.post(
                AJAX_URL,
                headers={"Referer": self.index_url},
                timeout=(10, 120),
                data={
                    "action": self.ajax_action,
                    "org": org,
                    "page": page,
                    "search": "",
                    "limit": PER_PAGE,
                },
            )
            resp.raise_for_status()
            payload = resp.json()
            if not payload.get("success"):
                print(
                    f"[{self.market}] store {org} page {page} rejected: {payload.get('data')}"
                )
                break
            data = payload.get("data") or {}
            total_pages = int(data.get("total_pages") or 1)
            for row in BeautifulSoup(data.get("html") or "", "html.parser").find_all(
                "tr"
            ):
                if (p := parse_row(row.find_all("td"))) is not None:
                    products.append(p)
            page += 1
        return products

    def fetch(self) -> list[ScrapedProduct]:
        if not (self.index_url and self.ajax_action):
            raise ValueError(f"{type(self).__name__} needs index_url and ajax_action")
        orgs = get_org_ids(self.index_url)
        if not orgs:
            print(f"[{self.market}] market selector not found")
            return []
        print(f"[{self.market}] {len(orgs)} stores to scrape")
        failed = 0
        batches = {}
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
            futs = {ex.submit(self.fetch_org, org): org for org in orgs}
            for fut in as_completed(futs):
                org = futs[fut]
                try:
                    batches[org] = fut.result()
                except Exception as e:
                    failed += 1
                    print(f"[{self.market}] store {org} failed: {e}")
        products: list[ScrapedProduct] = []
        for org in sorted(batches, key=lambda v: int(v)):
            products.extend(batches[org])
            print(f"[{self.market}] store {org}: {len(batches[org])} rows")
        if failed:
            print(f"[{self.market}] {failed} of {len(orgs)} stores failed")
        return products
