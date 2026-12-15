"""Shared client for *.proverkanaceni.mk price-list markets."""

import re
from concurrent.futures import ThreadPoolExecutor, as_completed
import requests
from bs4 import BeautifulSoup
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from backend.data.scrapers.scraper_base import MarketScraper, ScrapedProduct

REQUEST_RETRIES = 3
POOL_SIZE = 20
SESSION = requests.Session()
SESSION.headers.update({"User-Agent": "Mozilla/5.0"})
_ADAPTER = HTTPAdapter(
    pool_connections=POOL_SIZE,
    pool_maxsize=POOL_SIZE,
    max_retries=Retry(
        total=REQUEST_RETRIES,
        connect=REQUEST_RETRIES,
        read=REQUEST_RETRIES,
        status=REQUEST_RETRIES,
        status_forcelist=(429, 500, 502, 503, 504),
        backoff_factor=0,
    ),
)
SESSION.mount("https://", _ADAPTER)
SESSION.mount("http://", _ADAPTER)
PAGE_SIZE = 100
_PRODUCT_TABLE_CLASS = "table table-bordered table-striped table-hover"
_PRICE_INT = re.compile(r"^(\d+)\s+ден\.?$")
_PRICE_GROUPED = re.compile(r"^(\d{1,3}(?:\.\d{3})+)\s+ден\.?$")
_COUNT_RE = re.compile(r"од\s+([\d.,]+)\s+артикли")


def get_soup(url: str) -> BeautifulSoup:
    resp = SESSION.get(url, timeout=(10, 30))
    resp.raise_for_status()
    return BeautifulSoup(resp.content, "html.parser")


def parse_price(text: str) -> int | None:
    cleaned = " ".join((text or "").split())
    if m := _PRICE_INT.match(cleaned):
        return int(m.group(1))
    if g := _PRICE_GROUPED.match(cleaned):
        return int(g.group(1).replace(".", ""))
    return None


def parse_row(cells) -> ScrapedProduct | None:
    if len(cells) < 5 or (price := parse_price(cells[1].text.strip())) is None:
        return None
    return ScrapedProduct(
        name=cells[0].text.strip(),
        price=price,
        regular_price=parse_price(cells[5].text.strip()) if len(cells) > 5 else None,
        singular_price=cells[2].text.strip(),
        description=cells[3].text.strip(),
        in_stock="Да" in cells[4].text.strip(),
    )


def count_products(soup: BeautifulSoup) -> int | None:
    m = _COUNT_RE.search(soup.get_text(" ", strip=True))
    raw = m.group(1).replace(".", "").replace(",", "") if m else ""
    return int(raw) if raw.isdigit() else None


class ProverkanaceniScraper(MarketScraper):
    base_url: str = ""
    market_workers: int = 4
    page_workers: int = 4

    def get_probe_url(self) -> str | None:
        return self.base_url or None

    def scrape_page(self, org_id: int, page_num: int) -> list[ScrapedProduct]:
        table = get_soup(
            f"{self.base_url}?page={page_num}&perPage=10000&search=&org={org_id}"
        ).find("table", class_=_PRODUCT_TABLE_CLASS)
        body = table.find("tbody") if table else None
        return (
            [
                p
                for row in body.find_all("tr")
                if (p := parse_row(row.find_all("td"))) is not None
            ]
            if body
            else []
        )

    def scrape_market(self, org_id: int) -> list[ScrapedProduct]:
        print(f"[{self.market}] store {org_id}")
        count_url = f"{self.base_url}?org={org_id}&search=&perPage=10"
        num_products = None
        for _ in range(1 + REQUEST_RETRIES):
            if (num_products := count_products(get_soup(count_url))) is not None:
                break
        if num_products is None:
            print(f"[{self.market}] could not read product count for store {org_id}")
            return []
        pages = num_products // PAGE_SIZE + 1
        page_results = {}
        with ThreadPoolExecutor(max_workers=self.page_workers) as ex:
            futs = {
                ex.submit(self.scrape_page, org_id, p): p for p in range(1, pages + 1)
            }
            for fut in as_completed(futs):
                p = futs[fut]
                try:
                    page_results[p] = fut.result()
                except Exception as e:
                    print(f"[{self.market}] store {org_id} page {p} failed: {e}")
        products = [pr for p in sorted(page_results) for pr in page_results[p]]
        print(
            f"[{self.market}] store {org_id}: {num_products} listed, {len(products)} parsed"
        )
        return products

    def fetch(self) -> list[ScrapedProduct]:
        if not self.base_url:
            raise ValueError(f"{type(self).__name__}.base_url is not set")
        selects = get_soup(self.base_url).find_all("select", class_="form-select")
        if not selects:
            print(f"[{self.market}] store selector not found")
            return []
        org_ids = [
            int(opt["value"])
            for opt in selects[0].find_all("option")[1:]
            if opt.get("value")
        ]
        print(f"[{self.market}] {len(org_ids)} stores to scrape")
        failed = 0
        batches = {}
        with ThreadPoolExecutor(max_workers=self.market_workers) as ex:
            futs = {ex.submit(self.scrape_market, org): org for org in org_ids}
            for fut in as_completed(futs):
                org = futs[fut]
                try:
                    batches[org] = fut.result()
                except Exception as e:
                    failed += 1
                    print(f"[{self.market}] store {org} failed: {e}")
        products = [pr for org in sorted(batches) for pr in batches[org]]
        if failed:
            print(f"[{self.market}] {failed} of {len(org_ids)} stores failed")
        return products
