"""Vero HTML price-list scraper (pricelist.vero.com.mk)."""

import re
from concurrent.futures import ThreadPoolExecutor, as_completed
import requests
from bs4 import BeautifulSoup
from backend.data.scrapers.scraper_base import MarketScraper, ScrapedProduct

_UPDATED_RE = re.compile(r"Последно ажурирање:\s*([0-9./-]+\s+[0-9:]+)")
BASE_URL = "https://pricelist.vero.com.mk/"
MARKET_NAME = "vero"
MAX_WORKERS = 10
PAGE_BATCH = 3
MAX_PAGES = 2000
SESSION = requests.Session()
SESSION.headers.update({"User-Agent": "Mozilla/5.0"})


def fetch_page(page_link: str) -> tuple[int | None, bytes | None]:
    try:
        p = SESSION.get(page_link, timeout=(10, 20))
        return p.status_code, p.content
    except requests.RequestException as e:
        print(f"Error fetching {page_link}: {e}")
        return None, None


def parse_page(content: bytes) -> list[ScrapedProduct]:
    soup = BeautifulSoup(content, "html.parser")
    products = []
    for table in soup.find_all("table"):
        for row in table.find_all("tr")[3:-1]:
            cols = [ele.text.strip() for ele in row.find_all("td")]
            if len(cols) < 5:
                continue
            try:
                price = int(cols[1])
            except ValueError:
                continue
            regular_price = None
            if len(cols) > 5 and cols[5]:
                try:
                    regular_price = int(cols[5])
                except ValueError:
                    pass
            products.append(
                ScrapedProduct(
                    name=cols[0],
                    price=price,
                    regular_price=regular_price,
                    singular_price=cols[2],
                    description=cols[4],
                    in_stock=cols[3] == "Да",
                )
            )
    return products


def scrape_shop(shop_link: str) -> list[ScrapedProduct]:
    shop_products = []
    base_link = shop_link[:-6]
    counter = 1
    while counter <= MAX_PAGES:
        links = [f"{base_link}{n}.html" for n in range(counter, counter + PAGE_BATCH)]
        with ThreadPoolExecutor(max_workers=len(links)) as ex:
            responses = list(ex.map(fetch_page, links))
        stop = False
        for page_link, (status, content) in zip(links, responses):
            if status is None or status == 404:
                stop = True
                break
            if status >= 400:
                print(f"Error fetching {page_link}: HTTP {status}")
                stop = True
                break
            print(f"Processing shop link: {page_link}")
            shop_products.extend(parse_page(content))
        if stop:
            break
        counter += PAGE_BATCH
    return shop_products


class VeroScraper(MarketScraper):
    market = MARKET_NAME
    probe_url = BASE_URL + "index.html"

    def get_source_marker(self) -> str | None:
        idx = SESSION.get(BASE_URL + "index.html", timeout=(10, 30))
        idx.raise_for_status()
        soup = BeautifulSoup(idx.content, "html.parser")
        first_href = next(
            (
                a["href"]
                for a in soup.find_all("a", href=True)
                if a["href"].endswith(".html") and a["href"] != "index.html"
            ),
            None,
        )
        if not first_href:
            return None
        page = SESSION.get(BASE_URL + first_href, timeout=(10, 30))
        page.raise_for_status()
        m = _UPDATED_RE.search(
            BeautifulSoup(page.content, "html.parser").get_text(" ", strip=True)
        )
        return m.group(1).strip() if m else page.headers.get("Last-Modified")

    def fetch(self) -> list[ScrapedProduct]:
        idx = SESSION.get(BASE_URL + "index.html", timeout=(10, 30))
        idx.raise_for_status()
        soup = BeautifulSoup(idx.content, "html.parser")
        links = [
            BASE_URL + a["href"]
            for td in soup.find_all("td")
            if (a := td.find("a")) and a.has_attr("href")
        ][1:-2]
        print(f"Found {len(links)} shop categories to scrape.")
        products: list[ScrapedProduct] = []
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
            for fut in as_completed([ex.submit(scrape_shop, link) for link in links]):
                products.extend(fut.result())
        return products


if __name__ == "__main__":
    raise SystemExit(VeroScraper().run())
