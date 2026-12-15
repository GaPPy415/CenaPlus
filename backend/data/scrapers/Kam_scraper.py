"""KAM PDF price-list scraper (kam.com.mk)."""

import concurrent.futures
import os
import time
from datetime import datetime
import requests
from backend.data.scrapers.scraper_base import MarketScraper, ScrapedProduct

try:
    from kam_pdf_utils import extract_name_price
except ImportError:
    from backend.data.scrapers.kam_pdf_utils import extract_name_price

headers = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/58.0.3029.110 Safari/537.3"
}
numbers_skopje = [
    1,
    3,
    5,
    6,
    7,
    8,
    9,
    11,
    12,
    13,
    14,
    15,
    17,
    19,
    20,
    27,
    31,
    33,
    37,
    39,
    41,
    42,
    43,
    52,
    53,
    57,
    66,
    76,
    78,
    89,
    91,
    92,
    93,
    95,
    98,
]
MARKET_NAME = "kam"


def download_pdf(url: str, timeout: tuple[int, int] = (10, 30)) -> str | None:
    filename = url.split("/")[-1]
    try:
        r = requests.get(url, headers=headers, timeout=timeout)
        r.raise_for_status()
        with open(filename, "wb") as f:
            f.write(r.content)
        return filename
    except Exception:
        return None


class KamScraper(MarketScraper):
    market = MARKET_NAME
    probe_url = "https://kam.com.mk/"
    probe_headers = headers

    def fetch(self) -> list[ScrapedProduct]:
        start = time.time()
        all_products = {}
        now = datetime.now()
        urls = [
            f"https://kam.com.mk/{now.year}/{now.month:02d}/{now.day:02d}/{n}.pdf"
            for n in numbers_skopje
        ]
        with (
            concurrent.futures.ThreadPoolExecutor(max_workers=8) as dl_pool,
            concurrent.futures.ProcessPoolExecutor(max_workers=4) as proc_pool,
        ):
            dl_futs = {dl_pool.submit(download_pdf, u): u for u in urls}
            ex_futs = {}
            for dl_done in concurrent.futures.as_completed(dl_futs):
                fn = dl_done.result()
                if not fn:
                    print(f"Download failed: {dl_futs[dl_done]}")
                    continue
                ex_futs[proc_pool.submit(extract_name_price, fn)] = fn
            for ex_done in concurrent.futures.as_completed(ex_futs):
                fn = ex_futs[ex_done]
                try:
                    new_products = ex_done.result(timeout=300)
                    if isinstance(new_products, dict):
                        all_products.update(new_products)
                        print(f"Extracted {len(new_products)} from {fn}")
                except Exception as e:
                    print(f"Extraction failed for {fn}: {e}")
                finally:
                    try:
                        os.remove(fn)
                    except OSError:
                        pass
        print(
            f"Total products: {len(all_products)} in {round(time.time() - start, 2)}s"
        )
        return [
            ScrapedProduct(
                name=n,
                price=v[0],
                regular_price=v[2] if len(v) > 2 else None,
                singular_price=v[1],
                in_stock=True,
            )
            for n, v in all_products.items()
        ]


if __name__ == "__main__":
    raise SystemExit(KamScraper().run())
