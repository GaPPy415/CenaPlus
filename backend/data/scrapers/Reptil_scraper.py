"""Reptil WooCommerce Store API scraper (marketonline.mk)."""

import requests
from bs4 import BeautifulSoup
from backend.data.scrapers.woocommerce_platform import WooCommerceScraper

MARKET_NAME = "reptil"
BASE_URL = "https://marketonline.mk/wp-json/wc/store/v1/products"
WP_PRODUCT_URL = "https://marketonline.mk/wp-json/wp/v2/product"


def parse_singular_price(price_html: str) -> str | None:
    try:
        recalc = BeautifulSoup(price_html, "html.parser").find(
            "span", class_="mcmp_recalc_price_row"
        )
        bdi = recalc.find("bdi") if recalc else None
        if not bdi:
            return None
        suffix = recalc.find("span", class_="mcmp-recalc-price-suffix")
        return f"{bdi.get_text(strip=True).replace(chr(160), ' ')}{suffix.get_text(strip=True) if suffix else ''}"
    except Exception:
        return None


class ReptilScraper(WooCommerceScraper):
    market = MARKET_NAME
    base_url = BASE_URL
    request_timeout = (10, 30)

    def parse_singular_price(self, price_html: str) -> str | None:
        return parse_singular_price(price_html)

    def get_source_marker(self) -> str | None:
        resp = requests.get(
            WP_PRODUCT_URL,
            params={"per_page": 1, "orderby": "modified", "order": "desc"},
            timeout=(10, 30),
        )
        resp.raise_for_status()
        items = resp.json()
        if not isinstance(items, list) or not items:
            return None
        modified = items[0].get("modified_gmt") or items[0].get("modified")
        return (
            f"{modified}|total={resp.headers.get('X-WP-Total', '')}"
            if modified
            else None
        )


if __name__ == "__main__":
    raise SystemExit(ReptilScraper().run())
