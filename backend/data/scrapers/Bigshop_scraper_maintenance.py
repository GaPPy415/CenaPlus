"""BigShop WooCommerce Store API scraper (bigshop.mk)."""
import re
from backend.data.scrapers.woocommerce_platform import WooCommerceScraper

MARKET_NAME = "bigshop"
BASE_URL = "https://bigshop.mk/wp-json/wc/store/v1/products"

def parse_singular_price(price_html: str) -> str | None:
    if price_html:
        parts = re.split(r"<[^>]+>", price_html)
        if len(parts) >= 13: return parts[9] + parts[12] + "ден"
    return None

class BigshopScraper(WooCommerceScraper):
    market, base_url, request_timeout, empty_image = MARKET_NAME, BASE_URL, (10, 45), ""

    def parse_singular_price(self, price_html: str) -> str | None:
        return parse_singular_price(price_html)

if __name__ == "__main__":
    raise SystemExit(BigshopScraper().run())
