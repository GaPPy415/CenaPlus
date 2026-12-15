from backend.data.scrapers.zur_platform import ZurPlatformScraper
MARKET_NAME = "zur"
class ZurScraper(ZurPlatformScraper):
    market, index_url, ajax_action = MARKET_NAME, "https://ceni.zur.mk/", "load_prices_data"
if __name__ == "__main__": raise SystemExit(ZurScraper().run())
