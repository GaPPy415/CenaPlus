from backend.data.scrapers.zur_platform import ZurPlatformScraper
MARKET_NAME = "dim"
class DimScraper(ZurPlatformScraper):
    market, index_url, ajax_action = MARKET_NAME, "https://dim.marketceni.mk/", "load_dimceni_prices_data"
if __name__ == "__main__": raise SystemExit(DimScraper().run())
