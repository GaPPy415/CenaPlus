from backend.data.scrapers.proverkanaceni_platform import ProverkanaceniScraper
MARKET_NAME = "zito"
class ZitoScraper(ProverkanaceniScraper):
    market, base_url, market_workers, page_workers = MARKET_NAME, "https://zito.proverkanaceni.mk/", 4, 4
if __name__ == "__main__": raise SystemExit(ZitoScraper().run())
