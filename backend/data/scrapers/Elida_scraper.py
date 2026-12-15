from backend.data.scrapers.proverkanaceni_platform import ProverkanaceniScraper
MARKET_NAME = "elida"
class ElidaScraper(ProverkanaceniScraper):
    market, base_url, market_workers, page_workers = MARKET_NAME, "https://elida.proverkanaceni.mk/", 4, 4
if __name__ == "__main__": raise SystemExit(ElidaScraper().run())
