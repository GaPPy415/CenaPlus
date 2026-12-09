"""Tests for proverkanaceni_platform and zur_platform concurrency and retry settings."""

import unittest
from unittest.mock import patch

from bs4 import BeautifulSoup

from backend.data.scrapers import proverkanaceni_platform as pp
from backend.data.scrapers import zur_platform as zp
from backend.data.scrapers.Elida_scraper import ElidaScraper
from backend.data.scrapers.Stokomak_scraper import StokomakScraper
from backend.data.scrapers.Zito_scraper import ZitoScraper


class ScraperPlatformConfigTests(unittest.TestCase):
    def test_proverkanaceni_workers_and_session_retries(self):
        self.assertEqual(pp.ProverkanaceniScraper.market_workers, 4)
        self.assertEqual(pp.ProverkanaceniScraper.page_workers, 4)
        for cls in (ElidaScraper, StokomakScraper, ZitoScraper):
            self.assertEqual(cls.market_workers, 4)
            self.assertEqual(cls.page_workers, 4)

        adapter = pp.SESSION.get_adapter("https://zito.proverkanaceni.mk/")
        self.assertEqual(adapter._pool_maxsize, 20)
        retry = adapter.max_retries
        self.assertEqual(retry.total, 3)
        self.assertEqual(retry.connect, 3)
        self.assertEqual(retry.read, 3)
        self.assertEqual(retry.status, 3)
        self.assertEqual(retry.backoff_factor, 0)

    def test_zur_workers_and_session_post_retries(self):
        self.assertEqual(zp.MAX_WORKERS, 3)
        adapter = zp.SESSION.get_adapter(zp.AJAX_URL)
        self.assertEqual(adapter._pool_maxsize, 6)
        retry = adapter.max_retries
        self.assertEqual(retry.total, 3)
        self.assertEqual(retry.backoff_factor, 0)
        self.assertIn("POST", retry.allowed_methods)
        self.assertIn("GET", retry.allowed_methods)

    def test_scrape_market_retries_when_count_missing_then_succeeds(self):
        empty_soup = BeautifulSoup("<html><body>empty</body></html>", "html.parser")
        valid_count_soup = BeautifulSoup("<p>Прикажи 1 - 1 од 1 артикли</p>", "html.parser")
        page_soup = BeautifulSoup(
            '<table class="table table-bordered table-striped table-hover"><tbody>'
            "<tr><td>Млеко 1л</td><td>75 ден.</td><td>75 ден/л</td><td>Млечни</td><td>Да</td></tr>"
            "</tbody></table>",
            "html.parser",
        )

        scraper = ZitoScraper()
        with patch.object(
            pp, "get_soup", side_effect=[empty_soup, empty_soup, valid_count_soup, page_soup]
        ) as mock_get:
            products = scraper.scrape_market(42)

        self.assertEqual(len(products), 1)
        self.assertEqual(products[0].name, "Млеко 1л")
        self.assertEqual(products[0].price, 75)
        self.assertEqual(mock_get.call_count, 4)  # 2 empty + 1 valid count + 1 page

    def test_scrape_market_gives_up_after_retries_when_count_always_missing(self):
        empty_soup = BeautifulSoup("<html><body>empty</body></html>", "html.parser")
        scraper = ZitoScraper()
        with patch.object(pp, "get_soup", return_value=empty_soup) as mock_get:
            products = scraper.scrape_market(99)

        self.assertEqual(products, [])
        self.assertEqual(mock_get.call_count, 1 + pp.REQUEST_RETRIES)


if __name__ == "__main__":
    unittest.main()
