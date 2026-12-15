# Scrapers Guide

Each market scraper subclasses `MarketScraper` in `backend/data/scrapers/scraper_base.py` and implements `fetch() -> list[ScrapedProduct]`.

## Contract

- File naming: `{Market}_scraper.py` (auto-discovered by `run_scrapers.py`; `Bigshop_scraper_maintenance.py` is paused by name).
- `market` must match `products.market`, `MARKET_INFO` in `frontend/src/lib/categories.ts`, and `--market-*` Tailwind tokens.
- `collect()` HTML-unescapes names, drops rows without `name` or `price`, sanitizes `link` and `image` to `http(s)://` URLs only (non-http schemes become `None`), and deduplicates (`keep_in_stock_on_duplicate=True` by default; `False` on WooCommerce).
- `abort_on_empty=True` exits `1` without touching Postgres if `fetch()` returns zero rows.
- `run_scrapers.py` runs each script with `cwd=backend/data/scrapers/` and `PYTHONPATH=<repo root>:<scrapers dir>`. Import project modules absolutely and sibling scraper helpers unqualified.
- `run_scrapers.py` exits `3` on partial failure (`run_pipeline.py` continues) and `1` if all scrapers fail.

## Markets and Platforms

| Scraper | Market | Transport |
| --- | --- | --- |
| `Reptil_scraper.py` / `Bigshop_scraper_maintenance.py` | `reptil` / `bigshop` | `woocommerce_platform.py` (Store API, PHP-warning JSON strip) |
| `Zito_scraper.py` / `Stokomak_scraper.py` / `Elida_scraper.py` | `zito` / `stokomak` / `elida` | `proverkanaceni_platform.py` (HTML store tables) |
| `Dim_scraper.py` / `Zur_scraper.py` | `dim` / `zur` | `zur_platform.py` (`admin-ajax.php` store tables) |
| `Kam_scraper.py` | `kam` | PDF price lists via `kam_pdf_utils.py` (camelot, pdfplumber fallback) |
| `Ramstore_scraper.py` | `ramstore` | Parallel HTML store pages + pandas |
| `Vero_scraper.py` | `vero` | Threaded static HTML category pages |
| `Spar_scraper.py` | `spar` | JSON API `api.prod.spar.mk` + `to_cyrillic` transliteration |
| `Kipper_scraper.py` | `kipper` | WP REST store list + `admin-ajax.php` `get_products_data` |

## Commands and Tests

```bash
python -m backend.data.run_scrapers [--parallel 3] [--dry-run] [--force] [--allow-insecure-ssl] [--no-refresh]
python -m unittest backend.tests.test_scrapers
```
