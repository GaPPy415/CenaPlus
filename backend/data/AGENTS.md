# backend/data Module Guide

Data pipeline for CenaPlus: scrape, categorize, extract features, and group products (Layers 1 to 5 non-LLM).

## Modules

| Module | Role |
| --- | --- |
| `constants.py` | Category taxonomy from `shared/categories.json` and `CATEGORY_DESCRIPTIONS` |
| `db_utils.py` | Postgres connection, validated upsert/batch updates, out-of-stock sweep, view refresh |
| `categorize_products.py` | Two-stage Gemini 3.1 Flash-Lite categorization validated against `CATEGORIES` |
| `extract_features.py` | Gemini feature extraction, deterministic quantity/name normalization, manufacturer cache |
| `group_products.py` | Grouping orchestrator, 4-tier display titles, stable UUID reuse, `product_images` attachment |
| `grouping_rules.py` | Layer 1 normalization, `singular_price` recovery, raw safety specs, token alignment |
| `grouping_matcher.py` | Layers 2 to 4 IR matcher (same-market differentiators, MNN) and Layer 5 Ollama `bge-m3` cache |
| `text_utils.py` | `normalize_string`, `to_search_latin`, `extract_search_quantity`, `tokenize_search_query` |
| `RateLimiter.py` | Cross-process async RPM/TPM rate limiter and retry helper for Gemini |
| `run_scrapers.py` | Auto-discovers `*_scraper.py`, runs sequential or parallel, writes JSON summaries to `logs/` |
| `run_pipeline.py` | Sequential subprocess runner; continues past partial scraper failure (`exit 3`) |
| `scrapers/` | `scraper_base.py`, platform bases, and 12 market scrapers |
| `tools/` | `fetch_spar_images.py`, `grouping_keys.py`, `init_price_history.py`, `manufacturer_merges.py`, `product_name_aliases.py`, `refresh_views.py` |

## Key Conventions

- **Timestamps:** `bulk_upsert_products_table` and `products_set_timestamps_trg` preserve `etl_loadtime` and move `last_updated` only when scraped fields change. Unchanged re-scrapes write nothing.
- **Price history:** `products_record_price_history_trg` logs change-only daily snapshots into `product_price_history`. Roll out or backfill with `python -m backend.data.tools.init_price_history --dry-run` or `--apply`.
- **Rate limiting:** Route all Gemini calls through `get_rate_limiter` and `call_with_retries`. Failed categorization or extraction batches stay unsaved.
- **Grouping:** Layer 1 blocks by `(manufacturer_id, qty_kind, base_qty)` (`g=ml`). Layers 2 to 4 run pure-IR matching with hard vetoes. Layer 5 runs Ollama `bge-m3` inside multi-market Core Grocery blocks with matching `sub_category` (`--no-embeddings` skips it).

## Commands

```bash
python backend/data/run_pipeline.py [--force-scrape]
python -m backend.data.run_scrapers [--parallel N] [--dry-run] [--force] [--no-refresh]
python -m backend.data.categorize_products
python -m backend.data.extract_features
python -m backend.data.group_products --dry-run [--no-embeddings] [--warm-cache]
python -m backend.data.group_products --apply [--full-rebuild]
```
