# CenaPlus Agent Guidelines

Macedonian grocery price-comparison app. Twelve market scrapers write into PostgreSQL `products`, Gemini categorizes and extracts features, non-LLM grouping (Layers 1 to 5) clusters products, and FastAPI serves read models to a React SPA.

## Commands

Run from repo root.

Frontend (inside `frontend/` or via `bun --cwd frontend ...`):
- `bun install`, `bun run dev`: Vite on `:8080`, proxies `/api/*` to `http://127.0.0.1:8000/*`.
- `bun run test`, `bunx tsc -b`, `bun run lint`, `bun run build`.

Backend and pipeline:
- `uvicorn backend.api:app --reload`
- `python -m unittest backend.tests.test_grouping backend.tests.test_pipeline backend.tests.test_scrapers backend.tests.test_api`
- `python -m backend.data.run_scrapers [--parallel N] [--dry-run] [--force] [--no-refresh]`
- `python -m backend.data.categorize_products` / `.extract_features` / `.group_products --apply`
- `python backend/data/run_pipeline.py [--force-scrape]`

## Architecture Rules

1. **No `__init__.py` files.** Use absolute imports (`from backend.data.db_utils import ...`).
2. **Scrapers run standalone.** `run_scrapers.py` spawns `*_scraper.py` with `cwd=backend/data/scrapers/` and `PYTHONPATH=<root>:<scrapers/>`. Import sibling helpers unqualified and project code absolutely.
3. **Schema in `init/00_schema.sql`.** One idempotent bootstrap file creates extensions (`uuid-ossp`, `vector`, `pg_trgm`), tables, constraints, indexes, triggers, and materialized views (`grouped_products`, `manufacturer_stats`, `category_stats`). Apply live changes explicitly and fold them back into `init/00_schema.sql`. Run `python -m backend.data.tools.refresh_views` after manual edits.
4. **Lazy API DB pool.** `backend/api.py` initializes its connection pool lazily on first `get_cursor()` call via `_get_pool()`, so importing `backend.api` succeeds offline without Postgres. The API needs no `GOOGLE_API_KEY`.
5. **Security boundaries.** `scraper_base.py` `collect()` strips non-`http(s)` schemes from `link` and `image`. `GET /images/{sha256}` sets `Content-Security-Policy: default-src 'none'; style-src 'unsafe-inline'; sandbox`. `frontend/nginx.conf` gates `/api/` on `valid_referers` and rate-limits `10r/s` burst 10. `docker-compose.yml` binds Postgres to `127.0.0.1` and mounts `./backend` and `./shared` read-only.
6. **Gemini rate limiting.** All Gemini calls go through `get_rate_limiter(...)` and `call_with_retries(...)`. `categorize_products.py` and `extract_features.py` share `TEXT_MODEL_SCOPE`.
7. **Timestamps.** `products.etl_loadtime` is written once on insert; `products.last_updated` moves only when a scraped field changes. Both store naive Python local time (`datetime.now()`).

## Incremental Pipeline

Scrapers upsert by market and mark unseen names out of stock. `categorize_products.py` picks rows with `main_category IS NULL`, `confidence IS NULL`, or `< 0.5`. `extract_features.py` writes `manufacturer_id`, `product_name_sorted`, `quantity_value/unit`, `is_fluid`, and resets `group_id = NULL`; failed batches stay unsaved. `group_products.py` requires `--dry-run` or `--apply`, re-clusters dirty `(manufacturer_id, qty_kind, base_qty)` blocks incrementally (pass `--full-rebuild` for full rebuild), reuses stable `group_id` UUIDs and images, and runs 5 non-LLM layers (Layers 1 to 4 IR plus Layer 5 Ollama `bge-m3` cache in `grouping_matcher.py`).

## Layout

| Path | Owns |
| --- | --- |
| `shared/categories.json` | Taxonomy source of truth (21 main, 120 sub) |
| `backend/api.py`, `search_service.py`, `catalog_queries.py`, `price_history.py` | FastAPI endpoints, pg_trgm search, sorting/filters, per-market price history |
| `backend/data/` | Pipeline stages, `grouping_rules.py`, `grouping_matcher.py`, `db_utils.py`, `text_utils.py`, `constants.py`, `RateLimiter.py` (see [backend/data/AGENTS.md](backend/data/AGENTS.md)) |
| `backend/data/tools/` | `fetch_spar_images.py`, `grouping_keys.py`, `init_price_history.py`, `manufacturer_merges.py`, `product_name_aliases.py`, `refresh_views.py` |
| `backend/data/scrapers/` | `scraper_base.py`, shared platform bases, and 12 market scrapers (see [backend/data/scrapers/AGENTS.md](backend/data/scrapers/AGENTS.md)) |
| `backend/tests/` | 4 `unittest` modules (`test_grouping`, `test_pipeline`, `test_scrapers`, `test_api`) |
| `frontend/` | React SPA, 8 Vitest suites in `src/test/`, `nginx.conf`, `Dockerfile` |
| `init/00_schema.sql` | Complete Postgres schema |

## Frontend Conventions

Query-param routing (`/?category=<main>&sub=<sub>`), localStorage-backed cart (`cenaplus_cart`), Cyrillic UI copy, `@/` alias to `frontend/src/`, and `safeExternalHref` in `lib/utils.ts` for scraped links.

## Environment

`.env` at repo root holds `POSTGRES_HOST/PORT/DB/USER/PASSWORD`, `GOOGLE_API_KEY`, and `VITE_API_BASE_URL` (defaults to `/api`).
