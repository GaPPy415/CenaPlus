# CenaPlus

Macedonian grocery price-comparison web app live at [cenaplus.net](https://cenaplus.net).

CenaPlus scrapes daily price lists from 12 supermarket chains in North Macedonia, classifies products and extracts structured attributes with Google Gemini, clusters identical items across markets through a 5-layer non-LLM grouping pipeline, tracks historical price changes in PostgreSQL, and serves a React SPA behind FastAPI and Nginx.

## Architecture

```mermaid
flowchart LR
    Scrapers["12 Market Scrapers"] --> PG[("PostgreSQL 18\npgvector + pg_trgm")]
    PG --> Gemini["Gemini 3.1 Flash Lite\nCategorize & Extract Features"]
    Gemini --> PG
    PG --> Grouper["5-Layer Non-LLM Grouper\nLayers 1-4 IR + Layer 5 bge-m3"]
    Grouper --> Views["Materialized Read Views\ngrouped_products · stats"]
    Views --> API["FastAPI\nbackend/api.py"]
    API --> Nginx["Nginx\nRate Limit + Reverse Proxy"]
    Nginx --> SPA["React 18 SPA\nTypeScript + Vite"]
```

## Features

- **12 Macedonian supermarket scrapers** (11 active, BigShop paused on maintenance) with source freshness markers, timestamp preservation, and automatic out-of-stock sweeps.
- **Two-stage AI classification and feature extraction** using Gemini 3.1 Flash Lite with JSON schema enforcement across 21 main categories and 120 subcategories (`shared/categories.json`).
- **5-layer non-LLM cross-market grouping** combining deterministic normalization, unit and safety-spec vetoes, IR matching, and optional local Ollama `bge-m3` embeddings, producing 4-tier display titles and stable group UUIDs.
- **Dual-script fuzzy search** (`pg_trgm`) supporting both Cyrillic and Latin queries, quantity awareness (such as `400g` or `1l`), and live autocomplete suggestions across products, brands, and categories.
- **Per-market price history** recorded via a change-only PostgreSQL trigger (`product_price_history`) and plotted with 90-day and all-time lookbacks.
- **Product detail pages** (`/product?g_id=...`) comparing all in-stock and out-of-stock market offers, price spread, savings, and short-expiry (`краток рок`) flags.
- **Manufacturer directory and brand views** (`/manufacturers`, `/manufacturer?manufacturer_name=...`) with brand logos, cross-category listings, and subcategory counts.
- **Filtering, sorting, and cart** with market filters, on-sale filters, 12/24/36 pagination, a `localStorage`-backed shopping cart grouped by market, and dark/light theme support.
- **Hardened Docker stack** with Nginx API rate limiting and referer checks, sandboxed `Content-Security-Policy` headers on `/images/{sha256}`, read-only backend mounts, and a localhost-bound Postgres port.

## Supported Markets

| Market | Display Name | Scraper Method | Status |
| --- | --- | --- | --- |
| `reptil` | Reptil | WooCommerce Store API (`marketonline.mk`) | Active |
| `bigshop` | BigShop | WooCommerce Store API (`bigshop.mk`) | Maintenance |
| `zito` | Жито Маркет | HTML store tables (`proverkanaceni.mk`) | Active |
| `stokomak` | Стокомак | HTML store tables (`proverkanaceni.mk`) | Active |
| `elida` | Елида | HTML store tables (`proverkanaceni.mk`) | Active |
| `dim` | ДИМ Маркет | AJAX price lists (`dim.marketceni.mk`) | Active |
| `zur` | Зур | AJAX price lists (`ceni.zur.mk`) | Active |
| `kam` | КАМ | Per-store PDF parsing (`camelot` + `pdfplumber`) | Active |
| `ramstore` | Ramstore | Parallel HTML store pages + `pandas` | Active |
| `vero` | Веро | Threaded static HTML category scraping | Active |
| `spar` | SPAR | JSON API (`api.prod.spar.mk`) + Cyrillic transliteration | Active |
| `kipper` | Kipper | WordPress REST + `admin-ajax.php` per store | Active |

## Tech Stack

| Layer | Technologies |
| --- | --- |
| **Frontend** | React 18, TypeScript, Vite, TanStack Query, Tailwind CSS, Lucide Icons, Vitest |
| **Backend** | Python 3.12, FastAPI, psycopg2, PostgreSQL 18 (`pgvector`, `pg_trgm`, `uuid-ossp`) |
| **AI & Grouping** | Gemini 3.1 Flash Lite (categorization & extraction), optional local Ollama `bge-m3` (Layer 5 cache) |
| **Scrapers** | `requests`, BeautifulSoup, `pandas`, `camelot`, `pdfplumber`, `cyrtranslit` |
| **Deployment** | Docker Compose, Nginx, `python:3.12-alpine`, Bun |

## Getting Started

### Prerequisites

- [Docker](https://docs.docker.com/get-docker/) and Docker Compose
- A [Google Gemini API key](https://ai.google.dev/) (required only when running the categorization and feature-extraction stages; the web app and API run without it)

### Quick Start (Docker)

1. Clone the repository and copy the environment template:
   ```bash
   git clone https://github.com/GaPPy415/CenaPlus.git
   cd CenaPlus
   cp .env.example .env
   ```
2. Edit `.env` with your PostgreSQL credentials and `GOOGLE_API_KEY`.
3. Build and start the web stack:
   ```bash
   docker compose up --build
   ```
   To also start the scheduled daily pipeline container (cron at `07:30 Europe/Skopje`), enable the `pipeline` profile:
   ```bash
   docker compose --profile pipeline up --build
   ```
4. Open [http://localhost:8080](http://localhost:8080). Nginx proxies `/api/*` to the FastAPI container, and Postgres listens on `127.0.0.1:5454`.

### Local Development

#### Frontend
```bash
cd frontend
bun install
bun run dev       # Vite dev server on :8080 (proxies /api -> http://127.0.0.1:8000)
bun run test      # Vitest (8 test suites)
bunx tsc -b       # TypeScript typecheck
bun run lint      # ESLint
bun run build     # Production bundle
```

#### Backend API & Tests
```bash
pip install -r backend/requirements.txt
uvicorn backend.api:app --reload
```

`backend/api.py` opens its PostgreSQL connection pool lazily on the first request and requires no `GOOGLE_API_KEY`.

```bash
# Run all 4 backend test suites (live-DB tests skip automatically if Postgres is offline)
python -m unittest backend.tests.test_grouping backend.tests.test_pipeline backend.tests.test_scrapers backend.tests.test_api
```

## Data Pipeline

Install full pipeline dependencies (`pip install -r backend/data/requirements-data.txt`) to run scraping and enrichment locally.

```bash
# Run all four stages sequentially (continues past partial scraper failures)
python backend/data/run_pipeline.py [--force-scrape]

# Or run each stage independently:
python -m backend.data.run_scrapers [--parallel 3] [--dry-run] [--force] [--allow-insecure-ssl] [--no-refresh]
python -m backend.data.categorize_products
python -m backend.data.extract_features
python -m backend.data.group_products --dry-run [--no-embeddings] [--warm-cache]
python -m backend.data.group_products --apply [--full-rebuild]
```

**Incremental behavior:**
1. **Scrape**: Upserts per-market rows, updates `last_updated` only when a scraped field changes, and marks unseen items out of stock.
2. **Categorize**: Processes rows with missing or low-confidence (`< 0.5`) categories in two stages, validated against `shared/categories.json`.
3. **Extract features**: Writes `manufacturer_id`, `product_name_sorted`, `quantity_value`/`unit`, and `is_fluid`, resetting `group_id` for changed rows.
4. **Group**: Re-clusters only dirty `(manufacturer_id, qty_kind, base_qty)` blocks, reuses stable group UUIDs and local images, and refreshes the materialized views.

Maintenance CLIs live in `backend/data/tools/` (`fetch_spar_images.py`, `grouping_keys.py`, `init_price_history.py`, `manufacturer_merges.py`, `product_name_aliases.py`, `refresh_views.py`).

## API Reference

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/health` | Container and service health check |
| `GET` | `/categories` | Full category taxonomy (21 main, 120 sub) |
| `GET` | `/images/{sha256}` | Content-addressed WebP/SVG blobs (`immutable` cache + sandbox CSP) |
| `GET` | `/search?q=...` | Dual-script `pg_trgm` fuzzy search with quantity awareness |
| `GET` | `/suggest?q=...` | Autocomplete suggestions (`limit` 1..10, default 6) |
| `GET` | `/manufacturers` | Paginated brand directory (`q`, `sort`: `products` \| `name` \| `markets`) |
| `GET` | `/manufacturer?manufacturer_name=...` | Grouped products for a single brand (supports `sub_category` filter) |
| `GET` | `/product?g_id=...` | Group metadata, price stats, and all per-market offers |
| `GET` | `/product/history?g_id=...&days=90` | Per-market price history (`days`: `0` for all-time, `1..3650` windowed) |
| `GET` | `/{main_category}` | Paginated grouped products for a main category |
| `GET` | `/{main_category}/{sub_category}` | Paginated grouped products for a subcategory |

**Common listing query parameters** (`/search`, `/manufacturer`, `/{main_category}`, `/{main_category}/{sub_category}`):

| Param | Type | Default | Description |
| --- | --- | --- | --- |
| `page` | `int` | `1` | 1-indexed page number |
| `per_page` | `12 \| 24 \| 36` | `12` (`24` on `/search`) | Items per page |
| `market` | `list[str]` | all | Filter by one or more market keys |
| `on_sale` | `bool` | `false` | Return only groups with an active discount |
| `sort` | `name \| price \| discount \| discount_amount \| markets` | `name` (`relevance` on `/search`) | Sort field |
| `order` | `asc \| desc` | depends on `sort` | Sort direction |

## Project Structure

```text
CenaPlus/
├── backend/
│   ├── Dockerfile                    # API image (python:3.12-alpine)
│   ├── requirements.txt              # API-only dependencies
│   ├── api.py                        # FastAPI routes and lazy DB pool
│   ├── catalog_queries.py            # Shared listing enums, sorting, and filters
│   ├── price_history.py              # Change-only price history query logic
│   ├── search_service.py             # Dual-script pg_trgm search and suggestions
│   ├── data/
│   │   ├── Dockerfile                # Scheduled pipeline container (cron)
│   │   ├── crontab                   # Daily 07:30 Europe/Skopje schedule
│   │   ├── requirements-data.txt     # Pipeline and scraper dependencies
│   │   ├── constants.py              # Taxonomy loader (shared/categories.json)
│   │   ├── db_utils.py               # Postgres connection, upserts, view refresh
│   │   ├── text_utils.py             # Script normalization and query tokenization
│   │   ├── RateLimiter.py            # Cross-process async Gemini rate limiter
│   │   ├── categorize_products.py    # Two-stage Gemini categorization
│   │   ├── extract_features.py       # Gemini brand/name/quantity extraction
│   │   ├── group_products.py         # Incremental grouper + 4-tier display titles
│   │   ├── grouping_rules.py         # Layer 1 normalization and safety vetoes
│   │   ├── grouping_matcher.py       # Layers 2-4 IR matcher + Layer 5 bge-m3 cache
│   │   ├── run_scrapers.py           # Scraper runner (sequential or parallel)
│   │   ├── run_pipeline.py           # Full pipeline orchestrator
│   │   ├── scrapers/                 # scraper_base, platform bases, 12 market scrapers
│   │   └── tools/                    # Maintenance CLIs (images, aliases, merges, history, views)
│   └── tests/                        # 4 unittest suites (grouping, pipeline, scrapers, api)
├── frontend/
│   ├── Dockerfile                    # Multi-stage Bun build + Nginx image
│   ├── nginx.conf                    # Reverse proxy, referer check, rate limiting
│   ├── scripts/                      # Sitemap and llms.txt generator
│   └── src/
│       ├── pages/                    # Index, SearchResults, ProductDetail, Manufacturers, ManufacturerView, NotFound
│       ├── components/               # Header, SearchCombobox, ProductCard, PriceHistoryChart, CartSidebar, etc.
│       ├── context/                  # CartContext (localStorage)
│       ├── lib/                      # API client, catalog hooks, price history, sale math, SEO, utils
│       └── test/                     # 8 Vitest suites
├── shared/
│   └── categories.json               # Single source of truth for the category taxonomy
├── init/
│   └── 00_schema.sql                 # Idempotent Postgres schema (tables, indexes, triggers, views)
└── docker-compose.yml
```

## Database Schema

All PostgreSQL objects live in [`init/00_schema.sql`](init/00_schema.sql) and initialize automatically on a fresh Docker volume:

- **Core tables**: `products`, `groups`, `manufacturers`, `manufacturer_aliases`, `product_price_history`, `image_blobs`, `product_images`, `product_name_token_aliases`, `bge_text_embeddings`, `scraper_state`.
- **Triggers**: `products_set_timestamps_trg` (preserves `etl_loadtime` and moves `last_updated` only on field changes) and `products_record_price_history_trg` (appends change-only daily price rows).
- **Materialized views**: `grouped_products`, `manufacturer_stats`, and `category_stats`, refreshed automatically by scrapers and `group_products.py --apply` (or manually via `python -m backend.data.tools.refresh_views`).

To rebuild an empty database manually:
```bash
createdb products_db && psql -d products_db -f init/00_schema.sql
```

## Environment Variables

| Variable | Description |
| --- | --- |
| `POSTGRES_HOST` | PostgreSQL host (`db` in Docker, `localhost` locally) |
| `POSTGRES_PORT` | PostgreSQL port (`5432` in container, `5454` on host) |
| `POSTGRES_DB` | Database name (default: `postgres`) |
| `POSTGRES_USER` | Database user (default: `user`) |
| `POSTGRES_PASSWORD` | Database password |
| `DB_POOL_MAX` | Optional max FastAPI connection pool size (default: `10`) |
| `GOOGLE_API_KEY` | Google Gemini API key for categorization and feature extraction |
| `VITE_API_BASE_URL` | Frontend API base URL (default: `/api`) |
| `CENAPLUS_ALLOW_INSECURE_SSL` | Optional comma-separated market list (or `1`) to bypass expired TLS certificates on retry |
| `OLLAMA_BASE_URL` | Optional Ollama endpoint for Layer 5 grouping (default: `http://host.docker.internal:11434`) |
| `OLLAMA_EMBED_MODEL` | Optional Ollama embedding model (default: `bge-m3:latest`) |

## License

[MIT](LICENSE) © GaPPy the Capy
