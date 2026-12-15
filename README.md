# CenaPlus

Macedonian grocery price-comparison app. Twelve market scrapers populate PostgreSQL, Gemini categorizes and extracts product features, a 5-layer non-LLM pipeline groups equivalent items across markets, and FastAPI serves a React SPA.

## Stack

- **Frontend:** React 18, TypeScript, Vite, TanStack Query, Tailwind CSS
- **Backend:** Python 3.12, FastAPI, psycopg2, PostgreSQL + pgvector + pg_trgm
- **Pipeline:** Gemini 3.1 Flash Lite (categorization and extraction), optional local Ollama `bge-m3` (Layer 5 grouping)

## Quick Start (Docker)

1. Create `.env` at the repo root with `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_PORT`, and `GOOGLE_API_KEY`.
2. Run `docker compose up --build`.
3. Open `http://localhost:8080`. Nginx serves `/api` to the backend; Postgres binds to `127.0.0.1:5454`.

## Local Development

```bash
# Frontend
cd frontend && bun install && bun run dev
bun run test && bunx tsc -b && bun run lint && bun run build

# Backend API (lazy DB pool; no GOOGLE_API_KEY needed)
pip install -r backend/requirements.txt
uvicorn backend.api:app --reload

# Backend tests (offline suites pass without Postgres; live-DB tests skip cleanly)
python -m unittest backend.tests.test_grouping backend.tests.test_pipeline backend.tests.test_scrapers backend.tests.test_api
```

## Data Pipeline

```bash
python backend/data/run_pipeline.py [--force-scrape]

# Or run stages individually:
python -m backend.data.run_scrapers [--parallel 3] [--dry-run]
python -m backend.data.categorize_products
python -m backend.data.extract_features
python -m backend.data.group_products --apply
```

## API Endpoints

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/health` | Health check |
| `GET` | `/categories` | Category taxonomy |
| `GET` | `/images/{sha256}` | Content-addressed product/brand images (immutable cache + sandbox CSP) |
| `GET` | `/search?q=...` | `pg_trgm` dual-script fuzzy search |
| `GET` | `/suggest?q=...` | Autocomplete suggestions |
| `GET` | `/manufacturers` | Paginated brand directory |
| `GET` | `/manufacturer?manufacturer_name=...` | Grouped products for one brand |
| `GET` | `/product?g_id=...` | Product detail and all market offers |
| `GET` | `/product/history?g_id=...&days=90` | Per-market change-only price history |
| `GET` | `/{main_category}` / `/{main_category}/{sub_category}` | Paginated category listings |

## License

[MIT](LICENSE)
