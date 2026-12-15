"""Two-stage product categorization using Gemini."""

import argparse
import asyncio
import json
import os
import sys
import time
from typing import List, Optional

from dotenv import find_dotenv, load_dotenv
from google import genai
from pydantic import BaseModel, Field

from backend.data.RateLimiter import (
    TEXT_MODEL_RPM_LIMIT,
    TEXT_MODEL_SCOPE,
    TEXT_MODEL_TPM_LIMIT,
    call_with_retries,
    get_rate_limiter,
)
from backend.data.constants import CATEGORIES, CATEGORY_DESCRIPTIONS
from backend.data.db_utils import (
    connect_to_db,
    load_products_to_categorize,
    save_categorizations_to_db,
)

load_dotenv(find_dotenv())


class ProductMainCategory(BaseModel):
    main_category: str
    confidence: float = Field(ge=0.0, le=1.0)


class ProductSubCategory(BaseModel):
    sub_category: str
    confidence: float = Field(ge=0.0, le=1.0)


class ProductCategory(BaseModel):
    main_category: str
    sub_category: str
    main_confidence: float = Field(ge=0.0, le=1.0)
    sub_confidence: float = Field(ge=0.0, le=1.0)


class BatchMainResponse(BaseModel):
    products: List[ProductMainCategory]


class BatchSubResponse(BaseModel):
    products: List[ProductSubCategory]


rate_limiter = get_rate_limiter(
    TEXT_MODEL_RPM_LIMIT, TEXT_MODEL_TPM_LIMIT, scope=TEXT_MODEL_SCOPE
)
RETRY_ATTEMPTS = 5
DEFAULT_MODEL = os.getenv("GEMINI_MODEL", "gemini-3.1-flash-lite")


def _format_products_text(products: List[dict]) -> str:
    return "\n\n".join(
        f"Product {i + 1}:\nName: {p.get('name', '')}\nDescription: {p.get('description') or 'Нема опис'}\nMarket: {p.get('market') or 'Нема'}"
        for i, p in enumerate(products)
    )


def _estimate_tokens(products: List[dict], overhead: int) -> int:
    return overhead + len(_format_products_text(products)) // 4 + len(products) * 60


def create_main_category_prompt() -> str:
    categories_block = "\n".join(
        f"- {cat}: {desc}" for cat, desc in CATEGORY_DESCRIPTIONS.items()
    )
    return (
        "You are a product categorization expert for Macedonian supermarkets.\n"
        f"Categorize each product into ONE main category from:\n\nCATEGORIES:\n{categories_block}\n\n"
        "RULES: 1. Most specific main category 2. Primary use case 3. Respect NOT/ONLY notes "
        "4. Confidence: 0.9-1.0 clear, 0.7-0.89 good, 0.5-0.69 uncertain, <0.5 review 5. Same order as input 6. Select ONLY from provided names."
    )


def create_sub_category_prompt(main_category: str) -> str:
    return (
        f"You are a product categorization expert for Macedonian supermarkets.\nProducts already classified as: {main_category}\n\n"
        f"Categorize each product into ONE subcategory from:\n{', '.join(CATEGORIES.get(main_category, []))}\n\n"
        "RULES: 1. Most specific subcategory 2. Primary use case 3. Confidence: 0.9-1.0 clear, 0.7-0.89 good, 0.5-0.69 uncertain, <0.5 review "
        "4. Same order as input 5. Select ONLY from provided list."
    )


async def _categorize_batch(
    products_chunk: List[dict],
    system_prompt: str,
    schema,
    client: genai.Client,
    model_id: str,
    estimated_tokens: int,
    label: str,
) -> list:
    response = await call_with_retries(
        lambda: asyncio.to_thread(
            client.models.generate_content,
            model=model_id,
            contents=f"{system_prompt}\n\n{_format_products_text(products_chunk)}",
            config=genai.types.GenerateContentConfig(
                temperature=0.1,
                response_mime_type="application/json",
                response_schema=schema,
            ),
        ),
        rate_limiter=rate_limiter,
        estimated_tokens=estimated_tokens,
        attempts=RETRY_ATTEMPTS,
        label=label,
    )
    items = list(schema(**json.loads(response.text)).products[: len(products_chunk)])
    if len(items) < len(products_chunk):
        print(
            f"   ! {label}: returned {len(items)}/{len(products_chunk)}; {len(products_chunk) - len(items)} left for retry"
        )
        items.extend([None] * (len(products_chunk) - len(items)))
    return items


async def categorize_batch_main_category(
    products_chunk: List[dict],
    client: genai.Client,
    model_id: str,
    estimated_tokens: int,
) -> List[Optional[ProductMainCategory]]:
    return await _categorize_batch(
        products_chunk,
        create_main_category_prompt(),
        BatchMainResponse,
        client,
        model_id,
        estimated_tokens,
        "categorize-main",
    )


async def categorize_batch_sub_category(
    products_chunk: List[dict],
    main_category: str,
    client: genai.Client,
    model_id: str,
    estimated_tokens: int,
) -> List[Optional[ProductSubCategory]]:
    return await _categorize_batch(
        products_chunk,
        create_sub_category_prompt(main_category),
        BatchSubResponse,
        client,
        model_id,
        estimated_tokens,
        "categorize-sub",
    )


async def _run_stage(
    jobs: list, total_count: int, concurrency: int, label: str, worker
) -> tuple[dict, int]:
    sem = asyncio.Semaphore(concurrency)
    results = {}
    done = 0
    fail = 0
    started = time.time()

    async def run_job(job):
        nonlocal done, fail
        batch = job[0]
        async with sem:
            try:
                items = await worker(*job)
            except Exception as exc:  # noqa: BLE001
                fail, done = fail + len(batch), done + len(batch)
                print(
                    f"   x {label} batch failed ({len(batch)} products, left for retry): {exc}"
                )
                return
            for product, item in zip(batch, items):
                results[product["id"]] = item
            fail, done = (
                fail + sum(1 for item in items if item is None),
                done + len(batch),
            )
            elapsed = time.time() - started
            print(
                f"   {done:,}/{total_count:,} ({done * 100 // max(total_count, 1)}%) | {done / elapsed if elapsed > 0 else 0:.1f} products/sec"
            )

    await asyncio.gather(*(run_job(job) for job in jobs))
    return results, fail


async def categorize_all_products(
    products: List[dict],
    batch_size: int = 32,
    concurrency: int = 1,
    gemini_api_key: str = None,
    model_id: str = None,
) -> List[dict]:
    gemini_api_key = gemini_api_key or os.getenv("GOOGLE_API_KEY")
    if not gemini_api_key:
        raise ValueError("GOOGLE_API_KEY not found in environment or arguments")
    client, model_id, started = (
        genai.Client(api_key=gemini_api_key),
        model_id or DEFAULT_MODEL,
        time.time(),
    )
    print(
        f"Starting two-stage categorization of {len(products)} products (model={model_id}, batch={batch_size}, concurrency={concurrency}, budget={rate_limiter.rpm_limit:,} RPM/{rate_limiter.tpm_limit:,} TPM)"
    )

    main_jobs = [
        (products[i : i + batch_size],) for i in range(0, len(products), batch_size)
    ]
    main_cats, main_fail = await _run_stage(
        main_jobs,
        len(products),
        concurrency,
        "main",
        lambda b: categorize_batch_main_category(
            b, client, model_id, _estimate_tokens(b, 500)
        ),
    )
    by_main: dict[str, list] = {}
    for p in products:
        m = main_cats.get(p["id"])
        if m is not None and m.main_category in CATEGORIES:
            by_main.setdefault(m.main_category, []).append(p)
        elif m is not None:
            main_fail += 1

    sub_jobs = [
        (group[i : i + batch_size], mc)
        for mc, group in by_main.items()
        for i in range(0, len(group), batch_size)
    ]
    sub_cats, sub_fail = await _run_stage(
        sub_jobs,
        len(products),
        concurrency,
        "sub",
        lambda b, mc: categorize_batch_sub_category(
            b, mc, client, model_id, _estimate_tokens(b, 350)
        ),
    )

    categorized = 0
    for p in products:
        m = main_cats.get(p["id"])
        s = sub_cats.get(p["id"])
        if (
            m is None
            or s is None
            or m.main_category not in CATEGORIES
            or s.sub_category not in CATEGORIES[m.main_category]
        ):
            if m is not None and s is not None:
                sub_fail += 1
            continue
        p["categorization"] = ProductCategory(
            main_category=m.main_category,
            sub_category=s.sub_category,
            main_confidence=m.confidence,
            sub_confidence=s.confidence,
        ).model_dump()
        categorized += 1

    elapsed = max(time.time() - started, 1e-6)
    stats = rate_limiter.get_stats()
    print(
        f"\nCategorization complete: {categorized:,}/{len(products):,} categorized, {len(products) - categorized:,} failed (main={main_fail:,}, sub={sub_fail:,}) in {elapsed / 60:.2f}m | API requests={stats['total_requests']:,}, tokens={stats['total_tokens']:,}"
    )
    return products


async def main():
    parser = argparse.ArgumentParser(
        description="Categorize products with the Gemini text model."
    )
    parser.add_argument(
        "--limit", type=int, default=None, help="Categorize at most N pending products"
    )
    parser.add_argument("--batch-size", type=int, default=20)
    parser.add_argument("--concurrency", type=int, default=128)
    parser.add_argument("--model", type=str, default=DEFAULT_MODEL)
    args = parser.parse_args()
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except (AttributeError, OSError):
        pass
    if not (gemini_api_key := os.getenv("GOOGLE_API_KEY")):
        print("ERROR: GOOGLE_API_KEY not found.")
        return
    db = connect_to_db()
    products = load_products_to_categorize(db, limit=args.limit)
    if not products:
        print("No products need categorization.")
        db.close()
        return
    categorized_products = await categorize_all_products(
        products,
        batch_size=args.batch_size,
        concurrency=args.concurrency,
        gemini_api_key=gemini_api_key,
        model_id=args.model,
    )
    if successful := [p for p in categorized_products if p.get("categorization")]:
        save_categorizations_to_db(db, successful)
    else:
        print("\nNothing categorized; database left untouched.")
    for i, p in enumerate(successful[:10], 1):
        cat = p["categorization"]
        print(
            f"{i}. {p['name'][:60]} -> {cat['main_category']} / {cat['sub_category']} ({cat.get('sub_confidence', 0):.2f})"
        )
    db.close()


if __name__ == "__main__":
    asyncio.run(main())
