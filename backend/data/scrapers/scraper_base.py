"""Base scaffolding for market scrapers."""

from __future__ import annotations
import html
import os
import sys
import threading
import time
import uuid
import warnings
from abc import ABC, abstractmethod
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Iterable
from urllib.parse import urlparse
import requests
from urllib3.exceptions import InsecureRequestWarning
from backend.data.db_utils import (
    connect_to_db,
    get_products_by_market,
    get_scraper_state,
    save_products_to_products_table,
    upsert_scraper_state,
)

ALLOW_INSECURE_SSL_ENV = "CENAPLUS_ALLOW_INSECURE_SSL"
_GLOBAL_TRUTHY = {"1", "true", "yes", "all", "*"}


def _sanitize_url(url: str | None) -> str | None:
    if not url or not isinstance(url, str):
        return None
    val = url.strip()
    return val if val and urlparse(val).scheme.lower() in ("http", "https") else None


def is_insecure_ssl_allowed(market: str, explicit: bool = False) -> bool:
    if explicit or "--allow-insecure-ssl" in sys.argv[1:]:
        return True
    raw = (os.getenv(ALLOW_INSECURE_SSL_ENV) or "").strip()
    if not raw:
        return False
    tokens = {tok.strip().lower() for tok in raw.split(",") if tok.strip()}
    return bool(tokens & _GLOBAL_TRUTHY) or (
        bool(market) and market.strip().lower() in tokens
    )


@contextmanager
def _ssl_fallback_on_error(market: str, enabled: bool):
    if not enabled:
        yield
        return
    orig = requests.Session.request
    insecure_hosts: set[str] = set()
    lock = threading.Lock()

    def _patched(self, method, url, *args, **kwargs):
        host = (urlparse(str(url)).hostname or "").lower()
        explicit = "verify" in kwargs
        if not explicit and host:
            with lock:
                already = host in insecure_hosts
            if already:
                kwargs["verify"] = False
                with warnings.catch_warnings():
                    warnings.simplefilter("ignore", InsecureRequestWarning)
                    return orig(self, method, url, *args, **kwargs)
        try:
            return orig(self, method, url, *args, **kwargs)
        except requests.exceptions.SSLError as exc:
            if explicit:
                raise
            with lock:
                first = bool(host) and host not in insecure_hosts
                if host:
                    insecure_hosts.add(host)
            if first or not host:
                print(
                    f"[{market}] WARNING: SSL error ({exc}) for {host or url}; retrying with verify=False"
                )
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", InsecureRequestWarning)
                return orig(self, method, url, *args, **dict(kwargs, verify=False))

    requests.Session.request = _patched  # type: ignore[method-assign]
    try:
        yield
    finally:
        requests.Session.request = orig  # type: ignore[method-assign]


@dataclass(slots=True)
class ScrapedProduct:
    name: str
    price: int
    regular_price: int | None = None
    singular_price: str | None = None
    description: str | None = None
    in_stock: bool = True
    image: str | None = None
    link: str | None = None

    def __post_init__(self) -> None:
        self.name = html.unescape(self.name or "").strip()
        if self.price is not None:
            self.price = int(self.price)
        if self.regular_price is not None:
            self.regular_price = int(self.regular_price)
            if self.price is None or self.regular_price <= self.price:
                self.regular_price = None


class MarketScraper(ABC):
    market: str = ""
    keep_in_stock_on_duplicate: bool = True
    abort_on_empty: bool = True
    probe_url: str | None = None
    probe_timeout: tuple[int, int] = (10, 15)
    probe_headers: dict[str, str] = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) CenaPlus/1.0"
    }
    allow_insecure_ssl: bool = False

    @abstractmethod
    def fetch(self) -> Iterable[ScrapedProduct]: ...

    def merge(
        self, current: ScrapedProduct, incoming: ScrapedProduct
    ) -> ScrapedProduct:
        in_stock = (
            (current.in_stock or incoming.in_stock)
            if self.keep_in_stock_on_duplicate
            else incoming.in_stock
        )
        return replace(
            incoming,
            in_stock=in_stock,
            singular_price=incoming.singular_price or current.singular_price,
            description=incoming.description or current.description,
            image=incoming.image or current.image,
            link=incoming.link or current.link,
        )

    def collect(self) -> list[ScrapedProduct]:
        merged: dict[str, ScrapedProduct] = {}
        skipped = 0
        for product in self.fetch():
            if not product.name or product.price is None:
                skipped += 1
                continue
            product.link, product.image = (
                _sanitize_url(product.link),
                _sanitize_url(product.image),
            )
            current = merged.get(product.name)
            merged[product.name] = (
                product if current is None else self.merge(current, product)
            )
        if skipped:
            print(f"[{self.market}] skipped {skipped} records without a name or price")
        return list(merged.values())

    def build_rows(
        self,
        products: list[ScrapedProduct],
        existing_ids: dict[tuple[str, str], str],
        now: datetime,
    ) -> list[dict]:
        return [
            {
                "id": existing_ids.get((p.name, self.market)) or str(uuid.uuid4()),
                "name": p.name,
                "price": p.price,
                "regular_price": p.regular_price,
                "singular_price": p.singular_price,
                "description": p.description,
                "in_stock": p.in_stock,
                "image": p.image,
                "link": p.link,
                "market": self.market,
                "ETL_loadtime": now,
                "last_updated": now,
            }
            for p in products
        ]

    def get_probe_url(self) -> str | None:
        return self.probe_url

    def check_reachable(self) -> bool:
        url = self.get_probe_url()
        if not url:
            return True
        try:
            with requests.get(
                url, headers=self.probe_headers, timeout=self.probe_timeout, stream=True
            ) as resp:
                if resp.status_code >= 500:
                    print(
                        f"[{self.market}] site unavailable (HTTP {resp.status_code}) at {url}; skipping scrape"
                    )
                    return False
            return True
        except requests.exceptions.SSLError as exc:
            print(
                f"[{self.market}] SSL certificate error ({exc}) at {url}; skipping scrape (pass --allow-insecure-ssl or set {ALLOW_INSECURE_SSL_ENV}=1 or {ALLOW_INSECURE_SSL_ENV}={self.market})"
            )
            return False
        except requests.RequestException as exc:
            print(f"[{self.market}] site unreachable ({exc}) at {url}; skipping scrape")
            return False

    def get_source_marker(self) -> str | None:
        return None

    def _safe_get_source_marker(self) -> str | None:
        try:
            m = self.get_source_marker()
            return m.strip() if isinstance(m, str) and m.strip() else None
        except Exception as exc:
            print(f"[{self.market}] freshness check failed ({exc}); scraping normally")
            return None

    def run(self, *, force: bool = False, allow_insecure_ssl: bool = False) -> int:
        if not self.market:
            raise ValueError(f"{type(self).__name__}.market is not set")
        start, force = time.time(), force or os.getenv("CENAPLUS_FORCE_SCRAPE") == "1"
        insecure_ssl = is_insecure_ssl_allowed(
            self.market, explicit=allow_insecure_ssl or self.allow_insecure_ssl
        )
        with _ssl_fallback_on_error(self.market, insecure_ssl):
            if not self.check_reachable():
                return 1
            source_marker = self._safe_get_source_marker()
            if source_marker and not force:
                check_conn = connect_to_db()
                try:
                    state = get_scraper_state(check_conn, self.market)
                finally:
                    if not check_conn.closed:
                        check_conn.close()
                if state and state.get("last_source_marker") == source_marker:
                    print(
                        f"[{self.market}] unchanged (source marker: {source_marker}); skipping scrape"
                    )
                    return 0
                prev = state.get("last_source_marker") if state else None
                print(
                    f"[{self.market}] update detected (source marker: {source_marker}, previous: {prev})"
                )
            print(f"[{self.market}] scraping")
            products = self.collect()
        if not products:
            msg = f"[{self.market}] scrape returned no products"
            if self.abort_on_empty:
                print(f"{msg}; aborting without touching the database")
                return 1
            print(f"{msg}; continuing because abort_on_empty is False")
        print(
            f"[{self.market}] {len(products)} unique products in {round(time.time() - start, 2)}s"
        )
        conn = connect_to_db()
        try:
            existing_ids = get_products_by_market(conn, self.market)
            now = datetime.now()
            rows = self.build_rows(products, existing_ids, now)
            save_products_to_products_table(
                conn, self.market, rows, {p.name for p in products}, close=False
            )
            upsert_scraper_state(conn, self.market, source_marker, len(products), now)
        finally:
            if not conn.closed:
                conn.close()
        print(f"[{self.market}] done in {round(time.time() - start, 2)}s")
        return 0
