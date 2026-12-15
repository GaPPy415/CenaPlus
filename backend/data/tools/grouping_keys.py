"""Compute materialized identity-key columns on products."""

from __future__ import annotations

import argparse
import json
import sys
import time

from dotenv import find_dotenv, load_dotenv
from psycopg2.extras import RealDictCursor, execute_values

from backend.data.db_utils import connect_to_db
from backend.data.grouping_rules import KEY_VERSION, compute_keys, variant_dict

LOAD_SQL = "SELECT id, name, product_name, metadata FROM products WHERE features_extracted_at IS NOT NULL AND (%s OR grouping_keys_version IS NULL) ORDER BY id LIMIT %s"
WRITE_SQL = "UPDATE products AS p SET product_name_key = v.product_name_key, product_name_sorted = v.product_name_sorted, variant_key = v.variant_key, variant = v.variant::jsonb, grouping_keys_version = v.version FROM (VALUES %s) AS v(id, product_name_key, product_name_sorted, variant_key, variant, version) WHERE p.id = v.id::uuid"


def main() -> int:
    p = argparse.ArgumentParser(description="Compute grouping key columns on products.")
    p.add_argument("--limit", type=int, default=None, help="Process at most N rows")
    p.add_argument(
        "--sample", type=int, default=8, help="How many derived keys to print"
    )
    p.add_argument(
        "--dry-run", action="store_true", help="Print results, write nothing"
    )
    p.add_argument(
        "--recompute", action="store_true", help="Rewrite keys that already exist"
    )
    args = p.parse_args()
    load_dotenv(find_dotenv())
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except (AttributeError, OSError):
        pass
    conn = connect_to_db()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(LOAD_SQL, (bool(args.recompute), args.limit))
            rows = cur.fetchall()
        print(f"rows to key: {len(rows):,} (version {KEY_VERSION})")
        if not rows:
            return 0
        t0 = time.perf_counter()
        payload = [
            (
                str(r["id"]),
                *compute_keys(r["product_name"], r["name"], r["metadata"]),
                json.dumps(
                    variant_dict(r["metadata"]), ensure_ascii=False, sort_keys=True
                ),
                KEY_VERSION,
            )
            for r in rows
        ]
        print(
            f"derived in {time.perf_counter() - t0:.1f}s | empty name keys: {sum(1 for d in payload if not d[1] or not d[2]):,}"
        )
        for r, d in list(zip(rows, payload))[: args.sample]:
            print(
                f"{(r['name'] or '')[:44]:<44} {(d[1] or '-')[:30]:<30} {(d[2] or '-')[:26]:<26} {d[3][:8]}"
            )
        if args.dry_run:
            print("DRY RUN: nothing written.")
            return 0
        with conn.cursor() as cur:
            execute_values(cur, WRITE_SQL, payload, page_size=1000)
        conn.commit()
        print(f"[saved] keyed {len(payload):,} rows (version {KEY_VERSION})")
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
