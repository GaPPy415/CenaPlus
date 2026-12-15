"""Propose and apply product-name token spelling aliases."""

from __future__ import annotations

import argparse
import csv
import difflib
import sys
from collections import Counter, defaultdict
from dotenv import find_dotenv, load_dotenv
from psycopg2.extras import RealDictCursor, execute_values
from backend.data.db_utils import connect_to_db
from backend.data.group_products import build_components

TOKEN_ROWS_SQL = "SELECT p.manufacturer_id, p.product_name_key, count(*) AS rows, count(DISTINCT p.market) AS markets, m.canonical_name AS manufacturer FROM products p JOIN manufacturers m ON m.id = p.manufacturer_id WHERE p.features_extracted_at IS NOT NULL AND p.product_name_key IS NOT NULL AND (%s IS NULL OR m.canonical_name = %s) GROUP BY p.manufacturer_id, p.product_name_key, m.canonical_name"
BLOCK_ROWS_SQL = "SELECT p.id, p.market, p.manufacturer_id, p.product_name_key, p.product_name_sorted, p.quantity_value, p.quantity_unit, p.is_fluid, p.variant, p.group_id, p.price, p.in_stock, p.main_category, p.sub_category, p.name FROM products p WHERE p.features_extracted_at IS NOT NULL AND p.product_name_key IS NOT NULL AND p.manufacturer_id IS NOT NULL AND (%s IS NULL OR p.manufacturer_id = (SELECT id FROM manufacturers WHERE canonical_name = %s))"
CREATE_TABLE_SQL = "CREATE TABLE IF NOT EXISTS product_name_token_aliases (manufacturer_id bigint NOT NULL REFERENCES manufacturers(id) ON DELETE CASCADE, alias_token text NOT NULL, canonical_token text NOT NULL, confidence real NOT NULL DEFAULT 1.0, source text NOT NULL DEFAULT 'proposed', created_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (manufacturer_id, alias_token), CHECK (alias_token <> canonical_token))"
UPSERT_SQL = "INSERT INTO product_name_token_aliases (manufacturer_id, alias_token, canonical_token, source) VALUES %s ON CONFLICT (manufacturer_id, alias_token) DO UPDATE SET canonical_token = EXCLUDED.canonical_token, source = EXCLUDED.source"
FORM_TOKENS = {
    "бонбони",
    "бонбониера",
    "колач",
    "колачи",
    "колачиња",
    "пакет",
    "пакетче",
    "стапче",
    "стапчиња",
    "снек",
    "млеко",
    "млечно",
}


def _levenshtein(a: str, b: str) -> int:
    prev = list(range(len(b) + 1))
    for i, ca in enumerate(a, 1):
        curr = [i]
        for j, cb in enumerate(b, 1):
            curr.append(min(prev[j] + 1, curr[j - 1] + 1, prev[j - 1] + (ca != cb)))
        prev = curr
    return prev[-1]


def token_pair_ok(a: str, b: str) -> bool:
    if (
        a == b
        or a in FORM_TOKENS
        or b in FORM_TOKENS
        or any(c.isdigit() for c in a + b)
        or len(a) < 4
        or len(b) < 4
        or a[0] != b[0]
    ):
        return False
    if any(a == b + s or b == a + s for s in ("и", "а", "е")):
        return True
    if a.startswith(b) or b.startswith(a):
        return min(len(a), len(b)) >= 5 and abs(len(a) - len(b)) <= 3
    if len(a) < 5 or len(b) < 5:
        return False
    dist = _levenshtein(a, b)
    return dist <= 1 or (len(a) >= 6 and len(b) >= 6 and a[:3] == b[:3] and dist <= 2)


def propose_tokens(keys: list[dict]) -> list[dict]:
    t_rows = Counter()
    t_keys = Counter()
    t_mkts = Counter()
    for row in keys:
        for tok in set(row["product_name_key"].split()):
            if len(tok) >= 4 and not any(c.isdigit() for c in tok):
                t_rows[tok] += row["rows"]
                t_keys[tok] += 1
                t_mkts[tok] += row["markets"]
    canonicals = []
    proposals = []
    for tok in sorted(t_rows, key=lambda t: (-t_rows[t], -t_keys[t], -t_mkts[t], t)):
        cands = [
            (difflib.SequenceMatcher(None, tok, c).ratio(), c)
            for c in canonicals
            if token_pair_ok(tok, c)
        ]
        if not cands:
            canonicals.append(tok)
        else:
            canon = max(cands)[1]
            proposals.append(
                {
                    "alias_token": tok,
                    "canonical_token": canon,
                    "rows": t_rows[tok],
                    "keys": t_keys[tok],
                    "markets": t_mkts[tok],
                    "canonical_rows": t_rows[canon],
                }
            )
    return proposals


def propose(key_rows: list[dict]) -> tuple[list[dict], dict]:
    by_mfr: dict[int, list[dict]] = defaultdict(list)
    for row in key_rows:
        by_mfr[row["manufacturer_id"]].append(row)
    return sorted(
        (
            {**p, "manufacturer_id": mid, "manufacturer": keys[0]["manufacturer"]}
            for mid, keys in by_mfr.items()
            for p in propose_tokens(keys)
        ),
        key=lambda p: (p["manufacturer"], p["alias_token"]),
    ), {"manufacturers": len(by_mfr)}


def rewrite(rows: list[dict], aliases: list[dict]) -> list[dict]:
    mapping: dict[int, dict[str, str]] = defaultdict(dict)
    for a in aliases:
        mapping[a["manufacturer_id"]][a["alias_token"]] = a["canonical_token"]
    out = []
    for r in rows:
        toks = r["product_name_key"].split()
        rep = [mapping.get(r["manufacturer_id"], {}).get(t, t) for t in toks]
        out.append(
            r
            if rep == toks
            else {
                **r,
                "product_name_key": " ".join(rep),
                "product_name_sorted": " ".join(sorted(rep)),
            }
        )
    return out


def project(rows: list[dict], aliases: list[dict]) -> dict:
    rewritten = rewrite(rows, aliases)
    b_before = defaultdict(list)
    b_after = defaultdict(list)
    for b, a in zip(rows, rewritten):
        key = (
            b["manufacturer_id"],
            b["quantity_value"],
            b["quantity_unit"],
            b["is_fluid"],
        )
        b_before[key].append(b)
        b_after[key].append(a)
    g_before = sum(len(build_components(v)) for v in b_before.values())
    g_after = sum(len(build_components(v)) for v in b_after.values())
    orig = {r["id"]: r for r in rows}
    clusters = defaultdict(list)
    wider = 0
    for r in rewritten:
        clusters[
            (
                r["manufacturer_id"],
                r["product_name_key"],
                r["quantity_value"],
                r["quantity_unit"],
                r["is_fluid"],
            )
        ].append(r)
    for cl in clusters.values():
        if any(orig[r["id"]] is not r for r in cl):
            mb = defaultdict(set)
            for r in cl:
                mb[r["group_id"]].add(orig[r["id"]]["market"])
            if len({r["market"] for r in cl}) > max(len(m) for m in mb.values()):
                wider += len(cl)
    return {
        "rows_changed": sum(1 for a, b in zip(rows, rewritten) if a is not b),
        "rows_newly_comparable": wider,
        "groups_before": g_before,
        "groups_after": g_after,
        "groups_saved": g_before - g_after,
    }


def main() -> int:
    p = argparse.ArgumentParser(
        description="Propose and apply product-name token aliases."
    )
    p.add_argument("--manufacturer", help="Only this canonical manufacturer name")
    p.add_argument("--all", action="store_true", help="All manufacturers")
    p.add_argument("--report", action="store_true", help="Print projection (default)")
    p.add_argument("--csv", help="Write proposals to CSV")
    p.add_argument(
        "--apply", action="store_true", help="Create table and upsert proposals"
    )
    args = p.parse_args()
    if not args.manufacturer and not args.all:
        p.error("choose --manufacturer NAME or --all")
    load_dotenv(find_dotenv())
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except (AttributeError, OSError):
        pass
    conn = connect_to_db()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(TOKEN_ROWS_SQL, (args.manufacturer, args.manufacturer))
            aliases, meta = propose([dict(r) for r in cur.fetchall()])
            cur.execute(BLOCK_ROWS_SQL, (args.manufacturer, args.manufacturer))
            proj = project([dict(r) for r in cur.fetchall()], aliases)
            print(
                f"manufacturers: {meta['manufacturers']:,} | proposed: {len(aliases):,} | rewritten: {proj['rows_changed']:,} | wider: {proj['rows_newly_comparable']:,} | groups {proj['groups_before']:,} -> {proj['groups_after']:,}"
            )
            if args.manufacturer:
                for a in aliases:
                    print(
                        f"  {a['alias_token']!r} -> {a['canonical_token']!r} ({a['rows']}/{a['keys']} vs {a['canonical_rows']})"
                    )
            if args.csv:
                with open(args.csv, "w", newline="", encoding="utf-8") as fh:
                    w = csv.DictWriter(
                        fh,
                        fieldnames=[
                            "manufacturer_id",
                            "manufacturer",
                            "alias_token",
                            "canonical_token",
                            "rows",
                            "keys",
                            "markets",
                            "canonical_rows",
                        ],
                    )
                    w.writeheader()
                    w.writerows(aliases)
            if args.apply:
                cur.execute(CREATE_TABLE_SQL)
                execute_values(
                    cur,
                    UPSERT_SQL,
                    [
                        (
                            a["manufacturer_id"],
                            a["alias_token"],
                            a["canonical_token"],
                            "proposed",
                        )
                        for a in aliases
                    ],
                )
                conn.commit()
                print(f"applied {len(aliases):,} token aliases")
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
