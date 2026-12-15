"""Manufacturer alias merging via complete-linkage clustering."""

from __future__ import annotations

import argparse
import csv
import difflib
import itertools
import sys
from collections import defaultdict
from dotenv import find_dotenv, load_dotenv
from psycopg2.extras import RealDictCursor
from backend.data.db_utils import connect_to_db

MANUFACTURERS_SQL = "SELECT m.id, m.canonical_name, count(p.id) AS products FROM manufacturers m LEFT JOIN products p ON p.manufacturer_id = m.id WHERE m.merged_into IS NULL GROUP BY m.id, m.canonical_name ORDER BY products DESC"


def _sim(a: str, b: str, cache: dict[tuple[str, str], float]) -> float:
    k = (a, b) if a < b else (b, a)
    return (
        cache[k]
        if k in cache
        else cache.setdefault(k, difflib.SequenceMatcher(None, a, b).ratio())
    )


def propose_edges(rows: list[dict], threshold: float) -> list[tuple[str, str, float]]:
    buckets: dict[str, list[str]] = defaultdict(list)
    for r in rows:
        toks = sorted(r["canonical_name"].split())
        buckets[toks[0][:4] if toks else r["canonical_name"][:4]].append(
            r["canonical_name"]
        )
    edges = []
    seen = set()
    for names in buckets.values():
        for a, b in itertools.combinations(sorted(set(names)), 2):
            if (a, b) not in seen and abs(len(a) - len(b)) <= max(len(a), len(b)) * 0.5:
                seen.add((a, b))
                if (ratio := difflib.SequenceMatcher(None, a, b).ratio()) >= threshold:
                    edges.append((a, b, ratio))
    return sorted(edges, key=lambda e: -e[2])


def complete_linkage(
    edges: list[tuple[str, str, float]], floor: float, cache: dict | None = None
) -> list[set[str]]:
    cache, cluster_of, changed = (
        ({} if cache is None else cache),
        {n: {n} for a, b, _ in edges for n in (a, b)},
        True,
    )
    while changed:
        changed = False
        for a, b, _ in edges:
            ca = cluster_of[a]
            cb = cluster_of[b]
            if ca is not cb and min(_sim(x, y, cache) for x in ca for y in cb) >= floor:
                ca |= cb
                for m in cb:
                    cluster_of[m] = ca
                changed = True
    return list({id(c): c for c in cluster_of.values()}.values())


def choose_canonical(cluster: set[str], products: dict[str, int]) -> str:
    return sorted(cluster, key=lambda n: (-products.get(n, 0), len(n), n))[0]


def build_clusters(rows: list[dict], threshold: float, floor: float) -> list[dict]:
    products = {r["canonical_name"]: r["products"] for r in rows}
    cache = {}
    out = []
    for cl in complete_linkage(propose_edges(rows, threshold), floor, cache):
        if len(cl) >= 2:
            canon = choose_canonical(cl, products)
            out.append(
                {
                    "canonical": canon,
                    "aliases": sorted(cl - {canon}, key=lambda n: -products.get(n, 0)),
                    "names": len(cl),
                    "products": sum(products.get(n, 0) for n in cl),
                    "min_similarity": round(
                        min(
                            _sim(x, y, cache)
                            for x, y in itertools.combinations(sorted(cl), 2)
                        ),
                        4,
                    ),
                }
            )
    return sorted(out, key=lambda i: (-i["names"], -i["products"]))


def apply_clusters(conn, clusters: list[dict]) -> tuple[int, int]:
    merged_names = merged_clusters = 0
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(
            "SELECT to_regclass('public.product_name_token_aliases') IS NOT NULL AS exists"
        )
        has_token_aliases = bool(cur.fetchone()["exists"])
        for cl in clusters:
            cur.execute(
                "SELECT id, canonical_name FROM manufacturers WHERE canonical_name = ANY(%s)",
                ([cl["canonical"], *cl["aliases"]],),
            )
            found = {r["canonical_name"]: r["id"] for r in cur.fetchall()}
            if (cid := found.get(cl["canonical"])) is None:
                continue
            touched = 0
            for alias in cl["aliases"]:
                if (aid := found.get(alias)) is None or aid == cid:
                    continue
                cur.execute(
                    "UPDATE products SET manufacturer_id = %s, group_id = NULL WHERE manufacturer_id = %s",
                    (cid, aid),
                )
                for tbl in ("groups", "manufacturer_aliases"):
                    cur.execute(
                        f"UPDATE {tbl} SET manufacturer_id = %s WHERE manufacturer_id = %s",
                        (cid, aid),
                    )
                if has_token_aliases:
                    cur.execute(
                        "INSERT INTO product_name_token_aliases (manufacturer_id, alias_token, canonical_token, confidence, source) SELECT %s, alias_token, canonical_token, confidence, source FROM product_name_token_aliases WHERE manufacturer_id = %s ON CONFLICT (manufacturer_id, alias_token) DO NOTHING",
                        (cid, aid),
                    )
                    cur.execute(
                        "DELETE FROM product_name_token_aliases WHERE manufacturer_id = %s",
                        (aid,),
                    )
                cur.execute(
                    "INSERT INTO manufacturer_aliases (alias, manufacturer_id) VALUES (%s, %s) ON CONFLICT (alias) DO UPDATE SET manufacturer_id = EXCLUDED.manufacturer_id",
                    (alias, cid),
                )
                cur.execute(
                    "UPDATE manufacturers SET merged_into = %s WHERE id = %s",
                    (cid, aid),
                )
                merged_names += 1
                touched += 1
            merged_clusters += int(touched > 0)
    conn.commit()
    return merged_clusters, merged_names


def read_cluster_csv(path: str) -> list[dict]:
    with open(path, newline="", encoding="utf-8") as fh:
        return [
            {
                "canonical": r[0].strip(),
                "aliases": [a.strip() for a in r[1].split("|") if a.strip()],
            }
            for r in csv.reader(fh)
            if len(r) >= 2
            and r[0].strip().lower() != "canonical"
            and any(a.strip() for a in r[1].split("|"))
        ]


def main() -> int:
    p = argparse.ArgumentParser(
        description="Cluster and merge manufacturer name variants."
    )
    p.add_argument(
        "--threshold", type=float, default=0.86, help="Edge similarity floor"
    )
    p.add_argument(
        "--linkage-floor",
        type=float,
        default=0.86,
        help="Complete-linkage cross-pair floor",
    )
    p.add_argument("--limit", type=int, default=15, help="Max clusters to print")
    p.add_argument("--csv", type=str, default=None, help="Write cluster review CSV")
    p.add_argument(
        "--apply",
        nargs="?",
        const="",
        default=None,
        help="Apply CSV, or manual --pair entries",
    )
    p.add_argument(
        "--pair", action="append", default=[], help='Manual merge "keep,drop"'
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
            cur.execute(MANUFACTURERS_SQL)
            rows = [dict(r) for r in cur.fetchall()]
        clusters = build_clusters(rows, args.threshold, args.linkage_floor)
        print(
            f"active: {len(rows):,} | clusters: {len(clusters):,} ({sum(len(c['aliases']) for c in clusters):,} names)"
        )
        for c in clusters[: args.limit]:
            print(
                f"{c['names']:>5} {c['products']:>9,} {c['min_similarity']:>8.3f}  {c['canonical']} <- {'|'.join(c['aliases'])[:70]}"
            )
        if args.csv:
            with open(args.csv, "w", newline="", encoding="utf-8") as fh:
                w = csv.writer(fh)
                w.writerow(
                    ["canonical", "aliases", "names", "products", "min_similarity"]
                )
                w.writerows(
                    [
                        c["canonical"],
                        "|".join(c["aliases"]),
                        c["names"],
                        c["products"],
                        c["min_similarity"],
                    ]
                    for c in clusters
                )
        if args.apply is not None:
            to_apply = [
                {"canonical": k.strip(), "aliases": [d.strip()]}
                for e in args.pair
                if "," in e
                for k, d in [e.split(",", 1)]
            ] + (read_cluster_csv(args.apply) if args.apply else [])
            if to_apply:
                mc, mn = apply_clusters(conn, to_apply)
                print(f"merged {mn} name(s) across {mc} cluster(s)")
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
