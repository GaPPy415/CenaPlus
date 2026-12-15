"""Per-market historical price query service for grouped products."""

from __future__ import annotations
from collections import defaultdict
from datetime import date, datetime, timedelta

_GROUP_EXISTS_SQL = "SELECT 1 FROM public.groups WHERE id = %s"
_GROUP_OFFERS_SQL = (
    "SELECT id AS product_id, market, name, price, regular_price, in_stock "
    "FROM public.products WHERE group_id = %s "
    "ORDER BY in_stock DESC NULLS LAST, price ASC NULLS LAST, market ASC, id ASC"
)
_ALL_TIME_HISTORY_SQL = (
    "SELECT product_id, recorded_date, price, regular_price, in_stock "
    "FROM public.product_price_history WHERE product_id = ANY(%s::uuid[]) ORDER BY product_id ASC, recorded_date ASC"
)
_WINDOWED_HISTORY_SQL = (
    "WITH in_window AS (SELECT product_id, recorded_date, price, regular_price, in_stock "
    "FROM public.product_price_history WHERE product_id = ANY(%s::uuid[]) AND recorded_date >= %s), "
    "anchors AS (SELECT DISTINCT ON (product_id) product_id, recorded_date, price, regular_price, in_stock "
    "FROM public.product_price_history WHERE product_id = ANY(%s::uuid[]) AND recorded_date < %s "
    "ORDER BY product_id, recorded_date DESC) "
    "SELECT product_id, recorded_date, price, regular_price, in_stock "
    "FROM (SELECT * FROM anchors UNION ALL SELECT * FROM in_window) combined ORDER BY product_id ASC, recorded_date ASC"
)


def _to_date(value: date | datetime | str) -> date:
    if isinstance(value, datetime):
        return value.date()
    return value if isinstance(value, date) else date.fromisoformat(str(value))


def get_group_price_history(
    cur, *, group_id: str, days: int | None = 90, today: date | None = None
) -> dict | None:
    """Return per-market change-only price history and summary stats for one product group."""
    group_id_str = str(group_id)
    cur.execute(_GROUP_EXISTS_SQL, (group_id_str,))
    if not cur.fetchone():
        return None

    normalized_days: int | None = int(days) if (days is not None and days > 0) else None
    window_end = today if today is not None else date.today()
    window_start = (
        window_end - timedelta(days=normalized_days)
        if normalized_days is not None
        else None
    )

    cur.execute(_GROUP_OFFERS_SQL, (group_id_str,))
    offers = cur.fetchall()
    product_ids = [str(o["product_id"]) for o in offers]
    history_by_product: dict[str, list[dict]] = defaultdict(list)

    if product_ids:
        if normalized_days is not None:
            cur.execute(
                _WINDOWED_HISTORY_SQL,
                (product_ids, window_start, product_ids, window_start),
            )
        else:
            cur.execute(_ALL_TIME_HISTORY_SQL, (product_ids,))
        for row in cur.fetchall():
            history_by_product[str(row["product_id"])].append(
                {
                    "recorded_date": _to_date(row["recorded_date"]),
                    "price": row["price"],
                    "regular_price": row["regular_price"],
                    "in_stock": bool(row["in_stock"]),
                }
            )

    series = []
    all_dates = []
    in_stock_candidates = []
    changes_count = 0
    for offer in offers:
        pid = str(offer["product_id"])
        market = offer["market"]
        raw_points = sorted(
            history_by_product.get(pid, ()), key=lambda pt: pt["recorded_date"]
        )
        point_dates = [pt["recorded_date"] for pt in raw_points]
        all_dates.extend(point_dates)
        series_prices = []
        for pt in raw_points:
            if pt["in_stock"] and pt["price"] is not None:
                series_prices.append(pt["price"])
                in_stock_candidates.append((pt["price"], pt["recorded_date"], market))

        if (
            normalized_days is not None
            and window_start is not None
            and any(d < window_start for d in point_dates)
        ):
            changes_count += sum(1 for d in point_dates if d >= window_start)
        else:
            changes_count += max(0, len(point_dates) - 1)

        series.append(
            {
                "product_id": pid,
                "market": market,
                "name": offer["name"],
                "current_price": offer["price"],
                "current_regular_price": offer["regular_price"],
                "in_stock": offer["in_stock"],
                "min_price": min(series_prices) if series_prices else None,
                "max_price": max(series_prices) if series_prices else None,
                "points": [
                    {
                        "date": pt["recorded_date"].isoformat(),
                        "price": pt["price"],
                        "regular_price": pt["regular_price"],
                        "in_stock": pt["in_stock"],
                    }
                    for pt in raw_points
                ],
            }
        )

    first_date, last_date = (
        (min(all_dates), max(all_dates)) if all_dates else (None, None)
    )
    if normalized_days is None:
        window_start = first_date
    min_p, min_d, min_m = (
        min(in_stock_candidates, key=lambda x: (x[0], x[1], x[2] or ""))
        if in_stock_candidates
        else (None, None, None)
    )
    max_p, max_d, max_m = (
        min(in_stock_candidates, key=lambda x: (-x[0], x[1], x[2] or ""))
        if in_stock_candidates
        else (None, None, None)
    )

    return {
        "group_id": group_id_str,
        "days": normalized_days,
        "window_start": window_start.isoformat() if window_start is not None else None,
        "window_end": window_end.isoformat(),
        "summary": {
            "min_price": min_p,
            "min_price_market": min_m,
            "min_price_date": min_d.isoformat() if min_d is not None else None,
            "max_price": max_p,
            "max_price_market": max_m,
            "max_price_date": max_d.isoformat() if max_d is not None else None,
            "first_date": first_date.isoformat() if first_date is not None else None,
            "last_date": last_date.isoformat() if last_date is not None else None,
            "changes_count": changes_count,
        },
        "series": series,
    }
