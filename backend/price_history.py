"""Per-market historical price query service for grouped products."""

from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, timedelta

_GROUP_EXISTS_SQL = """
    SELECT 1
    FROM public.groups
    WHERE id = %s
"""

_GROUP_OFFERS_SQL = """
    SELECT id AS product_id,
           market,
           name,
           price,
           regular_price,
           in_stock
    FROM public.products
    WHERE group_id = %s
    ORDER BY in_stock DESC NULLS LAST, price ASC NULLS LAST, market ASC, id ASC
"""

_ALL_TIME_HISTORY_SQL = """
    SELECT product_id,
           recorded_date,
           price,
           regular_price,
           in_stock
    FROM public.product_price_history
    WHERE product_id = ANY(%s::uuid[])
    ORDER BY product_id ASC, recorded_date ASC
"""

_WINDOWED_HISTORY_SQL = """
    WITH in_window AS (
        SELECT product_id,
               recorded_date,
               price,
               regular_price,
               in_stock
        FROM public.product_price_history
        WHERE product_id = ANY(%s::uuid[])
          AND recorded_date >= %s
    ),
    anchors AS (
        SELECT DISTINCT ON (product_id)
               product_id,
               recorded_date,
               price,
               regular_price,
               in_stock
        FROM public.product_price_history
        WHERE product_id = ANY(%s::uuid[])
          AND recorded_date < %s
        ORDER BY product_id, recorded_date DESC
    )
    SELECT product_id,
           recorded_date,
           price,
           regular_price,
           in_stock
    FROM (
        SELECT * FROM anchors
        UNION ALL
        SELECT * FROM in_window
    ) combined
    ORDER BY product_id ASC, recorded_date ASC
"""


def _to_date(value: date | datetime | str) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value))


def get_group_price_history(
    cur,
    *,
    group_id: str,
    days: int | None = 90,
    today: date | None = None,
) -> dict | None:
    """Return per-market change-only price history and summary stats for one product group.

    Window semantics:
    - ``days > 0``: lookback window ``[window_end - days, window_end]`` plus at most one
      carry-forward anchor row per ``product_id`` immediately preceding ``window_start``.
    - ``days is None`` or ``days == 0``: all-time mode (normalized to ``days=None`` in the
      response payload; ``window_start`` is the earliest returned ``recorded_date`` or ``None``).

    Returns ``None`` if ``group_id`` does not exist in ``public.groups``.
    """
    group_id_str = str(group_id)
    cur.execute(_GROUP_EXISTS_SQL, (group_id_str,))
    if not cur.fetchone():
        return None

    normalized_days: int | None = int(days) if (days is not None and days > 0) else None
    window_end: date = today if today is not None else date.today()
    window_start: date | None = (
        window_end - timedelta(days=normalized_days) if normalized_days is not None else None
    )

    cur.execute(_GROUP_OFFERS_SQL, (group_id_str,))
    offers = cur.fetchall()

    product_ids = [str(offer["product_id"]) for offer in offers]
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
            pid = str(row["product_id"])
            history_by_product[pid].append(
                {
                    "recorded_date": _to_date(row["recorded_date"]),
                    "price": row["price"],
                    "regular_price": row["regular_price"],
                    "in_stock": bool(row["in_stock"]),
                }
            )

    series: list[dict] = []
    all_dates: list[date] = []
    in_stock_candidates: list[tuple[int, date, str | None]] = []
    changes_count = 0

    for offer in offers:
        pid = str(offer["product_id"])
        market = offer["market"]
        raw_points = sorted(history_by_product.get(pid, ()), key=lambda pt: pt["recorded_date"])

        series_in_stock_prices: list[int] = []
        points_payload: list[dict] = []
        point_dates: list[date] = []

        for pt in raw_points:
            pt_date = pt["recorded_date"]
            pt_price = pt["price"]
            pt_in_stock = pt["in_stock"]

            point_dates.append(pt_date)
            all_dates.append(pt_date)

            if pt_in_stock and pt_price is not None:
                series_in_stock_prices.append(pt_price)
                in_stock_candidates.append((pt_price, pt_date, market))

            points_payload.append(
                {
                    "date": pt_date.isoformat(),
                    "price": pt_price,
                    "regular_price": pt["regular_price"],
                    "in_stock": pt_in_stock,
                }
            )

        if normalized_days is not None and window_start is not None and any(
            d < window_start for d in point_dates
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
                "min_price": min(series_in_stock_prices) if series_in_stock_prices else None,
                "max_price": max(series_in_stock_prices) if series_in_stock_prices else None,
                "points": points_payload,
            }
        )

    first_date = min(all_dates) if all_dates else None
    last_date = max(all_dates) if all_dates else None

    if normalized_days is None:
        window_start = first_date

    if in_stock_candidates:
        min_price, min_date, min_market = min(
            in_stock_candidates,
            key=lambda item: (item[0], item[1], item[2] or ""),
        )
        max_price, max_date, max_market = min(
            in_stock_candidates,
            key=lambda item: (-item[0], item[1], item[2] or ""),
        )
        summary = {
            "min_price": min_price,
            "min_price_market": min_market,
            "min_price_date": min_date.isoformat(),
            "max_price": max_price,
            "max_price_market": max_market,
            "max_price_date": max_date.isoformat(),
            "first_date": first_date.isoformat() if first_date is not None else None,
            "last_date": last_date.isoformat() if last_date is not None else None,
            "changes_count": changes_count,
        }
    else:
        summary = {
            "min_price": None,
            "min_price_market": None,
            "min_price_date": None,
            "max_price": None,
            "max_price_market": None,
            "max_price_date": None,
            "first_date": first_date.isoformat() if first_date is not None else None,
            "last_date": last_date.isoformat() if last_date is not None else None,
            "changes_count": changes_count,
        }

    return {
        "group_id": group_id_str,
        "days": normalized_days,
        "window_start": window_start.isoformat() if window_start is not None else None,
        "window_end": window_end.isoformat(),
        "summary": summary,
        "series": series,
    }
