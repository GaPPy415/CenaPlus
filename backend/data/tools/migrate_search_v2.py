"""Apply Search v2 schema upgrade (mk_to_search_latin + enriched grouped_products) to a live DB.

Safe to re-run (idempotent): recreates `grouped_products` and its dependent
`category_stats` materialized view with dual-script search columns and GIN
trigram indexes, then runs ANALYZE.

Usage:
    python -m backend.data.tools.migrate_search_v2
"""

from __future__ import annotations

import time

from backend.data.db_utils import connect_to_db

MIGRATION_SQL = r"""
CREATE OR REPLACE FUNCTION public.mk_to_search_latin(input text) RETURNS text
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT btrim(
        regexp_replace(
            replace(
                regexp_replace(
                    regexp_replace(
                        regexp_replace(
                            replace(replace(replace(replace(replace(replace(replace(replace(
                                translate(
                                    replace(replace(replace(replace(replace(replace(replace(replace(replace(replace(
                                        lower(input),
                                        'љ', 'lj'), 'њ', 'nj'), 'џ', 'dz'), 'ѕ', 'dz'),
                                        'щ', 'st'), 'ю', 'ju'), 'я', 'ja'), 'dž', 'dz'),
                                        'ћ', 'c'), 'ђ', 'g'),
                                    'абвгдежзијклмнопрстуфхцчшѓќйъыэёščćžđǵḱwyq',
                                    'abvgdezzijklmnoprstufhccsgkjaieescczggkvik'
                                ),
                                'x', 'ks'), 'sh', 's'), 'ch', 'c'), 'zh', 'z'),
                                'gj', 'g'), 'dj', 'g'), 'kj', 'k'), 'dž', 'dz'),
                            '(\d)\s*[.,]\s*(\d)', '\1' || chr(1) || '\2', 'g'
                        ),
                        '[^a-z0-9%' || chr(1) || ']', ' ', 'g'
                    ),
                    '\s*%', '%', 'g'
                ),
                chr(1), '.'
            ),
            '\s+', ' ', 'g'
        ),
        ' .'
    );
$$;

CREATE INDEX IF NOT EXISTS idx_manufacturers_search_latin_trgm
    ON public.manufacturers USING gin (
        public.mk_to_search_latin(canonical_name || ' ' || COALESCE(display_name, '')) gin_trgm_ops
    );

CREATE INDEX IF NOT EXISTS idx_manufacturer_aliases_search_latin_trgm
    ON public.manufacturer_aliases USING gin (
        public.mk_to_search_latin(alias) gin_trgm_ops
    );

DROP MATERIALIZED VIEW IF EXISTS public.category_stats;
DROP MATERIALIZED VIEW IF EXISTS public.grouped_products;

CREATE MATERIALIZED VIEW public.grouped_products AS
WITH mfr_aliases AS (
    SELECT manufacturer_id,
           string_agg(alias, ' ' ORDER BY alias) AS aliases_text
    FROM public.manufacturer_aliases
    GROUP BY manufacturer_id
),
base AS (
    SELECT g.id AS group_id,
           g.name AS group_name,
           g.product_name,
           g.main_category,
           g.sub_category,
           g.manufacturer_id,
           m.canonical_name AS manufacturer_name,
           COALESCE(m.display_name, m.canonical_name) AS manufacturer_display_name,
           g.quantity_value,
           g.quantity_unit,
           CASE
               WHEN g.quantity_unit IN ('g', 'kg', 'ml', 'l') THEN 'mass_vol'
               WHEN g.quantity_unit = 'pcs' THEN 'pcs'
           END AS qty_kind,
           CASE
               WHEN g.quantity_unit IN ('kg', 'l') THEN (g.quantity_value * 1000)::numeric(14, 3)
               WHEN g.quantity_unit IN ('g', 'ml', 'pcs') THEN g.quantity_value::numeric(14, 3)
           END AS base_qty,
           lower(concat_ws(
               ' ',
               g.name,
               g.product_name,
               m.canonical_name,
               m.display_name,
               ma.aliases_text,
               g.sub_category,
               left(string_agg(DISTINCT p.name, ' '), 400)
           )) AS search_text,
           public.mk_to_search_latin(COALESCE(g.sub_category, '')) AS sub_category_latin,
           public.mk_to_search_latin(COALESCE(g.name, '')) AS group_name_latin,
           public.mk_to_search_latin(
               concat_ws(' ', m.canonical_name, m.display_name, ma.aliases_text)
           ) AS manufacturer_latin,
           array_agg(DISTINCT p.market) AS markets,
           count(DISTINCT p.market)::int AS market_count,
           min(p.price) AS min_price,
           bool_or(p.regular_price IS NOT NULL) AS on_sale,
           COALESCE(
               array_agg(DISTINCT p.market) FILTER (WHERE p.regular_price IS NOT NULL),
               '{}'::text[]
           ) AS sale_markets,
           max(
               CASE
                   WHEN p.regular_price IS NOT NULL AND p.price IS NOT NULL AND p.regular_price > p.price
                   THEN GREATEST(1, LEAST(99, round((1.0 - p.price::numeric / p.regular_price) * 100)::int))
               END
           ) AS max_discount_pct,
           max(
               CASE
                   WHEN p.regular_price IS NOT NULL AND p.price IS NOT NULL AND p.regular_price > p.price
                   THEN (p.regular_price - p.price)
               END
           ) AS max_discount_amount,
           json_agg(json_build_object(
               'product_id', p.id,
               'name', p.name,
               'price', p.price,
               'regular_price', p.regular_price,
               'market', p.market,
               'in_stock', p.in_stock,
               'image', p.image,
               'link', p.link,
               'singular_price', p.singular_price
           ) ORDER BY p.price) AS products
    FROM public.groups g
    JOIN public.products p ON p.group_id = g.id
    LEFT JOIN public.manufacturers m ON m.id = g.manufacturer_id
    LEFT JOIN mfr_aliases ma ON ma.manufacturer_id = g.manufacturer_id
    WHERE p.in_stock = true
    GROUP BY g.id, m.canonical_name, m.display_name, ma.aliases_text
)
SELECT base.*,
       public.mk_to_search_latin(base.search_text) AS search_latin
FROM base
WITH DATA;

CREATE UNIQUE INDEX idx_grouped_products_group_id
    ON public.grouped_products USING btree (group_id);

CREATE INDEX idx_grouped_products_search_latin_trgm
    ON public.grouped_products USING gin (search_latin gin_trgm_ops);

CREATE INDEX idx_grouped_products_search_text_trgm
    ON public.grouped_products USING gin (search_text gin_trgm_ops);

CREATE INDEX idx_grouped_products_qty
    ON public.grouped_products USING btree (qty_kind, base_qty)
    WHERE base_qty IS NOT NULL;

CREATE INDEX idx_grouped_products_manufacturer_name
    ON public.grouped_products USING btree (manufacturer_id, group_name)
    INCLUDE (main_category, sub_category, markets, on_sale, sale_markets)
    WHERE manufacturer_id IS NOT NULL;

CREATE INDEX idx_grouped_products_category_name
    ON public.grouped_products USING btree (main_category, sub_category, group_name)
    INCLUDE (markets, on_sale, sale_markets);

CREATE INDEX idx_grouped_products_main_category_name
    ON public.grouped_products USING btree (main_category, group_name)
    INCLUDE (sub_category, markets, on_sale, sale_markets);

CREATE MATERIALIZED VIEW public.category_stats AS
WITH sub_counts AS (
    SELECT main_category,
           sub_category,
           count(*)::int AS count
    FROM public.grouped_products
    WHERE main_category IS NOT NULL AND sub_category IS NOT NULL
    GROUP BY main_category, sub_category
)
SELECT main_category,
       sum(count)::int AS total,
       jsonb_agg(
           jsonb_build_object(
               'sub_category', sub_category,
               'count', count
           )
           ORDER BY sub_category ASC
       ) AS subcategories
FROM sub_counts
GROUP BY main_category
WITH DATA;

CREATE UNIQUE INDEX idx_category_stats_main_category
    ON public.category_stats USING btree (main_category);

ANALYZE public.manufacturers;
ANALYZE public.manufacturer_aliases;
ANALYZE public.grouped_products;
ANALYZE public.category_stats;
"""


def migrate() -> None:
    t0 = time.perf_counter()
    conn = connect_to_db()
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute(MIGRATION_SQL)
            cur.execute("SELECT count(*) FROM public.grouped_products")
            gp_count = cur.fetchone()[0]
        print(f"Search v2 migration complete in {time.perf_counter() - t0:.2f}s ({gp_count} grouped_products).")
    finally:
        conn.close()


if __name__ == "__main__":
    migrate()
