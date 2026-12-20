-- Один SELECT. Выполнить в SQL Editor старого проекта на ветке, куда пишет ETL.
-- Повторная пара в истории допустима. Проверяем повторы среди актуальных связей.
-- last_start — дата из данных ETL, она не доказывает время последнего COMMIT.
WITH links AS (
    SELECT 'credit_regions' AS table_name, l.offer_uid, l.region_id,
           l.is_actual, l.start_time, p.offer_uid IS NULL AS missing_product,
           r.region_id IS NULL AS missing_region
    FROM public.credit_regions l
    LEFT JOIN public.credit_products p ON p.offer_uid = l.offer_uid
    LEFT JOIN public.regions r ON r.region_id = l.region_id
    UNION ALL
    SELECT 'deposit_regions', l.offer_uid, l.region_id,
           l.is_actual, l.start_time, p.offer_uid IS NULL, r.region_id IS NULL
    FROM public.deposit_regions l
    LEFT JOIN public.deposit_products p ON p.offer_uid = l.offer_uid
    LEFT JOIN public.regions r ON r.region_id = l.region_id
), stats AS (
    SELECT 'banks' AS table_name, count(*) AS total, NULL::bigint AS active,
           NULL::timestamp AS last_start, NULL::bigint AS extra_active_pairs,
           NULL::bigint AS missing_product, NULL::bigint AS missing_region
    FROM public.banks
    UNION ALL
    SELECT 'regions', count(*), count(*) FILTER (WHERE is_actual),
           max(start_time), NULL, NULL, NULL FROM public.regions
    UNION ALL
    SELECT 'credit_products', count(*), count(*) FILTER (WHERE is_actual),
           max(start_time), NULL, NULL, NULL FROM public.credit_products
    UNION ALL
    SELECT 'deposit_products', count(*), count(*) FILTER (WHERE is_actual),
           max(start_time), NULL, NULL, NULL FROM public.deposit_products
    UNION ALL
    SELECT t.name, count(l.table_name), count(*) FILTER (WHERE l.is_actual),
           max(l.start_time), count(*) FILTER (WHERE l.is_actual)
             - count(DISTINCT (l.offer_uid, l.region_id)) FILTER (WHERE l.is_actual),
           count(*) FILTER (WHERE l.missing_product), count(*) FILTER (WHERE l.missing_region)
    FROM (VALUES ('credit_regions'), ('deposit_regions')) AS t(name)
    LEFT JOIN links l ON l.table_name = t.name
    GROUP BY t.name
)
SELECT s.*, pg_size_pretty(pg_total_relation_size(c.oid)) AS disk_size,
       (SELECT string_agg(pg_get_constraintdef(k.oid), ' / ' ORDER BY k.conname)
        FROM pg_catalog.pg_constraint k WHERE k.conrelid = c.oid
        AND k.contype IN ('p', 'f', 'u')) AS keys
FROM stats s
JOIN pg_catalog.pg_class c ON c.relname = s.table_name
WHERE c.relnamespace = 'public'::regnamespace
ORDER BY s.table_name;
