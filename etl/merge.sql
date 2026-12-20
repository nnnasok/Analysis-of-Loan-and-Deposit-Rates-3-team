SET LOCAL search_path = rates_v2, pg_catalog;
INSERT INTO regions SELECT * FROM pg_temp.cities
ON CONFLICT (region_id) DO UPDATE SET name=excluded.name
WHERE excluded.name IS NOT NULL AND regions.name IS DISTINCT FROM excluded.name;
INSERT INTO banks SELECT * FROM pg_temp.lenders
ON CONFLICT (bank_id) DO UPDATE SET name=excluded.name
WHERE excluded.name IS NOT NULL AND banks.name IS DISTINCT FROM excluded.name;
INSERT INTO products
SELECT DISTINCT product_key, split_part(product_key,'/',1), split_part(product_key,'/',2)
FROM pg_temp.terms ON CONFLICT DO NOTHING;
INSERT INTO product_versions SELECT * FROM pg_temp.terms ON CONFLICT (version_key) DO NOTHING;

ANALYZE pg_temp.offers;
-- Close missing pairs only when the region has a usable snapshot.
WITH closed AS (
    UPDATE product_region_history h SET valid_to=%(day)s
    FROM pg_temp.scope s
    WHERE h.valid_to IS NULL AND h.region_id=s.region_id
      AND split_part(h.product_key,'/',1)=s.kind
      AND (s.complete OR EXISTS (
          SELECT FROM pg_temp.offers o WHERE o.product_key=h.product_key AND o.region_id=h.region_id))
      AND NOT EXISTS (
          SELECT FROM pg_temp.offers o WHERE o.product_key=h.product_key
            AND o.region_id=h.region_id AND o.version_key=h.version_key)
    RETURNING 1
)
INSERT INTO etl_runs(day,checksum,input_rows,accepted,opened,closed,rejects)
SELECT %(day)s, %(checksum)s, %(rows)s, %(accepted)s, 0, count(*), %(errors)s FROM closed;

INSERT INTO etl_coverage SELECT %(day)s, s.* FROM pg_temp.scope s;
WITH opened AS (
    INSERT INTO product_region_history (product_key,region_id,version_key,valid_from)
    SELECT o.*, %(day)s FROM pg_temp.offers o
    WHERE NOT EXISTS (SELECT FROM product_region_history h
                      WHERE h.valid_to IS NULL AND h.product_key=o.product_key AND h.region_id=o.region_id)
    RETURNING 1
)
UPDATE etl_runs SET opened=(SELECT count(*) FROM opened) WHERE day=%(day)s
RETURNING opened, closed;
