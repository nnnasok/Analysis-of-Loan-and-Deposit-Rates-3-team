CREATE SCHEMA rates_v2;
SET LOCAL search_path = rates_v2, pg_catalog;

CREATE TABLE banks (bank_id bigint PRIMARY KEY, name text);
CREATE TABLE regions (region_id integer PRIMARY KEY, name text);
CREATE TABLE products (
    product_key text PRIMARY KEY,
    kind text NOT NULL CHECK (kind IN ('credits','deposits')),
    source_id text NOT NULL,
    UNIQUE (kind, source_id)
);
CREATE TABLE product_versions (
    version_key text PRIMARY KEY,
    product_key text NOT NULL REFERENCES products,
    bank_id bigint REFERENCES banks,
    name text, url text, currency text,
    rate_min numeric, rate_max numeric, amount_min numeric, amount_max numeric,
    term_min numeric, term_max numeric, full_rate_min numeric, full_rate_max numeric,
    effective_rate numeric,
    UNIQUE (product_key, version_key)
);
CREATE TABLE product_region_history (
    product_key text NOT NULL,
    region_id integer NOT NULL REFERENCES regions,
    version_key text NOT NULL,
    valid_from date NOT NULL,
    valid_to date CHECK (valid_to > valid_from),
    PRIMARY KEY (product_key, region_id, valid_from),
    FOREIGN KEY (product_key, version_key) REFERENCES product_versions(product_key, version_key)
);
CREATE UNIQUE INDEX one_open_period ON product_region_history(product_key, region_id)
    WHERE valid_to IS NULL;
CREATE TABLE etl_runs (
    day date PRIMARY KEY, checksum text NOT NULL, input_rows integer NOT NULL,
    accepted integer NOT NULL, opened integer NOT NULL, closed integer NOT NULL,
    rejects jsonb NOT NULL, loaded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE etl_coverage (
    day date REFERENCES etl_runs, kind text NOT NULL,
    region_id integer REFERENCES regions, complete boolean NOT NULL,
    PRIMARY KEY (day, kind, region_id)
);

CREATE VIEW periods AS
SELECT p.kind, p.source_id, h.product_key, h.region_id, r.name AS city,
       h.version_key, v.bank_id, b.name AS bank_name, v.name, v.url, v.currency,
       v.rate_min, v.rate_max, v.amount_min, v.amount_max, v.term_min, v.term_max,
       v.full_rate_min, v.full_rate_max, v.effective_rate, h.valid_from, h.valid_to
FROM product_region_history h JOIN products p USING(product_key)
JOIN product_versions v USING(product_key, version_key)
JOIN regions r USING(region_id) LEFT JOIN banks b ON b.bank_id=v.bank_id;

CREATE FUNCTION rates_at(as_of date) RETURNS SETOF rates_v2.periods
LANGUAGE sql STABLE AS $$
    SELECT p.* FROM rates_v2.periods p
    JOIN rates_v2.etl_coverage c ON c.day=as_of AND c.kind=p.kind AND c.region_id=p.region_id
    WHERE c.complete AND p.valid_from<=as_of AND (p.valid_to IS NULL OR p.valid_to>as_of)
$$;
CREATE VIEW current_credits AS
SELECT * FROM rates_v2.rates_at((SELECT max(day) FROM etl_runs)) WHERE kind='credits';
CREATE VIEW current_deposits AS
SELECT * FROM rates_v2.rates_at((SELECT max(day) FROM etl_runs)) WHERE kind='deposits';
