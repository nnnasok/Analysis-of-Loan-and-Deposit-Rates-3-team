"""Transactional PostgreSQL loader. Only rates_v2 is writable here."""
import csv
import io
import json
import os
from pathlib import Path

from sqlalchemy import create_engine
from sqlalchemy.pool import NullPool

SCHEMA = Path(__file__).with_name("schema.sql").read_text()
MERGE = Path(__file__).with_name("merge.sql").read_text()
STAGING = """
CREATE TEMP TABLE cities (LIKE rates_v2.regions) ON COMMIT DROP;
CREATE TEMP TABLE lenders (LIKE rates_v2.banks) ON COMMIT DROP;
CREATE TEMP TABLE terms (LIKE rates_v2.product_versions) ON COMMIT DROP;
CREATE TEMP TABLE offers (product_key text, region_id int, version_key text,
                          PRIMARY KEY(product_key,region_id)) ON COMMIT DROP;
CREATE TEMP TABLE scope (kind text, region_id int, complete boolean) ON COMMIT DROP;
"""
LOCK = "SELECT pg_advisory_xact_lock(923876541)"


def connect():
    url = os.environ["DATABASE_URL"].replace("postgres://", "postgresql://", 1)
    engine = create_engine(url, poolclass=NullPool, connect_args={"connect_timeout": 20})
    return engine.raw_connection()


def copy(cur, table, rows):
    data = io.StringIO(newline="")
    csv.writer(data, lineterminator="\r\n").writerows(rows)
    data.seek(0)
    cur.copy_expert(f"COPY pg_temp.{table} FROM STDIN WITH (FORMAT csv)", data)


def prepare(conn):
    with conn.cursor() as cur:
        cur.execute(LOCK)
        cur.execute("SELECT to_regnamespace('rates_v2')")
        if cur.fetchone()[0] is None:
            cur.execute(SCHEMA)
        cur.execute("SELECT day,checksum FROM rates_v2.etl_runs")
        return dict(cur.fetchall())


def apply_day(conn, snap):
    with conn.cursor() as cur:
        cur.execute(LOCK)
        cur.execute("SELECT checksum FROM rates_v2.etl_runs WHERE day=%s", (snap.day,))
        existing = cur.fetchone()
        if existing:
            if existing[0] != snap.checksum:
                raise ValueError(f"changed snapshot {snap.day}, rebuild in a clean schema")
            return 0, 0
        cur.execute("SELECT max(day) FROM rates_v2.etl_runs")
        latest = cur.fetchone()[0]
        if latest and snap.day < latest:
            raise ValueError(f"out-of-order date {snap.day}, rebuild in a clean schema")
        cur.execute(STAGING)
        copy(cur, "cities", snap.regions.items())
        copy(cur, "lenders", snap.banks.items())
        copy(cur, "terms", snap.versions.values())
        copy(cur, "offers", ((*k, v) for k, v in snap.links.items()))
        copy(cur, "scope", ((*k, v) for k, v in snap.coverage.items()))
        cur.execute(MERGE, dict(day=snap.day, checksum=snap.checksum, rows=snap.rows,
                                accepted=len(snap.links), errors=json.dumps(snap.errors)))
        counts = cur.fetchone()
        cur.execute("""
            SELECT count(*) FROM pg_temp.offers o
            JOIN rates_v2.product_region_history h USING(product_key,region_id,version_key)
            WHERE h.valid_to IS NULL
        """)
        if cur.fetchone()[0] != len(snap.links):
            raise ValueError("loaded keys differ from snapshot")
        return counts


def transaction(conn, func, *args):
    try:
        result = func(conn, *args)
        conn.commit()
        return result
    except Exception:
        conn.rollback()
        raise
