"""Replay and normal daily loading use exactly the same transformations."""
from contextlib import closing
from time import monotonic

from etl import db_writer as db
from etl.transform import archive, snapshot
from etl.quality import validate


def load(mode, target=None):
    files = archive()
    if not files or (target is not None and target not in files):
        raise ValueError(f"no archived files for {target or 'any day'}")
    with closing(db.connect()) as conn:
        done = db.transaction(conn, db.prepare)
        days = [d for d in files if target is None or d <= target]
        if not done and mode != "rebuild" and len(days) > 1:
            raise ValueError("empty rates_v2, run rebuild first")
        processed = 0
        previous = None
        for day in days:
            if day in done and day != target:
                previous = day
                continue
            start = monotonic()
            snap = snapshot(day, files[day])
            if mode != "rebuild" and day not in done:
                baseline = snapshot(previous, files[previous]) if previous else None
                validate(snap, baseline)
            previous = day
            parsed = monotonic()
            opened, closed_count = db.transaction(conn, db.apply_day, snap)
            processed += 1
            print(f"{day} input={snap.rows} accepted={len(snap.links)} "
                  f"rejected={len(snap.errors)} opened={opened} closed={closed_count} "
                  f"transform={parsed-start:.2f}s db={monotonic()-parsed:.2f}s")
            if snap.errors:
                print(f"[WARN] See rates_v2.etl_runs.rejects for {day}: {snap.errors[:3]}")
        print(f"Checked {processed} snapshots, {len(days)-processed} already loaded")


def audit():
    with closing(db.connect()) as conn, conn.cursor() as cur:
        cur.execute("SET TRANSACTION READ ONLY")
        cur.execute("""
            WITH spans AS (
                SELECT valid_from,
                       lag(coalesce(valid_to,'infinity'::date)) OVER (
                           PARTITION BY product_key,region_id ORDER BY valid_from
                       ) prev_end
                FROM rates_v2.product_region_history
            )
            SELECT min(day),max(day),count(*),sum(input_rows),sum(accepted),
                sum(jsonb_array_length(rejects)),
                (SELECT count(*) FROM rates_v2.current_credits),
                (SELECT count(*) FROM rates_v2.current_deposits),
                (SELECT count(*) FROM spans WHERE prev_end>valid_from)
            FROM rates_v2.etl_runs
        """)
        row = cur.fetchone()
        print(dict(zip(("first", "last", "days", "input", "accepted", "rejects",
                        "credits", "deposits", "overlaps"), row)))
        if not row[2] or row[-1]:
            raise ValueError("empty history or overlapping periods")
