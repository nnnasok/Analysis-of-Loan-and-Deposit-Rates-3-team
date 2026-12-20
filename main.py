import argparse
import sys
from datetime import date
from time import monotonic

import psycopg2
from dotenv import load_dotenv
from sqlalchemy.exc import DBAPIError

from etl import load as raw
from etl.transform import archive, snapshot
from etl.transform_all import audit, load


def collect():
    from etl.extract import collect_new_data

    day = raw.RUN_DATE
    if day in archive(raw.DATA_DIR):
        print(f"Snapshot exists for {day}. Reusing immutable files.")
    else:
        collect_new_data(take_credits=True, take_deposits=True)
    paths = archive(raw.DATA_DIR).get(day, [])
    snap = snapshot(day, paths)
    totals = {k: sum(kind == k and ok for (kind, _), ok in snap.coverage.items())
              for k in ("credits", "deposits")}
    print(f"{day} coverage={totals} rows={snap.rows} rejects={len(snap.errors)}")
    if not snap.links or not any(p.parent.name == "regions" for p in paths):
        raise ValueError("missing region catalog or no products")
    return totals == {"credits": 100, "deposits": 10}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", nargs="?", default="daily",
                        choices=("daily", "collect", "load", "pending", "rebuild", "audit"))
    parser.add_argument("--date", type=date.fromisoformat)
    args = parser.parse_args()
    if (args.mode == "load") != (args.date is not None):
        parser.error("--date YYYY-MM-DD is required for load and only valid with load")
    load_dotenv()
    start = monotonic()
    if args.mode == "audit":
        audit()
        return
    if args.mode in ("collect", "daily"):
        complete = collect()
        print(f"Collection and validation took {monotonic()-start:.2f}s")
        if not complete:
            print("[WARN] Partial snapshot. Unobserved cities will be excluded.")
        if args.mode == "collect":
            return
    load(args.mode, args.date)
    print(f"Total time {monotonic()-start:.2f}s")


if __name__ == "__main__":
    try:
        main()
    except (psycopg2.Error, DBAPIError) as exc:
        error = getattr(exc, "orig", exc)
        diag = getattr(error, "diag", None)
        reason = getattr(diag, "message_primary", None) or "check database connection"
        sys.exit(f"{type(error).__name__} SQLSTATE={getattr(error, 'pgcode', None)} {reason}")
