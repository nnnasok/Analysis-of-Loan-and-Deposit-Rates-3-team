import argparse
import sys
from datetime import date
from time import monotonic

import psycopg2
from dotenv import load_dotenv
from sqlalchemy.exc import DBAPIError


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", nargs="?", default="daily",
                        choices=("daily", "collect", "probe", "load", "pending", "rebuild", "audit"))
    parser.add_argument("--date", type=date.fromisoformat)
    args = parser.parse_args()
    if (args.mode == "load") != (args.date is not None):
        parser.error("--date YYYY-MM-DD is required for load and only valid with load")
    load_dotenv()
    from etl.transform_all import audit, load

    start = monotonic()
    if args.mode == "audit":
        audit()
        return
    if args.mode in ("collect", "daily", "probe"):
        from etl.load import collect
        collect(probe=args.mode == "probe")
        print(f"Collection and validation took {monotonic()-start:.2f}s")
        if args.mode != "daily":
            return
    load(args.mode, args.date)
    print(f"Total time {monotonic()-start:.2f}s")


if __name__ == "__main__":
    try:
        main()
    except ValueError as exc:
        from etl.load import report
        report(f"Ошибка проверки данных — {exc}")
        sys.exit(1)
    except (psycopg2.Error, DBAPIError) as exc:
        error = getattr(exc, "orig", exc)
        diag = getattr(error, "diag", None)
        reason = getattr(diag, "message_primary", None) or "check database connection"
        sys.exit(f"{type(error).__name__} SQLSTATE={getattr(error, 'pgcode', None)} {reason}")
