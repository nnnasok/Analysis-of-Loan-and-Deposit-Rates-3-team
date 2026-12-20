"""Store one immutable daily snapshot, including across midnight in Moscow."""
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd

DATA_DIR = Path("storage/data_raw")
RUN_DATE = datetime.now(timezone(timedelta(hours=3))).date()


def save_to_csv(data, add_dir, filename, self_dir=False):
    if not data:
        print(f"[WARN] No rows for {add_dir}")
        return
    folder = DATA_DIR / add_dir
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{filename}_{'' if self_dir else RUN_DATE}.csv"
    pd.DataFrame(data).to_csv(path, index=False, encoding="utf-8-sig")
    print(f"[OK] Saved {len(data)} rows in {path}")
