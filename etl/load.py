"""Validate a whole Moscow-day snapshot before publishing any of its CSVs."""
import asyncio
import json
import os
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd

import config as cfg
from etl.extract import collect_new_data
from etl.quality import validate
from etl.transform import ROOT, KINDS, archive, snapshot

RUN_DATE = datetime.now(timezone(timedelta(hours=3))).date()


def report(message):
    print(message, flush=True)
    if os.getenv("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as out:
            print(message, file=out)


def summary(snap):
    report(f"### Выгрузка за {snap.day}\n\n| Тип | Городов | Строк | Разных продуктов |\n"
           "|---|---:|---:|---:|")
    for kind in KINDS:
        products = [k for k, _ in snap.links if k.startswith(kind + "/")]
        cities = sum(k == kind for k, _ in snap.coverage)
        report(f"| {kind} | {cities} | {len(products)} | {len(set(products))} |")
    report(f"\nОтклонено строк — {len(snap.errors)}")


def write_files(root, day, cities, offers):
    def save(folder, kind, rows):
        folder.mkdir(parents=True, exist_ok=True)
        pd.DataFrame(rows).to_csv(folder / f"banki_{kind}_dump_{day}.csv",
                                  index=False, encoding="utf-8-sig")

    save(root / "regions", "regions", cities)
    for (kind, city), rows in offers.items():
        save(root / kind / str(city), kind, rows)


def publish(staging, paths, root):
    added = []
    try:
        for path in paths:
            dest = root / path.relative_to(staging)
            dest.parent.mkdir(parents=True, exist_ok=True)
            os.link(path, dest)  # exclusive, same filesystem
            added.append(dest)
    except BaseException:
        for path in added:
            path.unlink()
        raise


def cookies():
    try:
        values = json.loads(os.getenv("COOKIES") or "{}")
    except json.JSONDecodeError:
        raise ValueError("COOKIES must be a JSON object") from None
    if not isinstance(values, dict):
        raise ValueError("COOKIES must be a JSON object")
    return values


def collect(probe=False):
    files = archive(ROOT)
    day = RUN_DATE
    if day in files and not probe:
        report("Данные за сегодня уже сохранены. Повторное скачивание пропущено.")
        summary(snapshot(day, files[day]))
        return
    cities, offers, stats = asyncio.run(collect_new_data(None if probe else cookies()))
    report(f"Запросов — {stats['requests']}, повторов — {stats['retries']}")
    expected = {(kind, int(c["id"])) for kind, n in zip(KINDS, (cfg.CREDIT_CITIES, cfg.DEPOSIT_CITIES))
                for c in cities[:n]}
    if set(offers) != expected:
        raise ValueError("incomplete coverage")
    with tempfile.TemporaryDirectory(dir=ROOT.parent) as tmp:
        staging = Path(tmp)
        write_files(staging, day, cities, offers)
        paths = archive(staging)[day]
        snap = snapshot(day, paths)
        summary(snap)
        last = max((d for d in files if d < day or (probe and d == day)), default=None)
        baseline = snapshot(last, files[last]) if last else None
        validate(snap, baseline)
        if probe:
            if baseline:
                common = snap.links.keys() & baseline.links.keys()
                changed = sum(snap.links[k] != baseline.links[k] for k in common)
                report(f"Совпало пар с архивом за {last} — {len(common)} из {len(baseline.links)}, "
                       f"из них с изменёнными условиями — {changed}")
        else:
            publish(staging, paths, ROOT)
