"""One dated snapshot. No implicit reads of yesterday's files."""
import csv
import hashlib
import io
import json
import re
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal, InvalidOperation
from functools import lru_cache
from pathlib import Path

ROOT = Path("storage/data_raw")
KINDS = ("credits", "deposits")
DATE = re.compile(r"(\d{4}-\d\d-\d\d)\.csv$")
DEPOSIT = re.compile(r"/deposit/(\d+)/?(?:[?#].*)?$")
FIELDS = {
    "credits": "productUid partner_id partner_name productName url meta_currency meta_rateMin meta_rateMax meta_amountMin meta_amountMax meta_termMin meta_termMax meta_fullCreditRateMin meta_fullCreditRateMax".split(),
    "deposits": "product_url bank_id bank_name product_name product_url currency rate_min rate_max amount_from amount_to period_from period_to efficient_rate".split(),
}


def archive(root=ROOT):
    days = defaultdict(list)
    for kind in (*KINDS, "regions"):
        for path in (root / kind).rglob("*.csv"):
            match = DATE.search(path.name)
            if match:
                days[date.fromisoformat(match[1])].append(path)
    return dict(sorted(days.items()))


def number(value):
    if not value or value.lower() in ("nan", "nat", "none", "null"):
        return None
    v = Decimal(value.replace(",", "."))
    if not v.is_finite():
        raise ValueError("non-finite value")
    return format(v.normalize(), "f")


def integer(value):
    v = number(value)
    return int(v) if v is not None else None


@lru_cache(maxsize=32768)
def normalize(kind, values):
    source, bank, bank_name, name, url, currency, *amounts = values
    if kind == "deposits":
        match = DEPOSIT.search(source)
        if not match:
            raise ValueError("invalid deposit URL")
        source = match[1]
    if not source.isdecimal():
        raise ValueError("missing product UID")
    bank_id = integer(bank)
    product = f"{kind}/{source}"
    terms = [number(v) for v in amounts]
    low, high = terms[:2]
    if low is None and high is None:
        raise ValueError("no rates")
    if low and high and Decimal(low) > Decimal(high):
        raise ValueError("inverted rates")
    if kind == "credits":
        terms.append(None)
    else:
        terms[6:6] = [None, None]
    version = (product, bank_id, name, url, currency, *terms)
    digest = hashlib.sha256(json.dumps(version, ensure_ascii=False).encode()).hexdigest()
    return product, bank_id, bank_name, (digest, *version)


@dataclass
class Snapshot:
    day: date
    regions: dict = field(default_factory=dict)
    banks: dict = field(default_factory=dict)
    versions: dict = field(default_factory=dict)
    links: dict = field(default_factory=dict)
    coverage: dict = field(default_factory=dict)
    errors: list = field(default_factory=list)
    rows: int = 0
    checksum: str = ""


def snapshot(day, paths):
    snap = Snapshot(day)
    checksum = hashlib.sha256()
    conflicts = set()
    for path in sorted(paths):
        data = path.read_bytes()
        checksum.update(str(path.relative_to(path.parents[1])).encode())
        checksum.update(hashlib.sha256(data).digest())
        rows = csv.DictReader(io.StringIO(data.decode("utf-8-sig"), newline=""), strict=True)
        if path.parent.name == "regions":
            for row in rows:
                snap.regions[int(row["id"])] = row["name"]
            continue
        kind, city = path.parents[1].name, int(path.parent.name)
        snap.regions.setdefault(city, None)
        segment = (kind, city)
        if segment in snap.coverage:
            raise ValueError(f"duplicate file for {day} {segment}")
        snap.coverage[segment] = True
        before = snap.rows
        for i, row in enumerate(rows, 2):
            snap.rows += 1
            try:
                values = tuple((row.get(k) or "").strip() for k in FIELDS[kind])
                product, bank, title, version = normalize(kind, values)
                key = (product, city)
                if key in conflicts or snap.links.get(key, version[0]) != version[0]:
                    conflicts.add(key)
                    snap.links.pop(key, None)
                    raise ValueError("conflicting terms in same city")
                snap.links[key] = version[0]
                snap.versions[version[0]] = version
                if bank is not None:
                    snap.banks[bank] = title
            except (ValueError, InvalidOperation) as exc:
                snap.coverage[segment] = False
                snap.errors.append([kind, city, i, str(exc)[:140]])
        if snap.rows == before:
            snap.coverage[segment] = False
            snap.errors.append([kind, city, 0, "empty file"])
    snap.checksum = checksum.hexdigest()
    return snap
