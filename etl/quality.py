"""Safety checks for new snapshots. Historical imports retain their original coverage."""
from collections import defaultdict
from decimal import Decimal

from config import MIN_RETENTION
from parsers.client import require


def by_city(snap):
    result = defaultdict(set)
    for product, city in snap.links:
        result[product.split("/")[0], city].add(product)
    return result


def validate(snap, previous=None):
    require(snap.links and not snap.errors, f"empty snapshot or {len(snap.errors)} rejected rows")
    require(len(snap.links) == snap.rows, "duplicate city/product pairs")
    current = by_city(snap)
    require(current.keys() == snap.coverage.keys(), "empty city file")
    for version in snap.versions.values():
        _, product, bank, name, url, currency, low, high, minimum, maximum, start, end, *extra = version
        require(name and url and currency == "RUB", f"{product}: missing name, URL or unexpected currency")
        require(low and high and minimum and start, f"{product}: missing rate, amount or term")
        require(Decimal(start) > 0, f"{product}: invalid term")
        if product.startswith("deposits/"):
            require(extra[-1] is not None and Decimal(extra[-1]) >= 0, f"{product}: missing effective rate")
        else:
            require(maximum and end, f"{product}: missing upper bounds")
        for left, right in ((low, high), (minimum, maximum), (start, end)):
            require(Decimal(left) >= 0 and (right is None or Decimal(right) >= Decimal(left)),
                    f"{product}: invalid interval")
    for kind in ("credits/", "deposits/"):
        ids = [v[2] for v in snap.versions.values() if v[1].startswith(kind)]
        if ids:
            require(any(bank is not None for bank in ids), f"{kind} no bank IDs")
    if previous:
        for segment, old in by_city(previous).items():
            if segment not in current:
                continue  # No CSV means no UPDATE of that city.
            retained = len(old & current[segment])
            require(retained >= MIN_RETENTION * len(old),
                    f"{segment}: retained {retained}/{len(old)} products, possible incomplete catalog")
    return current
