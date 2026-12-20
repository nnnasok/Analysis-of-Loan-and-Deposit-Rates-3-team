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
    for key, version in snap.versions.items():
        _, product, bank, name, url, currency, low, high, minimum, maximum, start, end, *extra = version
        require(name and url and currency == "RUB", f"{product}: missing name, URL or unexpected currency")
        require(low and high and minimum and start, f"{product}: missing rate, amount or term")
        for left, right in ((low, high), (minimum, maximum), (start, end)):
            require(Decimal(left) >= 0 and (right is None or Decimal(right) >= Decimal(left)),
                    f"{product}: invalid interval")
    if previous:
        for segment, old in by_city(previous).items():
            if segment not in current:
                continue  # No CSV means no UPDATE of that city.
            retained = len(old & current[segment])
            require(retained >= MIN_RETENTION * len(old),
                    f"{segment}: retained {retained}/{len(old)} products, possible incomplete catalog")
    return current
