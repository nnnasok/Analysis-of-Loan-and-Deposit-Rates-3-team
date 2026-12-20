from urllib.parse import urljoin

import config as cfg
from etl.transform import DEPOSIT
from parsers.client import pages, require

FIELDS = """bank_id bank_name bank_logo bank_licence product_name rate_min rate_max
amount_from amount_to period_from period_to efficient_rate is_special_offer
is_online_opening_possible is_partial_withdrawal_possible is_replenishment_possible
action_title action_percent action_link""".split()


async def deposits(client, city):
    def fetch(page):
        return client.get(cfg.DEPOSITS.format(city=city),
                          dict(cfg.DEPOSIT_FILTERS, city=city, page=page), "deposits")

    offers = {}
    async for rows, expected in pages(fetch, credit=False):
        for dep in rows:
            url = urljoin(cfg.BASE, dep.get("product_url") or "")
            match = DEPOSIT.search(url)
            require(url.startswith(cfg.BASE + "/") and match, "invalid deposit URL")
            require(match[1] not in offers, f"repeated deposit in {city}")
            rates = dep.get("rates_extremum") or {}
            offers[match[1]] = {
                **{k: dep.get(k) for k in FIELDS},
                "product_url": url,
                "currency": dep.get("currency_code"),
                "capitalization": (dep.get("capitalization") or {}).get("name"),
                "early_termination_method": (dep.get("early_termination_method") or {}).get("name"),
                "rates_min": rates.get("min_rate"),
                "rates_max": rates.get("max_rate"),
            }
    require(len(offers) == expected, f"inconsistent deposit count in {city}")
    return list(offers.values())
