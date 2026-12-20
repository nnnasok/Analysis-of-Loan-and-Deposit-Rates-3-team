import asyncio
import re

import aiohttp

import config as cfg
from parsers.async_credits_parser import credit_details, credit_ids
from parsers.async_deposits_parser import deposits
from parsers.client import Client, require


async def regions(client, n):
    data = await client.get(cfg.CITIES, {"limit": n})
    rows = data.get("data")
    require(isinstance(rows, list) and len(rows) == n, "incomplete city catalog")
    for r in rows:
        require(isinstance(r, dict) and str(r.get("id")).isdecimal() and r.get("name")
                and re.fullmatch(r"[A-Za-z0-9_~()/-]+", r.get("region_url") or ""), "invalid city")
    require(len({int(r["id"]) for r in rows}) == len({r["region_url"] for r in rows}) == n,
            "duplicate city")
    return rows


async def collect_new_data(cookies=None):
    async with aiohttp.ClientSession(cookies=cookies) as session:
        client = Client(session)
        cities = await regions(client, max(cfg.CREDIT_CITIES, cfg.DEPOSIT_CITIES))
        offers = {}

        async def credits():
            ids = await asyncio.gather(*(credit_ids(client, c["id"]) for c in cities[:cfg.CREDIT_CITIES]))
            products = await credit_details(client, (uid for group in ids for uid in group))
            for city, group in zip(cities, ids):
                offers["credits", int(city["id"])] = [products[uid] for uid in group]

        async def savings(city):
            offers["deposits", int(city["id"])] = await deposits(client, city["region_url"])

        await asyncio.gather(credits(), *(savings(c) for c in cities[:cfg.DEPOSIT_CITIES]))
        return cities, offers, client.stats
