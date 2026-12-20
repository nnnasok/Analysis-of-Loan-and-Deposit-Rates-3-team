import asyncio
import json
import random
from collections import Counter
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from time import monotonic

import aiohttp

import config as cfg


class InvalidResponse(ValueError):
    """Safe to display. Never include response bodies, cookies or request URLs."""


def require(condition, message):
    if not condition:
        raise InvalidResponse(message)


def retry_delay(value):
    if not value:
        return 0
    if value.isdecimal():
        return int(value)
    try:
        return max(0, (parsedate_to_datetime(value) - datetime.now(timezone.utc)).total_seconds())
    except (ValueError, TypeError, OverflowError):
        return 0


class Client:
    def __init__(self, session):
        self.session = session
        self.slots = asyncio.Semaphore(cfg.CONCURRENCY)
        self.stats = Counter()
        self.pause_until = 0

    async def get(self, url, params, kind="credits"):
        headers = {"Accept": "application/json", "X-Requested-With": "XMLHttpRequest",
                   "Referer": f"{cfg.BASE}/products/{kind}/"}
        for attempt in range(cfg.ATTEMPTS):
            try:
                async with self.slots:
                    while self.pause_until > monotonic():
                        await asyncio.sleep(self.pause_until - monotonic())
                    self.stats["requests"] += 1
                    if self.stats["requests"] % 100 == 0:
                        print(f"HTTP requests={self.stats['requests']} retries={self.stats['retries']}",
                              flush=True)
                    async with self.session.get(url, params=params, headers=headers,
                                                allow_redirects=False, timeout=cfg.TIMEOUT) as res:
                        reason = f"HTTP {res.status}"
                        if res.status == 200:
                            payload = await res.json()
                            require(isinstance(payload, dict), "expected JSON object")
                            return payload
                        if res.status not in (408, 429, 500, 502, 503, 504):
                            raise InvalidResponse(reason)
                        delay = retry_delay(res.headers.get("Retry-After"))
                        require(delay <= 120, "Retry-After exceeds two minutes, retry job later")
                        if res.status == 429 or delay:
                            self.pause_until = max(self.pause_until, monotonic() + max(delay, 2**attempt))
            except (aiohttp.ClientError, asyncio.TimeoutError, json.JSONDecodeError, UnicodeError) as exc:
                reason = type(exc).__name__
            if attempt + 1 < cfg.ATTEMPTS:
                self.stats["retries"] += 1
                print(f"Retry {kind} after {reason}, attempt {attempt+1}", flush=True)
                await asyncio.sleep(2**attempt + random.random())
        raise InvalidResponse(f"{reason} after {cfg.ATTEMPTS} attempts")


async def pages(fetch, credit):
    """Both catalogs paginate banks. Check the count of banks AND offers."""
    seen = 0
    for page in range(1, cfg.MAX_PAGES + 1):
        data = await fetch(page)
        if credit:
            data = data.get("payload") or data
            require(isinstance(data, dict), "invalid credit payload")
            meta, groups = data.get("pagination"), data.get("items")
            size, count = "perPage", "itemsCount"
        else:
            meta, groups = data, data.get("grouped_table")
            size, count = "per_page", "items_count"
        require(isinstance(meta, dict) and isinstance(groups, list) and groups,
                f"missing groups or pagination on page {page}")
        require(all(type(meta.get(k)) is int and meta[k] > 0 for k in ("total", size, count)),
                "invalid pagination totals")
        totals = meta["total"], meta[size], meta[count]
        if page == 1:
            expected = totals
        require(totals == expected and meta.get("page") == page, "pagination changed")
        require(len(groups) == min(meta[size], meta["total"] - seen), "incomplete bank page")
        for group in groups:
            require(isinstance(group, dict), "invalid bank group")
            rows = group.get("items" if credit else "deposit_result_rows")
            require(isinstance(rows, list) and rows and all(isinstance(r, dict) for r in rows),
                    "missing offers in group")
            yield rows, meta[count]
        seen += len(groups)
        if seen == meta["total"]:
            return
    raise InvalidResponse("page limit exceeded")
