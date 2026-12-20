import asyncio
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import AsyncMock, patch

import config
from etl.load import publish, write_files
from etl.quality import validate
from etl.transform import archive, snapshot
from parsers.async_credits_parser import credit_details, credit_ids
from parsers.async_deposits_parser import deposits
from parsers.client import Client, InvalidResponse, retry_delay


class Reply:
    headers = {}

    def __init__(self, status):
        self.status = status

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        pass

    async def json(self):
        return {"key": 1}


class Session:
    def __init__(self, *statuses):
        self.statuses = iter(statuses)
        self.calls = 0

    def get(self, *args, **kwargs):
        self.calls += 1
        return Reply(next(self.statuses))


def page(n, *ids):
    return dict(items=[dict(items=[dict(productUid=i) for i in ids])],
                pagination=dict(total=2, perPage=1, page=n, itemsCount=3))


class ParserTests(unittest.IsolatedAsyncioTestCase):
    async def test_retries_and_fatal_status(self):
        with patch("asyncio.sleep", new_callable=AsyncMock):
            client = Client(Session(503, 200))
            self.assertEqual(await client.get("test", {}), {"key": 1})
            self.assertEqual(client.stats["retries"], 1)
            self.assertEqual(retry_delay("15"), 15)
            client = Client(Session(403))
            with self.assertRaisesRegex(InvalidResponse, "403"):
                await client.get("test", {})
            self.assertEqual(client.session.calls, 1)

    async def test_shared_concurrency(self):
        active = peak = 0

        class SlowReply(Reply):
            async def json(self):
                nonlocal active, peak
                active += 1
                peak = max(active, peak)
                await asyncio.sleep(0)
                active -= 1
                return {}

        with patch.object(config, "CONCURRENCY", 2), patch.object(Session, "get", return_value=SlowReply(200)):
            client = Client(Session())
            await asyncio.gather(*(client.get("test", {}, k) for k in ["credits", "deposits"] * 5))
        self.assertEqual(peak, 2)

    async def test_bank_and_item_totals(self):
        mock = AsyncMock()
        mock.get.side_effect = [page(1, 1, 2), page(2, 3)]
        self.assertEqual(await credit_ids(mock, 4), ["1", "2", "3"])
        for bad in [{}, page(1, 3), page(2, 2), page(2, 3, 4)]:
            mock.get.side_effect = [page(1, 1, 2), bad]
            with self.assertRaises(InvalidResponse):
                await credit_ids(mock, 4)

    async def test_unique_uids_and_incomplete_details(self):
        mock = AsyncMock()
        mock.get.return_value = {"items": [dict(productUid=1, productType="credit", meta=dict(termUnit=4))]}
        await credit_details(mock, ["1", "1"])
        self.assertEqual(mock.get.call_args.args[1], [("uids[]", "1")])
        with self.assertRaises(InvalidResponse):
            await credit_details(mock, ["1", "2"])

    async def test_multiple_deposits_and_separate_yields(self):
        mock = AsyncMock()
        rows = [dict(product_url=f"/products/deposits/deposit/{i}/", rate_max=11.7,
                     efficient_rate=11.99, rates_extremum={"max_rate": 15}) for i in (1, 2)]
        mock.get.return_value = dict(page=1, total=1, per_page=10, items_count=2,
                                     grouped_table=[dict(deposit_result_rows=rows)])
        data = await deposits(mock, "city")
        self.assertEqual(len(data), 2)
        self.assertEqual((data[0]["rate_max"], data[0]["efficient_rate"], data[0]["rates_max"]),
                         (11.7, 11.99, 15))
        rows[1] = rows[0]
        with self.assertRaises(InvalidResponse):
            await deposits(mock, "city")


class QualityTests(unittest.TestCase):
    def test_stage_and_mass_disappearance(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cities = [{"id": 1, "name": "city"}]
            offers = [dict(product_url=f"/deposit/{i}/", bank_id=1, product_name="Test",
                           currency="RUB", rate_min=12, rate_max=15, period_from=90,
                           amount_from=1000, efficient_rate=15) for i in range(10)]
            days = [date(2026, 1, i) for i in (1, 2, 3)]
            for d, n in zip(days, [10, 7, 6]):
                write_files(root, d, cities, {("deposits", 1): offers[:n]})
            files = archive(root)
            first, second, third = [snapshot(d, files[d]) for d in days]
            validate(second, first)
            with self.assertRaises(InvalidResponse):
                validate(third, first)
            publish(root, files[days[0]], root / "out")
            with self.assertRaises(FileExistsError):
                publish(root, files[days[0]], root / "out")
