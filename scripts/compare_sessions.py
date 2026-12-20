"""Compare a small public sample. Output only counts, never session data."""
import asyncio

import aiohttp

from etl.load import cookies, report
from etl.transform import FIELDS, normalize
from parsers.async_credits_parser import credit_ids, credit_details
from parsers.async_deposits_parser import deposits
from parsers.client import Client


async def sample(saved):
    result = {}
    async with aiohttp.ClientSession(cookies=saved) as session:
        client = Client(session)
        for city, slug in [(290, "astrahan~"), (4, "moskva"), (211, "sankt-peterburg")]:
            ids = await credit_ids(client, city)
            credits = await credit_details(client, ids)
            for kind, rows in [("credits", credits.values()), ("deposits", await deposits(client, slug))]:
                for row in rows:
                    values = tuple(str(row[k]).strip() if row.get(k) is not None else "" for k in FIELDS[kind])
                    product, _, _, version = normalize(kind, values)
                    result[city, product] = version[0]
    return result


async def main():
    saved = cookies()
    if not saved:
        report("Сравнение пропущено. Нет сохранённой сессии.")
        return
    fresh = await sample(None)
    existing = await sample(saved)
    common = fresh.keys() & existing.keys()
    changed = sum(fresh[key] != existing[key] for key in common)
    report(f"Проверка трёх городов. Новая сессия — {len(fresh)}, сохранённая — {len(existing)}, "
           f"общих пар — {len(common)}, отличий условий — {changed}.")
    if existing != fresh:
        raise SystemExit("Session results differ. Review before changing cookie policy.")


if __name__ == "__main__":
    asyncio.run(main())
