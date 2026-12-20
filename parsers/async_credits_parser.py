import asyncio

import config as cfg
from parsers.client import pages, require


async def credit_ids(client, region_id):
    def fetch(page):
        return client.get(cfg.CREDITS, dict(cfg.CREDIT_FILTERS, regionId=region_id, page=page))

    ids = []
    async for rows, expected in pages(fetch, credit=True):
        ids.extend(str(row.get("productUid")) for row in rows)
    require(all(uid.isdecimal() for uid in ids), "credit without productUid")
    require(len(set(ids)) == len(ids) == expected, f"inconsistent credit count in {region_id}")
    return ids


async def credit_details(client, ids):
    # The details API accepts only UIDs, no city. Share only within this run.
    ids = sorted(set(ids))

    async def batch(requested):
        data = await client.get(cfg.DETAILS, [("uids[]", uid) for uid in requested])
        items = data.get("items")
        require(isinstance(items, list) and all(isinstance(p, dict) for p in items),
                "invalid credit details")
        require(len(items) == len(requested) and {str(p.get("productUid")) for p in items} == set(requested),
                "missing or unexpected credit details")
        result = {}
        for prod in items:
            partner, meta = prod.get("partner") or {}, prod.get("meta")
            require(isinstance(partner, dict) and isinstance(meta, dict), "invalid credit fields")
            require(prod.get("productType") == "credit" and meta.get("termUnit") == 4,
                    "unexpected product type or credit term unit")
            result[str(prod["productUid"])] = {
                **{k: prod.get(k) for k in ("productId", "productUid", "productType", "productName",
                                           "name", "url", "smallImage", "updatedAt")},
                **{f"partner_{k}": v for k, v in partner.items()},
                **{f"meta_{k}": v for k, v in meta.items()},
            }
        return result

    chunks = await asyncio.gather(*(batch(ids[i:i+cfg.DETAIL_BATCH])
                                    for i in range(0, len(ids), cfg.DETAIL_BATCH)))
    return {uid: row for chunk in chunks for uid, row in chunk.items()}
