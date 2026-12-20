import os
import tempfile
import unittest
from datetime import date, timedelta
from pathlib import Path

import psycopg2

from etl import db_writer as db
from etl.transform import archive, snapshot

DAY = date(2026, 1, 1)


class Files(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)

    def deposits(self, city, rows, day=DAY):
        path = self.root / "deposits" / str(city) / f"test__{day}.csv"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("product_url,bank_id,rate_min,rate_max\n" + "".join(
            f"https://www.banki.ru/products/deposits/deposit/{uid}/,1,{rate},{rate}\n"
            for uid, rate in rows), encoding="utf-8-sig")
        return path


class TransformTests(Files):
    def test_one_bank_many_deposits(self):
        self.deposits(1, [(1, 10), (1, "10.0"), (2, 11), (3, "bad")])
        self.deposits(2, [(1, 12)])
        s = snapshot(DAY, archive(self.root)[DAY])
        self.assertEqual((s.rows, len(s.links), len(s.versions), len(s.errors)), (5, 3, 3, 1))
        self.assertFalse(s.coverage["deposits", 1])
        self.assertTrue(s.coverage["deposits", 2])

    def test_conflict_is_not_resolved_by_order(self):
        p = self.deposits(1, [(1, 10), (1, 11), (1, 10)])
        s = snapshot(DAY, [p])
        self.assertFalse(s.links)
        self.assertFalse(s.coverage["deposits", 1])


@unittest.skipUnless(os.getenv("TEST_DATABASE_URL"), "requires empty test database")
class PostgresTests(Files):
    def setUp(self):
        super().setUp()
        self.conn = psycopg2.connect(os.environ["TEST_DATABASE_URL"])
        self.addCleanup(self.conn.close)
        self.cur = self.conn.cursor()
        # The entire test is rolled back on close. Refuse any existing schema.
        self.cur.execute(db.SCHEMA)

    def apply(self, day, files):
        result = db.apply_day(self.conn, snapshot(day, files))
        # apply_day uses temporary tables ON COMMIT DROP in production.
        if result:
            self.cur.execute("DROP TABLE IF EXISTS pg_temp.cities, pg_temp.lenders, "
                             "pg_temp.terms, pg_temp.offers, pg_temp.scope")
        return result

    def scalar(self, sql):
        self.cur.execute(sql)
        return self.cur.fetchone()[0]

    def test_many_products_same_city_bank_and_rate(self):
        items = [(uid, 15) for uid in range(1, 6)]
        self.apply(DAY, [self.deposits(1, items)])
        self.assertEqual(self.scalar("SELECT count(DISTINCT source_id) FROM rates_v2.current_deposits WHERE region_id=1 AND bank_id=1 AND rate_min=15"), 5)

    def test_history(self):
        initial = [self.deposits(1, [(1, 10), (2, 10)]), self.deposits(2, [(1, 11)])]
        self.assertEqual(self.apply(DAY, initial), (3, 0))
        self.assertEqual(self.apply(DAY, initial), (0, 0))
        with self.assertRaises(ValueError):
            self.apply(DAY, initial[:1])
        self.assertEqual(self.apply(DAY+timedelta(days=1), [self.deposits(1, [(1, 12)])]), (1, 2))
        self.assertEqual(self.scalar("SELECT count(*) FROM rates_v2.current_deposits"), 1)
        self.assertEqual(self.scalar("SELECT count(*) FROM rates_v2.rates_at('2026-01-01')"), 3)
        self.assertEqual(self.scalar("SELECT rate_min FROM rates_v2.rates_at('2026-01-02')"), 12)
        self.assertEqual(self.apply(DAY+timedelta(days=3), [
            self.deposits(1, [(1, 12), (2, 10)]), self.deposits(2, [(1, 11)])]), (1, 0))
        self.assertEqual(self.scalar("SELECT count(*) FROM rates_v2.rates_at('2026-01-03')"), 0)
        self.assertEqual(self.scalar("SELECT count(*) FROM rates_v2.product_region_history"), 5)
        self.assertEqual(self.scalar("SELECT count(*) FROM rates_v2.current_deposits"), 3)

    def test_nullable_bank_and_rollback(self):
        path = self.root / "credits/1/day.csv"
        path.parent.mkdir(parents=True)
        path.write_text("productUid,partner_id,meta_rateMin,meta_rateMax\n20116903,NaN,10,20\n")
        self.apply(DAY, [path])
        self.assertEqual(self.scalar("SELECT count(*) FROM rates_v2.current_credits WHERE bank_id IS NULL"), 1)
        self.cur.execute("SAVEPOINT broken")
        broken = snapshot(DAY+timedelta(days=1), [self.deposits(2, [(3, 12)])])
        broken.links["deposits/3", 2] = "missing"
        with self.assertRaises(psycopg2.errors.ForeignKeyViolation):
            db.apply_day(self.conn, broken)
        self.cur.execute("ROLLBACK TO broken")
        self.assertEqual(self.scalar("SELECT count(*) FROM rates_v2.etl_runs"), 1)
        self.assertEqual(self.scalar("SELECT count(*) FROM rates_v2.products"), 1)
