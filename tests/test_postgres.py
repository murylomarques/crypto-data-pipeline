import json
import os
import tempfile
import unittest
from pathlib import Path

from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import DBAPIError

from warehouse.load_raw_to_postgres import load_raw_file_to_postgres


DATABASE_URL = os.getenv("TEST_DATABASE_URL")


@unittest.skipUnless(DATABASE_URL, "Set TEST_DATABASE_URL for the dedicated crypto_test database")
class PostgresLoadTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if make_url(DATABASE_URL).database != "crypto_test":
            raise ValueError("Integration tests require a dedicated database named crypto_test.")
        cls.engine = create_engine(DATABASE_URL)
        ddl = Path(__file__).parents[1] / "warehouse/sql/01_init_schemas.sql"
        with cls.engine.begin() as connection:
            connection.execute(text(ddl.read_text(encoding="utf-8-sig")))

    @classmethod
    def tearDownClass(cls):
        cls.engine.dispose()

    def setUp(self):
        with self.engine.begin() as connection:
            connection.execute(text("TRUNCATE raw.crypto_market"))
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "snapshot.json"

    def write(self, records, timestamp="2026-12-13T10:00:00+00:00"):
        self.path.write_text(json.dumps({
            "metadata": {"ingested_at_utc": timestamp, "record_count": len(records)},
            "data": records,
        }), encoding="utf-8")
        return self.path

    def count(self):
        with self.engine.connect() as connection:
            return connection.execute(text("SELECT COUNT(*) FROM raw.crypto_market")).scalar_one()

    def test_reloading_same_snapshot_does_not_duplicate_business_rows(self):
        path = self.write([{"id": "bitcoin", "current_price": 100}, {"id": "ethereum", "current_price": 50}])
        self.assertEqual(load_raw_file_to_postgres(path, DATABASE_URL), 2)
        self.assertEqual(load_raw_file_to_postgres(path, DATABASE_URL), 2)
        self.assertEqual(self.count(), 2)

    def test_new_snapshot_preserves_history(self):
        path = self.write([{"id": "bitcoin", "current_price": 100}])
        load_raw_file_to_postgres(path, DATABASE_URL)
        path = self.write([{"id": "bitcoin", "current_price": 101}], "2026-12-13T11:00:00+00:00")
        load_raw_file_to_postgres(path, DATABASE_URL)
        self.assertEqual(self.count(), 2)

    def test_database_failure_rolls_back_whole_batch(self):
        path = self.write([{"id": "baseline", "current_price": 10}])
        load_raw_file_to_postgres(path, DATABASE_URL)
        path = self.write([{"id": "bitcoin", "current_price": 100}, {"id": "ethereum", "current_price": "invalid-number"}])
        with self.assertRaises(DBAPIError):
            load_raw_file_to_postgres(path, DATABASE_URL)
        self.assertEqual(self.count(), 1)
        with self.engine.connect() as connection:
            self.assertEqual(connection.execute(text("SELECT coin_id FROM raw.crypto_market")).scalar_one(), "baseline")


if __name__ == "__main__":
    unittest.main()
