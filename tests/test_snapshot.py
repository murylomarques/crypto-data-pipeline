import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import requests

from ingestion.coingecko_ingestion import CoinGeckoConfig, fetch_market_snapshot
from warehouse.load_raw_to_postgres import (
    _find_latest_raw_file,
    _read_snapshot,
    load_raw_file_to_postgres,
)


def payload():
    return {
        "metadata": {"ingested_at_utc": "2026-12-13T10:00:00+00:00", "record_count": 2},
        "data": [
            {"id": "bitcoin", "current_price": 100},
            {"id": "ethereum", "current_price": 50},
        ],
    }


class SnapshotContractTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "snapshot.json"

    def write(self, value):
        self.path.write_text(json.dumps(value), encoding="utf-8")
        return self.path

    def test_valid_snapshot_preserves_ids_and_timestamp(self):
        records, timestamp = _read_snapshot(self.write(payload()))
        self.assertEqual([item["id"] for item in records], ["bitcoin", "ethereum"])
        self.assertEqual(timestamp, "2026-12-13T10:00:00+00:00")

    def test_utc_z_suffix_is_accepted(self):
        value = payload()
        value["metadata"]["ingested_at_utc"] = "2026-12-13T10:00:00Z"
        self.assertEqual(_read_snapshot(self.write(value))[1], "2026-12-13T10:00:00Z")

    def test_malformed_inputs_fail_before_database_connection(self):
        cases = {
            "array root": [],
            "missing data": {"metadata": {}},
            "missing metadata": {"data": [{"id": "bitcoin"}]},
        }
        changes = [
            ("metadata is not an object", "metadata", "wrong"),
            ("empty snapshot", "data", []),
            ("data is not a list", "data", {}),
            ("record is not an object", "data", ["bitcoin", "ethereum"]),
            ("missing id", "data", [{}, {"id": "ethereum"}]),
            ("blank id", "data", [{"id": " "}, {"id": "ethereum"}]),
            ("duplicate id", "data", [{"id": "bitcoin"}, {"id": "bitcoin"}]),
        ]
        for name, key, value in changes:
            item = payload()
            item[key] = value
            cases[name] = item
        for name, timestamp in [
            ("missing timestamp", None),
            ("invalid timestamp", "not-a-date"),
            ("timezone missing", "2026-12-13T10:00:00"),
        ]:
            item = payload()
            item["metadata"]["ingested_at_utc"] = timestamp
            cases[name] = item
        for name, count in [("count mismatch", 3), ("boolean count", True)]:
            item = payload()
            item["metadata"]["record_count"] = count
            cases[name] = item
        for name, item in cases.items():
            with self.subTest(name=name), patch("warehouse.load_raw_to_postgres.create_engine") as connect:
                with self.assertRaises(ValueError):
                    load_raw_file_to_postgres(self.write(item), "unused")
                connect.assert_not_called()

    def test_invalid_json_is_rejected(self):
        self.path.write_text("{truncated", encoding="utf-8")
        with self.assertRaises(ValueError):
            _read_snapshot(self.path)

    def test_latest_file_is_selected_across_date_partitions(self):
        root = Path(self.directory.name)
        base = root / "raw/coingecko/market_snapshot"
        earlier = base / "ingestion_date=2026-12-12/ingestion_hour=23/market_snapshot_20261212T230000Z.json"
        latest = base / "ingestion_date=2026-12-13/ingestion_hour=00/market_snapshot_20261213T000000Z.json"
        for path in [latest, earlier]:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("{}", encoding="utf-8")
        self.assertEqual(_find_latest_raw_file(str(root)), latest)

    def test_missing_snapshot_has_explicit_error(self):
        with self.assertRaises(FileNotFoundError):
            _find_latest_raw_file(self.directory.name)


class ApiContractTests(unittest.TestCase):
    def config(self):
        return CoinGeckoConfig("https://example.invalid", "usd", 50, 1, 7, ".")

    @patch("ingestion.coingecko_ingestion.requests.get")
    def test_timeout_is_propagated(self, get):
        get.side_effect = requests.Timeout("simulated timeout")
        with self.assertRaises(requests.Timeout):
            fetch_market_snapshot(self.config())
        self.assertEqual(get.call_args.kwargs["timeout"], 7)

    @patch("ingestion.coingecko_ingestion.requests.get")
    def test_http_failure_is_not_treated_as_data(self, get):
        get.return_value.raise_for_status.side_effect = requests.HTTPError("simulated 429")
        with self.assertRaises(requests.HTTPError):
            fetch_market_snapshot(self.config())
        get.return_value.json.assert_not_called()

    @patch("ingestion.coingecko_ingestion.requests.get")
    def test_object_response_is_not_accepted_as_list(self, get):
        get.return_value.json.return_value = {"error": "rate limit"}
        with self.assertRaises(ValueError):
            fetch_market_snapshot(self.config())


if __name__ == "__main__":
    unittest.main()
