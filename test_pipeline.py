import json
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from pipeline import create_database, load_records, process_records, validate_record

PROJECT_DIR = Path(__file__).resolve().parent


class ValidateRecordTests(unittest.TestCase):
    def test_valid_identifiers(self):
        for identifier in ("ab", "user_01", "A-1", "9x", "a" * 64):
            with self.subTest(identifier=identifier):
                self.assertEqual(validate_record({"id": identifier}), (True, "valid"))

    def test_invalid_identifiers(self):
        cases = {
            "bad id": "space is not allowed",
            "invalid id!": "punctuation is not allowed",
            "a": "shorter than 2 characters",
            "a" * 65: "longer than 64 characters",
            "_abc": "must not start with an underscore",
            "-abc": "must not start with a hyphen",
            "usuário_01": "non-ASCII letters are not allowed",
            "": "empty string",
        }
        for identifier, why in cases.items():
            with self.subTest(identifier=identifier, why=why):
                valid, reason = validate_record({"id": identifier})
                self.assertFalse(valid)
                self.assertIn("2-64", reason)

    def test_missing_and_non_string_id(self):
        self.assertEqual(validate_record({}), (False, "missing id"))
        self.assertEqual(validate_record({"name": "Alex"}), (False, "missing id"))
        for identifier in (123, None, True, ["ab"]):
            with self.subTest(identifier=identifier):
                self.assertEqual(
                    validate_record({"id": identifier}),
                    (False, "id must be a string"),
                )

    def test_other_fields_are_not_validated(self):
        record = {"id": "user_01", "anything": [1, {"nested": True}], "n": None}
        self.assertTrue(validate_record(record)[0])


class LoadRecordsTests(unittest.TestCase):
    def write_input(self, directory: str, content: str) -> Path:
        path = Path(directory) / "records.json"
        path.write_text(content, encoding="utf-8")
        return path

    def test_load_json_array(self):
        with tempfile.TemporaryDirectory() as directory:
            path = self.write_input(directory, json.dumps([{"id": "abc"}]))
            self.assertEqual(load_records(path), [{"id": "abc"}])

    def test_load_records_wrapper(self):
        with tempfile.TemporaryDirectory() as directory:
            payload = {"records": [{"id": "abc"}, {"id": "def"}]}
            path = self.write_input(directory, json.dumps(payload))
            self.assertEqual(load_records(path), payload["records"])

    def test_load_empty_array(self):
        with tempfile.TemporaryDirectory() as directory:
            path = self.write_input(directory, "[]")
            self.assertEqual(load_records(path), [])

    def test_rejects_object_without_records_key(self):
        with tempfile.TemporaryDirectory() as directory:
            path = self.write_input(directory, json.dumps({"items": []}))
            with self.assertRaisesRegex(ValueError, "'records' array"):
                load_records(path)

    def test_rejects_non_array_records(self):
        with tempfile.TemporaryDirectory() as directory:
            path = self.write_input(directory, json.dumps({"records": "nope"}))
            with self.assertRaisesRegex(ValueError, "JSON array"):
                load_records(path)

    def test_rejects_non_object_record_with_index(self):
        with tempfile.TemporaryDirectory() as directory:
            path = self.write_input(directory, json.dumps([{"id": "abc"}, 42]))
            with self.assertRaisesRegex(ValueError, "index 1"):
                load_records(path)

    def test_rejects_invalid_json(self):
        with tempfile.TemporaryDirectory() as directory:
            path = self.write_input(directory, "not json")
            with self.assertRaises(json.JSONDecodeError):
                load_records(path)


class ProcessRecordsTests(unittest.TestCase):
    def setUp(self):
        self.connection = sqlite3.connect(":memory:")
        self.addCleanup(self.connection.close)
        create_database(self.connection)

    def stored_rows(self):
        return self.connection.execute(
            "SELECT id, payload, created_at FROM records ORDER BY id"
        ).fetchall()

    def test_processing_and_duplicate_handling(self):
        records = [
            {"id": "item_01", "value": 1},
            {"id": "item_01", "value": 2},
            {"id": "bad id"},
        ]
        stats = process_records(records, self.connection)
        self.assertEqual(
            stats, {"received": 3, "inserted": 1, "invalid": 1, "duplicates": 1}
        )
        self.assertEqual(len(self.stored_rows()), 1)

    def test_first_record_wins_for_duplicate_id(self):
        records = [
            {"id": "user_001", "name": "Alex"},
            {"id": "user_001", "name": "Alex Duplicate"},
        ]
        process_records(records, self.connection)
        rows = self.stored_rows()
        self.assertEqual(len(rows), 1)
        self.assertEqual(json.loads(rows[0][1]), {"id": "user_001", "name": "Alex"})

    def test_reprocessing_same_input_is_idempotent(self):
        records = [
            {"id": "user_001", "name": "Alex"},
            {"id": "user_002", "name": "Sam"},
            {"id": "invalid id!"},
        ]
        first = process_records(records, self.connection)
        rows_after_first = self.stored_rows()

        second = process_records(records, self.connection)

        self.assertEqual(
            first, {"received": 3, "inserted": 2, "invalid": 1, "duplicates": 0}
        )
        self.assertEqual(
            second, {"received": 3, "inserted": 0, "invalid": 1, "duplicates": 2}
        )
        # Same rows, same payloads, same created_at timestamps.
        self.assertEqual(self.stored_rows(), rows_after_first)

    def test_payload_preserves_all_fields_and_unicode(self):
        record = {"id": "user_01", "name": "João", "tags": ["dev", "júnior"]}
        process_records([record], self.connection)
        payload = self.stored_rows()[0][1]
        self.assertEqual(json.loads(payload), record)
        self.assertIn("João", payload)  # stored unescaped (ensure_ascii=False)

    def test_empty_input(self):
        stats = process_records([], self.connection)
        self.assertEqual(
            stats, {"received": 0, "inserted": 0, "invalid": 0, "duplicates": 0}
        )
        self.assertEqual(self.stored_rows(), [])


class CommandLineTests(unittest.TestCase):
    def run_pipeline(self, database: Path) -> subprocess.CompletedProcess:
        return subprocess.run(
            [
                sys.executable,
                str(PROJECT_DIR / "pipeline.py"),
                str(PROJECT_DIR / "sample-data.json"),
                "--database",
                str(database),
            ],
            capture_output=True,
            text=True,
            check=False,
        )

    def test_sample_data_end_to_end_and_rerun(self):
        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "data" / "pipeline.db"

            first = self.run_pipeline(database)
            self.assertEqual(first.returncode, 0, first.stderr)
            self.assertEqual(
                json.loads(first.stdout),
                {"received": 4, "inserted": 2, "invalid": 1, "duplicates": 1},
            )

            second = self.run_pipeline(database)
            self.assertEqual(second.returncode, 0, second.stderr)
            self.assertEqual(
                json.loads(second.stdout),
                {"received": 4, "inserted": 0, "invalid": 1, "duplicates": 3},
            )

    def test_missing_input_file_exits_with_error(self):
        with tempfile.TemporaryDirectory() as directory:
            result = subprocess.run(
                [
                    sys.executable,
                    str(PROJECT_DIR / "pipeline.py"),
                    str(Path(directory) / "does-not-exist.json"),
                    "--database",
                    str(Path(directory) / "pipeline.db"),
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(result.returncode, 1)
            self.assertIn("Error:", result.stderr)


if __name__ == "__main__":
    unittest.main()
