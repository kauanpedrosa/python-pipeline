#!/usr/bin/env python3
"""Parse JSON records, validate identifiers and store unique records in SQLite.

Records are identified by their ``id`` field. The first record seen for a
given ``id`` is stored; later records with the same ``id`` are counted as
duplicates and ignored (never updated), which makes re-running the pipeline
over the same input idempotent: the database content does not change.
"""
from __future__ import annotations

import argparse
import json
import re
import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Any

# 2-64 characters total: starts with an ASCII letter or digit, followed by
# ASCII letters, digits, underscores or hyphens.
IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{1,63}$")


def load_records(input_path: Path) -> list[dict[str, Any]]:
    """Load a JSON array or an object containing a ``records`` array.

    Raises:
        OSError: If the file cannot be read.
        json.JSONDecodeError: If the file is not valid JSON.
        ValueError: If the JSON structure is not a list of objects (either
            directly or under a ``records`` key).
    """
    with input_path.open("r", encoding="utf-8") as file:
        payload = json.load(file)
    if isinstance(payload, dict):
        if "records" not in payload:
            raise ValueError(
                "Input object must contain a 'records' array; "
                f"found keys: {sorted(payload)}."
            )
        payload = payload["records"]
    if not isinstance(payload, list):
        raise ValueError("Input must be a JSON array or an object with a 'records' array.")
    for index, item in enumerate(payload):
        if not isinstance(item, dict):
            raise ValueError(f"Record at index {index} must be a JSON object.")
    return payload


def validate_record(record: dict[str, Any]) -> tuple[bool, str]:
    """Check the record's ``id`` against :data:`IDENTIFIER_PATTERN`.

    Only ``id`` is validated; any other fields are accepted as-is and stored
    in the record payload. Returns ``(is_valid, reason)``.
    """
    if "id" not in record:
        return False, "missing id"
    identifier = record["id"]
    if not isinstance(identifier, str):
        return False, "id must be a string"
    if not IDENTIFIER_PATTERN.fullmatch(identifier):
        return False, (
            "id must be 2-64 characters, start with a letter or digit, and "
            "contain only letters, digits, underscores or hyphens"
        )
    return True, "valid"


def create_database(connection: sqlite3.Connection) -> None:
    """Create the ``records`` table if it does not exist yet.

    ``id`` is the primary key, which is what enforces uniqueness. The full
    record is kept as JSON text in ``payload`` and ``created_at`` records
    when the row was first inserted (SQLite ``CURRENT_TIMESTAMP``, in UTC).
    """
    with connection:
        connection.execute(
            """CREATE TABLE IF NOT EXISTS records (
                id TEXT PRIMARY KEY,
                payload TEXT NOT NULL,
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            )"""
        )


def process_records(
    records: list[dict[str, Any]], connection: sqlite3.Connection
) -> dict[str, int]:
    """Validate and insert ``records`` in a single transaction.

    The ``records`` table must already exist (see :func:`create_database`).
    Invalid records are skipped and counted. Valid records whose ``id`` is
    already stored -- whether from earlier in this batch or from a previous
    run -- are counted as duplicates and left untouched, so processing the
    same input twice does not change the database.

    Returns a summary with ``received``, ``inserted``, ``invalid`` and
    ``duplicates`` counts, where
    ``received == inserted + invalid + duplicates``.
    """
    valid_rows: list[tuple[str, str]] = []
    invalid = 0
    for record in records:
        valid, _reason = validate_record(record)
        if not valid:
            invalid += 1
            continue
        # sort_keys keeps the stored payload deterministic for a given record.
        payload = json.dumps(record, ensure_ascii=False, sort_keys=True)
        valid_rows.append((record["id"], payload))

    changes_before = connection.total_changes
    with connection:  # commits on success, rolls back if anything fails
        connection.executemany(
            "INSERT OR IGNORE INTO records (id, payload) VALUES (?, ?)",
            valid_rows,
        )
    inserted = connection.total_changes - changes_before

    return {
        "received": len(records),
        "inserted": inserted,
        "invalid": invalid,
        "duplicates": len(valid_rows) - inserted,
    }


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Validate JSON records and store unique entries in SQLite."
    )
    parser.add_argument("input", type=Path, help="Path to a JSON input file")
    parser.add_argument(
        "--database",
        type=Path,
        default=Path("pipeline.db"),
        help="SQLite database path (default: pipeline.db)",
    )
    args = parser.parse_args()

    try:
        records = load_records(args.input)
        args.database.parent.mkdir(parents=True, exist_ok=True)
        # closing() actually closes the connection; the sqlite3 context
        # manager alone only commits/rolls back the transaction.
        with closing(sqlite3.connect(args.database)) as connection:
            create_database(connection)
            stats = process_records(records, connection)
    except (OSError, json.JSONDecodeError, ValueError, sqlite3.Error) as error:
        parser.exit(1, f"Error: {error}\n")

    print(json.dumps(stats, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
