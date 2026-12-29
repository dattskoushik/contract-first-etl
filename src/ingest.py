"""Streaming contract-first ingestion CLI.

Reads a raw NDJSON partition line by line via Python generators, validates each
record with Pydantic v2 strict mode, routes invalid records to date-partitioned
JSONL quarantine with exact error reasons, and atomically writes valid records
to Hive-partitioned Parquet staging.
"""

from __future__ import annotations

import argparse
import json
import os
import re
from collections.abc import Iterator
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Literal

import pyarrow as pa
import pyarrow.parquet as pq
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
ISO_UTC_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|\+00:00)$")

PARQUET_SCHEMA = pa.schema(
    [
        pa.field("event_id", pa.string(), nullable=False),
        pa.field("account_id", pa.string(), nullable=False),
        pa.field("event_type", pa.string(), nullable=False),
        pa.field("status", pa.string(), nullable=False),
        pa.field("amount_cents", pa.int64(), nullable=False),
        pa.field("currency", pa.string(), nullable=False),
        pa.field("source_event_date", pa.date32(), nullable=False),
        pa.field("event_ts", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("updated_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)

REQUIRED_FIELDS = (
    "event_id",
    "account_id",
    "event_type",
    "status",
    "amount_cents",
    "currency",
    "event_date",
    "event_ts",
    "updated_at",
)


def _parse_utc_timestamp(value: str) -> datetime:
    if not ISO_UTC_RE.match(value):
        raise ValueError(f"Expected ISO-8601 UTC timestamp, got {value!r}")
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return dt.astimezone(timezone.utc)


class EventRecord(BaseModel):
    """Strict input contract for raw event records."""

    model_config = ConfigDict(strict=True, extra="forbid")

    event_id: str = Field(min_length=1, max_length=64)
    account_id: str = Field(min_length=1, max_length=64)
    event_type: Literal["order_created", "order_paid", "order_refunded", "order_cancelled"]
    status: Literal["pending", "completed", "refunded", "cancelled"]
    amount_cents: int = Field(gt=0)
    currency: Literal["USD", "EUR", "INR"]
    event_date: str
    event_ts: str
    updated_at: str

    @field_validator("event_id", "account_id")
    @classmethod
    def _reject_blank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("Field must not be blank")
        return value

    @field_validator("event_date")
    @classmethod
    def _validate_event_date(cls, value: str) -> str:
        if not DATE_RE.match(value):
            raise ValueError(f"Expected YYYY-MM-DD date, got {value!r}")
        date.fromisoformat(value)
        return value

    @field_validator("event_ts", "updated_at")
    @classmethod
    def _validate_timestamp(cls, value: str) -> str:
        _parse_utc_timestamp(value)
        return value

    @model_validator(mode="after")
    def _validate_ordering(self) -> EventRecord:
        if _parse_utc_timestamp(self.updated_at) < _parse_utc_timestamp(self.event_ts):
            raise ValueError("updated_at must not precede event_ts")
        return self


def iter_raw_lines(raw_path: Path) -> Iterator[tuple[int, str]]:
    """Stream non-empty lines from a raw NDJSON file with 1-based line numbers."""
    with raw_path.open("r", encoding="utf-8") as fh:
        for line_number, raw_line in enumerate(fh, start=1):
            stripped = raw_line.strip()
            if stripped:
                yield line_number, stripped


def iter_validated_lines(
    raw_path: Path,
    partition_date: date,
) -> Iterator[tuple[bool, int, str, dict[str, Any] | list[dict[str, Any]]]]:
    """Validate NDJSON lines lazily, yielding (is_valid, line_no, raw, payload_or_errors)."""
    for line_number, raw_line in iter_raw_lines(raw_path):
        try:
            record = EventRecord.model_validate_json(raw_line)
        except ValidationError as exc:
            reasons = [
                {
                    "loc": [str(part) for part in err["loc"]],
                    "type": err["type"],
                    "msg": err["msg"],
                }
                for err in exc.errors()
            ]
            yield False, line_number, raw_line, reasons
            continue

        record_date = date.fromisoformat(record.event_date)
        if record_date > partition_date:
            reasons = [
                {
                    "loc": ["event_date"],
                    "type": "future_event_date",
                    "msg": (
                        f"event_date {record_date.isoformat()} exceeds "
                        f"batch partition_date {partition_date.isoformat()}"
                    ),
                }
            ]
            yield False, line_number, raw_line, reasons
            continue

        yield True, line_number, raw_line, {
            "event_id": record.event_id,
            "account_id": record.account_id,
            "event_type": record.event_type,
            "status": record.status,
            "amount_cents": record.amount_cents,
            "currency": record.currency,
            "source_event_date": record_date,
            "event_ts": _parse_utc_timestamp(record.event_ts),
            "updated_at": _parse_utc_timestamp(record.updated_at),
        }


def _is_null_or_missing_defect(reasons: list[dict[str, Any]]) -> bool:
    return any(
        err.get("type") in {"missing", "string_type", "int_type", "none_forbidden"}
        and bool(err.get("loc"))
        and err["loc"][0] in REQUIRED_FIELDS
        for err in reasons
    )


def _rows_to_record_batch(rows: list[dict[str, Any]]) -> pa.RecordBatch:
    columns = {
        field.name: pa.array([row[field.name] for row in rows], type=field.type)
        for field in PARQUET_SCHEMA
    }
    return pa.RecordBatch.from_pydict(columns, schema=PARQUET_SCHEMA)


def _atomic_write_json(target_path: Path, payload: dict[str, Any]) -> None:
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.parent / f".{target_path.name}.{os.getpid()}.tmp"
    try:
        with tmp_path.open("w", encoding="utf-8", newline="\n") as fh:
            json.dump(payload, fh, indent=2)
            fh.write("\n")
        os.replace(tmp_path, target_path)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink()
        raise


def ingest_partition(
    partition_date: str,
    raw_dir: Path = Path("data/raw"),
    staged_dir: Path = Path("data/staged"),
    quarantine_dir: Path = Path("data/quarantine"),
    batch_size: int = 10_000,
) -> dict[str, Any]:
    """Stream, validate, quarantine, and atomically stage one raw NDJSON partition."""
    if not DATE_RE.match(partition_date):
        raise ValueError(f"partition_date must be YYYY-MM-DD, got {partition_date!r}")
    batch_date = date.fromisoformat(partition_date)
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")

    raw_path = raw_dir / f"event_date={partition_date}" / "events.jsonl"
    if not raw_path.is_file():
        raise FileNotFoundError(f"Raw partition file not found: {raw_path}")

    staged_part_dir = staged_dir / f"event_date={partition_date}"
    quarantine_part_dir = quarantine_dir / f"event_date={partition_date}"
    staged_part_dir.mkdir(parents=True, exist_ok=True)
    quarantine_part_dir.mkdir(parents=True, exist_ok=True)

    staged_final = staged_part_dir / "part-000.parquet"
    staged_tmp = staged_part_dir / f".part-000.parquet.{os.getpid()}.tmp"
    quarantine_final = quarantine_part_dir / "bad_records.jsonl"
    quarantine_tmp = quarantine_part_dir / f".bad_records.jsonl.{os.getpid()}.tmp"
    manifest_final = quarantine_part_dir / "manifest.json"

    total_rows = 0
    valid_rows = 0
    quarantined_rows = 0
    null_defect_rows = 0
    buffer: list[dict[str, Any]] = []
    writer: pq.ParquetWriter | None = None

    try:
        writer = pq.ParquetWriter(staged_tmp, schema=PARQUET_SCHEMA, compression="snappy")
        with quarantine_tmp.open("w", encoding="utf-8", newline="\n") as q_fh:
            for is_valid, line_number, raw_line, result in iter_validated_lines(
                raw_path, batch_date
            ):
                total_rows += 1
                if is_valid:
                    assert isinstance(result, dict)
                    buffer.append(result)
                    valid_rows += 1
                    if len(buffer) >= batch_size:
                        writer.write_batch(_rows_to_record_batch(buffer))
                        buffer.clear()
                else:
                    assert isinstance(result, list)
                    quarantined_rows += 1
                    if _is_null_or_missing_defect(result):
                        null_defect_rows += 1
                    q_entry = {
                        "line_number": line_number,
                        "partition_date": partition_date,
                        "raw_record": raw_line,
                        "error_reasons": result,
                    }
                    q_fh.write(json.dumps(q_entry, separators=(",", ":")))
                    q_fh.write("\n")

            if buffer:
                writer.write_batch(_rows_to_record_batch(buffer))
                buffer.clear()
        writer.close()
        writer = None

        os.replace(staged_tmp, staged_final)
        os.replace(quarantine_tmp, quarantine_final)
    except Exception:
        if writer is not None:
            writer.close()
        if staged_tmp.exists():
            staged_tmp.unlink()
        if quarantine_tmp.exists():
            quarantine_tmp.unlink()
        raise

    quarantine_rate = (quarantined_rows / total_rows) if total_rows else 0.0
    null_rate = (null_defect_rows / total_rows) if total_rows else 0.0
    manifest = {
        "partition_date": partition_date,
        "total_rows": total_rows,
        "valid_rows": valid_rows,
        "quarantined_rows": quarantined_rows,
        "null_defect_rows": null_defect_rows,
        "quarantine_rate": round(quarantine_rate, 6),
        "null_rate": round(null_rate, 6),
        "staged_file": str(staged_final),
        "quarantine_file": str(quarantine_final),
    }
    _atomic_write_json(manifest_final, manifest)
    return manifest


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Stream-validate raw NDJSON into atomic Parquet staging and JSONL quarantine."
    )
    parser.add_argument(
        "--partition-date",
        required=True,
        help="Target batch partition date in YYYY-MM-DD format.",
    )
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--staged-dir", type=Path, default=Path("data/staged"))
    parser.add_argument("--quarantine-dir", type=Path, default=Path("data/quarantine"))
    parser.add_argument("--batch-size", type=int, default=10_000)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    manifest = ingest_partition(
        partition_date=args.partition_date,
        raw_dir=args.raw_dir,
        staged_dir=args.staged_dir,
        quarantine_dir=args.quarantine_dir,
        batch_size=args.batch_size,
    )
    print(json.dumps(manifest))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
