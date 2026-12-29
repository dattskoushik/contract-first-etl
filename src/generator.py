"""Deterministic synthetic NDJSON event generator with injected data anomalies.

Generates Hive-partitioned raw NDJSON files across multiple ``event_date``
partitions with fixed-seed reproducibility (seed 42 by default):
  - 2.0% malformed schema / corrupt JSON rows
  - 1.5% duplicate ``event_id`` rows (mix of exact and newer-timestamp duplicates)
  - Late-arriving updates targeting an earlier ``event_date``
"""

from __future__ import annotations

import argparse
import json
import os
import random
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

DEFAULT_SEED = 42
DEFAULT_DATES = (
    "2026-01-01",
    "2026-01-02",
    "2026-01-03",
    "2026-01-04",
    "2026-01-05",
)
EVENT_TYPES = ("order_created", "order_paid", "order_refunded", "order_cancelled")
EVENT_TYPE_TO_STATUS = {
    "order_created": "pending",
    "order_paid": "completed",
    "order_refunded": "refunded",
    "order_cancelled": "cancelled",
}
CURRENCIES = ("USD", "EUR", "INR")


def _format_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _build_valid_event(
    rng: random.Random,
    partition_date: str,
    seq_idx: int,
) -> dict[str, Any]:
    day = date.fromisoformat(partition_date)
    base_dt = datetime(day.year, day.month, day.day, 0, 0, 0, tzinfo=timezone.utc)
    # Keep event_ts within 00:00:00..22:59:59 so updated_at stays ordered on the same day.
    offset_seconds = rng.randint(0, 82_799)
    event_dt = base_dt + timedelta(seconds=offset_seconds)
    updated_dt = event_dt + timedelta(seconds=rng.randint(0, 120))
    event_type = rng.choice(EVENT_TYPES)
    return {
        "event_id": f"evt-{partition_date.replace('-', '')}-{seq_idx:07d}",
        "account_id": f"acct-{rng.randint(1, 25_000):05d}",
        "event_type": event_type,
        "status": EVENT_TYPE_TO_STATUS[event_type],
        "amount_cents": rng.randint(100, 250_000),
        "currency": rng.choice(CURRENCIES),
        "event_date": partition_date,
        "event_ts": _format_utc(event_dt),
        "updated_at": _format_utc(updated_dt),
    }


def _build_malformed_line(
    rng: random.Random,
    partition_date: str,
    defect_idx: int,
) -> str:
    mode = defect_idx % 8
    if mode == 0:
        return f'{{"event_id": "bad-json-{partition_date}-{defect_idx}", "amount_cents": '

    record = _build_valid_event(rng, partition_date, 9_000_000 + defect_idx)
    if mode == 1:
        del record["event_id"]
    elif mode == 2:
        record["amount_cents"] = -rng.randint(1, 5_000)
    elif mode == 3:
        record["amount_cents"] = str(record["amount_cents"])
    elif mode == 4:
        record["event_type"] = "order_unknown"
    elif mode == 5:
        record["currency"] = "BTC"
    elif mode == 6:
        record["event_ts"] = "not-a-timestamp"
    else:
        record["unexpected_col"] = "schema_drift"
    return json.dumps(record, separators=(",", ":"))


def _build_duplicate_event(
    source_event: dict[str, Any],
    dup_idx: int,
) -> dict[str, Any]:
    clone = dict(source_event)
    if dup_idx % 2 == 1:
        updated_dt = datetime.fromisoformat(
            source_event["updated_at"].replace("Z", "+00:00")
        ) + timedelta(seconds=300)
        clone["status"] = "completed"
        clone["event_type"] = "order_paid"
        clone["amount_cents"] = int(source_event["amount_cents"]) + 100
        clone["updated_at"] = _format_utc(updated_dt)
    return clone


def _build_late_update(
    target_event: dict[str, Any],
    arrival_date: str,
    late_idx: int,
) -> dict[str, Any]:
    day = date.fromisoformat(arrival_date)
    late_updated_dt = datetime(
        day.year, day.month, day.day, 6, 0, 0, tzinfo=timezone.utc
    ) + timedelta(seconds=late_idx)
    updated = dict(target_event)
    updated["event_type"] = "order_refunded"
    updated["status"] = "refunded"
    updated["amount_cents"] = int(target_event["amount_cents"]) + 250
    updated["updated_at"] = _format_utc(late_updated_dt)
    return updated


def _atomic_write_lines(target_path: Path, lines_iter: list[str]) -> None:
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.parent / f".{target_path.name}.{os.getpid()}.tmp"
    try:
        with tmp_path.open("w", encoding="utf-8", newline="\n") as fh:
            for line in lines_iter:
                fh.write(line)
                fh.write("\n")
        os.replace(tmp_path, target_path)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink()
        raise


def generate_dataset(
    output_dir: Path,
    partition_dates: tuple[str, ...] = DEFAULT_DATES,
    rows_per_partition: int = 100_000,
    seed: int = DEFAULT_SEED,
    malformed_rate: float = 0.02,
    duplicate_rate: float = 0.015,
    late_update_rate: float = 0.005,
) -> dict[str, Any]:
    """Generate deterministic partitioned NDJSON batches and return exact counts."""
    if rows_per_partition <= 0:
        raise ValueError("rows_per_partition must be positive")
    if not partition_dates:
        raise ValueError("partition_dates must not be empty")

    rng = random.Random(seed)
    n_malformed = round(rows_per_partition * malformed_rate)
    n_duplicates = round(rows_per_partition * duplicate_rate)
    n_late_per_later = round(rows_per_partition * late_update_rate)
    earliest_date = partition_dates[0]
    late_candidate_pool: list[dict[str, Any]] = []
    max_late_needed = n_late_per_later * max(len(partition_dates) - 1, 0)

    total_stats: dict[str, Any] = {
        "seed": seed,
        "partitions": [],
        "total_rows": 0,
        "total_unique_valid": 0,
        "total_duplicates": 0,
        "total_late_updates": 0,
        "total_malformed": 0,
    }

    for part_idx, part_date in enumerate(partition_dates):
        n_late = 0 if part_idx == 0 else n_late_per_later
        n_unique = rows_per_partition - n_malformed - n_duplicates - n_late
        if n_unique < max(n_duplicates, 1):
            raise ValueError(
                f"Partition {part_date} has insufficient unique rows ({n_unique}) "
                f"for duplicate rate {duplicate_rate}"
            )

        out_path = output_dir / f"event_date={part_date}" / "events.jsonl"
        out_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = out_path.parent / f".{out_path.name}.{os.getpid()}.tmp"

        dup_pool: list[dict[str, Any]] = []
        unique_written = 0
        dup_written = 0
        late_written = 0
        malformed_written = 0

        try:
            with tmp_path.open("w", encoding="utf-8", newline="\n") as fh:
                # Seed the local duplicate pool (and earliest-partition late pool) first.
                seed_count = max(n_duplicates, 1)
                if part_idx == 0:
                    seed_count = min(n_unique, max(seed_count, max_late_needed))
                for seq_idx in range(seed_count):
                    evt = _build_valid_event(rng, part_date, seq_idx)
                    if len(dup_pool) < n_duplicates:
                        dup_pool.append(evt)
                    if part_idx == 0 and len(late_candidate_pool) < max_late_needed:
                        late_candidate_pool.append(evt)
                    fh.write(json.dumps(evt, separators=(",", ":")))
                    fh.write("\n")
                    unique_written += 1

                # Deterministic schedule for remaining anomalies across the batch.
                rem_unique = n_unique - unique_written
                tokens = (
                    ["U"] * rem_unique
                    + ["D"] * n_duplicates
                    + ["L"] * n_late
                    + ["M"] * n_malformed
                )
                rng.shuffle(tokens)

                late_offset = (part_idx - 1) * n_late_per_later
                for token in tokens:
                    if token == "U":
                        evt = _build_valid_event(rng, part_date, unique_written)
                        fh.write(json.dumps(evt, separators=(",", ":")))
                        fh.write("\n")
                        unique_written += 1
                    elif token == "D":
                        dup = _build_duplicate_event(dup_pool[dup_written], dup_written)
                        fh.write(json.dumps(dup, separators=(",", ":")))
                        fh.write("\n")
                        dup_written += 1
                    elif token == "L":
                        target_evt = late_candidate_pool[late_offset + late_written]
                        late_evt = _build_late_update(target_evt, part_date, late_written)
                        fh.write(json.dumps(late_evt, separators=(",", ":")))
                        fh.write("\n")
                        late_written += 1
                    else:
                        fh.write(_build_malformed_line(rng, part_date, malformed_written))
                        fh.write("\n")
                        malformed_written += 1
            os.replace(tmp_path, out_path)
        except Exception:
            if tmp_path.exists():
                tmp_path.unlink()
            raise

        part_total = unique_written + dup_written + late_written + malformed_written
        part_summary = {
            "partition_date": part_date,
            "path": str(out_path),
            "total_rows": part_total,
            "unique_valid": unique_written,
            "duplicates": dup_written,
            "late_updates": late_written,
            "late_target_date": earliest_date if late_written else None,
            "malformed": malformed_written,
        }
        total_stats["partitions"].append(part_summary)
        total_stats["total_rows"] += part_total
        total_stats["total_unique_valid"] += unique_written
        total_stats["total_duplicates"] += dup_written
        total_stats["total_late_updates"] += late_written
        total_stats["total_malformed"] += malformed_written

    return total_stats


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Generate deterministic partitioned raw NDJSON event batches."
    )
    parser.add_argument("--output-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--rows-per-partition", type=int, default=100_000)
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument(
        "--dates",
        type=str,
        default=",".join(DEFAULT_DATES),
        help="Comma-separated YYYY-MM-DD partition dates.",
    )
    parser.add_argument("--malformed-rate", type=float, default=0.02)
    parser.add_argument("--duplicate-rate", type=float, default=0.015)
    parser.add_argument("--late-update-rate", type=float, default=0.005)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    dates = tuple(d.strip() for d in args.dates.split(",") if d.strip())
    summary = generate_dataset(
        output_dir=args.output_dir,
        partition_dates=dates,
        rows_per_partition=args.rows_per_partition,
        seed=args.seed,
        malformed_rate=args.malformed_rate,
        duplicate_rate=args.duplicate_rate,
        late_update_rate=args.late_update_rate,
    )
    print(json.dumps(summary))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
