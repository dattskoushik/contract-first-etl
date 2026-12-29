"""Non-happy-path and idempotency verification tests for contract-first-etl."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
from datetime import date
from pathlib import Path

import duckdb

from src.generator import generate_dataset
from src.ingest import ingest_partition

REPO_ROOT = Path(__file__).resolve().parent.parent
DBT_PROJECT_DIR = REPO_ROOT / "dbt_project"


def _dbt_bin() -> str:
    venv_dbt = REPO_ROOT / ".venv" / "bin" / "dbt"
    if venv_dbt.is_file():
        return str(venv_dbt)
    resolved = shutil.which("dbt")
    if resolved:
        return resolved
    raise RuntimeError("dbt executable not found")


def _run_dbt(
    args: list[str],
    data_dir: Path,
    db_path: Path,
    tmp_path: Path,
    target_ingest_date: str | None = None,
) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env["LAKEHOUSE_DATA_DIR"] = str(data_dir)
    env["LAKEHOUSE_DB_PATH"] = str(db_path)

    cmd = [
        _dbt_bin(),
        *args,
        "--project-dir",
        str(DBT_PROJECT_DIR),
        "--profiles-dir",
        str(DBT_PROJECT_DIR),
        "--target-path",
        str(tmp_path / "dbt_target"),
        "--log-path",
        str(tmp_path / "dbt_logs"),
    ]
    if target_ingest_date:
        cmd.extend(["--vars", json.dumps({"target_ingest_date": target_ingest_date})])

    return subprocess.run(cmd, cwd=REPO_ROOT, env=env, capture_output=True, text=True, check=False)


def _table_snapshot(db_path: Path) -> tuple[int, int, str]:
    """Return (row_count, distinct_event_ids, sha256_hash) of fct_events ordered by event_id."""
    con = duckdb.connect(str(db_path), read_only=True)
    try:
        rows = con.execute(
            """
            select
                event_id,
                account_id,
                event_type,
                status,
                amount_cents,
                currency,
                cast(event_date as varchar),
                cast(ingest_date as varchar),
                cast(event_ts as varchar),
                cast(updated_at as varchar)
            from fct_events
            order by event_id
            """
        ).fetchall()
    finally:
        con.close()

    hasher = hashlib.sha256()
    event_ids: set[str] = set()
    for row in rows:
        event_ids.add(row[0])
        hasher.update(("|".join(str(col) for col in row) + "\n").encode("utf-8"))
    return len(rows), len(event_ids), hasher.hexdigest()


def test_idempotent_three_consecutive_runs(tmp_path: Path) -> None:
    """Ingesting and transforming the same partition 3x yields identical count and SHA-256."""
    data_dir = tmp_path / "data"
    raw_dir = data_dir / "raw"
    staged_dir = data_dir / "staged"
    quarantine_dir = data_dir / "quarantine"
    db_path = data_dir / "lakehouse.duckdb"
    part_date = "2026-01-01"

    gen_stats = generate_dataset(
        output_dir=raw_dir,
        partition_dates=(part_date,),
        rows_per_partition=4_000,
        seed=42,
    )
    assert gen_stats["total_malformed"] == 80

    snapshots: list[tuple[int, int, str]] = []
    for _ in range(3):
        manifest = ingest_partition(part_date, raw_dir, staged_dir, quarantine_dir)
        assert manifest["quarantined_rows"] == 80

        res_stg = _run_dbt(
            ["run", "--select", "stg_events"], data_dir, db_path, tmp_path, part_date
        )
        assert res_stg.returncode == 0, res_stg.stdout + res_stg.stderr

        res_cb = _run_dbt(
            ["test", "--select", "assert_null_rate_circuit_breaker"],
            data_dir,
            db_path,
            tmp_path,
            part_date,
        )
        assert res_cb.returncode == 0, res_cb.stdout + res_cb.stderr

        res_fct = _run_dbt(
            ["run", "--select", "fct_events"], data_dir, db_path, tmp_path, part_date
        )
        assert res_fct.returncode == 0, res_fct.stdout + res_fct.stderr

        snapshots.append(_table_snapshot(db_path))

    assert snapshots[0] == snapshots[1] == snapshots[2]
    row_count, distinct_ids, _ = snapshots[0]
    assert row_count == distinct_ids
    assert row_count == gen_stats["total_unique_valid"]


def test_late_arriving_update_merges_without_duplicates(tmp_path: Path) -> None:
    """Late-arriving update targets an earlier event_date and updates in place with zero dupes."""
    data_dir = tmp_path / "data"
    raw_dir = data_dir / "raw"
    staged_dir = data_dir / "staged"
    quarantine_dir = data_dir / "quarantine"
    db_path = data_dir / "lakehouse.duckdb"

    generate_dataset(
        output_dir=raw_dir,
        partition_dates=("2026-01-01",),
        rows_per_partition=2_000,
        seed=42,
    )
    ingest_partition("2026-01-01", raw_dir, staged_dir, quarantine_dir)
    for args in (
        ["run", "--select", "stg_events"],
        ["test", "--select", "assert_null_rate_circuit_breaker"],
        ["run", "--select", "fct_events"],
    ):
        res = _run_dbt(args, data_dir, db_path, tmp_path, "2026-01-01")
        assert res.returncode == 0, res.stdout + res.stderr

    con = duckdb.connect(str(db_path), read_only=True)
    target = con.execute(
        """
        select event_id, account_id, amount_cents, currency, cast(event_ts as varchar)
        from fct_events
        order by event_id
        limit 1
        """
    ).fetchone()
    con.close()
    assert target is not None
    target_id, account_id, original_amount, currency, _ = target

    # Build partition 2026-01-02 with one explicit late update for target_id on 2026-01-01.
    generate_dataset(
        output_dir=raw_dir,
        partition_dates=("2026-01-02",),
        rows_per_partition=500,
        seed=99,
        late_update_rate=0.0,
    )
    part2_raw = raw_dir / "event_date=2026-01-02" / "events.jsonl"
    late_amount = int(original_amount) + 777
    late_event = {
        "event_id": target_id,
        "account_id": account_id,
        "event_type": "order_refunded",
        "status": "refunded",
        "amount_cents": late_amount,
        "currency": currency,
        "event_date": "2026-01-01",
        "event_ts": "2026-01-01T10:00:00Z",
        "updated_at": "2026-01-02T12:00:00Z",
    }
    with part2_raw.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(late_event) + "\n")

    ingest_partition("2026-01-02", raw_dir, staged_dir, quarantine_dir)
    for args in (
        ["run", "--select", "stg_events"],
        ["test", "--select", "assert_null_rate_circuit_breaker"],
        ["run", "--select", "fct_events"],
        ["test", "--select", "fct_events"],
    ):
        res = _run_dbt(args, data_dir, db_path, tmp_path, "2026-01-02")
        assert res.returncode == 0, res.stdout + res.stderr

    con = duckdb.connect(str(db_path), read_only=True)
    try:
        total_rows, distinct_ids = con.execute(
            "select count(*), count(distinct event_id) from fct_events"
        ).fetchone()
        updated_rows = con.execute(
            """
            select event_id, event_type, status, amount_cents, event_date, ingest_date
            from fct_events
            where event_id = ?
            """,
            [target_id],
        ).fetchall()
    finally:
        con.close()

    assert total_rows == distinct_ids
    assert len(updated_rows) == 1
    assert updated_rows[0] == (
        target_id,
        "order_refunded",
        "refunded",
        late_amount,
        date(2026, 1, 1),
        date(2026, 1, 2),
    )


def test_circuit_breaker_blocks_over_five_percent_malformed_batch(tmp_path: Path) -> None:
    """A >5% malformed batch fails the circuit breaker before mart promotion and quarantines every row."""
    data_dir = tmp_path / "data"
    raw_dir = data_dir / "raw"
    staged_dir = data_dir / "staged"
    quarantine_dir = data_dir / "quarantine"
    db_path = data_dir / "lakehouse.duckdb"

    # Healthy baseline partition.
    generate_dataset(
        output_dir=raw_dir,
        partition_dates=("2026-01-01",),
        rows_per_partition=1_000,
        seed=42,
        malformed_rate=0.02,
    )
    ingest_partition("2026-01-01", raw_dir, staged_dir, quarantine_dir)
    for args in (
        ["run", "--select", "stg_events"],
        ["test", "--select", "assert_null_rate_circuit_breaker"],
        ["run", "--select", "fct_events"],
    ):
        res = _run_dbt(args, data_dir, db_path, tmp_path, "2026-01-01")
        assert res.returncode == 0, res.stdout + res.stderr

    baseline_snapshot = _table_snapshot(db_path)

    # Corrupted partition with 8% malformed rows (> 5% circuit breaker threshold).
    bad_stats = generate_dataset(
        output_dir=raw_dir,
        partition_dates=("2026-01-02",),
        rows_per_partition=1_000,
        seed=77,
        malformed_rate=0.08,
        duplicate_rate=0.01,
        late_update_rate=0.0,
    )
    expected_bad = bad_stats["total_malformed"]
    assert expected_bad == 80

    manifest = ingest_partition("2026-01-02", raw_dir, staged_dir, quarantine_dir)
    assert manifest["quarantined_rows"] == expected_bad
    assert manifest["quarantine_rate"] == 0.08

    bad_file = quarantine_dir / "event_date=2026-01-02" / "bad_records.jsonl"
    quarantined_lines = [
        json.loads(line) for line in bad_file.read_text(encoding="utf-8").splitlines() if line.strip()
    ]
    assert len(quarantined_lines) == expected_bad
    assert all(entry["error_reasons"] for entry in quarantined_lines)

    # Staging runs, then circuit breaker must fail with non-zero exit code before mart promotion.
    res_stg = _run_dbt(["run", "--select", "stg_events"], data_dir, db_path, tmp_path, "2026-01-02")
    assert res_stg.returncode == 0, res_stg.stdout + res_stg.stderr

    res_cb = _run_dbt(
        ["test", "--select", "assert_null_rate_circuit_breaker"],
        data_dir,
        db_path,
        tmp_path,
        "2026-01-02",
    )
    assert res_cb.returncode != 0, "Circuit breaker should fail on 8% malformed batch"
    assert "FAIL" in res_cb.stdout or "FAIL" in res_cb.stderr

    # Verify fct_events remains untouched at the healthy baseline state.
    assert _table_snapshot(db_path) == baseline_snapshot


def test_strict_validation_and_atomic_write_leave_no_temp_files(tmp_path: Path) -> None:
    """Pydantic v2 strict mode rejects coercion, nulls, extra fields, and inverted timestamps."""
    data_dir = tmp_path / "data"
    raw_part = data_dir / "raw" / "event_date=2026-01-01"
    raw_part.mkdir(parents=True)
    valid_base = {
        "event_id": "evt-ok-1",
        "account_id": "acct-00001",
        "event_type": "order_created",
        "status": "pending",
        "amount_cents": 500,
        "currency": "USD",
        "event_date": "2026-01-01",
        "event_ts": "2026-01-01T10:00:00Z",
        "updated_at": "2026-01-01T10:01:00Z",
    }
    bad_rows = [
        {**valid_base, "event_id": "bad-str-amt", "amount_cents": "500"},
        {**valid_base, "event_id": "bad-bool-amt", "amount_cents": True},
        {**valid_base, "event_id": "bad-float-amt", "amount_cents": 500.0},
        {**valid_base, "event_id": "bad-null-amt", "amount_cents": None},
        {**valid_base, "event_id": "bad-extra", "extra_field": 123},
        {**valid_base, "event_id": "bad-future", "event_date": "2026-01-05"},
        {**valid_base, "event_id": "bad-order", "updated_at": "2026-01-01T09:00:00Z"},
    ]
    raw_file = raw_part / "events.jsonl"
    raw_file.write_text(
        "\n".join(json.dumps(r) for r in [valid_base, *bad_rows]) + "\n",
        encoding="utf-8",
    )

    manifest = ingest_partition(
        "2026-01-01",
        raw_dir=data_dir / "raw",
        staged_dir=data_dir / "staged",
        quarantine_dir=data_dir / "quarantine",
    )
    assert manifest["valid_rows"] == 1
    assert manifest["quarantined_rows"] == len(bad_rows)
    assert not list((data_dir / "staged").rglob("*.tmp"))
    assert not list((data_dir / "quarantine").rglob("*.tmp"))
