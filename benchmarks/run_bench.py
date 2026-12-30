"""Benchmark ingestion throughput, incremental DuckDB merge latency, and peak memory.

Measures wall-clock elapsed time via ``time.perf_counter()`` and peak Python
heap memory via ``tracemalloc.get_traced_memory()`` (plus process peak RSS via
``resource.getrusage`` for native PyArrow/DuckDB allocations).
"""

from __future__ import annotations

import argparse
import os
import platform
import resource
import sys
import tempfile
import time
import tracemalloc
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import duckdb  # noqa: E402
import pyarrow as pa  # noqa: E402
import pydantic  # noqa: E402

from src.generator import DEFAULT_DATES, generate_dataset  # noqa: E402
from src.ingest import ingest_partition  # noqa: E402


def _cpu_model() -> str:
    cpuinfo = Path("/proc/cpuinfo")
    if cpuinfo.is_file():
        for line in cpuinfo.read_text(encoding="utf-8", errors="ignore").splitlines():
            if line.lower().startswith("model name"):
                return line.split(":", 1)[1].strip()
    return platform.processor() or "unknown"


def _mem_total_gib() -> str:
    meminfo = Path("/proc/meminfo")
    if meminfo.is_file():
        for line in meminfo.read_text(encoding="utf-8", errors="ignore").splitlines():
            if line.startswith("MemTotal:"):
                kib = int(line.split()[1])
                return f"{kib / (1024 * 1024):.1f} GiB"
    return "unknown"


def _peak_rss_mb() -> float:
    usage = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # Linux reports ru_maxrss in KiB; macOS reports bytes.
    if sys.platform == "darwin":
        return usage / (1024 * 1024)
    return usage / 1024


def _ensure_raw_dataset(raw_dir: Path, dates: tuple[str, ...], rows_per_partition: int) -> None:
    if all((raw_dir / f"event_date={d}" / "events.jsonl").is_file() for d in dates):
        return
    generate_dataset(
        output_dir=raw_dir,
        partition_dates=dates,
        rows_per_partition=rows_per_partition,
        seed=42,
    )


def _create_initial_fct_events(con: duckdb.DuckDBPyConnection, staged_glob: str) -> int:
    con.execute(
        f"""
        create or replace view stg_events as
        select
            event_id,
            account_id,
            event_type,
            status,
            amount_cents,
            currency,
            source_event_date as event_date,
            cast(event_date as date) as ingest_date,
            event_ts,
            updated_at
        from read_parquet('{staged_glob}', hive_partitioning = true)
        qualify row_number() over (
            partition by event_id
            order by
                updated_at desc,
                ingest_date desc,
                event_ts desc,
                amount_cents desc,
                status asc,
                event_type asc
        ) = 1
        """
    )
    con.execute(
        """
        create or replace table fct_events as
        select *
        from stg_events
        order by event_date, event_id
        """
    )
    row = con.execute("select count(*) from fct_events").fetchone()
    return int(row[0]) if row else 0


def _run_incremental_merge(
    con: duckdb.DuckDBPyConnection,
    staged_glob: str,
    target_date: str,
) -> int:
    con.execute(
        f"""
        create or replace temp view stg_batch as
        select
            event_id,
            account_id,
            event_type,
            status,
            amount_cents,
            currency,
            source_event_date as event_date,
            cast(event_date as date) as ingest_date,
            event_ts,
            updated_at
        from read_parquet('{staged_glob}', hive_partitioning = true)
        where event_date = cast('{target_date}' as date)
        qualify row_number() over (
            partition by event_id
            order by
                updated_at desc,
                ingest_date desc,
                event_ts desc,
                amount_cents desc,
                status asc,
                event_type asc
        ) = 1
        """
    )
    con.execute(
        """
        create or replace temp table batch_to_merge as
        select s.*
        from stg_batch as s
        where not exists (
            select 1
            from fct_events as t
            where t.event_id = s.event_id
              and t.updated_at > s.updated_at
        )
        """
    )
    con.execute("delete from fct_events using batch_to_merge where fct_events.event_id = batch_to_merge.event_id")
    con.execute("insert into fct_events select * from batch_to_merge")
    row = con.execute("select count(*) from batch_to_merge").fetchone()
    return int(row[0]) if row else 0


def run_benchmark(raw_dir: Path | None, rows_per_partition: int = 100_000) -> str:
    dates = DEFAULT_DATES
    with tempfile.TemporaryDirectory(prefix="contract_first_bench_") as tmp_str:
        tmp_dir = Path(tmp_str)
        effective_raw_dir = raw_dir if raw_dir is not None else (tmp_dir / "raw")
        _ensure_raw_dataset(effective_raw_dir, dates, rows_per_partition)

        staged_dir = tmp_dir / "staged"
        quarantine_dir = tmp_dir / "quarantine"
        db_path = tmp_dir / "lakehouse.duckdb"
        staged_glob = str(staged_dir / "event_date=*" / "part-000.parquet")

        # Stage 1: Streaming NDJSON -> Pydantic v2 -> Parquet + Quarantine
        tracemalloc.start()
        tracemalloc.reset_peak()
        t_ingest_start = time.perf_counter()
        total_raw_rows = 0
        total_valid_rows = 0
        total_quarantined_rows = 0
        for part_date in dates:
            manifest = ingest_partition(
                partition_date=part_date,
                raw_dir=effective_raw_dir,
                staged_dir=staged_dir,
                quarantine_dir=quarantine_dir,
            )
            total_raw_rows += manifest["total_rows"]
            total_valid_rows += manifest["valid_rows"]
            total_quarantined_rows += manifest["quarantined_rows"]
        ingest_elapsed = time.perf_counter() - t_ingest_start
        _, ingest_peak_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        ingest_peak_mb = ingest_peak_bytes / (1024 * 1024)
        ingest_rss_mb = _peak_rss_mb()

        # Stage 2: Initial DuckDB full load into fct_events
        con = duckdb.connect(str(db_path))
        try:
            tracemalloc.start()
            tracemalloc.reset_peak()
            t_load_start = time.perf_counter()
            mart_rows = _create_initial_fct_events(con, staged_glob)
            load_elapsed = time.perf_counter() - t_load_start
            _, load_peak_bytes = tracemalloc.get_traced_memory()
            tracemalloc.stop()
            load_peak_mb = load_peak_bytes / (1024 * 1024)
            load_rss_mb = _peak_rss_mb()

            # Stage 3: Incremental DuckDB delete+insert merge for latest partition
            tracemalloc.start()
            tracemalloc.reset_peak()
            t_inc_start = time.perf_counter()
            merged_rows = _run_incremental_merge(con, staged_glob, dates[-1])
            inc_elapsed = time.perf_counter() - t_inc_start
            _, inc_peak_bytes = tracemalloc.get_traced_memory()
            tracemalloc.stop()
            inc_peak_mb = inc_peak_bytes / (1024 * 1024)
            inc_rss_mb = _peak_rss_mb()
        finally:
            con.close()

    total_elapsed = ingest_elapsed + load_elapsed
    total_throughput = total_raw_rows / total_elapsed if total_elapsed else 0.0
    ingest_throughput = total_raw_rows / ingest_elapsed if ingest_elapsed else 0.0
    load_throughput = total_valid_rows / load_elapsed if load_elapsed else 0.0
    inc_throughput = merged_rows / inc_elapsed if inc_elapsed else 0.0
    peak_python_mb = max(ingest_peak_mb, load_peak_mb)
    peak_rss_mb = max(ingest_rss_mb, load_rss_mb, inc_rss_mb)

    specs = (
        f"{_cpu_model()} ({os.cpu_count()} vCPU, {_mem_total_gib()} RAM) | "
        f"{platform.system()} {platform.release()} {platform.machine()} | "
        f"Python {platform.python_version()}, Pydantic {pydantic.__version__}, "
        f"PyArrow {pa.__version__}, DuckDB {duckdb.__version__}"
    )

    lines = [
        "| Stage | Row Count | Elapsed (s) | Throughput (rows/s) | Peak Python Heap (MB) | Peak Process RSS (MB) |",
        "| :--- | ---: | ---: | ---: | ---: | ---: |",
        f"| Ingest (NDJSON -> Parquet + Quarantine) | {total_raw_rows:,} | {ingest_elapsed:.3f} | {ingest_throughput:,.0f} | {ingest_peak_mb:.2f} | {ingest_rss_mb:.2f} |",
        f"| DuckDB Transform (Initial 5-partition load) | {total_valid_rows:,} | {load_elapsed:.3f} | {load_throughput:,.0f} | {load_peak_mb:.2f} | {load_rss_mb:.2f} |",
        f"| DuckDB Incremental Merge (1 partition: {dates[-1]}) | {merged_rows:,} | {inc_elapsed:.3f} | {inc_throughput:,.0f} | {inc_peak_mb:.2f} | {inc_rss_mb:.2f} |",
        f"| **End-to-End (Ingest + Initial Transform)** | **{total_raw_rows:,}** | **{total_elapsed:.3f}** | **{total_throughput:,.0f}** | **{peak_python_mb:.2f}** | **{peak_rss_mb:.2f}** |",
        "",
        f"- Quarantined rows: {total_quarantined_rows:,} ({(total_quarantined_rows / total_raw_rows) * 100:.2f}%)",
        f"- Distinct rows in `fct_events`: {mart_rows:,}",
        f"- Host specs: {specs}",
    ]
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description="Benchmark contract-first-etl ingestion and DuckDB transform.")
    parser.add_argument("--raw-dir", type=Path, default=None)
    parser.add_argument("--rows-per-partition", type=int, default=100_000)
    args = parser.parse_args()
    raw_dir = args.raw_dir if (args.raw_dir and args.raw_dir.is_dir()) else None
    print(run_benchmark(raw_dir=raw_dir, rows_per_partition=args.rows_per_partition))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
