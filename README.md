# contract-first-etl

Raw NDJSON event feeds carry malformed payloads, duplicate `event_id` records, and late-arriving updates that silently corrupt analytical marts or abort nightly loads. This local lakehouse validates every line against a strict Pydantic v2 contract, isolates invalid rows into date-partitioned JSONL quarantine, and blocks mart promotion whenever rejection or null rates exceed 5%.

## Architecture

```text
Raw NDJSON (event_date=YYYY-MM-DD/events.jsonl)
   |
   v
Pydantic Contract Router (src/ingest.py, strict=True, extra="forbid")
   +---> Parquet Staging (data/staged/event_date=YYYY-MM-DD/part-000.parquet, atomic rename)
   |        |
   |        v
   |     DuckDB/dbt Staging View (stg_events.sql, Hive pruning + event_id dedup)
   |        |
   |        v
   |     Circuit Breaker (assert_null_rate_circuit_breaker.sql, fails if >5% bad/null)
   |        |
   |        v
   |     DuckDB/dbt Incremental Merge (fct_events.sql, delete+insert on event_id)
   |
   +---> Quarantine JSONL (data/quarantine/event_date=YYYY-MM-DD/bad_records.jsonl + manifest.json)
```

## Quickstart

Requires Python 3.12+ and `make`. Zero cloud credentials or paid services required.

```bash
git clone https://github.com/dattskoushik/contract-first-etl.git
cd contract-first-etl
make all
```

`make all` runs `setup -> generate (500,000 rows, seed 42) -> ingest -> transform -> test (pytest + dbt test) -> bench`.

## Verified Benchmark

Measured directly from `benchmarks/run_bench.py`:

| Stage | Row Count | Elapsed (s) | Throughput (rows/s) | Peak Python Heap (MB) | Peak Process RSS (MB) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| Ingest (NDJSON -> Parquet + Quarantine) | 500,000 | 38.872 | 12,863 | 5.91 | 153.09 |
| DuckDB Transform (Initial 5-partition load) | 490,000 | 0.345 | 1,421,400 | 0.00 | 354.43 |
| DuckDB Incremental Merge (1 partition: 2026-01-05) | 96,500 | 0.173 | 557,831 | 0.00 | 354.43 |
| **End-to-End (Ingest + Initial Transform)** | **500,000** | **39.217** | **12,749** | **5.91** | **354.43** |

- Quarantined rows: 10,000 (2.00%)
- Distinct rows in `fct_events`: 480,500
- Host specs: INTEL(R) XEON(R) PLATINUM 8581C CPU @ 2.10GHz (4 vCPU, 15.6 GiB RAM) | Linux 6.18.65 x86_64 | Python 3.12.16, Pydantic 2.14.4, PyArrow 27.0.0, DuckDB 2.0.1
- DuckDB `EXPLAIN ANALYZE` predicate pushdown reduced single-date scan latency from 436.76 ms (unpartitioned NDJSON, 156.2 MB read) to 3.34 ms (Hive-partitioned Parquet, 663.0 kB read, 1/5 files scanned): see [docs/explain_analyze.md](docs/explain_analyze.md).