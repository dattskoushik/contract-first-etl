# DuckDB `EXPLAIN ANALYZE`: Unpartitioned NDJSON vs. Hive-Partitioned Parquet

Captured on `Linux 6.18.65 x86_64` (4 vCPU, `INTEL(R) XEON(R) PLATINUM 8581C CPU @ 2.10GHz`) with DuckDB `2.0.1`.

## Dataset & Storage Footprint

| Format | Files | Rows | Total Disk Size | Target Partition (`2026-01-03`) |
| :--- | ---: | ---: | ---: | ---: |
| Unpartitioned raw NDJSON | 1 | 500,000 | 122,652,549 bytes (116.97 MiB) | N/A (single file) |
| Hive-partitioned Parquet (Snappy) | 5 | 490,000 valid (10,000 quarantined) | 17,791,203 bytes (16.97 MiB) | 3,559,331 bytes (3.39 MiB) |

Total disk footprint dropped **6.89x** (85.49% smaller) after strict ingestion and Snappy-compressed Parquet encoding.

## Summary Delta (Target Filter: `event_date = 2026-01-03`)

| Metric | Unpartitioned NDJSON Scan | Hive-Partitioned Parquet Scan | Measured Delta |
| :--- | ---: | ---: | ---: |
| Wall-clock query latency (cold execute) | 436.76 ms | 3.34 ms | -433.41 ms (-99.23%, **130.59x faster**) |
| `EXPLAIN ANALYZE` Total Time | 0.143 s | 0.0025 s | -0.1405 s (-98.25%, **57.2x faster**) |
| `EXPLAIN ANALYZE` Data Read | 156.2 MB | 663.0 kB | **~235.6x less data read** |
| Files scanned | 1 / 1 (full file) | 1 / 5 (pruned) | 4 unrelated partitions skipped |
| Rows emitted by scan operator | 500,000 | 98,000 | 402,000 rows skipped before scan |
| Returned `row_count` | 99,000 | 98,000 | See data quality note below |

> **Data quality note on `row_count` (99,000 vs. 98,000):** The unguarded NDJSON query applies `try_cast(amount_cents AS BIGINT) > 0` with `ignore_errors = true`, so malformed rows carrying `event_type = 'order_unknown'`, `currency = 'BTC'`, invalid `event_ts`, undeclared `unexpected_col`, or string-encoded `"amount_cents"` still pass through and inflate the raw count by 1,000 rows. In Parquet staging, `src/ingest.py` quarantined all 2,000 defective rows for `2026-01-03`, leaving exactly 98,000 schema-valid records (96,000 unique + 1,500 duplicates + 500 late-arriving updates carrying business `source_event_date = 2026-01-01`).

## (a) Unpartitioned Full-File NDJSON Scan

```sql
EXPLAIN ANALYZE
SELECT
    count(*) AS row_count,
    sum(try_cast(amount_cents AS BIGINT)) AS gross_amount_cents
FROM read_json_auto(
    '/tmp/explain_ndjson_7jbcsrqx/unpartitioned_events.jsonl',
    ignore_errors = true,
    format = 'newline_delimited'
)
WHERE event_date = '2026-01-03'
  AND try_cast(amount_cents AS BIGINT) > 0;
```

Raw DuckDB plan output:

```text
╭─ Summary ───────────╮
│ Total Time:  0.143s │
│ Data Read: 156.2 MB │
╰─────────────────────╯
╭─ Ungrouped Aggregate ────────────────────────────────────────────────────────╮
│ Aggregates: count_star(), sum(#0)                                            │
│ 1 row                                                                    0µs │
╰───────────────────────────────────────┬──────────────────────────────────────╯
╭─ Projection ──────────────────────────┴──────────────────────────────────────╮
│ Projections:                                                                 │
│ TRY_CAST(amount_cents AS BIGINT)                                             │
│ 99,000 rows                                                           10.0ms │
╰───────────────────────────────────────┬──────────────────────────────────────╯
╭─ Projection ──────────────────────────┴──────────────────────────────────────╮
│ Projections: #1                                                              │
│ 99,000 rows                                                              0µs │
╰───────────────────────────────────────┬──────────────────────────────────────╯
╭─ Filter ──────────────────────────────┴──────────────────────────────────────╮
│ Expression:                                                                  │
│ (event_date = '2026-01-03'::DATE) AND (TRY_CAST(amount_cents AS BIGINT) > 0) │
│ 99,000 rows                                                           10.0ms │
╰───────────────────────────────────────┒┎─────────────────────────────────────╯
╭─ Table Scan ──────────────────────────┚┖─────────────────────────────────────╮
│ Function: READ_JSON_AUTO                                                     │
│ Projections: event_date, amount_cents                                        │
│ Total Files Read: 1                                                          │
│ Filename(s):                                                                 │
│ /tmp/explain_ndjson_7jbcsrqx/unpartitioned_events.jsonl                      │
│ 500,000 rows                                                         280.0ms │
╰──────────────────────────────────────────────────────────────────────────────╯
```

DuckDB parses all 500,000 JSON lines across every date before applying the `Filter` operator.

## (b) Hive-Partitioned Parquet Scan with Predicate Pushdown

```sql
EXPLAIN ANALYZE
SELECT
    count(*) AS row_count,
    sum(amount_cents) AS gross_amount_cents
FROM read_parquet(
    '/home/antigravity/dattskoushik/contract-first-etl/data/staged/event_date=*/part-000.parquet',
    hive_partitioning = true
)
WHERE event_date = DATE '2026-01-03';
```

Raw DuckDB plan output:

```text
╭─ Summary ───────────╮
│ Total Time: 0.0025s │
│ Data Read: 663.0 kB │
╰─────────────────────╯
╭─ Ungrouped Aggregate ────────────────────────────────────────────────────────────────────────────────╮
│ Aggregates: count_star(), sum(#0)                                                                    │
│ 1 row                                                                                            0µs │
╰───────────────────────────────────────────────────┒┎─────────────────────────────────────────────────╯
╭─ Projection ──────────────────────────────────────┚┖─────────────────────────────────────────────────╮
│ Projections: amount_cents                                                                            │
│ 98,000 rows                                                                                      0µs │
╰───────────────────────────────────────────────────┒┎─────────────────────────────────────────────────╯
╭─ Table Scan ──────────────────────────────────────┚┖─────────────────────────────────────────────────╮
│ Function: READ_PARQUET                                                                               │
│ Projections: amount_cents                                                                            │
│ File Filters:                                                                                        │
│ event_date = '2026-01-03'::DATE                                                                      │
│ Scanning Files: 1/5                                                                                  │
│ Total Files Read: 1                                                                                  │
│ Filename(s):                                                                                         │
│ /home/antigravity/dattskoushik/contract-first-etl/data/staged/event_date=2026-01-03/part-000.parquet │
│ Row Groups Scanned: 10 / 10                                                                          │
│ 98,000 rows                                                                                      0µs │
╰──────────────────────────────────────────────────────────────────────────────────────────────────────╯
```

The optimizer pushes `event_date = '2026-01-03'::DATE` directly into `READ_PARQUET` as a file filter (`Scanning Files: 1/5`), eliminating 4 Parquet files completely and projecting only the `amount_cents` column chunk (`663.0 kB` read).
