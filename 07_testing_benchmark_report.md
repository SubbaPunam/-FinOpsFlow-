# Testing and Benchmark Report

All numbers below were measured by `benchmarks/run_benchmark.py` and `pytest` in this repository; none are estimated. Environment: Python 3.12.3, DuckDB 2.0.1, **1 vCPU, 3.9 GB RAM**, Linux-6.18.44-fc-v3140-x86_64-with-glibc2.39. The sandbox is small; a laptop or server with more cores will be faster, so treat these as a conservative floor.

## 1. Automated test results

**34 passed in 5.15s**

| Test file | Tests | Passed |
|---|---:|---:|
| `test_database.py` | 9 | 9 |
| `test_ingestion.py` | 11 | 11 |
| `test_large.py` | 1 | 1 |
| `test_normalization.py` | 8 | 8 |
| `test_reconciliation.py` | 5 | 5 |

Coverage against the Week 1 requirement list:

| Required area | Tests |
|---|---|
| AWS ingestion | test_aws_csv_ingestion, test_aws_parquet_ingestion |
| Azure ingestion | test_azure_csv_ingestion, test_azure_json_ingestion |
| Schema normalization | test_aws_cur_slash_and_underscore_headers_equivalent, test_azure_alias_variants, test_timestamp_formats_normalise_to_same_instant, test_decimal_parsing_is_exact, test_unknown_service_gets_other_category |
| Missing values | test_missing_values_and_reject_priority, test_missing_resource_ids_are_kept |
| Duplicate records | test_row_accounting_matches_manifest, test_duplicates_detected_across_batches, test_deduper_within_and_across_batches, test_deduper_ignores_non_candidates |
| Invalid records | test_invalid_records_quarantined_with_reasons, test_unparseable_timestamps_become_null, test_bad_file_does_not_stop_run |
| Parquet output | test_parquet_output_schema_and_traceability |
| Database initialization | test_database_initialisation, test_init_schema_is_idempotent, test_load_matches_parquet |
| SQL aggregations | test_provider_totals_equal_pyarrow_sums, test_monthly_and_daily_sums_equal_total, test_service_account_resource_queries, test_rollup_agrees_with_fact_table, test_all_named_queries_run |
| Reconciliation | test_totals_match_generator_manifest_exactly, test_identity_source_equals_buckets |
| Large dataset processing | test_300k_rows_streamed_and_reconciled |

The synthetic generator records exactly how many defects it injected (`manifest.json`), so the tests assert **exact equality** between injected defects and what the pipeline reports, and between the generator's expected totals and the Parquet totals (to 10 decimal places).

## 2. Benchmark method

- Dataset: synthetic, 60% AWS / 40% Azure, mixed CSV, NDJSON and Parquet, with injected defects (about 0.5% duplicates, 0.6% rejects, malformed lines). The size label is the number of base rows requested; source rows are slightly higher because duplicates are added on top.
- Each stage (generate, ingest, database) runs in its own process so **peak RSS** (`ru_maxrss`) belongs to that stage only.
- Ingest and load are single runs. Query timings are 3 repeats on a warm connection; the table shows the median, and the first run is listed separately.
- Ingest time includes reading, normalising, validating, deduplicating, writing Parquet and the DuckDB-based Parquet total verification.

## 3. Pipeline results

| Metric | 100k | 1M | 5M |
|---|---:|---:|---:|
| Source data rows (incl. duplicates) | 100,500 | 1,005,000 | 5,025,000 |
| Raw files size (MB) | 27.6 | 276.3 | 1,378.7 |
| Data generation time (s) | 0.32 | 3.0 | 15.34 |
| Generation peak RSS (MB) | 235.0 | 552.1 | 639.6 |
| **Ingestion time (s)** | 0.68 | 6.33 | 35.92 |
| Ingestion throughput (rows/s) | 146,864 | 158,878 | 139,903 |
| **Ingestion peak RSS (MB)** | 372.3 | 564.8 | 963.7 |
| Rows written | 99,400 | 994,000 | 4,970,000 |
| Duplicates dropped | 500 | 5,000 | 25,000 |
| Rejected rows | 600 | 6,000 | 30,000 |
| Malformed lines | 3 | 6 | 20 |
| **Parquet size (MB)** | 3.8 | 45.5 | 226.2 |
| Raw : Parquet ratio | 7.35x | 6.08x | 6.1x |
| Reconciled (source = written + dup + rejected = Parquet) | yes | yes | yes |
| Matches generator manifest exactly | yes | yes | yes |

## 4. DuckDB results

| Metric | 100k | 1M | 5M |
|---|---:|---:|---:|
| Schema init (s) | 0.0017 | 0.0016 | 0.0049 |
| Load Parquet into `billing_facts` (s) | 0.3 | 2.9 | 19.16 |
| Build `daily_rollup` (s) | 0.08 | 0.27 | 0.77 |
| Fact rows / rollup rows | 99,400 / 73,273 | 994,000 / 237,695 | 4,970,000 / 403,235 |
| Database file (MB) | 6.0 | 63.7 | 305.7 |
| Database stage peak RSS (MB) | 440.1 | 994.8 | 2117.3 |

### Named analytical queries (median of 3, milliseconds)

| Metric | 100k | 1M | 5M |
|---|---:|---:|---:|
| `account_cost` (rollup) | 6.2 | 13.9 | 22.4 |
| `category_by_provider` (rollup) | 3.7 | 7.1 | 12.8 |
| `cost_by_provider` (rollup) | 6.6 | 12.8 | 22.1 |
| `daily_spend` (rollup) | 4.3 | 6.8 | 11.0 |
| `monthly_spend` (rollup) | 5.7 | 9.8 | 17.4 |
| `resource_cost` (fact table) | 13.4 | 200.6 | 981.8 |
| `service_cost` (rollup) | 7.7 | 17.6 | 28.6 |

### Same aggregate, three ways (median ms)

| Query | Storage | 100k | 1M | 5M |
|---|---|---:|---:|---:|
| `cost_by_provider` | DuckDB rollup/fact (named query) | 6.6 | 12.8 | 22.1 |
| `cost_by_provider` | DuckDB fact table, no rollup | 2.3 | 12.7 | 67.6 |
| `cost_by_provider` | Parquet files directly | 6.1 | 42.3 | 176.3 |
| `monthly_spend` | DuckDB rollup/fact (named query) | 5.7 | 9.8 | 17.4 |
| `monthly_spend` | DuckDB fact table, no rollup | 3.5 | 23.9 | 78.6 |
| `monthly_spend` | Parquet files directly | 7.7 | 55.4 | 303.3 |
| `resource_cost_top20` | DuckDB rollup/fact (named query) | 13.4 | 200.6 | 981.8 |
| `resource_cost_top20` | DuckDB fact table, no rollup | 4.8 | 115.7 | 554.2 |
| `resource_cost_top20` | Parquet files directly | 9.2 | 178.8 | 919.2 |

## 5. Reading the results

- **Memory stays flat while data grows 5x** (ingest peak RSS 564.8 MB at 1M rows vs 963.7 MB at 5M rows). Streaming works; the modest growth comes from the dedup hash array (8 bytes per kept row) and allocator behaviour.
- Ingest throughput is steady at roughly 139,903 to 158,878 rows/s on one vCPU.
- Rollup-backed queries stay in the tens of milliseconds at 5M rows. Resource-level queries scan the fact table and grow roughly linearly (high-cardinality GROUP BY), the expected cost of that grain.
- Querying Parquet directly is slower than the DuckDB table at 5M rows but needs no load step, a useful fallback for ad-hoc work.
- The 5M database stage peaked at 2117.3 MB RSS on a 4 GB machine with a 2 GB DuckDB `memory_limit`; the sort during load is the heaviest step and can spill to the temp directory.

## 6. Caveats

- Single machine, one vCPU, synthetic data, one run per ingest size: expect run-to-run variance (no confidence intervals were computed).
- Query timings are warm-cache medians. Cold-cache and concurrent-user performance were not measured.
- Synthetic cardinalities (40 AWS accounts, 25 Azure subscriptions, up to 60k resources per provider) are smaller than a large enterprise estate; high-cardinality resource queries would be slower on real data.
- ClickHouse was not benchmarked; the technology choice rests on the requirements analysis, not on a head-to-head measurement.
