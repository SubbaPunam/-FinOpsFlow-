# Software Architecture Document

## 1. System overview

FinOpsFlow Week 1 is a two-stage batch system: a **streaming ingestion pipeline** that turns heterogeneous AWS and Azure billing files into one canonical Parquet dataset, and a **local OLAP layer** (DuckDB) that loads that Parquet for analysis.

```mermaid
flowchart TB
  subgraph SRC[Raw sources]
    A1[AWS CUR CSV]
    A2[AWS CUR Parquet]
    Z1[Azure EA/MCA CSV]
    Z2[Azure legacy NDJSON]
  end
  subgraph ING[Ingestion - streaming]
    R[Readers: CSV / NDJSON / Parquet<br/>all-string batches]
    N[Normalizer: alias map, UTC timestamps,<br/>DECIMAL 28,10, categories, row hash]
    V[Validator: 5 reject rules]
    D[Deduper: sorted uint64 hashes]
  end
  subgraph STO[Storage]
    P[(Canonical Parquet<br/>zstd, per provider)]
    Q[(Rejects Parquet<br/>reason + raw record)]
    J[Run report JSON<br/>+ reconciliation]
  end
  subgraph OLAP[DuckDB]
    F[(billing_facts<br/>sorted provider, charge_date)]
    U[(daily_rollup)]
    S[Named SQL queries]
  end
  A1 & A2 & Z1 & Z2 --> R --> N --> V --> D
  D -->|valid, unique| P
  V -->|invalid| Q
  D -->|duplicates counted| J
  P --> F --> U --> S
  P -.direct scan.-> S
```

## 2. Ingestion architecture

Readers (`ingestion/readers.py`) are format-specific generators that yield fixed-size **all-string** Arrow tables with normalised column names. Typing is deferred so a malformed value can never abort a file. The normaliser (`transformation/normalize.py`) is fully vectorised: it picks the first matching alias per canonical field, parses timestamps and decimals, derives categories and builds a content hash. The pipeline (`pipeline.py`) orchestrates batches, deduplication, writing and reporting.

Why streaming: CSV is read with Arrow's incremental reader (16 MiB blocks), NDJSON by line batches, Parquet by row-group batches. Peak memory is a function of batch size, not file size.

```mermaid
flowchart TD
  S([Input file]) --> T{Detect format<br/>by extension}
  T -->|unsupported| X[Mark file failed, log, continue run]
  T --> H[Read next batch as strings]
  H --> M{Parser-level<br/>malformed row?}
  M -->|yes| MR[Count + sample to rejects<br/>reason: malformed_row]
  M -->|no| P{Provider known?}
  P -->|no, detect from headers| PD{Match?}
  PD -->|no| X
  PD -->|yes| NB
  P -->|yes| NB[Normalize batch]
  NB --> VAL[Validate: account, service,<br/>timestamp, cost, currency]
  VAL -->|fails| RJ[Quarantine with first failing reason]
  VAL -->|passes| DD{Hash seen<br/>in this run?}
  DD -->|yes| DUP[Count as duplicate]
  DD -->|no| W[Append to Parquet writer]
  W --> H
  RJ --> H
  DUP --> H
  H -->|no more batches| FIN[Close writers, verify Parquet totals<br/>with DuckDB, write run report]
```

## 3. Data transformation workflow

1. Normalise header names (lower-case, drop non-alphanumerics).
2. Detect provider from characteristic columns (or accept an explicit override).
3. Resolve each canonical field from its alias list (`config/mappings.yaml`).
4. Trim whitespace; empty and null-like tokens (`""`, `NULL`, `N/A`, `NaN`, ...) become nulls.
5. Parse timestamps with a fixed list of formats; fractional seconds and `+00:00` are normalised; result is UTC microseconds.
6. Parse money and quantity into DECIMAL(28,10) (fast path regex + cast, slow path via Python `Decimal` for exponent notation or more than 10 fractional digits).
7. Map raw charge type and service to canonical categories.
8. Build a content hash over canonical values and attach traceability columns.

## 4. Common billing data model

One fact table with one row per billed line item; see the *Database Schema Documentation* for every column. Design choices:

- `sub_account_id` is the AWS usage account / Azure subscription (the unit that account-level analysis groups by); `billing_account_id` is the AWS payer / Azure billing account.
- `billing_currency` is kept per row; amounts in different currencies are never added together.
- Traceability: `source_file`, `source_format`, `source_row`, `row_hash`, `run_id`.

## 5. Parquet storage architecture

```
data/parquet/billing/
  aws/    <run_id>__<input file stem>.parquet
  azure/  <run_id>__<input file stem>.parquet
data/processed/rejects/<run_id>__<stem>.rejects.parquet
data/processed/run_reports/<run_id>.json
```

One output file per input file keeps lineage obvious and writes sequential. Files are zstd-compressed with 250k-row row groups. Directories are deliberately **not** hive-style (`provider=aws`): the provider is already a column in each file and a hive directory of the same name makes engines see two conflicting `provider` fields (this was hit and fixed during development).

## 6. OLAP database architecture

DuckDB runs in-process against a single file. `billing_facts` is loaded with `ORDER BY provider, charge_date` so row-group min/max statistics prune well for date and provider filters. `daily_rollup` pre-aggregates to provider x day x currency x account x service x charge category and serves the dashboard-style queries. Resource-level analysis uses the fact table because the rollup intentionally drops `resource_id`.

```mermaid
erDiagram
  billing_facts ||--o{ daily_rollup : "GROUP BY (rebuild at load)"
```

## 7. Error-handling workflow

| Failure | Behaviour |
|---|---|
| Unsupported extension / cannot detect provider / unreadable file | File marked `failed` with the error, logged with traceback, run continues, exit code non-zero |
| Row with wrong column count / invalid JSON line | Skipped by the parser, counted, sampled into the rejects file as `malformed_row` |
| Value-level problem (bad date, bad cost, ...) | Row quarantined with the first failing reason and its raw record; never silently dropped |
| Partial output from a failing file | Closed and still included in the reconciliation so totals stay honest |
| Total mismatch | `reconciliation.ok = false`, run not reported as ok |

## 8. Data validation workflow

```mermaid
flowchart LR
  A[Parsed row] --> B{sub_account_id<br/>present?}
  B -->|no| R1[missing_account]
  B -->|yes| C{service present?}
  C -->|no| R2[missing_service]
  C -->|yes| D{timestamp parses<br/>in a known format?}
  D -->|no| R3[invalid_timestamp]
  D -->|yes| E{cost is a finite decimal<br/>within 18 int / 10 frac digits?}
  E -->|no| R4[invalid_cost]
  E -->|yes| F{currency is 3 letters?}
  F -->|no| R5[invalid_currency]
  F -->|yes| G[Valid]
  G --> H{Duplicate content hash?}
  H -->|yes| I[duplicate - dropped, amount tracked]
  H -->|no| J[written]
```

Negative costs (credits, refunds) are valid. A missing `resource_id` is valid (tax, fees and many AWS line types legitimately have none).

## 9. Technology rationale

| Choice | Why |
|---|---|
| Python 3.11+ | Ecosystem; ran on 3.12 here |
| PyArrow | Streaming CSV/Parquet, native decimal128, vectorised kernels, direct Parquet writer |
| DuckDB | Embedded OLAP, reads Parquet directly, tiny footprint (see research report) |
| Pydantic | Validated config and run-report models |
| PyYAML | Alias and category mappings editable without code changes |
| Pandas (one function) | Only `hash_array` for fast 64-bit hashing |
| Pytest | Test runner |
