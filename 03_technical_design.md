# Technical Design Document

## 1. Module map

| Module | Responsibility |
|---|---|
| `schema.py` | Canonical Arrow schema, reject schema, reason codes |
| `config.py` | `PipelineConfig` (Pydantic), mapping loader |
| `ingestion/readers.py` | Streaming CSV / NDJSON / Parquet readers, malformed-row capture |
| `transformation/normalize.py` | Vectorised raw to canonical conversion and validation masks |
| `validation/quality.py` | `Deduper`, `Reconciler`, reconciliation models |
| `storage/parquet_sink.py` | Incremental Parquet writer |
| `pipeline.py` | Orchestration, per-file isolation, rejects, run report |
| `database/duck.py` | Connection, schema init, Parquet load, rollups |
| `analytics/queries.py` | Named SQL files, timing helper |
| `datagen/generate.py` | Obfuscated synthetic data with injected, counted defects |
| `cli.py` | `generate`, `ingest`, `load`, `query` commands |

## 2. Key design decisions

**All-string intake, typed late.** Readers return strings; the normaliser types them. A bad cost cannot raise inside the reader and kill a batch. The cost is extra memory per batch, bounded by batch size.

**Decimal-safe money.** `DECIMAL(28,10)` (Arrow `decimal128`, DuckDB `DECIMAL`). Plain decimal strings are cast directly; exponent notation or more than 10 fractional digits take a slow path with `Decimal.quantize(1e-10, ROUND_HALF_EVEN)`. Floats from Parquet/JSON are routed through decimal so `1e-06` never becomes unparseable text. JSON numbers are parsed with `parse_float=Decimal` to keep their exact text.

**Timestamps.** Known formats are tried in order and the first success wins (`coalesce`). Everything is treated as UTC. `mm/dd/yyyy` is assumed month-first. Failure yields null, which fails validation: dates are rejected rather than guessed.

**Content hash for duplicates.** `row_hash = hash64(provider | account | timestamp | service | resource | region | charge type | description | cost | quantity | currency)` computed on *canonical* values, so `1.5` and `1.50` collide as they should while `source_file` and `source_row` are deliberately excluded (the same line delivered twice in two files is a duplicate). The `Deduper` keeps one sorted `uint64` array for the run (8 bytes per kept row) and uses `searchsorted` for cross-batch lookups.

**Reconciliation.** Every parseable cost is routed into exactly one of `written`, `duplicates`, `rejected` per currency. After the files are closed, DuckDB independently sums the written Parquet. The identity `source == written + duplicates + rejected` and `written == parquet_verified` must both hold. Rows with unparseable cost have no amount and are reported only as rejects.

**Per-file isolation.** `ingest_file` catches exceptions, records the failure and moves on. Partial Parquet from a failed file is kept and counted so totals remain truthful; the run returns not-ok.

**Rejects keep the raw record** (JSON of the original columns, capped per file by `max_reject_rows_per_file`; counts stay exact beyond the cap).

**DuckDB load.** Full rebuild: `init_schema()` drops and recreates, `load_parquet()` inserts `ORDER BY provider, charge_date`, `build_rollups()` recreates the rollup. A rebuild is idempotent and simple; incremental loads are a proposed improvement.

**Queries live in `.sql` files** so analysts can read and change them without Python; parameters use DuckDB `$name` binding (`$limit`).

## 3. Configuration

- `config/mappings.yaml`: provider detection columns, alias lists per canonical field, charge category map, service category map. Adding a new export variant is normally a one-line alias addition.
- `PipelineConfig`: block sizes, batch sizes, row group size, compression, output paths, reject cap.

## 4. Logging

Standard `logging`: per-file INFO summaries (rows read, written, duplicates, rejected, seconds, status), a run summary, DEBUG per batch, ERROR with traceback for failed files. The CLI logs to stderr and `logs/finopsflow.log`.

## 5. Security

- No real credentials or billing data anywhere. Synthetic identifiers are derived from salted SHA-256 hashes, with account numbers and subscription GUIDs that do not correspond to real accounts.
- Parameterised DuckDB queries (no string-built SQL from user input); SQL file names are constrained to the analytics directory.
- Raw records in the rejects file may contain whatever the source contained: treat the `data/` tree as sensitive when real data is used.

## 6. Known design limits

1. Dedup state is per run: re-ingesting the same files in a second run produces duplicate Parquet rows. Use `--replace` or a clean directory before reloading.
2. 64-bit hash collisions could drop a unique row (about 1e-6 probability at 5M rows).
3. `source_row` is the row ordinal among rows the parser accepted, so it can be lower than the physical line number when malformed lines precede it.
4. CSV with a UTF-8 BOM is handled for the header; other encodings are unsupported.
5. NDJSON is read with the Python `json` module, which is slower than the CSV/Parquet paths.
6. No currency conversion: multi-currency totals stay separate.
