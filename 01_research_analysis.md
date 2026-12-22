# Research Analysis Report

**Project:** FinOpsFlow, Week 1: Billing Ingestion and OLAP Infrastructure

## 1. Scope and honesty statement

The task asked for the supplied research report and the existing GitHub repository to be read first. **Neither was available in this session**: no file was attached and no repository URL was given. Nothing in this document is taken from them, and nothing about them is invented. Items that depend on them are listed under *Unresolved questions* (section 7). Everything else was derived from the Week 1 specification and from official vendor documentation read during this session.

Each statement below is labelled:

- **[Verified]**: confirmed against an official source read in this session (cited).
- **[Assumption]**: an engineering decision made to proceed; reversible.
- **[Proposal]**: an improvement suggested for later weeks.
- **[Unverified]**: from background knowledge, not re-checked here. Treat with caution.

## 2. Source data formats

### AWS Cost and Usage Reports

- **[Verified]** `line_item_unblended_cost` is the unblended rate multiplied by usage amount, and its documented type is `double`. `line_item_usage_account_id` is a string identifying the account that used the line item; in an organization it can be the management or a member account. [AWS Data Exports, line item columns](https://docs.aws.amazon.com/cur/latest/userguide/table-dictionary-cur2-line-item.html)
- **[Verified]** Usage start and end dates are UTC, formatted `YYYY-MM-DDTHH:mm:ssZ`, start inclusive and end exclusive (same page).
- **[Verified]** `line_item_resource_id` is optional (only present if the export includes resource IDs) and is blank for usage types not tied to an instantiated host, such as data transfer and API requests, and for line item types such as discounts, credits and taxes (same page).
- **[Verified]** Because costs are documented as `double`, a Parquet CUR will deliver floating-point costs. The pipeline therefore converts floats to fixed-point decimals at the boundary instead of trusting float arithmetic.
- **[Assumption]** Both naming styles occur in practice (`lineItem/UnblendedCost` in CSV, `line_item_unblended_cost` in Parquet). Normalising header names (lower-case, strip punctuation) makes both resolve to one key. Only the underscore style was verified in the documentation read; the slash style is used in the mock data from background knowledge **[Unverified]**.

### Azure cost details

- **[Verified]** The EA and MCA cost-detail schemas differ in field naming and availability. `SubscriptionId` and `SubscriptionName` exist in both; `CostInBillingCurrency` is "cost of the charge in the billing currency **before credits or taxes**"; `BillingCurrencyCode` carries the currency; `ResourceId` identifies the ARM resource. The legacy field `PreTaxCost` and `Cost` (EA, pay-as-you-go) map to the same concept. [Understand cost details fields](https://learn.microsoft.com/azure/cost-management-billing/automate/understand-usage-details-fields), [EA schema](https://learn.microsoft.com/en-us/azure/cost-management-billing/dataset-schema/cost-usage-details-ea), [MCA schema](https://learn.microsoft.com/en-us/azure/cost-management-billing/dataset-schema/cost-usage-details-mca)
- **[Verified]** MCA files use camelCase names (for example `costInBillingCurrency`, `resourceLocation`) while EA uses PascalCase (same sources). Case-insensitive, punctuation-insensitive matching handles both.
- **[Verified, important]** Azure's cost is *before credits or taxes*, whereas AWS unblended cost is rate x usage and AWS exports separate tax/credit line items. The two cost columns are **not strictly like-for-like**. This is an unresolved semantic question for cross-cloud comparison (section 7).

## 3. Storage and OLAP technology

### Parquet

- **[Verified]** DuckDB reads and writes Parquet, pushes filters and projections into the Parquet scan, and can skip parts of a file using zonemaps when the file contains them. [DuckDB Parquet overview](https://duckdb.org/docs/2.0/data/parquet/overview)
- **[Assumption]** zstd compression with ~250k-row row groups balances size, scan speed and memory. Measured result: 6x to 7x smaller than the raw CSV/JSON (see benchmark report).

### DuckDB vs ClickHouse

| Criterion (from the spec) | DuckDB | ClickHouse |
|---|---|---|
| Millions of rows | Handled: measured 5M rows loaded and queried in this repo | Designed for far larger volumes **[Unverified]** |
| Fast aggregations | Columnar, vectorised: measured tens of ms on rollups at 5M rows | Also columnar and very fast **[Unverified]** |
| Low hardware requirements | In-process library, no server; ran on 1 vCPU / 4 GB | Typically a server process with more operational overhead **[Unverified]** |
| Local development | `pip install duckdb`, one file | Needs a server or container **[Unverified]** |
| Python and Parquet integration | Native, zero-copy Arrow | Supported through drivers/table functions **[Unverified]** |
| Scalability | Single node; limited by one machine | Distributed clustering available **[Unverified]** |

**Decision [Assumption, supported by measurement]:** DuckDB for Week 1. The requirements stress low hardware, local development and Parquet integration, and the measured performance met every query target comfortably. ClickHouse remains the natural option if data outgrows a single machine, or if concurrent multi-user dashboards are needed. ClickHouse was **not** installed or benchmarked, so the comparison column for it is background knowledge only.

## 4. Approaches compared for the pipeline

| Option | Pros | Cons | Verdict |
|---|---|---|---|
| Pandas, chunked | Familiar | Float/object dtype pitfalls for money, slower, higher memory | Rejected |
| Polars lazy/streaming | Fast, good streaming | Extra dependency; fine-grained row-level reject accounting is more awkward | Viable alternative |
| **PyArrow batches + vectorised compute** | True streaming, decimal128 native, direct Parquet writer, no extra engine | Lower-level API | **Chosen** |
| DuckDB `COPY` only | Very fast, minimal code | Weaker per-row reject reasons, quarantine and reconciliation control | Used for verification and loading only |

## 5. Technical risks and mitigations

| Risk | Mitigation in this build |
|---|---|
| Float rounding in money | DECIMAL(28,10) end to end; floats converted via decimal; exactness test (`0.1 + 0.2 = 0.3`) |
| Schema drift between EA/MCA/CUR versions | Alias table in `config/mappings.yaml`, no code change to add aliases |
| Ambiguous dates (dd/mm vs mm/dd) | Month-first assumed and documented; unparseable dates are rejected, never guessed |
| One bad file stopping a run | Per-file isolation; failures reported, run continues |
| Silent data loss | Row accounting and cost reconciliation per currency, verified against the Parquet files via an independent DuckDB sum |
| Memory blow-up | Batch streaming; dedup state is 8 bytes/row |
| Hash collision in dedup | 64-bit content hash; probability for 5M rows is about 1e-6 (documented, see limitations) |

## 6. Proposed improvements (later weeks)

1. **[Proposal]** Map the canonical schema to the FOCUS specification columns explicitly and validate against it. The current schema uses FOCUS-style names for a subset but **does not claim FOCUS conformance**.
2. **[Proposal]** Persist dedup state (or use a staging table) so duplicates across separate runs are detected.
3. **[Proposal]** Incremental loads keyed by `run_id` instead of full rebuild.
4. **[Proposal]** Currency conversion table; today totals are per currency and never summed across currencies.
5. **[Proposal]** Treat AWS tax/credit lines and Azure "before credits or taxes" consistently.

## 7. Unresolved questions

1. What does the supplied research report require that this specification does not? (not read)
2. What does the existing repository contain (modules, conventions, dependencies)? (not read)
3. Is full FOCUS 1.0 column conformance required in Week 1, or only standardisation of AWS and Azure into a common schema?
4. How should cost semantics differ between providers (credits, taxes, amortised vs unblended)?
5. Is dd/mm/yyyy ever expected in the real Azure exports?

## 8. References

- AWS Data Exports, line item columns: https://docs.aws.amazon.com/cur/latest/userguide/table-dictionary-cur2-line-item.html
- Azure cost details fields: https://learn.microsoft.com/azure/cost-management-billing/automate/understand-usage-details-fields
- Azure EA schema: https://learn.microsoft.com/en-us/azure/cost-management-billing/dataset-schema/cost-usage-details-ea
- Azure MCA schema: https://learn.microsoft.com/en-us/azure/cost-management-billing/dataset-schema/cost-usage-details-mca
- DuckDB Parquet: https://duckdb.org/docs/2.0/data/parquet/overview
- Not fetched this session: Apache Parquet format specification, ClickHouse documentation, FOCUS specification.
