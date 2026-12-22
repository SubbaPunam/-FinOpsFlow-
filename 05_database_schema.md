# Database Schema Documentation

Database: DuckDB file (default `data/finopsflow.duckdb`). SQL: `sql/001_schema.sql`, `sql/002_rollups.sql`, `sql/analytics/*.sql`.

## 1. `billing_facts` (one row per billed line item)

| Column | Type | Null | Meaning |
|---|---|---|---|
| provider | VARCHAR | no | `aws` or `azure` |
| billing_account_id | VARCHAR | yes | AWS payer account / Azure billing account |
| sub_account_id | VARCHAR | no | AWS usage account / Azure subscription id |
| sub_account_name | VARCHAR | yes | Azure subscription name (CUR has none) |
| billing_period_start | DATE | no | First day of the billing month |
| charge_period_start | TIMESTAMP | no | Usage start, UTC |
| charge_date | DATE | no | Date part of `charge_period_start` |
| service_name | VARCHAR | no | AWS product code / Azure meter category (raw) |
| service_category | VARCHAR | no | Compute, Storage, Database, Networking, Management, Other |
| resource_id | VARCHAR | yes | ARN / instance id / ARM resource id |
| region | VARCHAR | yes | Provider region name |
| charge_category | VARCHAR | no | usage, tax, fee, credit, refund, purchase, other |
| charge_description | VARCHAR | yes | Line item description / meter name |
| usage_quantity | DECIMAL(28,10) | yes | Usage amount |
| billed_cost | DECIMAL(28,10) | no | Cost in `billing_currency` (negative for credits/refunds) |
| billing_currency | VARCHAR | no | ISO-4217 style code, upper-cased |
| source_file | VARCHAR | no | Input file name |
| source_format | VARCHAR | no | csv / json / parquet |
| source_row | BIGINT | no | Row ordinal within the file (accepted rows) |
| row_hash | UBIGINT | no | 64-bit content hash used for duplicate detection |
| run_id | VARCHAR | no | Ingestion run that produced the row |

Physical design: no indexes (columnar scans plus min/max zonemaps). The table is physically ordered by `(provider, charge_date)` at load.

## 2. `daily_rollup`

Grain: provider x charge_date x billing_currency x sub_account_id x service_name x service_category x charge_category.

| Column | Type |
|---|---|
| provider, billing_currency, sub_account_id, service_name, service_category, charge_category | VARCHAR |
| charge_date | DATE |
| sub_account_name | VARCHAR (`any_value`) |
| billed_cost, usage_quantity | DECIMAL (sums) |
| line_items | BIGINT (count) |

Invariant (tested): `SUM(daily_rollup.billed_cost) = SUM(billing_facts.billed_cost)` and `SUM(line_items) = COUNT(billing_facts)`.

## 3. Analytical queries (`sql/analytics/`)

| Name | Source | Answers |
|---|---|---|
| `cost_by_provider` | rollup | Total cost, line items, accounts, services per provider and currency |
| `daily_spend` | rollup | Daily cost with 7-day trailing average |
| `monthly_spend` | rollup | Monthly cost with month-over-month change and percent |
| `service_cost` | rollup | Cost per service with share of provider total |
| `account_cost` | rollup | Cost per AWS account / Azure subscription |
| `resource_cost` | fact | Top-N resources (`--limit`, default 20) with first/last seen |
| `category_by_provider` | rollup | AWS vs Azure side by side per service category |

Run: `python -m finopsflow query <name> [--limit N]`; `python -m finopsflow query` lists names.

## 4. Rejects Parquet schema

`run_id, provider, source_file, source_row (nullable), reject_reason, raw_record` (all strings except `source_row` int64).

## 5. Sample output (50,000-row sample dataset)

```
provider billing_currency  total_cost  line_items  accounts  services
     aws              USD  32648.75        29820        40         8
   azure              EUR   6892.32         3225         4         8
   azure              USD  31189.66        16655        21         8
```
