# Data Pipeline Documentation

## 1. Inputs

| Provider | Format | Header style (examples) | Notes |
|---|---|---|---|
| AWS | CSV | `lineItem/UsageAccountId`, `lineItem/UnblendedCost` | CUR style; extra unmapped columns are ignored |
| AWS | Parquet | `line_item_usage_account_id`, `line_item_unblended_cost` | Typed: double costs, timestamp dates |
| Azure | CSV (EA) | `SubscriptionId`, `CostInBillingCurrency`, `BillingCurrencyCode` | `mm/dd/yyyy` dates |
| Azure | CSV (MCA) | `subscriptionId`, `costInBillingCurrency`, `billingCurrency` | camelCase |
| Azure | NDJSON (legacy) | `SubscriptionGuid`, `PreTaxCost`, `Currency` | ISO timestamps with 7 fractional digits |

`.csv`, `.json`/`.jsonl`/`.ndjson`, `.parquet`, and gzip-compressed CSV (Arrow auto-detects `.gz`) are accepted. Anything else fails that file only.

## 2. Stages

1. **Read** a batch as strings (CSV 16 MiB blocks; NDJSON 100k lines; Parquet 250k rows).
2. **Detect provider** from the first batch's headers.
3. **Normalise** to the canonical schema (alias lookup, timestamps, decimals, categories, hash).
4. **Validate** (five rules, first failing reason recorded).
5. **Deduplicate** valid rows against everything seen so far in the run.
6. **Write** kept rows to Parquet; rejected rows (with raw record) to the rejects Parquet; parser-level malformed lines are counted and sampled.
7. **Reconcile** after files close and write `data/processed/run_reports/<run_id>.json`.

## 3. Canonical field mapping (summary)

| Canonical | AWS source | Azure source |
|---|---|---|
| `billing_account_id` | `bill/PayerAccountId` | `BillingAccountId` / `BillingAccountName` |
| `sub_account_id` | `lineItem/UsageAccountId` | `SubscriptionId` / `SubscriptionGuid` |
| `sub_account_name` | (not in CUR) | `SubscriptionName` |
| `charge_period_start` | `lineItem/UsageStartDate` | `Date` / `UsageDateTime` |
| `billing_period_start` | `bill/BillingPeriodStartDate` (else derived) | `BillingPeriodStartDate` (else derived) |
| `service_name` | `lineItem/ProductCode` | `MeterCategory` / `ServiceName` / `ConsumedService` |
| `resource_id` | `lineItem/ResourceId` | `ResourceId` / `InstanceId` |
| `region` | `product/region` | `ResourceLocation` / `Location` |
| `charge_category` | `lineItem/LineItemType` | `ChargeType` (absent: `usage`) |
| `charge_description` | `lineItem/LineItemDescription` | `MeterName` |
| `usage_quantity` | `lineItem/UsageAmount` | `Quantity` / `UsageQuantity` |
| `billed_cost` | `lineItem/UnblendedCost` | `CostInBillingCurrency` / `PreTaxCost` / `Cost` |
| `billing_currency` | `lineItem/CurrencyCode` | `BillingCurrencyCode` / `Currency` |

The full alias lists are in `config/mappings.yaml`.

## 4. Data quality rules

| Rule | Outcome |
|---|---|
| `sub_account_id` null | reject `missing_account` |
| `service_name` null | reject `missing_service` |
| timestamp unparseable | reject `invalid_timestamp` |
| cost null / non-numeric / out of range | reject `invalid_cost` |
| currency not 3 letters | reject `invalid_currency` |
| row length wrong / bad JSON line | `malformed_row` (count + sample) |
| identical content hash | dropped as duplicate, amount tracked |
| `resource_id`, `region`, `usage_quantity` null | accepted (legitimate for tax, fees, credits) |
| negative cost | accepted (credits, refunds) |
| unknown charge type; unknown service | `other`; category `Other` |

## 5. Outputs

- `data/parquet/billing/{aws,azure}/*.parquet`: canonical data (schema in the Database Schema document).
- `data/processed/rejects/*.rejects.parquet`: `run_id, provider, source_file, source_row, reject_reason, raw_record`.
- `data/processed/run_reports/<run_id>.json`: per-file counts, reject reasons, per-currency reconciliation.

## 6. Running and reading a run report

```bash
python -m finopsflow ingest --input data/raw --parquet data/parquet/billing --replace
cat data/processed/run_reports/*.json | python -m json.tool | less
```

Key fields: `rows_read`, `rows_written`, `duplicates`, `rejected`, `malformed`, `failed_files`, `reconciliation.ok`, and `reconciliation.by_currency.<CUR>.{source,written,duplicates,rejected,parquet_verified}`. Exit code is `0` only when no file failed and reconciliation passed.

## 7. Synthetic data

`python -m finopsflow generate --rows N` writes files under `data/raw/{aws,azure}` plus `manifest.json` with injected defect counts and exact expected totals. Defects: ~0.3% missing cost (half empty, half `N/A`), 0.2% unparseable dates, 0.1% missing account, 1% missing resource id (valid), 0.5% exact duplicate rows, 8% of rows using an alternate timestamp format within the same file, one malformed line per chunk. The CLI `ingest` command ignores `manifest.json`.
