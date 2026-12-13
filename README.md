# Fintech Payment & Settlement Lakehouse

[![CI - Test & Validate Bundle](https://github.com/Kumar-Sonal-00/fintech-payment-lakehouse/actions/workflows/ci-validate.yml/badge.svg)](https://github.com/Kumar-Sonal-00/fintech-payment-lakehouse/actions/workflows/ci-validate.yml)

Primary Databricks & Delta Lake portfolio project in this collection, demonstrating Medallion ETL, quarantine routing, deterministic deduplication, hash-based SCD Type 2 merchant tracking, exact decimal fee calculations, and Databricks Asset Bundles.

## About the Project

In fintech payment and settlement pipelines, two operational challenges come up constantly:

1. **Dirty or duplicate event streams:** Upstream payment gateways and event producers can emit malformed or invalid transactions—such as non-positive/invalid amounts (`INVALID_AMOUNT`), missing merchant identifiers (`MISSING_MERCHANT_ID`), or unsupported currencies (`UNSUPPORTED_CURRENCY`)—as well as duplicate or out-of-order retries for the same `event_id`. Aborting an entire batch on a bad record delays settlement reporting, while blindly ingesting duplicates inflates transaction volume and revenue.
2. **Mutable merchant terms over time:** Merchants change `tier`, `risk_rating`, `fee_bps`, `merchant_name`, and `country_code` across snapshots. Overwriting dimension attributes in place rewrites history and makes historical fee calculations inaccurate.

This project implements a **Fintech Payment & Settlement Lakehouse** using **PySpark**, **Delta Lake**, **SQL**, **Databricks Asset Bundles**, and **GitHub Actions** CI to address both problems cleanly across a **Medallion Architecture** with explicit quarantine routing and **Slowly Changing Dimension Type 2 (SCD2)** tracking.

## Architecture & How the Pipeline Works

The lakehouse uses a **Medallion Architecture** with explicit quarantine routing so bad records are isolated with reason codes while valid payments continue through enrichment and dimensional modeling:

    [Raw Payment Events & Merchant Snapshots]
                        │
                        ▼
            ┌───────────────────────┐
            │   Bronze (Raw Delta)  │  <- Raw ingestion & source metadata
            └───────────┬───────────┘
                        │
                ┌───────┴───────┐
                ▼               ▼
        ┌───────────────┐ ┌─────────────────────────┐
        │ Silver        │ │ Quarantine Dataset      │
        │ (Cleaned &    │ │ (quarantine_reason:     │
        │  Deduplicated)│ │  INVALID_AMOUNT,        │
        └───────┬───────┘ │  MISSING_MERCHANT_ID,   │
                │         │  UNSUPPORTED_CURRENCY)  │
                ▼         └─────────────────────────┘
        ┌───────────────────────────────────────────┐
        │ Gold (Dimensional Model + SCD Type 2)     │
        │ - SCD Type 2 merchant dimension history   │
        │ - Enriched payment facts & fee estimates  │
        └───────────────────┬───────────────────────┘
                            │
                            ▼
             [Settlement, Finance, Risk & BI]

- **Bronze -> Silver (`src/transformations/bronze_to_silver.py`):** Evaluates incoming payment events against data quality checks, routes invalid rows to quarantine with explicit `quarantine_reason` codes (`INVALID_AMOUNT`, `MISSING_MERCHANT_ID`, `UNSUPPORTED_CURRENCY`) without failing the batch, and deduplicates valid events deterministically by `event_id` (`event_version` descending, `_ingested_at` descending) so the latest valid version is retained.
- **Silver -> Gold (`src/transformations/silver_to_gold.py`):** Normalizes merchant snapshot batches (`merchants_snapshot.csv`, `merchants_snapshot_batch2.csv`), computes a SHA-256 `attr_hash` across tracked fields (`merchant_name`, `tier`, `risk_rating`, `fee_bps`, `country_code`), generates SCD Type 2 delta rows (`is_current`, `effective_from`, `effective_to`, `merge_key`) for Delta `MERGE` (`apply_merchant_scd2`), and enriches Silver payment events with current merchant attributes and `estimated_fee_amount` using exact `DECIMAL(18, 4)` arithmetic.
- **DDL, Bundles & CI (`sql/`, `databricks.yml`, `resources/`, `.github/workflows/`):** Defines target Lakehouse tables and schemas, configures Databricks Asset Bundles (`resources/lakehouse_etl_job.yml`), and runs automated CI checks alongside `pytest` unit tests and synthetic fixtures in `sample_data/`.

For deeper design notes, see `docs/architecture.md`.

## Sample Fixture & Test Verification

Verified locally with `pytest` and in GitHub Actions CI on synthetic fixtures in `sample_data/`:

- **Payments fixture (`sample_data/payments_batch_01.json`):** `7` raw input records -> `3` unique valid events promoted to Silver (`PAY-1001`, `PAY-1002` deduplicated to `event_version = 2`, `PAY-1003`) and `3` quarantined records (`PAY-1004` `INVALID_AMOUNT`, `PAY-1005` `MISSING_MERCHANT_ID`, `PAY-1006` `UNSUPPORTED_CURRENCY`).
- **Merchant SCD2 & fact enrichment (`tests/test_scd2.py`):** Tracks initial snapshot (`4` active merchants), closes changed rows (`effective_to` populated, `is_current = false`) and inserts updated active rows on snapshot changes (`M102` tier/fee update), keeps unchanged merchants active (`M101`), and computes `estimated_fee_amount` in `DECIMAL(18, 4)`.
- **Automated CI (`.github/workflows/ci-validate.yml`):** Runs `pytest` unit tests and offline bundle YAML validation on pushes and pull requests to `main`, plus live `databricks bundle validate -t dev --strict` when `DATABRICKS_HOST` and `DATABRICKS_TOKEN` secrets are configured.

## Repository Structure

    ├── .github/workflows/       # GitHub Actions CI validation workflows
    ├── docs/                    # Architecture and design documentation
    ├── resources/               # Databricks Asset Bundle job/resource definitions
    ├── sample_data/             # Synthetic JSON & CSV fixtures for unit tests
    ├── sql/                     # Warehouse and Lakehouse SQL DDL scripts
    ├── src/
    │   ├── common/              # Shared helpers and DQ utilities
    │   └── transformations/     # Bronze-to-Silver and Silver-to-Gold PySpark pipelines
    ├── tests/                   # PyTest unit tests for DQ, deduplication, SCD2 & facts
    ├── databricks.yml           # Databricks Asset Bundle root configuration
    ├── LICENSE                  # Repository license
    └── README.md

## Running Unit Tests Locally

### Linux / macOS / CI

    export PYTHONPATH=.
    pytest -v

### Windows (PowerShell)

    $env:PYTHONPATH = "."
    $env:JAVA_HOME = "<path-to-jdk-17>"
    $env:HADOOP_HOME = "<path-to-hadoop>"
    $env:SPARK_LOCAL_IP = "127.0.0.1"
    $env:PYSPARK_PYTHON = "<path-to-python>"
    $env:PYSPARK_DRIVER_PYTHON = "<path-to-python>"
    python -m pytest -v

(Note: Datasets in `sample_data/` are synthetic test fixtures created for local verification and portfolio demonstration.)

## Execution & Gold Output

![Local Test Suite Run](docs/images/workflow_run.png)

![Gold Dimension & Fact Output](docs/images/gold_tables.png)
