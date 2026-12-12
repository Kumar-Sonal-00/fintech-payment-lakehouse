CREATE SCHEMA IF NOT EXISTS fintech_dev.bronze;
CREATE SCHEMA IF NOT EXISTS fintech_dev.silver;
CREATE SCHEMA IF NOT EXISTS fintech_dev.gold;

CREATE TABLE IF NOT EXISTS fintech_dev.silver.payments_clean (
  event_id STRING,
  event_version BIGINT,
  merchant_id STRING,
  amount DECIMAL(18, 4),
  amount_clean DECIMAL(18, 4),
  currency STRING,
  status STRING,
  event_ts STRING,
  event_ts_parsed TIMESTAMP,
  event_date DATE,
  _ingested_at STRING
)
USING DELTA
PARTITIONED BY (event_date);

CREATE TABLE IF NOT EXISTS fintech_dev.silver.quarantine_payment_events (
  event_id STRING,
  event_version BIGINT,
  merchant_id STRING,
  amount DECIMAL(18, 4),
  currency STRING,
  status STRING,
  event_ts STRING,
  _ingested_at STRING,
  quarantine_reason STRING
)
USING DELTA;

CREATE TABLE IF NOT EXISTS fintech_dev.gold.dim_merchant (
  merchant_id STRING,
  merchant_name STRING,
  tier STRING,
  risk_rating STRING,
  fee_bps INT,
  country_code STRING,
  attr_hash STRING,
  effective_from TIMESTAMP,
  effective_to TIMESTAMP,
  is_current BOOLEAN
)
USING DELTA;

CREATE TABLE IF NOT EXISTS fintech_dev.gold.fact_payments (
  event_id STRING,
  merchant_id STRING,
  merchant_tier STRING,
  merchant_risk_rating STRING,
  merchant_fee_bps INT,
  status STRING,
  currency STRING,
  amount_clean DECIMAL(18, 4),
  estimated_fee_amount DECIMAL(18, 4),
  event_ts_parsed TIMESTAMP,
  event_date DATE
)
USING DELTA;

-- Example Unity Catalog governance statements (adjust catalog/group names as needed):
-- GRANT SELECT ON SCHEMA fintech_dev.gold TO `bi_analysts`;
-- OPTIMIZE fintech_dev.gold.fact_payments ZORDER BY (merchant_id, event_date);