from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from src.common.dq_checks import require_columns

ALLOWED_CURRENCIES = ["USD", "INR", "EUR", "GBP"]
REQUIRED_PAYMENT_COLS = [
    "event_id",
    "event_version",
    "merchant_id",
    "amount",
    "currency",
    "status",
    "event_ts",
    "_ingested_at",
]


def clean_and_quarantine_payments(raw_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    require_columns(raw_df, REQUIRED_PAYMENT_COLS)

    flagged_df = raw_df.withColumn(
        "quarantine_reason",
        F.when(F.col("event_id").isNull(), "MISSING_EVENT_ID")
        .when(F.col("merchant_id").isNull(), "MISSING_MERCHANT_ID")
        .when(F.col("amount").isNull() | (F.col("amount") <= 0), "INVALID_AMOUNT")
        .when(~F.col("currency").isin(ALLOWED_CURRENCIES), "UNSUPPORTED_CURRENCY")
        .when(F.col("event_ts").isNull(), "MISSING_EVENT_TS")
        .otherwise(F.lit(None)),
    )

    quarantine_df = flagged_df.filter(F.col("quarantine_reason").isNotNull())
    valid_df = flagged_df.filter(F.col("quarantine_reason").isNull()).drop("quarantine_reason")

    dedup_window = Window.partitionBy("event_id").orderBy(
        F.col("event_version").cast("long").desc_nulls_last(),
        F.col("_ingested_at").desc_nulls_last(),
    )

    silver_df = (
        valid_df.withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .withColumn("event_ts_parsed", F.to_timestamp("event_ts"))
        .withColumn("event_date", F.to_date("event_ts_parsed"))
        .withColumn("amount_clean", F.col("amount").cast("decimal(18,4)"))
    )

    return silver_df, quarantine_df