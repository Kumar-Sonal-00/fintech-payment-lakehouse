from pathlib import Path

from pyspark.sql import functions as F
from src.transformations.silver_to_gold import (build_fact_payments,
                                                build_merchant_scd2_updates)

SAMPLE_DATA_DIR = Path(__file__).resolve().parents[1] / "sample_data"


def test_merchant_scd2_and_fact_enrichment(spark):
    batch1 = spark.read.option("header", True).csv(str(SAMPLE_DATA_DIR / "merchants_snapshot.csv"))
    batch2 = spark.read.option("header", True).csv(str(SAMPLE_DATA_DIR / "merchants_snapshot_batch2.csv"))

    dim_v1 = build_merchant_scd2_updates(None, batch1, "2026-11-01T09:00:00Z")
    assert dim_v1.filter("is_current = true").count() == 4

    # build_merchant_scd2_updates returns SCD2 delta rows (closed old row + new active row for M102)
    dim_v2 = build_merchant_scd2_updates(dim_v1, batch2, "2026-11-02T09:00:00Z")

    m102_rows = dim_v2.filter("merchant_id = 'M102'").collect()
    assert len(m102_rows) == 2
    current_m102 = [r for r in m102_rows if r["is_current"]][0]
    closed_m102 = [r for r in m102_rows if not r["is_current"]][0]

    assert current_m102["tier"] == "GOLD"
    assert current_m102["fee_bps"] == 185
    assert current_m102["effective_to"] is None
    assert closed_m102["tier"] == "SILVER"
    assert closed_m102["effective_to"] is not None

    # Simulate applying delta rows onto dim_v1 to verify unchanged merchants (e.g., M101) stay active
    closed_keys = [
        r["merge_key"]
        for r in dim_v2.filter(F.col("merge_key").isNotNull() & (~F.col("is_current"))).select("merge_key").collect()
    ]
    merged_dim_v2 = (
        dim_v1.withColumn(
            "is_current",
            F.when(F.col("merchant_id").isin(closed_keys) & F.col("is_current"), F.lit(False)).otherwise(
                F.col("is_current")
            ),
        )
        .withColumn(
            "effective_to",
            F.when(
                F.col("merchant_id").isin(closed_keys) & F.col("effective_to").isNull(),
                F.to_timestamp(F.lit("2026-11-02T09:00:00Z")),
            ).otherwise(F.col("effective_to")),
        )
        .unionByName(dim_v2.filter(F.col("merge_key").isNull()))
    )

    assert merged_dim_v2.filter("merchant_id = 'M101' AND is_current = true").count() == 1

    # Verify fact enrichment uses updated merchant fee_bps
    sample_silver = spark.createDataFrame(
        [
            ("PAY-2001", "M102", "CAPTURED", "INR", 1000.0, "2026-11-02 10:00:00", "2026-11-02"),
        ],
        ["event_id", "merchant_id", "status", "currency", "amount_clean", "event_ts_parsed", "event_date"],
    )
    fact_df = build_fact_payments(sample_silver, merged_dim_v2).collect()
    assert len(fact_df) == 1
    assert fact_df[0]["merchant_tier"] == "GOLD"
    assert float(fact_df[0]["estimated_fee_amount"]) == 18.5