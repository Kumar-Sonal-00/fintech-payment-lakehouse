from decimal import Decimal
from pathlib import Path
from delta.tables import DeltaTable
from src.transformations.silver_to_gold import (
    apply_merchant_scd2,
    build_fact_payments,
    build_merchant_scd2_updates,
)

SAMPLE_DATA_DIR = Path(__file__).resolve().parents[1] / "sample_data"


def test_apply_merchant_scd2_real_delta_merge_and_point_in_time(spark, tmp_path):
    delta_path = str(tmp_path / "dim_merchant")
    batch1 = spark.read.option("header", True).csv(str(SAMPLE_DATA_DIR / "merchants_snapshot.csv"))
    batch2 = spark.read.option("header", True).csv(str(SAMPLE_DATA_DIR / "merchants_snapshot_batch2.csv"))

    # Initial Delta table load at 2026-11-01T09:00:00Z
    init_df = build_merchant_scd2_updates(None, batch1, "2026-11-01T09:00:00Z").drop("merge_key")
    init_df.write.format("delta").mode("overwrite").save(delta_path)

    # Apply batch2 via real Delta MERGE at 2026-11-02T09:00:00Z
    delta_table = DeltaTable.forPath(spark, delta_path)
    apply_merchant_scd2(delta_table, batch2, "2026-11-02T09:00:00Z")

    dim_df = spark.read.format("delta").load(delta_path)
    assert dim_df.filter("merchant_id = 'M101' AND is_current = true").count() == 1

    m102_rows = dim_df.filter("merchant_id = 'M102'").collect()
    assert len(m102_rows) == 2
    closed_m102 = [r for r in m102_rows if not r["is_current"]][0]
    active_m102 = [r for r in m102_rows if r["is_current"]][0]
    assert closed_m102["effective_to"] is not None
    assert active_m102["effective_to"] is None
    assert active_m102["fee_bps"] == 185

    sample_silver = spark.createDataFrame(
        [
            ("PAY-BEFORE", "M102", "CAPTURED", "INR", Decimal("1000.0000"), "2026-11-01T12:00:00Z", "2026-11-01"),
            ("PAY-AFTER", "M102", "CAPTURED", "INR", Decimal("1000.0000"), "2026-11-02T10:00:00Z", "2026-11-02"),
            ("PAY-UNMATCHED", "M999", "CAPTURED", "INR", Decimal("500.0000"), "2026-11-02T10:05:00Z", "2026-11-02"),
        ],
        ["event_id", "merchant_id", "status", "currency", "amount_clean", "event_ts_parsed", "event_date"],
    )

    facts = {r["event_id"]: r for r in build_fact_payments(sample_silver, dim_df).collect()}
    assert facts["PAY-BEFORE"]["is_matched_merchant"] is True
    assert facts["PAY-BEFORE"]["estimated_fee_amount"] == Decimal("15.0000")

    assert facts["PAY-AFTER"]["is_matched_merchant"] is True
    assert facts["PAY-AFTER"]["estimated_fee_amount"] == Decimal("18.5000")

    assert facts["PAY-UNMATCHED"]["is_matched_merchant"] is False
    assert facts["PAY-UNMATCHED"]["estimated_fee_amount"] is None
