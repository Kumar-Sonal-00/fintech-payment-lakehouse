from pathlib import Path

from pyspark.sql import functions as F
from src.transformations.bronze_to_silver import clean_and_quarantine_payments

SAMPLE_DATA_DIR = Path(__file__).resolve().parents[1] / "sample_data"


def test_clean_and_quarantine_payments(spark):
    raw_df = spark.read.json(str(SAMPLE_DATA_DIR / "payments_batch_01.json"))

    silver_df, quarantine_df = clean_and_quarantine_payments(raw_df)

    silver_rows = {row["event_id"]: row for row in silver_df.collect()}
    quarantine_rows = {row["event_id"]: row for row in quarantine_df.collect()}

    # Valid + deduplicated events: PAY-1001, PAY-1002 (v2 wins), PAY-1003
    assert set(silver_rows.keys()) == {"PAY-1001", "PAY-1002", "PAY-1003"}
    assert silver_rows["PAY-1002"]["status"] == "CAPTURED"
    assert silver_rows["PAY-1002"]["event_version"] == 2
    assert float(silver_rows["PAY-1002"]["amount_clean"]) == 499.0

    # Quarantined bad events: PAY-1004 (negative amount), PAY-1005 (null merchant), PAY-1006 (JPY)
    assert set(quarantine_rows.keys()) == {"PAY-1004", "PAY-1005", "PAY-1006"}
    assert quarantine_rows["PAY-1004"]["quarantine_reason"] == "INVALID_AMOUNT"
    assert quarantine_rows["PAY-1005"]["quarantine_reason"] == "MISSING_MERCHANT_ID"
    assert quarantine_rows["PAY-1006"]["quarantine_reason"] == "UNSUPPORTED_CURRENCY"


def test_null_empty_and_whitespace_currency_quarantined(spark):
    rows = [
        ("PAY-CURR-NONE", "M101", 100.0, None, "2026-11-01T13:30:00Z", 1, "CAPTURED"),
        ("PAY-CURR-EMPTY", "M101", 100.0, "", "2026-11-01T13:31:00Z", 1, "CAPTURED"),
        ("PAY-CURR-SPACE", "M101", 100.0, "   ", "2026-11-01T13:32:00Z", 1, "CAPTURED"),
    ]
    columns = [
        "event_id",
        "merchant_id",
        "amount",
        "currency",
        "event_ts",
        "event_version",
        "status",
    ]
    raw_df = spark.createDataFrame(rows, columns).withColumn(
        "_ingested_at", F.to_timestamp(F.lit("2026-11-01T13:35:00Z"))
    )

    silver_df, quarantine_df = clean_and_quarantine_payments(raw_df)

    assert silver_df.count() == 0
    quarantine_rows = {row["event_id"]: row for row in quarantine_df.collect()}
    assert set(quarantine_rows.keys()) == {"PAY-CURR-NONE", "PAY-CURR-EMPTY", "PAY-CURR-SPACE"}
    assert quarantine_rows["PAY-CURR-NONE"]["quarantine_reason"] == "UNSUPPORTED_CURRENCY"
    assert quarantine_rows["PAY-CURR-EMPTY"]["quarantine_reason"] == "UNSUPPORTED_CURRENCY"
    assert quarantine_rows["PAY-CURR-SPACE"]["quarantine_reason"] == "UNSUPPORTED_CURRENCY"