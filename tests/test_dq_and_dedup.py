from pathlib import Path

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