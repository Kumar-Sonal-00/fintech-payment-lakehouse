from decimal import Decimal

from delta.tables import DeltaTable
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_merchant_scd2_updates(
    current_dim_df: DataFrame | None,
    merchant_snapshot_df: DataFrame,
    run_ts: str,
) -> DataFrame:
    tracked_cols = ["merchant_name", "tier", "risk_rating", "fee_bps", "country_code"]

    staged_source = (
        merchant_snapshot_df.select("merchant_id", *tracked_cols)
        .dropDuplicates(["merchant_id"])
        .withColumn("fee_bps", F.col("fee_bps").cast("int"))
        .withColumn(
            "attr_hash",
            F.sha2(
                F.concat_ws(
                    "||",
                    *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in tracked_cols],
                ),
                256,
            ),
        )
    )

    run_ts_expr = F.to_timestamp(F.lit(run_ts))

    if current_dim_df is None:
        return staged_source.select(
            F.lit(None).cast("string").alias("merge_key"),
            "merchant_id",
            "merchant_name",
            "tier",
            "risk_rating",
            "fee_bps",
            "country_code",
            "attr_hash",
            run_ts_expr.alias("effective_from"),
            F.lit(None).cast("timestamp").alias("effective_to"),
            F.lit(True).alias("is_current"),
        )

    active_target = current_dim_df.filter(F.col("is_current") == F.lit(True))

    closed_rows = (
        staged_source.alias("src")
        .join(active_target.alias("tgt"), on="merchant_id", how="inner")
        .filter(F.col("src.attr_hash") != F.col("tgt.attr_hash"))
        .select(
            F.col("merchant_id").alias("merge_key"),
            F.col("tgt.merchant_id"),
            F.col("tgt.merchant_name"),
            F.col("tgt.tier"),
            F.col("tgt.risk_rating"),
            F.col("tgt.fee_bps"),
            F.col("tgt.country_code"),
            F.col("tgt.attr_hash"),
            F.col("tgt.effective_from"),
            run_ts_expr.alias("effective_to"),
            F.lit(False).alias("is_current"),
        )
    )

    new_or_changed_rows = (
        staged_source.alias("src")
        .join(active_target.alias("tgt"), on="merchant_id", how="left")
        .filter(F.col("tgt.merchant_id").isNull() | (F.col("src.attr_hash") != F.col("tgt.attr_hash")))
        .select(
            F.lit(None).cast("string").alias("merge_key"),
            F.col("src.merchant_id"),
            F.col("src.merchant_name"),
            F.col("src.tier"),
            F.col("src.risk_rating"),
            F.col("src.fee_bps"),
            F.col("src.country_code"),
            F.col("src.attr_hash"),
            run_ts_expr.alias("effective_from"),
            F.lit(None).cast("timestamp").alias("effective_to"),
            F.lit(True).alias("is_current"),
        )
    )

    return closed_rows.unionByName(new_or_changed_rows)


def apply_merchant_scd2(target_table: DeltaTable, merchant_snapshot_df: DataFrame, run_ts: str) -> None:
    updates_df = build_merchant_scd2_updates(target_table.toDF(), merchant_snapshot_df, run_ts)

    target_table.alias("tgt").merge(
        updates_df.alias("upd"),
        "tgt.merchant_id = upd.merge_key AND tgt.is_current = true",
    ).whenMatchedUpdate(
        set={
            "effective_to": "upd.effective_to",
            "is_current": "upd.is_current",
        }
    ).whenNotMatchedInsert(
        condition="upd.merge_key IS NULL",
        values={
            "merchant_id": "upd.merchant_id",
            "merchant_name": "upd.merchant_name",
            "tier": "upd.tier",
            "risk_rating": "upd.risk_rating",
            "fee_bps": "upd.fee_bps",
            "country_code": "upd.country_code",
            "attr_hash": "upd.attr_hash",
            "effective_from": "upd.effective_from",
            "effective_to": "upd.effective_to",
            "is_current": "upd.is_current",
        },
    ).execute()


def build_fact_payments(silver_payments_df: DataFrame, dim_merchant_df: DataFrame) -> DataFrame:
    current_merchants = (
        dim_merchant_df.filter(F.col("is_current") == F.lit(True))
        .select(
            "merchant_id",
            F.col("tier").alias("merchant_tier"),
            F.col("risk_rating").alias("merchant_risk_rating"),
            F.col("fee_bps").alias("merchant_fee_bps"),
        )
    )

    fee_rate = F.coalesce(F.col("m.merchant_fee_bps").cast("decimal(10,0)"), F.lit(0)) / F.lit(Decimal("10000"))

    return (
        silver_payments_df.alias("p")
        .join(current_merchants.alias("m"), on="merchant_id", how="left")
        .withColumn(
            "estimated_fee_amount",
            F.round(F.col("p.amount_clean").cast("decimal(18,4)") * fee_rate, 4).cast("decimal(18,4)"),
        )
        .select(
            "p.event_id",
            "p.merchant_id",
            "m.merchant_tier",
            "m.merchant_risk_rating",
            "p.status",
            "p.currency",
            F.col("p.amount_clean").cast("decimal(18,4)").alias("amount_clean"),
            "estimated_fee_amount",
            "p.event_ts_parsed",
            "p.event_date",
        )
    )
