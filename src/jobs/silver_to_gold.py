from __future__ import annotations

import argparse
from pathlib import Path

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from src.transformations.silver_to_gold import (apply_merchant_scd2,
                                                build_fact_payments,
                                                build_merchant_scd2_updates)

REPO_ROOT = Path(__file__).resolve().parents[2]


def _get_spark(app_name: str = "FintechSilverToGold", lakehouse_dir: Path | None = None) -> SparkSession:
    ivy_dir = (lakehouse_dir or (REPO_ROOT / "lakehouse")) / ".ivy"
    ivy_dir.mkdir(parents=True, exist_ok=True)
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[1]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.jars.ivy", str(ivy_dir))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.ui.enabled", "false")
    )
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    return session


def run_silver_to_gold(
    silver_delta_path: Path,
    merchants_snapshot_path: Path,
    dim_merchant_delta_path: Path,
    fact_payments_delta_path: Path,
    run_ts: str = "2026-11-01T09:00:00Z",
    spark: SparkSession | None = None,
) -> None:
    owns_session = spark is None
    session = spark or _get_spark(lakehouse_dir=dim_merchant_delta_path.parents[1])
    try:
        snapshot_df = session.read.option("header", True).csv(str(merchants_snapshot_path))

        if not DeltaTable.isDeltaTable(session, str(dim_merchant_delta_path)):
            init_dim = build_merchant_scd2_updates(None, snapshot_df, run_ts).drop("merge_key")
            init_dim.write.format("delta").mode("overwrite").save(str(dim_merchant_delta_path))
        else:
            dim_table = DeltaTable.forPath(session, str(dim_merchant_delta_path))
            apply_merchant_scd2(dim_table, snapshot_df, run_ts)

        dim_df = session.read.format("delta").load(str(dim_merchant_delta_path))
        silver_df = session.read.format("delta").load(str(silver_delta_path))
        fact_df = build_fact_payments(silver_df, dim_df)
        fact_df.write.format("delta").mode("overwrite").save(str(fact_payments_delta_path))

        dim_df.select(
            "merchant_id",
            "merchant_name",
            "tier",
            "risk_rating",
            "fee_bps",
            "country_code",
            "is_current",
        ).show(truncate=False)

        session.read.format("delta").load(str(fact_payments_delta_path)).show(truncate=False)
    finally:
        if owns_session:
            session.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Fintech Silver-to-Gold pipeline.")
    parser.add_argument(
        "--lakehouse-dir",
        type=Path,
        default=REPO_ROOT / "lakehouse",
    )
    parser.add_argument(
        "--merchants-path",
        type=Path,
        default=REPO_ROOT / "sample_data" / "merchants_snapshot.csv",
    )
    parser.add_argument(
        "--run-ts",
        type=str,
        default="2026-11-01T09:00:00Z",
    )
    args = parser.parse_args()

    run_silver_to_gold(
        silver_delta_path=args.lakehouse_dir / "silver" / "payments",
        merchants_snapshot_path=args.merchants_path,
        dim_merchant_delta_path=args.lakehouse_dir / "gold" / "dim_merchant",
        fact_payments_delta_path=args.lakehouse_dir / "gold" / "fact_payments",
        run_ts=args.run_ts,
    )


if __name__ == "__main__":
    main()