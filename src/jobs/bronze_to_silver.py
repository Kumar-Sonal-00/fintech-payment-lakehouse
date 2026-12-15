from __future__ import annotations

import argparse
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from src.transformations.bronze_to_silver import clean_and_quarantine_payments

REPO_ROOT = Path(__file__).resolve().parents[2]


def _get_spark(app_name: str = "FintechBronzeToSilver", lakehouse_dir: Path | None = None) -> SparkSession:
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


def run_bronze_to_silver(
    input_path: Path,
    bronze_delta_path: Path,
    silver_delta_path: Path,
    quarantine_delta_path: Path,
    spark: SparkSession | None = None,
) -> None:
    owns_session = spark is None
    session = spark or _get_spark(lakehouse_dir=bronze_delta_path.parents[1])
    try:
        raw_df = session.read.json(str(input_path))
        raw_df.write.format("delta").mode("overwrite").save(str(bronze_delta_path))

        silver_df, quarantine_df = clean_and_quarantine_payments(raw_df)
        silver_df.write.format("delta").mode("overwrite").save(str(silver_delta_path))
        quarantine_df.write.format("delta").mode("overwrite").save(str(quarantine_delta_path))
    finally:
        if owns_session:
            session.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Fintech Bronze-to-Silver pipeline.")
    parser.add_argument(
        "--input-path",
        type=Path,
        default=REPO_ROOT / "sample_data" / "payments_batch_01.json",
    )
    parser.add_argument(
        "--lakehouse-dir",
        type=Path,
        default=REPO_ROOT / "lakehouse",
    )
    args = parser.parse_args()

    run_bronze_to_silver(
        input_path=args.input_path,
        bronze_delta_path=args.lakehouse_dir / "bronze" / "payments",
        silver_delta_path=args.lakehouse_dir / "silver" / "payments",
        quarantine_delta_path=args.lakehouse_dir / "quarantine" / "payments",
    )


if __name__ == "__main__":
    main()