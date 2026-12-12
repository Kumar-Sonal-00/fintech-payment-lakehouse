from typing import Iterable

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def require_columns(df: DataFrame, required_cols: Iterable[str]) -> None:
    missing = [col for col in required_cols if col not in df.columns]
    if missing:
        raise ValueError(f"Missing required columns: {missing}")


def non_null_violation_count(df: DataFrame, col_name: str) -> int:
    require_columns(df, [col_name])
    return df.filter(F.col(col_name).isNull()).count()


def positive_amount_violation_count(df: DataFrame, col_name: str = "amount") -> int:
    require_columns(df, [col_name])
    return df.filter(F.col(col_name).isNull() | (F.col(col_name) <= 0)).count()