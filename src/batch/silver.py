"""Rebuild Silver from approved file versions, preserving duplicate rows.

Filter by local pickup time and normalize integer fields without loss. The table is
replaced in full and has no explicit physical partitioning."""

from __future__ import annotations

from datetime import date
from functools import reduce

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from batch.bronze import BRONZE_COLUMNS, LINEAGE_COLUMNS
from batch.config import Config, PublicationBlocked

SILVER_COLUMNS: dict[str, str] = {
    **BRONZE_COLUMNS,
    "passenger_count": "BIGINT",
    "RatecodeID": "BIGINT",
}
BIGINT_LIMIT = float(2**63)


def pickup_between(start: date, end: date) -> Column:
    """Select local New York pickups in [start, end), independent of the Spark time zone."""
    lower = F.lit(f"{start.isoformat()} 00:00:00").cast("timestamp_ntz")
    upper = F.lit(f"{end.isoformat()} 00:00:00").cast("timestamp_ntz")
    pickup = F.col("tpep_pickup_datetime")
    return (pickup >= lower) & (pickup < upper)


def pickup_window(cfg: Config) -> Column:
    return pickup_between(cfg.start, cfg.end)


def version_filter(approved: list[tuple[str, str]]) -> Column:
    if not approved:
        raise PublicationBlocked(["no approved version to rebuild Silver"])
    return reduce(
        lambda a, b: a | b,
        [(F.col("source_file") == filename) & (F.col("sha256") == sha) for filename, sha in approved],
    )


def approved_bronze(spark: SparkSession, cfg: Config, approved: list[tuple[str, str]]) -> DataFrame:
    return spark.table(cfg.bronze).where(version_filter(approved))


def integer_violations() -> dict[str, Column]:
    """Flag fractional, NaN and out-of-range values before converting DOUBLE to BIGINT."""
    checks = {}
    for name, target in SILVER_COLUMNS.items():
        if target == "BIGINT" and BRONZE_COLUMNS[name] == "DOUBLE":
            value = F.col(name)
            checks[name] = value.isNotNull() & (
                F.isnan(value) | (F.abs(value) >= BIGINT_LIMIT) | ((value % 1) != 0)
            )
    return checks


def validate_integers(df: DataFrame) -> None:
    counts = [F.count(F.when(invalid, 1)).alias(name) for name, invalid in integer_violations().items()]
    totals = df.agg(*counts).first().asDict()
    issues = [
        f"{c}: {n} non-integer values; casting to BIGINT would lose information"
        for c, n in totals.items()
        if n
    ]
    if issues:
        raise PublicationBlocked(issues)


def project_silver(df: DataFrame) -> DataFrame:
    columns = [F.col(name).cast(dtype).alias(name) for name, dtype in SILVER_COLUMNS.items()]
    return df.select(*columns, *LINEAGE_COLUMNS)


def current_version(spark: SparkSession, table: str) -> int:
    return int(spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"])


def rebuild_silver(spark: SparkSession, cfg: Config, approved: list[tuple[str, str]]) -> int:
    """Replace Silver and return its Delta version for subsequent validation."""
    source = approved_bronze(spark, cfg, approved).where(pickup_window(cfg))
    validate_integers(source)
    project_silver(source).write.mode("overwrite").saveAsTable(cfg.silver)
    return current_version(spark, cfg.silver)
