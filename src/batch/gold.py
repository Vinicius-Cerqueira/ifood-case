"""Publish Gold from the validated Silver snapshot and keep the publication log.

The persisted events are "validated" before writing Gold and "published" after the write."""

from __future__ import annotations

import json

from pyspark.sql import Row, SparkSession
from pyspark.sql import functions as F

from batch.bronze import REQUIRED_COLUMNS
from batch.config import Config, PublicationBlocked
from batch.silver import current_version

GOLD_COLUMNS = REQUIRED_COLUMNS


def record_event(
    spark: SparkSession,
    cfg: Config,
    event: str,
    run_id: str,
    silver_version: int,
    gold_version: int | None = None,
    batches: list[dict] | None = None,
) -> None:
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {cfg.publications} "
        "(run_id STRING, event STRING, silver_version BIGINT, gold_version BIGINT, "
        "recorded_at TIMESTAMP, batches STRING) "
        "USING DELTA TBLPROPERTIES ('delta.appendOnly' = 'true')"
    )
    spark.range(1).select(
        F.lit(run_id).alias("run_id"),
        F.lit(event).alias("event"),
        F.lit(silver_version).cast("bigint").alias("silver_version"),
        F.lit(gold_version).cast("bigint").alias("gold_version"),
        F.current_timestamp().alias("recorded_at"),
        F.lit(json.dumps(batches, sort_keys=True) if batches is not None else None)
        .cast("string")
        .alias("batches"),
    ).write.mode("append").saveAsTable(cfg.publications)


def latest_publication(spark: SparkSession, cfg: Config) -> Row:
    """Resolve the same completed snapshot for analysis and comparison."""
    row = (
        spark.table(cfg.publications)
        .where(F.col("event") == "published")
        .orderBy(F.col("recorded_at").desc(), F.col("gold_version").desc())
        .first()
    )
    if row is None:
        raise PublicationBlocked(["no 'published' event in the publication log"])
    return row


def validated_silver_version(spark: SparkSession, cfg: Config, run_id: str | None = None) -> int:
    events = spark.table(cfg.publications).where(F.col("event") == "validated")
    if run_id is not None:
        events = events.where(F.col("run_id") == run_id)
    row = events.orderBy(F.col("recorded_at").desc(), F.col("silver_version").desc()).first()
    if row is None:
        raise PublicationBlocked(["no Silver version recorded as validated"])
    return int(row["silver_version"])


def publish_gold(spark: SparkSession, cfg: Config, *, run_id: str | None = None) -> tuple[int, int]:
    """Use this run's validated Silver. Omit the run ID only for explicit recovery."""
    version = validated_silver_version(spark, cfg, run_id)
    columns = ", ".join(GOLD_COLUMNS)
    (
        spark.sql(f"SELECT {columns} FROM {cfg.silver} VERSION AS OF {version}")
        .write.mode("overwrite")
        .saveAsTable(cfg.gold)
    )
    return version, current_version(spark, cfg.gold)
