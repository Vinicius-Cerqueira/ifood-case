"""Check each approved file version before Gold is published.

Check Bronze against the Parquet row count, then compare counts and amounts in the
pickup window. Also verify that every Silver row is in the window. Any failure blocks
the publication."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from batch.config import Config, PublicationBlocked
from batch.silver import approved_bronze, pickup_window

SUM_TYPE = "DECIMAL(38,6)"


def _aggregate(df: DataFrame, cfg: Config) -> dict[tuple[str, str], dict]:
    """Count all rows and aggregate only rows with a pickup inside the window."""
    in_window = pickup_window(cfg)
    rows = (
        df.groupBy("source_file", "sha256")
        .agg(
            F.count(F.lit(1)).alias("total_rows"),
            F.countDistinct("ingested_at").alias("loads"),
            F.sum(F.when(in_window, 1).otherwise(0)).alias("rows"),
            F.sum(F.when(in_window, F.col("total_amount").cast(SUM_TYPE))).alias("total_amount_sum"),
        )
        .collect()
    )
    return {(r["source_file"], r["sha256"]): r.asDict() for r in rows}


def validate_publication(
    spark: SparkSession,
    cfg: Config,
    approved: list[tuple[str, str]],
    silver_version: int,
    source_rows: dict[tuple[str, str], int],
) -> list[dict]:
    """Reconcile the specified Silver snapshot against Bronze and the staged files."""
    bronze = _aggregate(approved_bronze(spark, cfg, approved), cfg)
    silver = _aggregate(spark.sql(f"SELECT * FROM {cfg.silver} VERSION AS OF {silver_version}"), cfg)

    reasons, batches = [], []
    expected = set(approved)
    for key in sorted(set(silver) - expected):
        reasons.append(f"batch in Silver without an approved version: {key[0]} ({key[1]})")
    for filename, sha in sorted(expected):
        b, s = bronze.get((filename, sha)), silver.get((filename, sha))
        if b is None:
            reasons.append(f"batch missing from Bronze: {filename} ({sha})")
            continue
        if b["loads"] != 1:
            reasons.append(f"batch {filename} ({sha}) has {b['loads']} loads in Bronze; expected 1")
        parquet_count = source_rows.get((filename, sha))
        if b["total_rows"] != parquet_count:
            reasons.append(
                f"batch {filename} ({sha}): Bronze has {b['total_rows']} rows, "
                f"staged file has {parquet_count} (Parquet metadata)"
            )
        if s and s["total_rows"] != s["rows"]:
            reasons.append(
                f"batch {filename} ({sha}): Silver has {s['total_rows'] - s['rows']} rows "
                "outside the window or without a pickup time"
            )
        silver_rows = s["rows"] if s else 0
        silver_sum = s["total_amount_sum"] if s else None
        if b["rows"] != silver_rows or b["total_amount_sum"] != silver_sum:
            reasons.append(
                f"mismatch in batch {filename} ({sha}): Bronze {b['rows']} rows / {b['total_amount_sum']}, "
                f"Silver {silver_rows} rows / {silver_sum}"
            )
        batches.append(
            {
                "source_file": filename,
                "sha256": sha,
                "rows": b["rows"],
                "total_amount_sum": str(b["total_amount_sum"]),
            }
        )
    if reasons:
        raise PublicationBlocked(reasons)
    return batches
