"""The two answers in PySpark, computed on Gold by local pickup time.

Average the monthly totals, including negative and large amounts. For the passenger metric,
exclude zero and missing counts from the mean but keep them in the coverage denominator.
The analysis job compares these results with answers.sql on the same Gold version."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from batch.config import Config, PublicationBlocked
from batch.quality import SUM_TYPE
from batch.silver import pickup_between, pickup_window


def monthly_metrics(gold: DataFrame, cfg: Config) -> dict[str, dict]:
    """Use one aggregation for the fleet total and the mean charge per trip in each month."""
    rows = (
        gold.where(pickup_window(cfg))
        .groupBy(F.date_format("tpep_pickup_datetime", "yyyy-MM").alias("pickup_month"))
        .agg(
            F.count("*").alias("trips"),
            F.sum(F.col("total_amount").cast(SUM_TYPE)).alias("total_amount"),
        )
        .withColumn("average_per_trip", F.col("total_amount") / F.col("trips"))
        .collect()
    )
    metrics = {r["pickup_month"]: r.asDict() for r in rows}
    months = cfg.months()
    missing = [m for m in months if m not in metrics]
    if missing:
        raise PublicationBlocked([f"month without data in the consumption layer: {m}" for m in missing])
    without_amount = [m for m in months if metrics[m]["total_amount"] is None]
    if without_amount:
        raise PublicationBlocked([f"month without any total_amount: {m}" for m in without_amount])
    return {m: metrics[m] for m in months}


def monthly_totals(gold: DataFrame, cfg: Config) -> dict[str, Decimal]:
    return {m: row["total_amount"] for m, row in monthly_metrics(gold, cfg).items()}


def monthly_average(gold: DataFrame, cfg: Config) -> Decimal:
    totals = monthly_totals(gold, cfg)
    return sum(totals.values(), Decimal(0)) / len(totals)


def passengers_by_hour(gold: DataFrame, start: date, end: date) -> DataFrame:
    """Keep all trips for coverage and all calendar days in [start, end) for volume."""
    pax = F.col("passenger_count")
    eligible = pax.isNotNull() & (pax != 0)
    return (
        gold.where(pickup_between(start, end))
        .groupBy(F.hour("tpep_pickup_datetime").alias("pickup_hour"))
        .agg(
            F.count("*").alias("trips"),
            F.count_if(pax.isNull()).alias("nulls"),
            F.count_if(pax == 0).alias("zeros"),
            F.count_if(eligible).alias("eligible"),
            F.avg(F.when(eligible, pax)).alias("avg_passengers"),
            (F.sum(F.when(eligible, pax)) / (end - start).days).alias("recorded_passengers_per_day"),
        )
        .withColumn("coverage", F.col("eligible") / F.col("trips"))
        .orderBy("pickup_hour")
    )
