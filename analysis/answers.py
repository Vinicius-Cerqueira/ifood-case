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


def monthly_totals(gold: DataFrame, cfg: Config) -> dict[str, Decimal]:
    rows = (
        gold.where(pickup_window(cfg))
        .groupBy(F.date_format("tpep_pickup_datetime", "yyyy-MM").alias("pickup_month"))
        .agg(F.sum(F.col("total_amount").cast(SUM_TYPE)).alias("total"))
        .collect()
    )
    totals = {r["pickup_month"]: r["total"] for r in rows}
    months = cfg.months()
    missing = [m for m in months if m not in totals]
    if missing:
        raise PublicationBlocked([f"month without data in the consumption layer: {m}" for m in missing])
    without_amount = [m for m in months if totals[m] is None]
    if without_amount:
        raise PublicationBlocked([f"month without any total_amount: {m}" for m in without_amount])
    return {m: totals[m] for m in months}


def monthly_average(gold: DataFrame, cfg: Config) -> Decimal:
    totals = monthly_totals(gold, cfg)
    return sum(totals.values(), Decimal(0)) / len(totals)


def passengers_by_hour(gold: DataFrame, start: date, end: date) -> DataFrame:
    """Keep every trip for coverage, even in hours with no eligible observations."""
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
        )
        .withColumn("coverage", F.col("eligible") / F.col("trips"))
        .orderBy("pickup_hour")
    )
