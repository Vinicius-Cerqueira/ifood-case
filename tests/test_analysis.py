"""Verify report coverage, rounding and hours with no eligible passenger counts."""

from __future__ import annotations

import uuid
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

import report
from batch.config import Config
from run_analysis import cross_check, run_queries

ROOT = Path(__file__).resolve().parents[1]

GOLD_SCHEMA = (
    "VendorID BIGINT, passenger_count BIGINT, total_amount DOUBLE, "
    "tpep_pickup_datetime TIMESTAMP_NTZ, tpep_dropoff_datetime TIMESTAMP_NTZ"
)
WINDOW = Config(
    manifest="",
    landing="",
    bronze="",
    silver="",
    gold="",
    publications="",
    rejections="",
    start=date(2023, 1, 1),
    end=date(2023, 6, 1),
)


def _trip(pickup: str, passengers, total: float):
    start = datetime.fromisoformat(pickup)
    return (1, passengers, total, start, start + timedelta(minutes=5))


BASE = [
    _trip("2023-01-10 10:00:00", 1, 10.0),
    _trip("2023-02-10 10:00:00", 1, 20.0),
    _trip("2023-03-10 10:00:00", 2, 30.0),
    _trip("2023-04-10 10:00:00", 1, -5.0),
    _trip("2023-05-03 08:10:00", 0, 4.0),  # Zero passengers
    _trip("2023-05-03 08:40:00", None, 6.0),  # Unknown passenger count
]
VALID_HOUR = [_trip("2023-05-03 09:15:00", 3, 5.0)]

HOUR_08 = {
    "pickup_hour": 8,
    "trips": 2,
    "nulls": 1,
    "zeros": 1,
    "eligible": 0,
    "passengers": None,
    "avg_passengers": None,
    "recorded_passengers_per_day": None,
    "coverage": 0.0,
}
ROW_08 = "| 08 | 2 | 1 | 1 | 0 | 0.00% | 0 | no valid observations | no valid observations |"

CASES = {
    # Rows, amount, count, means, May metrics, coverage range and rendered rows
    "only_hour_without_observations": (
        BASE,
        Decimal(65),
        6,
        "13.00",
        "10.83",
        {
            "trips": 2,
            "nulls": 1,
            "zeros": 1,
            "eligible": 0,
            "passengers": None,
            "avg_passengers": None,
            "recorded_passengers_per_day": None,
            "avg_1_to_6": None,
            "avg_zeros_as_zero": 0.0,
        },
        "lowest at 08h (0.00%) and highest at 08h (0.00%)",
        [ROW_08],
    ),
    "with_valid_hour": (
        BASE + VALID_HOUR,
        Decimal(70),
        7,
        "14.00",
        "10.00",
        {
            "trips": 3,
            "nulls": 1,
            "zeros": 1,
            "eligible": 1,
            "passengers": 3,
            "avg_passengers": 3.0,
            "recorded_passengers_per_day": pytest.approx(3 / 31),
            "avg_1_to_6": 3.0,
            "avg_zeros_as_zero": 1.5,
        },
        "lowest at 08h (0.00%) and highest at 09h (100.00%)",
        [ROW_08, "| 09 | 1 | 0 | 0 | 1 | 100.00% | 3 | 3.0000 | 0.10 |"],
    ),
}


@pytest.mark.spark
@pytest.mark.parametrize("case", CASES)
def test_hour_with_only_zero_and_null_passengers(spark, case):
    rows, amount_sum, trips, month_average, trip_average, expected_may, coverage, table = CASES[case]
    gold = spark.createDataFrame(rows, GOLD_SCHEMA)
    view = f"gold_analysis_{uuid.uuid4().hex[:8]}"
    gold.createOrReplaceTempView(view)
    try:
        r = run_queries(spark, ROOT / "analysis" / "answers.sql", view)
    finally:
        spark.catalog.dropTempView(view)

    # No eligible observations at 08:00. Counts remain visible and the average is null.
    assert r["q2_by_hour"][0] == HOUR_08
    may = r["q2_may"][0]
    assert {k: may[k] for k in expected_may} == expected_may
    assert r["q1_average"][0]["amount_sum"] == amount_sum and r["q1_average"][0]["trips"] == trips
    assert [m["average_per_trip"] for m in r["q1_monthly_totals"]] == [10, 20, 30, -5, 5]
    if len(table) > 1:
        # Only one day has a trip at 09:00. All 31 days count towards the volume.
        assert r["q2_by_hour"][1]["recorded_passengers_per_day"] == pytest.approx(3 / 31)

    # Exercise the same SQL and DataFrame checks as the analysis job.
    checks = cross_check(r, gold, WINDOW)
    assert all(checks.values()), checks

    # Check the rendered table and the alternative assumptions.
    md = report.render(r, checks)
    assert [report.format_hour_row(x) for x in r["q2_by_hour"]] == table
    assert all(row in md for row in table)
    text = "\n".join(md)
    assert f"**Answer: US$ {month_average} per month**" in text
    assert f"US$ {trip_average} per trip ({report.format_decimal(amount_sum)} / {trips})" in text
    assert f"Coverage per hour: {coverage}." in text
    zeros = report.format_average(expected_may["avg_zeros_as_zero"])
    assert f"the May average would be {zeros} (" in text
    if expected_may["avg_passengers"] is None:
        assert "For the whole month, no valid observations (no eligible trips)." in text
        assert "versus no valid observations under the adopted rule" in text
    assert text.count("[OK]") == len(checks) and "[MISMATCH]" not in text


def test_checks_compare_nulls_explicitly():
    assert report.nearly_equal(None, None)
    assert not report.nearly_equal(None, 1.0) and not report.nearly_equal(1.0, None)
    assert report.nearly_equal(1.0, 1.0 + 1e-13) and not report.nearly_equal(1.0, 1.1)
    expected = {8: dict(HOUR_08)}
    assert report.hourly_results_match({8: dict(HOUR_08)}, expected)
    assert not report.hourly_results_match({8: dict(HOUR_08, avg_passengers=1.0)}, expected)
    assert not report.hourly_results_match({8: dict(HOUR_08, zeros=0)}, expected)
    assert not report.hourly_results_match({8: dict(HOUR_08, recorded_passengers_per_day=0)}, expected)
    assert report.format_average(None) == report.NO_OBSERVATIONS
    assert report.format_hour_row(HOUR_08) == ROW_08


def test_coverage_range_shows_ties():
    hourly = [
        {"pickup_hour": 4, "trips": 10, "eligible": 8},
        {"pickup_hour": 5, "trips": 5, "eligible": 4},
        {"pickup_hour": 20, "trips": 4, "eligible": 4},
    ]
    assert report.coverage_range(hourly) == "lowest at 04h and 05h (80.00%) and highest at 20h (100.00%)"


def test_same_average_can_hide_missing_or_duplicate_groups():
    # Two months with equal totals. A single month would produce the very same average.
    monthly = {
        month: {"trips": 2, "total_amount": Decimal(10), "average_per_trip": Decimal(5)}
        for month in ("2023-04", "2023-05")
    }
    average = {
        "months": 2,
        "amount_sum": Decimal(20),
        "monthly_average": Decimal(10),
        "trips": 4,
        "average_per_trip": 5,
    }
    may = {"avg_zeros_as_zero": 0.0, "recorded_passengers_per_day": None}
    rows = {
        "q1_monthly_totals": [dict(metrics, pickup_month=month) for month, metrics in monthly.items()],
        "q1_average": [average],
        "q2_by_hour": [HOUR_08],
        "q2_may": [may],
    }

    def matches(**changes):
        checks = report.check_results(rows | changes, monthly, {8: HOUR_08}, 4, may)
        return all(checks.values())

    assert matches()
    assert not matches(q1_average=[dict(average, months=1, amount_sum=Decimal(10))])
    assert not matches(q1_monthly_totals=rows["q1_monthly_totals"] * 2)
    assert not matches(q1_monthly_totals=[dict(row, average_per_trip=10) for row in rows["q1_monthly_totals"]])
    assert not matches(q2_may=[dict(may, recorded_passengers_per_day=0)])
    assert not matches(q2_by_hour=[HOUR_08, HOUR_08])
