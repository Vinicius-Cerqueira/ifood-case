"""Batch pipeline regression scenarios with small, deterministic input files."""

from __future__ import annotations

import hashlib
import os
import re
import urllib.error
import urllib.request
from datetime import date, datetime
from decimal import Decimal

import pyarrow.parquet as pq
import pytest
from conftest import trip
from pyspark.sql import functions as F

import batch.bronze
import batch.pipeline
import batch.silver
from acceptance import (
    batch_inputs,
    compare_histograms,
    compare_versions,
    count_outside_window,
    idempotency_pair,
    pyarrow_histogram,
    spark_histogram,
)
from answers import monthly_average, monthly_totals, passengers_by_hour
from batch.config import PublicationBlocked
from batch.gold import latest_publication, publish_gold, validated_silver_version
from batch.pipeline import run_pipeline
from batch.silver import current_version, version_filter
from landing import version_path

pytestmark = pytest.mark.spark
JAN = "yellow_tripdata_2023-01.parquet"


def totals(spark, cfg):
    return monthly_totals(spark.table(cfg.gold), cfg)


def difference_counts(spark, query_a: str, query_b: str) -> bool:
    """Compare row multisets in both directions, including duplicate occurrences."""
    a, b = spark.sql(query_a), spark.sql(query_b)
    return a.exceptAll(b).count() == 0 and b.exceptAll(a).count() == 0


# 1. Identical replay


def test_identical_replay_changes_nothing(spark, test_env):
    cfg = test_env.config("2023-01-01", "2023-03-01")
    jan = test_env.source(
        "2023-01", [trip("2023-01-10 08:00:00", 10.0), trip("2023-01-10 08:00:00", 10.0)], style="january"
    )
    feb = test_env.source("2023-02", [trip("2023-02-10 09:00:00", 5.0)])
    test_env.write_manifest({"2023-01": jan, "2023-02": feb})

    run_pipeline(spark, cfg)
    bronze_version = current_version(spark, cfg.bronze)
    assert spark.table(cfg.bronze).count() == 3

    content = jan.read_bytes()
    jan.unlink()
    jan.write_bytes(content)  # Same bytes under the same file name
    result = run_pipeline(spark, cfg)

    assert result["bronze_inserted"] == []
    assert current_version(spark, cfg.bronze) == bronze_version
    assert spark.table(cfg.bronze).count() == 3
    assert spark.table(cfg.gold).count() == 3  # Preserve both identical rows.
    assert totals(spark, cfg) == {"2023-01": Decimal("20"), "2023-02": Decimal("5")}
    properties = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {cfg.bronze}").collect()}
    assert properties.get("delta.appendOnly") == "true"


# 2. The source publishes a corrected version.


def test_corrected_file_blocks_publication_until_approved(spark, test_env):
    cfg = test_env.config("2023-01-01", "2023-03-01")
    jan = test_env.source(
        "2023-01", [trip("2023-01-05 10:00:00", 10.0), trip("2023-01-06 11:00:00", 7.0)], style="january"
    )
    feb = test_env.source("2023-02", [trip("2023-02-05 10:00:00", 5.0)])
    test_env.write_manifest({"2023-01": jan, "2023-02": feb})
    run_pipeline(spark, cfg)
    assert totals(spark, cfg) == {"2023-01": Decimal("17"), "2023-02": Decimal("5")}
    gold_version = current_version(spark, cfg.gold)
    old_content = jan.read_bytes()
    old_hash = hashlib.sha256(old_content).hexdigest()

    # The new bytes have not been approved.
    test_env.source(
        "2023-01", [trip("2023-01-05 10:00:00", 12.0), trip("2023-01-06 11:00:00", 7.0)], style="january"
    )
    new_content = jan.read_bytes()
    new_hash = hashlib.sha256(new_content).hexdigest()
    with pytest.raises(PublicationBlocked, match="yellow_tripdata_2023-01.parquet.*differs"):
        run_pipeline(spark, cfg)
    assert current_version(spark, cfg.gold) == gold_version
    assert totals(spark, cfg) == {"2023-01": Decimal("17"), "2023-02": Decimal("5")}
    # The rejected version must not enter Bronze.
    january_in_bronze = spark.table(cfg.bronze).where("source_file = 'yellow_tripdata_2023-01.parquet'")
    assert [r[0] for r in january_in_bronze.select("sha256").distinct().collect()] == [old_hash]
    rejections = [r.asDict() for r in spark.table(cfg.rejections).collect()]
    assert len(rejections) == 1
    r = rejections[0]
    assert (
        r["file_name"],
        r["expected_sha256"],
        r["received_sha256"],
        r["expected_bytes"],
        r["received_bytes"],
        r["manifest_status"],
    ) == (
        "yellow_tripdata_2023-01.parquet",
        old_hash,
        new_hash,
        len(old_content),
        len(new_content),
        "approved",
    )
    assert r["url"].endswith("yellow_tripdata_2023-01.parquet") and r["detected_at"] is not None

    # Approve the correction in the manifest.
    test_env.write_manifest({"2023-01": jan, "2023-02": feb})
    run_pipeline(spark, cfg)
    assert totals(spark, cfg) == {"2023-01": Decimal("19"), "2023-02": Decimal("5")}
    january_versions = (
        spark.table(cfg.bronze)
        .where("source_file = 'yellow_tripdata_2023-01.parquet'")
        .select("sha256")
        .distinct()
        .count()
    )
    assert january_versions == 2  # Keep the previous version in Bronze.
    assert spark.table(cfg.silver).select("sha256").distinct().count() == 2  # One per month


# 3. A missing batch blocks publication.


def test_missing_batch_blocks_publication(spark, test_env):
    cfg = test_env.config("2023-01-01", "2023-04-01")
    jan = test_env.source("2023-01", [trip("2023-01-10 08:00:00", 10.0)], style="january")
    # February contributes to the expected monthly average.
    feb = test_env.source("2023-02", [trip("2023-02-10 08:00:00", 50.0)])
    mar = test_env.source("2023-03", [trip("2023-03-10 08:00:00", 30.0)])

    # Start without a complete set of inputs.
    test_env.write_manifest({"2023-01": jan, "2023-03": mar})
    with pytest.raises(
        PublicationBlocked, match="yellow_tripdata_2023-02.parquet: missing batch: not in the manifest"
    ):
        run_pipeline(spark, cfg)
    assert not spark.catalog.tableExists(cfg.bronze)
    assert not spark.catalog.tableExists(cfg.gold)

    test_env.write_manifest({"2023-01": jan, "2023-02": feb, "2023-03": mar})
    run_pipeline(spark, cfg)
    assert monthly_average(spark.table(cfg.gold), cfg) == Decimal("30")
    gold_version = current_version(spark, cfg.gold)

    # Remove February from the manifest.
    test_env.write_manifest({"2023-01": jan, "2023-03": mar})
    with pytest.raises(PublicationBlocked, match="2023-02.parquet: missing batch"):
        run_pipeline(spark, cfg)
    # Bring February back as a pending version.
    test_env.write_manifest({"2023-01": jan, "2023-03": mar}, pending={"2023-02": feb})
    with pytest.raises(PublicationBlocked, match="2023-02.parquet: version with status 'pending'"):
        run_pipeline(spark, cfg)
    assert current_version(spark, cfg.gold) == gold_version
    assert monthly_average(spark.table(cfg.gold), cfg) == Decimal("30")
    feb_hash = hashlib.sha256(feb.read_bytes()).hexdigest()
    assert [
        (r["file_name"], r["manifest_status"], r["expected_sha256"], r["received_sha256"])
        for r in spark.table(cfg.rejections).collect()
    ] == [("yellow_tripdata_2023-02.parquet", "pending", feb_hash, feb_hash)]

    # The metric also rejects a missing pickup month.
    without_february = spark.table(cfg.gold).where("month(tpep_pickup_datetime) <> 2")
    with pytest.raises(PublicationBlocked, match="month without data in the consumption layer: 2023-02"):
        monthly_average(without_february, cfg)
    without_amount = spark.table(cfg.gold).withColumn(
        "total_amount", F.when(F.month("tpep_pickup_datetime") != 2, F.col("total_amount"))
    )
    with pytest.raises(PublicationBlocked, match="month without any total_amount: 2023-02"):
        monthly_average(without_amount, cfg)


# 4. Normalize January types without truncation.


def test_january_types_are_lossless(spark, test_env):
    cfg = test_env.config("2023-01-01", "2023-02-01")
    jan = test_env.source(
        "2023-01",
        [
            trip("2023-01-01 00:30:00", 10.0, passengers=1.0, vendor=1, ratecode=1.0),
            trip("2023-01-02 13:00:00", 11.0, passengers=0.0, vendor=2, ratecode=99.0),
            trip("2023-01-03 23:59:59", 12.0, passengers=None, vendor=1, ratecode=None),
            trip("2023-01-04 07:15:00", 13.0, passengers=7.0, vendor=2, ratecode=2.0),
        ],
        style="january",
    )
    test_env.write_manifest({"2023-01": jan})
    run_pipeline(spark, cfg)

    silver_types = dict(spark.table(cfg.silver).dtypes)
    for column in (
        "VendorID",
        "passenger_count",
        "RatecodeID",
        "PULocationID",
        "DOLocationID",
        "payment_type",
    ):
        assert silver_types[column] == "bigint", column
    assert silver_types["airport_fee"] == "double"
    assert "Airport_fee" not in spark.table(cfg.silver).columns

    assert dict(spark.table(cfg.gold).dtypes) == {
        "VendorID": "bigint",
        "passenger_count": "bigint",
        "total_amount": "double",
        "tpep_pickup_datetime": "timestamp_ntz",
        "tpep_dropoff_datetime": "timestamp_ntz",
    }
    rows = spark.sql(
        f"SELECT CAST(tpep_pickup_datetime AS STRING) AS p, hour(tpep_pickup_datetime) AS h, "
        f"passenger_count, VendorID FROM {cfg.gold} ORDER BY p"
    ).collect()
    assert [tuple(r) for r in rows] == [
        ("2023-01-01 00:30:00", 0, 1, 1),
        ("2023-01-02 13:00:00", 13, 0, 2),
        ("2023-01-03 23:59:59", 23, None, 1),
        ("2023-01-04 07:15:00", 7, 7, 2),
    ]
    ratecodes = sorted(
        (r[0] for r in spark.table(cfg.silver).select("RatecodeID").collect()),
        key=lambda v: (v is not None, v),
    )
    assert ratecodes == [None, 1, 2, 99]


def test_fractional_value_blocks_publication_instead_of_truncation(spark, test_env):
    cfg = test_env.config("2023-01-01", "2023-02-01")
    jan = test_env.source("2023-01", [trip("2023-01-10 08:00:00", 10.0, passengers=1.5)], style="january")
    test_env.write_manifest({"2023-01": jan})
    with pytest.raises(PublicationBlocked, match="passenger_count: 1 non-integer values"):
        run_pipeline(spark, cfg)
    assert not spark.catalog.tableExists(cfg.silver)
    assert not spark.catalog.tableExists(cfg.gold)


# 5. Pickups outside the file month


def test_pickup_outside_file_month(spark, test_env):
    cfg = test_env.config("2023-01-01", "2023-03-01")
    jan = test_env.source(
        "2023-01",
        [
            trip("2023-01-10 08:00:00", 10.0),
            trip("2022-12-31 23:59:00", 100.0),  # Outside the window
        ],
        style="january",
    )
    feb = test_env.source(
        "2023-02",
        [
            trip("2023-02-05 12:00:00", 20.0),
            trip("2023-01-31 23:50:00", 3.0),  # January pickup in another file
        ],
    )
    test_env.write_manifest({"2023-01": jan, "2023-02": feb})
    result = run_pipeline(spark, cfg)

    assert totals(spark, cfg) == {"2023-01": Decimal("13"), "2023-02": Decimal("20")}
    assert monthly_average(spark.table(cfg.gold), cfg) == Decimal("16.5")
    assert spark.table(cfg.gold).count() == 3
    assert {row["source_file"]: row["rows"] for row in result["batches"]} == {
        "yellow_tripdata_2023-01.parquet": 1,
        "yellow_tripdata_2023-02.parquet": 2,
    }


# 6. Correct a March pickup in the April file.


def test_march_correction_in_april_file(spark, test_env):
    cfg = test_env.config("2023-03-01", "2023-05-01")
    mar = test_env.source("2023-03", [trip("2023-03-10 10:00:00", 30.0)])
    apr = test_env.source("2023-04", [trip("2023-04-10 10:00:00", 40.0), trip("2023-03-31 23:00:00", 10.0)])
    test_env.write_manifest({"2023-03": mar, "2023-04": apr})
    run_pipeline(spark, cfg)
    assert totals(spark, cfg) == {"2023-03": Decimal("40"), "2023-04": Decimal("40")}

    test_env.source("2023-04", [trip("2023-04-10 10:00:00", 40.0), trip("2023-03-31 23:00:00", 12.0)])
    test_env.write_manifest({"2023-03": mar, "2023-04": apr})
    run_pipeline(spark, cfg)
    assert totals(spark, cfg) == {"2023-03": Decimal("42"), "2023-04": Decimal("40")}
    assert monthly_average(spark.table(cfg.gold), cfg) == Decimal("41")


# 7. Compare two complete runs.


def test_two_runs_produce_same_results(spark, test_env):
    cfg = test_env.config("2023-01-01", "2023-06-01")
    sources = {
        "2023-01": test_env.source(
            "2023-01", [trip("2023-01-03 10:00:00", 10.0), trip("2023-01-03 10:00:00", 10.0)], style="january"
        ),
        "2023-02": test_env.source("2023-02", [trip("2023-02-03 10:00:00", 5.0)]),
        "2023-03": test_env.source("2023-03", [trip("2023-03-03 10:00:00", 7.5)]),
        "2023-04": test_env.source(
            "2023-04", [trip("2023-04-03 10:00:00", -2.5), trip("2023-04-04 10:00:00", 5.0)]
        ),
        "2023-05": test_env.source(
            "2023-05",
            [
                trip("2023-05-01 08:10:00", 1.0, passengers=2),
                trip("2023-05-01 08:40:00", 2.0, passengers=0),
                trip("2023-05-02 08:05:00", 3.0, passengers=None),
                trip("2023-05-03 08:30:00", 4.0, passengers=4),
                trip("2023-05-04 08:50:00", 0.0, passengers=8),  # Include counts above six.
                trip("2023-05-03 17:00:00", 5.0, passengers=1),
            ],
        ),
    }
    test_env.write_manifest(sources)

    run_pipeline(spark, cfg)
    v_bronze, v_silver1, v_gold1 = (current_version(spark, t) for t in (cfg.bronze, cfg.silver, cfg.gold))
    run_pipeline(spark, cfg)
    v_silver2, v_gold2 = current_version(spark, cfg.silver), current_version(spark, cfg.gold)

    assert current_version(spark, cfg.bronze) == v_bronze
    assert v_gold2 > v_gold1  # Rebuilding Gold may create a new version with identical content.
    assert difference_counts(
        spark,
        f"SELECT * FROM {cfg.silver} VERSION AS OF {v_silver1}",
        f"SELECT * FROM {cfg.silver} VERSION AS OF {v_silver2}",
    )
    assert difference_counts(
        spark,
        f"SELECT * FROM {cfg.gold} VERSION AS OF {v_gold1}",
        f"SELECT * FROM {cfg.gold} VERSION AS OF {v_gold2}",
    )
    assert spark.table(cfg.gold).count() == 12

    assert totals(spark, cfg) == {
        "2023-01": Decimal("20"),
        "2023-02": Decimal("5"),
        "2023-03": Decimal("7.5"),
        "2023-04": Decimal("2.5"),
        "2023-05": Decimal("15"),
    }
    assert monthly_average(spark.table(cfg.gold), cfg) == Decimal("10")

    per_hour = [
        r.asDict()
        for r in passengers_by_hour(spark.table(cfg.gold), date(2023, 5, 1), date(2023, 6, 1)).collect()
    ]
    assert per_hour == [
        {
            "pickup_hour": 8,
            "trips": 5,
            "nulls": 1,
            "zeros": 1,
            "eligible": 3,
            "avg_passengers": pytest.approx((2 + 4 + 8) / 3),
            "recorded_passengers_per_day": pytest.approx(14 / 31),
            "coverage": pytest.approx(0.6),
        },
        {
            "pickup_hour": 17,
            "trips": 1,
            "nulls": 0,
            "zeros": 0,
            "eligible": 1,
            "avg_passengers": 1.0,
            "recorded_passengers_per_day": pytest.approx(1 / 31),
            "coverage": 1.0,
        },
    ]


# 8. A validation failure preserves the last published Gold.


def test_failed_validation_preserves_gold(spark, test_env, monkeypatch):
    cfg = test_env.config("2023-01-01", "2023-03-01")
    jan = test_env.source(
        "2023-01", [trip("2023-01-05 10:00:00", 10.0), trip("2023-01-06 11:00:00", 7.0)], style="january"
    )
    feb = test_env.source("2023-02", [trip("2023-02-05 10:00:00", 5.0)])
    test_env.write_manifest({"2023-01": jan, "2023-02": feb})
    run_pipeline(spark, cfg)
    gold_version = current_version(spark, cfg.gold)
    recorded_version = current_version(spark, cfg.silver)

    original = batch.pipeline.rebuild_silver

    def silver_missing_one_row(spark_, cfg_, approved):
        original(spark_, cfg_, approved)
        spark_.sql(f"DELETE FROM {cfg_.silver} WHERE total_amount = 7.0")
        return current_version(spark_, cfg_.silver)

    monkeypatch.setattr(batch.pipeline, "rebuild_silver", silver_missing_one_row)
    with pytest.raises(PublicationBlocked, match="mismatch in batch yellow_tripdata_2023-01.parquet"):
        run_pipeline(spark, cfg)
    monkeypatch.undo()

    assert current_version(spark, cfg.gold) == gold_version
    assert totals(spark, cfg) == {"2023-01": Decimal("17"), "2023-02": Decimal("5")}
    events = [r["event"] for r in spark.table(cfg.publications).orderBy("recorded_at").collect()]
    assert events == ["validated", "published"]  # No additional events
    # The latest Silver is wrong.
    latest = spark.table(cfg.silver).where("source_file = 'yellow_tripdata_2023-01.parquet'")
    assert latest.selectExpr("sum(total_amount)").first()[0] == 10.0
    assert current_version(spark, cfg.silver) > recorded_version
    # Republishing must read the validated version.
    read_version, _ = publish_gold(spark, cfg)
    assert read_version == recorded_version
    assert totals(spark, cfg) == {"2023-01": Decimal("17"), "2023-02": Decimal("5")}


# 9. Detect concurrent duplicate loads.


def test_duplicate_bronze_load_blocks_publication(spark, test_env, monkeypatch):
    cfg = test_env.config("2023-01-01", "2023-02-01")
    jan = test_env.source(
        "2023-01", [trip("2023-01-05 10:00:00", 10.0), trip("2023-01-06 11:00:00", 7.0)], style="january"
    )
    test_env.write_manifest({"2023-01": jan})
    run_pipeline(spark, cfg)
    gold_version = current_version(spark, cfg.gold)

    # Simulate two writers passing the same existence check.
    monkeypatch.setattr(batch.bronze, "version_in_bronze", lambda *a, **k: False)
    with pytest.raises(PublicationBlocked) as error:
        run_pipeline(spark, cfg)
    monkeypatch.undo()

    message = str(error.value)
    assert "has 2 loads in Bronze; expected 1" in message
    assert "Bronze has 4 rows, staged file has 2 (Parquet metadata)" in message
    assert current_version(spark, cfg.gold) == gold_version
    assert totals(spark, cfg) == {"2023-01": Decimal("17")}
    # Removing the duplicate requires manual intervention.
    assert spark.table(cfg.bronze).count() == 4


# 10. Verify both window boundaries and airport fee spellings.


def test_window_boundaries_and_airport_fee(spark, test_env):
    cfg = test_env.config("2023-01-01", "2023-06-01")
    sources = {
        "2023-01": test_env.source(
            "2023-01",
            [
                trip("2023-01-01 00:00:00", 1.0, airport_fee=1.25),  # Include the start.
                trip("2022-12-31 23:59:59", 100.0, airport_fee=1.25),  # Before the start
                trip("2023-01-15 12:00:00", 2.0, airport_fee=1.25),
            ],
            style="january",
        ),
        "2023-02": test_env.source("2023-02", [trip("2023-02-15 12:00:00", 3.0, airport_fee=2.5)]),
        "2023-03": test_env.source("2023-03", [trip("2023-03-15 12:00:00", 4.0, airport_fee=0.75)]),
        "2023-04": test_env.source("2023-04", [trip("2023-04-15 12:00:00", 5.0, airport_fee=1.75)]),
        "2023-05": test_env.source(
            "2023-05",
            [
                trip("2023-05-31 23:59:59", 6.0, airport_fee=3.5),  # Last included second
                trip("2023-06-01 00:00:00", 200.0, airport_fee=3.5),  # Exclusive end
            ],
        ),
    }
    test_env.write_manifest(sources)

    # Both spellings map to the same column.
    assert "airport_fee" in pq.read_schema(sources["2023-01"]).names
    for month in ("2023-02", "2023-03", "2023-04", "2023-05"):
        assert "Airport_fee" in pq.read_schema(sources[month]).names

    run_pipeline(spark, cfg)

    assert totals(spark, cfg) == {
        "2023-01": Decimal("3"),
        "2023-02": Decimal("3"),
        "2023-03": Decimal("4"),
        "2023-04": Decimal("5"),
        "2023-05": Decimal("6"),
    }
    assert monthly_average(spark.table(cfg.gold), cfg) == Decimal("4.2")
    assert spark.table(cfg.gold).count() == 6
    pickups = sorted(
        r[0] for r in spark.table(cfg.gold).selectExpr("CAST(tpep_pickup_datetime AS STRING)").collect()
    )
    assert pickups[0] == "2023-01-01 00:00:00" and pickups[-1] == "2023-05-31 23:59:59"

    fees = {
        (r["source_file"], r["airport_fee"])
        for r in spark.table(cfg.silver).select("source_file", "airport_fee").collect()
    }
    assert fees == {
        ("yellow_tripdata_2023-01.parquet", 1.25),
        ("yellow_tripdata_2023-02.parquet", 2.5),
        ("yellow_tripdata_2023-03.parquet", 0.75),
        ("yellow_tripdata_2023-04.parquet", 1.75),
        ("yellow_tripdata_2023-05.parquet", 3.5),
    }
    assert [c for c in spark.table(cfg.silver).columns if c.lower() == "airport_fee"] == ["airport_fee"]


# 11. Session time zones cannot change local pickup hours.


def test_session_time_zone_preserves_pickup_hours(spark, test_env):
    cfg = test_env.config("2023-03-01", "2023-04-01")
    mar = test_env.source(
        "2023-03",
        [
            trip("2023-03-01 00:00:00", 1.0),
            trip("2023-03-12 02:30:00", 2.0),  # Nonexistent wall clock time in New York
            trip("2023-03-31 23:59:59", 3.0),
        ],
    )
    test_env.write_manifest({"2023-03": mar})

    previous = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "America/New_York")
    try:
        assert spark.conf.get("spark.sql.session.timeZone") == "America/New_York"
        run_pipeline(spark, cfg)
        rows = spark.sql(
            f"SELECT CAST(tpep_pickup_datetime AS STRING) AS p, hour(tpep_pickup_datetime) AS h "
            f"FROM {cfg.gold} ORDER BY p"
        ).collect()
        assert [tuple(r) for r in rows] == [
            ("2023-03-01 00:00:00", 0),
            ("2023-03-12 02:30:00", 2),
            ("2023-03-31 23:59:59", 23),
        ]
        assert totals(spark, cfg) == {"2023-03": Decimal("6")}
        hourly = [
            r["pickup_hour"]
            for r in passengers_by_hour(spark.table(cfg.gold), date(2023, 3, 1), date(2023, 4, 1)).collect()
        ]
        assert hourly == [0, 2, 23]
    finally:
        spark.conf.set("spark.sql.session.timeZone", previous)


# 12. Source unavailable


@pytest.mark.parametrize("failure", ["http", "network"])
def test_unavailable_source_blocks_publication(spark, test_env, monkeypatch, failure):
    cfg = test_env.config("2023-01-01", "2023-04-01")
    jan = test_env.source("2023-01", [trip("2023-01-10 08:00:00", 10.0)], style="january")
    feb = test_env.source("2023-02", [trip("2023-02-10 08:00:00", 50.0)])
    mar = test_env.source("2023-03", [trip("2023-03-10 08:00:00", 30.0)])
    test_env.write_manifest({"2023-01": jan, "2023-02": feb, "2023-03": mar})

    original = urllib.request.urlopen

    def unavailable_february_response(req, *args, **kwargs):
        url = req.full_url if hasattr(req, "full_url") else req
        if url.endswith("yellow_tripdata_2023-02.parquet"):
            if failure == "http":
                raise urllib.error.HTTPError(url, 404, "Not Found", None, None)
            raise urllib.error.URLError("connection refused")
        return original(req, *args, **kwargs)

    monkeypatch.setattr(urllib.request, "urlopen", unavailable_february_response)
    with pytest.raises(
        PublicationBlocked, match="yellow_tripdata_2023-02.parquet: missing batch: unavailable at the source"
    ):
        run_pipeline(spark, cfg)
    monkeypatch.undo()
    assert not spark.catalog.tableExists(cfg.silver)
    assert not spark.catalog.tableExists(cfg.gold)


# 13. Keep rejection events on partial failure.


def test_rejection_recorded_when_another_file_fails(spark, test_env, truncate_download):
    cfg = test_env.config("2023-01-01", "2023-03-01")
    jan = test_env.source("2023-01", [trip("2023-01-05 10:00:00", 10.0)], style="january")
    feb = test_env.source("2023-02", [trip("2023-02-05 10:00:00", 5.0)])
    test_env.write_manifest({"2023-01": jan, "2023-02": feb})
    run_pipeline(spark, cfg)
    gold_version = current_version(spark, cfg.gold)
    old_hash = hashlib.sha256(jan.read_bytes()).hexdigest()

    # The January file differs from the approved bytes.
    test_env.source("2023-01", [trip("2023-01-05 10:00:00", 12.0)], style="january")
    new_hash = hashlib.sha256(jan.read_bytes()).hexdigest()
    truncate_download(feb)
    with pytest.raises(OSError, match="Incomplete download"):
        run_pipeline(spark, cfg)

    rejections = [
        (r["file_name"], r["expected_sha256"], r["received_sha256"])
        for r in spark.table(cfg.rejections).collect()
    ]
    assert rejections == [("yellow_tripdata_2023-01.parquet", old_hash, new_hash)]
    assert current_version(spark, cfg.gold) == gold_version
    assert totals(spark, cfg) == {"2023-01": Decimal("10"), "2023-02": Decimal("5")}
    assert os.listdir(os.path.join(cfg.landing, "_tmp")) == []  # Temporary files were discarded.


# 14. Block on a sum mismatch alone.


def test_sum_mismatch_alone_blocks_publication(spark, test_env, monkeypatch):
    cfg = test_env.config("2023-01-01", "2023-02-01")
    jan = test_env.source(
        "2023-01", [trip("2023-01-05 10:00:00", 10.0), trip("2023-01-06 11:00:00", 7.0)], style="january"
    )
    test_env.write_manifest({"2023-01": jan})
    run_pipeline(spark, cfg)
    gold_version = current_version(spark, cfg.gold)

    original = batch.pipeline.rebuild_silver

    def silver_with_changed_amount(spark_, cfg_, approved):
        original(spark_, cfg_, approved)
        spark_.sql(f"UPDATE {cfg_.silver} SET total_amount = total_amount + 1 WHERE total_amount = 7.0")
        return current_version(spark_, cfg_.silver)

    monkeypatch.setattr(batch.pipeline, "rebuild_silver", silver_with_changed_amount)
    with pytest.raises(
        PublicationBlocked, match="mismatch in batch yellow_tripdata_2023-01.parquet"
    ) as error:
        run_pipeline(spark, cfg)
    monkeypatch.undo()

    found = re.search(r"Bronze (\d+) rows / ([\d.]+), Silver (\d+) rows / ([\d.]+)", str(error.value))
    assert found is not None
    assert (int(found[1]), int(found[3])) == (2, 2)  # Same row count
    assert (Decimal(found[2]), Decimal(found[4])) == (Decimal("17"), Decimal("18"))
    assert current_version(spark, cfg.gold) == gold_version
    assert totals(spark, cfg) == {"2023-01": Decimal("17")}


# 15. Refuse to overwrite a corrupted landing file.


def test_corrupt_landing_file_fails_without_overwrite(spark, test_env):
    cfg = test_env.config("2023-01-01", "2023-02-01")
    jan = test_env.source("2023-01", [trip("2023-01-05 10:00:00", 10.0)], style="january")
    test_env.write_manifest({"2023-01": jan})
    run_pipeline(spark, cfg)
    gold_version = current_version(spark, cfg.gold)

    sha = hashlib.sha256(jan.read_bytes()).hexdigest()
    staged_file = version_path(cfg.landing, "yellow_tripdata_2023-01.parquet", sha)
    with open(staged_file, "wb") as fh:
        fh.write(b"corrupted content")

    with pytest.raises(OSError, match="Corrupted file in landing"):
        run_pipeline(spark, cfg)
    with open(staged_file, "rb") as fh:
        assert fh.read() == b"corrupted content"  # No overwrite
    assert os.listdir(os.path.join(cfg.landing, "_tmp")) == []
    assert current_version(spark, cfg.gold) == gold_version
    assert totals(spark, cfg) == {"2023-01": Decimal("10")}


# 16. Audit tables must be append-only.


def test_audit_tables_are_append_only(spark, test_env):
    cfg = test_env.config("2023-01-01", "2023-03-01")
    jan = test_env.source("2023-01", [trip("2023-01-05 10:00:00", 10.0)], style="january")
    feb = test_env.source("2023-02", [trip("2023-02-05 10:00:00", 5.0)])
    test_env.write_manifest({"2023-01": jan}, pending={"2023-02": feb})
    with pytest.raises(PublicationBlocked, match="status 'pending'"):
        run_pipeline(spark, cfg)  # Create the rejection log.
    test_env.write_manifest({"2023-01": jan, "2023-02": feb})
    run_pipeline(spark, cfg)  # Create the publication log.

    for table in (cfg.bronze, cfg.publications, cfg.rejections):
        properties = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
        assert properties.get("delta.appendOnly") == "true", table
        before = spark.table(table).count()
        with pytest.raises(Exception, match="(?i)append"):
            spark.sql(f"DELETE FROM {table}").collect()
        assert spark.table(table).count() == before, table
    assert spark.table(cfg.rejections).count() == 1
    assert [r["event"] for r in spark.table(cfg.publications).orderBy("recorded_at").collect()] == [
        "validated",
        "published",
    ]


# 17. Reject extra Silver rows with invalid pickup times.


@pytest.mark.parametrize(
    "pickup_time", ["1999-12-31 10:00:00", None], ids=["outside_window", "null_pickup"]
)
def test_out_of_window_silver_blocks_publication(spark, test_env, monkeypatch, pickup_time):
    cfg = test_env.config("2023-01-01", "2023-02-01")
    second = trip("2023-01-06 11:00:00", 7.0)
    second["tpep_pickup_datetime"] = None if pickup_time is None else datetime.fromisoformat(pickup_time)
    jan = test_env.source("2023-01", [trip("2023-01-05 10:00:00", 10.0), second], style="january")
    test_env.write_manifest({"2023-01": jan})
    run_pipeline(spark, cfg)
    assert totals(spark, cfg) == {"2023-01": Decimal("10")}  # The seven-dollar trip is outside the window.
    gold_version = current_version(spark, cfg.gold)

    # Simulate a regression that lets the extra trip through.
    # Reapplying the window to Silver would hide the difference.
    monkeypatch.setattr(batch.silver, "pickup_window", lambda cfg_: F.lit(True))
    with pytest.raises(
        PublicationBlocked,
        match=r"batch yellow_tripdata_2023-01\.parquet \(\w+\): "
        r"Silver has 1 rows outside the window or without a pickup time",
    ) as error:
        run_pipeline(spark, cfg)
    monkeypatch.undo()

    assert "mismatch in batch" not in str(
        error.value
    )  # Restricting the comparison to the window alone would pass.
    assert current_version(spark, cfg.gold) == gold_version
    assert totals(spark, cfg) == {"2023-01": Decimal("10")}
    assert spark.table(cfg.gold).count() == 1
    assert [r["event"] for r in spark.table(cfg.publications).orderBy("recorded_at").collect()] == [
        "validated",
        "published",
    ]
    # Verify the read-only acceptance check.
    assert count_outside_window(spark.table(cfg.silver), cfg) == 1
    assert count_outside_window(spark.table(cfg.gold), cfg) == 0


# 18. Only compare runs that used the same approved versions.


def test_acceptance_after_approved_correction(spark, test_env):
    cfg = test_env.config("2023-01-01", "2023-03-01")
    jan = test_env.source(
        "2023-01", [trip("2023-01-05 10:00:00", 10.0), trip("2023-01-06 11:00:00", 7.0)], style="january"
    )
    feb = test_env.source("2023-02", [trip("2023-02-05 10:00:00", 5.0)])
    test_env.write_manifest({"2023-01": jan, "2023-02": feb})
    a = run_pipeline(spark, cfg)
    test_env.source(
        "2023-01", [trip("2023-01-05 10:00:00", 12.0), trip("2023-01-06 11:00:00", 7.0)], style="january"
    )
    test_env.write_manifest({"2023-01": jan, "2023-02": feb})  # Approved correction
    b1 = run_pipeline(spark, cfg)
    b2 = run_pipeline(spark, cfg)  # Identical replay
    assert (b1["bronze_inserted"], b2["bronze_inserted"]) == ([JAN], [])
    assert totals(spark, cfg) == {"2023-01": Decimal("19"), "2023-02": Decimal("5")}

    # Only the final two runs used the same input versions.
    events = spark.table(cfg.publications).orderBy("recorded_at").collect()
    published = [e for e in events if e["event"] == "published"]
    assert [p["run_id"] for p in published] == [x["run_id"] for x in (a, b1, b2)]
    assert latest_publication(spark, cfg)["run_id"] == b2["run_id"]
    assert validated_silver_version(spark, cfg, a["run_id"]) == a["silver_version"]
    with pytest.raises(PublicationBlocked, match="no Silver version"):
        publish_gold(spark, cfg, run_id="unknown")
    assert current_version(spark, cfg.gold) == b2["gold_version"]
    entries = batch_inputs(events)
    start, end = idempotency_pair(published, lambda p: entries.get(p["run_id"]))
    assert (start["run_id"], end["run_id"]) == (b1["run_id"], b2["run_id"])
    assert compare_versions(spark, cfg.silver, start["silver_version"], end["silver_version"]) == (0, 0)
    assert compare_versions(spark, cfg.gold, start["gold_version"], end["gold_version"]) == (0, 0)
    # The first run used different inputs.
    assert compare_versions(spark, cfg.gold, published[0]["gold_version"], end["gold_version"]) == (1, 1)

    # Compare the histogram against the approved version only.
    sha_b = hashlib.sha256(jan.read_bytes()).hexdigest()
    approved = [
        (JAN, sha_b),
        ("yellow_tripdata_2023-02.parquet", hashlib.sha256(feb.read_bytes()).hexdigest()),
    ]
    reference = pyarrow_histogram(version_path(cfg.landing, JAN, sha_b))
    assert reference == {"2023-01-05 10": 1, "2023-01-06 11": 1}
    tz_name = spark.conf.get("spark.sql.session.timeZone")
    bronze = spark.table(cfg.bronze)
    assert spark_histogram(spark, bronze, "UTC")[JAN] == {
        "2023-01-05 10": 2,
        "2023-01-06 11": 2,
    }  # Both versions
    active = {
        f: spark_histogram(spark, bronze.where(version_filter(approved)), f)
        for f in ("America/New_York", "UTC")
    }
    comparison = compare_histograms({JAN: reference}, active)
    assert [(c["session_time_zone"], c["differing_buckets"]) for c in comparison] == [
        ("America/New_York", 0),
        ("UTC", 0),
    ]
    assert spark.conf.get("spark.sql.session.timeZone") == tz_name
