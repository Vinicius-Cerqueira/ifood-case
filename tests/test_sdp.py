"""Exercise SDP transformations locally and run dedicated end-to-end scenarios on Databricks."""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import time
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pytest
from conftest import trip
from pyspark.sql import functions as F

from answers import monthly_average, monthly_totals, passengers_by_hour
from batch.bronze import normalize_bronze
from batch.config import Config, PublicationBlocked, load_config, load_manifest
from batch.pipeline import run_pipeline
from landing import stage_approved_files, version_path
from sdp import transformations as tr

pytestmark = pytest.mark.spark
JAN, FEB, MAR, APR = (f"yellow_tripdata_2023-{m:02d}.parquet" for m in (1, 2, 3, 4))
NO_HASH = "0" * 64
GOLD_CONTRACT = [
    ("VendorID", "bigint"),
    ("passenger_count", "bigint"),
    ("total_amount", "double"),
    ("tpep_pickup_datetime", "timestamp_ntz"),
    ("tpep_dropoff_datetime", "timestamp_ntz"),
]


def _sha(path: Path) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def _rows(spark, table: str) -> list[tuple]:
    """Sort the full row multiset for before-and-after comparisons."""
    return sorted(tuple(str(v) for v in r) for r in spark.table(table).collect())


def _difference_counts(a, b) -> tuple[int, int]:
    return a.exceptAll(b).count(), b.exceptAll(a).count()


@contextlib.contextmanager
def _time_zone(spark, tz_name: str):
    previous = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", tz_name)
    try:
        yield
    finally:
        spark.conf.set("spark.sql.session.timeZone", previous)


# Unit tests


# 1. Compare Bronze normalization across implementations.


@pytest.mark.parametrize("style", ["january", "standard"])
def test_sdp_normalization_matches_batch(spark, test_env, style):
    month = "2023-01" if style == "january" else "2023-02"
    path = test_env.source(
        month,
        [
            trip(f"{month}-05 10:00:00", 10.0, passengers=2, ratecode=1, airport_fee=1.25),
            trip(f"{month}-06 11:00:00", 7.0, passengers=None, ratecode=None),
        ],
        style=style,
    )
    source = spark.read.parquet(str(path))
    file_name = f"yellow_tripdata_{month}.parquet"

    sdp = tr.normalize_stream(source, file_name, NO_HASH).drop("ingested_at")
    file_batch = (
        normalize_bronze(source)
        .withColumn("source_file", F.lit(file_name))
        .withColumn("sha256", F.lit(NO_HASH))
    )
    assert sdp.dtypes == file_batch.dtypes
    assert _difference_counts(sdp, file_batch) == (0, 0)
    assert sdp.count() == 2
    assert [c for c in sdp.columns if c.lower() == "airport_fee"] == ["airport_fee"]


def test_sdp_rejects_inexact_integer_and_rescued_data(spark, test_env):
    inexact = test_env.source("2023-02", [trip("2023-02-05 10:00:00", 1.0, passengers=2**53 + 1)])
    with pytest.raises(Exception, match="passenger_count without an exact"):
        tr.normalize_stream(spark.read.parquet(str(inexact)), FEB, NO_HASH).collect()

    # Auto Loader adds the rescued data column.
    source = spark.read.parquet(str(test_env.source("2023-03", [trip("2023-03-05 10:00:00", 1.0)])))
    empty = source.withColumn(tr.RESCUED_COLUMN, F.lit(None).cast("string"))
    assert tr.normalize_stream(empty, MAR, NO_HASH).count() == 1
    rescued = source.withColumn(tr.RESCUED_COLUMN, F.lit('{"new_column": 1}'))
    with pytest.raises(Exception, match="data outside the inferred schema"):
        tr.normalize_stream(rescued, MAR, NO_HASH).collect()


# 2. Silver rejects fractional counts.


def test_sdp_silver_rejects_fractional_values(spark, test_env):
    cfg = test_env.config("2023-01-01", "2023-02-01")
    path = test_env.source("2023-01", [trip("2023-01-10 08:00:00", 10.0, passengers=1.5)], style="january")
    bronze = tr.normalize_stream(spark.read.parquet(str(path)), JAN, NO_HASH)
    with pytest.raises(Exception, match="passenger_count: non-integer value"):
        tr.build_silver(bronze, [(JAN, NO_HASH)], cfg).collect()


# 3. Per-batch checks

BATCH_SCHEMA = (
    "source_file STRING, sha256 STRING, VendorID BIGINT, passenger_count BIGINT, total_amount DOUBLE, "
    "tpep_pickup_datetime TIMESTAMP_NTZ, tpep_dropoff_datetime TIMESTAMP_NTZ, ingested_at TIMESTAMP"
)
H1, H2, H3 = "1" * 64, "2" * 64, "3" * 64
LOAD_TIME, SECOND_LOAD_TIME = datetime(2024, 1, 1, 12, 0), datetime(2024, 1, 2, 12, 0)
WINDOW = Config(
    manifest="",
    landing="",
    bronze="",
    silver="",
    gold="",
    publications="",
    rejections="",
    start=date(2023, 1, 1),
    end=date(2023, 3, 1),
)


def _row(file_name, sha, pickup, total, load_time=LOAD_TIME):
    p = datetime.fromisoformat(pickup)
    return (file_name, sha, 1, 1, total, p, p, load_time)


BRONZE = [
    _row(JAN, H1, "2023-01-05 10:00:00", 10.0),
    _row(JAN, H1, "2023-01-06 11:00:00", 7.0),
    _row(JAN, H1, "2022-12-31 23:00:00", 100.0),  # Outside the window
    _row(FEB, H2, "2023-02-05 10:00:00", 5.0),
]
EXPECTED = [tr.ExpectedBatch(JAN, H1, f"/l/{JAN}", 3), tr.ExpectedBatch(FEB, H2, f"/l/{FEB}", 1)]
NO_PICKUP = (JAN, H1, 1, 1, 7.0, None, None, LOAD_TIME)  # Missing pickup


def _window(rows):
    return [row for row in rows if date(2023, 1, 1) <= row[5].date() < date(2023, 3, 1)]


def _replace(rows, original_amount, new_amount):
    return [row[:4] + (new_amount,) + row[5:] if row[4] == original_amount else row for row in rows]


VALIDATION_CASES = {
    "all_valid": (BRONZE, _window(BRONZE), EXPECTED, {}),
    "missing_batch": (
        BRONZE[:3],
        _window(BRONZE[:3]),
        [EXPECTED[0], tr.ExpectedBatch(FEB, H2, f"/l/{FEB}", None)],
        {(FEB, H2): ["batch_in_bronze", "one_load_per_batch", "bronze_matches_parquet"]},
    ),
    "no_approved_version": (
        BRONZE,
        _window(BRONZE[:3]),
        [EXPECTED[0], tr.ExpectedBatch(FEB, None, None, None)],
        {
            (FEB, None): [
                "version_approved_in_manifest",
                "batch_in_bronze",
                "one_load_per_batch",
                "bronze_matches_parquet",
            ]
        },
    ),
    "silver_with_unapproved_version": (
        BRONZE + [_row(FEB, H3, "2023-02-05 10:00:00", 6.0)],
        _window(BRONZE),
        [EXPECTED[0], tr.ExpectedBatch(FEB, H3, f"/l/{FEB}", 1)],
        {
            (FEB, H3): ["bronze_silver_count", "bronze_silver_sum"],
            (FEB, H2): ["version_approved_in_manifest", "bronze_matches_parquet"],
        },
    ),
    "two_loads": (
        BRONZE + [_row(FEB, H2, "2023-02-05 10:00:00", 5.0, SECOND_LOAD_TIME)],
        _window(BRONZE + [_row(FEB, H2, "2023-02-05 10:00:00", 5.0, SECOND_LOAD_TIME)]),
        EXPECTED,
        {(FEB, H2): ["one_load_per_batch", "bronze_matches_parquet"]},
    ),
    "only_sum_differs": (
        BRONZE,
        _replace(_window(BRONZE), 7.0, 8.0),
        EXPECTED,
        {(JAN, H1): ["bronze_silver_sum"]},
    ),
    "count_differs": (
        BRONZE,
        [row for row in _window(BRONZE) if row[4] != 7.0],
        EXPECTED,
        {(JAN, H1): ["bronze_silver_count", "bronze_silver_sum"]},
    ),
    # An extra row changes the count.
    "silver_without_window_filter": (
        BRONZE,
        BRONZE,
        EXPECTED,
        {(JAN, H1): ["bronze_silver_count", "bronze_silver_sum", "silver_in_window"]},
    ),
    "silver_with_null_pickup": (
        BRONZE + [NO_PICKUP],
        _window(BRONZE) + [NO_PICKUP],
        [tr.ExpectedBatch(JAN, H1, f"/l/{JAN}", 4), EXPECTED[1]],
        {(JAN, H1): ["bronze_silver_count", "bronze_silver_sum", "silver_in_window"]},
    ),
    # January retains the same number of rows.
    "silver_same_sum_date_outside": (
        BRONZE,
        [BRONZE[0], _row(JAN, H1, "1999-12-31 10:00:00", 7.0), BRONZE[3]],
        EXPECTED,
        {(JAN, H1): ["silver_in_window"]},
    ),
    "silver_same_sum_null_date": (
        BRONZE,
        [BRONZE[0], NO_PICKUP, BRONZE[3]],
        EXPECTED,
        {(JAN, H1): ["silver_in_window"]},
    ),
}


@pytest.mark.parametrize("case", list(VALIDATION_CASES))
def test_batch_validation_and_gold_gate(spark, case):
    bronze, silver, expected, failed = VALIDATION_CASES[case]
    bronze_df = spark.createDataFrame(bronze, BATCH_SCHEMA)
    silver_df = spark.createDataFrame(silver, BATCH_SCHEMA)
    validation = tr.validate_batches(bronze_df, silver_df, tr.expected_batches_df(spark, expected), WINDOW)
    assert "silver_window_rows" not in validation.columns

    reasons = {(r["source_file"], r["sha256"]): list(r["reasons"]) for r in validation.collect()}
    assert {k: v for k, v in reasons.items() if v} == failed
    assert all(v == [] for k, v in reasons.items() if k not in failed)

    gold = tr.build_gold(silver_df, tr.publication_gate(validation))
    if not failed:
        assert gold.count() == len(silver)
        assert [(c, t) for c, t in gold.dtypes] == GOLD_CONTRACT
    else:
        with pytest.raises(Exception, match="blocked by validation") as error:
            gold.collect()
        for file_name, _ in failed:
            assert file_name in str(error.value)


def test_gold_gate_fails_even_with_empty_silver(spark):
    """The publication gate must run even if the optimizer detects an empty Silver."""
    empty = spark.createDataFrame([], BATCH_SCHEMA)
    missing = [tr.ExpectedBatch(JAN, H1, f"/l/{JAN}", None)]
    validation = tr.validate_batches(empty, empty, tr.expected_batches_df(spark, missing), WINDOW)
    gold = tr.build_gold(empty, tr.publication_gate(validation))
    with pytest.raises(Exception, match="blocked by validation"):
        gold.collect()
    with pytest.raises(Exception, match="blocked by validation"):
        gold.count()

    # No expected batches
    none_found = tr.validate_batches(empty, empty, tr.expected_batches_df(spark, []), WINDOW)
    with pytest.raises(Exception, match="blocked by validation"):
        tr.build_gold(empty, tr.publication_gate(none_found)).collect()


# 4. Only approved files may enter landing.


def test_sdp_stages_only_approved_versions(spark, test_env):
    cfg = test_env.config("2023-01-01", "2023-04-01")
    jan = test_env.source("2023-01", [trip("2023-01-05 10:00:00", 10.0)], style="january")
    feb = test_env.source("2023-02", [trip("2023-02-05 10:00:00", 5.0)])
    mar = test_env.source("2023-03", [trip("2023-03-05 10:00:00", 3.0)])
    test_env.write_manifest({"2023-01": jan, "2023-03": mar}, pending={"2023-02": feb})
    approved_jan_hash = _sha(jan)
    test_env.source("2023-01", [trip("2023-01-05 10:00:00", 12.0)], style="january")  # Changed at the source
    received_jan_hash = _sha(jan)
    march_hash = _sha(mar)
    mar.unlink()  # Source unavailable

    with pytest.raises(PublicationBlocked) as error:
        stage_approved_files(spark, cfg)
    reasons = error.value.reasons
    assert any(m.startswith(f"{JAN}: received hash {received_jan_hash}") and "differs" in m for m in reasons)
    assert any(m.startswith(f"{FEB}: version with status 'pending'") for m in reasons)
    assert any(m.startswith(f"{MAR}: missing batch: unavailable at the source") for m in reasons)
    assert len(reasons) == 3

    for file_name, sha in ((JAN, received_jan_hash), (JAN, approved_jan_hash), (FEB, _sha(feb))):
        assert not os.path.exists(os.path.dirname(version_path(cfg.landing, file_name, sha)))
    rejections = sorted(
        (r["file_name"], r["manifest_status"], r["expected_sha256"], r["received_sha256"])
        for r in spark.table(cfg.rejections).collect()
    )
    assert rejections == [
        (JAN, "approved", approved_jan_hash, received_jan_hash),
        (FEB, "pending", _sha(feb), _sha(feb)),
    ]
    assert not spark.catalog.tableExists(cfg.bronze)

    # Missing files cannot create new flows.
    batches = tr.expected_batches(cfg, load_manifest(cfg.manifest))
    assert [(row.file_name, row.sha256, row.parquet_rows) for row in batches] == [
        (JAN, approved_jan_hash, None),
        (FEB, None, None),
        (MAR, march_hash, None),
    ]
    assert tr.staged_versions(cfg) == []


def test_sdp_records_rejection_when_another_file_fails(spark, test_env, truncate_download):
    """Keep a rejection from an earlier file if a later download fails."""
    cfg = test_env.config("2023-01-01", "2023-03-01")
    jan = test_env.source("2023-01", [trip("2023-01-05 10:00:00", 10.0)], style="january")
    feb = test_env.source("2023-02", [trip("2023-02-05 10:00:00", 5.0)])
    test_env.write_manifest({"2023-01": jan, "2023-02": feb})
    stage_approved_files(spark, cfg)
    old_hash, feb_hash = _sha(jan), _sha(feb)
    staged = [(row.file_name, row.sha256) for row in tr.staged_versions(cfg)]
    assert staged == [(JAN, old_hash), (FEB, feb_hash)]

    # January differs from the approved file.
    test_env.source("2023-01", [trip("2023-01-05 10:00:00", 12.0)], style="january")
    new_hash = _sha(jan)
    truncate_download(feb)
    with pytest.raises(OSError, match="Incomplete download"):
        stage_approved_files(spark, cfg)

    rejections = [
        (r["file_name"], r["manifest_status"], r["expected_sha256"], r["received_sha256"])
        for r in spark.table(cfg.rejections).collect()
    ]
    assert rejections == [(JAN, "approved", old_hash, new_hash)]
    # Only previously staged versions remain.
    assert [(row.file_name, row.sha256) for row in tr.staged_versions(cfg)] == staged
    assert not os.path.exists(os.path.dirname(version_path(cfg.landing, JAN, new_hash)))
    assert os.listdir(os.path.join(cfg.landing, "_tmp")) == []  # No temporary files left


# End-to-end tests

TEST_PIPELINE_ID = os.environ.get("IFOOD_SDP_TEST_PIPELINE")


@dataclass
class PipelineUpdate:
    id: str
    state: str
    flows: dict[str, str]  # Latest status for each flow
    errors: list[str]
    seconds: float


def _short_name(name: str | None) -> str:
    return (name or "").replace("`", "").rsplit(".", 1)[-1]


class ScenarioPipeline:
    """Update the test pipeline through the Databricks API."""

    def __init__(self, spark, pipeline_id: str):
        from databricks.sdk import WorkspaceClient

        self.spark = spark
        self.w = WorkspaceClient()  # Use the current job's identity.
        self.id = pipeline_id
        spec = self.w.pipelines.get(pipeline_id).spec
        self.config_path = spec.configuration["ifood.config"]
        self.schema = f"{spec.catalog}.{spec.schema}"
        self.events = f"{spec.event_log.catalog}.{spec.event_log.schema}.{spec.event_log.name}"

    def configure(self, test_env, start: str, end: str) -> Config:
        """Write the test pipeline settings after creating the batch test environment.

        The pipeline owns its tables. The test only removes its separate rejection table."""
        rejections = f"{test_env.schema}.t{test_env.suffix}_sdp_rejections"
        test_env.created_tables.append(rejections)
        data = {
            "manifest": str(test_env.manifest),
            "landing": str(test_env.base / "landing_sdp"),
            "window": {"start": start, "end": end},
            "tables": {
                "bronze": f"{self.schema}.t{test_env.suffix}_sdp_bronze",
                "silver": f"{self.schema}.t{test_env.suffix}_sdp_silver",
                "gold": f"{self.schema}.t{test_env.suffix}_sdp_gold",
                "publications": self.events,
                "rejections": rejections,
            },
        }
        Path(self.config_path).parent.mkdir(parents=True, exist_ok=True)
        Path(self.config_path).write_text(json.dumps(data), encoding="utf-8")
        return load_config(self.config_path)

    def refresh(self, timeout_s: int = 1800) -> PipelineUpdate:
        start = time.time()
        update_id = self.w.pipelines.start_update(self.id, full_refresh=False).update_id
        while True:
            state = self.w.pipelines.get_update(self.id, update_id).update.state.value
            if state in ("COMPLETED", "FAILED", "CANCELED"):
                break
            if time.time() - start > timeout_s:
                self.w.pipelines.stop(self.id)
                raise TimeoutError(f"update {update_id} exceeded {timeout_s} s")
            time.sleep(10)
        seconds = time.time() - start
        flows, errors = self._events(update_id)
        print(f"update {update_id}: {state} in {seconds:.0f} s; flows {flows}")
        for e in errors:
            print("   error:", e[:500])
        return PipelineUpdate(update_id, state, flows, errors, seconds)

    def _events(self, update_id: str) -> tuple[dict[str, str], list[str]]:
        filter_expr = f"origin.update_id = '{update_id}'"
        deadline = time.time() + 180
        while time.time() < deadline:  # Events can arrive after the final update status.
            end = self.spark.sql(
                f"SELECT count(*) FROM {self.events} WHERE {filter_expr} AND event_type = 'update_progress' "
                "AND details:update_progress.state IN ('COMPLETED', 'FAILED', 'CANCELED')"
            ).first()[0]
            if end:
                break
            time.sleep(10)
        flows = {}  # Metric-only events may lack a status.
        for r in self.spark.sql(
            f"SELECT origin.flow_name AS flow_name, details:flow_progress.status AS status FROM {self.events} "
            f"WHERE {filter_expr} AND event_type = 'flow_progress' AND details:flow_progress.status IS NOT NULL "
            "ORDER BY timestamp"
        ).collect():
            flows[_short_name(r["flow_name"])] = r["status"]
        errors = [
            f"{_short_name(r['flow_name'])}: {r['message']} {r['error_text']}"
            for r in self.spark.sql(
                f"SELECT origin.flow_name AS flow_name, message, CAST(error AS STRING) AS error_text FROM {self.events} "
                f"WHERE {filter_expr} AND level = 'ERROR' ORDER BY timestamp"
            ).collect()
        ]
        return flows, errors


@pytest.fixture(scope="module")
def sdp_pipeline(spark):
    if not TEST_PIPELINE_ID:
        pytest.skip("SDP test pipeline not configured (IFOOD_SDP_TEST_PIPELINE)")
    return ScenarioPipeline(spark, TEST_PIPELINE_ID)


# 5. Compare five small input months with the batch pipeline.


def test_sdp_matches_batch_end_to_end(spark, test_env, sdp_pipeline):
    sources = {
        "2023-01": test_env.source(
            "2023-01",
            [
                trip("2023-01-01 00:00:00", 1.0, airport_fee=1.25),  # Inclusive start
                trip("2022-12-31 23:59:59", 100.0, airport_fee=1.25),  # Before the start
                trip("2023-01-15 12:00:00", 2.0, passengers=1.0, ratecode=99.0),
                trip("2023-01-03 10:00:00", 10.0),
                trip("2023-01-03 10:00:00", 10.0),  # Duplicate retained
            ],
            style="january",
        ),
        "2023-02": test_env.source(
            "2023-02",
            [
                trip("2023-02-15 12:00:00", 3.0, airport_fee=2.5),
                trip("2023-01-31 23:50:00", 3.0),  # January pickup in the February file
            ],
        ),
        "2023-03": test_env.source(
            "2023-03",
            [
                trip("2023-03-12 02:30:00", 2.0),  # Nonexistent local time
                trip("2023-03-31 23:59:59", 3.0),
            ],
        ),
        "2023-04": test_env.source(
            "2023-04",
            [
                trip("2023-04-10 10:00:00", 40.0),
                trip("2023-03-31 23:00:00", 10.0),  # March pickup in the April file
                trip("2023-04-04 10:00:00", -2.5),  # Keep the negative amount.
            ],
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
                trip("2023-05-31 23:59:59", 6.0, airport_fee=3.5),  # Last included second
                trip("2023-06-01 00:00:00", 200.0, airport_fee=3.5),  # Exclusive end
            ],
        ),
    }
    test_env.write_manifest(sources)
    batch_cfg = test_env.config("2023-01-01", "2023-06-01")
    cfg = sdp_pipeline.configure(test_env, "2023-01-01", "2023-06-01")

    assert len(stage_approved_files(spark, cfg)) == 5
    u1 = sdp_pipeline.refresh()
    assert u1.state == "COMPLETED", u1.errors
    assert u1.flows.get(_short_name(cfg.gold)) == "COMPLETED", u1.flows
    assert sorted(s for f, s in u1.flows.items() if f.startswith("bronze_2023_")) == ["COMPLETED"] * 5

    bronze, silver, gold = (spark.table(t) for t in (cfg.bronze, cfg.silver, cfg.gold))
    assert bronze.count() == 20
    loads = {
        (r[0], r[1]): r[2]
        for r in bronze.groupBy("source_file", "sha256").agg(F.countDistinct("ingested_at")).collect()
    }
    assert loads == {
        (filename, _sha(path)): 1
        for filename, path in ((f"yellow_tripdata_{m}.parquet", c) for m, c in sources.items())
    }
    assert gold.count() == 18
    assert gold.dtypes == GOLD_CONTRACT
    assert monthly_totals(gold, cfg) == {
        "2023-01": Decimal("26"),
        "2023-02": Decimal("3"),
        "2023-03": Decimal("15"),
        "2023-04": Decimal("37.5"),
        "2023-05": Decimal("21"),
    }
    assert monthly_average(gold, cfg) == Decimal("20.5")
    per_hour = [r.asDict() for r in passengers_by_hour(gold, date(2023, 5, 1), date(2023, 6, 1)).collect()]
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
        {
            "pickup_hour": 23,
            "trips": 1,
            "nulls": 0,
            "zeros": 0,
            "eligible": 1,
            "avg_passengers": 1.0,
            "recorded_passengers_per_day": pytest.approx(1 / 31),
            "coverage": 1.0,
        },
    ]
    assert silver.where(f"source_file = '{APR}' AND month(tpep_pickup_datetime) = 3").count() == 1
    assert silver.where(f"source_file = '{FEB}' AND month(tpep_pickup_datetime) = 1").count() == 1
    silver_types = dict(silver.dtypes)
    for column in (
        "VendorID",
        "passenger_count",
        "RatecodeID",
        "PULocationID",
        "DOLocationID",
        "payment_type",
    ):
        assert silver_types[column] == "bigint", column
    assert sorted(r[0] for r in silver.select("RatecodeID").distinct().collect()) == [1, 99]
    with _time_zone(spark, "America/New_York"):
        march = sorted(
            (r[0], r[1])
            for r in gold.where("month(tpep_pickup_datetime) = 3")
            .selectExpr("CAST(tpep_pickup_datetime AS STRING)", "hour(tpep_pickup_datetime)")
            .collect()
        )
        assert march == [("2023-03-12 02:30:00", 2), ("2023-03-31 23:00:00", 23), ("2023-03-31 23:59:59", 23)]
    validation = spark.table(f"{sdp_pipeline.schema}.batch_validation")
    assert validation.count() == 5 and validation.where("ok").count() == 5

    # Compare both implementations without the ingestion timestamp.
    # Each ingestion records its own time.
    run_pipeline(spark, batch_cfg)
    for sdp_table, batch_table, without in (
        (cfg.bronze, batch_cfg.bronze, ["ingested_at"]),
        (cfg.silver, batch_cfg.silver, ["ingested_at"]),
        (cfg.gold, batch_cfg.gold, []),
    ):
        a, b = spark.table(sdp_table).drop(*without), spark.table(batch_table).drop(*without)
        assert a.dtypes == b.dtypes, sdp_table
        assert _difference_counts(a, b) == (0, 0), sdp_table

    # Refresh the same inputs again.
    before = {t: _rows(spark, t) for t in (cfg.bronze, cfg.silver, cfg.gold)}
    assert len(stage_approved_files(spark, cfg)) == 5
    u2 = sdp_pipeline.refresh()
    assert u2.state == "COMPLETED", u2.errors
    for table, content in before.items():
        assert _rows(spark, table) == content, table

    # Bronze cannot be reset.
    properties = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {cfg.bronze}").collect()}
    assert properties.get("delta.appendOnly") == "true"
    with pytest.raises(Exception) as error:
        spark.sql(f"DELETE FROM {cfg.bronze}").collect()
    print("DELETE on the SDP Bronze refused:", str(error.value)[:300])
    assert spark.table(cfg.bronze).count() == 20


# 6. Corrections, missing batches and invalid types


def test_sdp_correction_and_failures_preserve_last_good_gold(spark, test_env, sdp_pipeline):
    mar = test_env.source("2023-03", [trip("2023-03-10 10:00:00", 30.0)])
    apr = test_env.source("2023-04", [trip("2023-04-10 10:00:00", 40.0), trip("2023-03-31 23:00:00", 10.0)])
    test_env.write_manifest({"2023-03": mar, "2023-04": apr})
    test_env.config("2023-03-01", "2023-05-01")  # Track batch table names for cleanup.
    cfg = sdp_pipeline.configure(test_env, "2023-03-01", "2023-05-01")
    gold_name, silver_name = _short_name(cfg.gold), _short_name(cfg.silver)
    stage_approved_files(spark, cfg)
    u = sdp_pipeline.refresh()
    assert u.state == "COMPLETED", u.errors
    assert spark.table(cfg.bronze).count() == 3
    assert monthly_totals(spark.table(cfg.gold), cfg) == {"2023-03": Decimal("40"), "2023-04": Decimal("40")}
    old_april_hash = _sha(apr)

    # The source corrects a March pickup in April.
    # Fail staging until the new version is approved.
    test_env.source("2023-04", [trip("2023-04-10 10:00:00", 40.0), trip("2023-03-31 23:00:00", 12.0)])
    new_april_hash = _sha(apr)
    with pytest.raises(PublicationBlocked, match=f"{APR}: received hash {new_april_hash}.*differs"):
        stage_approved_files(spark, cfg)
    assert not os.path.exists(os.path.dirname(version_path(cfg.landing, APR, new_april_hash)))
    assert [
        (r["file_name"], r["expected_sha256"], r["received_sha256"])
        for r in spark.table(cfg.rejections).collect()
    ] == [(APR, old_april_hash, new_april_hash)]

    # The approved correction affects March only.
    test_env.write_manifest({"2023-03": mar, "2023-04": apr})
    approved_april_bytes = apr.read_bytes()
    stage_approved_files(spark, cfg)
    u = sdp_pipeline.refresh()
    assert u.state == "COMPLETED", u.errors
    assert monthly_totals(spark.table(cfg.gold), cfg) == {"2023-03": Decimal("42"), "2023-04": Decimal("40")}
    assert monthly_average(spark.table(cfg.gold), cfg) == Decimal("41")

    def versions(table):
        april = spark.table(table).where(f"source_file = '{APR}'")
        return sorted(row[0] for row in april.select("sha256").distinct().collect())

    assert versions(cfg.bronze) == sorted([old_april_hash, new_april_hash])
    assert versions(cfg.silver) == [new_april_hash]
    published_gold = _rows(spark, cfg.gold)

    # Approve a new April version without staging the file.
    # Trigger the pipeline directly to exercise the missing input guard.
    test_env.source("2023-04", [trip("2023-04-10 10:00:00", 99.0)])
    test_env.write_manifest({"2023-03": mar, "2023-04": apr})
    u = sdp_pipeline.refresh()
    assert u.state == "FAILED"
    assert u.flows.get(gold_name) == "FAILED", u.flows
    assert u.flows.get("batch_validation") == "FAILED", u.flows
    assert any("blocked by validation" in e and "batch_in_bronze" in e for e in u.errors), u.errors
    assert _rows(spark, cfg.gold) == published_gold
    # Silver may change when the staging job is bypassed.
    # Gold must still contain the previous publication.
    assert u.flows.get(silver_name) == "COMPLETED", u.flows
    assert sorted(
        (r[0], r[1]) for r in spark.table(cfg.silver).groupBy("source_file").count().collect()
    ) == [(MAR, 1)]

    # A fractional passenger count must fail before the cast.

    apr.write_bytes(approved_april_bytes)
    test_env.source("2023-03", [trip("2023-03-10 10:00:00", 30.0, passengers=1.5)], style="january")
    test_env.write_manifest({"2023-03": mar, "2023-04": apr})
    stage_approved_files(spark, cfg)
    u = sdp_pipeline.refresh()
    assert u.state == "FAILED"
    assert u.flows.get(silver_name) == "FAILED", u.flows
    assert u.flows.get(gold_name) != "COMPLETED", u.flows
    assert any("passenger_count: non-integer value" in e for e in u.errors), u.errors
    assert _rows(spark, cfg.gold) == published_gold
    # Reapproving an existing April version must reuse the checkpoint.
    # Three initial rows, two corrected April rows and one new March row.
    # Eight rows would indicate duplicate ingestion.
    assert spark.table(cfg.bronze).count() == 6
    assert (
        spark.table(cfg.bronze).where(f"sha256 = '{new_april_hash}'").select("ingested_at").distinct().count()
        == 1
    )
