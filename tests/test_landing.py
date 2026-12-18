"""Exercise local Parquet files and the preflight check without a JVM or cloud access."""

from pathlib import Path

import pyarrow as pa
import pytest
from conftest import TestEnvironment as Environment
from conftest import trip
from pyspark.sql import types as T

import batch.pipeline as batch
import landing
from batch.bronze import plan_bronze_casts
from batch.config import PublicationBlocked
from sdp.transformations import RESCUED_COLUMN, staged_versions


@pytest.fixture
def april(tmp_path):
    env = Environment(tmp_path, "default", "local")
    path = env.source("2023-04", [trip("2023-03-31 23:59:00", 10.0)])
    env.write_manifest({"2023-04": path})
    return env, path


def test_replay_and_changed_bytes(april, monkeypatch):
    env, path = april
    cfg = env.config("2023-04-01", "2023-05-01")
    [first] = landing.stage_approved_files(None, cfg)
    assert first.file_rows == 1
    assert landing.stage_approved_files(None, cfg) == [first]
    original = path.read_bytes()
    env.source("2023-04", [trip("2023-03-31 23:59:00", 12.0)])
    audit = []
    monkeypatch.setattr(landing, "record_rejections", lambda spark, table, rows: audit.extend(rows))
    with pytest.raises(PublicationBlocked, match="differs"):
        landing.stage_approved_files(None, cfg)
    assert audit[0]["expected_sha256"] == first.sha256 != audit[0]["received_sha256"]
    assert Path(first.path).read_bytes() == original
    assert [file.sha256 for file in staged_versions(cfg)] == [first.sha256]


def test_missing_month_stops_batch_before_bronze(april, monkeypatch):
    env, _ = april
    cfg = env.config("2023-03-01", "2023-05-01")
    monkeypatch.setattr(batch, "ingest_bronze", lambda *args: pytest.fail("unexpected Bronze write"))
    with pytest.raises(PublicationBlocked, match="2023-03.parquet: missing batch"):
        batch.run_pipeline(None, cfg)
    assert len(staged_versions(cfg)) == 1  # A March pickup in April cannot replace the March file.


def test_incomplete_download_leaves_no_version(april, truncate_download):
    env, path = april
    cfg = env.config("2023-04-01", "2023-05-01")
    truncate_download(path)
    with pytest.raises(OSError, match="Incomplete download"):
        landing.stage_approved_files(None, cfg)
    assert not staged_versions(cfg)
    assert not list((Path(cfg.landing) / "_tmp").iterdir())


def test_matching_hash_does_not_make_an_invalid_parquet_readable(april):
    env, path = april
    cfg = env.config("2023-04-01", "2023-05-01")
    path.write_bytes(b"not a parquet")
    env.write_manifest({"2023-04": path})
    with pytest.raises(pa.ArrowInvalid):
        landing.stage_approved_files(None, cfg)
    assert not staged_versions(cfg)
    assert not list((Path(cfg.landing) / "_tmp").iterdir())


def test_unexpected_initial_column_is_not_rescued():
    schema = T.StructType(
        [
            T.StructField("VendorID", T.IntegerType()),
            T.StructField("passenger_count", T.LongType()),
            T.StructField("total_amount", T.DoubleType()),
            T.StructField("tpep_pickup_datetime", T.TimestampNTZType()),
            T.StructField("tpep_dropoff_datetime", T.TimestampNTZType()),
            T.StructField(RESCUED_COLUMN, T.StringType()),
        ]
    )
    plan_bronze_casts(schema, ignore=(RESCUED_COLUMN,))
    schema.add("vehicle_color", T.StringType())
    with pytest.raises(PublicationBlocked, match="unexpected column: vehicle_color"):
        plan_bronze_casts(schema, ignore=(RESCUED_COLUMN,))
