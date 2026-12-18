"""Isolated scenario fixtures for local Spark and Databricks.

Use unique table and file names. The serverless test job sets IFOOD_TEST_BASE and
IFOOD_TEST_SCHEMA. Otherwise use local Delta and the pytest temporary directory."""

from __future__ import annotations

import hashlib
import io
import json
import os
import shutil
import urllib.request
import uuid
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from batch.config import Config

ON_DATABRICKS = "IFOOD_TEST_BASE" in os.environ


@pytest.fixture
def truncate_download(monkeypatch):
    """Interrupt the selected file transfer without changing its declared size."""
    original = urllib.request.urlopen

    def truncate(path):
        content = path.read_bytes()

        def open_file(request, *args, **kwargs):
            if request.full_url == path.resolve().as_uri():
                response = io.BytesIO(content[: len(content) // 2])
                response.headers = {"Content-Length": str(len(content))}
                return response
            return original(request, *args, **kwargs)

        monkeypatch.setattr(urllib.request, "urlopen", open_file)

    return truncate


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    if ON_DATABRICKS:
        return SparkSession.builder.getOrCreate()
    from delta import configure_spark_with_delta_pip

    builder = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "2")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


# Test data


def trip(pickup: str, total: float, passengers=1, vendor=1, ratecode=1, airport_fee=0.0) -> dict:
    start = datetime.fromisoformat(pickup)
    return {
        "VendorID": vendor,
        "tpep_pickup_datetime": start,
        "tpep_dropoff_datetime": start + timedelta(minutes=10),
        "passenger_count": passengers,
        "RatecodeID": ratecode,
        "PULocationID": 161,
        "DOLocationID": 236,
        "payment_type": 1,
        "total_amount": total,
        "airport_fee": airport_fee,  # Spelling depends on the source month.
    }


# Mirror January and the later physical schemas, including airport fee capitalization.

_TS = pa.timestamp("us")  # Local timestamps without time zone
SOURCE_SCHEMAS = {
    "january": [
        ("VendorID", pa.int64()),
        ("tpep_pickup_datetime", _TS),
        ("tpep_dropoff_datetime", _TS),
        ("passenger_count", pa.float64()),
        ("RatecodeID", pa.float64()),
        ("PULocationID", pa.int64()),
        ("DOLocationID", pa.int64()),
        ("payment_type", pa.int64()),
        ("total_amount", pa.float64()),
        ("airport_fee", pa.float64()),
    ],
    "standard": [
        ("VendorID", pa.int32()),
        ("tpep_pickup_datetime", _TS),
        ("tpep_dropoff_datetime", _TS),
        ("passenger_count", pa.int64()),
        ("RatecodeID", pa.int64()),
        ("PULocationID", pa.int32()),
        ("DOLocationID", pa.int32()),
        ("payment_type", pa.int64()),
        ("total_amount", pa.float64()),
        ("Airport_fee", pa.float64()),
    ],
}


@dataclass
class TestEnvironment:
    base: Path
    schema: str
    suffix: str
    created_tables: list[str] = field(default_factory=list)

    def __post_init__(self):
        self.source_dir = self.base / "source"
        self.source_dir.mkdir(parents=True, exist_ok=True)
        self.manifest = self.base / "manifest.json"

    def config(self, start: str, end: str) -> Config:
        names = {
            c: f"{self.schema}.t{self.suffix}_{c}"
            for c in ("bronze", "silver", "gold", "publications", "rejections")
        }
        self.created_tables = list(names.values())
        return Config(
            manifest=str(self.manifest),
            landing=str(self.base / "landing"),
            start=date.fromisoformat(start),
            end=date.fromisoformat(end),
            **names,
        )

    def source(self, month: str, rows: list[dict], style: str = "standard") -> Path:
        """Write a synthetic monthly Parquet file using the corresponding source schema."""
        fields = SOURCE_SCHEMAS[style]
        names = [n for n, _ in fields]
        data = {n: [row.get("airport_fee" if n == "Airport_fee" else n) for row in rows] for n in names}
        table = pa.table(data, schema=pa.schema(fields))
        path = self.source_dir / f"yellow_tripdata_{month}.parquet"
        pq.write_table(table, path)
        return path

    def write_manifest(self, approved_files: dict[str, Path], pending: dict[str, Path] | None = None) -> None:
        """Pin the current bytes of each test input in a temporary manifest."""
        entries = []
        for status, group in (("approved", approved_files), ("pending", pending or {})):
            for month, path in group.items():
                content = Path(path).read_bytes()
                entries.append(
                    {
                        "file_name": f"yellow_tripdata_{month}.parquet",
                        "url": Path(path).resolve().as_uri(),
                        "bytes": len(content),
                        "sha256": hashlib.sha256(content).hexdigest(),
                        "status": status,
                    }
                )
        self.manifest.write_text(json.dumps({"format_version": 1, "files": entries}), encoding="utf-8")


@pytest.fixture
def test_env(spark, tmp_path):
    suffix = uuid.uuid4().hex[:10]
    if ON_DATABRICKS:
        base = Path(os.environ["IFOOD_TEST_BASE"]) / suffix
        schema = os.environ["IFOOD_TEST_SCHEMA"]
    else:
        base, schema = tmp_path / suffix, "default"
    env = TestEnvironment(base=base, schema=schema, suffix=suffix)
    yield env
    # Drop only tables allocated by this test.
    for table in env.created_tables:
        spark.sql(f"DROP TABLE IF EXISTS {table}")
    shutil.rmtree(base, ignore_errors=True)
