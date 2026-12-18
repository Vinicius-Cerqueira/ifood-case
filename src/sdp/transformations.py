"""DataFrame transformations for the declarative pipeline.

Share the batch schema and window rules. Express failures inside the query using
raise_error so an invalid result cannot replace previously published data."""

from __future__ import annotations

import hashlib
import os
from dataclasses import dataclass

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from batch.bronze import (
    plan_bronze_casts,
    precision_violations,
    project_bronze,
    with_lineage,
)
from batch.config import Config, ManifestEntry
from batch.gold import GOLD_COLUMNS
from batch.quality import SUM_TYPE
from batch.silver import (
    SILVER_COLUMNS,
    integer_violations,
    pickup_window,
    project_silver,
    version_filter,
)
from landing import version_path

RESCUED_COLUMN = "_rescued_data"  # Added by Auto Loader during schema inference

# Each rule is evaluated per (source_file, sha256).
# Expressions must return true or false, never NULL.
RULES = {
    "version_approved_in_manifest": "coalesce(approved, false)",
    "batch_in_bronze": "coalesce(bronze_rows, 0) > 0",
    "one_load_per_batch": "coalesce(loads, 0) = 1",
    "bronze_matches_parquet": "coalesce(bronze_rows = parquet_rows, false)",
    "bronze_silver_count": "coalesce(bronze_window_rows, 0) = coalesce(silver_rows, 0)",
    "bronze_silver_sum": "bronze_window_sum <=> silver_sum",
    "silver_in_window": "coalesce(silver_window_rows, 0) = coalesce(silver_rows, 0)",
}


@dataclass(frozen=True)
class ExpectedBatch:
    file_name: str
    sha256: str | None  # None when there is no approved manifest entry
    path: str | None  # Path of the approved version
    parquet_rows: int | None  # Footer row count, or None if the file is absent

    @property
    def directory(self) -> str | None:
        return os.path.dirname(self.path) if self.path else None


def expected_batches(cfg: Config, manifest: list[ManifestEntry]) -> list[ExpectedBatch]:
    """Match every expected input file to its approved version and local Parquet metadata."""
    import pyarrow.parquet as pq

    by_file = {e.file_name: e for e in manifest}
    batches = []
    for file_name in cfg.expected_files():
        entry = by_file.get(file_name)
        if entry is None or not entry.approved:
            batches.append(ExpectedBatch(file_name, None, None, None))
            continue
        path = version_path(cfg.landing, file_name, entry.sha256)
        rows = pq.ParquetFile(path).metadata.num_rows if os.path.exists(path) else None
        batches.append(ExpectedBatch(file_name, entry.sha256, path, rows))
    return batches


def staged_versions(cfg: Config) -> list[ExpectedBatch]:
    """List staged versions, including versions superseded by a later approval."""
    versions = []
    for file_name in cfg.expected_files():
        folder = os.path.dirname(os.path.dirname(version_path(cfg.landing, file_name, "")))
        if not os.path.isdir(folder):
            continue
        for name in sorted(os.listdir(folder)):
            sha = name.removeprefix("sha256_")
            path = version_path(cfg.landing, file_name, sha)
            if name.startswith("sha256_") and os.path.exists(path):
                versions.append(ExpectedBatch(file_name, sha, path, None))
    return versions


def flow_name(file_batch: ExpectedBatch) -> str:
    """Generate a stable flow name from the month, content hash and directory."""
    month = file_batch.file_name.removesuffix(".parquet").rsplit("_", 1)[-1].replace("-", "_")
    directory = hashlib.sha256(file_batch.directory.encode("utf-8")).hexdigest()[:8]
    return f"bronze_{month}_{file_batch.sha256[:12]}_{directory}"


# Validation guards


def _guard(failures: list[tuple[Column, Column]]) -> Column:
    """Build a filter that raises the first applicable error.

    Treat NULL as false explicitly so optimizer rewrites cannot trigger a spurious error."""
    if not failures:
        return F.lit(True)
    expression = None
    for condition, message in failures:
        condition = F.coalesce(condition, F.lit(False))
        expression = (
            F.when(condition, F.raise_error(message))
            if expression is None
            else expression.when(condition, F.raise_error(message))
        )
    return expression.otherwise(F.lit(True))


# Bronze


def normalize_stream(df: DataFrame, file_name: str, sha256: str) -> DataFrame:
    """Normalize one Auto Loader stream and reject rescued data or lossy casts."""
    plan = plan_bronze_casts(df.schema, ignore=(RESCUED_COLUMN,))
    failures = []
    if RESCUED_COLUMN in df.columns:
        rescued = F.col(RESCUED_COLUMN)
        message = F.concat(F.lit(f"{file_name}: data outside the inferred schema: "), rescued)
        failures.append((rescued.isNotNull(), message))
    for name, invalid in precision_violations(plan).items():
        message = F.concat(
            F.lit(f"{file_name}: {name} without an exact DOUBLE representation: "),
            F.col(f"`{name}`").cast("string"),
        )
        failures.append((invalid, message))
    rows = project_bronze(df.where(_guard(failures)), plan)
    return with_lineage(rows, file_name, sha256)


# Silver


def build_silver(bronze: DataFrame, approved: list[tuple[str, str]], cfg: Config) -> DataFrame:
    """Select approved trips by pickup time and reject fractional values before casting."""
    source = bronze.where(version_filter(approved) & pickup_window(cfg))
    failures = []
    for name, invalid in integer_violations().items():
        message = F.concat(
            F.lit(f"{name}: non-integer value; casting to BIGINT would lose information: "),
            F.col(name).cast("string"),
            F.lit(" in "),
            F.col("source_file"),
        )
        failures.append((invalid, message))
    return project_silver(source.where(_guard(failures)))


# Publication checks

_EXPECTED_SCHEMA = T.StructType(
    [
        T.StructField("source_file", T.StringType()),
        T.StructField("sha256", T.StringType()),
        T.StructField("parquet_rows", T.LongType()),
    ]
)


def expected_batches_df(spark: SparkSession, batches: list[ExpectedBatch]) -> DataFrame:
    rows = [(batch.file_name, batch.sha256, batch.parquet_rows) for batch in batches]
    return spark.createDataFrame(rows, _EXPECTED_SCHEMA)


def validate_batches(bronze: DataFrame, silver: DataFrame, expected: DataFrame, cfg: Config) -> DataFrame:
    """Reconcile expected versions, Bronze loads, Parquet counts and Silver totals.

    Keep unexpected Silver rows and missing inputs visible by joining on file and hash."""
    in_window = pickup_window(cfg)
    key = ["source_file", "sha256"]
    bronze_stats = bronze.groupBy(*key).agg(
        F.count(F.lit(1)).alias("bronze_rows"),
        F.countDistinct("ingested_at").alias("loads"),
        F.sum(F.when(in_window, 1).otherwise(0)).cast("bigint").alias("bronze_window_rows"),
        F.sum(F.when(in_window, F.col("total_amount").cast(SUM_TYPE))).alias("bronze_window_sum"),
    )
    silver_stats = silver.groupBy(*key).agg(
        F.count(F.lit(1)).alias("silver_rows"),
        F.count(F.when(in_window, 1)).alias("silver_window_rows"),
        F.sum(F.col("total_amount").cast(SUM_TYPE)).alias("silver_sum"),
    )
    expected_rows = expected.withColumn("approved", F.col("sha256").isNotNull())
    # Missing approvals have a null hash and cannot match a loaded version.
    batches = (
        expected_rows.join(silver_stats, key, "full_outer")
        .join(bronze_stats, key, "left")
        .select(
            "source_file",
            "sha256",
            "approved",
            "parquet_rows",
            "bronze_rows",
            "loads",
            "bronze_window_rows",
            "bronze_window_sum",
            "silver_rows",
            "silver_sum",
            "silver_window_rows",
        )
    )
    reasons = F.filter(
        F.array(*[F.when(~F.expr(rule), F.lit(name)) for name, rule in RULES.items()]),
        lambda m: m.isNotNull(),
    )
    # Keep the helper column out of the persisted validation schema.
    return (
        batches.withColumn("reasons", reasons)
        .drop("silver_window_rows")
        .withColumn("ok", F.size("reasons") == 0)
    )


def publication_gate(validation: DataFrame) -> DataFrame:
    """Produce one row even for an empty input. Fail unless all expected batches pass."""
    detail = F.concat_ws(
        " ",
        F.col("source_file"),
        F.coalesce(F.col("sha256"), F.lit("(no approved version)")),
        F.concat_ws(",", F.col("reasons")),
    )
    failures = F.collect_list(F.when(~F.col("ok"), detail))
    summary = validation.agg(
        F.count(F.lit(1)).alias("batches"),
        F.sum(F.when(F.col("ok"), 0).otherwise(1)).alias("failed_batches"),
        F.concat_ws("; ", F.sort_array(failures)).alias("detail"),
    )
    passed = F.coalesce((F.col("batches") > 0) & (F.col("failed_batches") == 0), F.lit(False))
    return summary.select(
        F.when(passed, F.lit(True))
        .otherwise(F.raise_error(F.concat(F.lit("publication blocked by validation: "), F.col("detail"))))
        .cast("boolean")
        .alias("released")
    )


def build_gold(silver: DataFrame, released: DataFrame) -> DataFrame:
    """Project the five columns only after the in-query publication check succeeds.

    A join could be optimized away for an empty Silver. The union keeps validation in
    a separate branch that adds no rows when it succeeds."""
    gate = released.where(~F.col("released")).select(
        *[F.lit(None).cast(SILVER_COLUMNS[c]).alias(c) for c in GOLD_COLUMNS]
    )
    return silver.select(*GOLD_COLUMNS).unionByName(gate)


def approved_versions(batches: list[ExpectedBatch]) -> list[tuple[str, str]]:
    return [(batch.file_name, batch.sha256) for batch in batches if batch.sha256]
