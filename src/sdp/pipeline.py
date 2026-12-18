"""Declare the streaming Bronze table, Silver, validation and Gold views.

The preceding job task stages the approved files. Register one Auto Loader flow per
staged version and retain older flows so a restored version keeps its checkpoint.
Gold runs its own checks because a failed validation view can retain earlier results.
Pipeline settings ifood.root and ifood.config point to the project and its JSON config."""

import os
import sys

from pyspark import pipelines as dp
from pyspark.sql import SparkSession

spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
_ROOT = spark.conf.get("ifood.root")
if os.path.join(_ROOT, "src") not in sys.path:
    sys.path.insert(0, os.path.join(_ROOT, "src"))

from batch.bronze import bronze_schema_ddl  # noqa: E402
from batch.config import load_config, load_manifest  # noqa: E402
from sdp import transformations as tr  # noqa: E402

CFG = load_config(spark.conf.get("ifood.config"), root=_ROOT)
BATCHES = tr.expected_batches(CFG, load_manifest(CFG.manifest))
APPROVED = tr.approved_versions(BATCHES)
STAGED = tr.staged_versions(CFG)
# The pipeline supplies the catalog and schema.
BRONZE, SILVER, GOLD = (t.rsplit(".", 1)[-1] for t in (CFG.bronze, CFG.silver, CFG.gold))
# Enable the timestampNtz table feature at creation time.

NTZ = {"delta.feature.timestampNtz": "supported"}

# Bronze

dp.create_streaming_table(
    name=BRONZE,
    comment="Append-only Bronze trips with one Auto Loader flow per staged file version.",
    schema=bronze_schema_ddl(),
    # Block destructive changes to the append-only table.
    # Keep data and checkpoints across full refreshes.
    table_properties={"delta.appendOnly": "true", "pipelines.reset.allowed": "false", **NTZ},
)


def _register_flow(file_batch: tr.ExpectedBatch) -> None:
    @dp.append_flow(target=BRONZE, name=tr.flow_name(file_batch))
    def _flow():
        stream = (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "parquet")
            .option("pathGlobFilter", file_batch.file_name)
            .load(file_batch.directory)
        )
        return tr.normalize_stream(stream, file_batch.file_name, file_batch.sha256)


# Keep a stable flow for every staged version, including those no longer selected.
# The manifest selects the versions for Silver. A missing file fails validation.


for _version in STAGED:
    _register_flow(_version)

# Silver, batch checks and Gold


@dp.materialized_view(
    name=SILVER,
    comment="Approved trips by pickup time, normalized without deduplication.",
    table_properties=NTZ,
)
def silver_trips():
    return tr.build_silver(spark.read.table(BRONZE), APPROVED, CFG)


def _batch_checks():
    return tr.validate_batches(
        spark.read.table(BRONZE),
        spark.read.table(SILVER),
        tr.expected_batches_df(spark, BATCHES),
        CFG,
    )


@dp.materialized_view(
    name="batch_validation",
    comment="Row counts, amount totals and validation rules per source file and hash.",
)
@dp.expect_all_or_fail({name: f"NOT array_contains(reasons, '{name}')" for name in tr.RULES})
def batch_validation():
    return _batch_checks()


@dp.materialized_view(
    name=GOLD,
    comment="Five consumer columns, refreshed only after successful batch validation.",
    table_properties=NTZ,
)
def gold_trips():
    return tr.build_gold(spark.read.table(SILVER), tr.publication_gate(_batch_checks()))
