"""Download and verify each TLC file before the SDP refresh task.

Use the same staging logic as the batch workflow. Auto Loader reads the approved
files from the SDP landing volume. A failed staging task prevents the refresh."""

from __future__ import annotations

import argparse
import logging

from pyspark.sql import SparkSession

from batch.config import load_config
from landing import stage_approved_files

log = logging.getLogger(__name__)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    spark = SparkSession.builder.getOrCreate()
    log.info("spark.version=%s", spark.version)
    for staging in stage_approved_files(spark, load_config(args.config)):
        log.info(
            "Staged %s sha256=%s rows=%s path=%s",
            staging.file_name,
            staging.sha256,
            staging.file_rows,
            staging.path,
        )
