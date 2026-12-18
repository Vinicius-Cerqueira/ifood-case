"""Run the batch workflow: landing, Bronze, Silver, quality checks and Gold.

Validate the Silver snapshot before replacing Gold. Record the completed publication
only after the Gold write succeeds. Run with python -m batch.pipeline --config config/batch.json."""

from __future__ import annotations

import argparse
import logging
import uuid

from pyspark.sql import SparkSession

from batch.bronze import ingest_bronze
from batch.config import Config, PublicationBlocked, load_config
from batch.gold import publish_gold, record_event
from batch.quality import validate_publication
from batch.silver import rebuild_silver
from landing import stage_approved_files

log = logging.getLogger(__name__)


def run_pipeline(spark: SparkSession, cfg: Config, run_id: str | None = None) -> dict:
    run_id = run_id or uuid.uuid4().hex
    staged = stage_approved_files(spark, cfg)
    inserted = []
    for file in staged:
        if ingest_bronze(spark, cfg, file.file_name, file.sha256, file.path):
            inserted.append(file.file_name)

    source_rows = {(file.file_name, file.sha256): file.file_rows for file in staged}
    approved = list(source_rows)
    silver_version = rebuild_silver(spark, cfg, approved)
    batches = validate_publication(spark, cfg, approved, silver_version, source_rows)
    record_event(spark, cfg, "validated", run_id, silver_version, batches=batches)
    published_version, gold_version = publish_gold(spark, cfg, run_id=run_id)
    record_event(spark, cfg, "published", run_id, published_version, gold_version=gold_version)
    return {
        "run_id": run_id,
        "bronze_inserted": inserted,
        "silver_version": silver_version,
        "published_silver_version": published_version,
        "gold_version": gold_version,
        "batches": batches,
    }


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    spark = SparkSession.builder.getOrCreate()
    log.info("spark.version=%s", spark.version)
    try:
        result = run_pipeline(spark, load_config(args.config))
    except PublicationBlocked as error:
        log.error("%s", error)
        raise
    log.info("Publication completed: %s", result)


if __name__ == "__main__":
    main()
