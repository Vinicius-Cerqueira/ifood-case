"""Compare batch and SDP tables in both directions using EXCEPT ALL.

Read the published batch snapshots and current SDP tables. Exclude ingestion timestamps
but retain lineage and duplicate occurrences. Save the differences before exiting."""

import argparse
import json
import os
import sys

sys.dont_write_bytecode = True

parser = argparse.ArgumentParser()
parser.add_argument("--root", required=True)
parser.add_argument("--batch-config", default="config/batch.json")
parser.add_argument("--sdp-config", default="config/sdp.json")
parser.add_argument("--output", default=None)
args = parser.parse_args()
sys.path.insert(0, os.path.join(args.root, "src"))

from identity import print_code_identity  # noqa: E402

identity = print_code_identity(args.root)

from pyspark.sql import SparkSession  # noqa: E402

from batch.config import load_config  # noqa: E402
from batch.gold import latest_publication  # noqa: E402

TECHNICAL_COLUMNS = {"bronze": ["ingested_at"], "silver": ["ingested_at"], "gold": []}

spark = SparkSession.builder.getOrCreate()
batch_cfg = load_config(os.path.join(args.root, args.batch_config))
sdp = load_config(os.path.join(args.root, args.sdp_config))

latest = latest_publication(spark, batch_cfg)
batch_side = {
    "bronze": (batch_cfg.bronze, spark.table(batch_cfg.bronze)),
    "silver": (
        f"{batch_cfg.silver} VERSION AS OF {latest['silver_version']}",
        spark.sql(f"SELECT * FROM {batch_cfg.silver} VERSION AS OF {latest['silver_version']}"),
    ),
    "gold": (
        f"{batch_cfg.gold} VERSION AS OF {latest['gold_version']}",
        spark.sql(f"SELECT * FROM {batch_cfg.gold} VERSION AS OF {latest['gold_version']}"),
    ),
}
sdp_side = {"bronze": sdp.bronze, "silver": sdp.silver, "gold": sdp.gold}

result = {
    "code_identity": identity,
    "spark_version": spark.version,
    "batch_publication": {
        "recorded_at": str(latest["recorded_at"]),
        "silver_version": latest["silver_version"],
        "gold_version": latest["gold_version"],
        "run_id": latest["run_id"],
    },
    "tables": [],
}

for layer in ("silver", "gold", "bronze"):
    batch_source, batch_df = batch_side[layer]
    sdp_df = spark.table(sdp_side[layer])
    excluded = TECHNICAL_COLUMNS[layer]
    a, b = sdp_df.drop(*excluded), batch_df.drop(*excluded)
    item = {
        "layer": layer,
        "sdp": sdp_side[layer],
        "batch": batch_source,
        "excluded_columns": excluded,
        "same_types": a.dtypes == b.dtypes,
        "sdp_rows": a.count(),
        "batch_rows": b.count(),
        "sdp_except_all_batch": None,
        "batch_except_all_sdp": None,
        "sdp_only_samples": [],
        "batch_only_samples": [],
    }
    if item["same_types"]:
        # EXCEPT ALL matches columns by position and may coerce incompatible types.
        for left, right, count_key, sample_key in (
            (a, b, "sdp_except_all_batch", "sdp_only_samples"),
            (b, a, "batch_except_all_sdp", "batch_only_samples"),
        ):
            difference = left.exceptAll(right)
            item[count_key] = difference.count()
            if item[count_key]:
                item[sample_key] = [str(r) for r in difference.limit(5).collect()]
    else:
        item["sdp_types"], item["batch_types"] = a.dtypes, b.dtypes
    item["equal"] = (
        item["same_types"] and item["sdp_except_all_batch"] == 0 and item["batch_except_all_sdp"] == 0
    )
    result["tables"].append(item)
    print(
        f"[{'EQUAL' if item['equal'] else 'MISMATCH'}] {layer}: SDP {item['sdp_rows']} rows, "
        f"batch {item['batch_rows']} rows; SDP EXCEPT ALL batch = {item['sdp_except_all_batch']}; "
        f"batch EXCEPT ALL SDP = {item['batch_except_all_sdp']}; same types = {item['same_types']}; "
        f"excluded: {excluded or 'none'}"
    )

mismatches = [t["layer"] for t in result["tables"] if not t["equal"]]
result["mismatches"] = mismatches
if args.output:
    os.makedirs(os.path.dirname(args.output) or ".", exist_ok=True)
    with open(args.output, "w", encoding="utf-8") as fh:
        json.dump(result, fh, ensure_ascii=False, indent=2, default=str)
    print(f"result saved to {args.output}")
if mismatches:
    raise SystemExit(f"tables differ between the pipelines: {mismatches}")
