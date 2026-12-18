"""Check published tables against the reference data and persist a JSON report.

Batch uses the recorded Delta snapshots. SDP checks the latest completed update and
current views. Reference aggregates were computed separately in DuckDB for these inputs."""

import argparse
import json
import os
import sys
from datetime import date
from decimal import ROUND_HALF_UP, Decimal

sys.dont_write_bytecode = True

parser = argparse.ArgumentParser()
parser.add_argument("--root", required=True)
parser.add_argument("--engine", choices=["batch", "sdp"], default="batch")
parser.add_argument("--config", default=None)
parser.add_argument("--output", default=None)
args = parser.parse_args()
args.config = args.config or ("config/sdp.json" if args.engine == "sdp" else "config/batch.json")
for folder in ("src", "analysis", "validation"):
    sys.path.insert(0, os.path.join(args.root, folder))

from identity import print_code_identity  # noqa: E402

identity = print_code_identity(args.root)

import pyarrow.parquet as pq  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from batch.config import load_config, load_manifest  # noqa: E402
from landing import version_path  # noqa: E402
from answers import monthly_totals, passengers_by_hour  # noqa: E402
from batch.silver import version_filter, current_version  # noqa: E402
from acceptance import (  # noqa: E402
    AcceptanceReport,
    compare_histograms,
    compare_versions,
    batch_inputs,
    sdp_inputs,
    count_outside_window,
    pyarrow_histogram,
    spark_histogram,
    idempotency_pair,
)

REFERENCE = {
    "file_rows": 16_186_386,
    "period_rows": 16_186_282,
    "march_in_april_file": 41,
    "period_in_other_month_file": 333,
    "average_of_monthly_totals": Decimal("90120269.65"),
    "may_trips": 3_513_645,
    "may_eligible": 3_352_124,
    "may_coverage_pct": Decimal("95.40"),
}
REFERENCE_VERSIONS = {
    "yellow_tripdata_2023-01.parquet": "32df6f67578fa86c484a6b5ef23a5281992ff085521082340b0f9e5889e9a572",
    "yellow_tripdata_2023-02.parquet": "4809e6aaac64f05a62d16a25d55713be1537ad64fc261e895eaf2d2120fe750a",
    "yellow_tripdata_2023-03.parquet": "e7d44943111b007bf0e7084863511886e0db29f862f9a96239383a1f86c6c26e",
    "yellow_tripdata_2023-04.parquet": "95c01c53c865e06489179bdecce3a59603697a1557c4d5d183c20ae13a144dc6",
    "yellow_tripdata_2023-05.parquet": "9bd7d1c557bb9d0413619ba296b4828b884852a70bd07f2230b83f080d9a8591",
}
GOLD_CONTRACT = {
    "VendorID": "bigint",
    "passenger_count": "bigint",
    "total_amount": "double",
    "tpep_pickup_datetime": "timestamp_ntz",
    "tpep_dropoff_datetime": "timestamp_ntz",
}
spark = SparkSession.builder.getOrCreate()
FILE_MONTH = F.regexp_extract("source_file", r"(\d{4}-\d{2})", 1)
PICKUP_MONTH = F.date_format("tpep_pickup_datetime", "yyyy-MM")

cfg = load_config(os.path.join(args.root, args.config))
acceptance = AcceptanceReport(code_identity=identity, spark_version=spark.version, engine=args.engine)
check, detail = acceptance.check, acceptance.detail
TERMINAL_STATES = ("COMPLETED", "FAILED", "CANCELED")


def _short_name(name):
    return (name or "").replace("`", "").rsplit(".", 1)[-1]


def sdp_updates():
    """Collect update and flow status, output rows and expectations in chronological order."""
    states = spark.sql(f"""
        SELECT origin.update_id AS id, min(timestamp) AS started_at, max(timestamp) AS ended_at,
               max_by(details:update_progress.state, timestamp) AS update_state
        FROM {cfg.publications} WHERE event_type = 'update_progress'
        GROUP BY origin.update_id ORDER BY started_at""").collect()
    by_id = {
        r["id"]: {
            "id": r["id"],
            "start": str(r["started_at"]),
            "end": r["ended_at"],
            "state": r["update_state"],
            "flows": {},
            "output_rows": {},
            "expectations": [],
        }
        for r in states
    }
    for r in spark.sql(f"""
            SELECT origin.update_id AS id, origin.flow_name AS flow_name,
                   details:flow_progress.status AS status,
                   CAST(details:flow_progress.metrics.num_output_rows AS BIGINT) AS output_rows,
                   details:flow_progress.data_quality.expectations AS expectations
            FROM {cfg.publications} WHERE event_type = 'flow_progress' ORDER BY timestamp""").collect():
        if r["id"] not in by_id:
            continue
        u, flow = by_id[r["id"]], _short_name(r["flow_name"])
        if r["status"]:  # Metric-only events may lack a status.
            u["flows"][flow] = r["status"]
        u["output_rows"][flow] = u["output_rows"].get(flow, 0) + (r["output_rows"] or 0)
        if r["expectations"]:
            u["expectations"] += [dict(e, flow=flow) for e in json.loads(r["expectations"])]
    return list(by_id.values())


if args.engine == "batch":
    # Published snapshots
    events = spark.table(cfg.publications).orderBy("recorded_at", "gold_version").collect()
    detail(
        "publication_log",
        [
            {
                "event": e["event"],
                "silver_version": e["silver_version"],
                "gold_version": e["gold_version"],
                "recorded_at": str(e["recorded_at"]),
                "run_id": e["run_id"],
            }
            for e in events
        ],
    )
    published = [e for e in events if e["event"] == "published"]
    if not published:
        check("there is a completed batch publication", True, False)
        acceptance.finish(args.output)
    latest = published[-1]
    silver = spark.sql(f"SELECT * FROM {cfg.silver} VERSION AS OF {latest['silver_version']}")
    gold = spark.sql(f"SELECT * FROM {cfg.gold} VERSION AS OF {latest['gold_version']}")

    # Detect writes outside the pipeline and Silver changes after a failed validation.

    current = {"silver": current_version(spark, cfg.silver), "gold": current_version(spark, cfg.gold)}
    detail("current_versions", current)
    check(
        "current Silver and Gold versions = versions of the latest 'published' event",
        {"silver": latest["silver_version"], "gold": latest["gold_version"]},
        current,
    )
else:
    # Pipeline updates
    updates = sdp_updates()
    detail("update_log", [dict(u, end=str(u["end"])) for u in updates])
    finished = [u for u in updates if u["state"] in TERMINAL_STATES]
    completed = [u for u in finished if u["state"] == "COMPLETED"]
    if not finished:
        check("there is a finished SDP update", True, False)
        acceptance.finish(args.output)
    latest = finished[-1]
    publication = [_short_name(cfg.silver), "batch_validation", _short_name(cfg.gold)]
    failed_expectations = [e for e in latest["expectations"] if e.get("failed_records")]
    check(
        "latest finished update: completed, with Silver, validation and Gold completed and "
        "no failed expectation",
        {"state": "COMPLETED", **{f: "COMPLETED" for f in publication}, "failed_expectations": 0},
        {
            "state": latest["state"],
            **{f: latest["flows"].get(f) for f in publication},
            "failed_expectations": len(failed_expectations),
        },
    )
    silver = spark.table(cfg.silver)
    gold = spark.table(cfg.gold)
    validation = spark.table(cfg.silver.rsplit(".", 1)[0] + ".batch_validation")
    detail("batch_validation", [r.asDict() for r in validation.orderBy("source_file", "sha256").collect()])

# Approved file versions and row counts
approved = [
    (e.file_name, e.sha256)
    for e in load_manifest(cfg.manifest)
    if e.approved and e.file_name in cfg.expected_files()
]
check(
    "approved versions in the manifest = versions the references were computed on",
    REFERENCE_VERSIONS,
    dict(approved),
)
bronze = spark.table(cfg.bronze)
approved_bronze = bronze.where(version_filter(approved))
by_batch = {
    (r["source_file"], r["sha256"]): r
    for r in bronze.groupBy("source_file", "sha256")
    .agg(F.count(F.lit(1)).alias("rows"), F.countDistinct("ingested_at").alias("loads"))
    .collect()
}
batch_rows, bronze_sum, parquet_sum = [], 0, 0
for filename, sha in approved:
    num_rows = pq.ParquetFile(version_path(cfg.landing, filename, sha)).metadata.num_rows
    file_batch = by_batch.get((filename, sha))
    bronze_rows = file_batch["rows"] if file_batch else 0
    batch_rows.append(
        {
            "file_name": filename,
            "bronze": bronze_rows,
            "parquet_num_rows": num_rows,
            "loads": file_batch["loads"] if file_batch else 0,
            "match": bronze_rows == num_rows,
        }
    )
    bronze_sum += bronze_rows
    parquet_sum += num_rows
detail("rows_per_file", batch_rows)
detail("batches_in_bronze", sorted(f"{a} {s}" for a, s in by_batch))
check("rows in the five files (Bronze)", REFERENCE["file_rows"], bronze_sum)
check("rows in the five files (Parquet num_rows)", REFERENCE["file_rows"], parquet_sum)
check(
    "Bronze = num_rows per file and one load per batch",
    True,
    all(row["match"] and row["loads"] == 1 for row in batch_rows),
)
check("rows in the period (published Silver)", REFERENCE["period_rows"], silver.count())
check("rows in the period (published Gold)", REFERENCE["period_rows"], gold.count())
check(
    "published Silver and Gold: no row outside the window or without a pickup time",
    {"silver": 0, "gold": 0},
    {"silver": count_outside_window(silver, cfg), "gold": count_outside_window(gold, cfg)},
)

# File month versus pickup month
matrix = (
    approved_bronze.groupBy(FILE_MONTH.alias("file_month"), PICKUP_MONTH.alias("pickup_month"))
    .count()
    .orderBy("file_month", "pickup_month")
    .collect()
)
detail(
    "file_month_x_pickup_month (Bronze, approved versions, all rows)",
    [{"file_month": r["file_month"], "pickup_month": r["pickup_month"], "rows": r["count"]} for r in matrix],
)
cross_month = silver.where(FILE_MONTH != PICKUP_MONTH)
check(
    "March pickups in the April file",
    REFERENCE["march_in_april_file"],
    cross_month.where((FILE_MONTH == "2023-04") & (PICKUP_MONTH == "2023-03")).count(),
)
check(
    "period pickups in another month's file",
    REFERENCE["period_in_other_month_file"],
    cross_month.count(),
)

# Monthly totals
totals = monthly_totals(gold, cfg)
detail("monthly_totals", [{"pickup_month": m, "total_amount": str(v)} for m, v in totals.items()])
average = sum(totals.values(), Decimal(0)) / len(totals)
detail("unrounded_average", str(average))
check(
    "average of the five monthly totals (US$, 2 decimal places)",
    REFERENCE["average_of_monthly_totals"],
    average.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP),
)

# May passenger counts by pickup hour
hourly = [r.asDict() for r in passengers_by_hour(gold, date(2023, 5, 1), date(2023, 6, 1)).collect()]
detail("may_by_hour", hourly)
trips = sum(h["trips"] for h in hourly)
eligible_count = sum(h["eligible"] for h in hourly)
check("May: trips", REFERENCE["may_trips"], trips)
check("May: trips eligible for the average", REFERENCE["may_eligible"], eligible_count)
check(
    "May: coverage (%)",
    REFERENCE["may_coverage_pct"],
    (Decimal(eligible_count) * 100 / Decimal(trips)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP),
)
detail(
    "may_by_file",
    [
        {"file_month": r["file_month"], "rows": r["count"]}
        for r in silver.where(PICKUP_MONTH == "2023-05")
        .groupBy(FILE_MONTH.alias("file_month"))
        .count()
        .orderBy("file_month")
        .collect()
    ],
)

# Pickup times in Spark and PyArrow
# Filter Spark to the approved versions.
# Otherwise superseded files would inflate the histogram.
original_tz = spark.conf.get("spark.sql.session.timeZone")
hourly_references = {
    filename: pyarrow_histogram(version_path(cfg.landing, filename, sha)) for filename, sha in approved
}
spark_by_zone = {f: spark_histogram(spark, approved_bronze, f) for f in ("America/New_York", "UTC")}
time_zone_comparison = compare_histograms(hourly_references, spark_by_zone)
detail("original_session_time_zone", original_tz)
detail("spark_x_pyarrow_time_zone (approved versions, all rows, by date and hour)", time_zone_comparison)
check(
    "pickup hour in Spark = PyArrow for every file and session time zone",
    True,
    all(c["differing_buckets"] == 0 for c in time_zone_comparison),
)

# Gold schema
types = dict(gold.dtypes)
detail("gold_types", types)
check("Gold contract (five columns and types)", GOLD_CONTRACT, types)

# Idempotency
# Compare consecutive runs with the same inputs.
# A correction may legitimately change the published result.
if args.engine == "sdp":
    # Compare current SDP views with the same published batch versions.
    # Use Bronze history to detect additional writes.
    detail(
        "idempotency_inputs",
        [
            {"id": u["id"], "start": u["start"], "bronze_flows": sorted(sdp_inputs(u) or ())}
            for u in completed
        ],
    )
    pair = idempotency_pair(completed, sdp_inputs)
    if pair:
        first, last_success = pair
        detail("idempotency_compared_pair", {"first": first["id"], "last": last_success["id"]})
        inserted = {f: n for f, n in last_success["output_rows"].items() if f.startswith("bronze_")}
        detail("rows_written_by_bronze_flows_in_last_update", inserted)
        check("idempotency: Bronze flows wrote no rows in the last update", 0, sum(inserted.values()))
        try:
            history = [
                {
                    "version": h["version"],
                    "timestamp": h["timestamp"],
                    "operation": h["operation"],
                    "rows_written": int((h["operationMetrics"] or {}).get("numOutputRows") or 0),
                }
                for h in spark.sql(f"DESCRIBE HISTORY {cfg.bronze}").collect()
            ]
            detail("bronze_history", [dict(h, timestamp=str(h["timestamp"])) for h in history])
            version_before = max(h["version"] for h in history if h["timestamp"] <= first["end"])
            later_writes = [h for h in history if h["timestamp"] > first["end"] and h["rows_written"]]
            rows_before = spark.sql(
                f"SELECT count(*) FROM {cfg.bronze} VERSION AS OF {version_before}"
            ).first()[0]
            detail("bronze_version_at_end_of_first_update", version_before)
            check("idempotency: no new Bronze rows", rows_before, bronze.count())
            check(
                "idempotency: no Bronze row writes after the first update",
                0,
                len(later_writes),
            )
        except Exception as error:  # Report unavailable history explicitly.
            detail("bronze_history", f"unavailable: {str(error)[:300]}")
    else:
        detail(
            "idempotency_compared_pair",
            "not applicable: fewer than two consecutive completed updates with the latest inputs",
        )
else:
    entries = batch_inputs(events)
    detail(
        "idempotency_inputs",
        [
            {
                "run_id": p["run_id"],
                "recorded_at": str(p["recorded_at"]),
                "batches": None
                if entries.get(p["run_id"]) is None
                else sorted(f"{a} {s}" for a, s in entries[p["run_id"]]),
            }
            for p in published
        ],
    )
    pair = idempotency_pair(published, lambda p: entries.get(p["run_id"]))
    if pair:
        p1, p2 = pair
        detail("idempotency_compared_pair", {"first": p1["run_id"], "last": p2["run_id"]})
        history = (
            spark.sql(f"DESCRIBE HISTORY {cfg.bronze}").select("version", "timestamp", "operation").collect()
        )
        detail(
            "bronze_history",
            [
                {"version": h["version"], "timestamp": str(h["timestamp"]), "operation": h["operation"]}
                for h in history
            ],
        )
        later_writes = [
            h
            for h in history
            if h["operation"] in ("WRITE", "MERGE", "UPDATE", "DELETE", "STREAMING UPDATE")
            and h["timestamp"] > p1["recorded_at"]
        ]
        version_before = max(h["version"] for h in history if h["timestamp"] <= p1["recorded_at"])
        rows_before = spark.sql(f"SELECT count(*) FROM {cfg.bronze} VERSION AS OF {version_before}").first()[
            0
        ]
        detail("bronze_version_at_first_publication", version_before)
        check("idempotency: no new Bronze rows", rows_before, bronze.count())
        check("idempotency: no Bronze writes after the first publication", 0, len(later_writes))
        check(
            "idempotency: Silver EXCEPT ALL (1->2, 2->1)",
            (0, 0),
            compare_versions(spark, cfg.silver, p1["silver_version"], p2["silver_version"]),
        )
        check(
            "idempotency: Gold EXCEPT ALL (1->2, 2->1)",
            (0, 0),
            compare_versions(spark, cfg.gold, p1["gold_version"], p2["gold_version"]),
        )
    else:
        detail(
            "idempotency_compared_pair",
            "not applicable: fewer than two consecutive publications with the latest inputs",
        )

# Save results before signaling failure.
acceptance.finish(args.output)
