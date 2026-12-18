"""Acceptance checks shared by the batch and SDP verification jobs.

Compare pickup times on approved versions only. Test idempotency only when consecutive
runs have equal inputs."""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta
from typing import Callable, Hashable, Sequence, TypeVar

T = TypeVar("T")


class AcceptanceReport:
    def __init__(self, **metadata_fields):
        self.result = {**metadata_fields, "criteria": [], "details": {}}

    def check(self, name: str, reference, actual, matches: bool | None = None) -> bool:
        matches = (reference == actual) if matches is None else matches
        self.result["criteria"].append(
            {"criterion": name, "reference": str(reference), "observed": str(actual), "match": bool(matches)}
        )
        print(f"[{'OK' if matches else 'MISMATCH'}] {name}: reference {reference} | observed {actual}")
        return bool(matches)

    def detail(self, name: str, value) -> None:
        self.result["details"][name] = value
        print(f"--- {name}")
        for row in value if isinstance(value, list) else [value]:
            print("   ", row)

    def mismatches(self) -> list[str]:
        return [c["criterion"] for c in self.result["criteria"] if not c["match"]]

    def finish(self, output: str | None = None) -> None:
        """Save the JSON report before failing the job on any discrepancy."""
        mismatches = self.mismatches()
        self.result["mismatches"] = mismatches
        print(f"criteria: {len(self.result['criteria'])}; mismatches: {len(mismatches)}")
        if output:
            folder = os.path.dirname(output)
            if folder:
                os.makedirs(folder, exist_ok=True)
            with open(output, "w", encoding="utf-8") as fh:
                json.dump(self.result, fh, ensure_ascii=False, indent=2, default=str)
            print(f"result saved to {output}")
        if mismatches:
            raise SystemExit(f"mismatched criteria: {mismatches}")


# Pickup time checks


NO_PICKUP = "(no pickup)"


def pyarrow_histogram(path: str) -> dict[str, int]:
    """Count rows by local date and hour in the Parquet file without converting time zones."""
    import numpy as np
    import pyarrow.parquet as pq

    column = pq.read_table(path, columns=["tpep_pickup_datetime"]).column(0)
    assert column.type.tz is None, f"timestamp with a time zone in {path}"
    per_hour = {"s": 3_600, "ms": 3_600_000, "us": 3_600_000_000, "ns": 3_600_000_000_000}[column.type.unit]
    values = column.drop_null().cast("int64").to_numpy(zero_copy_only=False)
    buckets, counts = np.unique(np.floor_divide(values, per_hour), return_counts=True)
    epoch = datetime(1970, 1, 1)
    hist = {
        (epoch + timedelta(hours=int(b))).strftime("%Y-%m-%d %H"): int(c) for b, c in zip(buckets, counts)
    }
    if column.null_count:
        hist[NO_PICKUP] = int(column.null_count)
    return hist


def spark_histogram(spark, df, tz_name: str) -> dict[str, dict[str, int]]:
    """Count pickups by file and hour, restoring the original Spark session time zone."""
    from pyspark.sql import functions as F

    previous = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", tz_name)
    try:
        rows = (
            df.groupBy("source_file", F.date_format("tpep_pickup_datetime", "yyyy-MM-dd HH").alias("h"))
            .count()
            .collect()
        )
    finally:
        spark.conf.set("spark.sql.session.timeZone", previous)
    by_file: dict[str, dict[str, int]] = {}
    for r in rows:
        by_file.setdefault(r["source_file"], {})[r["h"] or NO_PICKUP] = r["count"]
    return by_file


def compare_histograms(
    references: dict[str, dict[str, int]], spark_by_zone: dict[str, dict[str, dict[str, int]]]
) -> list[dict]:
    """Compare Spark and PyArrow histograms per file and session time zone."""
    comparison = []
    for file_name, reference in references.items():
        for tz_name, hist in spark_by_zone.items():
            actual = hist.get(file_name, {})
            different = sorted(k for k in set(reference) | set(actual) if reference.get(k) != actual.get(k))
            comparison.append(
                {
                    "file_name": file_name,
                    "session_time_zone": tz_name,
                    "date_hour_buckets": len(reference),
                    "rows": sum(reference.values()),
                    "differing_buckets": len(different),
                    "differing_samples": different[:5],
                }
            )
    return comparison


# Pickup window


def count_outside_window(df, cfg) -> int:
    """Count missing pickups and timestamps outside [start, end)."""
    from pyspark.sql import functions as F

    from batch.silver import pickup_window

    return df.where(~F.coalesce(pickup_window(cfg), F.lit(False))).count()


# Idempotency checks


def batch_inputs(events) -> dict[str, frozenset | None]:
    """Map run IDs to the approved (file, hash) pairs in their validation events.

    An event without a batch list does not establish which inputs were used."""
    entries: dict[str, frozenset | None] = {}
    for e in events:
        if e["event"] != "validated":
            continue
        batches = json.loads(e["batches"]) if e["batches"] else None
        entries[e["run_id"]] = (
            None if batches is None else frozenset((row["source_file"], row["sha256"]) for row in batches)
        )
    return entries


def sdp_inputs(update: dict) -> frozenset | None:
    """Use the recorded Bronze flow names as evidence of the staged input versions."""
    return frozenset(f for f in update["flows"] if f.startswith("bronze_")) or None


def idempotency_pair(runs: Sequence[T], entries: Callable[[T], Hashable | None]) -> tuple[T, T] | None:
    """Select the endpoints of the final consecutive runs with identical inputs.

    Return None when the inputs are unknown or only one run qualifies."""
    if not runs:
        return None
    target_inputs = entries(runs[-1])
    if target_inputs is None:
        return None
    start = len(runs) - 1
    while start > 0 and entries(runs[start - 1]) == target_inputs:
        start -= 1
    if start == len(runs) - 1:
        return None
    return runs[start], runs[-1]


def compare_versions(spark, table: str, version_a: int, version_b: int) -> tuple[int, int]:
    """Compare Delta versions in both directions with EXCEPT ALL to preserve multiplicity."""
    a = spark.sql(f"SELECT * FROM {table} VERSION AS OF {int(version_a)}")
    b = spark.sql(f"SELECT * FROM {table} VERSION AS OF {int(version_b)}")
    return a.exceptAll(b).count(), b.exceptAll(a).count()
