"""Download the same pinned TLC inputs for batch and SDP before either starts Bronze."""

from __future__ import annotations

import hashlib
import logging
import os
import shutil
import urllib.error
import urllib.request
import uuid
from dataclasses import dataclass
from pathlib import Path

import pyarrow.parquet as pq
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from batch.config import Config, ManifestEntry, PublicationBlocked, load_manifest

log = logging.getLogger(__name__)
CHUNK_SIZE = 8 * 1024 * 1024


@dataclass(frozen=True)
class StagedFile:
    file_name: str
    sha256: str
    path: str
    file_rows: int


@dataclass(frozen=True)
class Rejection:
    reason: str
    audit: dict | None = None


def version_path(landing: str, file_name: str, sha256: str) -> str:
    name = file_name.removesuffix(".parquet")
    return f"{landing}/{name}/sha256_{sha256}/{file_name}"


def download_with_checksum(url: str, destination: Path, timeout: int = 300) -> tuple[int, str]:
    """Read the remote file once, checking for an incomplete transfer when size is known."""
    digest = hashlib.sha256()
    size = 0
    request = urllib.request.Request(url, headers={"User-Agent": "ifood-case-batch/1.0"})
    with urllib.request.urlopen(request, timeout=timeout) as response, destination.open("wb") as output:
        expected = response.headers.get("Content-Length")
        while chunk := response.read(CHUNK_SIZE):
            digest.update(chunk)
            output.write(chunk)
            size += len(chunk)
    if expected is not None and size != int(expected):
        raise OSError(f"Incomplete download from {url}: {size} of {expected} bytes")
    return size, digest.hexdigest()


def stage_file_version(entry: ManifestEntry, landing: str) -> StagedFile | Rejection:
    """Keep only complete, verified Parquets. Never replace a previous version."""
    tmp = Path(landing) / "_tmp" / f"{uuid.uuid4().hex}.part"
    tmp.parent.mkdir(parents=True, exist_ok=True)
    try:
        try:
            size, sha = download_with_checksum(entry.url, tmp)
        except urllib.error.URLError as error:
            return Rejection(
                f"{entry.file_name}: missing batch: unavailable at the source ({entry.url}): {error}"
            )

        if not entry.approved or sha != entry.sha256 or entry.bytes not in (None, size):
            return _reject(entry, size, sha)

        destination = version_path(landing, entry.file_name, sha)
        row_count = pq.read_metadata(tmp).num_rows
        if os.path.exists(destination):
            with open(destination, "rb") as existing:
                if hashlib.file_digest(existing, "sha256").hexdigest() != sha:
                    raise OSError(f"Corrupted file in landing: {destination}")
        else:
            os.makedirs(os.path.dirname(destination), exist_ok=True)
            shutil.move(str(tmp), destination)
        return StagedFile(entry.file_name, sha, destination, row_count)
    finally:
        tmp.unlink(missing_ok=True)


def stage_approved_files(spark: SparkSession, cfg: Config) -> list[StagedFile]:
    """Return the complete batch or fail before the first Bronze write."""
    manifest = {entry.file_name: entry for entry in load_manifest(cfg.manifest)}
    expected = cfg.expected_files()
    for outside in sorted(set(manifest) - set(expected)):
        log.warning("Ignoring manifest entry outside the window: %s", outside)

    staged, failures, audit = [], [], []
    try:
        for name in expected:
            if name not in manifest:
                failures.append(f"{name}: missing batch: not in the manifest")
                continue
            result = stage_file_version(manifest[name], cfg.landing)
            if isinstance(result, Rejection):
                failures.append(result.reason)
                if result.audit:
                    audit.append(result.audit)
            else:
                staged.append(result)
    finally:
        # A later I/O error must not erase evidence of earlier mismatches.
        if audit:
            record_rejections(spark, cfg.rejections, audit)
    if failures:
        raise PublicationBlocked(failures)
    return staged


def _reject(entry: ManifestEntry, size: int, sha: str) -> Rejection:
    if entry.approved:
        reason = f"received hash {sha} ({size} bytes) differs from approved {entry.sha256} ({entry.bytes} bytes)"
    else:
        reason = f"version with status '{entry.status}' in the manifest"
    return Rejection(
        f"{entry.file_name}: {reason}",
        {
            "file_name": entry.file_name,
            "url": entry.url,
            "expected_sha256": entry.sha256,
            "received_sha256": sha,
            "expected_bytes": entry.bytes,
            "received_bytes": size,
            "manifest_status": entry.status,
        },
    )


def record_rejections(spark: SparkSession, table: str, rejections: list[dict]) -> None:
    schema = (
        "file_name STRING, url STRING, expected_sha256 STRING, received_sha256 STRING, "
        "expected_bytes BIGINT, received_bytes BIGINT, manifest_status STRING"
    )
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {table} ({schema}, detected_at TIMESTAMP) "
        "USING DELTA TBLPROPERTIES ('delta.appendOnly' = 'true')"
    )
    (
        spark.createDataFrame(rejections, schema)
        .withColumn("detected_at", F.current_timestamp())
        .write.mode("append")
        .saveAsTable(table)
    )
