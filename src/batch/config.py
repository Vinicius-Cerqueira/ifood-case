"""Load pipeline settings and the human-approved file manifest.

Only a reviewed manifest change can select a different SHA-256 for a source file."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import date
from pathlib import Path

VALID_STATUSES = {"pending", "approved"}
_SHA256 = re.compile(r"^[0-9a-f]{64}$")


class PublicationBlocked(Exception):
    """Block publication and retain all reasons detected during this run."""

    def __init__(self, reasons: list[str]):
        self.reasons = list(reasons)
        super().__init__("Publication blocked:\n- " + "\n- ".join(self.reasons))


@dataclass(frozen=True)
class ManifestEntry:
    file_name: str
    url: str
    bytes: int | None
    sha256: str
    status: str

    @property
    def approved(self) -> bool:
        return self.status == "approved"


@dataclass(frozen=True)
class Config:
    manifest: str
    landing: str
    bronze: str
    silver: str
    gold: str
    publications: str
    rejections: str
    start: date
    end: date
    file_prefix: str = "yellow_tripdata_"

    def __post_init__(self):
        if self.start.day != 1 or self.end.day != 1 or self.start >= self.end:
            raise ValueError("The window must start and end on the first day of a month, with start < end.")

    def months(self) -> list[str]:
        """Return pickup months in [start, end) as YYYY-MM strings."""
        months, year, month = [], self.start.year, self.start.month
        while date(year, month, 1) < self.end:
            months.append(f"{year:04d}-{month:02d}")
            year, month = (year + 1, 1) if month == 12 else (year, month + 1)
        return months

    def expected_files(self) -> list[str]:
        return [f"{self.file_prefix}{m}.parquet" for m in self.months()]


def load_config(path: str | Path, root: str | Path | None = None) -> Config:
    path = Path(path)
    root = Path(root) if root else path.resolve().parent.parent
    data = json.loads(path.read_text(encoding="utf-8"))
    tables = data["tables"]
    manifest = Path(data["manifest"])
    return Config(
        manifest=str(manifest if manifest.is_absolute() else root / manifest),
        landing=data["landing"],
        bronze=tables["bronze"],
        silver=tables["silver"],
        gold=tables["gold"],
        publications=tables["publications"],
        rejections=tables["rejections"],
        start=date.fromisoformat(data["window"]["start"]),
        end=date.fromisoformat(data["window"]["end"]),
        file_prefix=data.get("file_prefix", "yellow_tripdata_"),
    )


def load_manifest(path: str | Path) -> list[ManifestEntry]:
    """Reject malformed entries and duplicate file names before processing any files."""
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    entries, seen = [], set()
    for item in data["files"]:
        entry = ManifestEntry(
            file_name=item["file_name"],
            url=item["url"],
            bytes=item.get("bytes"),
            sha256=item["sha256"].lower(),
            status=item["status"],
        )
        if entry.file_name in seen:
            raise ValueError(f"Duplicate file in the manifest: {entry.file_name}")
        if not _SHA256.match(entry.sha256):
            raise ValueError(f"Invalid SHA-256 in the manifest for {entry.file_name}")
        if entry.status not in VALID_STATUSES:
            raise ValueError(f"Invalid status in the manifest for {entry.file_name}: {entry.status}")
        seen.add(entry.file_name)
        entries.append(entry)
    return entries
