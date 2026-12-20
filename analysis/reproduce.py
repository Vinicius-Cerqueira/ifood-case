"""Run the two analyses from the pinned Parquet files with python -m analysis.reproduce."""

import hashlib
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.request import urlopen

import duckdb

from analysis.report import format_average, format_decimal, load_queries, render_answers
from src.batch.config import ManifestEntry, load_config, load_manifest

ROOT = Path(__file__).resolve().parents[1]


def verify(path: Path, entry: ManifestEntry) -> None:
    with path.open("rb") as source:
        digest = hashlib.file_digest(source, "sha256").hexdigest()
    if digest != entry.sha256 or entry.bytes not in (None, path.stat().st_size):
        raise ValueError(f"{path.name} differs from the manifest. Check the source and local copy.")


def local_file(entry: ManifestEntry, directory: Path) -> Path:
    """Reuse verified copies and keep incomplete downloads out of the cache."""
    if not entry.approved or Path(entry.file_name).name != entry.file_name:
        raise ValueError(f"Expected an approved file name, got {entry.file_name!r}")
    path = directory / entry.file_name
    if path.exists():
        verify(path, entry)
        return path

    print(f"Downloading {path.name}", flush=True)
    with TemporaryDirectory(dir=directory) as tmp:
        partial = Path(tmp) / path.name
        with urlopen(entry.url, timeout=120) as response, partial.open("wb") as output:
            shutil.copyfileobj(response, output)
        verify(partial, entry)
        partial.rename(path)
    return path


def run_queries(files: list[Path]) -> dict:
    """Use the report SQL with DuckDB's timestamp literal and month formatter."""
    results = {}
    with duckdb.connect() as db:
        db.read_parquet([str(p) for p in files], union_by_name=True).create_view("source_files")
        db.execute("""
            CREATE TEMP VIEW trips AS
            SELECT tpep_pickup_datetime, total_amount, CAST(passenger_count AS BIGINT) AS passenger_count
            FROM source_files
        """)
        for name, sql in load_queries(str(ROOT / "analysis/answers.sql")).items():
            sql = sql.replace("{gold}", "trips").replace("TIMESTAMP_NTZ", "TIMESTAMP")
            sql = sql.replace("date_format(tpep_pickup_datetime, 'yyyy-MM')", "strftime(tpep_pickup_datetime, '%Y-%m')")
            rows = db.execute(sql)
            columns = [col[0] for col in rows.description]
            results[name] = [dict(zip(columns, row, strict=True)) for row in rows.fetchall()]
    return results


def main() -> None:
    cfg = load_config(ROOT / "config/batch.json")
    entries = {entry.file_name: entry for entry in load_manifest(cfg.manifest)}
    cache = ROOT / "data"
    cache.mkdir(exist_ok=True)
    files = [local_file(entries[name], cache) for name in cfg.expected_files()]
    print(f"Verified {len(files)} Parquet files. Running DuckDB {duckdb.__version__}.")
    results = run_queries(files)
    monthly = results["q1_average"][0]
    may = results["q2_may"][0]
    print(f"Average monthly charges: US$ {format_decimal(monthly['monthly_average'])}")
    print(f"May passengers per eligible trip: {format_average(may['avg_passengers'])}")
    lines = render_answers(results)
    output = ROOT / "results/local-answers.md"
    output.parent.mkdir(exist_ok=True)
    output.write_text("# NYC Yellow Taxi trips · Local DuckDB results\n\n" + "\n".join(lines), encoding="utf-8")
    print(f"Report written to {output.relative_to(ROOT)}")

    published = (ROOT / "analysis/answers.md").read_text(encoding="utf-8").splitlines()
    if [line for line in lines if line.startswith("|")] != [line for line in published if line.startswith("|")]:
        raise SystemExit("The computed tables differ from analysis/answers.md. Compare the two reports.")
    print("All three tables match analysis/answers.md at displayed precision.")


if __name__ == "__main__":
    main()
