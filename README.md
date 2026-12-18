# NYC Yellow Taxi · January to May 2023

This project loads five monthly files from the [NYC TLC](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
into Delta with PySpark and exposes a table for SQL queries. Both analyses cover the Yellow fleet.

[SQL queries](analysis/answers.sql) · [Results by month and by hour](analysis/answers.md) · [Batch pipeline](src/batch/pipeline.py) · [Repository layout](#repository-layout) · [Operations and SDP comparison](docs/operations.md)

## Results

| Question | Result and interpretation |
|---|---|
| What was the average amount received per month? | **US$ 90,120,269.65 per month.** `total_amount` is summed per pickup month and the five monthly totals are averaged. The average amount per trip would be US$ 27.84. |
| What was the average number of passengers per pickup hour in May? | The [24-hour table](analysis/answers.md#2-average-passengers-per-hour-of-the-day-may-2023) ranges from **1.2610 at 06h** to **1.4541 at 02h**. The overall average was 1.3830 passengers per eligible trip. |

On 2026-12-18, the five real files were loaded from scratch, and the current code
(identity `96a0305b…`, 34 files) then ran again on the loaded tables. The batch checks found
0 mismatches in 20 criteria. The SDP pipeline produced the same Bronze, Silver and Gold as the
batch pipeline. The scenario suite passed all 66 tests.
[Evidence and known limits](docs/operations.md#evidence-from-2026-12-18).

### What the exploration changed

- **Reference date.** Of the 16,186,386 trips read, 104 fell outside the period and 333 pickups
  in the period came in another month's file. The April file alone brought 41 March pickups.
  That is why the local pickup time is used and all five files are required.
- **Negative amounts.** The 141,407 negative records were kept. Excluding them would raise the
  monthly average by US$ 697,660.95. The amount charged as recorded by the TLC is used, without
  inferring net revenue. The PySpark calculation requires each of the five months to have at least
  one amount filled in.
- **Passenger count.** In May, 101,796 records have a null count and 59,725 have zero.
  3,352,124 of 3,513,645 trips (95.40%) are eligible. Coverage drops to 89.50% at 04h.
  Treating zero as a valid count would lower the overall average to 1.3588.
- **Trip identity.** The source provides no confirmed unique key. Even identical rows are kept.
  Replay control works on the whole file.

## How the data reaches the consumer

```text
TLC → landing (original Parquet) → Bronze (versions) → Silver (pickups in the period)
                                                          ↓ quality checks per file
                                                    Gold → SQL queries
```

The [batch pipeline](src/batch/pipeline.py) is the main path. For five historical months, rebuilding Silver
and Gold in full keeps corrections that cross months simple. SDP is an experiment independent of the answers.

1. [Landing](src/landing.py) downloads and verifies the five Parquet files before the first Bronze write.
   The [manifest](config/manifest.json) pins the files used to reproduce the results.
   A missing or changed file stops the batch.
2. [Bronze](src/batch/bronze.py) inserts each (file, SHA-256) pair once across sequential runs.
   It normalizes names and types. January, for example, stores `passenger_count` as `DOUBLE`.
3. [Silver](src/batch/silver.py) selects the manifest versions and uses the pickup interval from
   January 1 inclusive to June 1 exclusive. Fractional counts block the cast to integer.
4. [Quality](src/batch/quality.py) checks the Parquet and Bronze counts and compares window counts
   and sums with Silver. Any failure keeps the previous Gold.
5. [Gold](src/batch/gold.py) is written from the Silver version validated by the same run.
   The publication log records the validated Silver and the published Gold.

The `workspace.ifood_case.gold_trips` table contains `VendorID`, `passenger_count`, `total_amount`,
`tpep_pickup_datetime` and `tpep_dropoff_datetime`. To reproduce a result, read the version of the latest
`published` event, as the [analysis job](analysis/run_analysis.py) does.

## Repository layout

```text
analysis/               answers to the two questions
  answers.sql           SQL queries
  answers.py            the same answers in PySpark, used as a cross-check
  answers.md            results by month and by hour, copied from the analysis job
  report.py             formats answers.md
  run_analysis.py       analysis job
src/                    pipeline code
  landing.py            1. download and verify the files
  batch/bronze.py       2. Bronze
  batch/silver.py       3. Silver
  batch/quality.py      4. quality checks per file
  batch/gold.py         5. Gold and publication log
  batch/pipeline.py     runs steps 1 to 5
  batch/config.py       configuration and manifest loading
  sdp/                  the same steps in Spark Declarative Pipelines, for comparison
  run_batch.py          entry point of the batch job
  stage_sdp_files.py    entry point of the SDP download task
  identity.py           code hash printed at the start of each Python task
config/                 manifest.json (approved files), batch.json, sdp.json
validation/             acceptance checks and the batch × SDP comparison
tests/                  pytest scenarios
docs/operations.md      jobs, failures, evidence and known limits
databricks.yml          jobs, pipelines, schemas and Volumes (Databricks Asset Bundle)
```

## Running on Databricks

Use an authenticated CLI with access to Unity Catalog, jobs and serverless pipelines. Read the
[prerequisites and deploy effects](docs/operations.md) before the first run.
From the project root, replace `<profile>` with the CLI profile. Create the schema and the Volume only if they are missing.

```bash
databricks schemas create ifood_case workspace --profile <profile>
databricks volumes create workspace ifood_case landing MANAGED --profile <profile>

databricks bundle validate --profile <profile>
databricks bundle deploy --profile <profile>
databricks bundle run batch_workflow --profile <profile>
databricks bundle run analysis --profile <profile>
```

The `analysis` job prints both answers and compares SQL and PySpark on the same Gold version.
The optional `batch_checks` job compares the results with external reference values for the five files.

## Tests

To check landing with synthetic Parquet files, manifest parsing and parts of the report
without starting Spark, use Python 3.12 in a virtual environment.

```bash
python -m pip install -r requirements.txt
python -m pytest -q -m "not spark"
```

The [full suite](tests/) covers Delta writes, replays, file corrections, validation failures
and real updates of a test pipeline. On Databricks, run `databricks bundle run scenario_tests --profile <profile>`.
The [validation limits](docs/operations.md) separate local tests from the recorded runs.

## Use of AI

AI agents took part in exploring the Parquet files, proposed architecture alternatives and
implemented a substantial part of the code and tests. AI review also consolidated the ingestion
of both pipelines and compared query results with synthetic examples.
