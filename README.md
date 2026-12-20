# NYC Yellow Taxi · January–May 2023

A PySpark pipeline turns five [NYC TLC](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) files into a Delta Lake table of **16,186,282 trips**. Both questions use the same **Yellow taxi fleet**. The analysis job runs SQL and PySpark against one published snapshot.

[Explore](analysis/exploration.md) · [Results](analysis/answers.md) · [SQL](analysis/answers.sql) · [PySpark](analysis/answers.py) · [Architecture](#from-parquet-to-gold) · [Run locally](#reproduce-the-results-locally) · [Databricks](#running-on-databricks) · [Execution evidence](docs/operations.md#evidence-from-2026-12-18)

[![Monthly charges averaged $90,120,269.65. In May, passengers per eligible trip peaked at 1.4541 at 02:00 and fell to 1.2610 at 06:00. Open the full tables.](docs/trip-metrics.svg)](analysis/answers.md)

## How much did the fleet charge per month?

**$90,120,269.65 per month** on average. The [monthly totals](analysis/answers.md#1-average-of-the-monthly-total_amount-totals) sum to $450,601,348.23. Each month has equal weight, and [all five must have data](analysis/answers.py#L20-L40).

**Per trip**, the fleet charged $27.84 across the full period. The monthly mean charge per trip ranged from **$26.90 in February** to **$28.96 in May**. February had the lowest monthly total, yet it averaged 4.73% more per day than January ($2.80 million over 28 days versus $2.67 million over 31).

The [TLC data dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf) defines `total_amount` as the charge to the passenger. It excludes cash tips and cannot establish net earnings. The sum retains all 141,407 negative amounts. Removing them would raise the monthly average by **$697,660.95**.

## How did passengers per trip vary by hour in May?

Across the [24 pickup hours](analysis/answers.md#2-average-passengers-per-hour-of-the-day-may-2023), **02:00** had the most passengers per eligible trip. **18:00** had the highest recorded passenger volume, more than six times the volume at 02:00. Hours follow New York local time.

| Pickup hour | All trips | Eligible trips | Coverage | Passengers per eligible trip | Recorded passengers per day |
|:--|--:|--:|--:|--:|--:|
| 02:00 | 39,692 | 37,614 | 94.76% | **1.4541** | 1,764.29 |
| 06:00 | 49,490 | 45,887 | 92.72% | 1.2610 | 1,866.61 |
| 18:00 | 250,490 | 240,225 | 95.90% | 1.3837 | **10,722.35** |
| **All of May** | **3,513,645** | **3,352,124** | **95.40%** | **1.3830** | **149,549.13** |

From 18:00 to 18:59, the fleet recorded 332,393 passengers in May. Dividing by 240,225 eligible trips gives **1.3837 per trip**. Dividing by 31 calendar days gives **10,722.35 per day** in that hour.

May’s average is **4,636,023 passengers ÷ 3,352,124 eligible trips**. The calculation treats 101,796 nulls and 59,725 zeros as unknown counts. Including zeros would lower the mean to **1.3588**.

Coverage is the share of trips included in the average. At **04:00** it fell to **89.50%**, leaving more than one in ten trips unrepresented.

The [vendor breakdown](analysis/exploration.md#4-passenger-counts-in-may) shows where the zeros came from. We keep those trips in Gold because dropping them would remove **US$ 1,534,041.40** from May’s recorded charges.

## Why the pickup date matters

The [file and pickup month matrix](analysis/exploration.md#3-file-month-and-pickup-month) shows **41 March pickups and 46 May pickups in April’s file**. In total, [333 in-range trips came from another month’s file](validation/check_acceptance.py#L236-L256). Assigning a trip to the wrong month can distort two totals while leaving the five-month average unchanged.

A [regression test](tests/test_batch.py#L295-L308) corrects a March 31 trip in the April file from $10 to $12. March rises from $40 to $42 and April stays at $40. Rebuilding the entire pickup window handles this case without tracking which months each file affects.

## From Parquet to Gold

The [Databricks job](databricks.yml#L146-L165) runs two tasks in sequence. [Python](src/landing.py) verifies five TLC files against the [manifest](config/manifest.json) and stages them in a Unity Catalog volume. Once all five pass, [Spark Declarative Pipelines (SDP)](src/sdp/pipeline.py) refreshes the trip tables.

[![SDP workflow on Databricks. Python stages verified TLC files. Auto Loader appends to Bronze. Silver filters by pickup date. Gold reruns the validation rules and exposes five trip columns.](docs/architecture.svg)](docs/architecture.svg)

[Full-size SDP diagram](docs/architecture.svg) · [Editable draw.io source](docs/architecture.drawio)

Bronze holds **16,186,386** rows. Silver selects approved file versions and excludes 104 pickups outside the window from January 1 (inclusive) to June 1 (exclusive). Gold exposes **16,186,282 trips**. The pipeline preserves repeated rows. The [137 pairs that match on all five Gold fields](analysis/exploration.md#6-trip-identity-and-duplicates) differ in pickup zone, drop-off zone or distance.

The [validation view](src/sdp/pipeline.py#L76-L91) evaluates [seven rules](src/sdp/transformations.py#L36-L46) per file version. A failed refresh can leave the previous validation result in place, so [Gold reruns the checks](src/sdp/pipeline.py#L94-L100) in its own query.

### Which workflow produced the report?

**The [batch workflow](src/batch/pipeline.py#L23-L39) published the Gold snapshot used for the [results](analysis/answers.md).** It runs independently of SDP. The two workflows share the download code and use separate volumes and tables. The [local DuckDB checks](analysis/exploration.md#reproduce-locally) read the original Parquet files directly.

| Layer | SDP · comparison | Batch · published results |
|:--|:--|:--|
| Bronze | [One Auto Loader flow per staged file version](src/sdp/pipeline.py#L45-L61) | [Append each filename and SHA-256 pair once](src/batch/bronze.py#L160-L180) across sequential runs |
| Silver | [Materialized view over approved versions](src/sdp/transformations.py#L144-L157) | [Rebuild from approved versions](src/batch/silver.py#L83-L88) using local pickup time |
| Validation | [Validate each file version](src/sdp/transformations.py) and recheck the rules in the Gold query | [Reconcile row counts and in-range amounts](src/batch/quality.py) per file before publishing |
| Gold | [Read the current materialized view](src/sdp/pipeline.py#L94-L100) | [Write the validated Silver snapshot](src/batch/gold.py#L69-L78) and record the published Gold version |

The report reads `workspace.ifood_case.gold_trips` with five columns — `VendorID`, `passenger_count`, `total_amount`, `tpep_pickup_datetime` and `tpep_dropoff_datetime`. Both timestamps are `TIMESTAMP_NTZ`.

Writing Gold and logging publication are separate commits. The [analysis job](analysis/run_analysis.py) reads the version from the latest `published` event. The [recovery diagram](docs/operations.md#batch-failures-and-reruns) shows which snapshot the report reads if the second commit fails.

### Did the pipelines agree?

**All three layers matched.** The [comparison](validation/compare_pipelines.py) checked column order and types, then ran `EXCEPT ALL` both ways to preserve duplicates. Only ingestion timestamps in Bronze and Silver were excluded. Since both paths share some rules, [DuckDB reference values](validation/check_acceptance.py#L49-L57) provide an independent check.

With unchanged inputs, SDP skipped Silver but recomputed validation and Gold. The final batch job took **55 seconds** and SDP took **1 minute 57 seconds**. Batch keeps corrections and versioned reads simple for these five months. The [timings](docs/operations.md#evidence-from-2026-12-18) alone cannot establish cost or scalability.

## Reproduce the results locally

Run from the repository root in a Python 3.12 virtual environment. DuckDB is the only dependency for this check.

```bash
python -m pip install duckdb==1.5.5
python -m analysis.reproduce
```

The [local runner](analysis/reproduce.py) downloads about 264 MB into `data/` on the first run. It verifies file sizes and SHA-256 hashes against the [manifest](config/manifest.json) on every run. Once the five files are cached, it works offline.

Open **`results/local-answers.md`** for the five monthly totals, all 24 pickup hours and the passenger distribution. The command exits with an error if any displayed table differs from the [published results](analysis/answers.md).

This checks the five [SQL queries](analysis/answers.sql) directly against the Parquets, adapting the timestamp literal and month format for DuckDB. The [exploration queries](analysis/exploration.md#reproduce-locally) provide a separate calculation. Pipeline execution, Delta history and the PySpark cross-check run on Databricks.

## Running on Databricks

**No workspace needed for review.** Read the [job output](analysis/answers.md) alongside the [SQL queries](analysis/answers.sql).

For a rerun, use an authenticated Databricks CLI profile, Unity Catalog with the `workspace` catalog, serverless jobs and pipelines, and HTTPS access to TLC. The [bundle](databricks.yml) also deploys test and SDP resources. Check [permissions and prerequisites](docs/operations.md#environment) first. Setup in an empty workspace remains unverified.

From the repository root, replace `<profile>` with your profile name. Create the batch schema and Volume only if missing.

```bash
databricks schemas create ifood_case workspace --profile <profile>
databricks volumes create workspace ifood_case landing MANAGED --profile <profile>
```

Deploy, publish a batch and generate the report.

```bash
databricks bundle validate --profile <profile>
databricks bundle deploy --profile <profile>
databricks bundle run batch_workflow --profile <profile>
databricks bundle run analysis --profile <profile>
```

Open the `analyze_trips` task log and look for `begin answers.md`. The [analysis](analysis/run_analysis.py) runs every SQL block and checks the results against PySpark. To run a block manually, replace `{gold}` with the versioned source printed in your report.

## Verification

The [December 18 runs](docs/operations.md#evidence-from-2026-12-18) used Spark 4.2.0. The first load ran before the final module split. The second run used populated tables with the same five files.

| Check | Recorded result |
|:--|:--|
| [SQL and PySpark on the same Gold version](https://github.com/Vinicius-Cerqueira/ifood-case/blob/1d54745f0f2d307b945a37597e4d52e22745fa98/analysis/answers.md#internal-cross-check) | 5 comparisons passed |
| [Acceptance checks on real files](validation/check_acceptance.py) | 20 batch and 19 SDP criteria, zero mismatches |
| [Synthetic scenarios](tests/) including [replay](tests/test_batch.py#L54), [corrections](tests/test_batch.py#L83) and [failed validation](tests/test_batch.py#L397) | 66 passed on Databricks |

On December 19, [local Spark and DuckDB](docs/operations.md#local-analysis-check-on-2026-12-19) reproduced the Gold v2 table values from the five Parquets and verified the [additional columns](analysis/answers.md) for charge per trip by month and daily passenger volume by hour.

<details>
<summary>Run local checks or reproduce the Databricks comparisons</summary>

Use a Python 3.12 virtual environment for the subset that runs without a Spark session.

```bash
python -m pip install -r requirements.txt
python -m pytest -q -m "not spark"
```

The recorded local run passed 23 tests and deselected 43. To print the current source fingerprint, run the following from the repository root. The [December 18 fingerprint](docs/operations.md#evidence-from-2026-12-18) predates the two additional metrics.

```bash
python -c "from src.identity import print_code_identity; print_code_identity('.')"
```

The replay checks need two consecutive runs with unchanged inputs. Run batch once more after the initial load, then run SDP twice before comparing both pipelines. See [job outputs](docs/operations.md#jobs-and-outputs) and [known limits](docs/operations.md#known-limits).

```bash
databricks bundle run batch_workflow --profile <profile>
databricks bundle run batch_checks --profile <profile>
databricks bundle run sdp_workflow --profile <profile>
databricks bundle run sdp_workflow --profile <profile>
databricks bundle run sdp_checks --profile <profile>
databricks bundle run scenario_tests --profile <profile>
```

</details>

### Use of AI

AI agents helped explore the Parquet files, evaluate design alternatives and implement substantial parts of both pipelines and the tests. They also reviewed queries against synthetic examples and prepared documentation, charts and the editable architecture diagram.
