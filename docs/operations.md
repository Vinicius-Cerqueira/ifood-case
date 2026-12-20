# Operations and evidence

The [README](../README.md) covers the path to the two answers.
The [bundle](../databricks.yml) also provisions resources for tests and for comparing the batch pipeline with SDP.

## Environment

- The [batch](../config/batch.json) and [SDP](../config/sdp.json) configuration files use the
  `workspace` catalog. Change the bundle as well if you switch catalogs.
- The `ifood_case` schema and the batch `landing` Volume are outside the bundle.
  The deploy creates the `ifood_case_tests` and `ifood_case_sdp` schemas, their Volumes,
  six jobs and two pipelines. Running the batch pipeline and the analysis does not require SDP.
- The identity must be able to use the catalog; create schemas, tables, materialized views, Volumes,
  jobs and pipelines; read and write the project objects; and reach the TLC over HTTPS.
  The serverless environment uses the bundle dependencies. The full walkthrough on an empty account
  and the minimum permissions have not been validated yet.
- The suite uses the test schema. End-to-end tests may leave SDP tables with their own suffixes.
  Check the inventory before removing resources.

## Jobs and outputs

Run `databricks bundle run <key> --profile <profile>` from the project root.

| Key | Job name | What to look at |
|---|---|---|
| `batch_workflow` | `nyc-yellow-taxi-batch-workflow` | Published Silver and Gold versions in the `publication_log` table |
| `analysis` | `nyc-yellow-taxi-analysis` | Report in the log, between the begin and end markers of `answers.md` |
| `batch_checks` | `nyc-yellow-taxi-batch-checks` | JSON in the batch landing Volume, under `_checks/` |
| `sdp_workflow` | `nyc-yellow-taxi-sdp-workflow` | Download and update of the `nyc-yellow-taxi-bronze-to-gold` pipeline |
| `sdp_checks` | `nyc-yellow-taxi-sdp-checks` | Two JSON files in the SDP `results` Volume. Requires a published batch run. |
| `scenario_tests` | `nyc-yellow-taxi-scenario-tests` | Pytest and a JUnit report in the test `files` Volume |

To run a single group, use for example `databricks bundle run scenario_tests --params filter=test_batch.py --profile <profile>`.
The replay check requires two consecutive successful runs with the same inputs.
With a single run, the report marks the comparison as not applicable.

## Batch failures and reruns

### Which version can the report read?

The [batch job](../src/batch/pipeline.py#L32-L38) writes Gold and then appends a `published` event.
The [analysis job](../analysis/run_analysis.py#L63-L70) uses the version from the
[latest published event](../src/batch/gold.py#L46-L56). The versions below illustrate a failure between commits.

[![In this example v2 is published. The next run writes Gold v3 but fails to record publication. The report keeps reading v2 until a successful rerun publishes v4.](recovery.svg)](recovery.svg)

[Full-size recovery diagram](recovery.svg) · [Editable draw.io source](recovery.drawio)

A direct query of Gold can see v3 while the report still reads v2. If no publication exists,
the analysis stops. Reading an earlier version also requires its Delta history and data files.
After fixing the failure, rerun `batch_workflow`, check the new `published` event and rerun `analysis`.

### Troubleshooting

- Tasks have `max_retries: 0`. Fix the cause and rerun the job. Each run downloads about
  264 MB to verify the source. A mismatched hash or a pending status adds a row to
  `rejection_log`. The pipeline discards the temporary file and leaves the manifest untouched.
- A download error may leave valid files in landing. Failures while loading Bronze may leave
  versions already inserted. Rerunning sequentially reuses those files and versions.
  The check followed by the insert assumes a single writer. The scheduler limits the job's own
  concurrency but does not coordinate external processes.
- If validation fails, Silver may have changed while Gold stays at the previous version. The checks
  detect null pickups and pickups outside the window. A date swap inside the window may preserve
  counts and sums. Aggregates alone do not prove row-by-row equality.
- If the log write fails, use `batch_checks` to detect a difference between the current Gold
  version and the last published version. Follow the recovery steps above.
- Before changing a file hash, review the change at the source. The reference numbers in the
  [acceptance check](../validation/check_acceptance.py) were computed separately with DuckDB and
  match the original hashes. A new version requires reviewing those references.

## Comparison with SDP

The `download_and_verify_tlc_files` task uses the [same landing logic](../src/landing.py) on another Volume.
Only after it succeeds does the `refresh_trip_tables` task start the [pipeline](../src/sdp/pipeline.py).
Updating the pipeline alone skips the download and does not detect changes on the TLC site.

Auto Loader keeps one flow per version present in landing. Keeping old flows preserves their
checkpoints when a version is selected again. SDP trusts the directory hash and assumes that only
the download task writes to that Volume. Avoid changing the manifest between the two tasks.

Silver and Gold are materialized views. The Gold query [revalidates the batches](../src/sdp/transformations.py)
because a failed `batch_validation` update may leave the previous result visible.
The `pipeline_events` log records the update state. Queries read the current view, without the batch
pipeline's mechanism for selecting a published version.

The [comparison](../validation/compare_pipelines.py) checks column types and order before applying
`EXCEPT ALL` in both directions. It compares the current Bronze and the published Silver and Gold
versions of the batch pipeline with the current SDP results. It excludes only `ingested_at` in Bronze
and Silver. Both pipelines share type and window rules, so an error in those rules can affect both.

## Evidence from 2026-12-18

Two batteries ran on Spark 4.2.0. The scenario suite uses synthetic data. The other jobs use the
five real files. Durations run from job start to end, as reported by the Jobs API. In each battery,
the batch chain, the SDP chain and the suite ran at the same time.

### First load: identity `bfee2f86…` (33 files)

The tables were empty after the English renaming.

| Job | Duration | Result |
|---|---|---|
| `batch_workflow`, 1st run | 1 min 20 s | five files inserted into Bronze; Silver and Gold version 0 published |
| `batch_workflow`, 2nd run | 53 s | no file inserted; Silver and Gold version 1 published |
| `batch_checks` | 1 min 20 s | 20 criteria, 0 mismatches |
| `analysis` | 23 s | five SQL × PySpark checks OK on Gold version 1 |
| `sdp_workflow`, 1st run | 2 min 37 s | five versions staged; pipeline update 108.8 s |
| `sdp_workflow`, 2nd run | 1 min 57 s | no new rows in Bronze; pipeline update 71.1 s |
| `sdp_checks` | 1 min 48 s | 19 criteria, 0 mismatches; Bronze, Silver and Gold equal to batch, `EXCEPT ALL` (0, 0) |
| `scenario_tests` | 17 min 33 s | 66 passed |

### Final code: identity `96a0305b…` (34 files)

The modules were then split by pipeline step (`bronze.py`, `quality.py`, `gold.py`), the analysis
code moved to `analysis/` and the configuration file became `config/batch.json`. A comparison of the
syntax trees of both versions shows only moved functions, import paths (including `sys.path` and
`pythonpath` entries), docstrings and the configuration file name. These jobs ran on the tables
loaded above, so no file was new.

| Job | Duration | Result |
|---|---|---|
| `batch_workflow` | 55 s | no file inserted; Silver and Gold version 2 published |
| `batch_checks` | 1 min 17 s | 20 criteria, 0 mismatches |
| `analysis` | 23 s | [Original Gold v2 report](https://github.com/Vinicius-Cerqueira/ifood-case/blob/1d54745f0f2d307b945a37597e4d52e22745fa98/analysis/answers.md) copied from the log with all five SQL and PySpark checks passing |
| `sdp_workflow` | 1 min 57 s | no new rows in Bronze; pipeline update 68.2 s |
| `sdp_checks` | 1 min 49 s | 19 criteria, 0 mismatches; Bronze, Silver and Gold equal to batch, `EXCEPT ALL` (0, 0) |
| `scenario_tests` | 17 min 30 s | 66 passed |

Every task printed the identity `96a0305bf9a25e02f9f9f1ce003c2a038ce3b2d6e73f568922221c3604c06bec`.

Locally, `python -m pytest -q -m "not spark"` with Python 3.12.14 and `requirements.txt` gave
23 passed and 43 deselected. On December 18 the Spark tests ran only on Databricks.

## Local analysis check on 2026-12-19

The [expanded report](../analysis/answers.md) adds the mean charge per trip in each month and
the average recorded passenger volume per calendar day in each May pickup hour.
The December 18 job timings, fingerprint and test counts apply to the earlier version.

Local Spark 4.2.0 read each of the five [manifest](../config/manifest.json) files separately
after the file hashes matched. The check selected the local pickup timestamp, amount and
passenger count, cast the count to `BIGINT` and combined the files with `unionByName`.
The [five SQL blocks and PySpark checks](../analysis/run_analysis.py) ran against that
temporary view. All five checks passed, and the original table values matched Gold v2 at
the displayed precision. [DuckDB](../analysis/exploration.md#reproduce-locally) independently
checked the five monthly means and 24 hourly volumes. This local run did not refresh Gold or SDP.

The [local runner](../README.md#reproduce-the-results-locally) also ran in a clean Python 3.12.14
environment with DuckDB 1.5.5. All five files (264,426,470 bytes) matched the manifest.
The monthly, hourly and passenger distribution tables matched the report at displayed precision.
A second run with downloads disabled produced identical output. Separate checks rejected a
truncated download and a cached file with different contents but the same size.

## Known limits

- **DBU not measured.** The durations above are wall-clock time.
- **Empty workspace not tested.** The full walkthrough has not run in a clean workspace or with
  an identity that lacks admin privileges.
- **The Bronze replay check compares two clocks.** The batch check compares the Delta commit time
  with `recorded_at` of the first `published` event (`current_timestamp`). The gap was 21 s on
  2026-12-18. Clock skew larger than the gap would misclassify a write close to publication.
  The smallest fix is to record the Bronze version in the `validated` event and compare versions.
- **SDP Gold is recomputed in full.** An update with no new file still recomputes validation and Gold
  (updates of 71.1 s and 68.2 s for the five months). Silver is skipped (`MAINTENANCE_TYPE_NO_OP`).
- **Renaming Bronze columns requires a new SDP pipeline.** Bronze does not allow a reset, so the
  English renaming recreated the pipeline and its tables instead of migrating them.
