# Exploring NYC Yellow Taxi trips

[Project overview](../README.md) · [Published results](answers.md) · [Analysis SQL](answers.sql) · [Reproduce locally](#reproduce-locally)

**What would a cleaning rule change?** In May, 59,725 trips reported zero passengers. Dropping those rows would remove **US$ 1,534,041.40** from the fleet’s recorded charges. The pipeline keeps the trips and applies the [passenger rule](#4-passenger-counts-in-may) only when calculating occupancy.

This analysis covers the five [NYC TLC Yellow Taxi files](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) for January through May 2023. Both questions use the Yellow fleet. Expand the SQL under each finding to reproduce it, or jump to the [pipeline decisions](#7-decisions-in-the-pipeline).

## 1. Source profile

All five files match the byte counts and SHA-256 hashes in the [manifest](../config/manifest.json). Together they contain **16,186,386 rows** across 19 columns and occupy **264,426,470 bytes**. The analysis uses local pickup times in New York.

| Check | Result | Implication |
|:--|--:|:--|
| Missing pickup timestamps in the source | 0 | Every row can be assigned to a pickup month. |
| Pickups within January–May | 16,186,282 | These trips form the population for the monthly totals. |
| Missing vendor, drop-off time or charge in that window | 0 | All three fields are populated. |
| Drop-off earlier than pickup in that window | 795 | Both questions use pickup time. We retained these rows. A duration analysis would need a separate rule. |

<details>
<summary>SQL · Check the five input files and the required fields</summary>

```sql
WITH expected AS (
    SELECT unnest(files) AS f FROM read_json_auto('config/manifest.json')
), actual AS (
    SELECT parse_filename(filename) AS name, size, sha256(content) AS digest
    FROM read_blob('data/yellow_tripdata_2023-0[1-5].parquet')
)
SELECT count(*) AS inputs,
       count(*) FILTER (WHERE f.status = 'approved'
                         AND size = f.bytes AND digest = f.sha256) AS matches,
       sum(size) AS bytes
FROM expected FULL JOIN actual ON f.file_name = name;

SELECT count(*) AS rows_in_window,
       count(*) - count(VendorID) AS missing_vendors,
       count(*) - count(tpep_dropoff_datetime) AS missing_dropoffs,
       count(*) - count(total_amount) AS missing_amounts,
       count(*) FILTER (WHERE tpep_dropoff_datetime < tpep_pickup_datetime) AS reversed_times
FROM trips;
```

</details>

## 2. Schema differences

Inspecting Parquet metadata **before combining files** reveals differences that a unified schema can hide.

| Field | January | February–May | Pipeline decision |
|:--|:--|:--|:--|
| `passenger_count`, `RatecodeID` | DOUBLE | INT64 | Normalize to DOUBLE in Bronze. Check for loss before casting to BIGINT in Silver. |
| `VendorID` | INT64 | INT32 | Use BIGINT across files. |
| Airport fee column | `airport_fee` | `Airport_fee` | Match names case-insensitively and expose `airport_fee` in Bronze. |

Across the five files, populated passenger counts ranged from 0 to 9. Neither passenger counts nor rate codes contained fractional or non-finite values. The [Bronze schema](../src/batch/bronze.py#L18-L41) and [Silver checks](../src/batch/silver.py#L50-L71) make the conversion explicit. A [regression test](../tests/test_batch.py#L250-L257) supplies 1.5 passengers and expects publication to stop.

<details>
<summary>SQL · Inspect physical Parquet types and check for fractional values</summary>

```sql
SELECT regexp_extract(file_name, 'yellow_tripdata_([0-9-]+)', 1) AS file_month,
       count(*) AS columns,
       max(type) FILTER (WHERE name = 'passenger_count') AS passengers,
       max(type) FILTER (WHERE name = 'RatecodeID') AS rate_code,
       max(type) FILTER (WHERE name = 'VendorID') AS vendor,
       max(name) FILTER (WHERE lower(name) = 'airport_fee') AS fee_column
FROM parquet_schema('data/yellow_tripdata_2023-0[1-5].parquet')
WHERE type IS NOT NULL
GROUP BY 1 ORDER BY 1;

SELECT count(*) FILTER (WHERE NOT isfinite(passenger_count)
                         OR passenger_count <> trunc(passenger_count)) AS invalid_counts,
       count(*) FILTER (WHERE NOT isfinite(RatecodeID)
                         OR RatecodeID <> trunc(RatecodeID)) AS invalid_rate_codes,
       min(passenger_count) AS smallest, max(passenger_count) AS largest
FROM source_trips;
```

</details>

## 3. File month and pickup month

Read across a row to see where one file’s trips belong. Read down a column to see which files contribute to one month. **April’s file contained 41 March pickups and 46 May pickups.**

| Source file | Jan | Feb | Mar | Apr | May | Outside window |
|:--|--:|--:|--:|--:|--:|--:|
| Jan | 3,066,718 | 10 | 0 | 0 | 0 | 38 |
| Feb | 8 | 2,913,900 | 42 | 0 | 0 | 5 |
| Mar | 0 | 93 | 3,403,577 | 85 | 0 | 11 |
| **Apr** | 0 | 0 | **41** | **3,288,155** | **46** | **8** |
| May | 0 | 0 | 0 | 8 | 3,513,599 | 42 |
| **Total** | **3,066,726** | **2,914,003** | **3,403,660** | **3,288,248** | **3,513,645** | **104** |

- **333 in-window trips** came from another month’s file. Moving them between months preserves the five-month sum. A check of the final average alone would miss incorrect monthly totals.
- **104 out-of-window trips** account for US$ 4,164.79. Applying the pickup window reduces recorded charges from US$ 450,605,513.02 to US$ 450,601,348.23.

[Silver](../src/sdp/transformations.py#L144-L157) selects approved file versions and filters pickups from January 1 inclusive to June 1 exclusive. Batch rebuilds this window so that a [correction in April’s file](../tests/test_batch.py#L295-L308) can update March. Files outside this five-file set were not examined, so the boundary months may have additional pickups elsewhere.

<details>
<summary>SQL · Rebuild the month matrix and reconcile charges</summary>

```sql
SELECT file_month, count(*) AS total_rows,
       count(*) FILTER (WHERE pickup_month = '2023-01') AS jan,
       count(*) FILTER (WHERE pickup_month = '2023-02') AS feb,
       count(*) FILTER (WHERE pickup_month = '2023-03') AS mar,
       count(*) FILTER (WHERE pickup_month = '2023-04') AS apr,
       count(*) FILTER (WHERE pickup_month = '2023-05') AS may,
       count(*) FILTER (WHERE pickup_month NOT BETWEEN '2023-01' AND '2023-05'
                           OR pickup_month IS NULL) AS excluded
FROM source_trips
GROUP BY 1 ORDER BY 1;

SELECT count(*) AS raw_rows, sum(amount) AS raw_amount,
       count(*) FILTER (WHERE tpep_pickup_datetime IS NULL) AS missing_pickups,
       (SELECT count(*) FROM trips) AS kept_rows,
       (SELECT count(*) FROM trips WHERE file_month <> pickup_month) AS other_file,
       (SELECT sum(amount) FROM trips) AS kept_amount
FROM source_trips;
```

</details>

## 4. Passenger counts in May

**Zero can mean missing.** The TLC’s [provider specifications](https://www.nyc.gov/assets/tlc/downloads/excel/tsp_data_reporting_specs.xlsx) instruct vendors to default the field to zero when the driver makes no entry. The [archived 2022 workbook](https://web.archive.org/web/20220808183858id_/https://www.nyc.gov/assets/tlc/downloads/excel/tsp_data_reporting_specs.xlsx) contains the same guidance in cells Q1 and Q3 of `trips - yellow`. This supports treating zero as unknown for the mean. The reason for each individual zero remains unobserved.

| VendorID | May trips | Null counts | Zero counts | Non-null counts |
|:--|--:|--:|--:|--:|
| 1 | 930,787 | 22,940 | 59,549 | 907,847 |
| 2 | 2,582,442 | 78,440 | 176 | 2,504,002 |
| 6 | 416 | 416 | 0 | 0 |
| **Total** | **3,513,645** | **101,796** | **59,725** | **3,411,849** |

Vendor 1 accounted for **26.61% of non-null counts** and **99.71% of zeros**. Of the 59,725 zero-count trips, 58,342 recorded positive distance, duration and charges. These patterns warrant caution when comparing hours with different vendor mixes.

| Treatment of passenger count | Trips in mean | Passengers per trip |
|:--|--:|--:|
| Include zeros, exclude nulls | 3,411,849 | 1.358801 |
| **Exclude zeros and nulls** | **3,352,124** | **1.383011** |
| Restrict to 1–6 | 3,352,094 | 1.382953 |

The [hourly query](answers.sql#L44-L61) uses `AVG(NULLIF(passenger_count, 0))` and counts all trips for coverage. Coverage was **95.40%** for May and fell to **89.50% at 04:00**. Publishing coverage makes possible selection bias visible. It cannot tell us the occupancy of the excluded trips.

We retained the [30 trips with more than six passengers](answers.md#distribution-of-passenger_count-in-may). The count alone does not establish an error. Both estimates round to 1.3830 at the precision used in the report.

<details>
<summary>SQL · Compare vendors, quantify the effect of each rule and find the lowest coverage</summary>

```sql
SELECT VendorID, count(*) AS trips,
       count(*) FILTER (WHERE passenger_count IS NULL) AS missing,
       count(*) FILTER (WHERE passenger_count = 0) AS zeros,
       count(passenger_count) AS reported
FROM may_trips
GROUP BY 1 ORDER BY 1;

SELECT count(*) AS trips, count(nullif(passenger_count, 0)) AS eligible,
       avg(nullif(passenger_count, 0)) AS mean_excluding_zeros,
       avg(passenger_count) AS mean_including_zeros,
       count(*) FILTER (WHERE passenger_count = 0 AND trip_distance > 0
                        AND tpep_dropoff_datetime > tpep_pickup_datetime
                        AND amount > 0) AS zeros_with_activity,
       sum(amount) FILTER (WHERE passenger_count = 0) AS charges_on_zeros,
       count(*) FILTER (WHERE passenger_count >= 7) AS seven_plus,
       avg(passenger_count) FILTER (WHERE passenger_count BETWEEN 1 AND 6) AS mean_1_to_6
FROM may_trips;

SELECT hour(tpep_pickup_datetime) AS pickup_hour, count(*) AS trips,
       count(nullif(passenger_count, 0)) AS eligible,
       round(100.0 * count(nullif(passenger_count, 0)) / count(*), 2) AS coverage_pct
FROM may_trips
GROUP BY 1 ORDER BY coverage_pct, pickup_hour LIMIT 1;
```

</details>

## 5. Negative and unusually large charges

The [TLC dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf) defines `total_amount` as the recorded passenger charge, excluding cash tips. Net earnings and the outcome of individual disputes remain unknown.

| Scenario | Rows excluded | Mean monthly charges |
|:--|--:|--:|
| **Keep all in-window charges** | **0** | **US$ 90,120,269.65** |
| Remove negative amounts | 141,407 | US$ 90,817,930.60 |
| Remove amounts of US$ 1,000 or more | 13 | US$ 90,115,408.16 |

Negative amounts sum to **−US$ 3,488,304.77**. Removing them would raise the monthly mean by US$ 697,660.95. They span five payment codes, including 32,949 records coded as cash. There is no confirmed trip key linking each negative to an original charge.

The 13 largest charges sum to US$ 24,307.42. The US$ 1,000 cutoff is a sensitivity check. The [published calculation](answers.sql#L8-L42) retains both tails and sums amounts as decimals.

<details>
<summary>SQL · Change one rule at a time and inspect payment codes</summary>

```sql
SELECT count(*) FILTER (WHERE amount < 0) AS negative_rows,
       sum(amount) FILTER (WHERE amount < 0) AS negative_sum,
       count(*) FILTER (WHERE amount >= 1000) AS large_rows,
       sum(amount) FILTER (WHERE amount >= 1000) AS large_sum,
       sum(amount) / 5 AS monthly_mean,
       sum(amount) FILTER (WHERE amount >= 0) / 5 AS mean_without_negatives,
       sum(amount) FILTER (WHERE amount < 1000) / 5 AS mean_without_large
FROM trips;

SELECT payment_type, count(*) AS negative_rows
FROM trips WHERE amount < 0
GROUP BY 1 ORDER BY 1;
```

</details>

## 6. Trip identity and duplicates

Grouping by the five Gold fields produced **137 pairs**. In every pair, at least one pickup zone, drop-off zone or trip distance differed in the source. The five fields therefore cannot uniquely identify a source record.

Applying `DISTINCT` to Gold would silently remove **137 rows and US$ 2,388.01**. Whether two records refer to the same real-world ride cannot be determined from this projection alone.

<details>
<summary>SQL · Measure what DISTINCT on the five Gold fields would discard</summary>

```sql
WITH collisions AS (
    SELECT VendorID, passenger_count, total_amount,
           tpep_pickup_datetime, tpep_dropoff_datetime,
           count(*) AS copies,
           min((PULocationID, DOLocationID, trip_distance)) AS min_route,
           max((PULocationID, DOLocationID, trip_distance)) AS max_route
    FROM trips
    GROUP BY 1, 2, 3, 4, 5
    HAVING count(*) > 1
)
SELECT count(*) AS repeated_groups, max(copies) AS largest_group,
       count(*) FILTER (WHERE min_route <> max_route) AS pairs_with_route_difference,
       sum(copies - 1) AS rows_lost,
       sum((copies - 1) * CAST(total_amount AS DECIMAL(38,6))) AS amount_lost
FROM collisions;
```

</details>

## 7. Decisions in the pipeline

| Where | Decision | Evidence to check |
|:--|:--|:--|
| [Landing](../src/landing.py#L60-L86) and [Bronze](../src/batch/bronze.py) | Track file versions and preserve repeated rows. | [Sequential replay](../tests/test_batch.py#L54) and [single-writer assumption](../docs/operations.md#batch-failures-and-reruns) |
| [Silver](../src/batch/silver.py) | Validate integer conversions and assign trips by local pickup time. | [File versus pickup month](../validation/check_acceptance.py#L235-L256) |
| [Gold](../src/batch/gold.py) and [analysis](answers.sql) | Preserve the five consumer fields. Apply exclusions separately for each metric. | [Monthly totals and 24 hourly means](answers.md) |
| [Pipeline comparison](../validation/compare_pipelines.py) | Compare both directions with `EXCEPT ALL` so duplicate counts matter. | [Recorded comparisons and limitations](../docs/operations.md#comparison-with-sdp) |

## Reproduce locally

1. Use the [local runner](../README.md#reproduce-the-results-locally) to download and verify the five Parquets, or place the files from the [manifest URLs](../config/manifest.json) in `data/` with their original names. Git ignores this directory.
2. Run `duckdb` from the project root. The queries were verified with DuckDB 1.5.6 and require no Databricks workspace.
3. Run the setup below once, then run the SQL sections above in the same session. The [source check](#1-source-profile) should return five inputs, five matches and 264,426,470 bytes for this snapshot.

```sql
CREATE TEMP VIEW source_trips AS
SELECT * EXCLUDE (filename),
       regexp_extract(filename, 'yellow_tripdata_([0-9-]+)', 1) AS file_month,
       strftime(tpep_pickup_datetime, '%Y-%m') AS pickup_month,
       CAST(total_amount AS DECIMAL(38,6)) AS amount
FROM read_parquet('data/yellow_tripdata_2023-0[1-5].parquet',
                  union_by_name = true, filename = true);

CREATE TEMP VIEW trips AS
SELECT * FROM source_trips
WHERE tpep_pickup_datetime >= TIMESTAMP '2023-01-01'
  AND tpep_pickup_datetime <  TIMESTAMP '2023-06-01';

CREATE TEMP VIEW may_trips AS
SELECT * FROM trips WHERE pickup_month = '2023-05';
```

The queries below read the five source Parquets directly. They reproduce the [monthly and hourly tables](answers.md) and the passenger distribution at the displayed precision. All trips in the window have a recorded charge, so `avg(amount)` independently checks the monthly charge divided by the trip count. Each pickup hour is present on all 31 days in May.

<details>
<summary>SQL · Cross-check the published tables from the five Parquets</summary>

```sql
SELECT pickup_month, count(*) AS trips, sum(amount) AS total,
       avg(amount) AS average_per_trip,
       count(*) FILTER (WHERE amount < 0) AS neg_count,
       coalesce(sum(amount) FILTER (WHERE amount < 0), 0) AS neg_sum,
       max(amount) AS max_amount
FROM trips GROUP BY 1 ORDER BY 1;

SELECT hour(tpep_pickup_datetime) AS h, count(*) AS trips,
       count(*) FILTER (WHERE passenger_count IS NULL) AS nulls,
       count(*) FILTER (WHERE passenger_count = 0) AS zeros,
       count(nullif(passenger_count, 0)) AS eligible,
       100.0 * count(nullif(passenger_count, 0)) / count(*) AS coverage,
       sum(nullif(passenger_count, 0)) AS passengers,
       avg(nullif(passenger_count, 0)) AS mean,
       sum(nullif(passenger_count, 0)) / 31 AS recorded_passengers_per_day,
       count(DISTINCT CAST(tpep_pickup_datetime AS DATE)) AS days_present
FROM may_trips GROUP BY 1 ORDER BY 1;

SELECT passenger_count, count(*) AS n
FROM may_trips GROUP BY 1 ORDER BY 1 NULLS FIRST;
```

</details>
