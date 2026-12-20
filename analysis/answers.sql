-- To run a block in the SQL editor, replace {gold} with the published table version, e.g.
--     workspace.ifood_case.gold_trips VERSION AS OF 1
-- analysis/run_analysis.py does this for every block, using the latest 'published' event.
--
-- tpep_pickup_datetime is TIMESTAMP_NTZ, the local wall-clock time recorded at the source:
-- the pickup month and hour do not depend on the Spark session time zone.

-- name: q1_monthly_totals
-- Total per pickup month. Sums use DECIMAL(38,6) and keep negative and large amounts.
-- The per-trip figure uses only trips in that month. The last three columns show the tails.
SELECT date_format(tpep_pickup_datetime, 'yyyy-MM')                        AS pickup_month,
       count(*)                                                            AS trips,
       sum(CAST(total_amount AS DECIMAL(38,6)))                            AS total_amount,
       sum(CAST(total_amount AS DECIMAL(38,6))) / count(*)                 AS average_per_trip,
       count_if(total_amount < 0)                                          AS negative_trips,
       coalesce(sum(CASE WHEN total_amount < 0
                         THEN CAST(total_amount AS DECIMAL(38,6)) END), 0) AS negative_sum,
       max(CAST(total_amount AS DECIMAL(38,6)))                            AS max_total
FROM {gold}
WHERE tpep_pickup_datetime >= TIMESTAMP_NTZ '2023-01-01 00:00:00'
  AND tpep_pickup_datetime <  TIMESTAMP_NTZ '2023-06-01 00:00:00'
GROUP BY 1
ORDER BY 1;

-- name: q1_average
-- Question 1. Every month has the same weight. The PySpark cross-check requires all five months.
-- average_per_trip uses a different denominator and is shown only for comparison.
WITH totals AS (
  SELECT date_format(tpep_pickup_datetime, 'yyyy-MM') AS pickup_month,
         count(*)                                     AS trips,
         sum(CAST(total_amount AS DECIMAL(38,6)))     AS total
  FROM {gold}
  WHERE tpep_pickup_datetime >= TIMESTAMP_NTZ '2023-01-01 00:00:00'
    AND tpep_pickup_datetime <  TIMESTAMP_NTZ '2023-06-01 00:00:00'
  GROUP BY 1
)
SELECT count(*)                AS months,
       sum(total)              AS amount_sum,
       avg(total)              AS monthly_average,
       sum(trips)              AS trips,
       sum(total) / sum(trips) AS average_per_trip
FROM totals;

-- name: q2_by_hour
-- Question 2. NULLIF excludes zeros from the average and keeps every trip in the coverage
-- denominator. An hour with only zeros and nulls stays visible, with a null average.
-- Divide recorded passengers in each hour by all 31 calendar days in May.
SELECT hour(tpep_pickup_datetime)                   AS pickup_hour,
       count(*)                                     AS trips,
       count_if(passenger_count IS NULL)            AS nulls,
       count_if(passenger_count = 0)                AS zeros,
       count(nullif(passenger_count, 0))            AS eligible,
       sum(nullif(passenger_count, 0))              AS passengers,
       avg(nullif(passenger_count, 0))              AS avg_passengers,
       sum(nullif(passenger_count, 0)) / 31         AS recorded_passengers_per_day,
       count(nullif(passenger_count, 0)) / count(*) AS coverage
FROM {gold}
WHERE tpep_pickup_datetime >= TIMESTAMP_NTZ '2023-05-01 00:00:00'
  AND tpep_pickup_datetime <  TIMESTAMP_NTZ '2023-06-01 00:00:00'
GROUP BY 1
ORDER BY 1;

-- name: q2_may
-- Overall May average per trip. The last two columns measure the effect of changing the
-- accepted passenger range or counting zeros. All three averages ignore nulls.
SELECT count(*)                                                               AS trips,
       count_if(passenger_count IS NULL)                                      AS nulls,
       count_if(passenger_count = 0)                                          AS zeros,
       count(nullif(passenger_count, 0))                                      AS eligible,
       sum(nullif(passenger_count, 0))                                        AS passengers,
       avg(nullif(passenger_count, 0))                                        AS avg_passengers,
       sum(nullif(passenger_count, 0)) / 31                                   AS recorded_passengers_per_day,
       avg(CASE WHEN passenger_count BETWEEN 1 AND 6 THEN passenger_count END) AS avg_1_to_6,
       avg(passenger_count)                                                   AS avg_zeros_as_zero
FROM {gold}
WHERE tpep_pickup_datetime >= TIMESTAMP_NTZ '2023-05-01 00:00:00'
  AND tpep_pickup_datetime <  TIMESTAMP_NTZ '2023-06-01 00:00:00';

-- name: q2_distribution
-- How many May trips each assumption affects, including zeros and nulls.
SELECT passenger_count, count(*) AS trips
FROM {gold}
WHERE tpep_pickup_datetime >= TIMESTAMP_NTZ '2023-05-01 00:00:00'
  AND tpep_pickup_datetime <  TIMESTAMP_NTZ '2023-06-01 00:00:00'
GROUP BY 1
ORDER BY 1 NULLS FIRST;
