"""Read the published Gold snapshot, run the case SQL and check it with PySpark."""

import argparse
import os
import sys
from datetime import date, datetime, timezone

MAY = (date(2023, 5, 1), date(2023, 6, 1))


def run_queries(spark, sql_path, source: str) -> dict:
    """Run all five SQL blocks against the same Gold version or test view."""
    from report import load_queries

    return {
        name: [row.asDict() for row in spark.sql(text.replace("{gold}", source)).collect()]
        for name, text in load_queries(sql_path).items()
    }


def cross_check(results, gold, cfg) -> dict[str, bool]:
    from answers import monthly_metrics, passengers_by_hour
    from pyspark.sql import functions as F
    from report import check_results

    from batch.silver import pickup_between, pickup_window

    hourly = passengers_by_hour(gold, *MAY).collect()
    may = gold.where(pickup_between(*MAY)).agg(
        F.avg("passenger_count").alias("avg_zeros_as_zero"),
        (F.sum(F.nullif("passenger_count", F.lit(0))) / (MAY[1] - MAY[0]).days).alias("recorded_passengers_per_day"),
    )
    return check_results(
        results,
        monthly_api=monthly_metrics(gold, cfg),
        hourly_api={row["pickup_hour"]: row.asDict() for row in hourly},
        period_trips=gold.where(pickup_window(cfg)).count(),
        may_api=may.first().asDict(),
    )


def main(argv=None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", required=True)
    parser.add_argument("--config", default="config/batch.json")
    parser.add_argument("--run-id", default="")
    args = parser.parse_args(argv)

    # Databricks passes the deployed project root to this script.
    sys.dont_write_bytecode = True
    sys.path.insert(0, os.path.join(args.root, "src"))
    sys.path.insert(0, os.path.join(args.root, "analysis"))
    from identity import print_code_identity

    identity = print_code_identity(args.root)
    from pyspark.sql import SparkSession
    from report import render

    from batch.config import load_config
    from batch.gold import latest_publication
    from batch.silver import current_version

    spark = SparkSession.builder.getOrCreate()
    cfg = load_config(os.path.join(args.root, args.config))
    latest = latest_publication(spark, cfg)
    gold_version = int(latest["gold_version"])
    source = f"{cfg.gold} VERSION AS OF {gold_version}"
    gold = spark.sql(f"SELECT * FROM {source}")
    results = run_queries(spark, os.path.join(args.root, "analysis", "answers.sql"), source)
    checks = cross_check(results, gold, cfg)

    live_version = current_version(spark, cfg.gold)
    generated_at = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    pickup_type = dict(gold.dtypes)["tpep_pickup_datetime"]
    md = [
        "# NYC Yellow Taxi trips, January to May 2023",
        "",
        "The `analysis` job ran `analysis/answers.sql` on the latest published Gold version.",
        "",
        f"- **Source**: `{source}` (`published` event at {latest['recorded_at']:%Y-%m-%d %H:%M:%S}, "
        f"session time zone {spark.conf.get('spark.sql.session.timeZone')}).",
        f"- **Current Gold version**: {live_version} "
        f"({'same as published' if live_version == gold_version else 'DIFFERENT from published'}).",
        f"- **Code**: SHA-256 `{identity['sha256']}` ({identity['files']} files), Spark {spark.version}.",
        f"- **Run**: {args.run_id or 'no identifier'}, generated at {generated_at}.",
        f"- **Time**: month and hour follow the local pickup time in `tpep_pickup_datetime` (`{pickup_type}`).",
        "- **Fleet**: both analyses cover Yellow taxis only.",
        "",
    ] + render(results, checks)

    print("----- begin answers.md -----")
    print("\n".join(md))
    print("----- end answers.md -----")
    if not all(checks.values()):
        raise SystemExit("SQL differs from the PySpark calculation. See the 'Internal cross-check' section.")


if __name__ == "__main__":
    main()
