"""Format the answers report and check the collected SQL results without a Spark session.

Hours with no eligible trips keep their counts and coverage and have a null average."""

from __future__ import annotations

import re
from decimal import ROUND_HALF_UP, Decimal
from fractions import Fraction

NO_OBSERVATIONS = "no valid observations"
TOLERANCE = 1e-12
DECIMAL_TOLERANCE = Decimal("0.000001")
HOURLY_COUNTS = ("trips", "nulls", "zeros", "eligible")


def load_queries(path: str) -> dict[str, str]:
    """Load the named SQL blocks in file order."""
    with open(path, encoding="utf-8") as fh:
        parts = re.split(r"^-- name: (\w+)[ \t]*$", fh.read(), flags=re.MULTILINE)
    return {name: body.strip().rstrip(";") for name, body in zip(parts[1::2], parts[2::2])}


# Number formatting


def format_integer(n) -> str:
    return f"{int(n):,}"


def format_decimal(value, places: int = 2) -> str:
    return f"{Decimal(value):,.{places}f}"


def round_half_up(value, places: int = 2) -> Decimal:
    return Decimal(value).quantize(Decimal(1).scaleb(-places), rounding=ROUND_HALF_UP)


def percentage(part: int, whole: int) -> str:
    return format_decimal(round_half_up(Decimal(part) * 100 / Decimal(whole))) + "%"


def format_average(value, places: int = 4) -> str:
    return NO_OBSERVATIONS if value is None else format_decimal(value, places)


# Cross-checks


def nearly_equal(a, b, tolerance=TOLERANCE) -> bool:
    """Compare within tolerance, treating two missing observations as equal."""
    if a is None or b is None:
        return a is None and b is None
    return abs(a - b) < tolerance


def hourly_results_match(hourly_sql: dict, hourly_api: dict) -> bool:
    return set(hourly_sql) == set(hourly_api) and all(
        all(hourly_sql[h][c] == hourly_api[h][c] for c in HOURLY_COUNTS)
        and all(
            nearly_equal(hourly_sql[h][c], hourly_api[h][c])
            for c in ("avg_passengers", "recorded_passengers_per_day", "coverage")
        )
        for h in hourly_api
    )


def check_results(r: dict, monthly_api: dict, hourly_api: dict, period_trips: int, may_api: dict) -> dict[str, bool]:
    """Compare the same published rows through SQL and the DataFrame API."""
    average, may = r["q1_average"][0], r["q2_may"][0]
    monthly = {row["pickup_month"]: row for row in r["q1_monthly_totals"]}
    hourly = {row["pickup_hour"]: row for row in r["q2_by_hour"]}
    amount_sum = sum((row["total_amount"] for row in monthly_api.values()), Decimal(0))
    trip_average = amount_sum / period_trips
    return {
        "Trips, total charges and mean charge per trip by month": (
            len(monthly) == len(r["q1_monthly_totals"])
            and monthly.keys() == monthly_api.keys()
            and all(
                monthly[m][c] == monthly_api[m][c]
                for m in monthly
                for c in ("trips", "total_amount", "average_per_trip")
            )
        ),
        "Period sum and average of the monthly totals": (
            average["months"] == len(monthly_api)
            and average["amount_sum"] == amount_sum
            and average["monthly_average"] == amount_sum / len(monthly_api)
        ),
        "Trip count and average amount per trip (difference < 0.000001)": (
            average["trips"] == period_trips
            and nearly_equal(Decimal(average["average_per_trip"]), trip_average, DECIMAL_TOLERANCE)
        ),
        "Counts, passengers per trip, daily volume and coverage per hour in May": (
            len(hourly) == len(r["q2_by_hour"]) and hourly_results_match(hourly, hourly_api)
        ),
        "May daily volume and passenger average counting zeros": all(
            nearly_equal(may[c], may_api[c]) for c in ("avg_zeros_as_zero", "recorded_passengers_per_day")
        ),
    }


# Report text


def _hours(hourly: list[int]) -> str:
    names = [f"{h:02d}h" for h in hourly]
    return names[0] if len(names) == 1 else ", ".join(names[:-1]) + " and " + names[-1]


def coverage_range(hourly: list[dict]) -> str:
    """Return all hours tied for minimum and maximum coverage using exact ratios."""
    if not hourly:
        return "no trips in the month"
    ratios = {x["pickup_hour"]: Fraction(x["eligible"], x["trips"]) for x in hourly}

    def endpoint(target: Fraction) -> str:
        tied = sorted(hour for hour, ratio in ratios.items() if ratio == target)
        return f"{_hours(tied)} ({percentage(target.numerator, target.denominator)})"

    return f"lowest at {endpoint(min(ratios.values()))} and highest at {endpoint(max(ratios.values()))}"


def format_hour_row(x: dict) -> str:
    """Render an hourly row or the May summary with the same denominators."""
    label = f"{x['pickup_hour']:02d}" if "pickup_hour" in x else "**May**"
    counts = " | ".join(format_integer(x[column]) for column in HOURLY_COUNTS)
    return (
        f"| {label} | {counts} | {percentage(x['eligible'], x['trips'])} | "
        f"{format_integer(x['passengers'] or 0)} | {format_average(x['avg_passengers'])} | "
        f"{format_average(x['recorded_passengers_per_day'], 2)} |"
    )


def _monthly_report(monthly: list[dict], average: dict) -> list[str]:
    md = [
        "## 1. Average of the monthly `total_amount` totals",
        "",
        (
            f"**Answer: US$ {format_decimal(round_half_up(average['monthly_average']))} per month** "
            f"(average of the {average['months']} monthly totals, US$ {format_decimal(average['monthly_average'], 3)} "
            "with three decimal places)."
        ),
        "",
        (
            "Each trip counts in its pickup month. Sums use `DECIMAL(38,6)`, and negative and large "
            "amounts are kept because the case does not define a rule to exclude them."
        ),
        "",
        "The mean charge per trip divides each month's total by the number of trips in that month.",
        "",
        "| Pickup month | Trips | Total (US$) | US$ per trip | Trips below US$0 | Negative sum (US$) | Maximum (US$) |",
        "|---|---:|---:|---:|---:|---:|---:|",
    ]
    for x in monthly:
        md.append(
            f"| {x['pickup_month']} | {format_integer(x['trips'])} | {format_decimal(x['total_amount'])} | "
            f"{format_decimal(round_half_up(x['average_per_trip']))} | "
            f"{format_integer(x['negative_trips'])} | {format_decimal(x['negative_sum'])} | "
            f"{format_decimal(x['max_total'])} |"
        )
    md += [
        (
            f"| **Sum** | {format_integer(average['trips'])} | {format_decimal(average['amount_sum'])} | | "
            f"{format_integer(sum(x['negative_trips'] for x in monthly))} | "
            f"{format_decimal(sum((x['negative_sum'] for x in monthly), Decimal(0)))} | |"
        ),
        f"| **Average of {average['months']} months** | | {format_decimal(average['monthly_average'], 3)} | | | | |",
        "",
        (
            "With trips as the denominator, the average amount would be "
            f"US$ {format_decimal(round_half_up(average['average_per_trip']))} per trip "
            f"({format_decimal(average['amount_sum'])} / {format_integer(average['trips'])}). "
            "In the main answer, every month has the same weight."
        ),
        "",
    ]
    return md


def _passenger_report(hourly: list[dict], may: dict, distribution: list[dict]) -> list[str]:
    may_average = may["avg_passengers"]
    may_answer = (
        f"{format_average(may_average)} passengers per eligible trip"
        if may_average is not None
        else f"{NO_OBSERVATIONS} (no eligible trips)"
    )
    md = [
        "## 2. Average passengers per hour of the day, May 2023",
        "",
        f"The table shows the averages per pickup hour. For the whole month, {may_answer}.",
        "",
        (
            "The average includes trips from any file with a May pickup and a non-null, non-zero "
            "`passenger_count`. Coverage is the share of the hour's trips that enter the average."
        ),
        "",
        (
            "The last two columns divide the recorded passengers in each hour by eligible trips and by "
            "all 31 calendar days, respectively. The May row combines all hours. These counts measure "
            "recorded boardings. They cannot identify unique riders or unmet demand."
        ),
        "",
        "| Hour | Trips | Nulls | Zeros | Eligible | Coverage | Passengers | Per eligible trip | Per day |",
        "|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    md.extend(format_hour_row(row) for row in hourly)
    md += [
        format_hour_row(may),
        "",
        (
            f"Coverage per hour: {coverage_range(hourly)}. The difference in coverage limits how far the "
            "averages generalize. The number of passengers in the excluded trips is unknown."
        ),
        "",
        (
            "Counting zeros as zero passengers and keeping nulls out, the May average "
            f"would be {format_average(may['avg_zeros_as_zero'])} "
            f"({format_integer(may['eligible'] + may['zeros'])} trips with `passenger_count` filled in), "
            f"versus {format_average(may_average)} under the adopted rule."
        ),
        "",
        "### Distribution of `passenger_count` in May",
        "",
        "| passenger_count | Trips |",
        "|---:|---:|",
    ]
    for x in distribution:
        value = "null" if x["passenger_count"] is None else str(x["passenger_count"])
        md.append(f"| {value} | {format_integer(x['trips'])} |")
    seven_or_more = sum(x["trips"] for x in distribution if (x["passenger_count"] or 0) >= 7)
    only_1_to_6 = may["avg_1_to_6"]
    difference = (
        "not applicable"
        if may_average is None or only_1_to_6 is None
        else format_decimal(Decimal(may_average) - Decimal(only_1_to_6), 6)
    )
    md += [
        "",
        (
            f"The {format_integer(seven_or_more)} trips with 7 or more passengers were kept. "
            f"The monthly average was {format_average(may_average, 6)}. With only 1 to 6 passengers, "
            f"it would be {format_average(only_1_to_6, 6)} (difference of {difference})."
        ),
        "",
    ]
    return md


def render_answers(r: dict) -> list[str]:
    """Format the business results independently of the engine that computed them."""
    return [
        *_monthly_report(r["q1_monthly_totals"], r["q1_average"][0]),
        *_passenger_report(r["q2_by_hour"], r["q2_may"][0], r["q2_distribution"]),
    ]


def render(r: dict, checks: dict[str, bool]) -> list[str]:
    """Build both answers and their checks. The job supplies the header."""
    return [
        *render_answers(r),
        "## Internal cross-check",
        "",
        (
            "SQL and PySpark use the same input rows. For passenger averages, daily volume and "
            "coverage, differences below 1e-12 or nulls in both calculations are accepted."
        ),
        "",
        *(f"- [{'OK' if ok else 'MISMATCH'}] {name}" for name, ok in checks.items()),
        "",
        (
            "The [batch acceptance checks](../validation/check_acceptance.py) cover the primary metrics. "
            "The [DuckDB queries](exploration.md#reproduce-locally) also cover the two additional measures."
        ),
    ]
