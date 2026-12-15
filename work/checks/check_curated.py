"""Check the curated tables keep every approved rule: one assertion per decision, exit 1 on any failure.

The rebuild already proves every raw row is accounted for (raw = curated +
rejected). This proves the content: that the decisions were really applied.
Checks for corrections are added when that stage is built.

Run:
    docker compose exec spark spark-submit /home/jovyan/work/checks/check_curated.py --dataset dev
Output is also saved to work/reports/check_curated_<dataset>.txt.
"""
import argparse
import sys

from pyspark.sql import functions as F

from kloudkart import config, rules, tables as tbl
from kloudkart.reports import Report
from kloudkart.session import get_spark


def window_breaks(frame, column):
    """Rows whose time is outside the two years (DR-23)."""
    start = F.lit(rules.WINDOW_START).cast("timestamp")
    end = F.lit(rules.WINDOW_END).cast("timestamp")
    return frame.filter((F.col(column) < start) | (F.col(column) >= end)).count()


def event_checks(spark, tables):
    """(decision, what is checked, rows breaking it) for the curated events table."""
    events = spark.table(tables.events)
    products = spark.table(tables.products).select("product_id", "list_price_ghs")
    rows = events.count()
    return [
        ("DR-21", "event types are only " + ", ".join(rules.EVENT_TYPES),
         events.filter(~F.col("event_type").isin(*rules.EVENT_TYPES)).count()),
        ("DR-21", "no event price above its product's list price (cedis, not pesewas)",
         events.join(F.broadcast(products), "product_id").filter(F.col("price_ghs") > F.col("list_price_ghs")).count()),
        ("DR-22", f"no customer_id {rules.NEW_STOREFRONT_GUEST_ID} (guests are null)",
         events.filter(F.col("customer_id") == rules.NEW_STOREFRONT_GUEST_ID).count()),
        ("DR-23", f"every event_ts from {rules.WINDOW_START} to before {rules.WINDOW_END}",
         window_breaks(events, "event_ts")),
        ("DR-19", "every event_id appears once",
         rows - events.select("event_id").distinct().count()),
    ]


def order_checks(spark, tables):
    """(decision, what is checked, rows breaking it) for the curated order_lines table."""
    lines = spark.table(tables.order_lines)
    purchases = (spark.table(tables.events).filter(F.col("event_type") == "purchase")
                 .groupBy("order_id").agg(F.min("event_ts").alias("purchase_ts")))
    low, high = rules.APP_SHIFT_GAP_MINUTES
    gap_minutes = F.round((F.unix_timestamp("purchase_ts") - F.unix_timestamp("order_ts")) / 60)
    one_hour_later = F.col("order_ts") + F.expr(f"INTERVAL {rules.APP_SHIFT_HOURS} HOURS")
    rows = lines.count()
    return [
        ("DR-18", "every (order_id, line_no) appears once",
         rows - lines.select("order_id", "line_no").distinct().count()),
        ("DR-21", "every customer_id is a number",
         lines.filter(F.col("customer_id").isNull()).count()),
        ("DR-20", f"no order left with its purchase event {low} to {high} minutes before order_ts",
         lines.join(purchases, "order_id").filter(gap_minutes.between(-high, -low)).count()),
        ("DR-20", "only app orders have a corrected time",
         lines.filter(F.col("time_corrected") & (F.col("channel") != "app")).count()),
        ("DR-20", "a corrected line's recorded time is exactly one hour after its order_ts",
         lines.filter(F.col("time_corrected") & (F.col("order_ts_recorded") != one_hour_later)).count()),
        ("DR-20", "an uncorrected line's order_ts equals its recorded time",
         lines.filter(~F.col("time_corrected") & (F.col("order_ts_recorded") != F.col("order_ts"))).count()),
        ("DR-23", f"every order_ts from {rules.WINDOW_START} to before {rules.WINDOW_END}",
         window_breaks(lines, "order_ts")),
        ("DR-24", f"a pending line exported under {rules.SETTLED_AFTER_DAYS} days after its order is unsettled",
         lines.filter((F.col("status") == "pending") & F.col("status_settled")
                      & (F.datediff("export_date", F.to_date("order_ts")) < rules.SETTLED_AFTER_DAYS)).count()),
        ("DR-25", f"is_bulk_account is true exactly for customer {rules.BULK_ACCOUNT}",
         lines.filter(F.col("is_bulk_account") != (F.col("customer_id") == rules.BULK_ACCOUNT)).count()),
    ]


CHECKS = [
    ("events", event_checks),
    ("order_lines", order_checks),
]


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=sorted(config.DATASETS), required=True)
    args = parser.parse_args()

    spark = get_spark("check_curated")
    tables = tbl.for_dataset(args.dataset)
    failures = 0
    with Report("check_curated", args.dataset, spark.version) as report:
        report.line(f"Rules checked on {tables.curated}")
        report.line(f"\n  {'result':<6} {'decision':<8} {'rows breaking it':>16}  check")
        for table, checks in CHECKS:
            for decision, check, breaking in checks(spark, tables):
                result = "PASS" if breaking == 0 else "FAIL"
                failures += breaking != 0
                report.line(f"  {result:<6} {decision:<8} {breaking:>16,}  {table}: {check}")
        report.line(f"\n{'All checks passed' if failures == 0 else f'{failures} check(s) FAILED'}")
    spark.stop()
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
