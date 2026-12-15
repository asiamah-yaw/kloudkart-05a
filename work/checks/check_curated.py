"""Check the curated tables keep every approved rule: one assertion per decision, exit 1 on any failure.

The rebuild already proves every raw row is accounted for (raw = curated +
rejected). This proves the content: that the decisions were really applied.
Checks for order lines and corrections are added as those stages are built.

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


def event_checks(spark, tables):
    """(decision, what is checked, rows breaking it) for the curated events table."""
    events = spark.table(tables.events)
    products = spark.table(tables.products).select("product_id", "list_price_ghs")
    start = F.lit(rules.WINDOW_START).cast("timestamp")
    end = F.lit(rules.WINDOW_END).cast("timestamp")
    rows = events.count()
    return [
        ("DR-21", "event types are only " + ", ".join(rules.EVENT_TYPES),
         events.filter(~F.col("event_type").isin(*rules.EVENT_TYPES)).count()),
        ("DR-21", "no event price above its product's list price (cedis, not pesewas)",
         events.join(F.broadcast(products), "product_id").filter(F.col("price_ghs") > F.col("list_price_ghs")).count()),
        ("DR-22", f"no customer_id {rules.NEW_STOREFRONT_GUEST_ID} (guests are null)",
         events.filter(F.col("customer_id") == rules.NEW_STOREFRONT_GUEST_ID).count()),
        ("DR-23", f"every event_ts from {rules.WINDOW_START} to before {rules.WINDOW_END}",
         events.filter((F.col("event_ts") < start) | (F.col("event_ts") >= end)).count()),
        ("DR-19", "every event_id appears once",
         rows - events.select("event_id").distinct().count()),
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
        for decision, check, breaking in event_checks(spark, tables):
            result = "PASS" if breaking == 0 else "FAIL"
            failures += breaking != 0
            report.line(f"  {result:<6} {decision:<8} {breaking:>16,}  events: {check}")
        report.line(f"\n{'All checks passed' if failures == 0 else f'{failures} check(s) FAILED'}")
    spark.stop()
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
