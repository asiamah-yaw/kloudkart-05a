"""Check the curated tables keep every approved rule: one assertion per decision, exit 1 on any failure.

The rebuild already proves every raw row is accounted for (raw = curated +
rejected). This proves the content: that the decisions were really applied.

Every check runs on its own: one that crashes prints ERROR with a short reason
and the others still run. A table that cannot be read gives one ERROR line for
its group, and the next group still runs.

The snapshot before Finance's corrections (DR-31) is found from the run log:
the order_lines snapshot current when the last full rebuild ended, and its
parent. So month reprocesses written since (DR-30) cannot hide it.

Finance's reasons (DR-37) are checked against the correction that won for
each line (corrections.prepare, the same choice the pipeline makes): a line
has a reason exactly when a correction was applied to it, and it is that
correction's reason, exactly as Finance wrote it.

Run:
    docker compose exec spark spark-submit /home/jovyan/work/checks/check_curated.py --dataset dev
Output is also saved to work/reports/check_curated_<dataset>.txt.
"""
import argparse
import sys
import traceback

from pyspark.sql import functions as F

from kloudkart import config, corrections, raw, rules, tables as tbl
from kloudkart.reports import Report, error_summary
from kloudkart.session import get_spark


def window_breaks(frame, column):
    """Rows whose time is outside the two years (DR-23)."""
    start = F.lit(rules.WINDOW_START).cast("timestamp")
    end = F.lit(rules.WINDOW_END).cast("timestamp")
    return frame.filter((F.col(column) < start) | (F.col(column) >= end)).count()


def event_checks(spark, tables, root):
    """(decision, what is checked, function counting rows breaking it) for the curated events table."""
    events = spark.table(tables.events)
    products = spark.table(tables.products).select("product_id", "list_price_ghs")
    return [
        ("DR-21", "event types are only " + ", ".join(rules.EVENT_TYPES),
         lambda: events.filter(~F.col("event_type").isin(*rules.EVENT_TYPES)).count()),
        ("DR-21", "no event price above its product's list price (cedis, not pesewas)",
         lambda: events.join(F.broadcast(products), "product_id")
         .filter(F.col("price_ghs") > F.col("list_price_ghs")).count()),
        ("DR-22", f"no customer_id {rules.NEW_STOREFRONT_GUEST_ID} (guests are null)",
         lambda: events.filter(F.col("customer_id") == rules.NEW_STOREFRONT_GUEST_ID).count()),
        ("DR-23", f"every event_ts from {rules.WINDOW_START} to before {rules.WINDOW_END}",
         lambda: window_breaks(events, "event_ts")),
        ("DR-19", "every event_id appears once",
         lambda: events.count() - events.select("event_id").distinct().count()),
    ]


def order_checks(spark, tables, root):
    """(decision, what is checked, function counting rows breaking it) for the curated order_lines table."""
    lines = spark.table(tables.order_lines)
    purchases = (spark.table(tables.events).filter(F.col("event_type") == "purchase")
                 .groupBy("order_id").agg(F.min("event_ts").alias("purchase_ts")))
    low, high = rules.APP_SHIFT_GAP_MINUTES
    gap_minutes = F.round((F.unix_timestamp("purchase_ts") - F.unix_timestamp("order_ts")) / 60)
    one_hour_later = F.col("order_ts") + F.expr(f"INTERVAL {rules.APP_SHIFT_HOURS} HOURS")
    return [
        ("DR-18", "every (order_id, line_no) appears once",
         lambda: lines.count() - lines.select("order_id", "line_no").distinct().count()),
        ("DR-21", "every customer_id is a number",
         lambda: lines.filter(F.col("customer_id").isNull()).count()),
        ("DR-20", f"no order left with its purchase event {low} to {high} minutes before order_ts",
         lambda: lines.join(purchases, "order_id").filter(gap_minutes.between(-high, -low)).count()),
        ("DR-20", "only app orders have a corrected time",
         lambda: lines.filter(F.col("time_corrected") & (F.col("channel") != "app")).count()),
        ("DR-20", "a corrected line's recorded time is exactly one hour after its order_ts",
         lambda: lines.filter(F.col("time_corrected") & (F.col("order_ts_recorded") != one_hour_later)).count()),
        ("DR-20", "an uncorrected line's order_ts equals its recorded time",
         lambda: lines.filter(~F.col("time_corrected") & (F.col("order_ts_recorded") != F.col("order_ts"))).count()),
        ("DR-23", f"every order_ts from {rules.WINDOW_START} to before {rules.WINDOW_END}",
         lambda: window_breaks(lines, "order_ts")),
        ("DR-24", f"a pending line exported under {rules.SETTLED_AFTER_DAYS} days after its order is unsettled",
         lambda: lines.filter((F.col("status") == "pending") & F.col("status_settled")
                              & (F.datediff("export_date", F.to_date("order_ts")) < rules.SETTLED_AFTER_DAYS))
         .count()),
        ("DR-25", f"is_bulk_account is true exactly for customer {rules.BULK_ACCOUNT}",
         lambda: lines.filter(F.col("is_bulk_account") != (F.col("customer_id") == rules.BULK_ACCOUNT)).count()),
    ]


def correction_checks(spark, tables, root):
    """(decision, what is checked, function counting rows breaking it) for Finance's corrections in order_lines."""
    finance = raw.strict(raw.read_corrections(spark, root), corrections.SOURCE_FILE)
    given = finance.select("order_id", "line_no", "correct_discount_ghs").distinct()
    lines = spark.table(tables.order_lines)
    key = corrections.KEY
    winners = (corrections.prepare(finance, lines, "check")[0]
               .select(*key, F.col("reason").alias("winning_reason")))
    reasons = lines.join(winners, key, "left")
    reason = F.col(corrections.REASON)

    def recorded_discounts_kept():
        # The snapshot before the last full rebuild's corrections, found from the run log, so a
        # month reprocess written since cannot hide it (DR-30, DR-31).
        after, before = tbl.corrections_snapshots(spark, tables)
        if before is None:
            raise ValueError("No snapshot before the corrections found: no successful full rebuild in the run "
                             f"log, or its order_lines snapshot {after} has no parent.")
        # The same time-travel query the rebuild report gives an auditor.
        lines_before = spark.sql(f"SELECT * FROM {tables.order_lines} VERSION AS OF {before}")
        return (lines_before.join(given, key)
                .filter(F.col("discount_ghs") == F.col("correct_discount_ghs")).count())

    return [
        ("DR-26", "every corrected line carries Finance's discount",
         lambda: lines.join(given, key).filter(F.col("discount_ghs") != F.col("correct_discount_ghs")).count()),
        ("DR-31", "the snapshot before the last full rebuild's corrections still holds the recorded discounts",
         recorded_discounts_kept),
        ("DR-37", "a line has a reason exactly when a correction was applied to it",
         lambda: reasons.filter(reason.isNotNull() != F.col("winning_reason").isNotNull()).count()),
        ("DR-37", "a corrected line's reason is its correction's, exactly as Finance wrote it",
         lambda: reasons.filter(reason != F.col("winning_reason")).count()),
    ]


CHECKS = [
    ("events", event_checks),
    ("order_lines", order_checks),
    ("corrections", correction_checks),
]


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=sorted(config.DATASETS), required=True)
    args = parser.parse_args()

    root = config.dataset_root(args.dataset)
    spark = get_spark("check_curated")
    tables = tbl.for_dataset(args.dataset)
    failed = errors = 0
    with Report("check_curated", args.dataset, spark.version) as report:
        report.line(f"Rules checked on {tables.curated}")
        report.line(f"\n  {'result':<6} {'decision':<8} {'rows breaking it':>16}  check")
        for table, checks in CHECKS:
            try:
                listed = checks(spark, tables, root)
            except Exception as error:
                traceback.print_exc()
                errors += 1
                report.line(f"  {'ERROR':<6} {'-':<8} {'-':>16}  {table}: its checks could not start")
                report.line(f"         {error_summary(error)}")
                continue
            for decision, check, count_breaking in listed:
                try:
                    breaking = count_breaking()
                except Exception as error:
                    traceback.print_exc()
                    errors += 1
                    report.line(f"  {'ERROR':<6} {decision:<8} {'-':>16}  {table}: {check}")
                    report.line(f"         {error_summary(error)}")
                    continue
                failed += breaking != 0
                result = "PASS" if breaking == 0 else "FAIL"
                report.line(f"  {result:<6} {decision:<8} {breaking:>16,}  {table}: {check}")
        if failed or errors:
            report.line(f"\n{failed} check(s) FAILED, {errors} check(s) could not run (ERROR)")
        else:
            report.line("\nAll checks passed")
    spark.stop()
    sys.exit(1 if failed or errors else 0)


if __name__ == "__main__":
    main()
