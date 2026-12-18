"""Build the promotion-performance table from the curated tables (DR-35).

One row per promotion and per bulk-account choice: views, cart adds,
purchases (events), orders (distinct orders with a delivered or pending line),
revenue net of discount (delivered, pending, cancelled + returned; primary =
delivered + pending), each against the mean of the same hours on the same
weekday in up to four earlier weeks, with the lift in percent. The method and
its limits: kloudkart/promo_performance.py and DR-35.

Reads only curated tables, so the rebuild must have run first. Written in one
atomic commit (DR-29); the run is logged in ops.run_log. It refuses to start
while another pipeline job is running (one writer at a time, DR-29).

Run:
    docker compose exec spark spark-submit /home/jovyan/work/jobs/build_promotion_performance.py --dataset dev
Output is also saved to work/reports/build_promotion_performance_<dataset>.txt.
"""
import argparse
import sys
import time

from pyspark.sql import functions as F

from kloudkart import config, guards, promo_performance, tables as tbl
from kloudkart.reports import Report, number, table
from kloudkart.runlog import Run, ensure_tables
from kloudkart.session import get_spark


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=sorted(config.DATASETS), required=True)
    args = parser.parse_args()

    busy = guards.others_running(__file__)
    if busy:
        sys.exit("Another pipeline job is running; wait for it to finish:\n  " + "\n  ".join(busy))
    spark = get_spark("build_promotion_performance")
    tables = tbl.for_dataset(args.dataset)
    absent = tbl.missing(spark, tables.promotions, tables.products, tables.events, tables.order_lines)
    if absent:
        spark.stop()
        sys.exit(f"Not found: {', '.join(absent)}. Build the tables first: "
                 f"work/jobs/rebuild_all.py --dataset {args.dataset}")
    ensure_tables(spark, tables)
    run = Run(spark, tables, "promo_perf", args.dataset, " ".join(sys.argv[1:]))

    with Report("build_promotion_performance", args.dataset, spark.version) as report:
        report.line(f"Promotion performance from {tables.curated} into {tables.promotion_performance} (run {run.run_id})")
        run.start()
        started = time.monotonic()
        try:
            frame = promo_performance.build(spark.table(tables.promotions), spark.table(tables.products),
                                            spark.table(tables.events), spark.table(tables.order_lines))
            tbl.replace_table(spark, frame, tables.promotion_performance)
            written = spark.table(tables.promotion_performance)
            promotions = spark.table(tables.promotions).count()
            number(report, "promotions in the calendar", promotions)
            number(report, "rows written (two per promotion: bulk account included or not)", written.count())
            report.line("\nPromotions by number of comparison windows kept (0 = no baseline, so no lift):")
            table(report, written.filter("bulk_account_included")
                  .groupBy("baseline_windows_used").count().orderBy("baseline_windows_used"))
            report.line("\nEvery promotion, bulk account excluded. Lift % = (actual - baseline) / baseline x 100, "
                        "where baseline = mean of the kept comparison windows; revenue in GHS, net of discount "
                        "(quantity x unit price - discount), primary = delivered + pending:")
            table(report, written.filter(~F.col("bulk_account_included")).select(
                "promo_code", "category", "starts_at", "baseline_windows_used",
                "views", "lift_views_pct", "orders", "lift_orders_pct",
                "revenue_primary_ghs", "lift_revenue_primary_ghs_pct"))
            run.succeed()
        except Exception as error:
            run.fail(error)
            raise
        report.line(f"\nRun {run.run_id} succeeded in {time.monotonic() - started:.0f} s")
    spark.stop()


if __name__ == "__main__":
    main()
