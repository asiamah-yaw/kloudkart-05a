"""Export the Spark pipeline's figures to a plain file, for the DuckDB comparison (measurement M2). Read only.

The DuckDB rebuild runs in the pandas container, which cannot see the Iceberg
tables, so the figures it must reproduce are exported here from the tables
the Spark pipeline built:
  - reconciliation: every bucket (source, measure, reason) recorded by the
    last successful full rebuild in ops.reconciliation;
  - events_by_month: curated events per month (of event_ts);
  - order_lines_by_month: per month (of the corrected order_ts) and status:
    lines, net revenue (quantity x unit_price_ghs - discount_ghs, after
    Finance's corrections), discount, lines whose time was corrected (DR-20),
    unsettled lines (DR-24), bulk-account lines (DR-25);
  - promotion: every figure of promotion_performance, per promotion and
    bulk-account choice (the calendar's text columns are left out).
Values are written with kloudkart.figures.text, the same function the DuckDB
job uses. No table is changed.

Column expressions are built inside functions, after the Spark session
starts: Spark needs an active session to build one.

Run:
    docker compose exec spark spark-submit /home/jovyan/work/jobs/export_reference_figures.py --dataset dev
Output: work/reports/figures_spark_<dataset>.csv, and the report
work/reports/export_reference_figures_<dataset>.txt.
"""
import argparse
import sys
from collections import Counter

from pyspark.sql import functions as F

from kloudkart import config, figures, tables as tbl
from kloudkart.reports import Report
from kloudkart.session import get_spark

MONTH_MEASURES = ("lines", "net_ghs", "discount_ghs", "time_corrected", "unsettled", "bulk_account")
PROMOTION_KEY = ("promo_code", "bulk_account_included")
PROMOTION_TEXT = ("promo_name", "category", "starts_at", "ends_at")  # the calendar, not figures


def net():
    """Revenue net of discount for one line: quantity x unit_price_ghs - discount_ghs (DR-35, D4)."""
    return (F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs")).cast("decimal(18,2)")


def last_rebuild_run(spark, tables):
    """The run_id of the last successful full rebuild, or None."""
    row = (spark.table(tables.run_log)
           .filter((F.col("job") == tbl.REBUILD_JOB) & (F.col("status") == "succeeded"))
           .orderBy(F.desc("logged_at")).select("run_id").first())
    return row["run_id"] if row else None


def reconciliation(spark, tables, run_id):
    rows = (spark.table(tables.reconciliation).filter(F.col("run_id") == run_id)
            .groupBy("source", "measure", "reason").agg(F.sum("row_count").alias("rows")).collect())
    for row in rows:
        yield "reconciliation", f"{row['source']}|{row['measure']}|{row['reason'] or ''}", "rows", row["rows"]


def events_by_month(spark, tables):
    rows = (spark.table(tables.events).groupBy(F.date_format("event_ts", "yyyy-MM").alias("month"))
            .count().collect())
    for row in rows:
        yield "events_by_month", row["month"], "rows", row["count"]


def order_lines_by_month(spark, tables):
    rows = spark.table(tables.order_lines).groupBy(
        F.date_format("order_ts", "yyyy-MM").alias("month"), "status").agg(
        F.count(F.lit(1)).alias("lines"),
        F.sum(net()).cast("decimal(18,2)").alias("net_ghs"),
        F.sum("discount_ghs").cast("decimal(18,2)").alias("discount_ghs"),
        F.sum(F.col("time_corrected").cast("int")).alias("time_corrected"),
        F.sum((~F.col("status_settled")).cast("int")).alias("unsettled"),
        F.sum(F.col("is_bulk_account").cast("int")).alias("bulk_account"),
    ).collect()
    for row in rows:
        for measure in MONTH_MEASURES:
            yield "order_lines_by_month", f"{row['month']}|{row['status']}", measure, row[measure]


def promotion(spark, tables):
    frame = spark.table(tables.promotion_performance)
    measures = [c for c in frame.columns if c not in PROMOTION_KEY + PROMOTION_TEXT]
    for row in frame.collect():
        key = f"{row['promo_code']}|{figures.text(row['bulk_account_included'])}"
        for measure in measures:
            yield "promotion", key, measure, row[measure]


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=sorted(config.DATASETS), required=True)
    args = parser.parse_args()

    spark = get_spark("export_reference_figures")
    tables = tbl.for_dataset(args.dataset)
    absent = tbl.missing(spark, tables.events, tables.order_lines, tables.promotion_performance,
                         tables.run_log, tables.reconciliation)
    if absent:
        spark.stop()
        sys.exit(f"Not found: {', '.join(absent)}. Build the tables first (README steps B2 and B4).")
    run_id = last_rebuild_run(spark, tables)
    if run_id is None:
        spark.stop()
        sys.exit(f"No successful {tbl.REBUILD_JOB} in {tables.run_log}: run the full rebuild first.")

    path = config.REPORTS_DIR / f"figures_spark_{args.dataset}.csv"
    with Report("export_reference_figures", args.dataset, spark.version) as report:
        report.line(f"Figures of {tables.curated}, reconciliation of rebuild run {run_id}")
        rows = [*reconciliation(spark, tables, run_id), *events_by_month(spark, tables),
                *order_lines_by_month(spark, tables), *promotion(spark, tables)]
        written = figures.write(path, rows)
        report.line(f"\n  {'section':<22} {'figures':>9}")
        for section, count in sorted(Counter(row[0] for row in rows).items()):
            report.line(f"  {section:<22} {count:>9,}")
        report.line(f"  {'total':<22} {written:>9,}")
        report.line(f"\nWritten to {path}")
    spark.stop()


if __name__ == "__main__":
    main()
