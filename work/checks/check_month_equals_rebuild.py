"""Prove a month reprocess gave exactly what the full rebuild wrote for that month (DR-30); exit 1 if not.

For the events and order lines tables, compared with the version the last
successful full rebuild left (found from the table's history, so several
months can be reprocessed one after another):
  - the table has changed since that rebuild (a reprocess was written: without
    it the comparison below would prove nothing);
  - the month's rows now and at the rebuild: the same rows, compared both ways
    (every row now was there at the rebuild, and every row then is there now);
  - every other month: the same number of rows now and at the rebuild.

Run:
    docker compose exec spark spark-submit /home/jovyan/work/checks/check_month_equals_rebuild.py --dataset dev --month 2026-02
Output is also saved to work/reports/check_month_equals_rebuild_<month>_<dataset>.txt.
"""
import argparse
import sys

from pyspark.sql import functions as F

from kloudkart import config, tables as tbl, times
from kloudkart.checklist import Checklist
from kloudkart.reports import Report
from kloudkart.session import get_spark

TIME_COLUMNS = {"events": "event_ts", "order_lines": "order_ts"}


def last_rebuild_end(spark, tables):
    """When the last successful full rebuild ended (UTC text), or None."""
    row = (spark.table(tables.run_log).filter((F.col("job") == "rebuild_all") & (F.col("status") == "succeeded"))
           .agg(F.date_format(F.max("logged_at"), times.SPARK_TEXT).alias("ended")).first())
    return row["ended"]


def snapshot_now(spark, table):
    """The snapshot readers see now (latest in the table's history)."""
    return spark.sql(f"SELECT snapshot_id FROM {table}.history ORDER BY made_current_at DESC LIMIT 1").first()["snapshot_id"]


def snapshot_at(spark, table, moment):
    """The snapshot that was current at a moment (UTC text)."""
    row = spark.sql(f"SELECT snapshot_id FROM {table}.history WHERE made_current_at <= TIMESTAMP '{moment}' "
                    f"ORDER BY made_current_at DESC LIMIT 1").first()
    return row["snapshot_id"] if row else None


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=sorted(config.DATASETS), required=True)
    parser.add_argument("--month", required=True, help="the month reprocessed, as YYYY-MM")
    args = parser.parse_args()

    start, end = times.month_bounds(args.month)
    spark = get_spark("check_month_equals_rebuild")
    tables = tbl.for_dataset(args.dataset)
    absent = tbl.missing(spark, tables.events, tables.order_lines, tables.run_log)
    if absent:
        spark.stop()
        sys.exit(f"Not found: {', '.join(absent)}. Build the tables first: "
                 f"work/jobs/rebuild_all.py --dataset {args.dataset}")
    with Report(f"check_month_equals_rebuild_{args.month}", args.dataset, spark.version) as report:
        report.line(f"Month {args.month} after reprocess, against the last full rebuild, in {tables.curated}\n")
        rebuild_end = last_rebuild_end(spark, tables)
        report.line(f"Last successful full rebuild ended: {rebuild_end[:19] if rebuild_end else 'never'} UTC\n")
        checks = Checklist(report)
        if rebuild_end is None:
            checks.run("a full rebuild has succeeded", lambda: (False, "no successful rebuild_all in the run log"))
        else:
            for name, column in TIME_COLUMNS.items():
                table = getattr(tables, name)
                current, at_rebuild = snapshot_now(spark, table), snapshot_at(spark, table, rebuild_end)
                now = spark.table(table)
                then = spark.sql(f"SELECT * FROM {table} VERSION AS OF {at_rebuild}")
                month = times.in_range(column, start, end)

                checks.run(f"{name}: changed since the last full rebuild (a reprocess was written)", lambda
                           current=current, at_rebuild=at_rebuild: (
                               current != at_rebuild, f"snapshot now {current}, at the rebuild {at_rebuild}"))

                def same_month_rows(now=now, then=then, month=month):
                    now_rows, then_rows = now.filter(month), then.filter(month)
                    extra, missing = now_rows.exceptAll(then_rows).count(), then_rows.exceptAll(now_rows).count()
                    return extra == 0 and missing == 0, (f"{now_rows.count():,} rows now, {then_rows.count():,} at "
                                                         f"the rebuild; only now: {extra:,}; only then: {missing:,}")
                checks.run(f"{name}: the month's rows are exactly the full rebuild's", same_month_rows)

                def other_months(now=now, then=then, month=month, column=column):
                    def per_month(frame):
                        return {r["m"]: r["count"] for r in frame.filter(~month)
                                .groupBy(F.date_format(column, "yyyy-MM").alias("m")).count().collect()}
                    now_counts, then_counts = per_month(now), per_month(then)
                    differ = sorted(m for m in set(now_counts) | set(then_counts)
                                    if now_counts.get(m) != then_counts.get(m))
                    return not differ, f"{len(now_counts)} other months; months that differ: {differ or 'none'}"
                checks.run(f"{name}: every other month has the same number of rows", other_months)
        checks.summary()
    spark.stop()
    sys.exit(checks.exit_code)


if __name__ == "__main__":
    main()
