"""Prove a month reprocess gave exactly what the full rebuild wrote for that month (DR-30); exit 1 if not.

For the events and order lines tables, compared with the version the last
successful full rebuild left (found from the table's history, so several
months can be reprocessed one after another):
  - the table has changed since that rebuild (a reprocess was written: without
    it the comparison below would prove nothing);
  - the month's rows now and at the rebuild: the same rows, compared both ways
    (every row now was there at the rebuild, and every row then is there now);
  - every other month: the same number of rows now and at the rebuild.

Rows are compared on every column both versions have. While the last full
rebuild's version is older than a column added in place since (DR-37:
correction_reason, added by jobs/add_correction_reason.py), that column is
left out and the report names it and says why; the reasons themselves are
checked by check_curated.py (DR-37). Once a full rebuild has written the
column, both versions have it and every column is compared again, with no
change to this script.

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
        rebuild_end = tbl.last_success_end(spark, tables, tbl.REBUILD_JOB)
        report.line(f"Last successful full rebuild ended: {rebuild_end[:19] if rebuild_end else 'never'} UTC\n")
        checks = Checklist(report)
        if rebuild_end is None:
            checks.run("a full rebuild has succeeded", lambda: (False, "no successful rebuild_all in the run log"))
        else:
            for name, column in TIME_COLUMNS.items():
                table = getattr(tables, name)
                current = tbl.current_snapshot_id(spark, table)
                at_rebuild = tbl.snapshot_at(spark, table, rebuild_end)
                now = spark.table(table)
                then = spark.sql(f"SELECT * FROM {table} VERSION AS OF {at_rebuild}")
                month = times.in_range(column, start, end)
                shared = [c for c in now.columns if c in then.columns]
                left_out = [c for c in now.columns + then.columns if c not in shared]
                report.line(f"  {name}: rows compared on {'all ' if not left_out else ''}{len(shared)} columns"
                            + (f"; left out, not in both versions: {', '.join(sorted(set(left_out)))} "
                               "(added in place after the last full rebuild; checked by check_curated.py)"
                               if left_out else ""))
                now, then = now.select(*shared), then.select(*shared)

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
