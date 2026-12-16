"""Prove a curated table now holds exactly the rows of a tagged version of it, on every column; exit 1 if not (DR-37).

Used to show two write paths agree: tag the table as one path left it
(--tag-now), let the other path rewrite it (a full rebuild), then compare.
After M2, the order lines with Finance's reasons added in place
(jobs/add_correction_reason.py) must equal the order lines the full rebuild
writes, reasons included.

The comparison: the same columns in both versions (any column in only one is
named and fails the check); every row now was in the tagged version and every
row then is there now, counted with duplicates; and the row counts. Read
only, apart from creating the tag with --tag-now (kept until dropped).

Run:
    docker compose exec spark spark-submit /home/jovyan/work/checks/check_same_as_tag.py --dataset dev --table order_lines --tag m2_before_rebuild --tag-now
    (then the rebuild, then the same command without --tag-now)
Output is also saved to work/reports/check_same_as_tag_<table>_<dataset>.txt.
"""
import argparse
import sys

from kloudkart import config, tables as tbl
from kloudkart.checklist import Checklist
from kloudkart.reports import Report
from kloudkart.session import get_spark

TABLES = ("events", "order_lines")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=sorted(config.DATASETS), required=True)
    parser.add_argument("--table", choices=TABLES, required=True)
    parser.add_argument("--tag", required=True, help="the tag naming the version to compare with")
    parser.add_argument("--tag-now", action="store_true", help="tag the table's current snapshot and stop")
    args = parser.parse_args()

    spark = get_spark("check_same_as_tag")
    table = getattr(tbl.for_dataset(args.dataset), args.table)
    absent = tbl.missing(spark, table)
    if absent:
        spark.stop()
        sys.exit(f"Not found: {table}. Build the tables first: work/jobs/rebuild_all.py --dataset {args.dataset}")
    with Report(f"check_same_as_tag_{args.table}", args.dataset, spark.version) as report:
        checks = Checklist(report)
        if args.tag_now:
            current = tbl.current_snapshot_id(spark, table)
            tbl.create_tag(spark, table, args.tag, current)
            tagged, max_age = tbl.tag_snapshot(spark, table, args.tag)
            report.line(f"Tag {args.tag} on {table}: snapshot {tagged} (current {current}), "
                        f"kept {'forever' if max_age is None else f'{max_age} ms'}")
            checks.result(tagged == current, f"tag {args.tag} names the current snapshot")
        else:
            tagged, _ = tbl.tag_snapshot(spark, table, args.tag)
            if tagged is None:
                spark.stop()
                sys.exit(f"Tag {args.tag} not found on {table}: create it first with --tag-now.")
            now = spark.table(table)
            then = spark.sql(f"SELECT * FROM {table} VERSION AS OF '{args.tag}'")
            report.line(f"{table} now (snapshot {tbl.current_snapshot_id(spark, table)}) against tag {args.tag} "
                        f"(snapshot {tagged}), on every column\n")
            only_now = [c for c in now.columns if c not in then.columns]
            only_then = [c for c in then.columns if c not in now.columns]
            checks.result(not only_now and not only_then,
                          f"the same {len(now.columns)} columns (only now: {only_now or 'none'}; "
                          f"only in the tag: {only_then or 'none'})")
            if not only_now and not only_then:
                then = then.select(*now.columns)
                rows_now, rows_then = now.count(), then.count()
                extra, missing = now.exceptAll(then).count(), then.exceptAll(now).count()
                checks.result(rows_now == rows_then, f"the same number of rows ({rows_now:,} now, {rows_then:,} then)")
                checks.result(extra == 0 and missing == 0,
                              f"the same rows on every column (only now: {extra:,}; only in the tag: {missing:,})")
        report.line("")
        checks.summary()
    spark.stop()
    sys.exit(checks.exit_code)


if __name__ == "__main__":
    main()
