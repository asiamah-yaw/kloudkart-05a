"""Change the curated events table from month to day partitions in place, without rewriting any data (mid-lab M1, DR-36).

Adwoa's questions now look at recent days, by day and category. A full
rebuild would rewrite two years of history to change the layout; this job
changes it in place instead. Iceberg records a new partition spec in the
table's metadata: no data file is read or rewritten and no snapshot is made,
so readers see the same rows. New writes (a month reprocess, the next full
rebuild) use the day layout; existing files keep their month layout until a
write replaces them, and Iceberg plans queries over both.

For each table in tables.EARLIER_PARTITIONS it:
  - prints the layout, the current snapshot and the files by layout, before;
  - changes the layout if it is still the earlier one, does nothing if it is
    already the new one, and stops without changing anything if it is neither;
  - prints the same three things after, and checks: layout is the new one,
    snapshot unchanged, files unchanged (nothing rewritten).
It refuses to start while another pipeline job is running (one writer at a
time, DR-29). Running it twice is safe.

Run (dev first):
    docker compose exec spark spark-submit /home/jovyan/work/jobs/evolve_layout.py --dataset dev
Output is also saved to work/reports/evolve_layout_<dataset>.txt.
"""
import argparse
import sys
from pathlib import Path

from kloudkart import config, guards, tables as tbl
from kloudkart.checklist import Checklist
from kloudkart.reports import Report
from kloudkart.session import get_spark

THIS_JOB = guards.JOBS_DIR + Path(__file__).name


def others_running():
    """Pipeline jobs running now, apart from this one."""
    return [job for job in guards.running_jobs() if not job.startswith(THIS_JOB)]


def state(spark, table):
    """(layout, current snapshot, [(spec_id, files, records)]) of a table now."""
    files = [(row["spec_id"], row["files"], row["records"]) for row in tbl.files_by_spec(spark, table)]
    return tbl.partition_spec(spark, table), tbl.current_snapshot_id(spark, table), files


def show(report, when, table_state):
    layout, snapshot, files = table_state
    report.line(f"  {when}: layout {layout}; current snapshot {snapshot}")
    for spec_id, count, records in files:
        report.line(f"    spec {spec_id}: {count:,} files, {records:,} rows")


def evolve(spark, report, checks, table, earlier, new):
    """Change one table's layout from earlier to new in place; record what was checked."""
    report.line(f"\n== {table}: {earlier} -> {new}")
    before = state(spark, table)
    show(report, "before", before)
    if before[0] == [new]:
        checks.result(True, f"{table} is already partitioned by {new}: nothing changed")
        return
    if before[0] != [earlier]:
        checks.result(False, f"{table} layout is {before[0]}, neither ['{earlier}'] nor ['{new}']: nothing changed")
        return
    tbl.replace_partition_field(spark, table, earlier, new)
    after = state(spark, table)
    show(report, "after", after)
    checks.result(after[0] == [new], f"{table} layout is now {after[0]} (expected ['{new}'])")
    checks.result(after[1] == before[1], f"{table} current snapshot unchanged: {after[1]} (no data written)")
    checks.result(after[2] == before[2], f"{table} files unchanged: {after[2]} (nothing rewritten)")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=sorted(config.DATASETS), required=True)
    args = parser.parse_args()

    busy = others_running()
    if busy:
        sys.exit("Another pipeline job is running; wait for it to finish:\n  " + "\n  ".join(busy))
    spark = get_spark("evolve_layout")
    tables = tbl.for_dataset(args.dataset)
    names = {name: getattr(tables, name) for name in tbl.EARLIER_PARTITIONS}
    absent = tbl.missing(spark, *names.values())
    if absent:
        spark.stop()
        sys.exit(f"Not found: {', '.join(absent)}. Build the tables first: work/jobs/rebuild_all.py --dataset {args.dataset}")
    with Report("evolve_layout", args.dataset, spark.version) as report:
        report.line(f"Layout change in place on {tables.curated} (DR-36): no data rewritten")
        checks = Checklist(report)
        for name, table in names.items():
            evolve(spark, report, checks, table, tbl.EARLIER_PARTITIONS[name], tbl.PARTITIONS[name])
        report.line("\nNew writes use the new layout. Existing files keep their earlier layout until a month "
                    "reprocess or a full rebuild replaces them.")
        checks.summary()
    spark.stop()
    sys.exit(checks.exit_code)


if __name__ == "__main__":
    main()
