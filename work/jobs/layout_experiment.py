"""Small files against compacted files: one month of events in the experiment namespace, before and after maintenance (P-18).

Never touches the tables Adwoa queries: everything is written in lake.exp.
--build makes lake.exp.events_small_files_<dataset> from September 2026 of
the curated events (the same rows), the way the new storefront's early exports
arrived: one append per day (30 snapshots), each day split into many small
files (--fragments, default 100; the table's write.distribution-mode is
'none' so Spark keeps the pieces). It then copies a few of its data files
under new names, unreferenced, with a modified time 4 days back, so the
maintenance job's routine orphan clean-up (Iceberg's default age, 3 days)
has real leftovers to remove.

--measure LABEL asks the 7-day question (kloudkart/recent_days.py) of that
table RUNS times and records time, files chosen and skipped, size of the
files chosen, rows read and tasks (spark_metrics.timed_query), and writes the
answer as figures, so "before" and "after" compare by fingerprint.

The experiment: --build; --measure small-files; maintain_tables.py --dataset
experiment --keep-days 0 --retain-last 3; --measure compacted.

Run:
    docker compose exec spark spark-submit /home/jovyan/work/jobs/layout_experiment.py --dataset dev --build
Output is also saved to work/reports/layout_experiment_<build|label>_<dataset>.txt.
"""
import argparse
import hashlib
import os
import shutil
import statistics
import sys
import time
from datetime import timedelta

from kloudkart import config, figures, recent_days, spark_metrics, tables as tbl, times
from kloudkart.reports import Report, number
from kloudkart.session import get_spark

MONTH = "2026-09"  # the month copied; the 7-day question falls inside it
FRAGMENTS = 100
BACKDATED_COPIES, BACKDATED_DAYS = 3, 4
RUNS = 5
MIB = 2 ** 20


def experiment_table(dataset):
    return f"{tbl.EXPERIMENTS}.events_small_files_{dataset}"


def build(spark, report, tables, table, fragments):
    start, end = times.month_bounds(MONTH)
    source = spark.table(tables.events)
    month = times.in_range("event_ts", start, end)
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {tbl.EXPERIMENTS}")
    spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    spark.sql(f"CREATE TABLE {table} USING iceberg PARTITIONED BY (days(event_ts)) "
              f"TBLPROPERTIES ('write.distribution-mode' = 'none') AS SELECT * FROM {tables.events} WHERE false")
    day, started = start, time.monotonic()
    while day < end:
        source.filter(times.in_range("event_ts", day, day + timedelta(days=1))).repartition(fragments) \
            .writeTo(table).append()
        day += timedelta(days=1)
    report.line(f"Built {table} from {tables.events}, {MONTH}: one append per day, each in {fragments} pieces "
                f"({time.monotonic() - started:.0f} s)")
    number(report, "rows in the source month", source.filter(month).count())
    number(report, "rows in the experiment table", spark.table(table).count())
    sizes = [row["file_size_in_bytes"] for row in spark.sql(f"SELECT file_size_in_bytes FROM {table}.files").collect()]
    number(report, "data files", len(sizes))
    number(report, "snapshots", spark.sql(f"SELECT count(*) AS n FROM {table}.snapshots").first()["n"])
    report.line(f"  bytes {sum(sizes) / MIB:,.1f} MiB; file size median {statistics.median(sizes) / 1024:,.1f} KiB, "
                f"smallest {min(sizes) / 1024:,.1f} KiB, largest {max(sizes) / 1024:,.1f} KiB")
    data_folder = tbl.table_folder(spark, table) / "data"
    backdate = time.time() - BACKDATED_DAYS * 86400
    for n, path in enumerate(sorted(data_folder.rglob("*.parquet"))[:BACKDATED_COPIES]):
        copy = path.with_name(f"leftover-test-{n}.parquet")
        shutil.copy2(path, copy)
        os.utime(copy, (backdate, backdate))
        report.line(f"  unreferenced copy, modified {BACKDATED_DAYS} days ago: {copy}")


def measure(spark, report, tables, table, label, dataset):
    start, end = recent_days.period(7)
    sql = recent_days.events_sql(table, tables.products, start, end)
    files = spark.sql(f"SELECT count(*) AS n, sum(file_size_in_bytes) AS b FROM {table}.files").first()
    report.line(f"The 7-day question ({start} to before {end}) on {table}, '{label}': "
                f"table holds {files['n']:,} data files, {files['b'] / MIB:,.1f} MiB; {RUNS} runs")
    report.line(f"\n  {'run':<4} {'seconds':>8} {'tasks':>6} {'rows read':>12} {'files chosen':>13} "
                f"{'files skipped':>14} {'chosen MiB':>11}")
    seconds = []
    rows = []
    for run in range(1, RUNS + 1):
        rows, m = spark_metrics.timed_query(spark, sql, table)
        seconds.append(m["seconds"])
        if m["error"]:
            report.line(f"  {run:<4} {m['seconds']:>8.2f}  Spark UI metrics could not be read: {m['error']}")
        else:
            report.line(f"  {run:<4} {m['seconds']:>8.2f} {m['tasks']:>6,} {m['rows_read']:>12,} "
                        f"{m['files_chosen']:>13,} {m['files_skipped']:>14,} {m['chosen_bytes'] / MIB:>11,.1f}")
    report.line(f"  median of runs 2 to {RUNS}: {statistics.median(seconds[1:]):.2f} s")
    path = config.REPORTS_DIR / f"figures_layout_experiment_{label}_{dataset}.csv"
    figures.write(path, recent_days.answer_figures("events", rows))
    report.line(f"\nAnswer fingerprint (SHA-256): {hashlib.sha256(path.read_bytes()).hexdigest()}")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=sorted(config.DATASETS), required=True, help="the curated events to copy")
    parser.add_argument("--build", action="store_true")
    parser.add_argument("--measure", metavar="LABEL", help="e.g. small-files, then compacted")
    parser.add_argument("--fragments", type=int, default=FRAGMENTS)
    args = parser.parse_args()
    if args.build == bool(args.measure):
        sys.exit("Give exactly one of --build or --measure LABEL.")
    real = {name for d in config.DATASETS for name in (tbl.for_dataset(d).curated, tbl.for_dataset(d).ops)}
    if tbl.EXPERIMENTS in real:
        sys.exit(f"Refusing to run: {tbl.EXPERIMENTS} is a dev or history namespace.")

    spark = get_spark("layout_experiment")
    tables = tbl.for_dataset(args.dataset)
    table = experiment_table(args.dataset)
    with Report(f"layout_experiment_{'build' if args.build else args.measure}", args.dataset, spark.version) as report:
        if args.build:
            build(spark, report, tables, table, args.fragments)
        else:
            if tbl.missing(spark, table):
                spark.stop()
                sys.exit(f"Not found: {table}. Build it first with --build.")
            measure(spark, report, tables, table, args.measure, args.dataset)
    spark.stop()


if __name__ == "__main__":
    main()
