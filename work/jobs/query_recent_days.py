"""Time Adwoa's recent-days question on the curated tables and record what Spark read to answer it (layout baseline).

Mid-lab requirement M1: most of Adwoa's questions now look at the last 90
days, by day and by category. This job asks that question (defined once in
kloudkart/recent_days.py) of the curated tables as they are now, times it, and
records from Spark's own UI what the scans really read: the data files Iceberg
chose and skipped with their total size, and the rows the tasks read. Run
before and after a layout change, it gives the before-and-after rows, and its
answer is written as figures so the two runs can be compared by fingerprint
(same answer, different cost). --days changes the period (default 90), e.g. 7
to see where a finer partition pays off. For a fair comparison of two layouts
on the same machine at the same time, use jobs/compare_layouts.py.

Each query runs three times. The first is the least warm, but not a cold
start: the operating system may still hold files in memory from earlier runs.
Times cover the query only, never Spark's start-up. Read only.

Run:
    docker compose exec spark spark-submit /home/jovyan/work/jobs/query_recent_days.py --dataset history --label month-partitions
Outputs: work/reports/query_recent_days_<label>_<days>d_<dataset>.txt and figures_recent_days_<label>_<days>d_<dataset>.csv
"""
import argparse
import hashlib
import sys

from kloudkart import config, figures, recent_days, spark_metrics, tables as tbl
from kloudkart.reports import Report
from kloudkart.session import get_spark

RUNS = 3
MIB = 2 ** 20


def measure_line(run, m):
    """One run's line of the report, in the columns of the header printed by run_query."""
    if m["error"]:
        return f"  {run:<4} {m['seconds']:>8.1f}  Spark UI metrics could not be read: {m['error']}"
    return (f"  {run:<4} {m['seconds']:>8.1f} {m['tasks']:>6,} {m['rows_read']:>14,}"
            f" {m['files_chosen']:>13,} {m['files_skipped']:>14,}"
            f" {m['chosen_bytes'] / MIB:>11,.1f} {m['shuffle_bytes'] / MIB:>12,.1f} {m['spill_bytes'] / MIB:>10,.1f}")


def run_query(spark, report, name, table, sql):
    """Run the query RUNS times; print time and what Spark read from table each time; return the last result's rows."""
    report.line(f"\n== {name}")
    report.line(f"  {'run':<4} {'seconds':>8} {'tasks':>6} {'rows read':>14} {'files chosen':>13} {'files skipped':>14}"
                f" {'chosen MiB':>11} {'shuffle MiB':>12} {'spill MiB':>10}")
    rows = []
    for run in range(1, RUNS + 1):
        rows, measures = spark_metrics.timed_query(spark, sql, table)
        report.line(measure_line(run, measures))
    report.line(f"  result: {len(rows):,} rows (day x category)")
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=sorted(config.DATASETS), required=True)
    parser.add_argument("--label", required=True, help="names the layout measured, e.g. month-partitions")
    parser.add_argument("--days", type=int, default=recent_days.DEFAULT_DAYS,
                        help=f"the period, in days (default {recent_days.DEFAULT_DAYS})")
    args = parser.parse_args()

    spark = get_spark("query_recent_days")
    tables = tbl.for_dataset(args.dataset)
    absent = tbl.missing(spark, tables.events, tables.order_lines, tables.products)
    if absent:
        spark.stop()
        sys.exit(f"Not found: {', '.join(absent)}. Build the tables first: work/jobs/rebuild_all.py --dataset {args.dataset}")
    start, end = recent_days.period(args.days)
    with Report(f"query_recent_days_{args.label}_{args.days}d", args.dataset, spark.version) as report:
        report.line(f"Adwoa's question on {tables.curated}, layout '{args.label}': the {args.days} days "
                    f"from {start} to before {end} (UTC), by day and category; {RUNS} runs each")
        for table in (tables.events, tables.order_lines):
            report.line(f"\nData files of {table} now, by partition spec:")
            for row in tbl.files_by_spec(spark, table):
                report.line(f"  spec {row['spec_id']}: {row['files']:,} files, {row['bytes'] / MIB:,.1f} MiB, "
                            f"{row['records']:,} rows")
        answer = []
        for name, table, sql in (
                ("events", tables.events, recent_days.events_sql(tables.events, tables.products, start, end)),
                ("order_lines", tables.order_lines,
                 recent_days.order_lines_sql(tables.order_lines, tables.products, start, end))):
            answer += recent_days.answer_figures(name, run_query(spark, report, name, table, sql))
        path = config.REPORTS_DIR / f"figures_recent_days_{args.label}_{args.days}d_{args.dataset}.csv"
        written = figures.write(path, answer)
        fingerprint = hashlib.sha256(path.read_bytes()).hexdigest()
        report.line(f"\nAnswer: {written:,} figures written to {path}")
        report.line(f"Answer fingerprint (SHA-256): {fingerprint}  (equal before and after a layout change = same answer)")
    spark.stop()


if __name__ == "__main__":
    main()
