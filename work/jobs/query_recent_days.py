"""Time Adwoa's recent-days question on the curated tables and record what Spark read to answer it (layout baseline).

Mid-lab requirement M1: most of Adwoa's questions now look at the last 90
days, by day and by category. This job asks that question of the curated
tables as they are now, times it, and records from Spark's own UI what the
scans really read: the data files Iceberg chose and skipped with their total
size, and the rows the tasks read. Run before and after a layout change, it
gives the before-and-after rows, and its answer is written as figures so the
two runs can be compared by fingerprint (same answer, different cost).
--days changes the period (default 90), e.g. 7 to see where a finer
partition pays off. Spark's per-task "bytes read" is not used: for these
Iceberg scans it stayed at or near 0 (E-047), so the files' size as Iceberg
chose them stands in for bytes scanned.

The question, for the last --days days before the end of the history (UTC):
  - events: views, cart adds and purchases, per day and category;
  - order lines: lines and primary revenue (delivered + pending, net of
    discount: quantity x unit_price_ghs - discount_ghs), per day and category.
Each query runs three times. The first is the least warm, but not a cold
start: the operating system may still hold files in memory from earlier runs.
Read only. Column expressions are built inside functions (Spark needs a session).

Run:
    docker compose exec spark spark-submit /home/jovyan/work/jobs/query_recent_days.py --dataset history --label month-partitions
Outputs: work/reports/query_recent_days_<label>_<days>d_<dataset>.txt and figures_recent_days_<label>_<days>d_<dataset>.csv
"""
import argparse
import hashlib
import sys
import time
from datetime import timedelta

from kloudkart import config, figures, rules, spark_metrics, tables as tbl, times
from kloudkart.reports import Report
from kloudkart.session import get_spark

RECENT_DAYS = 90  # Adwoa's mid-lab request (M1)
RUNS = 3
MIB = 2 ** 20
# Iceberg's own scan counts, by the names the Spark UI shows them (as read on this setup, E-047).
CHOSEN, SKIPPED, CHOSEN_BYTES = "number of result data files", "number of skipped data files", "total data file size (bytes)"


def period(days):
    """(first moment, end) of the last days of the history, as text Spark reads as UTC."""
    end = times.parse(rules.WINDOW_END)
    return (end - timedelta(days=days)).strftime(times.PYTHON_FORMAT), end.strftime(times.PYTHON_FORMAT)


def number(text):
    return int(str(text).replace(",", ""))


def events_sql(tables, start, end):
    counts = ", ".join(f"count_if(e.event_type = '{kind}') AS {name}" for name, kind in rules.PROMOTION_EVENTS.items())
    return (f"SELECT to_date(e.event_ts) AS day, p.category, {counts} "
            f"FROM {tables.events} e JOIN {tables.products} p ON e.product_id = p.product_id "
            f"WHERE e.event_ts >= TIMESTAMP '{start}' AND e.event_ts < TIMESTAMP '{end}' GROUP BY 1, 2")


def order_lines_sql(tables, start, end):
    primary = ", ".join(f"'{s}'" for s in rules.PRIMARY_STATUSES)
    return (f"SELECT to_date(o.order_ts) AS day, p.category, count(*) AS lines, "
            f"CAST(sum(CASE WHEN o.status IN ({primary}) THEN o.quantity * o.unit_price_ghs - o.discount_ghs END) "
            f"AS DECIMAL(18,2)) AS revenue_primary_ghs "
            f"FROM {tables.order_lines} o JOIN {tables.products} p ON o.product_id = p.product_id "
            f"WHERE o.order_ts >= TIMESTAMP '{start}' AND o.order_ts < TIMESTAMP '{end}' GROUP BY 1, 2")


def table_files(spark, table):
    """Data files and bytes of a table now, by partition spec (after partition evolution, old files keep the old spec)."""
    return spark.sql(f"SELECT spec_id, count(*) AS files, sum(file_size_in_bytes) AS bytes, "
                     f"sum(record_count) AS records FROM {table}.files GROUP BY spec_id ORDER BY spec_id").collect()


def run_query(spark, report, name, table, sql):
    """Run the query RUNS times; print time and what Spark read from table each time; return the last result's rows."""
    report.line(f"\n== {name}")
    report.line(f"  {'run':<4} {'seconds':>8} {'tasks':>6} {'rows read':>14} {'files chosen':>13} {'files skipped':>14}"
                f" {'chosen MiB':>11} {'shuffle MiB':>12} {'spill MiB':>10}")
    rows = []
    for run in range(1, RUNS + 1):
        group = f"{name}-{run}-{time.time_ns()}"
        spark.sparkContext.setJobGroup(group, f"{name} run {run}")
        started = time.monotonic()
        rows = spark.sql(sql).collect()
        seconds = time.monotonic() - started
        try:
            stages = spark_metrics.stage_totals(spark, group)
            scan = next(m for node, m in spark_metrics.scan_metrics(spark, group) if node.endswith(table))
            report.line(f"  {run:<4} {seconds:>8.1f} {stages['numTasks']:>6,} {stages['inputRecords']:>14,}"
                        f" {number(scan[CHOSEN]):>13,} {number(scan[SKIPPED]):>14,}"
                        f" {number(scan[CHOSEN_BYTES]) / MIB:>11,.1f} {stages['shuffleReadBytes'] / MIB:>12,.1f}"
                        f" {(stages['memoryBytesSpilled'] + stages['diskBytesSpilled']) / MIB:>10,.1f}")
        except Exception as error:  # the timing stands; say plainly what is missing
            report.line(f"  {run:<4} {seconds:>8.1f}  Spark UI metrics could not be read: {type(error).__name__}: {error}")
    report.line(f"  result: {len(rows):,} rows (day x category)")
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=sorted(config.DATASETS), required=True)
    parser.add_argument("--label", required=True, help="names the layout measured, e.g. month-partitions")
    parser.add_argument("--days", type=int, default=RECENT_DAYS, help=f"the period, in days (default {RECENT_DAYS})")
    args = parser.parse_args()

    spark = get_spark("query_recent_days")
    tables = tbl.for_dataset(args.dataset)
    absent = tbl.missing(spark, tables.events, tables.order_lines, tables.products)
    if absent:
        spark.stop()
        sys.exit(f"Not found: {', '.join(absent)}. Build the tables first: work/jobs/rebuild_all.py --dataset {args.dataset}")
    start, end = period(args.days)
    with Report(f"query_recent_days_{args.label}_{args.days}d", args.dataset, spark.version) as report:
        report.line(f"Adwoa's question on {tables.curated}, layout '{args.label}': the {args.days} days "
                    f"from {start} to before {end} (UTC), by day and category; {RUNS} runs each")
        for table in (tables.events, tables.order_lines):
            report.line(f"\nData files of {table} now, by partition spec:")
            for row in table_files(spark, table):
                report.line(f"  spec {row['spec_id']}: {row['files']:,} files, {row['bytes'] / MIB:,.1f} MiB, "
                            f"{row['records']:,} rows")
        answer = []
        for name, table, sql in (("events", tables.events, events_sql(tables, start, end)),
                                 ("order_lines", tables.order_lines, order_lines_sql(tables, start, end))):
            for row in run_query(spark, report, name, table, sql):
                values = row.asDict()
                key = f"{values.pop('day')}|{values.pop('category')}"
                answer += [(f"recent_{name}", key, measure, value) for measure, value in values.items()]
        path = config.REPORTS_DIR / f"figures_recent_days_{args.label}_{args.days}d_{args.dataset}.csv"
        written = figures.write(path, answer)
        fingerprint = hashlib.sha256(path.read_bytes()).hexdigest()
        report.line(f"\nAnswer: {written:,} figures written to {path}")
        report.line(f"Answer fingerprint (SHA-256): {fingerprint}  (equal before and after a layout change = same answer)")
    spark.stop()


if __name__ == "__main__":
    main()
