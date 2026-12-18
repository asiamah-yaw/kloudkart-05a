"""Reprocess one month on its own: that month of the curated events and order lines, rebuilt from the raw exports (DR-30).

The same cleaning functions as the full rebuild, on only the raw files that can
hold the month's rows, then one atomic overwrite of that month's rows in each
table, replaced by time range: for events that is the month's day partitions
(DR-36) or, for a month still in the older layout, its month partition; for
order lines its month partition. Every other month is untouched.

What is read, and why:
  - clickstream: old-storefront folders for the month and the next month, and
    new-storefront folders from the month's first day to 7 days after its last
    (events arrive at most 7 days late and never early, lead 11). Every raw
    file is still checked against the contracts first;
  - every order export (25 files, small): a month's lines can sit in a later
    export, and the newest copy of a line must win (DR-18). Only the lines
    recorded within a day of the month are cleaned: every extra copy of a
    line has the same recorded time as the copy kept (220,811 of 220,811,
    E-057), so a line's copies are kept or left out together, and the app
    correction moves a line back exactly one hour (DR-20), inside the margin;
  - the curated purchase events from a day before the month to a day after it,
    for the app time correction (DR-20 moves an order at most 62 minutes);
  - Finance's corrections, applied to the month's lines in the same write,
    each corrected line with Finance's reason (DR-37); a correction without a
    reason stops the run.

Each is computed once: the raw events read and the de-duplicated events and
order lines are kept once computed (localCheckpoint; reuse=True in the
cleaning functions), so the write, the counts and the comparison of rejected
rows read the same result instead of Spark recomputing it from the raw files
for each (E-054).

Not rewritten: the rejected-rows table and ops.reconciliation, which belong to
the full rebuild. The month's rejected rows are counted by reason and compared
with the rejected table. check_month_equals_rebuild.py then proves the month
equals what the full rebuild wrote. The curated tables must exist: the full
rebuild comes first, and order_lines must have its reason column (written by
the rebuild, or added in place by jobs/add_correction_reason.py).
It refuses to start while another pipeline job is running (one writer at
a time, DR-29).

Run:
    docker compose exec spark spark-submit /home/jovyan/work/jobs/reprocess_month.py --dataset dev --month 2026-02
Output is also saved to work/reports/reprocess_month_<month>_<dataset>.txt.
"""
import time

PROCESS_STARTED = time.monotonic()  # before Spark starts, so the total includes start-up

import argparse  # noqa: E402  (after the clock starts, on purpose)
import sys  # noqa: E402
from datetime import date, timedelta  # noqa: E402
from functools import reduce  # noqa: E402

from pyspark.sql import functions as F  # noqa: E402

from kloudkart import (  # noqa: E402
    clean_events, clean_orders, config, corrections, guards, raw, rules, spark_metrics, tables as tbl, times,
)
from kloudkart.reports import Report, number  # noqa: E402
from kloudkart.runlog import Run, ensure_tables  # noqa: E402
from kloudkart.session import get_spark  # noqa: E402

TARGET_SECONDS = 180  # the brief: one month reprocessed in under 3 minutes


def folders_for(start, end):
    """The keep function for raw.read_clickstream: the folders that can hold the month's events."""
    old_folders = {f"year={d.year}/month={d.month:02d}" for d in (start, end)}
    first_day, after_last = start.date(), (end + timedelta(days=rules.MONTH_LATE_DAYS)).date()

    def keep(folder):
        if folder in old_folders:
            return True
        if folder.startswith("ingest_date="):
            return first_day <= date.fromisoformat(folder.split("=", 1)[1]) < after_last
        return False
    return keep


def rejected_in_month(rejected, time_field, start, end):
    """{reason: rows} of rejected rows whose own time (inside row_json) is in the month."""
    own_time = F.get_json_object("row_json", f"$.{time_field}").cast("timestamp")
    return {r["reason"]: r["count"]
            for r in rejected.filter(times.in_range(own_time, start, end)).groupBy("reason").count().collect()}


def compare_rejected(report, label, computed, recorded):
    """Print the month's rejected rows by reason, as computed now and as the full rebuild recorded them."""
    report.line(f"  {label}: rejected rows in the month, by reason (computed now / in the rejected table)")
    for reason in sorted(set(computed) | set(recorded)):
        report.line(f"    {reason:<30} {computed.get(reason, 0):>12,} / {recorded.get(reason, 0):>12,}")
    report.line(f"    {'same' if computed == recorded else 'DIFFERENT'}")
    return computed == recorded


def reprocess_events(report, spark, root, tables, run, start, end):
    """The month's events: read, cleaned with the rebuild's functions, written over the month's rows."""
    clicks = raw.read_clickstream(spark, root, keep=folders_for(start, end))
    parts = [convert(clicks[name]) for name, convert in (("CLICKSTREAM_OLD", clean_events.from_old),
                                                         ("CLICKSTREAM_NEW", clean_events.from_new))
             if name in clicks]
    events_in = reduce(lambda a, b: a.unionByName(b), parts).localCheckpoint()
    curated, rejected = clean_events.clean_rows(events_in, run.run_id, reuse=True)
    curated.filter(times.in_range("event_ts", start, end)).writeTo(tables.events).overwrite(
        times.in_range("event_ts", start, end))
    number(report, f"events: raw rows read from the folders that can hold the month ({', '.join(sorted(clicks))})",
           events_in.count())
    number(report, f"events: rows written over the month in {tables.events}",
           spark.table(tables.events).filter(times.in_range("event_ts", start, end)).count())
    recorded = rejected_in_month(spark.table(tables.rejected).filter(F.col("source") == clean_events.SOURCE),
                                 "event_ts", start, end)
    return compare_rejected(report, "events", rejected_in_month(rejected, "event_ts", start, end), recorded)


def reprocess_order_lines(report, spark, root, tables, run, start, end):
    """The month's order lines: read, cleaned, corrected with Finance's amounts and reasons, written over the month's rows."""
    orders = raw.read_orders(spark, root)
    day = timedelta(days=1)
    nearby_events = spark.table(tables.events).filter(times.in_range("event_ts", start - day, end + day))
    near = times.in_range(F.col("order_ts").cast("timestamp"), start - day, end + day)  # recorded time, E-057
    v1, v2 = orders["ORDERS_V1"].filter(near), orders["ORDERS_V2"].filter(near)
    curated, rejected = clean_orders.clean(v1, v2, nearby_events, run.run_id, reuse=True)
    month_lines = curated.filter(times.in_range("order_ts", start, end))
    finance = raw.strict(raw.read_corrections(spark, root), corrections.SOURCE_FILE)
    applicable, _ = corrections.prepare(finance, month_lines, run.run_id)
    corrections.require_reasons(applicable)
    corrections.applied(month_lines, applicable).writeTo(tables.order_lines).overwrite(
        times.in_range("order_ts", start, end))
    number(report, "order lines: raw rows read (every export)",
           orders["ORDERS_V1"].count() + orders["ORDERS_V2"].count())
    number(report, "order lines: raw rows recorded within a day of the month, cleaned", v1.count() + v2.count())
    number(report, f"order lines: rows written over the month in {tables.order_lines}",
           spark.table(tables.order_lines).filter(times.in_range("order_ts", start, end)).count())
    number(report, "order lines: Finance's corrections applied in the month", applicable.count())
    number(report, "order lines: lines of the month carrying Finance's reason (DR-37)",
           spark.table(tables.order_lines).filter(times.in_range("order_ts", start, end)
                                                  & F.col(corrections.REASON).isNotNull()).count())
    # Rejected order lines carry their recorded time; compare on that, as the rejected table does.
    recorded = rejected_in_month(spark.table(tables.rejected).filter(F.col("source") == clean_orders.SOURCE),
                                 "order_ts_recorded", start, end)
    return compare_rejected(report, "order lines", rejected_in_month(rejected, "order_ts_recorded", start, end),
                            recorded)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=sorted(config.DATASETS), required=True)
    parser.add_argument("--month", required=True, help="the month to reprocess, as YYYY-MM")
    args = parser.parse_args()

    busy = guards.others_running(__file__)
    if busy:
        sys.exit("Another pipeline job is running; wait for it to finish:\n  " + "\n  ".join(busy))
    start, end = times.month_bounds(args.month)
    if start < times.parse(rules.WINDOW_START) or end > times.parse(rules.WINDOW_END):
        sys.exit(f"{args.month} is outside the two years ({rules.WINDOW_START[:7]} to before {rules.WINDOW_END[:7]}).")
    root = config.dataset_root(args.dataset)
    spark = get_spark("reprocess_month")
    tables = tbl.for_dataset(args.dataset)
    absent = tbl.missing(spark, tables.events, tables.order_lines, tables.rejected, tables.run_log)
    if absent:
        spark.stop()
        sys.exit(f"Not found: {', '.join(absent)}. Build the tables first: "
                 f"work/jobs/rebuild_all.py --dataset {args.dataset}")
    if corrections.REASON not in spark.table(tables.order_lines).columns:
        spark.stop()
        sys.exit(f"{tables.order_lines} has no {corrections.REASON} column yet. Add it first: "
                 f"work/jobs/add_correction_reason.py --dataset {args.dataset}")
    ensure_tables(spark, tables)
    run = Run(spark, tables, "reprocess", args.dataset, " ".join(sys.argv[1:]))

    with Report(f"reprocess_month_{args.month}", args.dataset, spark.version) as report:
        report.line(f"Reprocess of {args.month} ({start:%Y-%m-%d} to before {end:%Y-%m-%d}, UTC) "
                    f"from {root} into {tables.curated} (run {run.run_id})")
        report.line(f"Settings: {spark_metrics.settings_text(spark)}")
        run.start()
        try:
            same = []
            for name, stage in (("events", reprocess_events), ("order lines", reprocess_order_lines)):
                report.line(f"\n== Stage: {name}")
                stage_started = time.monotonic()
                same.append(stage(report, spark, root, tables, run, start, end))
                report.line(f"  ({name} took {time.monotonic() - stage_started:.0f} s)")
            run.succeed()
        except Exception as error:
            run.fail(error)
            raise
        total = time.monotonic() - PROCESS_STARTED
        report.line(f"\nRun {run.run_id} succeeded. Total including Spark start-up: {total:.0f} s "
                    f"(target under {TARGET_SECONDS} s: {'met' if total < TARGET_SECONDS else 'NOT met'})")
        report.line(f"Rejected rows of the month match the rejected table: {'yes' if all(same) else 'NO'}")
        spark_metrics.report_stages(report, spark)
    spark.stop()
    sys.exit(0 if all(same) else 1)


if __name__ == "__main__":
    main()
