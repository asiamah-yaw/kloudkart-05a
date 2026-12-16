"""Compare the month and day layouts of events fairly: the same question on both, taking turns, in one Spark session (M1, DR-36).

A run at one time against a run at another mixes the layout change with a
change in the machine (E-048). Here the table as it was before the layout
change is kept under a tag (Iceberg keeps a tag's snapshot until the tag is
dropped), and Adwoa's recent-days question (kloudkart/recent_days.py) is asked
of the tagged version ("month") and of the table now ("day") in alternating
order: month, day, then day, month, and so on, so neither layout always runs
second on a warmer machine. The first pair is a warm-up and is left out of
the summary. Order lines are asked the same question on the table now in both
halves of every pair: their layout did not change, so any difference between
the halves measures the machine's noise.

Reported for each period:
  - files chosen, files skipped, size of the files chosen and rows read, from
    Iceberg's and Spark's own counts (the main evidence: these do not move
    with machine load);
  - seconds of each query (the query only, never Spark's start-up): median and
    range per layout, and the day-minus-month difference within each pair;
  - the answer's fingerprint in every run: both layouts must give the same
    answer every time.
The header records the settings both layouts ran with, the tagged snapshot,
and the table's files now. While the table holds month files and day files,
the "day" side is a mixed layout, and the report says so.

The first run on a dataset creates the tag: pass --snapshot with the events
snapshot that was current when the layout was changed (it is printed in
work/reports/evolve_layout_<dataset>.txt). The tagged version must hold month
files only, or the job stops. Later runs find the tag by name. Apart from
creating the tag, the job only reads.

Run (dev first):
    docker compose exec spark spark-submit /home/jovyan/work/jobs/compare_layouts.py --dataset dev --snapshot <id>
Output is also saved to work/reports/compare_layouts_<dataset>.txt.
"""
import argparse
import hashlib
import os
import statistics
import sys
import tempfile

from kloudkart import config, figures, recent_days, spark_metrics, tables as tbl
from kloudkart.checklist import Checklist
from kloudkart.reports import Report
from kloudkart.session import get_spark

TAG = "pre_m1_month_layout"
MONTH_SPEC = 0  # the spec id of the month layout (DR-27), the table's first
PAIRS = 6  # measured pairs, after one warm-up pair
MIB = 2 ** 20
SETTINGS = ("spark.sql.shuffle.partitions", "spark.sql.adaptive.enabled",
            "spark.sql.adaptive.coalescePartitions.enabled", "spark.sql.files.maxPartitionBytes",
            "spark.sql.files.openCostInBytes")


def setting(spark, key):
    """A Spark setting's value now, or 'not set'. No default is passed to conf.get: Spark checks a default against the setting's type."""
    try:
        return spark.conf.get(key)
    except Exception:
        return "not set"


def fingerprint(answer):
    """SHA-256 of the answer written as a figures file, the same bytes query_recent_days writes."""
    handle, path = tempfile.mkstemp(suffix=".csv")
    os.close(handle)
    try:
        figures.write(path, answer)
        with open(path, "rb") as written:
            return hashlib.sha256(written.read()).hexdigest()
    finally:
        os.remove(path)


def ensure_tag(spark, report, checks, table, snapshot):
    """Create the tag from --snapshot if it is missing; check it names a month-only version kept forever."""
    tagged, _ = tbl.tag_snapshot(spark, table, TAG)
    if tagged is None:
        if snapshot is None:
            sys.exit(f"Tag {TAG} not found on {table}. Pass --snapshot with the events snapshot printed in "
                     f"work/reports/evolve_layout_<dataset>.txt.")
        tbl.create_tag(spark, table, TAG, snapshot)
        report.line(f"Tag {TAG} created on {table} at snapshot {snapshot}")
    elif snapshot is not None and snapshot != tagged:
        sys.exit(f"Tag {TAG} already names snapshot {tagged}, not {snapshot}. Nothing changed.")
    tagged, max_age = tbl.tag_snapshot(spark, table, TAG)
    files = tbl.files_by_spec(spark, table, as_of=TAG)
    report.line(f"Tag {TAG}: snapshot {tagged}, kept {'forever' if max_age is None else f'{max_age} ms'}")
    for row in files:
        report.line(f"  at the tag, spec {row['spec_id']}: {row['files']:,} files, {row['bytes'] / MIB:,.1f} MiB, "
                    f"{row['records']:,} rows")
    checks.result(max_age is None, f"tag {TAG} is kept until dropped (no expiry)")
    checks.result([row["spec_id"] for row in files] == [MONTH_SPEC], "the tagged version holds month files only")


def run_side(spark, tables, side, start, end):
    """One half of a pair: events from the side's version, order lines from the table now. Returns measures and answer fingerprint."""
    events = f"{tables.events} VERSION AS OF '{TAG}'" if side == "month" else tables.events
    event_rows, event_m = spark_metrics.timed_query(
        spark, recent_days.events_sql(events, tables.products, start, end), tables.events)
    line_rows, line_m = spark_metrics.timed_query(
        spark, recent_days.order_lines_sql(tables.order_lines, tables.products, start, end), tables.order_lines)
    answer = recent_days.answer_figures("events", event_rows) + recent_days.answer_figures("order_lines", line_rows)
    return {"side": side, "events": event_m, "control": line_m, "fingerprint": fingerprint(answer)}


def spread(values):
    """'median (min to max)' of seconds."""
    return f"{statistics.median(values):.2f} s ({min(values):.2f} to {max(values):.2f})"


def compare(spark, report, checks, tables, days, pairs):
    start, end = recent_days.period(days)
    report.line(f"\n== {days} days: {start} to before {end} (UTC); 1 warm-up pair + {pairs} measured pairs")
    report.line(f"  {'pair':<5} {'side':<6} {'events s':>9} {'files':>6} {'skipped':>8} {'MiB':>8} {'rows read':>12}"
                f" {'tasks':>6} {'control s':>10}  answer")
    runs = []
    for pair in range(pairs + 1):
        order = ("month", "day") if pair % 2 == 0 else ("day", "month")
        for side in order:
            run = run_side(spark, tables, side, start, end)
            run["pair"] = pair
            runs.append(run)
            m = run["events"]
            shown = "warm-up" if pair == 0 else str(pair)
            if m["error"]:
                report.line(f"  {shown:<5} {side:<6} {m['seconds']:>9.2f}  Spark UI metrics could not be read: {m['error']}")
            else:
                report.line(f"  {shown:<5} {side:<6} {m['seconds']:>9.2f} {m['files_chosen']:>6,} {m['files_skipped']:>8,}"
                            f" {m['chosen_bytes'] / MIB:>8,.1f} {m['rows_read']:>12,} {m['tasks']:>6,}"
                            f" {run['control']['seconds']:>10.2f}  {run['fingerprint'][:12]}")
    measured = [run for run in runs if run["pair"] > 0]
    by_side = {side: [run for run in measured if run["side"] == side] for side in ("month", "day")}

    report.line("\n  What each layout read (Iceberg's and Spark's own counts):")
    for side, side_runs in by_side.items():
        seen = {(r["events"].get("files_chosen"), r["events"].get("files_skipped"), r["events"].get("chosen_bytes"),
                 r["events"].get("rows_read")) for r in side_runs}
        for files, skipped, size, rows in sorted(seen, key=str):
            report.line(f"    {side:<6} files chosen {files}, skipped {skipped}, "
                        f"{(size or 0) / MIB:,.1f} MiB, rows read {rows}")
        checks.result(len(seen) == 1, f"{days} days, {side}: the same files and rows in every measured run")

    report.line("\n  Seconds, measured pairs only (median, range):")
    for side, side_runs in by_side.items():
        report.line(f"    events {side:<6} {spread([r['events']['seconds'] for r in side_runs])}")
    for side, side_runs in by_side.items():
        report.line(f"    control (order lines, same query) in the {side} half {spread([r['control']['seconds'] for r in side_runs])}")
    pair_numbers = sorted({run["pair"] for run in measured})
    event_gaps, control_gaps = [], []
    for pair in pair_numbers:
        month = next(r for r in measured if r["pair"] == pair and r["side"] == "month")
        day = next(r for r in measured if r["pair"] == pair and r["side"] == "day")
        event_gaps.append(day["events"]["seconds"] - month["events"]["seconds"])
        control_gaps.append(day["control"]["seconds"] - month["control"]["seconds"])
    report.line(f"    events, day minus month, per pair: {', '.join(f'{gap:+.2f}' for gap in event_gaps)}; "
                f"median {statistics.median(event_gaps):+.2f} s (range {min(event_gaps):+.2f} to {max(event_gaps):+.2f})")
    report.line(f"    control, day half minus month half, per pair: {', '.join(f'{gap:+.2f}' for gap in control_gaps)}; "
                f"median {statistics.median(control_gaps):+.2f} s (range {min(control_gaps):+.2f} to {max(control_gaps):+.2f})")

    answers = sorted({run["fingerprint"] for run in runs})
    report.line(f"\n  Answer fingerprints seen: {', '.join(answers)}")
    checks.result(len(answers) == 1, f"{days} days: both layouts gave the same answer in all {len(runs)} runs")
    checks.result(all(run["events"]["error"] is None for run in runs),
                  f"{days} days: Spark UI metrics read for every run")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=sorted(config.DATASETS), required=True)
    parser.add_argument("--snapshot", type=int, help="first run only: the events snapshot to tag as the month layout")
    parser.add_argument("--days", default="90,7", help="periods to compare, in days (default 90,7)")
    parser.add_argument("--pairs", type=int, default=PAIRS, help=f"measured pairs per period (default {PAIRS})")
    args = parser.parse_args()
    periods = [int(days) for days in args.days.split(",")]

    spark = get_spark("compare_layouts")
    tables = tbl.for_dataset(args.dataset)
    absent = tbl.missing(spark, tables.events, tables.order_lines, tables.products)
    if absent:
        spark.stop()
        sys.exit(f"Not found: {', '.join(absent)}. Build the tables first: work/jobs/rebuild_all.py --dataset {args.dataset}")
    with Report("compare_layouts", args.dataset, spark.version) as report:
        report.line(f"Month layout (tag {TAG}) against the table now, on {tables.curated}, "
                    f"one Spark session, alternating order")
        report.line("Settings, the same for both layouts: " +
                    "; ".join(f"{key}={setting(spark, key)}" for key in SETTINGS))
        report.line("No table is cached by Spark; the operating system's file cache is not controlled "
                    "(the alternating order spreads it over both layouts).\n")
        checks = Checklist(report)
        ensure_tag(spark, report, checks, tables.events, args.snapshot)
        now = tbl.files_by_spec(spark, tables.events)
        for row in now:
            report.line(f"  now, spec {row['spec_id']}: {row['files']:,} files, {row['bytes'] / MIB:,.1f} MiB, "
                        f"{row['records']:,} rows")
        mixed = len(now) > 1
        report.line(f"The 'day' side is {'a MIXED layout: month files and day files' if mixed else 'the table now'}.")
        for days in periods:
            compare(spark, report, checks, tables, days, args.pairs)
        report.line("")
        checks.summary()
    spark.stop()
    sys.exit(checks.exit_code)


if __name__ == "__main__":
    main()
