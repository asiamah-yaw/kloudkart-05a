"""Show whether recent runs finished and what each curated table holds now. Read only.

The first command to run after anything goes wrong (runbooks/recovery.md). It
changes nothing. It answers:
  - Is a pipeline job running right now?
  - Did the recent runs finish? A run writes "started" to ops.run_log when it
    begins and "succeeded" or "failed" when it ends; a run whose last status is
    "started" was stopped part way, or is still running.
  - Which snapshot of each curated table do readers see now (its current
    snapshot), and was it written after the last successful run ended? Tables
    are replaced one at a time (DR-29), so a run stopped part way can leave
    some tables with versions that were never checked.
  - For each table, the snapshot that was current when the last successful run
    ended: the snapshot to set back to, if needed.

The current snapshot comes from the table's history (every time a snapshot was
made current, including by set_current_snapshot), not from the newest snapshot
written: after a table is set back, a newer snapshot still exists but readers
no longer see it.

All times are UTC and are compared inside Spark, whose session time zone is
UTC, so no local time zone can creep in.

Exit code 1 if something needs attention (a run that failed or did not finish
after the last successful one, or a table whose current snapshot was written
after it); 0 otherwise.

Run:
    docker compose exec spark spark-submit /home/jovyan/work/tools/table_state.py --dataset history
Output is also saved to work/reports/table_state_<dataset>.txt.
"""
import argparse
import sys

from pyspark.sql import functions as F

from kloudkart import config, guards, tables as tbl
from kloudkart.reports import Report
from kloudkart.session import get_spark

CURATED = ("products", "promotions", "events", "order_lines", "rejected")
TIME_TEXT = "yyyy-MM-dd HH:mm:ss.SSSSSS"
STATES = {
    "succeeded": "finished: succeeded",
    "failed": "finished: FAILED",
    "started": "NOT FINISHED",
}


def existing_tables(spark, namespace):
    """Names of the tables in a namespace; empty if the namespace does not exist."""
    catalog, name = namespace.split(".", 1)
    if name not in {row[0] for row in spark.sql(f"SHOW NAMESPACES IN {catalog}").collect()}:
        return set()
    return {row["tableName"] for row in spark.sql(f"SHOW TABLES IN {namespace}").collect()}


def runs(spark, tables):
    """One row per run, newest first: job, start and last-logged times (UTC text), last status and message."""
    return (spark.table(tables.run_log).groupBy("run_id").agg(
        F.max("job").alias("job"),
        F.min("logged_at").alias("started_ts"),
        F.max("logged_at").alias("ended_ts"),
        F.max_by("status", "logged_at").alias("status"),
        F.max_by("message", "logged_at").alias("message"),
    ).orderBy(F.desc("started_ts")).select(
        "run_id", "job", "status", "message",
        F.date_format("started_ts", TIME_TEXT).alias("started"),
        F.date_format("ended_ts", TIME_TEXT).alias("ended"),
        (F.unix_timestamp("ended_ts") - F.unix_timestamp("started_ts")).alias("seconds"),
    ).collect())


def current_snapshot(spark, table):
    """The snapshot readers see now (latest in the table's history), with its commit time, operation and rows."""
    return spark.sql(
        f"SELECT h.snapshot_id, date_format(s.committed_at, '{TIME_TEXT}') AS committed, "
        f"s.operation, s.summary['total-records'] AS total_records "
        f"FROM {table}.history h JOIN {table}.snapshots s ON h.snapshot_id = s.snapshot_id "
        f"ORDER BY h.made_current_at DESC LIMIT 1").first()


def newest_written(spark, table):
    """The id of the newest snapshot written, and how many snapshots the table keeps."""
    newest = spark.sql(f"SELECT snapshot_id FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1").first()
    count = spark.sql(f"SELECT COUNT(*) AS n FROM {table}.snapshots").first()["n"]
    return newest["snapshot_id"], count


def snapshot_at(spark, table, moment):
    """The snapshot that was current at a moment (UTC text), or None if the table had none yet."""
    row = spark.sql(
        f"SELECT snapshot_id FROM {table}.history WHERE made_current_at <= TIMESTAMP '{moment}' "
        f"ORDER BY made_current_at DESC LIMIT 1").first()
    return row["snapshot_id"] if row else None


def report_runs(report, spark, tables, shown, running, attention):
    """Print the recent runs; return when the last successful run ended (UTC text), or None."""
    report.line("\n== Recent runs (ops.run_log), newest first")
    if "run_log" not in existing_tables(spark, tables.ops):
        report.line("  no runs recorded yet")
        return None
    all_runs = runs(spark, tables)
    successes = [run["ended"] for run in all_runs if run["status"] == "succeeded"]
    last_success = max(successes) if successes else None
    report.line(f"  {'run_id':<32}  {'job':<12}  {'started (UTC)':<19}  {'took':>7}  state")
    for run in all_runs[:shown]:
        took = "-" if run["status"] == "started" else f"{run['seconds']} s"
        report.line(f"  {run['run_id']:<32}  {run['job']:<12}  {run['started'][:19]}  {took:>7}  "
                    f"{STATES.get(run['status'], run['status'])}")
        if run["status"] == "failed" and run["message"]:
            one_line = " ".join(run["message"].split())
            report.line(f"  {'':<32}  {one_line[:200]}")
    for run in all_runs:
        after_success = last_success is None or run["started"] > last_success
        if after_success and (run["status"] == "failed" or (run["status"] == "started" and not running)):
            attention.append(f"run {run['run_id']} ({run['job']}, started {run['started'][:19]} UTC) "
                             f"{'failed' if run['status'] == 'failed' else 'did not finish'} "
                             "after the last successful run")
    if len(all_runs) > shown:
        report.line(f"  ({len(all_runs) - shown} older run(s) not shown; --runs N shows more)")
    return last_success


def report_tables(report, spark, tables, last_success, running, attention):
    """Print each curated table's current snapshot and the snapshot current at the last successful run."""
    report.line("\n== Curated tables: the snapshot readers see now, and the one current when the last "
                "successful run ended")
    present = existing_tables(spark, tables.curated)
    report.line(f"  {'table':<12} {'snapshots':>9}  {'current snapshot':<20} {'committed (UTC)':<19}  "
                f"{'operation':<10} {'total rows':>13}  {'at last success':<20}")
    for name in CURATED:
        table = getattr(tables, name)
        if name not in present:
            report.line(f"  {name:<12} absent")
            continue
        current = current_snapshot(spark, table)
        if current is None:
            report.line(f"  {name:<12} {0:>9}  (created, never written)")
            continue
        newest, count = newest_written(spark, table)
        at_success = snapshot_at(spark, table, last_success) if last_success else None
        report.line(f"  {name:<12} {count:>9}  {current['snapshot_id']:<20} {current['committed'][:19]}  "
                    f"{current['operation']:<10} {int(current['total_records'] or 0):>13,}  {at_success or '-'}")
        if newest != current["snapshot_id"]:
            report.line(f"  {'':<12} {'':>9}  set back: newer snapshot {newest} exists but readers do not see it")
        if last_success is None:
            attention.append(f"{table} has data but no run has ever succeeded")
        elif current["committed"] > last_success and not running:
            attention.append(f"{table}: readers see snapshot {current['snapshot_id']}, written after the last "
                             f"successful run; the snapshot at the last success is {at_success or 'none'}")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=sorted(config.DATASETS), required=True)
    parser.add_argument("--runs", type=int, default=5, help="how many recent runs to show (default 5)")
    args = parser.parse_args()

    spark = get_spark("table_state")
    tables = tbl.for_dataset(args.dataset)
    attention = []
    with Report("table_state", args.dataset, spark.version) as report:
        report.line(f"State of {tables.curated} and {tables.ops} (read only: nothing is changed)")
        running = guards.running_jobs()
        report.line("\n== Pipeline jobs running now")
        for command in running or ["none"]:
            report.line(f"  {command}")
        last_success = report_runs(report, spark, tables, args.runs, running, attention)
        report.line(f"\nLast successful run ended: {last_success[:19] + ' UTC' if last_success else 'never'}")
        report_tables(report, spark, tables, last_success, running, attention)
        report.line("\n== Verdict")
        if running:
            report.line("  A job is running now: its run shows NOT FINISHED until it ends. Wait for it before any repair.")
        for item in attention:
            report.line(f"  ATTENTION: {item}")
        if not attention and not running:
            report.line("  Every recent run finished, and readers see no table version written after "
                        "the last successful run.")
    spark.stop()
    sys.exit(1 if attention else 0)


if __name__ == "__main__":
    main()
