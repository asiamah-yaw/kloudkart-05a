"""Maintain the Iceberg tables: compaction, snapshot expiry, orphan clean-up; and drill 1's leftover clean-up (deliverable 2d; DR-34, DR-38).

Routine run (no --leftovers), for every curated and ops table of the dataset,
or every table of the experiment namespace (--dataset experiment): measure;
order_lines only, tag the snapshot before the last rebuild's corrections if
not tagged yet; compaction; snapshot expiry (older than --keep-days, always
keeping --retain-last, tagged snapshots never); orphans at Iceberg's default
age (3 days), dry run listed first; measure again; check every file a
snapshot or tag references is on disk and every tag is kept
(kloudkart/maintenance.py run_routine). On the full history, keeping fewer
than 7 days or fewer than 10 snapshots is refused: drill 1's rollback needs them.
On dev and history the run is logged in ops.run_log like every pipeline job,
so table_state.py counts the snapshots compaction writes as a finished run's
(and a maintenance run stopped part way shows as not finished).

Leftovers of a stopped write (drill 1, DR-38), one table named per run:
  --leftovers --table T            lists the data files no snapshot references,
                                   deletes nothing; the list, its count and its
                                   SHA-256 are saved in work/reports/leftovers_T_<dataset>.txt;
  --leftovers --table T --confirm  deletes exactly those files if the list is
                                   unchanged, then proves every file a snapshot
                                   or tag references is still on disk.
A confirmed deletion is logged in ops.run_log too; a list-only run is not
(it changes nothing). After any run, check_curated.py and the figures fingerprint must be unchanged
(runbooks/maintenance.md). Refuses to start while another pipeline job is running.

Run (dev first):
    docker compose exec spark spark-submit /home/jovyan/work/jobs/maintain_tables.py --dataset dev
Output is also saved to work/reports/maintain_tables_<dataset>.txt.
"""
import argparse
import sys
import traceback
from datetime import datetime, timedelta, timezone

from kloudkart import config, guards, maintenance, tables as tbl
from kloudkart.checklist import Checklist
from kloudkart.reports import Report
from kloudkart.runlog import Run
from kloudkart.session import get_spark

EXPERIMENT = "experiment"
TABLES = ("events", "order_lines", "products", "promotions", "rejected", "promotion_performance",
          "run_log", "reconciliation")
KEEP_DAYS, RETAIN_LAST = 7, 10  # P-05: the least kept on the full history


def table_names(spark, dataset):
    """The fully qualified tables the routine run covers, those that exist."""
    if dataset == EXPERIMENT:
        return [f"{tbl.EXPERIMENTS}.{name}" for name in sorted(tbl.existing_tables(spark, tbl.EXPERIMENTS))]
    wanted = [getattr(tbl.for_dataset(dataset), name) for name in TABLES]
    absent = set(tbl.missing(spark, *wanted))
    return [table for table in wanted if table not in absent]


def resolve(dataset, name):
    """The fully qualified table for --table."""
    if dataset == EXPERIMENT:
        return f"{tbl.EXPERIMENTS}.{name}"
    if name not in TABLES:
        sys.exit(f"--table must be one of: {', '.join(TABLES)}")
    return getattr(tbl.for_dataset(dataset), name)


def logged(spark, report, checks, dataset, work):
    """Do work() as a run logged in ops.run_log (dev and history; the experiment namespace has no run log)."""
    if dataset == EXPERIMENT:
        work()
        return
    run = Run(spark, tbl.for_dataset(dataset), "maintain_tables", dataset, " ".join(sys.argv[1:]))
    report.line(f"Run {run.run_id}, logged in {run.tables.run_log}")
    run.start()
    try:
        work()
    except Exception as error:
        traceback.print_exc()
        run.fail(error)
        report.line(f"\nSTOPPED: {type(error).__name__}: {error}")
        checks.result(False, "maintenance ran to the end")
        return
    if checks.exit_code:
        run.fail(ValueError("a check did not pass"))
    else:
        run.succeed()


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=sorted(config.DATASETS) + [EXPERIMENT], required=True)
    parser.add_argument("--keep-days", type=int, default=KEEP_DAYS, help=f"keep snapshots this many days (default {KEEP_DAYS})")
    parser.add_argument("--retain-last", type=int, default=RETAIN_LAST, help=f"always keep this many (default {RETAIN_LAST})")
    parser.add_argument("--leftovers", action="store_true", help="list one table's leftover data files (drill 1)")
    parser.add_argument("--confirm", action="store_true", help="with --leftovers: delete the files of the saved list")
    parser.add_argument("--table", help="with --leftovers: the table, e.g. order_lines")
    args = parser.parse_args()
    if args.confirm and not args.leftovers:
        sys.exit("--confirm only goes with --leftovers.")
    if args.leftovers and not args.table:
        sys.exit("--leftovers needs --table.")
    if args.dataset == "history" and (args.keep_days < KEEP_DAYS or args.retain_last < RETAIN_LAST):
        sys.exit(f"Refused: on the full history keep at least {KEEP_DAYS} days and {RETAIN_LAST} snapshots "
                 "(drill 1's rollback needs them). Shorter retention is for dev and the experiment namespace only.")
    busy = guards.others_running(__file__)
    if busy:
        sys.exit("Another pipeline job is running; wait for it to finish:\n  " + "\n  ".join(busy))

    spark = get_spark("maintain_tables")
    if args.leftovers:
        table = resolve(args.dataset, args.table)
        if tbl.missing(spark, table):
            spark.stop()
            sys.exit(f"Not found: {table}")
        name = f"leftovers_deleted_{args.table}" if args.confirm else f"leftovers_{args.table}"
        with Report(name, args.dataset, spark.version) as report:
            checks = Checklist(report)
            if args.confirm:
                saved = config.REPORTS_DIR / f"leftovers_{args.table}_{args.dataset}.txt"
                logged(spark, report, checks, args.dataset,
                       lambda: maintenance.delete_listed(spark, report, checks, table, saved))
                checks.summary()
            else:
                maintenance.list_to_report(spark, report, table)
        spark.stop()
        sys.exit(checks.exit_code)

    older_than = (datetime.now(timezone.utc) - timedelta(days=args.keep_days)).strftime("%Y-%m-%d %H:%M:%S")
    tables = None if args.dataset == EXPERIMENT else tbl.for_dataset(args.dataset)
    with Report("maintain_tables", args.dataset, spark.version) as report:
        report.line(f"Maintenance of the {args.dataset} tables. Retention used: snapshots older than "
                    f"{args.keep_days} day(s) (before {older_than} UTC) expired, the last {args.retain_last} always "
                    "kept, tagged snapshots never expired; orphans at Iceberg's default age (3 days)")
        checks = Checklist(report)
        names = table_names(spark, args.dataset)
        report.line(f"Tables: {', '.join(names) or 'none'}")

        def routine():
            for table in names:
                maintenance.run_routine(spark, report, checks, table, older_than, args.retain_last, tables)

        logged(spark, report, checks, args.dataset, routine)
        report.line("")
        checks.summary()
    spark.stop()
    sys.exit(checks.exit_code)


if __name__ == "__main__":
    main()
