"""Smoke test: every Iceberg operation the pipeline uses, tried on throwaway tables in about a minute.

Run it before any real rebuild. If Spark or Iceberg refuses one of these
operations, this finds out in seconds instead of minutes into a rebuild.

What it tries (each with the same call the pipeline makes):
  1. create a partitioned table in one commit, replace it, and keep its
     history (tables.replace_table, DR-29)
  2. replace one source's rejected rows, leaving other sources alone
     (rejects.ensure_table, rejects.replace_source, DR-28)
  3. MERGE corrections whose source was read from the same table, as their
     own commit, setting the discount and Finance's reason (corrections.prepare,
     localCheckpoint, corrections.apply, DR-31, DR-37)
  4. find the newest snapshot and its parent (tables.latest_snapshot)
  5. read the table as it was before the MERGE (VERSION AS OF)
  6. replace one month of a month-partitioned table, leaving the other months
     untouched (writeTo(...).overwrite(month range), DR-30)
  7. change a month-partitioned table to day partitions in place: same
     snapshot, every existing file keeps its month layout
     (tables.replace_partition_field, tables.partition_spec, DR-36)
  8. then replace one month of it by time range: the old month's rows are
     gone, the new rows use the day layout, no row is there twice, the other
     month is untouched (DR-30 after DR-36)
  9. tag the snapshot from before the MERGE, after later writes, and read the
     table and its file list at that tag; tagging again changes nothing
     (tables.create_tag, tables.tag_snapshot, tables.files_by_spec as_of)
 10. add a column in place to a table without it: same snapshot, every row
     NULL; then the corrections MERGE fills it on one line only, and the
     write's summary shows one partition changed (tables.add_column,
     corrections.apply, tables.snapshot_summary, DR-37)
 11. leftovers of a stopped write (DR-38): on a table with a tagged snapshot,
     a set-back snapshot and a delete file, unreferenced copies of data files
     are listed exactly (no referenced file, nothing outside the data folder);
     a changed list is refused; after deleting, every file a snapshot or tag
     references is on disk and every reference reads the same rows
     (maintenance.leftovers, list_lines, saved_list_matches, delete_files)
 12. routine maintenance on the same table: compaction merges files, snapshot
     expiry keeps the tagged snapshot readable with its files on disk, the
     orphan dry run lists no referenced file, and an age under 24 hours is
     refused (maintenance.compact, expire, orphans; DR-34)

Safety:
  - It writes only in its own namespace, lake.smoke_test, and refuses to run
    if that name is one of the dev or history namespaces.
  - It only reads the dev and history tables: their newest snapshot ids are
    noted before and after, and the test fails if any changed.
  - It drops its tables with PURGE and its namespace at the end, even after a
    failure, then checks the catalog and the warehouse folder are both clean.
  - Step 11 removes its copies of data files at once, even after a failure;
    the step's table itself goes only with the rest at the end. If the
    process is killed in between, the namespace is left dirty until the next
    run, whose step 0 drops every smoke table before it starts.

Each step prints PASS, FAIL, ERROR (it crashed; the other steps still run) or
SKIP (a step it needs did not pass). It keeps its own step runner because of
SKIP (noted in kloudkart/checklist.py); its lines use the same layout as the
shared runner, and errors are shortened with the shared reports.error_summary.
The steps themselves are in tools/smoke_steps.py. Exit code 1 unless every
step passes.

Run:
    docker compose exec spark spark-submit /home/jovyan/work/tools/smoke_test.py
Output is also saved to work/reports/smoke_test_lab.txt.
"""
import sys
import traceback

import smoke_steps as smoke
from kloudkart.checklist import DETAIL_INDENT, RESULT_WIDTH
from kloudkart.reports import Report, error_summary
from kloudkart.session import get_spark

STEPS = [
    ("setup", "0. start clean and create the smoke namespace", [], smoke.step_setup),
    ("create", "1. create a month-partitioned table, replace it, keep its history", ["setup"], smoke.step_create),
    ("rejected", "2. replace one source's rejected rows only", ["setup"], smoke.step_rejected),
    ("merge", "3. MERGE corrections read from the same table, as their own commit", ["create", "rejected"],
     smoke.step_merge),
    ("snapshots", "4. newest snapshot and its parent", ["merge"], smoke.step_snapshots),
    ("time_travel", "5. read the table as it was before the MERGE (VERSION AS OF)", ["merge"], smoke.step_time_travel),
    ("month", "6. replace one month of a month-partitioned table, others untouched",
     ["snapshots", "time_travel"], smoke.step_month_overwrite),
    ("layout", "7. change month partitions to days in place, nothing rewritten", ["setup"], smoke.step_layout_change),
    ("layout_month", "8. replace one month across the two layouts, no row twice", ["layout"], smoke.step_layout_month),
    ("tag", "9. tag an earlier snapshot, read the table and its files at the tag", ["merge", "month"], smoke.step_tag),
    ("reason", "10. add a column in place, then the corrections MERGE fills it on one line", ["setup"],
     smoke.step_reason_in_place),
    ("leftovers", "11. leftovers listed exactly, a changed list refused, every reference intact after deleting",
     ["setup"], smoke.step_leftovers),
    ("maintenance", "12. compaction, expiry keeping the tagged snapshot, orphan dry run, under-24-hours refusal",
     ["leftovers"], smoke.step_routine_maintenance),
]
FINAL_STEPS = [
    ("cleanup", "13. smoke tables, files and namespace removed", [], smoke.step_cleanup),
    ("untouched", "14. dev and history tables unchanged", [], smoke.step_untouched),
]


def run_step(report, results, step, spark, state):
    """Run one step unless a step it needs did not pass; print and record PASS, FAIL, ERROR or SKIP.

    Never raises for a step's own error (it becomes ERROR), so each final step runs
    even if the one before it crashed.
    """
    key, text, needs, action = step
    blocked = [need for need in needs if results.get(need) != "PASS"]
    if blocked:
        result, detail = "SKIP", f"needs step(s) that did not pass: {', '.join(blocked)}"
    else:
        try:
            ok, detail = action(spark, state)
            result = "PASS" if ok else "FAIL"
        except Exception as error:
            traceback.print_exc()
            result, detail = "ERROR", error_summary(error)
    results[key] = result
    report.line(f"  {result:<{RESULT_WIDTH}} {text}")
    report.line(DETAIL_INDENT + detail)


def main():
    smoke.guard()
    spark = get_spark("smoke_test")
    results, state = {}, {}
    with Report("smoke_test", "lab", spark.version) as report:
        report.line(f"Iceberg operations tried on throwaway tables in {smoke.NAMESPACE}, dropped at the end")
        state["watched"] = smoke.fingerprint(spark)
        report.line(f"Dev and history tables watched, read only: {len(state['watched'])}\n")
        try:
            for step in STEPS:
                run_step(report, results, step, spark, state)
        finally:
            for step in FINAL_STEPS:
                run_step(report, results, step, spark, state)
        failed = [key for key, result in results.items() if result != "PASS"]
        closing = (f"{len(failed)} step(s) did not pass: {', '.join(failed)}" if failed
                   else "All smoke steps passed: safe to run the rebuild")
        report.line("\n" + closing)
    spark.stop()
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
