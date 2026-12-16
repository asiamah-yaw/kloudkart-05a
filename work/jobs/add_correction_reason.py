"""Add Finance's reason to every corrected order line in place, without rebuilding the history (mid-lab M2, DR-37).

Finance wants every corrected line to say why. This job changes the existing
order_lines table:
  1. checks Finance's file: the corrections to apply (one per line, DR-26)
     and their reasons; a missing or blank reason stops the job, since no
     reason is invented (DR-37);
  2. tags, kept forever, the snapshot before the last rebuild's corrections
     (DR-31: the discounts as recorded) and the snapshot before this job, so
     snapshot clean-up can never remove an auditor's before view;
  3. adds the column correction_reason in place (a metadata change: no data
     rewritten, every row reads NULL);
  4. writes the reasons with the pipeline's own MERGE (corrections.apply: the
     discount and the reason from the same correction row), then checks from
     Iceberg's record of that write that only the corrected lines' month
     changed, that no row was added or lost, and that no discount moved;
  5. checks every corrected line carries its correction's reason and no other
     line has one, and prints the before-and-after an auditor would ask for.
Running it again is safe: the column and the tags are made once, and the
MERGE is skipped when every corrected line already carries its reason. It
refuses to start while another pipeline job is running (DR-29) and is
logged in ops.run_log.

Run (dev first):
    docker compose exec spark spark-submit /home/jovyan/work/jobs/add_correction_reason.py --dataset dev
Output is also saved to work/reports/add_correction_reason_<dataset>.txt.
"""
import argparse
import sys
import traceback

from pyspark.sql import functions as F

from kloudkart import config, corrections, guards, raw, tables as tbl
from kloudkart.checklist import Checklist
from kloudkart.reports import Report, number
from kloudkart.runlog import Run
from kloudkart.session import get_spark

PRE_TAG = "pre_m2_correction_reason"  # the order_lines snapshot before this job
SAMPLE = 3  # corrected lines shown before and after
SUMMARY_KEYS = ("changed-partition-count", "added-data-files", "deleted-data-files", "added-records",
                "deleted-records", "added-files-size", "removed-files-size", "total-records", "total-data-files")


def month_text(months_since_1970):
    """An Iceberg months() partition value as YYYY-MM."""
    return f"{1970 + months_since_1970 // 12}-{months_since_1970 % 12 + 1:02d}"


def tag(spark, report, checks, table, name, snapshot_id):
    """Tag a snapshot (kept forever) unless the tag exists; record what it names."""
    tbl.create_tag(spark, table, name, snapshot_id)
    tagged, max_age = tbl.tag_snapshot(spark, table, name)
    report.line(f"  tag {name}: snapshot {tagged}, kept {'forever' if max_age is None else f'{max_age} ms'}")
    checks.result(tagged is not None and max_age is None, f"tag {name} exists and is kept until dropped")


def check_file(report, checks, applicable, rejected, finance_rows):
    """Step 1: what Finance's file asks for, and whether every correction to apply has a reason."""
    report.line("\n== 1. Finance's file")
    number(report, "rows in Finance's list", finance_rows)
    number(report, "corrections to apply, one per order line (DR-26)", applicable.count())
    for row in applicable.groupBy("reason").count().orderBy("reason").collect():
        report.line(f"    reason {row['reason']!r}: {row['count']:,} lines")
    for row in rejected.groupBy("reason").count().orderBy("reason").collect():
        report.line(f"    not applied, {row['reason']}: {row['count']:,} rows (their lines get no reason)")
    blank = applicable.filter(corrections.blank_reason()).count()
    checks.result(blank == 0, f"every correction to apply has a reason ({blank} missing or blank)")
    corrections.require_reasons(applicable)


def add_column(spark, report, checks, table):
    """Step 3: the reason column, added in place if missing; nothing is rewritten."""
    report.line(f"\n== 3. Column {corrections.REASON}")
    if corrections.REASON in spark.table(table).columns:
        report.line("  already present: nothing changed")
        return
    before = tbl.current_snapshot_id(spark, table)
    tbl.add_column(spark, table, corrections.REASON, "STRING", corrections.REASON_COMMENT)
    after = tbl.current_snapshot_id(spark, table)
    filled = spark.table(table).filter(F.col(corrections.REASON).isNotNull()).count()
    checks.result(corrections.REASON in spark.table(table).columns, f"{corrections.REASON} added")
    checks.result(after == before, f"current snapshot unchanged by the column ({after}): no data rewritten")
    checks.result(filled == 0, f"every row reads NULL before the reasons are written ({filled} not NULL)")


def write_reasons(spark, report, checks, table, applicable, corrected_months):
    """Step 4: the MERGE, then what Iceberg recorded about it."""
    report.line("\n== 4. Reasons written (corrections.apply: discount and reason from the same correction)")
    lines = spark.table(table)
    to_apply = applicable.count()
    carrying = lines.join(applicable, corrections.KEY).filter(F.col(corrections.REASON) == F.col("reason")).count()
    if carrying == to_apply and lines.filter(F.col(corrections.REASON).isNotNull()).count() == to_apply:
        report.line("  every corrected line already carries its reason: nothing written")
        return
    before = tbl.current_snapshot_id(spark, table)
    rows_before = lines.count()
    discount_before = lines.agg(F.sum("discount_ghs")).first()[0]
    corrections.apply(spark, applicable, table)
    after = tbl.current_snapshot_id(spark, table)
    summary = tbl.snapshot_summary(spark, table, after)
    report.line(f"  snapshot {before} -> {after}; what Iceberg recorded for this write:")
    for key in SUMMARY_KEYS:
        report.line(f"    {key}: {summary.get(key, 'not recorded')}")
    files_then, files_now = tbl.partitions_at(spark, table, before), tbl.partitions_at(spark, table)
    removed = sorted({month_text(files_then[f]) for f in set(files_then) - set(files_now)})
    added = sorted({month_text(files_now[f]) for f in set(files_now) - set(files_then)})
    report.line(f"    months of the files replaced: {removed}; of the files written: {added}")
    now = spark.table(table)
    rows_after, discount_after = now.count(), now.agg(F.sum("discount_ghs")).first()[0]
    checks.result(summary.get("changed-partition-count") == "1", "the write changed exactly one partition")
    checks.result(removed == added == corrected_months,
                  f"only the corrected lines' month was rewritten ({', '.join(corrected_months)})")
    checks.result(rows_after == rows_before, f"no row added or lost ({rows_before:,} before, {rows_after:,} after)")
    checks.result(discount_after == discount_before,
                  f"no discount moved (total {discount_before} GHS before, {discount_after} GHS after)")


def check_result(spark, report, checks, table, applicable, before_corrections):
    """Step 5: every corrected line has its correction's reason, no other line has one; the auditor's view."""
    report.line("\n== 5. Result")
    lines = spark.table(table)
    winners = applicable.select(*corrections.KEY, F.col("reason").alias("winning_reason"))
    joined = lines.join(winners, corrections.KEY, "left")
    to_apply = applicable.count()
    with_reason = lines.filter(F.col(corrections.REASON).isNotNull()).count()
    mismatched = joined.filter(F.col(corrections.REASON).isNotNull() != F.col("winning_reason").isNotNull()).count()
    different = joined.filter(F.col(corrections.REASON) != F.col("winning_reason")).count()
    number(report, "lines carrying a reason", with_reason)
    checks.result(with_reason == to_apply, f"{with_reason:,} lines carry a reason, one per correction applied ({to_apply:,})")
    checks.result(mismatched == 0, f"a line has a reason exactly when it was corrected ({mismatched} not)")
    checks.result(different == 0, f"every reason is its winning correction's, exactly as given ({different} differ)")

    then = spark.sql(f"SELECT * FROM {table} VERSION AS OF {before_corrections}")
    keys = applicable.select(*corrections.KEY).orderBy(*corrections.KEY)
    totals_then = then.join(keys, corrections.KEY).agg(F.sum("discount_ghs")).first()[0]
    totals_now = lines.join(keys, corrections.KEY).agg(F.sum("discount_ghs")).first()[0]
    report.line(f"  corrected lines' total discount: {totals_then} GHS as recorded, {totals_now} GHS now "
                f"(added by the corrections: {totals_now - totals_then} GHS)")
    report.line(f"  {SAMPLE} corrected lines, as recorded (snapshot {before_corrections}) and now:")
    sample = keys.limit(SAMPLE)
    shown = (sample.join(then.select(*corrections.KEY, F.col("discount_ghs").alias("recorded")), corrections.KEY)
             .join(lines.select(*corrections.KEY, F.col("discount_ghs").alias("now"), corrections.REASON),
                   corrections.KEY).orderBy(*corrections.KEY).collect())
    for row in shown:
        report.line(f"    {row['order_id']} line {row['line_no']}: discount {row['recorded']} -> {row['now']} GHS; "
                    f"reason {row[corrections.REASON]!r}")
    report.line(f"  an auditor's queries: SELECT order_id, line_no, discount_ghs, {corrections.REASON} FROM {table} "
                f"WHERE {corrections.REASON} IS NOT NULL;")
    report.line(f"    and as recorded: SELECT order_id, line_no, discount_ghs FROM {table} "
                f"VERSION AS OF '{tbl.before_corrections_tag(before_corrections)}'")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=sorted(config.DATASETS), required=True)
    args = parser.parse_args()

    busy = guards.others_running(__file__)
    if busy:
        sys.exit("Another pipeline job is running; wait for it to finish:\n  " + "\n  ".join(busy))
    root = config.dataset_root(args.dataset)
    spark = get_spark("add_correction_reason")
    tables = tbl.for_dataset(args.dataset)
    absent = tbl.missing(spark, tables.order_lines, tables.rejected, tables.run_log)
    if absent:
        spark.stop()
        sys.exit(f"Not found: {', '.join(absent)}. Build the tables first: work/jobs/rebuild_all.py --dataset {args.dataset}")
    table = tables.order_lines
    run = Run(spark, tables, "add_correction_reason", args.dataset, " ".join(sys.argv[1:]))
    with Report("add_correction_reason", args.dataset, spark.version) as report:
        report.line(f"Finance's reason added to the corrected lines of {table}, in place (M2, DR-37); run {run.run_id}")
        checks = Checklist(report)
        succeeded = False
        run.start()
        try:
            finance = raw.strict(raw.read_corrections(spark, root), corrections.SOURCE_FILE)
            applicable, rejected = corrections.prepare(finance, spark.table(table), run.run_id)
            # Computed now, so the MERGE does not read the table it writes (DR-33).
            applicable, rejected = applicable.localCheckpoint(), rejected.localCheckpoint()
            check_file(report, checks, applicable, rejected, finance.count())

            report.line("\n== 2. Before states kept for an auditor")
            _, before_corrections = tbl.corrections_snapshots(spark, tables)
            if before_corrections is None:
                raise ValueError("No snapshot before the last full rebuild's corrections found (DR-31).")
            tag(spark, report, checks, table, tbl.before_corrections_tag(before_corrections), before_corrections)
            tag(spark, report, checks, table, PRE_TAG, tbl.current_snapshot_id(spark, table))

            add_column(spark, report, checks, table)
            corrected_months = sorted(r["m"] for r in spark.table(table).join(applicable.select(*corrections.KEY),
                                                                             corrections.KEY)
                                      .select(F.date_format("order_ts", "yyyy-MM").alias("m")).distinct().collect())
            write_reasons(spark, report, checks, table, applicable, corrected_months)
            check_result(spark, report, checks, table, applicable, before_corrections)
            if checks.exit_code:
                raise ValueError("a check did not pass")
            run.succeed()
            succeeded = True
        except Exception as error:
            traceback.print_exc()
            run.fail(error)
            report.line(f"\nSTOPPED: {type(error).__name__}: {error}")
        report.line("")
        checks.summary()
    spark.stop()
    sys.exit(0 if succeeded else 1)


if __name__ == "__main__":
    main()
