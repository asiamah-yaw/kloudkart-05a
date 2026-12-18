"""Rebuild every curated Iceberg table from the raw exports, end to end.

Stages, in order (built and tested one at a time):
  1. reference: products and promotions, copied with their explicit schemas
  2. events: both storefronts' clickstream in one vocabulary, inside the two
     years, one row per event_id (kloudkart/clean_events.py)
  3. order lines: both export versions in one layout, newest export of each
     line, app order times corrected from their purchase events, settled and
     bulk-account flags (kloudkart/clean_orders.py); needs stage 2's events
  4. corrections: Finance's list applied to the order lines as its own commit,
     so the snapshot before it shows the discounts as recorded; each corrected
     line also gets Finance's reason (DR-37), and a correction without a
     reason stops the run (kloudkart/corrections.py); needs stage 3's order lines

Every raw row is accounted for: the run stops unless, for every source, raw
rows = curated (or applied) rows + rejected rows. Counts go to
ops.reconciliation; the run is logged in ops.run_log ("started", then
"succeeded" or "failed").

The report states the Spark settings used, the time including Spark's
start-up against the 20-minute target, and the stages with the most task
time with their task-time spread (kloudkart/spark_metrics.py).
It refuses to start while another pipeline job is running (one writer at
a time, DR-29).

Run:
    docker compose exec spark spark-submit /home/jovyan/work/jobs/rebuild_all.py --dataset dev
Output is also saved to work/reports/rebuild_all_<dataset>.txt.
"""
import time

PROCESS_STARTED = time.monotonic()  # before Spark starts, so the total includes start-up

import argparse  # noqa: E402  (after the clock starts, on purpose)
import sys  # noqa: E402

from pyspark.sql import functions as F  # noqa: E402

from kloudkart import (  # noqa: E402
    clean_events, clean_orders, config, corrections, guards, raw, rejects, spark_metrics, tables as tbl,
)
from kloudkart.reports import Report, number  # noqa: E402
from kloudkart.runlog import Run, ensure_tables  # noqa: E402
from kloudkart.session import get_spark  # noqa: E402

TARGET_SECONDS = 1200  # the brief: a full rebuild in under 20 minutes


def record_rejected(spark, tables, run, source):
    """Count a source's rejected rows by reason, read back from the table that was written."""
    for reason, rows in sorted(rejects.counts_by_reason(spark, tables.rejected, source).items()):
        run.count(source, "rejected", rows, reason)


def build_reference(report, spark, root, tables, run):
    """Products and promotions: copied as read, after checking every CSV line fits its schema."""
    products = raw.read_products(spark, root)
    promotions = raw.strict(raw.read_promotions(spark, root), "promotions.csv")
    for source, frame, table in (("products", products, tables.products),
                                 ("promotions", promotions, tables.promotions)):
        read = frame.count()
        tbl.replace_table(spark, frame, table)
        written = spark.table(table).count()
        run.count(source, "raw", read)
        run.count(source, "curated", written)
        run.check(source)
        number(report, f"{source}: raw rows, all written to {table}", written)


def build_events(report, spark, root, tables, run):
    """Both storefronts' events cleaned into one table; the rows that leave go to the rejected table."""
    clicks = raw.read_clickstream(spark, root)
    old, new = clicks["CLICKSTREAM_OLD"], clicks["CLICKSTREAM_NEW"]
    run.count(clean_events.SOURCE, "raw", old.count() + new.count())
    curated, rejected = clean_events.clean(old, new, run.run_id)
    tbl.replace_table(spark, curated, tables.events, tbl.PARTITIONS["events"])
    rejects.replace_source(rejected, tables.rejected, clean_events.SOURCE)
    run.count(clean_events.SOURCE, "curated", spark.table(tables.events).count())
    record_rejected(spark, tables, run, clean_events.SOURCE)
    read, written, left = run.check(clean_events.SOURCE)
    number(report, "events: raw rows read (both storefronts)", read)
    number(report, f"events: curated rows written to {tables.events}", written)
    number(report, f"events: rows rejected to {tables.rejected}", left)


def build_order_lines(report, spark, root, tables, run):
    """Both export versions cleaned into one table, times corrected from the curated purchase events."""
    orders = raw.read_orders(spark, root)
    v1, v2 = orders["ORDERS_V1"], orders["ORDERS_V2"]
    run.count(clean_orders.SOURCE, "raw", v1.count() + v2.count())
    curated, rejected = clean_orders.clean(v1, v2, spark.table(tables.events), run.run_id)
    tbl.replace_table(spark, corrections.with_reason_column(curated), tables.order_lines,
                      tbl.PARTITIONS["order_lines"])
    rejects.replace_source(rejected, tables.rejected, clean_orders.SOURCE)
    written_table = spark.table(tables.order_lines)
    run.count(clean_orders.SOURCE, "curated", written_table.count())
    record_rejected(spark, tables, run, clean_orders.SOURCE)
    read, written, left = run.check(clean_orders.SOURCE)
    flags = written_table.agg(
        F.sum(F.col("time_corrected").cast("long")).alias("time_corrected"),
        F.sum((~F.col("status_settled")).cast("long")).alias("unsettled"),
        F.sum(F.col("is_bulk_account").cast("long")).alias("bulk"),
    ).first()
    number(report, "order lines: raw rows read (both export versions)", read)
    number(report, f"order lines: curated rows written to {tables.order_lines}", written)
    number(report, f"order lines: rows rejected to {tables.rejected}", left)
    number(report, "order lines: order time corrected by one hour (DR-20)", flags["time_corrected"] or 0)
    number(report, "order lines: pending and not yet settled (DR-24)", flags["unsettled"] or 0)
    number(report, "order lines: bulk account (DR-25)", flags["bulk"] or 0)


def apply_corrections(report, spark, root, tables, run):
    """Finance's corrections merged into the order lines as a second commit; before and after recorded."""
    raw_corrections = raw.strict(raw.read_corrections(spark, root), corrections.SOURCE_FILE)
    run.count(corrections.SOURCE, "raw", raw_corrections.count())
    applicable, rejected = corrections.prepare(raw_corrections, spark.table(tables.order_lines), run.run_id)
    # Both still read order_lines lazily. Compute them now, so the MERGE below
    # does not read the table it is writing (Spark 4.1 cannot plan that).
    applicable = applicable.localCheckpoint()
    rejected = rejected.localCheckpoint()
    corrections.require_reasons(applicable)
    to_apply = applicable.count()
    total_discount = F.sum("discount_ghs").alias("discount")
    before_snapshot, _ = tbl.latest_snapshot(spark, tables.order_lines)
    discount_before = spark.table(tables.order_lines).agg(total_discount).first()["discount"]
    corrections.apply(spark, applicable, tables.order_lines)
    after_snapshot, _ = tbl.latest_snapshot(spark, tables.order_lines)
    rejects.replace_source(rejected, tables.rejected, corrections.SOURCE)
    lines = spark.table(tables.order_lines)
    carried = lines.join(applicable, corrections.KEY)
    applied = carried.filter(F.col("discount_ghs") == F.col("correct_discount_ghs")).count()
    if applied != to_apply:
        raise ValueError(f"{to_apply:,} corrections were to be applied but {applied:,} lines carry them.")
    with_reason = carried.filter(F.col(corrections.REASON) == F.col("reason")).count()
    if with_reason != to_apply:
        raise ValueError(f"{to_apply:,} corrections were to be applied but {with_reason:,} lines carry their reason.")
    discount_after = lines.agg(total_discount).first()["discount"]
    run.count(corrections.SOURCE, "curated", applied)
    record_rejected(spark, tables, run, corrections.SOURCE)
    read, done, left = run.check(corrections.SOURCE)
    number(report, "corrections: rows in Finance's list", read)
    number(report, "corrections: applied, one per order line (DR-26)", done)
    number(report, "corrections: applied lines carrying Finance's reason (DR-37)", with_reason)
    number(report, f"corrections: rows rejected to {tables.rejected}", left)
    report.line(f"  order_lines snapshot before corrections: {before_snapshot}")
    report.line(f"  order_lines snapshot after corrections:  {after_snapshot}")
    report.line(f"  total discount before: {discount_before} GHS; after: {discount_after} GHS; "
                f"added by the corrections: {discount_after - discount_before} GHS")
    report.line(f"  before, for an auditor: SELECT SUM(discount_ghs) FROM {tables.order_lines} "
                f"VERSION AS OF {before_snapshot}")


STAGES = [
    ("reference", build_reference),
    ("events", build_events),
    ("order lines", build_order_lines),
    ("corrections", apply_corrections),
]


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=sorted(config.DATASETS), required=True)
    args = parser.parse_args()

    busy = guards.others_running(__file__)
    if busy:
        sys.exit("Another pipeline job is running; wait for it to finish:\n  " + "\n  ".join(busy))
    root = config.dataset_root(args.dataset)
    spark = get_spark("rebuild_all")
    tables = tbl.for_dataset(args.dataset)
    tbl.ensure_namespaces(spark, tables)
    ensure_tables(spark, tables)
    rejects.ensure_table(spark, tables)
    run = Run(spark, tables, "rebuild_all", args.dataset, " ".join(sys.argv[1:]))

    with Report("rebuild_all", args.dataset, spark.version) as report:
        report.line(f"Rebuild of {root} into {tables.curated} (run {run.run_id})")
        report.line(f"Settings: {spark_metrics.settings_text(spark)}")
        run.start()
        started = time.monotonic()
        try:
            for name, stage in STAGES:
                report.line(f"\n== Stage: {name}")
                stage_started = time.monotonic()
                stage(report, spark, root, tables, run)
                report.line(f"  ({name} took {time.monotonic() - stage_started:.0f} s)")
            report.line("\n== Reconciliation (raw = curated or applied + rejected, checked per source)")
            run.report(report)
            run.write_reconciliation()
            run.succeed()
        except Exception as error:
            run.fail(error)
            raise
        total = time.monotonic() - PROCESS_STARTED
        report.line(f"\nRun {run.run_id} succeeded in {time.monotonic() - started:.0f} s; total including Spark "
                    f"start-up: {total:.0f} s (target under {TARGET_SECONDS} s: "
                    f"{'met' if total < TARGET_SECONDS else 'NOT met'}; the command's stopwatch time is the headline)")
        spark_metrics.report_stages(report, spark)

    spark.stop()


if __name__ == "__main__":
    main()
