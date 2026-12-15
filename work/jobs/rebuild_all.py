"""Rebuild every curated Iceberg table from the raw exports, end to end.

Stages, in order (built and tested one at a time):
  1. reference: products and promotions, copied with their explicit schemas
  2. events: both storefronts' clickstream in one vocabulary, inside the two
     years, one row per event_id (kloudkart/clean_events.py)

Every raw row is accounted for: the run stops unless, for every source, raw
rows = curated rows + rejected rows. Counts go to ops.reconciliation; the run
is logged in ops.run_log ("started", then "succeeded" or "failed").

Run:
    docker compose exec spark spark-submit /home/jovyan/work/jobs/rebuild_all.py --dataset dev
Output is also saved to work/reports/rebuild_all_<dataset>.txt.
"""
import argparse
import sys
import time

from pyspark.sql import functions as F

from kloudkart import clean_events, config, raw, rejects, schemas, tables as tbl
from kloudkart.reports import Report, number
from kloudkart.runlog import Run, ensure_tables
from kloudkart.session import get_spark


def build_reference(report, spark, root, tables, run):
    """Products and promotions: copied as read, after checking every CSV line fits its schema."""
    products = raw.read_products(spark, root)
    promotions = raw.read_promotions(spark, root).cache()
    corrupt = promotions.filter(F.col(schemas.CORRUPT_RECORD).isNotNull()).count()
    if corrupt:
        raise ValueError(f"promotions.csv has {corrupt} line(s) that do not fit its schema; "
                         "the export must be fixed before rebuilding.")
    promotions = promotions.drop(schemas.CORRUPT_RECORD)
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
    for reason, rows in sorted(rejects.counts_by_reason(spark, tables.rejected, clean_events.SOURCE).items()):
        run.count(clean_events.SOURCE, "rejected", rows, reason)
    read, written, left = run.check(clean_events.SOURCE)
    number(report, "events: raw rows read (both storefronts)", read)
    number(report, f"events: curated rows written to {tables.events}", written)
    number(report, f"events: rows rejected to {tables.rejected}", left)


STAGES = [
    ("reference", build_reference),
    ("events", build_events),
]


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=sorted(config.DATASETS), required=True)
    args = parser.parse_args()

    root = config.dataset_root(args.dataset)
    spark = get_spark("rebuild_all")
    tables = tbl.for_dataset(args.dataset)
    tbl.ensure_namespaces(spark, tables)
    ensure_tables(spark, tables)
    rejects.ensure_table(spark, tables)
    run = Run(spark, tables, "rebuild_all", args.dataset, " ".join(sys.argv[1:]))

    with Report("rebuild_all", args.dataset, spark.version) as report:
        report.line(f"Rebuild of {root} into {tables.curated} (run {run.run_id})")
        run.start()
        started = time.monotonic()
        try:
            for name, stage in STAGES:
                report.line(f"\n== Stage: {name}")
                stage_started = time.monotonic()
                stage(report, spark, root, tables, run)
                report.line(f"  ({name} took {time.monotonic() - stage_started:.0f} s)")
            report.line("\n== Reconciliation (raw = curated + rejected, checked per source)")
            run.report(report)
            run.write_reconciliation()
            run.succeed()
        except Exception as error:
            run.fail(error)
            raise
        report.line(f"\nRun {run.run_id} succeeded in {time.monotonic() - started:.0f} s")

    spark.stop()


if __name__ == "__main__":
    main()
