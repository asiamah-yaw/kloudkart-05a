"""Compression codecs compared on one month of events in the experiment namespace (P-19, step 4f).

September 2026 of the curated events (the month the 7-day question reads) is
written into lake.exp once per codec (zstd, snappy, gzip; level left at the
library default), each in the same layout: one file per day, sorted by
event_ts and event_id. Each codec is written twice (does a repeat write give
the same bytes?). Recorded per codec: files, bytes and rows per file
(Iceberg's file list), the codec every file's footer reports, write times;
also what the real events table uses.

Reads: one warm-up round, then six rounds using the six orderings of the
codecs, each asking the 7-day question (recent_days.py, fixed to the end of
the history) and a whole-month scan over every column (count and bit_xor of
xxhash64; its value must be equal for all codecs). Tasks and bytes come from
the Spark UI (spark_metrics.timed_query).

Rule fixed before the run: the tables Adwoa queries are not changed in 05A;
another codec is recommended only if at least 20 % smaller than zstd and not
slower than zstd's median plus its spread, with identical answers. The
experiment tables are dropped at the end, even when the run fails.

Run (nothing else heavy running):
    docker compose exec spark spark-submit /home/jovyan/work/jobs/compare_codecs.py --dataset dev
Output is also saved to work/reports/compare_codecs_<dataset>.txt.
"""
import argparse
import itertools
import statistics
import sys
import time

import pyarrow.parquet as pq
from pyspark.sql import functions as F

from kloudkart import config, recent_days, spark_metrics, tables as tbl, times
from kloudkart.checklist import Checklist
from kloudkart.reports import Report
from kloudkart.session import get_spark

MONTH = "2026-09"
CODECS = ("zstd", "snappy", "gzip")  # zstd first: the codec the others are compared with
WRITES = 2
RECOMMEND_SAVING = 0.20
MIB = 2 ** 20
CODEC_PROPERTY = "write.parquet.compression-codec"


def footer_codecs(file_path):
    """Every codec named in one Parquet file's footer (all row groups and columns)."""
    meta = pq.read_metadata(file_path.removeprefix("file:"))
    return {meta.row_group(g).column(c).compression.lower()
            for g in range(meta.num_row_groups) for c in range(meta.num_columns)}


def files_of(spark, table):
    """(day, rows, bytes, path) per data file, sorted by day."""
    rows = spark.sql(f"SELECT partition, record_count, file_size_in_bytes, file_path FROM {table}.files").collect()
    return sorted((str(r["partition"][0]), r["record_count"], r["file_size_in_bytes"], r["file_path"]) for r in rows)


def write(spark, source, month, table, codec):
    """Create table with codec and write the month into it, one file per day; returns seconds."""
    spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    spark.sql(f"CREATE TABLE {table} USING iceberg PARTITIONED BY (days(event_ts)) "
              f"TBLPROPERTIES ('{CODEC_PROPERTY}' = '{codec}', 'write.distribution-mode' = 'none') "
              f"AS SELECT * FROM {source} WHERE false")
    started = time.monotonic()
    month.repartition(F.to_date("event_ts")).sortWithinPartitions("event_ts", "event_id").writeTo(table).append()
    return time.monotonic() - started


def real_table_codec(spark, report, events):
    """What the curated events table uses: its property, one file's footer, the Iceberg version."""
    properties = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {events}").collect()}
    try:
        version = spark.sparkContext._jvm.org.apache.iceberg.IcebergBuild.version()
    except Exception as error:
        version = f"not read ({type(error).__name__})"
    path = spark.sql(f"SELECT file_path FROM {events}.files LIMIT 1").first()["file_path"]
    setting = properties.get(CODEC_PROPERTY, "not set (the Iceberg default applies)")
    report.line(f"{events}: {CODEC_PROPERTY} = {setting}; "
                f"one data file's footer says {', '.join(sorted(footer_codecs(path)))}; Iceberg {version}")


def spread(values):
    return max(values) - min(values)


def write_codecs(spark, report, checks, tables, month, names):
    """Write the month twice per codec; report and check bytes, footers, repeat writes and layout."""
    source_rows = month.count()
    report.line(f"\n== Writes ({source_rows:,} rows, one file per day, level: library default)")
    files = {}
    for codec in CODECS:
        seconds, sizes = [], []
        for _ in range(WRITES):
            seconds.append(write(spark, tables.events, month, names[codec], codec))
            sizes.append([size for _, _, size, _ in files_of(spark, names[codec])])
        files[codec] = files_of(spark, names[codec])
        found = set().union(*(footer_codecs(path) for _, _, _, path in files[codec]))
        total, base = (sum(f[2] for f in files[c]) for c in (codec, "zstd"))
        report.line(f"  {codec:<7} {len(files[codec]):>3} files {total / MIB:>8,.2f} MiB ({total / base:.3f} of zstd); "
                    f"writes {' / '.join(f'{s:.1f}' for s in seconds)} s; footers say {', '.join(sorted(found))}")
        checks.result(found == {codec}, f"{codec}: every file's footer names {codec} only")
        checks.result(sizes[0] == sizes[-1], f"{codec}: a repeat write gives the same bytes, file by file")
    layouts = {codec: [(day, rows) for day, rows, _, _ in files[codec]] for codec in CODECS}
    checks.result(len({tuple(v) for v in layouts.values()}) == 1,
                  "same layout for every codec: same days, one file each, same rows per file")
    checks.result(sum(rows for _, rows in layouts["zstd"]) == source_rows, "every row of the month written")
    return {codec: sum(f[2] for f in files[codec]) for codec in CODECS}


def measure_reads(spark, report, checks, tables, names):
    """Both questions on every codec: a warm-up round, then the six orderings; seconds per question and codec."""
    period = recent_days.period(7)
    columns = ", ".join(f"`{c}`" for c in spark.table(names["zstd"]).columns)
    questions = {"7-day question": lambda t: recent_days.events_sql(t, tables.products, *period),
                 "whole-month scan": lambda t: f"SELECT count(*) AS n, bit_xor(xxhash64({columns})) AS h FROM {t}"}
    rounds = [("warm-up", CODECS)] + [(str(n), order) for n, order in enumerate(itertools.permutations(CODECS), 1)]
    timings = {(q, c): [] for q in questions for c in CODECS}
    answers = {q: set() for q in questions}
    report.line(f"\n== Reads: 1 warm-up round + 6 measured rounds, one per ordering of the codecs; "
                f"7-day period {period[0]} to before {period[1]}")
    report.line(f"  {'round':<8} {'codec':<7} {'question':<17} {'seconds':>8} {'tasks':>6} {'chosen MiB':>11}")
    for label, order in rounds:
        for codec in order:
            for question, sql in questions.items():
                rows, m = spark_metrics.timed_query(spark, sql(names[codec]), names[codec])
                answers[question].add(repr(sorted(tuple(r) for r in rows)))
                if label != "warm-up":
                    timings[(question, codec)].append(m["seconds"])
                ui = (f"{m['tasks']:>6,} {m['chosen_bytes'] / MIB:>11,.2f}" if not m["error"]
                      else f"  Spark UI metrics missing: {m['error']}")
                report.line(f"  {label:<8} {codec:<7} {question:<17} {m['seconds']:>8.2f} {ui}")
    for question in questions:
        checks.result(len(answers[question]) == 1, f"{question}: the same answer for every codec in every run")
    return timings


def report_result(report, sizes, timings):
    """Medians and ranges, then the fixed rule applied to each codec against zstd."""
    report.line("\n== Result (measured rounds)")
    questions = sorted({q for q, _ in timings})
    for question in questions:
        base = timings[(question, "zstd")]
        for codec in CODECS:
            t = timings[(question, codec)]
            report.line(f"  {question:<17} {codec:<7} median {statistics.median(t):6.2f} s "
                        f"({min(t):.2f} to {max(t):.2f}); zstd spread {spread(base):.2f} s")
    for codec in CODECS[1:]:
        saving = 1 - sizes[codec] / sizes["zstd"]
        slower = any(statistics.median(timings[(q, codec)])
                     > statistics.median(timings[(q, "zstd")]) + spread(timings[(q, "zstd")]) for q in questions)
        verdict = "recommend" if saving >= RECOMMEND_SAVING and not slower else "keep zstd"
        report.line(f"  {codec} against zstd: {saving:+.1%} bytes saved; slower beyond zstd's spread: "
                    f"{'yes' if slower else 'no'} -> {verdict} (rule: at least {RECOMMEND_SAVING:.0%} smaller, "
                    f"not slower); the tables Adwoa queries are not changed in 05A")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=sorted(config.DATASETS), required=True, help="the curated events to copy")
    args = parser.parse_args()
    real = {name for d in config.DATASETS for name in (tbl.for_dataset(d).curated, tbl.for_dataset(d).ops)}
    if tbl.EXPERIMENTS in real:
        sys.exit(f"Refusing to run: {tbl.EXPERIMENTS} is a dev or history namespace.")

    spark = get_spark("compare_codecs")
    tables = tbl.for_dataset(args.dataset)
    names = {codec: f"{tbl.EXPERIMENTS}.events_codec_{codec}_{args.dataset}" for codec in CODECS}
    with Report("compare_codecs", args.dataset, spark.version) as report:
        checks = Checklist(report)
        try:
            report.line(f"Codecs {', '.join(CODECS)} on {MONTH} of {tables.events}, written into {tbl.EXPERIMENTS}")
            report.line(f"Settings: {spark_metrics.settings_text(spark)}")
            real_table_codec(spark, report, tables.events)
            start, end = times.month_bounds(MONTH)
            month = spark.table(tables.events).filter(times.in_range("event_ts", start, end))
            spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {tbl.EXPERIMENTS}")
            sizes = write_codecs(spark, report, checks, tables, month, names)
            report_result(report, sizes, measure_reads(spark, report, checks, tables, names))
        finally:
            for table in names.values():
                spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
            left = [r["tableName"] for r in spark.sql(f"SHOW TABLES IN {tbl.EXPERIMENTS}").collect()]
            report.line(f"\nExperiment tables dropped; {tbl.EXPERIMENTS} now holds: {', '.join(left) or 'nothing'}")
            checks.result(not any(t.startswith("events_codec_") for t in left), "no codec table left behind")
            report.line("")
            checks.summary()
    spark.stop()
    sys.exit(checks.exit_code)


if __name__ == "__main__":
    main()
