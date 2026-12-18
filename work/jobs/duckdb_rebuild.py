"""Rebuild the curated events and order lines and the promotion figures with DuckDB on one machine (measurement M2).

The single-machine alternative the "is Spark justified?" ADR is tested
against: the same approved rules as the Spark pipeline, on the same raw
exports, giving the same figures, compared line by line with the Spark
pipeline's (jobs/export_reference_figures.py). The work is in the
single_machine package; this script runs its stages in order, times them,
checks the reconciliation and writes the report. Row work is SQL only, with
no Python function over rows.

Plain python in this image cannot import pyspark (E-025), and the contract
check and the declared types are Spark's type names, so the Spark Python
library zips that spark-submit uses are added to the path first. No JVM and no
Spark session start; their small memory cost is inside this measurement.

Install DuckDB once, outside any timing:
    docker compose --profile baseline run --rm --entrypoint pip pandas install --target /home/jovyan/work/.deps/duckdb-1.5.6 -r /home/jovyan/work/single_machine/requirements.txt
Run:
    docker compose --profile baseline run --rm --entrypoint python pandas /home/jovyan/work/jobs/duckdb_rebuild.py --data dev --reference dev
Outputs: work/reports/duckdb_rebuild_scale_<scale>.txt and figures_duckdb_scale_<scale>.csv
"""
import time

PROCESS_STARTED = time.monotonic()  # before the imports, so the total includes them

import argparse  # noqa: E402
import shutil  # noqa: E402
import sys  # noqa: E402
from collections import Counter  # noqa: E402
from pathlib import Path  # noqa: E402

SPARK_PYTHON_LIBS = sorted(str(p) for p in Path("/usr/local/spark/python/lib").glob("*.zip"))
if not SPARK_PYTHON_LIBS:
    sys.exit("Spark's Python libraries were not found in /usr/local/spark/python/lib: run this in the pandas "
             "container of this lab (same image as the spark service).")
sys.path[:0] = SPARK_PYTHON_LIBS

from kloudkart import config, figures  # noqa: E402
from kloudkart.reports import Report  # noqa: E402
from single_machine import clean, engine, outputs, read  # noqa: E402


def compare(report, path, reference):
    """Compare the figures with the Spark pipeline's, line by line; return how many differ."""
    expected_path = config.REPORTS_DIR / f"figures_spark_{reference}.csv"
    matching, differences = figures.compare(figures.read(expected_path), figures.read(path))
    report.line(f"\n== Compared with the Spark pipeline's figures ({expected_path.name})")
    report.line(f"  figures that match: {matching:,}; that differ: {len(differences):,}")
    for section, n in sorted(Counter(d[0] for d in differences).items()):
        report.line(f"    {section:<22} {n:>6,} different")
    for section, key, measure, wanted, got in differences[:25]:
        report.line(f"    {section} {key} {measure}: Spark {wanted}, DuckDB {got}")
    report.line("  SAME FIGURES AS SPARK" if not differences else "  NOT THE SAME FIGURES AS SPARK")
    return len(differences)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data", required=True, help="folder under /home/jovyan/data: dev, history or scale_<number>")
    parser.add_argument("--reference", choices=sorted(config.DATASETS),
                        help="compare with work/reports/figures_spark_<reference>.csv")
    parser.add_argument("--memory-limit", default="1.5GB", help="DuckDB memory_limit (default 1.5GB)")
    parser.add_argument("--threads", type=int, default=engine.THREADS, help=f"DuckDB threads (default {engine.THREADS})")
    args = parser.parse_args()

    root = config.DATA_ROOT / args.data
    label = f"scale_{config.scale_of(args.data):g}"
    if not root.is_dir():
        sys.exit(f"{root} does not exist.")
    duckdb = engine.load()
    for folder in (engine.WORK_DIR, engine.SPILL_DIR):
        shutil.rmtree(folder, ignore_errors=True)
        folder.mkdir(parents=True)

    with Report("duckdb_rebuild", label) as report:
        for line in engine.describe(args.memory_limit, args.threads):
            report.line(line)
        report.line(f"\nDuckDB rebuild of {root}")
        con = duckdb.connect(str(engine.WORK_DIR / "kloudkart.duckdb"))
        for setting in engine.settings(args.memory_limit, args.threads):
            con.execute(setting)

        def timed(name, action, *more):
            started = time.monotonic()
            action(*more)
            report.line(f"  stage {name:<20} {time.monotonic() - started:8.1f} s")

        counts, rows, raw = [], [], {}
        report.line("\n== Stages")
        timed("contract check", lambda: raw.update(zip(("clicks", "orders", "products"), read.check_raw(root))))
        timed("reference", clean.stage_reference, con, root, raw["products"], counts)
        timed("events", clean.stage_events, con, raw["clicks"], counts)
        timed("order lines", clean.stage_order_lines, con, raw["orders"], counts)
        timed("corrections", clean.stage_corrections, con, root, counts)
        timed("promotion figures", lambda: (outputs.promotion_windows(con),
                                            rows.extend(outputs.promotion_figures(outputs.per_window_figures(con)))))
        timed("month figures", lambda: rows.extend(outputs.month_figures(con)))

        report.line("\n== Reconciliation (raw = curated + rejected, per source)")
        rows.extend(clean.reconcile(report, counts))
        path = config.REPORTS_DIR / f"figures_duckdb_{label}.csv"
        written = figures.write(path, rows)
        report.line(f"\n{written:,} figures written to {path}")
        report.line(f"Total including Python start-up and imports: {time.monotonic() - PROCESS_STARTED:,.1f} s")
        report.line(f"Database file: {(engine.WORK_DIR / 'kloudkart.duckdb').stat().st_size / 2**20:,.1f} MiB")
        con.close()
        different = compare(report, path, args.reference) if args.reference else 0
    sys.exit(1 if different else 0)


if __name__ == "__main__":
    main()
