"""Run Adwoa's Pandas script unchanged under the 2 CPU / 2 GB limits and record how it ends (measurement M1).

Her script (analyst_promo_report.py, mounted read-only) is the baseline, so
it is only watched, never changed. kloudkart.watch runs it inside this same
pandas container, samples its memory every second and records how it ended
(see that module for what is measured and why). Only after her script has
ended are the raw rows counted from the Parquet footers, so the libraries
that needs never take memory from her 2 GB.

Exit code 0 when the measurement was recorded, whatever happened to her
script; 1 if it could not be measured.

Outputs, named by scale so every run is committed (dev is scale 0.02):
  work/reports/pandas_baseline_scale_<scale>.txt          the report
  work/reports/pandas_baseline_scale_<scale>_memory.csv   one row per second
  work/reports/pandas_baseline_scale_<scale>_output.csv   her output, if she finishes
  work/reports/pandas_baseline_runs.csv                    one row per run, appended

Run (one fresh container per run; nothing else heavy running):
    docker compose --profile baseline run --rm --entrypoint python pandas /home/jovyan/work/jobs/measure_pandas_baseline.py --data dev
"""
import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path

from kloudkart import config, watch
from kloudkart.reports import Report

ANALYST_SCRIPT = Path("/home/jovyan/baseline/analyst_promo_report.py")
RUNS_CSV = config.REPORTS_DIR / "pandas_baseline_runs.csv"
RUN_COLUMNS = ["started_utc", "data", "scale", "outcome", "exit_code", "oom_kills", "seconds",
               "memory_peak_mib", "her_peak_rss_mib", "highest_anon_mib", "file_at_highest_anon_mib",
               "event_rows", "order_rows", "parquet_files", "parquet_mib", "last_line"]


def raw_size(data_dir):
    """{source: (files, rows, bytes)} for the Parquet files her script reads, from their footers."""
    import pyarrow.parquet as pq  # imported only after her script has ended

    sizes = {}
    for source in (config.CLICKSTREAM_DIR, config.ORDERS_DIR):
        files = sorted((data_dir / source).rglob("*.parquet"))
        rows = sum(pq.read_metadata(f).num_rows for f in files)
        sizes[source] = (len(files), rows, sum(f.stat().st_size for f in files))
    return sizes


def check_ready(data_dir):
    """Stop with a message if the measurement cannot be valid."""
    missing = [part for part in ("clickstream", "orders", "reference") if not (data_dir / part).is_dir()]
    if missing:
        sys.exit(f"{data_dir} is missing {', '.join(missing)}. Generate it first (README, setup step 5).")
    if not ANALYST_SCRIPT.is_file():
        sys.exit(f"{ANALYST_SCRIPT} not found: run this in the pandas container (docker compose --profile baseline run).")
    watch.check_fresh()


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data", required=True, help="folder under /home/jovyan/data: dev, history or scale_<number>")
    parser.add_argument("--interval", type=float, default=1.0, help="seconds between memory samples (default 1)")
    parser.add_argument("--max-minutes", type=float, default=60, help="stop her script after this long (default 60)")
    args = parser.parse_args()

    data_dir = config.DATA_ROOT / args.data
    scale = config.scale_of(args.data)
    check_ready(data_dir)
    label = f"scale_{scale:g}"
    output_csv = config.REPORTS_DIR / f"pandas_baseline_{label}_output.csv"
    samples_csv = config.REPORTS_DIR / f"pandas_baseline_{label}_memory.csv"
    output_csv.unlink(missing_ok=True)  # so an output from an earlier run can never look like success

    with Report("pandas_baseline", label) as report:
        report.line(f"Adwoa's script, unchanged: {ANALYST_SCRIPT}")
        report.line(f"Data: {data_dir} (generator scale {scale:g})")
        report.line(f"{watch.limits_line()}; samples every {args.interval:g} s; "
                    f"stopped after {args.max_minutes:g} min if still running\n")
        report.line("What her script printed (seconds since it started):")
        started_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        outcome = watch.run([sys.executable, "-u", str(ANALYST_SCRIPT), "--data", str(data_dir), "--out", str(output_csv)],
                            report, samples_csv, args.interval, args.max_minutes * 60)
        ended = watch.verdict(outcome, output_csv.exists(), args.max_minutes)
        watch.report_ending(report, outcome, ended, "her")

        sizes = raw_size(data_dir)
        import pandas
        import pyarrow
        report.line("\n== What she was asked to read (counted from the Parquet footers after her script ended)")
        for source, (files, rows, size) in sizes.items():
            report.line(f"  {source:<12} {files:>7,} files  {rows:>13,} rows  {size / watch.MIB:>9,.1f} MiB on disk")
        report.line(f"  Python {sys.version.split()[0]}, pandas {pandas.__version__}, pyarrow {pyarrow.__version__}")

        watch.append_row(RUNS_CSV, RUN_COLUMNS, {
            "started_utc": started_utc, "data": args.data, "scale": f"{scale:g}", "outcome": ended,
            "exit_code": outcome.exit_code, "oom_kills": outcome.kills, "seconds": round(outcome.seconds, 1),
            "memory_peak_mib": watch.mib(outcome.memory_peak), "her_peak_rss_mib": watch.mib(outcome.peak_rss),
            "highest_anon_mib": watch.mib(outcome.highest_anon),
            "file_at_highest_anon_mib": watch.mib(outcome.file_at_highest),
            "event_rows": sizes[config.CLICKSTREAM_DIR][1], "order_rows": sizes[config.ORDERS_DIR][1],
            "parquet_files": sizes[config.CLICKSTREAM_DIR][0] + sizes[config.ORDERS_DIR][0],
            "parquet_mib": round(sum(s[2] for s in sizes.values()) / watch.MIB, 1), "last_line": outcome.last_line,
        })
        report.line(f"\nRow added to {RUNS_CSV}")


if __name__ == "__main__":
    main()
