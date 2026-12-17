"""Run the DuckDB alternative under the 2 CPU / 2 GB limits, watched, and record memory, spill and time (measurement M2).

jobs/duckdb_rebuild.py does the work and compares its figures with the Spark
pipeline's; kloudkart.watch runs it inside this same pandas container and
samples it every second (see that module). On top of memory, it records what
the brief's conditions for M2 ask: how much was spilled to disk (the spill
folder's highest size, sampled), how large the database file grew, and the
bytes written to storage, so the report shows how much of the result
depended on spilling.

Exit code 0 when the measurement was recorded, whatever happened to the
DuckDB job; 1 if it could not be measured.

Outputs:
  work/reports/measure_duckdb_scale_<scale>.txt          the report (with the job's own output)
  work/reports/measure_duckdb_scale_<scale>_memory.csv   one row per second
  work/reports/duckdb_runs.csv                            one row per run, appended
  plus the job's own work/reports/duckdb_rebuild_scale_<scale>.txt and figures file

Run (one fresh container per run; nothing else heavy running):
    docker compose --profile baseline run --rm --entrypoint python pandas /home/jovyan/work/jobs/measure_duckdb.py --data history --reference history
"""
import argparse
import sys
from datetime import datetime, timezone

from kloudkart import config, watch
from kloudkart.reports import Report
from single_machine import engine

JOB = "/home/jovyan/work/jobs/duckdb_rebuild.py"
RUNS_CSV = config.REPORTS_DIR / "duckdb_runs.csv"
RUN_COLUMNS = ["started_utc", "data", "scale", "duckdb", "memory_limit", "threads", "outcome", "same_figures_as_spark",
               "exit_code", "oom_kills", "seconds", "memory_peak_mib", "peak_rss_mib", "highest_anon_mib",
               "spill_peak_mib", "database_peak_mib", "written_mib", "last_line"]


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data", required=True, help="folder under /home/jovyan/data: dev, history or scale_<number>")
    parser.add_argument("--reference", choices=sorted(config.DATASETS), required=True,
                        help="compare with work/reports/figures_spark_<reference>.csv")
    parser.add_argument("--memory-limit", default="1.5GB", help="DuckDB memory_limit (default 1.5GB)")
    parser.add_argument("--threads", type=int, default=engine.THREADS, help=f"DuckDB threads (default {engine.THREADS})")
    parser.add_argument("--interval", type=float, default=1.0, help="seconds between samples (default 1)")
    parser.add_argument("--max-minutes", type=float, default=120, help="stop the job after this long (default 120)")
    args = parser.parse_args()

    scale = config.scale_of(args.data)
    if not (config.DATA_ROOT / args.data).is_dir():
        sys.exit(f"{config.DATA_ROOT / args.data} does not exist.")
    watch.check_fresh()
    label = f"scale_{scale:g}"
    samples_csv = config.REPORTS_DIR / f"measure_duckdb_{label}_memory.csv"
    folders = {"spill": engine.SPILL_DIR, "database": engine.WORK_DIR}

    with Report("measure_duckdb", label) as report:
        report.line(f"DuckDB {engine.VERSION} job {JOB} on {config.DATA_ROOT / args.data}, compared with "
                    f"figures_spark_{args.reference}.csv")
        report.line(f"{watch.limits_line()}; DuckDB memory_limit {args.memory_limit}, threads {args.threads}; samples every "
                    f"{args.interval:g} s; stopped after {args.max_minutes:g} min if still running\n")
        report.line("What the job printed (seconds since it started):")
        started_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        outcome = watch.run([sys.executable, "-u", JOB, "--data", args.data, "--reference", args.reference,
                             "--memory-limit", args.memory_limit, "--threads", str(args.threads)],
                            report, samples_csv, args.interval, args.max_minutes * 60, folders)
        same = outcome.exit_code == 0  # the job exits 0 only when every figure equals Spark's
        ended = watch.verdict(outcome, True, args.max_minutes)
        watch.report_ending(report, outcome, ended, "its")
        report.line("\n== Disk used instead of memory (sampled every second)")
        report.line(f"  spill folder, highest size      {watch.mib(outcome.folder_peaks['spill']):,} MiB  ({engine.SPILL_DIR})")
        report.line(f"  database file, highest size     {watch.mib(outcome.folder_peaks['database']):,} MiB  ({engine.WORK_DIR})")
        report.line(f"  bytes written to storage        {watch.mib(outcome.written):,} MiB  (at the last sample)")
        report.line(f"  figures equal to Spark's        {'yes' if same else 'NO (see the comparison above)'}")

        watch.append_row(RUNS_CSV, RUN_COLUMNS, {
            "started_utc": started_utc, "data": args.data, "scale": f"{scale:g}", "duckdb": engine.VERSION,
            "memory_limit": args.memory_limit, "threads": args.threads, "outcome": ended, "same_figures_as_spark": "yes" if same else "no",
            "exit_code": outcome.exit_code, "oom_kills": outcome.kills, "seconds": round(outcome.seconds, 1),
            "memory_peak_mib": watch.mib(outcome.memory_peak), "peak_rss_mib": watch.mib(outcome.peak_rss),
            "highest_anon_mib": watch.mib(outcome.highest_anon),
            "spill_peak_mib": watch.mib(outcome.folder_peaks["spill"]),
            "database_peak_mib": watch.mib(outcome.folder_peaks["database"]),
            "written_mib": watch.mib(outcome.written), "last_line": outcome.last_line,
        })
        report.line(f"\nRow added to {RUNS_CSV}")


if __name__ == "__main__":
    main()
