"""Run Adwoa's Pandas script unchanged under the 2 CPU / 2 GB limits and record how it ends (measurement M1).

Her script (analyst_promo_report.py, mounted read-only) is the baseline, so
it is only watched, never changed. This watcher runs inside the same pandas
container, so the brief's limits apply to it and to her script together, and
the report header prints them as Docker enforces them.

  - Before: the data folder must hold clickstream/, orders/ and reference/,
    and the kernel's out-of-memory kill counter must be 0 (a fresh container:
    run with "docker compose run --rm" every time).
  - Her script is started with oom_score_adj 1000, so if memory runs out the
    kernel kills her script and not this watcher, which stays to record it.
  - While it runs: each line she prints, with the seconds since start (the
    phase reached); every second, the container's memory (memory.current),
    anon (memory a program holds and cannot give back), file (cached file
    data the kernel can drop under pressure), and her process's VmRSS and
    VmHWM. Samples are needed because after a kill her memory is freed.
  - After: exit code (-9 = killed by signal 9; a shell shows it as 137), the
    kill counter (memory.events oom_kill), memory.peak (anon + file + kernel,
    the highest ever), and her exact peak memory from ru_maxrss, which the
    kernel keeps even for a killed process.
  - Only then are the raw rows counted from the Parquet footers, so the
    libraries that needs never take memory from her 2 GB.

Uses only the standard library while her script runs (plus kloudkart.config
and kloudkart.reports, which are standard library only). Exit code 0 when the
measurement was recorded, whatever happened to her script; 1 if it could not
be measured.

Outputs, named by scale so every run is committed (dev is scale 0.02):
  work/reports/pandas_baseline_scale_<scale>.txt          the report
  work/reports/pandas_baseline_scale_<scale>_memory.csv   one row per second
  work/reports/pandas_baseline_scale_<scale>_output.csv   her output, if she finishes
  work/reports/pandas_baseline_runs.csv                    one row per run, appended

Run (one fresh container per run; nothing else heavy running):
    docker compose --profile baseline run --rm --entrypoint python pandas /home/jovyan/work/jobs/measure_pandas_baseline.py --data dev
"""
import argparse
import csv
import resource
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

from kloudkart import config
from kloudkart.reports import Report

ANALYST_SCRIPT = Path("/home/jovyan/baseline/analyst_promo_report.py")
CGROUP = Path("/sys/fs/cgroup")
RUNS_CSV = config.REPORTS_DIR / "pandas_baseline_runs.csv"
KNOWN_SCALES = {"dev": 0.02, "history": 1.0}  # the generator's --scale for each copy (E-021, E-022)
MIB = 2 ** 20
SAMPLE_COLUMNS = ["seconds", "memory_current_mib", "anon_mib", "file_mib", "vm_rss_mib", "vm_hwm_mib"]
RUN_COLUMNS = ["started_utc", "data", "scale", "outcome", "exit_code", "oom_kills", "seconds",
               "memory_peak_mib", "her_peak_rss_mib", "highest_anon_mib", "file_at_highest_anon_mib",
               "event_rows", "order_rows", "parquet_files", "parquet_mib", "last_line"]


def scale_of(name):
    """The generator scale of a data folder: dev, history, or scale_<number>."""
    if name in KNOWN_SCALES:
        return KNOWN_SCALES[name]
    if name.startswith("scale_"):
        try:
            return float(name.split("_", 1)[1])
        except ValueError:
            pass
    raise ValueError(f"Cannot tell the scale of '{name}': use dev, history or scale_<number>, e.g. scale_0.1.")


def mib(value):
    return None if value is None else round(value / MIB, 1)


def read_number(name):
    """A one-number cgroup file (memory.current, memory.peak, memory.max)."""
    return (CGROUP / name).read_text().split()[0]


def memory_stat():
    """(anon, file) bytes of the container now."""
    values = dict(line.split() for line in (CGROUP / "memory.stat").read_text().splitlines())
    return int(values["anon"]), int(values["file"])


def oom_kills():
    """How many processes the out-of-memory killer has killed in this container."""
    events = dict(line.split() for line in (CGROUP / "memory.events").read_text().splitlines())
    return int(events["oom_kill"])


def process_memory(pid):
    """(VmRSS, VmHWM) bytes of a running process, or (None, None) once it has gone."""
    try:
        fields = {}
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith(("VmRSS:", "VmHWM:")):
                key, value, _unit = line.split()
                fields[key.rstrip(":")] = int(value) * 1024
        return fields.get("VmRSS"), fields.get("VmHWM")
    except (OSError, ValueError):
        return None, None


def kill_me_first():
    """Runs in her process just before her script starts: be the one the kernel kills."""
    Path("/proc/self/oom_score_adj").write_text("1000")


def relay(stream, started, report, lines):
    """Show and save every line her script prints, with the seconds since it started."""
    for raw in stream:
        text = raw.rstrip("\n")
        seconds = time.monotonic() - started
        lines.append((seconds, text))
        report.line(f"  [{seconds:8.1f} s] {text}")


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
    if oom_kills() != 0:
        sys.exit("This container has already had an out-of-memory kill: start a fresh one with docker compose run --rm.")


def watch(proc, started, samples_path, interval, max_seconds):
    """Sample memory until her script ends; return (highest anon, file at that moment, last sample, stopped)."""
    highest, file_then, last, stopped = 0, 0, None, False
    with open(samples_path, "w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(SAMPLE_COLUMNS)
        while proc.poll() is None:
            seconds = time.monotonic() - started
            if seconds > max_seconds:
                proc.kill()
                stopped = True
                break
            anon, file_cache = memory_stat()
            rss, hwm = process_memory(proc.pid)
            last = [round(seconds, 1), mib(int(read_number("memory.current"))), mib(anon), mib(file_cache),
                    mib(rss), mib(hwm)]
            writer.writerow(last)
            handle.flush()
            if anon > highest:
                highest, file_then = anon, file_cache
            time.sleep(interval)
    return highest, file_then, last, stopped


def append_run(row):
    new = not RUNS_CSV.exists()
    with open(RUNS_CSV, "a", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=RUN_COLUMNS)
        if new:
            writer.writeheader()
        writer.writerow(row)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data", required=True, help="folder under /home/jovyan/data: dev, history or scale_<number>")
    parser.add_argument("--interval", type=float, default=1.0, help="seconds between memory samples (default 1)")
    parser.add_argument("--max-minutes", type=float, default=60, help="stop her script after this long (default 60)")
    args = parser.parse_args()

    data_dir = config.DATA_ROOT / args.data
    scale = scale_of(args.data)
    check_ready(data_dir)
    label = f"scale_{scale:g}"
    output_csv = config.REPORTS_DIR / f"pandas_baseline_{label}_output.csv"
    samples_csv = config.REPORTS_DIR / f"pandas_baseline_{label}_memory.csv"
    output_csv.unlink(missing_ok=True)  # so an output from an earlier run can never look like success

    with Report("pandas_baseline", label) as report:
        report.line(f"Adwoa's script, unchanged: {ANALYST_SCRIPT}")
        report.line(f"Data: {data_dir} (generator scale {scale:g})")
        report.line(f"memory.max {int(read_number('memory.max')) / MIB:,.0f} MiB; memory.swap.max "
                    f"{read_number('memory.swap.max')}; samples every {args.interval:g} s; "
                    f"stopped after {args.max_minutes:g} min if still running\n")
        report.line("What her script printed (seconds since it started):")
        started_utc = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        started = time.monotonic()
        proc = subprocess.Popen(
            [sys.executable, "-u", str(ANALYST_SCRIPT), "--data", str(data_dir), "--out", str(output_csv)],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace",
            preexec_fn=kill_me_first)
        lines = []
        reader = threading.Thread(target=relay, args=(proc.stdout, started, report, lines), daemon=True)
        reader.start()
        highest, file_then, last, stopped = watch(proc, started, samples_csv, args.interval, args.max_minutes * 60)
        exit_code = proc.wait()
        seconds = time.monotonic() - started
        reader.join(timeout=10)

        her_peak = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss * 1024  # Linux reports KiB
        kills = oom_kills()
        peak = int(read_number("memory.peak"))
        if stopped:
            outcome = f"stopped by the watcher after {args.max_minutes:g} min"
        elif exit_code == 0 and output_csv.exists():
            outcome = "finished"
        elif exit_code == -9 and kills > 0:
            outcome = "killed by the out-of-memory killer"
        else:
            outcome = f"failed (exit code {exit_code})"
        last_line = lines[-1][1] if lines else ""

        report.line("\n== How it ended")
        report.line(f"  outcome                         {outcome}")
        report.line(f"  exit code                       {exit_code} (a shell shows a kill by signal 9 as 137)")
        report.line(f"  out-of-memory kills             {kills} (memory.events oom_kill)")
        report.line(f"  time                            {seconds:,.1f} s")
        report.line(f"  last line it printed            {last_line or '(none)'}")
        report.line("\n== Memory (MiB; the container limit is 2,048 MiB with no swap)")
        report.line(f"  her peak memory (ru_maxrss)     {mib(her_peak):,}  (memory her process really held)")
        report.line(f"  highest anon sampled            {mib(highest):,}  (file cache at that moment {mib(file_then):,})")
        report.line(f"  memory.peak (container)         {mib(peak):,}  (anon + file cache + kernel, highest ever)")
        if last:
            report.line(f"  last sample before the end      at {last[0]:,} s: memory {last[1]:,}, anon {last[2]:,}, "
                        f"file {last[3]:,}, her VmRSS {last[4]}, her VmHWM {last[5]}")
        report.line("  File cache is given back when memory runs short; anon is not. A kill means anon could no")
        report.line("  longer fit, so her peak memory and anon explain a kill, and memory.peak alone does not.")

        sizes = raw_size(data_dir)
        import pandas
        import pyarrow
        report.line("\n== What she was asked to read (counted from the Parquet footers after her script ended)")
        for source, (files, rows, size) in sizes.items():
            report.line(f"  {source:<12} {files:>7,} files  {rows:>13,} rows  {size / MIB:>9,.1f} MiB on disk")
        report.line(f"  Python {sys.version.split()[0]}, pandas {pandas.__version__}, pyarrow {pyarrow.__version__}")

        append_run({
            "started_utc": started_utc, "data": args.data, "scale": f"{scale:g}", "outcome": outcome,
            "exit_code": exit_code, "oom_kills": kills, "seconds": round(seconds, 1),
            "memory_peak_mib": mib(peak), "her_peak_rss_mib": mib(her_peak), "highest_anon_mib": mib(highest),
            "file_at_highest_anon_mib": mib(file_then),
            "event_rows": sizes[config.CLICKSTREAM_DIR][1], "order_rows": sizes[config.ORDERS_DIR][1],
            "parquet_files": sizes[config.CLICKSTREAM_DIR][0] + sizes[config.ORDERS_DIR][0],
            "parquet_mib": round(sum(s[2] for s in sizes.values()) / MIB, 1), "last_line": last_line,
        })
        report.line(f"\nRow added to {RUNS_CSV}")


if __name__ == "__main__":
    main()
