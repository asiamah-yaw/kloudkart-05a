"""Print a job's output and save the same lines to a report file.

Checks and jobs write through a Report, so what appears on screen is exactly
what is committed as evidence. Each file starts with a header saying when it
ran, on which dataset, with which script and arguments, and inside which
container limits (so every timing carries the machine it was measured on).
Lines are written as they happen, so a run that stops part way still leaves
its output up to that point. The file for a job and dataset is overwritten on
each run; Git keeps the earlier versions.

table() and number() print results in aligned columns through a Report, so
every job lays out its results the same way. error_summary() shortens an
error to one report line.
"""
import sys
from datetime import datetime, timezone
from pathlib import Path

from kloudkart import config

# Where Linux keeps the limits Docker sets on a container (cgroup version 2).
CPU_LIMIT_FILE = Path("/sys/fs/cgroup/cpu.max")
MEMORY_LIMIT_FILE = Path("/sys/fs/cgroup/memory.max")


def container_limits():
    """The CPU and memory limits of the container this runs in, as Docker enforces them."""
    try:
        quota, period = CPU_LIMIT_FILE.read_text().split()
        cpus = "no CPU limit" if quota == "max" else f"{int(quota) / int(period):g} CPUs"
        memory = MEMORY_LIMIT_FILE.read_text().strip()
        ram = "no memory limit" if memory == "max" else f"{int(memory) / 2**30:g} GiB memory"
        return f"{cpus}, {ram}"
    except (OSError, ValueError):
        return "unknown (the container's limit files could not be read)"


class Report:
    """Use as: with Report("job_name", "history") as report: report.line("...")"""

    def __init__(self, job, dataset, spark_version=None):
        config.REPORTS_DIR.mkdir(parents=True, exist_ok=True)
        self.path = config.REPORTS_DIR / f"{job}_{dataset}.txt"
        self._file = open(self.path, "w", encoding="utf-8")
        self.line(f"# {job} on dataset '{dataset}'")
        self.line(f"# started {datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S} UTC")
        self.line(f"# script and arguments: {' '.join(sys.argv)}")
        if spark_version:
            self.line(f"# Spark {spark_version}")
        self.line(f"# container limits: {container_limits()}")
        self.line()

    def line(self, text=""):
        """Print one line and append it to the report file straight away."""
        print(text)
        self._file.write(text + "\n")
        self._file.flush()

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        self._file.close()
        print(f"\nReport saved to {self.path}")


def fmt(value):
    """Text for one value in a table: null for a missing value."""
    return "null" if value is None else str(value)


def table(report, frame, limit=None):
    """Print a small result as an aligned table. It is collected, so keep it small."""
    rows = (frame.limit(limit) if limit else frame).collect()
    columns = frame.columns
    widths = [max([len(c)] + [len(fmt(row[c])) for row in rows]) for c in columns]
    report.line("    " + "  ".join(c.ljust(w) for c, w in zip(columns, widths)))
    for row in rows:
        cells = []
        for c, w in zip(columns, widths):
            text = fmt(row[c])
            cells.append(text.rjust(w) if isinstance(row[c], (int, float)) else text.ljust(w))
        report.line("    " + "  ".join(cells))
    if not rows:
        report.line("    (no rows)")


def number(report, label, value):
    """Print one labelled count, right-aligned with thousands separators."""
    report.line(f"  {label:<64} {value:>14,}")


def error_summary(error):
    """The first useful lines of an error, short enough for one report line.

    Spark errors start with a Java wrapper line ("An error occurred while
    calling ..."), which says nothing useful, so it is skipped. The full
    traceback still goes to the screen.
    """
    lines = [line.strip() for line in str(error).splitlines() if line.strip()]
    lines = [line for line in lines if not line.startswith("An error occurred while calling")]
    return f"{type(error).__name__}: {' | '.join(lines[:2])[:400]}"
