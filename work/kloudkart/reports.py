"""Print a job's output and save the same lines to a report file.

Checks and jobs write through a Report, so what appears on screen is exactly
what is committed as evidence. Each file starts with a header saying when it
ran, on which dataset, and with which script and arguments. Lines are written
as they happen, so a run that stops part way still leaves its output up to
that point. The file for a job and dataset is overwritten on each run; Git
keeps the earlier versions.
"""
import sys
from datetime import datetime, timezone

from kloudkart import config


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
