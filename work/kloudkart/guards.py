"""Checks a tool makes before it acts: is a pipeline job running right now?

Every `docker compose exec spark ...` runs inside the same container, so the
container's process list (/proc) shows jobs started from any terminal. A job
counts as running when a process has a script under work/jobs/ on its command
line. spark-submit shows up as several processes (the shell wrapper, the Java
driver, the Python worker) with the same script and arguments, so they are
reported once.
"""
from pathlib import Path

JOBS_DIR = "/home/jovyan/work/jobs/"


def running_jobs():
    """Sorted list of the job commands running now, each as 'script arguments'."""
    found = set()
    for cmdline in Path("/proc").glob("[0-9]*/cmdline"):
        try:
            parts = [part.decode(errors="replace") for part in cmdline.read_bytes().split(b"\0") if part]
        except OSError:
            continue  # the process ended while the list was being read
        for position, part in enumerate(parts):
            if part.startswith(JOBS_DIR) and part.endswith(".py"):
                found.add(" ".join(parts[position:]))
                break
    return sorted(found)


def others_running(script):
    """The job commands running now apart from the given script's own (pass __file__)."""
    own = JOBS_DIR + Path(script).name
    return [job for job in running_jobs() if not job.startswith(own)]
