"""Checks a tool makes before it acts: is a pipeline job running right now?

Every `docker compose exec spark ...` runs inside the same container, so the
container's process list (/proc) shows jobs started from any terminal. A job
counts as running when a process has a script under work/jobs/ on its command
line. spark-submit shows up as several processes (the shell wrapper, the Java
driver, the Python worker) with the same script and arguments, so they are
reported once. A job counts as "another run" when it is not this process or
one of its parents, so a second run of the same job is refused too.
"""
import os
from pathlib import Path

JOBS_DIR = "/home/jovyan/work/jobs/"


def job_processes():
    """{process id: 'script arguments'} for every process running a job now."""
    found = {}
    for cmdline in Path("/proc").glob("[0-9]*/cmdline"):
        try:
            parts = [part.decode(errors="replace") for part in cmdline.read_bytes().split(b"\0") if part]
        except OSError:
            continue  # the process ended while the list was being read
        for position, part in enumerate(parts):
            if part.startswith(JOBS_DIR) and part.endswith(".py"):
                found[int(cmdline.parent.name)] = " ".join(parts[position:])
                break
    return found


def running_jobs():
    """Sorted list of the job commands running now, each as 'script arguments'."""
    return sorted(set(job_processes().values()))


def own_processes():
    """This process and its parents up to process 1: the processes of this run itself."""
    seen, pid = set(), os.getpid()
    while pid > 0 and pid not in seen:
        seen.add(pid)
        try:  # the parent id is the 2nd field after the command name, which may contain spaces
            pid = int(Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[1])
        except (OSError, IndexError, ValueError):
            break
    return seen


def others_running(script=None):
    """The job commands running now in any process that is not this one or a parent of it, sorted, each once.

    `script` (pass __file__) is kept so the jobs need not change; it is no longer used to filter.
    """
    own = own_processes()
    return sorted({job for pid, job in job_processes().items() if pid not in own})
