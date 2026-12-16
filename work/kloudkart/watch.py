"""Run a program inside this container's memory limit, watch it every second, and record how it ends.

Shared by the measurements that must stay inside the brief's 2 CPU / 2 GB
pandas container: the Pandas baseline (M1) and the DuckDB alternative (M2).
The watcher runs in the same container, so the same limits cover it and the
program it watches.

  - Before: the out-of-memory kill counter must be 0, which proves a fresh
    container (run with "docker compose run --rm" every time).
  - The program starts with oom_score_adj 1000, so if memory runs out the
    kernel kills it and not the watcher, which stays to record the kill.
  - Every second: the container's memory (memory.current); anon, memory a
    program holds and cannot give back; file, cached file data the kernel can
    drop under pressure; the program's VmRSS and VmHWM; the bytes it has
    written to storage so far (/proc/<pid>/io write_bytes); and the size of
    any folders named, such as a spill folder. Samples are needed because a
    killed program's memory is freed at once.
  - After: exit code (-9 means killed by signal 9, which a shell shows as 137),
    the kill counter (memory.events oom_kill), memory.peak, and the program's
    peak memory from ru_maxrss, which the kernel keeps even for a killed one.
  - Time is taken on a clock that stops while the machine is paused
    (CLOCK_MONOTONIC: laptop asleep, virtual machine suspended) and checked
    against two that do not: CLOCK_BOOTTIME and the wall clock, which WSL
    resets from Windows after a pause. If they differ by more than 5 s, the
    run was paused part way, its time is not valid, and the outcome says so.

Standard library only, so it adds little to the memory it measures.
"""
import csv
import os
import resource
import subprocess
import sys
import threading
import time
from dataclasses import dataclass
from pathlib import Path

CGROUP = Path("/sys/fs/cgroup")
MIB = 2 ** 20
PAUSE_TOLERANCE_SECONDS = 5
SAMPLE_COLUMNS = ["seconds", "memory_current_mib", "anon_mib", "file_mib", "vm_rss_mib", "vm_hwm_mib", "written_mib"]


def mib(value):
    return None if value is None else round(value / MIB, 1)


def read_value(name):
    """A one-value cgroup file (memory.current, memory.peak, memory.max, memory.swap.max)."""
    return (CGROUP / name).read_text().split()[0]


def limits_line():
    """The container's memory limits as the kernel enforces them, for every report header."""
    limit = read_value("memory.max")
    shown = "no limit" if limit == "max" else f"{int(limit) / MIB:,.0f} MiB"
    return (f"memory.max {shown}; memory.swap.max {read_value('memory.swap.max')}; "
            f"memory.high {read_value('memory.high')}")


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


def written_bytes(pid):
    """Bytes the process has sent to storage so far (/proc/<pid>/io write_bytes), or None once it has gone."""
    try:
        for line in Path(f"/proc/{pid}/io").read_text().splitlines():
            if line.startswith("write_bytes:"):
                return int(line.split()[1])
    except (OSError, ValueError):
        pass
    return None


def folder_bytes(folder):
    """Total size of the files under a folder now; files that vanish while counting are skipped."""
    total = 0
    for dirpath, _dirs, files in os.walk(folder):
        for name in files:
            try:
                total += os.path.getsize(os.path.join(dirpath, name))
            except OSError:
                pass
    return total


def check_fresh():
    """Stop unless this container has had no out-of-memory kill yet."""
    if oom_kills() != 0:
        sys.exit("This container has already had an out-of-memory kill: start a fresh one with docker compose run --rm.")


def kill_me_first():
    """Runs in the watched program just before it starts: be the one the kernel kills."""
    Path("/proc/self/oom_score_adj").write_text("1000")


@dataclass
class Outcome:
    exit_code: int
    seconds: float
    kills: int
    memory_peak: int        # container, highest ever (anon + file cache + kernel)
    peak_rss: int           # the program's own peak (ru_maxrss)
    highest_anon: int       # highest anon sampled
    file_at_highest: int    # file cache at that sample
    last_sample: list
    stopped: bool           # stopped by the watcher's time limit
    last_line: str
    folder_peaks: dict      # {name: highest size sampled}
    written: int            # bytes written, at the last sample
    paused: float           # seconds the machine was paused during the run (0 when it ran straight through)


def run(command, report, samples_path, interval=1.0, max_seconds=3600, folders=None):
    """Run command, relay what it prints with seconds since start, sample every interval; return an Outcome."""
    folders = folders or {}
    lines = []
    started = time.monotonic()
    started_boot, started_wall = time.clock_gettime(time.CLOCK_BOOTTIME), time.time()
    proc = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                            errors="replace", preexec_fn=kill_me_first)

    def relay():
        for raw in proc.stdout:
            text = raw.rstrip("\n")
            lines.append(text)
            report.line(f"  [{time.monotonic() - started:8.1f} s] {text}")

    reader = threading.Thread(target=relay, daemon=True)
    reader.start()
    highest, file_then, last, stopped, written = 0, 0, None, False, None
    peaks = {name: 0 for name in folders}
    with open(samples_path, "w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(SAMPLE_COLUMNS + [f"{name}_mib" for name in folders])
        while proc.poll() is None:
            seconds = time.monotonic() - started
            if seconds > max_seconds:
                proc.kill()
                stopped = True
                break
            anon, file_cache = memory_stat()
            rss, hwm = process_memory(proc.pid)
            now_written = written_bytes(proc.pid)
            written = now_written if now_written is not None else written
            sizes = {name: folder_bytes(path) for name, path in folders.items()}
            for name, size in sizes.items():
                peaks[name] = max(peaks[name], size)
            last = ([round(seconds, 1), mib(int(read_value("memory.current"))), mib(anon), mib(file_cache),
                     mib(rss), mib(hwm), mib(written)] + [mib(size) for size in sizes.values()])
            writer.writerow(last)
            handle.flush()
            if anon > highest:
                highest, file_then = anon, file_cache
            time.sleep(interval)
    exit_code = proc.wait()
    seconds = time.monotonic() - started
    paused = max(0.0, time.clock_gettime(time.CLOCK_BOOTTIME) - started_boot - seconds,
                 time.time() - started_wall - seconds)
    reader.join(timeout=10)
    return Outcome(exit_code, seconds, oom_kills(), int(read_value("memory.peak")),
                   resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss * 1024,  # Linux reports KiB
                   highest, file_then, last, stopped, lines[-1] if lines else "", peaks, written or 0, paused)


def verdict(outcome, finished_ok, max_minutes):
    """One phrase for how the program ended; a run paused part way is marked as having no valid time."""
    ended = _ending(outcome, finished_ok, max_minutes)
    if outcome.paused > PAUSE_TOLERANCE_SECONDS:
        ended += f" (machine paused {outcome.paused:,.0f} s during the run: its time is not valid)"
    return ended


def _ending(outcome, finished_ok, max_minutes):
    if outcome.stopped:
        return f"stopped by the watcher after {max_minutes:g} min"
    if outcome.exit_code == 0 and finished_ok:
        return "finished"
    if outcome.exit_code == -9 and outcome.kills > 0:
        return "killed by the out-of-memory killer"
    return f"failed (exit code {outcome.exit_code})"


def report_ending(report, outcome, ended, who):
    """The "How it ended" and "Memory" sections; who names the program (her, its)."""
    report.line("\n== How it ended")
    report.line(f"  outcome                         {ended}")
    report.line(f"  exit code                       {outcome.exit_code} (a shell shows a kill by signal 9 as 137)")
    report.line(f"  out-of-memory kills             {outcome.kills} (memory.events oom_kill)")
    report.line(f"  time                            {outcome.seconds:,.1f} s while the machine ran"
                f" (paused {outcome.paused:,.0f} s)")
    report.line(f"  last line it printed            {outcome.last_line or '(none)'}")
    report.line("\n== Memory (MiB; the container limit is 2,048 MiB with no swap)")
    report.line(f"  {who + ' peak memory (ru_maxrss)':<32}{mib(outcome.peak_rss):,}  (memory {who} process really held)")
    report.line(f"  highest anon sampled            {mib(outcome.highest_anon):,}  "
                f"(file cache at that moment {mib(outcome.file_at_highest):,})")
    report.line(f"  memory.peak (container)         {mib(outcome.memory_peak):,}  "
                "(anon + file cache + kernel, highest ever)")
    last = outcome.last_sample
    if last:
        report.line(f"  last sample before the end      at {last[0]:,} s: memory {last[1]:,}, anon {last[2]:,}, "
                    f"file {last[3]:,}, {who} VmRSS {last[4]}, {who} VmHWM {last[5]}")
    report.line("  File cache is given back when memory runs short; anon is not. A kill means anon could no")
    report.line(f"  longer fit, so {who} peak memory and anon explain a kill, and memory.peak alone does not.")


def append_row(path, columns, row):
    """Append one row to a runs CSV, writing its header first if the file is new."""
    new = not path.exists()
    with open(path, "a", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        if new:
            writer.writeheader()
        writer.writerow(row)
