"""Read what a finished query really did, from the running application's own Spark UI (REST API, /api/v1).

Used by the measurements to back a timing with evidence: for the jobs run
under one job group, the stages' input (bytes and rows the tasks read from
files), shuffle and spill, and the scan nodes' own metrics as the SQL tab
shows them (for an Iceberg scan, the data files chosen and skipped and their
total size). Values are taken as Spark reports them, never estimated.

The UI must be on (the lab's spark-defaults.conf sets spark.ui.port 4040).
If it cannot be read, the caller reports that the metrics are missing; the
timing itself still stands.

timed_query runs one query and returns its rows with these measures; the
time covers the query only, never Spark's start-up. Spark's per-task "bytes
read" stays at or near 0 for Iceberg scans on this setup (E-047), so the
size of the files Iceberg chose stands in for bytes scanned.

settings_text gives the tuning settings a run used, for its report header, so
every timing states its configuration. report_stages prints, at the end of a
job, the stages with the most task time and the spread of their task times
(the Spark UI's task summary): where the time went, and whether a few tasks
did most of the work (skew).
"""
import json
import time
import urllib.request

# Iceberg's own scan counts, by the names the Spark UI shows them (as read on this setup, E-047).
CHOSEN, SKIPPED, CHOSEN_BYTES = "number of result data files", "number of skipped data files", "total data file size (bytes)"

# Ask the REST API's SQL list for every query, oldest first. Without offset and
# length it gave only the first queries of the application: in the first dev run of
# compare_layouts, every query after about the 20th had no scan metrics.
SQL_LIST = "sql?details=true&planDescription=false&offset=0&length=100000"

# The settings that decide how Spark splits and shuffles the work (printed in every timed report).
SETTINGS = ("spark.sql.shuffle.partitions", "spark.sql.adaptive.enabled",
            "spark.sql.adaptive.coalescePartitions.enabled", "spark.sql.adaptive.advisoryPartitionSizeInBytes",
            "spark.sql.adaptive.skewJoin.enabled", "spark.sql.autoBroadcastJoinThreshold",
            "spark.sql.files.maxPartitionBytes", "spark.sql.files.openCostInBytes")
QUANTILES = (0.0, 0.5, 0.75, 1.0)  # task-time spread printed per stage: min, median, 75th percentile, max
TOP_STAGES = 8
MIB = 2 ** 20

STAGE_FIELDS = ("numTasks", "inputBytes", "inputRecords", "shuffleReadBytes", "shuffleWriteBytes",
                "memoryBytesSpilled", "diskBytesSpilled")


def _get(spark, path):
    context = spark.sparkContext
    url = f"{context.uiWebUrl}/api/v1/applications/{context.applicationId}/{path}"
    with urllib.request.urlopen(url, timeout=30) as response:
        return json.load(response)


def _group_jobs(spark, group, wait_seconds=10):
    """The finished jobs of a job group; waits briefly, since the UI records a job just after it ends."""
    deadline = time.monotonic() + wait_seconds
    while True:
        jobs = [j for j in _get(spark, "jobs") if j.get("jobGroup") == group]
        if jobs and all(j["status"] in ("SUCCEEDED", "FAILED") for j in jobs):
            return jobs
        if time.monotonic() > deadline:
            return jobs
        time.sleep(0.5)


def stage_totals(spark, group):
    """{field: total} over every stage attempt of the group's jobs (bytes, rows, tasks, shuffle, spill)."""
    jobs = _group_jobs(spark, group)
    totals = dict.fromkeys(STAGE_FIELDS, 0)
    for stage_id in sorted({s for job in jobs for s in job["stageIds"]}):
        for attempt in _get(spark, f"stages/{stage_id}"):
            for field in STAGE_FIELDS:
                totals[field] += attempt.get(field, 0) or 0
    totals["jobs"] = len(jobs)
    return totals


def scan_metrics(spark, group):
    """[(node name, {metric: value as shown})] for every scan node of the SQL queries that ran the group's jobs."""
    job_ids = {j["jobId"] for j in _group_jobs(spark, group)}
    scans = []
    for execution in _get(spark, SQL_LIST):
        ran = set(execution.get("successJobIds", [])) | set(execution.get("failedJobIds", []))
        if not ran & job_ids:
            continue
        for node in execution.get("nodes", []):
            if "Scan" in node.get("nodeName", ""):
                scans.append((node["nodeName"], {m["name"]: m["value"] for m in node.get("metrics", [])}))
    return scans


def setting(spark, key):
    """A Spark setting's value now, or 'not set'. No default is passed to conf.get: Spark checks a default against the setting's type."""
    try:
        return spark.conf.get(key)
    except Exception:
        return "not set"


def settings_text(spark):
    """'key=value; ...' for every setting in SETTINGS."""
    return "; ".join(f"{key}={setting(spark, key)}" for key in SETTINGS)


def stage_summary(spark, top=TOP_STAGES):
    """The completed stages of this application with the most task time, most first, each with its task-time spread.

    One dict per stage: id, attempt, name, tasks, task_seconds (all tasks
    added up), input, shuffle_read, shuffle_write and spill (bytes), and
    quantiles (seconds per task at QUANTILES, from the stage's task summary).
    """
    stages = sorted(_get(spark, "stages?status=complete"), key=lambda s: s.get("executorRunTime", 0), reverse=True)
    rows = []
    for stage in stages[:top]:
        sid, attempt = stage["stageId"], stage["attemptId"]
        summary = _get(spark, f"stages/{sid}/{attempt}/taskSummary?quantiles={','.join(map(str, QUANTILES))}")
        rows.append({
            "id": sid, "attempt": attempt, "name": stage.get("name", ""), "tasks": stage.get("numTasks", 0),
            "task_seconds": stage.get("executorRunTime", 0) / 1000, "input": stage.get("inputBytes", 0),
            "shuffle_read": stage.get("shuffleReadBytes", 0), "shuffle_write": stage.get("shuffleWriteBytes", 0),
            "spill": stage.get("memoryBytesSpilled", 0) + stage.get("diskBytesSpilled", 0),
            "quantiles": [ms / 1000 for ms in summary["executorRunTime"]],
        })
    return rows


def report_stages(report, spark):
    """Print stage_summary as a table; if the Spark UI cannot be read, say so (the job's result still stands)."""
    report.line(f"\n== Spark UI: the {TOP_STAGES} stages with the most task time (task seconds = all tasks added up; "
                f"per task: {' / '.join(f'{q:g}' for q in QUANTILES)} quantiles)")
    try:
        rows = stage_summary(spark)
    except Exception as error:
        report.line(f"  Spark UI figures could not be read: {type(error).__name__}: {error}")
        return
    report.line(f"  {'stage':>6} {'tasks':>6} {'task s':>8} {'per task s (min / median / p75 / max)':>38} "
                f"{'input MiB':>10} {'shuffle r/w MiB':>17} {'spill MiB':>10}  name")
    for r in rows:
        spread = " / ".join(f"{q:.2f}" for q in r["quantiles"])
        report.line(f"  {r['id']:>6} {r['tasks']:>6,} {r['task_seconds']:>8,.1f} {spread:>38} {r['input'] / MIB:>10,.1f} "
                    f"{r['shuffle_read'] / MIB:>8,.1f}/{r['shuffle_write'] / MIB:<8,.1f} {r['spill'] / MIB:>10,.1f}  "
                    f"{r['name'][:60]}")


def _number(text):
    return int(str(text).replace(",", ""))


def timed_query(spark, sql, table):
    """(rows, measures) of one run of sql; measures come from the Spark UI for the scan of table.

    measures: seconds (the query only), tasks, rows_read (every scan of the
    query, joins included), files_chosen, files_skipped and chosen_bytes (the
    scan of table), shuffle_bytes, spill_bytes; error is None, or why the UI
    figures are missing (the time still stands).
    """
    group = f"timed-{time.time_ns()}"
    spark.sparkContext.setJobGroup(group, "timed query")
    started = time.monotonic()
    rows = spark.sql(sql).collect()
    measures = {"seconds": time.monotonic() - started, "error": None}
    try:
        stages = stage_totals(spark, group)
        scan = next((m for node, m in scan_metrics(spark, group) if table in node), None)
        if scan is None:
            raise LookupError(f"no scan of {table} found in the Spark UI for this query")
        measures.update(tasks=stages["numTasks"], rows_read=stages["inputRecords"],
                        files_chosen=_number(scan[CHOSEN]), files_skipped=_number(scan[SKIPPED]),
                        chosen_bytes=_number(scan[CHOSEN_BYTES]), shuffle_bytes=stages["shuffleReadBytes"],
                        spill_bytes=stages["memoryBytesSpilled"] + stages["diskBytesSpilled"])
    except Exception as error:
        measures["error"] = f"{type(error).__name__}: {error}"
    return rows, measures
