"""Read what a finished query really did, from the running application's own Spark UI (REST API, /api/v1).

Used by the measurements to back a timing with evidence: for the jobs run
under one job group, the stages' input (bytes and rows the tasks read from
files), shuffle and spill, and the scan nodes' own metrics as the SQL tab
shows them (for an Iceberg scan, the data files chosen and skipped and their
total size). Values are taken as Spark reports them, never estimated.

The UI must be on (the lab's spark-defaults.conf sets spark.ui.port 4040).
If it cannot be read, the caller reports that the metrics are missing; the
timing itself still stands.
"""
import json
import time
import urllib.request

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
    for execution in _get(spark, "sql?details=true&planDescription=false"):
        ran = set(execution.get("successJobIds", [])) | set(execution.get("failedJobIds", []))
        if not ran & job_ids:
            continue
        for node in execution.get("nodes", []):
            if "Scan" in node.get("nodeName", ""):
                scans.append((node["nodeName"], {m["name"]: m["value"] for m in node.get("metrics", [])}))
    return scans
