"""Why a few read tasks of the full rebuild take far longer than the rest, from every task in the history server.

Read only. For each finished rebuild_all application started between --since
and --until (UTC), it lists the applications the server holds, then:
  - the stages that read the raw events (the stages with the largest input):
    every task's run time, rows and bytes read, spill and launch time (the
    task list is paged, and its length is checked against the stage's task
    count); the 10 slowest tasks beside the median task; how many tasks read
    at least 100 times the median task's rows; a rank correlation of run time
    with rows read (ties get their average rank); and whether the slow tasks
    set the stage's length: stage wall time against the summed task time over
    the 4 cores, and when each slow task started and ended within the stage;
  - every stage that reads shuffle data: the largest task's shuffle read
    against the median, and that task's run time against the stage's wall time.
    Rule fixed before the run: a stage shows data skew if the ratio is above 5
    and that task runs longer than 10 % of the stage.
It also lists the old-format raw files (row groups, codec, rows, bytes), since
a Parquet file splits only at row-group boundaries.

Start the history server first:  docker compose --profile history up -d spark-history
Run (spark container, plain Python, standard library and pyarrow only):
    docker compose exec spark python /home/jovyan/work/tools/task_list.py \
        --since 2026-12-17T11:00 --until 2026-12-17T12:20 --label history
Output is also saved to work/reports/task_list_history.txt.
"""
import argparse
import json
import statistics
import urllib.request
from datetime import datetime

import pyarrow.parquet as pq

from kloudkart import config
from kloudkart.reports import Report

SERVER = "http://spark-history:18080/api/v1"
APP_NAME = "rebuild_all"
CORES = 4
PAGE = 1000
SLOWEST = 10
MANY_ROWS = 100            # a task reads "many rows" at 100 times the median task's rows or more
SKEW_RATIO, SKEW_SHARE = 5, 0.10
MIB = 2 ** 20


def get(path):
    with urllib.request.urlopen(f"{SERVER}/{path}", timeout=120) as response:
        return json.load(response)


def moment(text):
    """The REST API's time text ('2026-12-17T11:02:40.123GMT') as a datetime."""
    return datetime.strptime(text.removesuffix("GMT"), "%Y-%m-%dT%H:%M:%S.%f")


def tasks_of(app, stage):
    """Every task of one stage attempt, paged, as the REST API gives them."""
    tasks, offset = [], 0
    while True:
        page = get(f"applications/{app}/stages/{stage['stageId']}/{stage['attemptId']}/taskList"
                   f"?offset={offset}&length={PAGE}")
        tasks += page
        if len(page) < PAGE:
            return tasks
        offset += PAGE


def ranks(values):
    """Ranks starting at 1, ties given their average rank."""
    order = sorted(range(len(values)), key=values.__getitem__)
    result, i = [0.0] * len(values), 0
    while i < len(order):
        j = i
        while j + 1 < len(order) and values[order[j + 1]] == values[order[i]]:
            j += 1
        for k in range(i, j + 1):
            result[order[k]] = (i + j) / 2 + 1
        i = j + 1
    return result


def rank_correlation(x, y):
    rx, ry = ranks(x), ranks(y)
    mx, my = statistics.mean(rx), statistics.mean(ry)
    top = sum((a - mx) * (b - my) for a, b in zip(rx, ry))
    bottom = (sum((a - mx) ** 2 for a in rx) * sum((b - my) ** 2 for b in ry)) ** 0.5
    return top / bottom if bottom else float("nan")


def stage_window(stage):
    start, end = moment(stage["firstTaskLaunchedTime"]), moment(stage["completionTime"])
    return start, (end - start).total_seconds()


def read_stage(report, app, stage):
    tasks = [t for t in tasks_of(app, stage) if t.get("status") == "SUCCESS"]
    start, wall = stage_window(stage)
    seconds = [t["duration"] / 1000 for t in tasks]
    rows = [t["taskMetrics"]["inputMetrics"]["recordsRead"] for t in tasks]
    median_rows = statistics.median(rows)
    report.line(f"\n  stage {stage['stageId']} ({stage['name'][:60]}): {stage['numTasks']:,} tasks in the stage, "
                f"{len(tasks):,} successful tasks read from the task list; input {stage['inputBytes'] / MIB:,.1f} MiB")
    report.line(f"    wall time {wall:,.1f} s; summed task time {sum(seconds):,.1f} s, over {CORES} cores "
                f"{sum(seconds) / CORES:,.1f} s; median task {statistics.median(seconds):.2f} s, "
                f"{median_rows:,.0f} rows")
    many = sum(r >= MANY_ROWS * max(median_rows, 1) for r in rows)
    report.line(f"    tasks reading at least {MANY_ROWS} times the median task's rows: {many} "
                f"(the history has 30 old-format files)")
    report.line(f"    rank correlation of run time with rows read: {rank_correlation(seconds, rows):.2f}; "
                f"with bytes read: "
                f"{rank_correlation(seconds, [t['taskMetrics']['inputMetrics']['bytesRead'] for t in tasks]):.2f}")
    report.line(f"    the {SLOWEST} slowest tasks:  seconds        rows   MiB read  rows / median  spill MiB  "
                f"started at  ended at (s into the stage)")
    for t in sorted(tasks, key=lambda t: t["duration"], reverse=True)[:SLOWEST]:
        m = t["taskMetrics"]
        began = (moment(t["launchTime"]) - start).total_seconds()
        report.line(f"    {'':<20} {t['duration'] / 1000:8.2f} {m['inputMetrics']['recordsRead']:>11,} "
                    f"{m['inputMetrics']['bytesRead'] / MIB:>10,.1f} "
                    f"{m['inputMetrics']['recordsRead'] / max(median_rows, 1):>14,.0f} "
                    f"{(m['memoryBytesSpilled'] + m['diskBytesSpilled']) / MIB:>10,.1f} "
                    f"{began:>11,.1f} {began + t['duration'] / 1000:>9,.1f}")


def shuffle_stages(report, app, stages):
    report.line(f"\n  stages reading shuffle data (data skew if the largest read is over {SKEW_RATIO} times the "
                f"median and that task runs over {SKEW_SHARE:.0%} of the stage's wall time):")
    for stage in stages:
        tasks = [t for t in tasks_of(app, stage) if t.get("status") == "SUCCESS"]
        reads = [t["taskMetrics"]["shuffleReadMetrics"]["remoteBytesRead"]
                 + t["taskMetrics"]["shuffleReadMetrics"]["localBytesRead"] for t in tasks]
        if not tasks:
            continue
        _, wall = stage_window(stage)
        largest = max(range(len(tasks)), key=reads.__getitem__)
        ratio = reads[largest] / max(statistics.median(reads), 1)
        share = tasks[largest]["duration"] / 1000 / wall if wall else 0
        verdict = "SKEW" if ratio > SKEW_RATIO and share > SKEW_SHARE else "even enough"
        report.line(f"    stage {stage['stageId']:>3}: {len(tasks):>4} tasks, largest read "
                    f"{reads[largest] / MIB:,.1f} MiB, median {statistics.median(reads) / MIB:,.1f} MiB, "
                    f"ratio {ratio:,.1f}; that task {tasks[largest]['duration'] / 1000:,.1f} s of a {wall:,.1f} s "
                    f"stage ({share:.0%}) -> {verdict}")


def old_files(report):
    folder = config.DATASETS["history"] / "clickstream"
    report.line("\n== Old-format raw files (year=/month= folders): row groups, codec, rows, size")
    for path in sorted(p for p in folder.rglob("*.parquet") if "year=" in str(p)):
        meta = pq.read_metadata(path)
        codecs = {meta.row_group(0).column(c).compression for c in range(meta.num_columns)}
        report.line(f"  {path.relative_to(folder)}: {meta.num_row_groups} row group(s), {', '.join(sorted(codecs))}, "
                    f"{meta.num_rows:,} rows, {path.stat().st_size / MIB:,.1f} MiB")


def main():
    global SERVER
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--since", required=True, help="UTC, e.g. 2026-12-17T11:00")
    parser.add_argument("--until", required=True, help="UTC, e.g. 2026-12-17T15:00")
    parser.add_argument("--server", default=SERVER)
    parser.add_argument("--label", default="history", help="report name: task_list_<label>.txt")
    args = parser.parse_args()
    SERVER = args.server
    since, until = (datetime.fromisoformat(t) for t in (args.since, args.until))
    with Report("task_list", args.label) as report:
        apps = get("applications?status=completed")
        report.line(f"History server {SERVER}: {len(apps)} finished applications held")
        chosen = [a for a in apps if a["name"] == APP_NAME
                  and since <= moment(a["attempts"][0]["startTime"]) < until]
        for a in sorted(chosen, key=lambda a: a["attempts"][0]["startTime"]):
            report.line(f"  {a['id']}  {a['name']}  started {a['attempts'][0]['startTime']}  "
                        f"{a['attempts'][0]['duration'] / 1000:,.0f} s")
        if not chosen:
            report.line(f"No {APP_NAME} application started from {since} to before {until}: nothing to read.")
        for a in sorted(chosen, key=lambda a: a["attempts"][0]["startTime"]):
            stages = get(f"applications/{a['id']}/stages?status=complete")
            largest = max(s["inputBytes"] for s in stages)
            report.line(f"\n== {a['id']} (started {a['attempts'][0]['startTime']}): the stages that read "
                        f"{largest / MIB:,.1f} MiB of raw events")
            for stage in sorted((s for s in stages if s["inputBytes"] == largest), key=lambda s: s["stageId"]):
                read_stage(report, a["id"], stage)
            shuffle_stages(report, a["id"], sorted((s for s in stages if s["shuffleReadBytes"] > 0),
                                                   key=lambda s: s["stageId"]))
        old_files(report)


if __name__ == "__main__":
    main()
