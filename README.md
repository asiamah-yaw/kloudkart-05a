# Kloud Kart: two years of promotion history (Lab 05A)

- **Author:** Yaw Omari Asiamah
- **Course:** DE05 Big Data and Processing Foundations, Lab 05A
- **Last updated:** 2026-12-16

A batch pipeline that turns Kloud Kart's two years of storefront exports into curated, correctable Iceberg tables, measures whether the job needs distributed processing at all, and reports what each promotion actually did. The brief is summarised in [LAB_README.md](LAB_README.md) (the lab's own README, unchanged).

## Where everything is

Status is updated in the same commit as the work it describes. Deliverables without a link do not exist yet.

| Deliverable | File | Status |
|---|---|---|
| 1. Data diagnosis | [data_findings.md](data_findings.md) | In progress: first pass (12 findings ranked, 17 things that look wrong but are fine, 5 that cannot be verified), every one tested on the full history ([work/reports/diagnosis_history.txt](work/reports/diagnosis_history.txt) for leads 1 to 24, [work/reports/diagnosis_only_25_history.txt](work/reports/diagnosis_only_25_history.txt) for lead 25); reconciliation to the curated tables added once the pipeline has built them |
| 2. Pipeline: full rebuild | [work/jobs/rebuild_all.py](work/jobs/rebuild_all.py) | Done on the full history: one run took 18 min 57 s ([work/reports/rebuild_all_history.txt](work/reports/rebuild_all_history.txt)), every source reconciles, and all 16 rule checks pass ([work/reports/check_curated_history.txt](work/reports/check_curated_history.txt)). Repeat timings for the 20-minute target: not yet done |
| 2. Pipeline: one month reprocessed on its own | [work/jobs/reprocess_month.py](work/jobs/reprocess_month.py) | Done and correct on the full history: November 2024 and March 2026 each equal the full rebuild exactly, other months untouched ([work/reports/check_month_equals_rebuild_2024-11_history.txt](work/reports/check_month_equals_rebuild_2024-11_history.txt), [work/reports/check_month_equals_rebuild_2026-03_history.txt](work/reports/check_month_equals_rebuild_2026-03_history.txt)). **3-minute target not met yet:** 212 s and 191 s on the stopwatch ([work/reports/wallclock_history.txt](work/reports/wallclock_history.txt)); tuning is part of the measurement report |
| 2. Pipeline: promotion-performance table | [work/jobs/build_promotion_performance.py](work/jobs/build_promotion_performance.py) | Done on the full history: 74 promotions, each with and without the bulk account, against the same hours on the same weekday in up to four earlier weeks ([work/reports/build_promotion_performance_history.txt](work/reports/build_promotion_performance_history.txt)); 9 of 9 checks pass, including independent recounts of three promotions ([work/reports/check_promotion_performance_history.txt](work/reports/check_promotion_performance_history.txt)) |
| 2. Pipeline: table maintenance | work/jobs/ | Not started |
| 3. Decision notes (4 to 6 ADRs) | decisions/ | Not started |
| 4. Measurement report | runtime_report.md | Not started |
| 5. Memo to Nana | client_memo.md | Not started |
| 6. Improvement beyond the brief | improvement.md | Not started |
| Recovery runbook | [runbooks/recovery.md](runbooks/recovery.md) | Written before the drills: telling whether a run finished, recovering a stopped run, putting a table back, leftover files, re-running one month and a changed export. Sections 1 to 4 rehearsed on the dev copy (record at the end of the runbook); the month command in section 5 proven on the full history |
| Post-mortems | postmortems/ | None yet |
| Versions and environment | [VERSIONS.md](VERSIONS.md) | Recorded for the lab machine and the containers; every Iceberg operation the pipeline uses tested on them ([work/reports/smoke_test_lab.txt](work/reports/smoke_test_lab.txt)) |
| Raw data checks, profiles and diagnosis, with their output | [work/checks/](work/checks/), [work/jobs/](work/jobs/), [work/diagnosis/](work/diagnosis/), [work/reports/](work/reports/) | Done for the raw exports |

## Repository layout

| Path | What it holds | Where it runs |
|---|---|---|
| `docker-compose.yml`, `spark-defaults.conf`, `generate_history.py`, `analyst_promo_report.py`, `.env.example`, `LAB_README.md` | The lab bundle, byte for byte as delivered (checksums in [VERSIONS.md](VERSIONS.md)) | Read by Docker |
| `docker-compose.override.yml` | One addition to the bundle's compose file: lets scripts import the shared `kloudkart` and `diagnosis` packages | Read by Docker automatically |
| `work/` | All code, and the only repo folder the Spark container sees (mounted at `/home/jovyan/work`) | Inside the spark container |
| `work/kloudkart/` | Shared code, each thing defined once: paths, schemas, the Spark session, the schema contract, reading the raw exports, report files, times and months (`times.py`), PASS / FAIL / ERROR lines for checks (`checklist.py`), the facts the diagnosis proved (`findings.py`), the approved cleaning rules (`rules.py`), table names, layouts and how to find a table's snapshots (`tables.py`), the run log and reconciliation (`runlog.py`), the rejected-rows table (`rejects.py`), the cleaning steps (`clean_events.py`, `clean_orders.py`, `corrections.py`), the promotion-performance method (`promo_performance.py`), and the check for a job already running (`guards.py`) | Imported by jobs, checks, tools and the diagnosis |
| `work/diagnosis/` | The investigation of the raw exports, one module per subject (events, orders, products, promotions, corrections, checks before cleaning); each lead is one exact test | Run by `work/jobs/run_diagnosis.py` |
| `work/jobs/` | One script per job | Inside the container |
| `work/checks/` | Checks that prove an assumption and exit with status 1 if it fails | Inside the container |
| `work/tools/` | Run around real jobs: the smoke test, which tries every Iceberg operation the pipeline uses on throwaway tables and removes them afterwards, and `table_state.py`, which shows (read only) whether runs finished and which version of each table readers see, as used by [runbooks/recovery.md](runbooks/recovery.md) | Inside the container |
| `work/reports/` | Saved output of checks, jobs and tools, one file per job and dataset (and per month for the month commands), each with a header saying when and how it ran and the container's CPU and memory limits | Written by the container |
| `runbooks/` | What to do when something goes wrong, written and rehearsed before the incident drills | Read by a person |

The generated exports, the Iceberg warehouse and the Spark event logs live in Docker volumes (`kk-data`, `kk-lake`), never in this repository.

## Setup on a new machine

Tested on AMALITECH-PC-GHA-10605 (Microsoft Windows 11 Business, Docker Desktop with WSL 2). Commands are PowerShell; on macOS or Linux use `cp` instead of `Copy-Item`.

1. Requirements: Docker with Compose v2, at least 4 CPUs and 8 GB of memory available to Docker (check with `docker info`), about 15 GB of free disk, Git, and Python 3.9 or newer.
2. Clone into a folder named `kloudkart-05a` and keep that name. Docker Compose names the data volumes after the folder, so a renamed folder starts with empty volumes.
   ```powershell
   git clone https://github.com/asiamah-yaw/kloudkart-05a.git
   cd kloudkart-05a
   ```
3. Create your own `.env`. It is ignored by Git and is the only place a secret is written.
   ```powershell
   Copy-Item .env.example .env
   python -c "import secrets; print(secrets.token_urlsafe(32))"
   ```
   In `.env`, set `COHORT` to the cohort you were given, and `JUPYTER_TOKEN` to the random string printed above (no quotes).
4. Start the containers. The first start downloads an image of about 7 GB.
   ```powershell
   docker compose up -d
   docker compose ps -a
   ```
   Expected: `iceberg-jar` shows `Exited (0)` (it downloaded and verified the Iceberg jar) and `spark` shows `Up (healthy)`.
5. Generate the exports. The cohort is read from `.env` inside the container. The dev copy (2 % of the volume) is for building and testing code; every reported number comes from the full history.
   ```powershell
   docker compose exec spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort $COHORT --out /home/jovyan/data/dev --scale 0.02'
   docker compose exec spark bash -c 'python /home/jovyan/tools/generate_history.py --cohort $COHORT --out /home/jovyan/data/history'
   ```
   The generator refuses to write into a folder that is not empty. The same cohort and scale always produce the same data.

## Run order

Every command runs inside the container, so it is the same on Windows, macOS and Linux. Scripts that use Spark run with `spark-submit`; plain `python` cannot import PySpark in this image. Every check, job and tool exits with status 1 if anything it tests fails.

| Step | Command | What it proves | Output |
|---|---|---|---|
| 1 | `docker compose exec spark spark-submit /home/jovyan/work/checks/check_imports.py` | The shared package and its schemas import under `spark-submit` | Screen only |
| 2 | `docker compose exec spark python /home/jovyan/work/jobs/profile_schemas.py --dataset history` | Which schemas the raw Parquet files really have, read from their footers | [work/reports/profile_schemas_history.txt](work/reports/profile_schemas_history.txt) |
| 3 | `docker compose exec spark spark-submit /home/jovyan/work/checks/check_raw_contract.py --dataset history` | Every raw file has the expected type, folder and schema, and Spark reads every raw row | [work/reports/check_raw_contract_history.txt](work/reports/check_raw_contract_history.txt) |
| 4 | `docker compose exec spark spark-submit /home/jovyan/work/jobs/profile_values.py --dataset history` | What the values in every raw source look like: missing values, ranges, every value of short lists, and the month each row happened against the folder it arrived in. This is where the diagnosis leads came from | [work/reports/profile_values_history.txt](work/reports/profile_values_history.txt) |
| 5 | `docker compose exec spark spark-submit /home/jovyan/work/jobs/run_diagnosis.py --dataset history` | Each diagnosis lead tested with an exact number: a problem confirmed, or shown not to be one. `--leads 1,7` runs only the leads named | [work/reports/diagnosis_history.txt](work/reports/diagnosis_history.txt) (leads 1 to 24); lead 25 with `--leads 25`: [work/reports/diagnosis_only_25_history.txt](work/reports/diagnosis_only_25_history.txt) |
| 6 | `docker compose exec spark spark-submit /home/jovyan/work/tools/smoke_test.py` | Spark 4.1.2 and Iceberg 1.11 support every operation the pipeline needs (create and replace a partitioned table keeping its history, replace one source's rejected rows, MERGE as its own commit, find a snapshot's parent, read the table as it was before, replace one month of a table). Runs on throwaway tables, which it removes; it only reads the dev and history tables and fails if any of them changed. Run it before every real run | [work/reports/smoke_test_lab.txt](work/reports/smoke_test_lab.txt) |
| 7 | `docker compose exec spark spark-submit /home/jovyan/work/jobs/rebuild_all.py --dataset history` | Rebuilds every curated table from the complete history and times each stage against the 20-minute target. It stops unless, for every source, raw rows = curated rows + rejected rows, and records the counts and the reason for every rejected row in `ops.reconciliation`. Finance's corrections are applied as their own commit, with the snapshot before and after printed for an auditor. Progress and outcome are logged in `ops.run_log` | [work/reports/rebuild_all_history.txt](work/reports/rebuild_all_history.txt) |
| 8 | `docker compose exec spark spark-submit /home/jovyan/work/checks/check_curated.py --dataset history` | The curated tables keep every approved rule: one check per decision, covering event types, prices in cedis, guests, the two-year window, one row per event and per order line, the app time correction, the settled and bulk-account flags, Finance's corrections, and the snapshot before them (found from the last full rebuild, so later month runs cannot hide it). A check that cannot run reports ERROR and the others still run. Run it after step 7 and after step 11; the rebuild counts as successful only when every check passes | [work/reports/check_curated_history.txt](work/reports/check_curated_history.txt) |
| 9 | `docker compose exec spark spark-submit /home/jovyan/work/jobs/build_promotion_performance.py --dataset history` | Builds `lake.kk.promotion_performance` from the curated tables: for every promotion, views, cart adds, purchases, orders and revenue net of discount inside its window, against the same hours on the same weekday in up to four earlier weeks (weeks with another promotion, or on the days the shop was closed, left out), with the lift in percent, once with and once without the bulk account | [work/reports/build_promotion_performance_history.txt](work/reports/build_promotion_performance_history.txt) |
| 10 | `docker compose exec spark spark-submit /home/jovyan/work/checks/check_promotion_performance.py --dataset history` | The table against an independent recalculation: the comparison weeks of every promotion worked out again in plain Python, three promotions recounted window by window with simple filters, the window boundaries tested on rows made by hand, and rules every row must keep | [work/reports/check_promotion_performance_history.txt](work/reports/check_promotion_performance_history.txt) |
| 11 | `docker compose exec spark spark-submit /home/jovyan/work/jobs/reprocess_month.py --dataset history --month 2026-03` | Rebuilds one month of events and order lines from the raw exports with the same cleaning code as step 7, and replaces only that month in each table, in one commit per table; reads only the clickstream folders that can hold the month (events arrive at most 7 days late), applies Finance's corrections in the same write, and compares the month's rejected rows with the rejected table. Times itself against the 3-minute target | `work/reports/reprocess_month_<month>_history.txt`, e.g. [work/reports/reprocess_month_2026-03_history.txt](work/reports/reprocess_month_2026-03_history.txt) |
| 12 | `docker compose exec spark spark-submit /home/jovyan/work/checks/check_month_equals_rebuild.py --dataset history --month 2026-03` | The month's rows are exactly those of the last full rebuild (compared row by row, both ways), and every other month has the same number of rows as then. Run it after step 11, then step 8 | `work/reports/check_month_equals_rebuild_<month>_history.txt`, e.g. [work/reports/check_month_equals_rebuild_2026-03_history.txt](work/reports/check_month_equals_rebuild_2026-03_history.txt) |

Use `--dataset dev` instead of `--dataset history` while developing. Only reports from the full history, and the smoke test's report, are committed. When something goes wrong, start with [runbooks/recovery.md](runbooks/recovery.md).

## Rules this repository follows

- The raw exports are read-only evidence: nothing here modifies, moves or deletes what the generator wrote.
- Every source is read with an explicit schema, checked against the files' own footers before Spark reads them.
- No Python UDFs over events or order lines.
- Every curated table is written in one atomic commit, so a run stopped part way never leaves half a table.
- No secret anywhere except `.env`.
- Every number in a report comes from a file in `work/reports/` produced on the full history, on the machine and container limits stated in [VERSIONS.md](VERSIONS.md).

## Use of AI

Claude was used to explain concepts, review and draft code and documents, and argue against my decisions; every command was run, and every result checked, by me on the lab machine.
