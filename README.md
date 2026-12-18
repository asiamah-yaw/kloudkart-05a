# Kloud Kart: two years of promotion history (Lab 05A)

- **Author:** Yaw Omari Asiamah
- **Course:** DE05 Big Data and Processing Foundations, Lab 05A
- **Last updated:** 2026-12-17

A batch pipeline that turns Kloud Kart's two years of storefront exports into curated, correctable Iceberg tables, measures whether the job needs distributed processing at all, and reports what each promotion actually did. The brief is summarised in [LAB_README.md](LAB_README.md) (the lab's own README, unchanged).

Evidence IDs (E-0xx) refer to [evidence/register.md](evidence/register.md); decision IDs (DR-xx) to [decisions/register.md](decisions/register.md). Every measurement was taken in the provided containers at their pinned limits: Spark 4 CPUs and 6 GiB, the Pandas baseline 2 CPUs and 2 GiB.

## Where everything is

| Deliverable | File | Status |
|---|---|---|
| 1. Data diagnosis | [data_findings.md](data_findings.md) | Final: 12 findings ranked by danger to the promotion numbers, 17 things that look wrong but are fine, 5 that cannot be verified; every raw row reconciled to the curated and rejected tables. Tests: [work/reports/diagnosis_history.txt](work/reports/diagnosis_history.txt) (leads 1 to 24), [work/reports/diagnosis_only_25_history.txt](work/reports/diagnosis_only_25_history.txt) (lead 25) |
| 2. Pipeline: full rebuild | [work/jobs/rebuild_all.py](work/jobs/rebuild_all.py) | Done. Three runs on the final code and layout: 1,095, 1,181 and 1,130 s, **20-minute target met**, slowest 19 s under (E-061). Every source reconciles; every rule check passes ([work/reports/check_curated_history.txt](work/reports/check_curated_history.txt)) |
| 2. Pipeline: one month on its own | [work/jobs/reprocess_month.py](work/jobs/reprocess_month.py) | Done. **3-minute target met**: December 2025, the largest month, median 130 s, slowest 138 s (E-059); August 2025, the slowest month: median 145 s, slowest 147 s in one session (E-058) and 148 to 167 s in a later one (E-074); slowest run 167 s. A month equals the full rebuild row for row ([work/reports/check_month_equals_rebuild_2025-12_history.txt](work/reports/check_month_equals_rebuild_2025-12_history.txt)) |
| 2. Pipeline: promotion-performance table | [work/jobs/build_promotion_performance.py](work/jobs/build_promotion_performance.py) | Done: 74 promotions, each with and without the large account, 9 of 9 checks including independent recounts (E-039, [work/reports/check_promotion_performance_history.txt](work/reports/check_promotion_performance_history.txt)) |
| 2. Pipeline: table maintenance | [work/jobs/maintain_tables.py](work/jobs/maintain_tables.py), [runbooks/maintenance.md](runbooks/maintenance.md) | Done on the full history: compaction (events 85 files to 730 day files, same rows), snapshot expiry keeping every tag, leftover files listed and removed, ops tables compacted (E-051, E-052, [work/reports/maintain_tables_history.txt](work/reports/maintain_tables_history.txt)). Snapshot expiry and orphan clean-up shown on the experiment table: 31 snapshots to 3, 29 manifest lists removed, 3 orphan files removed ([work/reports/maintain_tables_experiment.txt](work/reports/maintain_tables_experiment.txt), E-052); on the history no snapshot was old enough to expire yet. |
| 2. Mid-lab changes, without rebuilding history | [work/jobs/evolve_layout.py](work/jobs/evolve_layout.py), [work/jobs/add_correction_reason.py](work/jobs/add_correction_reason.py) | Done in place: events changed from month to day partitions with nothing rewritten (E-048); every corrected line carries Finance's reason, one partition rewritten, no number moved (E-050) |
| 3. Decision notes | [ADR-001](decisions/ADR-001-distributed-processing.md), [ADR-002](decisions/ADR-002-curated-table-layout.md), [ADR-003](decisions/ADR-003-duplicates-and-corrections.md), [ADR-004](decisions/ADR-004-uneven-work-across-tasks.md), [ADR-005](decisions/ADR-005-promotion-lift-method.md), [ADR-006](decisions/ADR-006-app-order-time-correction.md) | Final: distributed processing, table layout, duplicates and corrections, uneven work across tasks, the promotion lift method, app order time correction |
| 4. Measurement report | [runtime_report.md](runtime_report.md) | Final: Pandas fails above 0.0275 of the history (E-043); DuckDB gives Spark's figures on today's volume and runs out of memory at triple (E-046, E-067, E-068); Spark UI evidence, tuning rows, layout and compression experiments; both targets held |
| 5. Memo to Nana | [client_memo.md](client_memo.md) | Final, one page |
| 6. Improvement beyond the brief | [improvement.md](improvement.md), [work/app/promotion_page.py](work/app/promotion_page.py) | Built: a read-only promotion page for Nana, shown running on the lab machine (E-075, [screenshot](work/reports/ui/ui_08a_promotion_page_top.png)) |
| Recovery runbook | [runbooks/recovery.md](runbooks/recovery.md) | Written before the instructor's drills, which have not happened yet. Our own practice runs: drill 1 twice on the dev copy with real kills (E-037, E-053); the changed-export guard proven on copies (E-038) |
| Post-mortems | `postmortems/` | None yet: the instructor's two incident drills have not happened; a post-mortem is written within a day of each. Our own practice runs of both drills are recorded in `runbooks/recovery.md` (Rehearsal record) and E-037, E-053, E-038. |
| Evidence and decision registers | [evidence/register.md](evidence/register.md), [decisions/register.md](decisions/register.md) | Every measurement with its command and date; every decision with its reason, alternative and evidence |
| Versions and environment | [VERSIONS.md](VERSIONS.md) | The lab machine, the containers, the bundle checksums, and the two added packages (DuckDB 1.5.6, Streamlit 1.68.0) with their install commands |

## Repository layout

| Path | What it holds | Where it runs |
|---|---|---|
| `docker-compose.yml`, `spark-defaults.conf`, `generate_history.py`, `analyst_promo_report.py`, `.env.example`, `LAB_README.md` | The lab bundle, byte for byte as delivered (checksums in [VERSIONS.md](VERSIONS.md)) | Read by Docker |
| `docker-compose.override.yml` | One addition to the bundle's compose file: sets `PYTHONPATH` so scripts can import the shared packages. Docker Compose merges it automatically with `docker compose ...`; it is skipped only if you pass `-f docker-compose.yml` | Read by Docker |
| `data_findings.md`, `runtime_report.md`, `client_memo.md`, `improvement.md` | The written deliverables | Read by a person |
| `decisions/` | The six ADRs and the decision register | Read by a person |
| `evidence/` | The evidence register | Read by a person |
| `runbooks/` | What to do when something goes wrong (`recovery.md`) and how to maintain the tables (`maintenance.md`) | Read by a person |
| `work/` | All code, and the only repo folder the containers see (mounted at `/home/jovyan/work`) | Inside the containers |
| `work/kloudkart/` | Shared code, each thing defined once: paths and datasets, schemas, the Spark session, the schema contract, reading the raw exports, reports, times and months, check lines, proven facts (`findings.py`), approved cleaning rules (`rules.py`), table names and layouts (`tables.py`), the run log and reconciliation, rejected rows, the cleaning steps, Finance's corrections, the promotion method, maintenance, Spark UI metrics, and the guard against two jobs at once | Imported by jobs, checks and tools |
| `work/diagnosis/` | The investigation of the raw exports, one module per subject; each lead is one exact test | Run by `work/jobs/run_diagnosis.py` |
| `work/jobs/` | One script per job: profiles, diagnosis, rebuild, month, promotion table, maintenance, the mid-lab changes, figure export, and the measurement jobs | Spark container (Pandas and DuckDB jobs: pandas container) |
| `work/checks/` | Checks that prove an assumption and exit with status 1 if it fails | Spark container |
| `work/tools/` | Run around real jobs: `smoke_test.py` (every Iceberg operation the pipeline uses, on throwaway tables), `table_state.py` (read only: did runs finish, which version readers see), `run_all.sh` (the rebuild path in one command), `task_list.py` (read only: per-task figures from the Spark history server) | Spark container |
| `work/single_machine/` | The DuckDB alternative to Spark, with the same cleaning rules | Pandas container |
| `work/app/` | The promotion page for Nana | Pandas container |
| `work/reports/` | Saved output of every check, job and tool, one file per job and dataset, each with a header saying when and how it ran and the container's limits; `work/reports/ui/` holds the Spark UI and page screenshots. A job overwrites its own report each time it runs, so a file without a run number is always the latest run; for repeated timed runs each report was also copied to a name with a run number, for example `rebuild_all_run1_history.txt` or `reprocess_month_2025-12_triple_run3.txt`. | Written by the containers |

The generated exports, the Iceberg warehouse and the Spark event logs live in Docker volumes (`kk-data`, `kk-lake`), never in this repository. The added packages live in `work/.deps/`, which Git ignores.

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
6. Only for the DuckDB comparison and the promotion page: install DuckDB 1.5.6 and Streamlit 1.68.0 into `work/.deps/` with the two commands in [VERSIONS.md](VERSIONS.md). Both are declared in requirements files: [work/single_machine/requirements.txt](work/single_machine/requirements.txt) and [work/app/requirements.txt](work/app/requirements.txt) (Streamlit with every package it brings).

## Run order

Every command runs inside a container, so it is the same on Windows, macOS and Linux. Scripts that use Spark run with `spark-submit`; plain `python` cannot import PySpark in this image. Every check, job and tool exits with status 1 if anything it tests fails. Use `--dataset dev` instead of `--dataset history` while developing; reports made on the dev copy for building and testing are not committed (`.gitignore`); committed reports are those from the full history, the lab-wide checks (`*_lab.txt`), the triple-volume copy, and the Pandas and DuckDB measurement runs at every scale, including 0.02. When something goes wrong, start with [runbooks/recovery.md](runbooks/recovery.md).

### A. Check the raw exports and diagnose them

| Step | Command | What it proves | Output |
|---|---|---|---|
| A1 | `docker compose exec spark spark-submit /home/jovyan/work/checks/check_imports.py` | The shared packages and schemas import under `spark-submit` | Screen only |
| A2 | `docker compose exec spark python /home/jovyan/work/jobs/profile_schemas.py --dataset history` | Which schemas the raw Parquet files really have, read from their footers | [work/reports/profile_schemas_history.txt](work/reports/profile_schemas_history.txt) |
| A3 | `docker compose exec spark spark-submit /home/jovyan/work/checks/check_raw_contract.py --dataset history` | Every raw file has the expected type, folder and schema, and Spark reads every raw row | [work/reports/check_raw_contract_history.txt](work/reports/check_raw_contract_history.txt) |
| A4 | `docker compose exec spark spark-submit /home/jovyan/work/checks/check_contract_guard.py` | A changed export (renamed, dropped or retyped column, a stray file or folder) stops the read and names the file; tested on copies, the raw exports are only read | [work/reports/check_contract_guard_lab.txt](work/reports/check_contract_guard_lab.txt) |
| A5 | `docker compose exec spark spark-submit /home/jovyan/work/jobs/profile_values.py --dataset history` | What the values in every raw source look like; where the diagnosis leads came from | [work/reports/profile_values_history.txt](work/reports/profile_values_history.txt) |
| A6 | `docker compose exec spark spark-submit /home/jovyan/work/jobs/run_diagnosis.py --dataset history` | Each diagnosis lead tested with an exact number. `--leads 25` runs lead 25 only | [work/reports/diagnosis_history.txt](work/reports/diagnosis_history.txt), [work/reports/diagnosis_only_25_history.txt](work/reports/diagnosis_only_25_history.txt) |

### B. Build the curated tables

Steps B1 to B8 run in one command, which stops at the first step that fails (on the history an estimate of about 25 minutes: the rebuild alone took 1,095 to 1,181 s, E-061; the whole command was timed only on dev, 442 s for B1 to B6, E-073, and 544 s for B1 to B8, E-079):

```powershell
docker compose exec spark bash /home/jovyan/work/tools/run_all.sh history
```

| Step | Command | What it proves | Output |
|---|---|---|---|
| B1 | `docker compose exec spark spark-submit /home/jovyan/work/tools/smoke_test.py` | Every Iceberg operation the pipeline uses works on these versions, on throwaway tables it removes afterwards; fails if a dev or history table changed. Run it before every real run | [work/reports/smoke_test_lab.txt](work/reports/smoke_test_lab.txt) |
| B2 | `docker compose exec spark spark-submit /home/jovyan/work/jobs/rebuild_all.py --dataset history` | Rebuilds every curated table, each in one atomic commit, events by day and order lines by month. After writing each table, counts its rows and stops the run unless raw rows = curated + rejected for that source; a stopped run is logged as failed, `table_state.py` (B6) flags any table written after the last successful run, and `runbooks/recovery.md` section 4 puts it back. Applies Finance's corrections with their reasons as their own commit; times each stage | [work/reports/rebuild_all_history.txt](work/reports/rebuild_all_history.txt) |
| B3 | `docker compose exec spark spark-submit /home/jovyan/work/checks/check_curated.py --dataset history` | Every approved rule holds on the curated tables, one check per decision | [work/reports/check_curated_history.txt](work/reports/check_curated_history.txt) |
| B4 | `docker compose exec spark spark-submit /home/jovyan/work/jobs/build_promotion_performance.py --dataset history` | Builds `lake.kk.promotion_performance`: every promotion against the same hours on the same weekday in up to four earlier ordinary weeks, with and without the large account | [work/reports/build_promotion_performance_history.txt](work/reports/build_promotion_performance_history.txt) |
| B5 | `docker compose exec spark spark-submit /home/jovyan/work/checks/check_promotion_performance.py --dataset history` | The table against an independent recalculation | [work/reports/check_promotion_performance_history.txt](work/reports/check_promotion_performance_history.txt) |
| B6 | `docker compose exec spark spark-submit /home/jovyan/work/tools/table_state.py --dataset history` | Read only: every run finished, which snapshot readers see, every tag present | [work/reports/table_state_history.txt](work/reports/table_state_history.txt) |
| B7 | `docker compose exec spark spark-submit /home/jovyan/work/jobs/maintain_tables.py --dataset history` | Compacts small files, expires old snapshots while keeping every tag, tags the latest before-corrections snapshot, runs Iceberg's orphan clean-up | [work/reports/maintain_tables_history.txt](work/reports/maintain_tables_history.txt) |
| B8 | `docker compose exec spark spark-submit /home/jovyan/work/jobs/export_reference_figures.py --dataset history` | Exports every reconciliation, monthly and promotion figure to a plain file, for the DuckDB comparison and the promotion page | [work/reports/figures_spark_history.csv](work/reports/figures_spark_history.csv) |

### C. Reprocess one month

| Step | Command | What it proves | Output |
|---|---|---|---|
| C1 | `docker compose exec spark spark-submit /home/jovyan/work/jobs/reprocess_month.py --dataset history --month 2025-12` | Rebuilds one month with the same cleaning code and replaces only that month, one commit per table; times itself against 3 minutes | [work/reports/reprocess_month_2025-12_history.txt](work/reports/reprocess_month_2025-12_history.txt) |
| C2 | `docker compose exec spark spark-submit /home/jovyan/work/checks/check_month_equals_rebuild.py --dataset history --month 2025-12` | The month equals the last full rebuild row for row, and every other month is unchanged. Then run B3 | [work/reports/check_month_equals_rebuild_2025-12_history.txt](work/reports/check_month_equals_rebuild_2025-12_history.txt) |

### D. The mid-lab changes, applied in place to tables built before them

A fresh rebuild (B2) already writes events by day and Finance's reasons, so these two jobs are only for tables built before the change. Both were run on the history once.

| Step | Command | What it proves | Output |
|---|---|---|---|
| D1 | `docker compose exec spark spark-submit /home/jovyan/work/jobs/evolve_layout.py --dataset history` | Events change from month to day partitions with the current snapshot and every file unchanged | [work/reports/evolve_layout_history.txt](work/reports/evolve_layout_history.txt) |
| D2 | `docker compose exec spark spark-submit /home/jovyan/work/jobs/add_correction_reason.py --dataset history` | Adds `correction_reason` and fills it on every corrected line; one partition rewritten; totals unchanged | [work/reports/add_correction_reason_history.txt](work/reports/add_correction_reason_history.txt) |
| D3 | `docker compose exec spark spark-submit /home/jovyan/work/checks/check_same_as_tag.py --dataset history --table order_lines --tag m2_before_rebuild` | A table has the same rows, on every column, as at a tagged snapshot | [work/reports/check_same_as_tag_order_lines_history.txt](work/reports/check_same_as_tag_order_lines_history.txt) |

### E. Measurements for the runtime report

| What | Command | Output |
|---|---|---|
| Pandas baseline (E-043). Smaller copies are made with `generate_history.py --scale <x> --out /home/jovyan/data/scale_<x>` | `docker compose --profile baseline run --rm --entrypoint python pandas /home/jovyan/work/jobs/measure_pandas_baseline.py --data history` (or `--data scale_0.0275`) | [work/reports/pandas_baseline_runs.csv](work/reports/pandas_baseline_runs.csv) |
| DuckDB on the full history (E-046); needs B8 first | `docker compose --profile baseline run --rm --entrypoint python pandas /home/jovyan/work/jobs/measure_duckdb.py --data history --reference history` | [work/reports/measure_duckdb_scale_1.txt](work/reports/measure_duckdb_scale_1.txt) |
| Month and day layouts compared (E-062) | `docker compose exec spark spark-submit /home/jovyan/work/jobs/compare_layouts.py --dataset history` | [work/reports/compare_layouts_history.txt](work/reports/compare_layouts_history.txt) |
| Small files against compacted files (E-052) | `docker compose exec spark spark-submit /home/jovyan/work/jobs/layout_experiment.py --dataset history --build`, then `--measure small-files`, then `--measure compacted` | [work/reports/layout_experiment_small-files_history.txt](work/reports/layout_experiment_small-files_history.txt), [work/reports/layout_experiment_compacted_history.txt](work/reports/layout_experiment_compacted_history.txt) |
| Compression codecs (E-070) | `docker compose exec spark spark-submit /home/jovyan/work/jobs/compare_codecs.py --dataset history` | [work/reports/compare_codecs_history.txt](work/reports/compare_codecs_history.txt) |
| Triple volume (E-063 to E-066) | `docker compose exec spark spark-submit /home/jovyan/work/jobs/make_triple.py`, then B2 to B5 and B8 with `--dataset triple`, then `docker compose exec spark python /home/jovyan/work/checks/check_triple.py`. The triple data was removed afterwards to free 12 GB (E-069) | [work/reports/rebuild_all_triple.txt](work/reports/rebuild_all_triple.txt), [work/reports/check_triple_triple.txt](work/reports/check_triple_triple.txt) |
| Per-task figures from the Spark history server (E-071) | `docker compose --profile history up -d spark-history`, then `docker compose exec spark python /home/jovyan/work/tools/task_list.py --since 2026-12-17T11:00 --until 2026-12-17T12:20 --label history` (`--since` and `--until` are the UTC time window of the Spark runs to read from the history server; the times shown are those of the three history rebuilds in E-061. For your own runs, take the window from the start and end times that `table_state.py` (B6) lists under "Recent runs", or from the `# started` line of each job's report) | [work/reports/task_list_history.txt](work/reports/task_list_history.txt) |

Timed runs were taken with nothing else heavy running and a stopwatch around each command ([work/reports/wallclock_history.txt](work/reports/wallclock_history.txt)).

### F. The promotion page

Needs B8 and the Streamlit install from [VERSIONS.md](VERSIONS.md). The port is bound to this machine only. The server and theme settings are in [work/app/.streamlit/config.toml](work/app/.streamlit/config.toml), which Streamlit reads because `-w` starts it in `work/app`.

```powershell
docker compose --profile baseline run --rm -p 127.0.0.1:8501:8501 -w /home/jovyan/work/app -e PYTHONPATH=/home/jovyan/work/.deps/streamlit-1.68.0 --entrypoint python pandas -m streamlit run promotion_page.py --global.developmentMode false
```

Then open `http://localhost:8501`. The first load takes about a minute. Stop it with Ctrl + C.

## Rules this repository follows

- The raw exports are read-only evidence: nothing here modifies, moves or deletes what the generator wrote.
- Every source is read with an explicit schema, checked against the files' own footers before Spark reads them.
- No Python UDFs over events or order lines.
- Every curated table is written in one atomic commit, so a run stopped part way never leaves half a table.
- No secret anywhere except `.env`.
- Every number in a report comes from a file in `work/reports/` produced on the full history, on the machine and container limits stated in [VERSIONS.md](VERSIONS.md).

## Use of AI

Claude was used to explain concepts, review and draft code and documents, and argue against my decisions; every command was run, and every result checked, by me on the lab machine.
