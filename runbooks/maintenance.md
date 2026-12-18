# Maintenance runbook: Kloud Kart curated tables (Lab 05A)

- **Author:** Yaw Omari Asiamah
- **Date:** 2026-12-16
- **Status:** written 2026-12-16; run on dev and on the full history on 2026-12-16 (evidence register E-051, E-052).

Every command runs from the repository folder on the lab machine, on the full history (`history`, tables in `lake.kk` and `lake.ops`); on the dev copy use `dev`. All times are UTC.

## 0. Rules

- **Only through `work/jobs/maintain_tables.py`.** Never delete, move or rename a file in the warehouse with a file command. The job decides from the table's own metadata which files are in use; a person deleting by hand cannot.
- **One writer at a time.** The job refuses to start while another pipeline job runs.
- **Never drop a tag.** Tags keep the snapshots an auditor or a comparison needs: `before_corrections_<snapshot>` (Finance's corrections, as recorded), `pre_m2_correction_reason`, `m2_before_rebuild` (order lines); `pre_m1_month_layout` (events); `pre_maintenance` (events and order lines, the state before the first maintenance run). Snapshot expiry never removes a tagged snapshot.
- After every run: the checks in section 3 must pass. If one fails, stop and escalate; do not run it again to "fix" it.

## 1. Routine maintenance

When: after a full rebuild or a month reprocess, and once a week.

```
docker compose exec spark spark-submit /home/jovyan/work/jobs/maintain_tables.py --dataset history
```

For every curated table (events, order lines, products, promotions, rejected rows, promotion performance) and both ops tables (run log, reconciliation) it:

1. measures data files, delete files, bytes, file sizes, snapshots, tags, and the table folder on disk;
2. for order lines, tags the snapshot before the last full rebuild's corrections (found from the run log), if it is not tagged yet;
3. compacts partitions that hold 2 or more files (Iceberg's `rewrite_data_files`);
4. expires snapshots older than 7 days, always keeping the last 10 (tagged snapshots are never expired);
5. lists, then removes, orphan files older than 3 days (Iceberg's `remove_orphan_files`);
6. measures again, and checks every file a snapshot or tag references is on disk and every tag is still there.

The run is logged in `ops.run_log` (job `maintain_tables`), like every pipeline job, so `table_state` treats the snapshots compaction writes as a finished run's. A maintenance run stopped part way shows there as not finished: follow `runbooks/recovery.md`.

What to expect:
- Compaction also moves files written under an earlier layout to the current one. On 2026-12-16 it rewrote the 24 month files of events into 669 day files (E-052): the rows are the same, only the files changed.
- Compaction does not free disk straight away. The files it replaces stay while a kept snapshot still references them, and go when that snapshot expires (7 days and 10 snapshots later on the full history). The table folder grows first, then shrinks.

On the full history the job refuses to keep fewer than 7 days or fewer than 10 snapshots: section 2 of `runbooks/recovery.md` sets a table back to an earlier snapshot, so those snapshots must exist. Shorter retention is allowed on `dev` and on the experiment namespace (`--dataset experiment`) only.

Output: `work/reports/maintain_tables_history.txt`.

## 2. Leftovers of a stopped write (drill 1)

A job stopped part way can leave data files it wrote but never committed. No snapshot references them, so readers never see them and no number changes; they only take disk space. Iceberg's own orphan clean-up will not remove files younger than 24 hours (3 days by default), so a stopped write's leftovers are cleaned with this procedure, for one table at a time (DR-38):

1. Check nothing is running: `table_state.py --dataset history` (runbook `recovery.md` section 1).
2. **List** the leftovers of the table the stopped job was writing (nothing is deleted):
   ```
   docker compose exec spark spark-submit /home/jovyan/work/jobs/maintain_tables.py --dataset history --leftovers --table events
   ```
   The list, its file count and its SHA-256 are saved in `work/reports/leftovers_events_history.txt`. Read it: every file should be under the table's `data/` folder and written around the time of the stopped run. Keep it for the post-mortem.
3. **Delete exactly that list:**
   ```
   docker compose exec spark spark-submit /home/jovyan/work/jobs/maintain_tables.py --dataset history --leftovers --table events --confirm
   ```
   It lists the files again and refuses if the count or the SHA-256 differs from the saved list. It then deletes them and checks that every file any snapshot or tag references is still on disk, and that the table, each branch and each tag read the same rows as before. Output: `work/reports/leftovers_deleted_events_history.txt`, with the counts before, listed, deleted and after.
4. Run section 3.

If step 3 reports a missing referenced file or a changed row count: **stop and escalate**. Do not retry, and do not run any other write until it is understood.

## 3. Checks after any maintenance

```
docker compose exec spark spark-submit /home/jovyan/work/checks/check_curated.py --dataset history
docker compose exec spark spark-submit /home/jovyan/work/jobs/export_reference_figures.py --dataset history
docker compose exec spark spark-submit /home/jovyan/work/tools/table_state.py --dataset history
```

- `check_curated`: `All checks passed`.
- The figures fingerprint (`docker compose exec spark sha256sum /home/jovyan/work/reports/figures_spark_history.csv`) must be unchanged: maintenance changes files, never answers.
- `table_state`: verdict clean. If it reports a table whose current snapshot was written after the last successful run, check `ops.run_log` for a maintenance run that did not finish; then follow `runbooks/recovery.md`.

## 4. What never to do

- Delete or move warehouse files with a file command, or delete files from `/home/jovyan/data/` (the raw exports are evidence).
- Expire with less retention than section 1 on the full history.
- Drop a tag, or run maintenance while another job is running.
