# Recovery runbook: Kloud Kart curated tables (Lab 05A)

- **Author:** Yaw Omari Asiamah
- **Date:** 2026-12-16
- **Status:** Sections 1 to 4 rehearsed on the dev copy on 2026-12-16 (see "Rehearsal record" at the end). Section 5's commands are proven on the full history (two months reprocessed and checked, E-041); a month run stopped part way has not been rehearsed. Section 6's detection is proven on copies of a real export (`work/checks/check_contract_guard.py`); its steps cannot be rehearsed without adding a file to the generator's folders, which the rules forbid.

Every command runs from the repository folder on the lab machine. Commands are written for the full history (`history`, tables in `lake.kk`); on the dev copy use `dev` and `lake.kk_dev`. All times are UTC. Spark prints warnings in red on every command; what matters is the last lines and the saved report.

## 0. Rules that apply to every step

- **Never modify, move or delete anything under `/home/jovyan/data/`.** The raw exports are the evidence, and every table can be rebuilt from them.
- **One writer at a time.** The `lake` catalog keeps its state in plain files, so it is only safe with one job writing. Every repair below starts by checking that no job is running.
- **Never delete files in the warehouse by hand.** Leftover files are removed only with Iceberg's own clean-up (section 3), which knows which files the table still uses.
- **Look before you write again.** After any failure, run section 1 first. Never retry a write without knowing what state the tables are in.
- After any incident, write a post-mortem in `postmortems/` within a day (section 7).

## 1. First: what state are we in?

```
docker compose exec spark spark-submit /home/jovyan/work/tools/table_state.py --dataset history
```

It changes nothing. It prints, and saves to `work/reports/table_state_history.txt`:

| It shows | What it means |
|---|---|
| **Pipeline jobs running now** | Anything other than `none`: a job is still running. **Stop here and wait for it to end.** Do no repair while a job runs |
| A run marked **NOT FINISHED** | That run logged `started` but never `succeeded` or `failed`: it was stopped part way (killed, container restarted, machine off) |
| A run marked **finished: FAILED** | The run stopped on an error; the error is printed under it |
| **current snapshot** | The version of each table that readers see now |
| A table whose current snapshot was committed after **Last successful run ended** | Readers see a version written by a run that did not finish: it was never checked |
| **set back: newer snapshot … exists** | The table was put back to an older snapshot (section 4); the newer one still exists but readers do not see it |
| **at last success** | For each table, the snapshot that was current when the last successful run ended: the one to put back |
| **Verdict** | Exit code 0: nothing needs attention. Exit code 1: one `ATTENTION` line per problem. A stopped run stays flagged until a later run succeeds |

The run log names each job: `rebuild_all` (full rebuild), `reprocess` (one month), `promo_perf` (promotion table).

## 2. A run failed or was stopped part way (drill 1)

### Could Adwoa have seen half a result?

No half table, ever. Every curated table is written in one atomic commit (`CREATE OR REPLACE TABLE … AS SELECT`, and the corrections as one `MERGE`). Until a commit succeeds, readers see the previous version.

But tables are replaced **one at a time**, in this order: products, promotions, events, order lines, rejected rows, then the corrections. A run stopped between two tables leaves some tables from the new run and the rest from the previous one. `table_state` lists exactly which.

### Steps

1. Run section 1. Confirm **Pipeline jobs running now: none**. Keep the report (`work/reports/table_state_history.txt`) for the post-mortem.
2. **Put back every table that changed after the last successful run** to its **at last success** snapshot (section 4). It takes seconds per table and gives readers a consistent set of tables from one checked run while the rebuild runs.
3. **Leftover files**: nothing to do now (section 3 explains why); note the time for the clean-up a day later.
4. **Rebuild, then check:**
   ```
   docker compose exec spark spark-submit /home/jovyan/work/tools/smoke_test.py
   docker compose exec spark spark-submit /home/jovyan/work/jobs/rebuild_all.py --dataset history
   docker compose exec spark spark-submit /home/jovyan/work/checks/check_curated.py --dataset history
   ```
   Go on to the next command only if the one before ends well: the smoke test with `All smoke steps passed`, the rebuild with `Run … succeeded` (one full rebuild took 18 min 57 s, E-035), the checks with `All checks passed`.
5. Run section 1 again. The verdict must be: every recent run finished, readers see no table version written after the last successful run. The stopped run stays listed as `NOT FINISHED`, older than the new success, so it is no longer flagged.

## 3. Leftover files of a stopped write

A write stopped part way can leave data files that no snapshot uses. Readers never see them (no snapshot points to them), so they never change a number; they only take disk space.

**They are removed one day later, not straight away.** Iceberg's clean-up, `remove_orphan_files`, refuses any interval shorter than 24 hours. Its own message: "Cannot remove orphan files with an interval less than 24 hours. Executing this procedure with a short interval may corrupt the table if other operations are happening at the same time." A file still being written by a running job looks exactly like a leftover, so only files older than a day are treated as leftovers (DR-34).

At least 24 hours after the incident, with no job running (section 1), list them first without deleting anything, for each curated table:

```
docker compose exec spark spark-sql -e "CALL lake.system.remove_orphan_files(table => 'lake.kk.events', older_than => TIMESTAMP '<a time at least 24 hours ago, after the incident>', dry_run => true)"
```

Repeat with `lake.kk.order_lines`, `lake.kk.products`, `lake.kk.promotions` and `lake.kk.rejected`. Each prints the files it would delete, or nothing. If the list holds only files written at the time of the stopped run, run the same command without `dry_run => true`, then section 1: the tables must be unchanged by the clean-up. Without `older_than`, the default is 3 days ago.

The table maintenance job will run this clean-up regularly once it is built.

## 4. Put a table back to an earlier snapshot

Use when readers must not see a table's current version: one written by a run that did not finish (section 2), or a commit later found wrong.

1. Run section 1 and take the snapshot id from **at last success**, or any snapshot id from the table's history:
   ```
   docker compose exec spark spark-sql -e "SELECT snapshot_id, committed_at, operation FROM lake.kk.events.snapshots ORDER BY committed_at"
   ```
2. Make it current, using the table's full name:
   ```
   docker compose exec spark spark-sql -e "CALL lake.system.set_current_snapshot('lake.kk.events', <snapshot_id>)"
   ```
   It prints two numbers: the snapshot readers saw before, and the one they see now. Keep both for the post-mortem; the change can be undone the same way with the first number.
3. Run section 1 again: the table shows the chosen snapshot as current, with a "set back" line naming the newer one. Then run the checks:
   ```
   docker compose exec spark spark-submit /home/jovyan/work/checks/check_curated.py --dataset history
   ```

`set_current_snapshot` is used rather than `rollback_to_snapshot` because a rebuild replaces each table, so the snapshot of the last good run is often not an ancestor of the current one, which `rollback_to_snapshot` requires.

## 5. Re-run one month on its own

### When to use it, and when not to

Use it when one month must be written again **with the same cleaning rules**: a month run stopped part way, or one month's version found damaged. It rewrites only that month of `events` and `order_lines`, each in one commit (`writeTo(...).overwrite(month)`, DR-30); every other month is untouched.

**Do not use it after a change to the cleaning rules.** The check below compares the month with the last full rebuild, so new rules would rightly show differences. A rules change needs a full rebuild (section 2, step 4), which also updates the rejected and reconciliation tables.

### Steps

1. Run section 1. Confirm no job is running.
2. Smoke test, then the month, then its checks, each only if the one before ends well:
   ```
   docker compose exec spark spark-submit /home/jovyan/work/tools/smoke_test.py
   docker compose exec spark spark-submit /home/jovyan/work/jobs/reprocess_month.py --dataset history --month 2026-03
   docker compose exec spark spark-submit /home/jovyan/work/checks/check_month_equals_rebuild.py --dataset history --month 2026-03
   docker compose exec spark spark-submit /home/jovyan/work/checks/check_curated.py --dataset history
   ```
   - The month job must end with `Run … succeeded` and `Rejected rows of the month match the rejected table: yes`. Measured: 212 s for 2024-11 and 191 s for 2026-03 (E-041), so allow about 4 minutes.
   - The month check must end with `All checks passed` (6 checks): the month's rows exactly as the last full rebuild wrote them, every other month the same number of rows.
   - `check_curated` must end with `All checks passed` (16 checks).
3. If the month's data really changed (a damaged month put right), rebuild the promotion table too (README steps 9 and 10), since it reads the curated tables.
4. Run section 1 again: clean verdict.

### If a month run is stopped part way

The month job writes `events` first, then `order_lines`. Stopped between the two, `table_state` shows the run `NOT FINISHED` and `events` written after the last successful run; `order_lines` still holds the earlier version of the month. Both versions come from the same rules, so readers see correct rows, but events and order lines for that month come from different runs.

After section 1 confirms no job is running, run step 2 again for **the same month**. It overwrites the same month from the same raw files, so running it twice gives the same rows as running it once, and the checks prove it. Then section 1 must give a clean verdict.

### What it does not update

- The rejected-rows table and `ops.reconciliation`: they belong to the full rebuild. The month job instead compares the month's rejected rows, by reason, with the rejected table and prints `same` or `DIFFERENT`.
- The promotion table (step 3 above).

### Limits

- An event arriving more than 7 days after the month ends would be missed by a month run; a full rebuild reads everything. The longest delay measured is 7 days (E-028 lead 11).
- The 3-minute target is not met yet (212 s and 191 s, E-041); tuning is in the measurement report.
- Not yet rehearsed: a month run stopped part way. The steps above follow from how the job writes (two commits, events first).

## 6. A new export with a changed column (drill 2)

### How it shows

Every raw read goes through `work/kloudkart/raw.py`, which first checks every file found on disk under `clickstream/`, `orders/` and `reference/`, before Spark reads anything:

- **its type**: under `clickstream/` and `orders/`, only Parquet files;
- **its folder**: `export_date=YYYY-MM-DD` for orders; `ingest_date=YYYY-MM-DD` or `year=YYYY/month=MM` for clickstream;
- **its columns**: the file's own column list (its footer) must match exactly one known schema.

Any file that breaks a rule stops the run, listing every such file:

```
ContractError: Raw files that do not fit the expected exports:
  /home/jovyan/data/history/orders/export_date=…/part-….parquet matches no contract. Its columns: order_id string, …
```

The run is logged `failed` with that message. Tables written before the failing stage are new; the rest are unchanged (section 1 shows which).

This detection is proven on copies of a real export, outside the raw folders (`work/checks/check_contract_guard.py`, report `work/reports/check_contract_guard_lab.txt`): a renamed, a dropped and a retyped column, a CSV dropped beside the exports and a file in a misnamed folder all stop the read, each naming the file. The same test shows what the check prevents: Spark alone read the copy with a renamed column with no error and that column empty in every row.

### Steps

1. **Do not touch the new file**: no moving, renaming or deleting. It is evidence like the others.
2. Run section 1, and keep its report and the error for the post-mortem.
3. List every file that does not fit, with its columns:
   ```
   docker compose exec spark spark-submit /home/jovyan/work/checks/check_raw_contract.py --dataset history
   docker compose exec spark python /home/jovyan/work/jobs/profile_schemas.py --dataset history
   ```
4. Put back the tables the failed run replaced (section 4), so readers keep the last checked versions.
5. Decide what the change means, from the columns: a renamed column, a new column, a different type. If it is a real new version of the export (as V1 and V2 of the orders were), it gets its own schema and contract next to the existing ones, a decision record, a mapping in the cleaning code, a run on the dev copy, then a full rebuild (section 2, step 4). **A changed export is never read into the existing schema**: that would fill the changed column with nulls and give silently wrong numbers.

### Limits

- The two CSV files (promotions, corrections) are read with their header checked against the schema (`enforceSchema` off), but a changed CSV header has not been tested.
- An order file from the first period whose `customer_id` became text is accepted as the second version (V2), by design: versions are not tied to dates (DR-13). If its values are not `C` followed by digits, they become empty and the check "every customer_id is a number" fails after the rebuild, so it is caught, but after the rebuild rather than before.
- The steps above are not rehearsed: rehearsing them means adding a file to the generator's folders, which the rules forbid.

## 7. After any incident: the post-mortem

Within a day, in `postmortems/<date>-<short-name>.md`: a timeline from the run log and the reports (times in UTC), how it was detected and how long that took, the effect on the numbers and for how long, what in this runbook worked and what was wrong or missing, contributing factors (blameless: about the system, not a person), and the actions taken. Fix this runbook in the same commit.

## Rehearsal record

**2026-12-16, dev copy, drill 1 (a run stopped part way), sections 1, 4, 3 and 2 in that order.**

| Time (UTC) | Step | What happened |
|---|---|---|
| 05:32:33 | Stop a run | Dev rebuild, run `c26980200f0e4b45ab4a92846c764333`, stopped with Ctrl+C during the events stage |
| 05:33:53 | Section 1 | No job running; the run `NOT FINISHED`; products and promotions replaced by it (snapshots `6868724004363355683`, `6196181234327636286`); events, order lines and rejected unchanged: no half table; exit 1 with 3 `ATTENTION` lines |
| 05:37 to 05:38 | Section 4 | `set_current_snapshot`: products `6868724004363355683` → `33876010668793143`, promotions `6196181234327636286` → `2092855019285259283` |
| 05:42:45 | Section 1 | Both tables set back, with the newer snapshot named; only the stopped run flagged |
| 05:49 to 06:05 | Section 3 | No leftover files: the files written to the dev warehouse since 05:30 are only those of the products and promotions snapshots; the stopped run never wrote events files. `remove_orphan_files` refused an interval under 24 hours; with its default (3 days) the dry run ran (10.9 s, no files) |
| 05:54 to 06:02 | Section 2, steps 4 and 5 | Smoke test 8 of 8; rebuild run `d481c1a5f9fe4a599e30beefef5236b6` succeeded in 203 s; checks 16 of 16; section 1: clean verdict, exit 0 |

**What the rehearsal changed in this runbook:**
- `table_state` showed each table's newest snapshot written, so a table put back still looked changed. It now shows the current snapshot, the one readers see, from the table's history.
- Procedure calls given a short name (`'kk_dev.products'`) printed a "catalog not found" warning before working. Every call now uses the full name (`'lake.kk.events'`).
- Section 3 first said to remove leftovers straight away with `older_than` set to a few minutes ago. Iceberg refuses that, so the clean-up now waits a day (DR-34).

**2026-12-16, drill 2 detection, on copies outside the raw folders** (`work/checks/check_contract_guard.py`, 06:21): 9 of 9 cases pass. While writing it, two gaps were found and closed: a non-Parquet file beside the exports, and a Parquet file in a misnamed folder, would both have been skipped or misread without a word. The contract check now judges every file found on disk (DR-13 update), and still accepts every real export (`check_raw_contract --dataset history`, all checks passed, 06:22). The test later gained a step 0 (its copies written) and now reports 10 of 10 (E-040).

**2026-12-16, section 5 commands on the full history** (E-041, E-042): 2024-11 and 2026-03 reprocessed, each equal to the full rebuild (6 of 6), and 2024-11 still equal after 2026-03 was written. The run found a fault in a check, not in the data: `check_curated` looked for the snapshot before Finance's corrections as "the newest snapshot's parent", which a month run moves, so it reported all 1,884 corrected lines. It now finds that snapshot from the last full rebuild, and section 5 runs `check_curated` after every month run so this order of steps stays tested.
