# Recovery runbook: Kloud Kart curated tables (Lab 05A)

- **Author:** Yaw Omari Asiamah
- **Date:** 2026-12-16
- **Status:** The instructor's drills have not happened yet; everything below marked rehearsed is our own practice. Sections 1 to 4 rehearsed on the dev copy on 2026-12-16 and again, as rewritten, on 2026-12-17 (two runs stopped, set back, leftovers listed, rebuilt, checked: see "Rehearsal record" at the end). The rollback of order_lines to before Finance's reasons and its repair (section 4) rehearsed on dev on 2026-12-17. On real tables the leftover listing has only ever found 0 files; deleting leftovers is proven on a throwaway table (smoke test step 11). Section 5's commands are proven on the full history (E-041, E-050); a month run stopped part way has not been rehearsed. Section 6's detection is proven on copies of real files (`work/checks/check_contract_guard.py`, 13 of 13); its steps cannot be rehearsed without adding a file to the generator's folders, which the rules forbid.

Every command runs from the repository folder on the lab machine. Commands are written for the full history (`history`, tables in `lake.kk`); on the dev copy use `dev` and `lake.kk_dev`. All times are UTC. Spark prints warnings in red on every command; what matters is the last lines and the saved report.

## 0. Rules that apply to every step

- **Never modify, move or delete anything under `/home/jovyan/data/`.** The raw exports are the evidence, and every table can be rebuilt from them.
- **One writer at a time.** The `lake` catalog keeps its state in plain files, so it is only safe with one job writing. Every repair below starts by checking that no job is running.
- **Never delete files in the warehouse by hand.** Files are removed only through `work/jobs/maintain_tables.py` (section 3 and `runbooks/maintenance.md`), which judges from the table's own metadata which files are still in use.
- **Never drop a tag.** Tags keep snapshots an auditor or a comparison needs, and snapshot expiry never removes them:

  | Table | Tag | What it keeps |
  |---|---|---|
  | order_lines | `before_corrections_<snapshot>` | The discounts as recorded, before Finance's corrections (DR-31) |
  | order_lines | `pre_m2_correction_reason` | The table before Finance's reasons were added (M2, DR-37) |
  | order_lines | `m2_before_rebuild` | The table with reasons added in place, to compare with a full rebuild |
  | events | `pre_m1_month_layout` | The month-partitioned table before the change to day partitions (M1, DR-36) |
  | events, order_lines | `pre_maintenance` | The tables before the first maintenance run |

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

If the job listed as running is the run that was stopped, part of it is still alive and will not end by itself. The "running now" list shows commands, not run ids, so match them by job: the script in the "running now" line (for example `/home/jovyan/work/jobs/rebuild_all.py --dataset history`) belongs to the job of the same name in the table below (`rebuild_all.py` is `rebuild_all`, `reprocess_month.py` is `reprocess`, `build_promotion_performance.py` is `promo_perf`). If that job is marked NOT FINISHED in the run list, or you know it was stopped, end what is left of it, then run section 1 again:

```
docker compose exec spark pkill -9 -f <script name, for example rebuild_all.py>
```

Only do this for a run you know was stopped. `-9` ends the processes at once, so a stuck process cannot ignore it. The tables are safe: a run stopped part way never leaves a half-written table (DR-29, E-053). Every writing job refuses to start while another pipeline job is listed (one writer at a time, DR-29), so a leftover process blocks the recovery until it is ended.

The run log names each job and the tables it writes:

| Job in the run log | Script | Writes |
|---|---|---|
| `rebuild_all` | `jobs/rebuild_all.py` | products, promotions, events, order_lines, rejected, then the corrections (MERGE into order_lines) |
| `reprocess` | `jobs/reprocess_month.py` | one month of events, then of order_lines (with that month's corrections) |
| `promo_perf` | `jobs/build_promotion_performance.py` | promotion_performance |
| `add_correction_reason` | `jobs/add_correction_reason.py` | order_lines (one MERGE) |
| `maintain_tables` | `jobs/maintain_tables.py` | any table (compaction rewrites files, never rows); or deletes the leftovers of one table |

## 2. A run failed or was stopped part way (drill 1)

### Could Adwoa have seen half a result?

No half table, ever. Every write to a curated table is one atomic commit (`CREATE OR REPLACE TABLE … AS SELECT`, a month's `overwrite`, the corrections' `MERGE`, a compaction). Until a commit succeeds, readers see the previous version.

But a job writes its tables **one at a time** (order in section 1's table). A run stopped between two tables leaves some tables from the new run and the rest from the previous one. `table_state` lists exactly which.

### Steps

1. Run section 1. Confirm **Pipeline jobs running now: none**. Keep the report (`work/reports/table_state_history.txt`) for the post-mortem.
2. **Put back every table that changed after the last successful run** to its **at last success** snapshot (section 4). It takes seconds per table and gives readers a consistent set of tables from one checked run while the rebuild runs. Exception: a table changed only by a stopped `maintain_tables` run holds the same rows (compaction rewrites files, not rows); it need not be put back.
3. **Leftover files** of the stopped write: list them, read the list, then delete exactly that list (section 3), for each table the stopped job writes.
4. **Rerun the job that stopped, then check.** For a full rebuild:
   ```
   docker compose exec spark spark-submit /home/jovyan/work/tools/smoke_test.py
   docker compose exec spark spark-submit /home/jovyan/work/jobs/rebuild_all.py --dataset history
   docker compose exec spark spark-submit /home/jovyan/work/checks/check_curated.py --dataset history
   ```
   Go on to the next command only if the one before ends well: the smoke test with `All smoke steps passed`, the rebuild with `Run … succeeded` (three full rebuilds on the final code took 1,095 to 1,181 s, E-061), the checks with `All checks passed` (18 checks). For a month run, see section 5; for `add_correction_reason` or `maintain_tables`, run the same command again (both are safe to repeat), then `check_curated`.
5. Run section 1 again. The verdict must be: every recent run finished, readers see no table version written after the last successful run. The stopped run stays listed as `NOT FINISHED`, older than the new success, so it is no longer flagged. Each table's `tags:` line must be the same as in the first report of step 1 (a rebuild keeps tags: rehearsed 2026-12-17).

## 3. Leftover files of a stopped write

A write stopped part way can leave data files it wrote but never committed. No snapshot references them, so readers never see them and no number changes; they only take disk space.

Iceberg's own clean-up (`remove_orphan_files`) refuses any age under 24 hours, because a file still being written by a running job looks exactly like a leftover (DR-34). So a stopped write's leftovers are removed the same day by the maintenance job, which instead compares the files on disk with every file any snapshot or tag of the table references, **only once section 1 shows no job running** (DR-38). The full procedure is `runbooks/maintenance.md` section 2; in short, for one table at a time:

1. **List** (deletes nothing):
   ```
   docker compose exec spark spark-submit /home/jovyan/work/jobs/maintain_tables.py --dataset history --leftovers --table events
   ```
   The list, its file count and its SHA-256 are saved in `work/reports/leftovers_events_history.txt`. Every file listed should sit under the table's `data/` folder and be written around the time of the stopped run. If a listed file is older than the incident, stop and ask before deleting.
2. **Delete exactly that list:** the same command with `--confirm`. It refuses if the files changed since the list was saved, then checks that every file a snapshot or tag references is still on disk and that the table and each tag read the same rows as before.
3. Run section 1.

If step 2 reports a missing referenced file or a changed row count: **stop and escalate**. Do not retry, and run no other write until it is understood.

Which tables to list: every table the stopped job writes (section 1's table). A list with 0 files needs no `--confirm`. 0 is a normal result: on the dev copy, rebuilds stopped 60 s and 125 s after starting left no files, because the events stage writes its files only in the last seconds before its commit (rehearsal 2026-12-17).

## 4. Put a table back to an earlier snapshot

Use when readers must not see a table's current version: one written by a run that did not finish (section 2), or a commit later found wrong.

1. Run section 1 and take the snapshot id from **at last success**, or any snapshot id from the table's history:
   ```
   docker compose exec spark spark-sql -e "SELECT snapshot_id, committed_at, operation FROM lake.kk.events.snapshots ORDER BY committed_at"
   ```
   Only snapshots still kept can be chosen: the last 10, anything from the last 7 days, and every tagged one (`runbooks/maintenance.md`).
2. Make it current, using the table's full name:
   ```
   docker compose exec spark spark-sql -e "CALL lake.system.set_current_snapshot('lake.kk.events', <snapshot_id>)"
   ```
   It prints two numbers: the snapshot readers saw before, and the one they see now. Keep both for the post-mortem; the change can be undone the same way with the first number.
3. Run section 1 again: the table shows the chosen snapshot as current, with a "set back" line naming the newer one. Then run the checks:
   ```
   docker compose exec spark spark-submit /home/jovyan/work/checks/check_curated.py --dataset history
   ```

**order_lines and Finance's reasons:** the snapshot tagged `pre_m2_correction_reason`, and any order_lines snapshot older than it, holds no reasons (they were added on 2026-12-16, M2). Rehearsed on dev (2026-12-17): after setting order_lines back to that snapshot, `DESCRIBE` still lists `correction_reason` (the column belongs to the table, not the snapshot) but every row reads it as empty, and `check_curated` fails "a line has a reason exactly when a correction was applied to it" (28 rows on dev, one per corrected line). Put back a snapshot written after M2 if one fits; otherwise run `add_correction_reason.py --dataset history`, then `check_curated`. On dev the first run wrote the 28 reasons back (one partition changed, no row or discount moved) and a second run wrote nothing ("every corrected line already carries its reason"), so it is safe to repeat.

`set_current_snapshot` is used rather than `rollback_to_snapshot` because a rebuild replaces each table, so the snapshot of the last good run is often not an ancestor of the current one, which `rollback_to_snapshot` requires.

## 5. Re-run one month on its own

### When to use it, and when not to

Use it when one month must be written again **with the same cleaning rules**: a month run stopped part way, or one month's version found damaged. It rewrites only that month of `events` and `order_lines`, each in one commit (`writeTo(...).overwrite(month)`, DR-30), with that month's corrections and their reasons; every other month is untouched.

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
   - The month job must end with `Run … succeeded` and `Rejected rows of the month match the rejected table: yes`. Measured on the final code: 111 to 167 s per month (E-058, E-059, E-074), so allow about 3 minutes.
   - The month check must end with `All checks passed` (6 checks): the month's rows exactly as the last full rebuild wrote them, every other month the same number of rows.
   - `check_curated` must end with `All checks passed` (18 checks).
3. If the month's data really changed (a damaged month put right), rebuild the promotion table too (README steps B4 and B5), since it reads the curated tables.
4. Run section 1 again: clean verdict.

### If a month run is stopped part way

The month job writes `events` first, then `order_lines`. Stopped between the two, `table_state` shows the run `NOT FINISHED` and `events` written after the last successful run; `order_lines` still holds the earlier version of the month. Both versions come from the same rules, so readers see correct rows, but events and order lines for that month come from different runs.

After section 1 confirms no job is running, list the leftovers of `events` and `order_lines` (section 3), then run step 2 again for **the same month**. It overwrites the same month from the same raw files, so running it twice gives the same rows as running it once, and the checks prove it. Then section 1 must give a clean verdict.

### What it does not update

- The rejected-rows table and `ops.reconciliation`: they belong to the full rebuild. The month job instead compares the month's rejected rows, by reason, with the rejected table and prints `same` or `DIFFERENT`.
- The promotion table (step 3 above).

### Limits

- An event arriving more than 7 days after the month ends would be missed by a month run; a full rebuild reads everything. The longest delay measured is 7 days (E-028 lead 11).
- The 3-minute target is met on every month tested with the final code (111 to 167 s, E-058, E-059, E-074).
- Not yet rehearsed: a month run stopped part way. The steps above follow from how the job writes (two commits, events first).

## 6. A new export with a changed column (drill 2)

### How it shows

Every raw read goes through `work/kloudkart/raw.py`, which first checks every file found on disk under `clickstream/`, `orders/` and `reference/`, before Spark reads anything:

- **its type**: under `clickstream/` and `orders/`, only Parquet files;
- **its folder**: `export_date=YYYY-MM-DD` for orders; `ingest_date=YYYY-MM-DD` or `year=YYYY/month=MM` for clickstream;
- **its columns**: the file's own column list (its footer) must match exactly one known schema.

Any file that breaks a rule stops the run, listing every such file:

```
Raw files that do not fit the expected exports:
  /tmp/kk_contract_guard_gqxww_ow/renamed/orders/export_date=2024-11-02/part-0.parquet matches no contract. nearest ORDERS_V1: missing customer_id; unexpected customer_ref (bigint). Its columns: order_id string, line_no int, customer_ref bigint, product_id int, quantity int, unit_price_ghs decimal(12,2), discount_ghs decimal(12,2), promo_code string, order_ts timestamp_ntz, channel string, city string, status string, exported_at timestamp_ntz
```
(the real message from the guard test, on a copy with `customer_id` renamed `customer_ref`; on a real export the path is under `/home/jovyan/data/history/`)

The two CSV files are read with their header checked against the schema: Finance's corrections file with a renamed or missing column stops the read with Spark's `FAILED_READ_FILE` error naming the file.

The run is logged `failed` with the error. Tables written before the failing stage are new; the rest are unchanged (section 1 shows which).

This detection is proven on copies of real files, outside the raw folders (`work/checks/check_contract_guard.py`, report `work/reports/check_contract_guard_lab.txt`, 13 of 13): a renamed, a dropped and a retyped column, a CSV dropped beside the exports, a file in a misnamed folder, and Finance's file with its `reason` column renamed or missing all stop the read, each naming the file. The same test shows what the check prevents: Spark alone read the copy with a renamed column with no error and that column empty in every row.

### Steps

1. **Do not touch the new file**: no moving, renaming or deleting. It is evidence like the others.
2. Run section 1, and keep its report and the error for the post-mortem.
3. List every file that does not fit, with its columns:
   ```
   docker compose exec spark spark-submit /home/jovyan/work/checks/check_raw_contract.py --dataset history
   docker compose exec spark python /home/jovyan/work/jobs/profile_schemas.py --dataset history
   ```
4. Put back the tables the failed run replaced (section 4), so readers keep the last checked versions. List and clear the leftovers of the table whose stage failed (section 3).
5. **Ask before changing anything.** Write down the file, its folder, its columns and how they differ from the known schema, and ask the team that produces the export whether the change is intended and permanent. Record who was asked and when in the post-mortem.
6. Only once the change is confirmed: if it is a real new version of the export (as V1 and V2 of the orders were), it gets its own schema and contract next to the existing ones, a decision record, a mapping in the cleaning code, a run on the dev copy, then a full rebuild (section 2, step 4). **A changed export is never read into the existing schema, and the contract is never loosened just to make the run pass**: that would fill the changed column with nulls and give silently wrong numbers.

### Limits

- A changed header in the promotions CSV has not been tested (Finance's file has, cases 9 and 10).
- An order file from the first period whose `customer_id` became text is accepted as the second version (V2), by design: versions are not tied to dates (DR-13). If its values are not `C` followed by digits, they become empty and the check "every customer_id is a number" fails after the rebuild, so it is caught, but after the rebuild rather than before.
- The steps above are not rehearsed: rehearsing them means adding a file to the generator's folders, which the rules forbid.

## 7. After any incident: the post-mortem

Within a day, in `postmortems/<date>-<short-name>.md`: a timeline from the run log and the reports (times in UTC), how it was detected and how long that took, the effect on the numbers and for how long, what in this runbook worked and what was wrong or missing, contributing factors (blameless: about the system, not a person), and the actions taken. Keep the leftover list (`work/reports/leftovers_<table>_history.txt`) and the deletion report with it. Fix this runbook in the same commit.

## Rehearsal record

Our own practice runs, on the dev copy and on copies of files. The instructor's two incident drills have not happened yet; each will get its own post-mortem (section 7).

**2026-12-16, dev copy, drill 1 (a run stopped part way), sections 1, 4, 3 and 2 in that order.**

| Time (UTC) | Step | What happened |
|---|---|---|
| 05:32:33 | Stop a run | Dev rebuild, run `c26980200f0e4b45ab4a92846c764333`, stopped with Ctrl+C during the events stage |
| 05:33:53 | Section 1 | No job running; the run `NOT FINISHED`; products and promotions replaced by it (snapshots `6868724004363355683`, `6196181234327636286`); events, order lines and rejected unchanged: no half table; exit 1 with 3 `ATTENTION` lines |
| 05:37 to 05:38 | Section 4 | `set_current_snapshot`: products `6868724004363355683` → `33876010668793143`, promotions `6196181234327636286` → `2092855019285259283` |
| 05:42:45 | Section 1 | Both tables set back, with the newer snapshot named; only the stopped run flagged |
| 05:49 to 06:05 | Section 3 (earlier version) | No leftover files: the files written to the dev warehouse since 05:30 are only those of the products and promotions snapshots; the stopped run never wrote events files. `remove_orphan_files` refused an interval under 24 hours; with its default (3 days) the dry run ran (10.9 s, no files) |
| 05:54 to 06:02 | Section 2, steps 4 and 5 | Smoke test 8 of 8; rebuild run `d481c1a5f9fe4a599e30beefef5236b6` succeeded in 203 s; checks 16 of 16; section 1: clean verdict, exit 0 |

**What the rehearsal changed in this runbook:**
- `table_state` showed each table's newest snapshot written, so a table put back still looked changed. It now shows the current snapshot, the one readers see, from the table's history.
- Procedure calls given a short name (`'kk_dev.products'`) printed a "catalog not found" warning before working. Every call now uses the full name (`'lake.kk.events'`).
- Section 3 first said to remove leftovers straight away with `older_than` set to a few minutes ago. Iceberg refuses that, so the clean-up waited a day (DR-34); since DR-38 it is done the same day through the maintenance job.

**2026-12-16, drill 2 detection, on copies outside the raw folders** (`work/checks/check_contract_guard.py`, 06:21): 9 of 9 cases pass. While writing it, two gaps were found and closed: a non-Parquet file beside the exports, and a Parquet file in a misnamed folder, would both have been skipped or misread without a word. The contract check now judges every file found on disk (DR-13 update), and still accepts every real export (`check_raw_contract --dataset history`, all checks passed, 06:22). The test later gained a step 0 (its copies written, E-040) and Finance's file cases 8 to 10 (M2, E-050): 13 of 13.

**2026-12-16, section 5 commands on the full history** (E-041, E-042): 2024-11 and 2026-03 reprocessed, each equal to the full rebuild (6 of 6), and 2024-11 still equal after 2026-03 was written. The run found a fault in a check, not in the data: `check_curated` looked for the snapshot before Finance's corrections as "the newest snapshot's parent", which a month run moves, so it reported all 1,884 corrected lines. It now finds that snapshot from the last full rebuild, and section 5 runs `check_curated` after every month run so this order of steps stays tested.

**2026-12-17, dev copy, drill 1 again with the rewritten sections 1 to 4, timed** (E-053). Two runs stopped with `kill -9` to imitate an instructor stopping a job without warning.

| Time (UTC) | Step | What happened |
|---|---|---|
| 00:01:21 | Section 1, before | Clean; 7 tags on events and order_lines listed |
| 00:03:10 | Stop a run | Rebuild run `18861f82d77c45299e6118b4c33e48a3` killed about 60 s in, in the events stage |
| 00:04:14 | Section 1 | Run `NOT FINISHED`; products and promotions written by it (`ATTENTION`); events, order_lines, rejected and promotion_performance unchanged: no half table; tags unchanged |
| 00:07:16 | Section 4 | products `3639313412702293471` → `4960643275224282606`, promotions `6443099976567848874` → `4715299782476589744`; section 1 shows both set back, only the stopped run flagged |
| 00:08:30 to 00:09:25 | Section 3 | Leftovers listed for the 5 tables the rebuild writes: 0 files each |
| 00:10:21 | Stop a second run | Rebuild run `0cca2dfab630445eaf62c0c4bc752b04` killed about 125 s in, still in the events stage; events and order_lines: 0 leftover files again |
| 00:14 to 00:19:36 | Sections 4, 2 (steps 4, 5), 1 | Both tables set back again; smoke test passed; rebuild run `4e8f1c32bffd4fd997f0563d9f3f1745` succeeded in 187 s; `check_curated` all passed; section 1 clean, both stopped runs older than the new success; the 7 tags unchanged |

**What this rehearsal changed:** `table_state` now also lists `promotion_performance` (the table Adwoa reads) and each table's tags, so a recovery can show it left them untouched. Section 3 now says that 0 leftovers is a normal result.

**2026-12-17, dev copy, order_lines set back to before Finance's reasons** (section 4, E-053): `set_current_snapshot` to `4376706306748381567` (tag `pre_m2_correction_reason`) at 00:41; `DESCRIBE` before and after identical, `correction_reason` still listed; `check_curated` 17 of 18, the failing check naming 28 rows; `add_correction_reason` (00:42:16) wrote the 28 reasons back, one partition (2026-03) changed, 101,727 rows and the discount total unchanged; run again (00:42:48): nothing written, all checks passed; `check_curated` 18 of 18; section 1 clean.

**2026-12-16, maintenance job on the full history** (E-052): a correct maintenance run made `table_state` raise `ATTENTION`, because the job did not log itself in the run log and its compaction snapshot looked like a stopped write. The job now logs every run; after a logged run the verdict was clean. The leftover listing and deletion are proven by the smoke test (step 11: a changed list refused, every reference intact after deleting) and listed 0 files on the real tables.
