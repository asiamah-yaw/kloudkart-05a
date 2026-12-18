# Decision register: Kloud Kart Lab 05A

- **Author:** Yaw Omari Asiamah
- **Date:** 2026-12-17

Every important decision, with its reason, the alternative, the trade-off, the evidence and the limitation. Decisions marked **ADR** are argued in full in the ADRs in this folder. Evidence IDs (E-0xx) refer to [../evidence/register.md](../evidence/register.md). Started 2026-12-14; status updates are kept under the decision they change, so the history of each decision stays visible.

## Repository and engineering setup

### DR-01: Documents at the repository root, code in `work/`
| Item | Explanation |
|---|---|
| Decision | Deliverable documents (`data_findings.md`, `runtime_report.md`, `client_memo.md`, `improvement.md`, `decisions/`, `runbooks/`, `postmortems/`, `evidence/`) sit at the repository root. All code sits in `work/`. |
| Reason | The bundle's compose file mounts only `./work` into the containers; reviewers look for `decisions/` and `runbooks/recovery.md` at the top level, as the brief names them. |
| Alternative | (a) Everything inside `work/`. (b) Set `WORK_DIR=.` to mount the whole repository. |
| Trade-off | Two places to look; the README's "Where everything is" table bridges them. |
| Evidence | Compose file: `${WORK_DIR:-./work}:/home/jovyan/work`. |
| Limitation | (b) was rejected because it would also mount `.env` into the container. |

### DR-02: Shared `kloudkart/` package plus thin job scripts
| Item | Explanation |
|---|---|
| Decision | `work/kloudkart/` holds configuration, schemas, the session, contract checks, reconciliation and run logging, each defined once. `work/jobs/` holds one small entry script per command. |
| Reason | Each thing defined once, so a rule or a name can never disagree between two jobs; one module, one responsibility. |
| Alternative | One self-contained script per job; notebooks. |
| Trade-off | Needs the import path fixed (DR-05). |
| Evidence | The repository layout in the README. |
| Limitation | More files to navigate; the README explains the layout. |

### DR-03: Every command runs inside a container
| Item | Explanation |
|---|---|
| Decision | All pipeline commands are `docker compose exec spark spark-submit /home/jovyan/work/...`; the Pandas, DuckDB and page commands use `docker compose --profile baseline run ... pandas`. |
| Reason | Identical on Windows, macOS and Linux; no script tied to one shell. |
| Alternative | PowerShell wrappers; a Makefile. |
| Trade-off | Longer commands to type (all listed in the README). |
| Evidence | The lab README asks for submitted scripts rather than notebook cells. |
| Limitation | None found. |

### DR-04: Run log table `ops.run_log`
| Item | Explanation |
|---|---|
| Decision | Every job that writes a table records one row per run: run id, job, parameters, start, end, status, rows in, out and rejected, and the Iceberg snapshot. |
| Reason | Drill 1 and the recovery runbook need "did the run finish?" answered from a table, not from a terminal that may be gone. |
| Alternative | Log files only. |
| Trade-off | One more table to maintain (compacted by the maintenance job, E-052). |
| Evidence | `table_state.py` reads it to find a stopped run (E-037, E-053); an unlogged maintenance run was flagged by it and fixed (E-052). |
| Limitation | A run killed before it writes its start row leaves no row; the tables' own snapshot history remains the ground truth. |

### DR-05: Imports fixed with `docker-compose.override.yml` setting `PYTHONPATH`
| Item | Explanation |
|---|---|
| Decision | `docker-compose.override.yml` sets `PYTHONPATH=/home/jovyan/work` on the spark and pandas services. The bundle's compose file stays untouched. |
| Reason | `spark-submit work/jobs/x.py` puts `work/jobs/` on the path, not `work/`, so `import kloudkart` would fail. |
| Alternative | A `sys.path` line in every job; `-e PYTHONPATH=...` on every command; `--py-files`. |
| Trade-off | One extra file; Docker Compose reads it automatically, which the README explains. |
| Evidence | E-018: the image sets no PYTHONPATH. E-020: `check_imports.py` failed before the override and passed after it. |
| Limitation | Skipped if Compose is run with `-f docker-compose.yml`. |

### DR-06: Checks run in the container and exit with status 1 on failure
| Item | Explanation |
|---|---|
| Decision | Every check in `work/checks/` and every tool in `work/tools/` exits with status 1 when anything it tests fails, and `run_all.sh` stops at the first failing step. Document checks (links, headings, secrets) are done in the pre-submission pass. |
| Reason | A failure must stop the next step rather than rely on someone reading the output. |
| Alternative | Planned at first: host-side `tools/preflight.py` and `tools/docs_check.py`. **Not built:** every pipeline command already fails inside the container when the container or its inputs are missing, and the document checks are a one-off pass before submission. |
| Trade-off | Document links and headings are checked by a pass, not by code. |
| Evidence | E-073 (`run_all.sh` stops at the first failure, tested with a stand-in); every check report ends with its pass count. |
| Limitation | Checks only catch what they test. |

### DR-07: The cohort lives only in `.env`
| Item | Explanation |
|---|---|
| Decision | `COHORT` lives only in `.env`. The generator command reads it from there. |
| Reason | A second copy in the code could only disagree, silently producing reports about another dataset. |
| Alternative | A constant in `config.py`; a committed value. |
| Trade-off | A new machine needs `.env` recreated (README setup step 3). |
| Evidence | Lab README section 2. |
| Limitation | A typo in `.env` produces a different but valid dataset; the row counts in the evidence register (E-024) would show it after a rebuild. |

### DR-08: Separate namespaces for each dataset
| Item | Explanation |
|---|---|
| Decision | The dev copy builds into `lake.kk_dev`, the full history into `lake.kk`, the triple copy into `lake.kk_triple`; experiments into `lake.exp`; names defined once in `config.py` and `tables.py`. |
| Reason | A check or experiment must never overwrite the tables Adwoa queries. |
| Alternative | One namespace, used carefully. |
| Trade-off | More tables in the catalog. |
| Evidence | The smoke test fails if any dev or history table changed (E-034, E-040); the triple tables were dropped with history untouched (E-069). |
| Limitation | None found. |

### DR-09: Documents use the course templates' headings exactly
| Item | Explanation |
|---|---|
| Decision | Every ADR, the findings, the memo, the improvement and the measurement report copy their headings from the course's shared templates. Six ADRs. |
| Reason | Reviewers mark against those headings; the brief asks for four to six ADRs. |
| Alternative | Own section lists; a copy of the templates kept in the repository (planned, not kept: one more file to keep in step, with no reader). |
| Trade-off | Headings copied by hand each time. |
| Evidence | The six ADRs and the four documents at the root. |
| Limitation | Nothing forces the headings; they are checked in the pre-submission pass. |

### DR-10: Repository in a plain local folder, Git and GitHub as the sync
| Item | Explanation |
|---|---|
| Decision | Repository at `C:\Users\<user>\kloudkart-05a`, the same name as the GitHub repository, never renamed. |
| Reason | Moving between machines is `git push`, `git clone`, `git pull`; data is regenerated from the cohort; `.env` is recreated by hand. |
| Alternative | (a) Inside OneDrive. (b) Downloads, Documents or Desktop. |
| Trade-off | Push before leaving a machine, pull before starting on another. |
| Evidence | Cloud-synced folders lock files inside `.git` and would slow a Docker bind mount, distorting timings; `.env` would be copied to cloud storage. |
| Limitation | Compose names volumes after the folder, so renaming it makes the data appear lost (README setup step 2). |

### DR-11: Lab bundle committed byte for byte, with checksums
| Item | Explanation |
|---|---|
| Decision | The bundle files are marked `-text` in `.gitattributes` so Git never changes their line endings; their SHA-256 checksums are in `VERSIONS.md`. The bundle README is kept as `LAB_README.md`. |
| Reason | Three bundle files ship with Windows line endings; normalising them would make "unmodified bundle" untrue. |
| Alternative | Let Git normalise them. |
| Trade-off | Three files keep Windows line endings; every reader handles them. |
| Evidence | E-015, E-016: checksums identical after commit and clone. |
| Limitation | The rename to `LAB_README.md` is the one change, stated in `VERSIONS.md`. |

### DR-12: Repository stays public
| Item | Explanation |
|---|---|
| Decision | `asiamah-yaw/kloudkart-05a` stays public for the whole lab. |
| Reason | Reviewers can open the link with no access setup. |
| Alternative | Private until submission. |
| Trade-off | Work in progress is visible; an accidentally pushed secret would be public at once. |
| Evidence | E-016: no `.env` on GitHub. Every commit is checked with `git status --short` before it is made. |
| Limitation | Protection is a habit plus the final secrets search, not code. |

### DR-13: Raw files are checked against their footers before Spark reads them
| Item | Explanation |
|---|---|
| Decision | `kloudkart/contracts.py` compares every Parquet file's footer (names, types, order) with the known schemas. Each file must match exactly one; any other file stops the job with its name and columns. The same step decides which files are old or new clickstream and V1 or V2 orders. |
| Reason | With an explicit schema, Spark fills a missing column with nulls and carries on: a changed export would become silently wrong numbers (drill 2). |
| Alternative | (a) Rely on Spark's explicit-schema read alone. (b) Hard-code which export dates are V1 or V2. (c) Let Spark infer and merge schemas. |
| Trade-off | Reading about 9,250 footers adds a few seconds; even a harmless column reorder stops the job. |
| Evidence | E-027: every file matches one contract; Spark row counts equal footer totals. |
| Limitation | Checks shape, not values: a right-typed column with wrong contents passes. Value checks belong to the diagnosis and `check_curated.py`. |

**Update (2026-12-16): the check also judges file types and folders.** Under `clickstream/` and `orders/` every file must be Parquet, and the folders must match the generator's layout. Reason: Spark reads only the files it is given, so a CSV dropped beside the exports would be ignored without a word, and a file in a misnamed folder would get a null export date. Evidence E-038 (9 of 9 cases; no false alarm on the full history). Not changed, by decision: a V1-period file whose `customer_id` became text is accepted as V2; if its values are not `C` + digits they become null and check DR-21 fails after the rebuild.

### DR-14: Timestamps stored without a zone are declared TimestampNTZ
| Item | Explanation |
|---|---|
| Decision | Old clickstream `event_ts`, orders `order_ts` and `exported_at`, and promotion windows are TimestampNTZ; new clickstream `event_ts` is Timestamp (UTC). Session time zone UTC. |
| Reason | Declaring what the files really store means no zone is assumed silently. Ghana is UTC+0 with no daylight saving. |
| Alternative | Declare everything as Timestamp. |
| Trade-off | Two timestamp types to reconcile in cleaning. |
| Evidence | E-024 footers; E-027 reads succeed. |
| Limitation | See the update. |

**Update (2026-12-15): tested.** Old and new event times agree with order times to the minute for web and WhatsApp in every month, so the zone-less times are UTC as declared (E-028 lead 13, E-029 lead 18). The one time error found is in app order times, March 2025 to April 2026 (E-031), handled by DR-20.

### DR-15: Spark log level WARN in every job
| Item | Explanation |
|---|---|
| Decision | The shared session sets the log level to WARN. |
| Reason | At INFO Spark printed a line per file read (about 9,200), burying the results. |
| Alternative | Keep INFO and filter. |
| Trade-off | Less detail on screen; full detail stays in the Spark UI and event logs. |
| Evidence | E-027: the first run at INFO was unreadable; at WARN the result lines show. |
| Limitation | Start-up lines before the setting takes effect still print. |

### DR-16: Every check and job saves its output through `kloudkart/reports.py`
| Item | Explanation |
|---|---|
| Decision | Every check and job prints through a report that writes the same lines to `work/reports/<job>_<dataset>.txt`, with a header (start time UTC, script and arguments, container limits). Only history and lab-wide reports are committed. |
| Reason | What is on screen is exactly what is committed as evidence; every number points to a file. |
| Alternative | Copy terminal output by hand. |
| Trade-off | Reports are overwritten on each run; earlier versions live in Git history, and repeated timed runs are copied to labelled names. |
| Evidence | Every report in `work/reports/`. |
| Limitation | A report's timings cover only what runs after it opens (Spark start-up is not included; the stopwatch in `wallclock_history.txt` covers it). |

### DR-17: The diagnosis lives in its own package, separate from proven facts and approved rules
| Item | Explanation |
|---|---|
| Decision | `work/diagnosis/` holds the investigation, one module per subject, run by `work/jobs/run_diagnosis.py`. `kloudkart/findings.py` holds only facts the diagnosis proved, each with its evidence ID. `kloudkart/rules.py` holds only cleaning decisions approved in this register. |
| Reason | A finding records what is true; a decision records what to do about it; the pipeline acts only on approved decisions. |
| Alternative | (a) One 1,014-line test script. (b) Shared pieces out, leads in one file. (c) Facts and rules in one module. |
| Trade-off | More files; report file names changed (old ones kept in Git). |
| Evidence | E-033: code compared function by function with the tagged earlier version, and 23 of 23 leads identical on history and dev after the split. |
| Limitation | Leads 24 and 25 cross several subjects, so they sit in purpose-named modules. |

## Cleaning decisions (approved 2026-12-15)

Each is written into `kloudkart/rules.py` with the cleaning step that uses it.

### DR-18: The re-sent November 2025 export: keep the newer copy **ADR-003**
| Item | Explanation |
|---|---|
| Decision | For every (order_id, line_no) in both exports 2025-12-02 and 2026-01-05, keep the 2026-01-05 copy; the older copy goes to the rejected table with reason `superseded_by_newer_export`. |
| Reason | Keep the newer export, because the differences are only pending statuses that were later settled. |
| Alternative | Keep the older copy; keep both. |
| Trade-off | The older statuses survive only in the rejected table. |
| Evidence | E-028 lead 1: 220,811 lines in both, 31,012 differ, only in `status`. E-029 lead 21: the newer copy changes only pending statuses. |
| Limitation | The rule is "same line in more than one export: keep the latest `exported_at`", so a future re-export is handled the same way. |

### DR-19: Duplicate events: one row per event_id **ADR-003**
| Item | Explanation |
|---|---|
| Decision | Keep one row per event_id, the copy that arrived first (earliest folder); every other copy goes to the rejected table with reason `duplicate_event`. |
| Reason | Keep one record per event ID and log duplicate copies, so future re-sends are handled too. |
| Alternative | Drop files whose name contains "resend". |
| Trade-off | One shuffle over all events to find duplicates (cost in the runtime report). |
| Evidence | E-028 lead 2: 429,495 ids twice, copies identical. E-032 c: all copies in one re-sent file. Old ids start `E`, new ids `ev` (E-030), so the two systems never share an id. |
| Limitation | Two different events wrongly given the same id would lose one; 0 such cases found. |

### DR-20: App order times: corrected per order, recorded time kept **ADR-006**
| Item | Explanation |
|---|---|
| Decision | For an order whose purchase event is 58 to 62 minutes before `order_ts`, subtract one hour. Keep the original value in `order_ts_recorded`. |
| Reason | Correct individual orders using their purchase events, rather than changing every app order within the affected date range. |
| Alternative | (B) Subtract one hour from every app order in the date range. (C) Do not correct. |
| Trade-off | Order cleaning needs a join to the purchase events. |
| Evidence | E-031 A: 1,282,958 of 1,283,000 app purchase events in the period are one hour off, 42 on time, 0 off the app; B: after correction, 0 promotion lines fall outside their window. |
| Limitation | Rests on the purchase event's clock being right; every other channel agrees with its events to the minute, which supports it. |

### DR-21: One vocabulary for both systems
| Item | Explanation |
|---|---|
| Decision | Money in cedis as decimal(12,2): new `price_pesewas` ÷ 100; old `price_ghs` rounded to 2 decimals. Event types use the new names (`page_view` → `view`, `cart_add` → `add_to_cart`). customer_id is a number everywhere (`C0000123` → 123). |
| Reason | One set of units and names, so a figure never depends on which system a row came from. |
| Alternative | Old event names; customer_id as text. |
| Trade-off | The mapping is stated once, in `rules.py` and in `data_findings.md`. |
| Evidence | E-028 lead 3: 0 rows in the wrong unit. E-028 lead 6: `C` + 7 digits is the V1 number for 100 % of purchases. |
| Limitation | Old prices were stored as floating point; rounding to 2 decimals matched the list price in every tested row. |

### DR-22: Guest shoppers are null
| Item | Explanation |
|---|---|
| Decision | customer_id 0 in the new clickstream becomes null, matching the old clickstream. |
| Reason | An unidentified shopper should not look like a real customer record. |
| Alternative | Make both 0. |
| Trade-off | Every count of customers excludes guests and says so. |
| Evidence | E-028 lead 5: the null (old) and 0 (new) shares match per event type; purchases 0 % guests in both. |
| Limitation | None found. |

### DR-23: The two years are a fixed time window
| Item | Explanation |
|---|---|
| Decision | Keep rows whose own time is from 2024-10-01 00:00 to before 2026-10-01 00:00 UTC; others go to the rejected table with reason `outside_window`. |
| Reason | Every dataset and report uses the same period. |
| Alternative | Keep whole sessions that touch the window. |
| Trade-off | 25 sessions lose their first minutes before 1 October 2024. |
| Evidence | E-028 lead 12: 583 events outside, 0 order lines. E-032 f. |
| Limitation | None for orders or revenue. |

### DR-24: Pending orders: kept, flagged, reported separately
| Item | Explanation |
|---|---|
| Decision | Keep the status as recorded and add `status_settled` (false when a line was exported fewer than 7 days after its order and is pending). Report delivered, pending (provisional) and cancelled-and-returned value; primary revenue = delivered + pending. |
| Reason | Nana sees the uncertainty instead of a single figure that hides it. |
| Alternative | Exclude pending; count only delivered. |
| Trade-off | Three figures instead of one. |
| Evidence | E-032 a: 69.59 to 71.91 % pending when exported 1 to 6 days after the order, 0 % from 7 days. |
| Limitation | A reporting choice, not an accounting standard: the memo states it. The final outcome of pending lines cannot be verified. |

### DR-25: The large account: kept, flagged, reported both ways
| Item | Explanation |
|---|---|
| Decision | Keep customer 100001's rows; add `is_bulk_account`; every promotion result is shown with and without it. |
| Reason | Whether it is a genuine wholesale customer cannot be established from the data. |
| Alternative | Exclude it; keep it without a flag. |
| Trade-off | Two versions of each promotion figure. |
| Evidence | E-031 C: 35.41 % of net value, 0.70 % of lines. E-032 e: browses like other buyers. |
| Limitation | Which version is right is for Nana to say; the memo asks her. |

### DR-26: Finance's corrections: applied as given, once **ADR-003**
| Item | Explanation |
|---|---|
| Decision | Apply `correct_discount_ghs` as given, once per (order_id, line_no); the 2 duplicate rows are logged as `duplicate_correction`; the 5 with no order are not applied and are logged as `correction_order_not_found`. Before and after are shown through the table's snapshot history. |
| Reason | Finance's amounts are the record; we apply them once, keep their history and log what cannot be matched. |
| Alternative | Recalculate the discounts ourselves. |
| Trade-off | Finance's rounding is used (13 lines differ from ours by at most 0.01 GHS). |
| Evidence | E-028 leads 7 and 8; E-031 D: they add 347,582.51 GHS; E-035: 1,884 applied, 5 + 2 rejected. |
| Limitation | The 5 unmatched refunds cannot be checked; listed under "Could not verify". |

## Pipeline design decisions (approved 2026-12-15)

### DR-27: Curated tables partitioned by month **ADR-002** (events superseded by DR-36)
| Item | Explanation |
|---|---|
| Decision | `events` partitioned by month of `event_ts`; `order_lines` by month of the corrected `order_ts`. Reference tables unpartitioned. |
| Reason | One month is one partition, so the month job replaces exactly one; 24 partitions of a sensible size. |
| Alternative | (B) By day from the start. (C) No partitioning. |
| Trade-off | Day-level questions read a whole month until a day field is added. |
| Evidence | E-047: the starting layout measured. |
| Limitation | Chosen before measuring. For events it was replaced by day partitions in the mid-lab change (DR-36); order lines keep it. |

### DR-28: One `rejected` table for every source
| Item | Explanation |
|---|---|
| Decision | Every row that leaves the pipeline goes to `kk.rejected` with source, reason code, key, run id and the row as JSON. Reason codes come from one list in `rules.py`. |
| Reason | One place for an auditor to look; one shared list of reasons. |
| Alternative | One rejected table per source, with typed columns. |
| Trade-off | The row is JSON text, not typed columns. |
| Evidence | The reconciliation in `data_findings.md`. |
| Limitation | Querying inside the JSON needs `from_json`. |

**Amended (2026-12-15):** the JSON holds the row's cleaned values plus `source_file`, the raw file it came from, instead of the raw row. Reason: building raw JSON for all 108 million events to keep about 430,000 would carry a large text column through the most expensive step; the raw exports are never modified, so the original can always be read back from `source_file`.

### DR-29: The full rebuild writes each table in one atomic commit
| Item | Explanation |
|---|---|
| Decision | `CREATE OR REPLACE TABLE ... AS SELECT` for every curated table. |
| Reason | A run killed part way leaves the previous version visible, never half a result, and the table history is kept for time travel. |
| Alternative | Drop the table, then create it. |
| Trade-off | Tables are replaced one at a time, so after a crash some can be from the new run and some from the old; `ops.run_log` shows which run finished. |
| Evidence | E-037, E-053: runs killed part way left no half table; the tables already replaced were set back. |
| Limitation | The `lake` catalog is a file-system catalog: safe for one writer at a time only. Enforced by `kloudkart/guards.py` in every job that writes curated or ops tables: a job refuses to start while any other pipeline job runs, including another run of itself (E-076, E-078). |

### DR-30: One month reprocessed by overwriting its partition
| Item | Explanation |
|---|---|
| Decision | The month job overwrites only that month's partition, in one atomic commit per table, using the same cleaning functions as the full rebuild. |
| Reason | Other months stay untouched; the same code means the month's result must equal the full rebuild's. |
| Alternative | Delete the month's rows, then insert (two commits). |
| Trade-off | The month's input must include late arrivals (up to 7 days into the next month, E-028 lead 11). |
| Evidence | E-041: 2024-11 and 2026-03 equal the full rebuild, other months untouched. Target: E-058, E-059. |
| Limitation | An arrival later than the measured 7 days would be missed by a month job but caught by a full rebuild. |

### DR-31: Corrections applied as a second commit (MERGE) **ADR-003**
| Item | Explanation |
|---|---|
| Decision | Write `order_lines` uncorrected first, then MERGE Finance's corrections as a separate commit. |
| Reason | Before and after are two snapshots, so "the numbers before and after" is one time-travel query. |
| Alternative | Apply the corrections inside the first write. |
| Trade-off | Two commits per rebuild; between them the table is valid but uncorrected (the run log shows the run unfinished). |
| Evidence | E-035: 1,884 applied, 5 + 2 rejected, +347,582.51 GHS, snapshot before and after printed. E-036: checks DR-26 and DR-31 pass. |
| Limitation | See the follow-up. |

**Follow-up (2026-12-16):** the before-corrections snapshot is found as the parent of the order_lines snapshot current when the last successful full rebuild ended, not as the newest snapshot's parent, which month jobs move (E-042). The maintenance job tags it (`before_corrections_<snapshot>`) so snapshot expiry never removes it (E-061).

### DR-32: Smoke test before every real run
| Item | Explanation |
|---|---|
| Decision | `work/tools/smoke_test.py` runs before every real run. It tries every Iceberg operation the pipeline uses, through the pipeline's own functions, on throwaway tables in `lake.smoke_test`; only reads the dev and history tables (their snapshots must be unchanged); and removes its tables and folder at the end, even after a failure. |
| Reason | It catches a compatibility problem before an expensive run starts. |
| Alternative | (a) Let the real run find the problem (an early dev run crashed in its last stage after about 3 minutes). (b) Test in a separate environment with the same versions: needs outside network access to download the Iceberg jar. (c) Test only on the dev copy, which writes the dev tables. |
| Trade-off | About a minute per real run; any new Iceberg operation must be added to it. |
| Evidence | E-034 (8 of 8), growing to 15 steps as operations were added (E-051). |
| Limitation | Proves the operations work on a few rows, not that the pipeline is correct or fast on the full history. |

### DR-33: The corrections MERGE reads a computed copy of its source
| Item | Explanation |
|---|---|
| Decision | Before the MERGE, the corrections to apply and to reject are computed with `localCheckpoint()`, so the MERGE source no longer depends on reading `order_lines`, the table it writes. |
| Reason | It separates the MERGE source from its target and avoids the planning error a self-referencing MERGE caused. |
| Alternative | (a) `.cache()`: this is what failed. (b) `collect()` to the driver: moves data through the driver and does not scale. (c) A staging table: an extra table and commit for no benefit. |
| Trade-off | The computed rows cannot be recomputed if lost; in local mode a loss ends the job anyway, and the rows are few (at most 1,891). |
| Evidence | Before: a dev rebuild failed in the corrections stage with `[INTERNAL_ERROR] ... No plan for TableReference`. After: the dev rebuild succeeded and its checks passed. E-034 step 3. |
| Limitation | Based on the observed error; no documentation describing this limit was found. Recheck after an upgrade. |

### DR-34: Leftover files of a stopped write are removed by Iceberg after its minimum age
| Item | Explanation |
|---|---|
| Decision | Routine maintenance removes unreferenced files with Iceberg's `remove_orphan_files` at its default age (3 days). |
| Reason | Leftover files are invisible to readers, so they never affect the numbers; Iceberg refuses a shorter interval because a file still being written looks the same as a leftover. |
| Alternative | Force the clean-up at once through Iceberg's Java action, overriding its safety rule. |
| Trade-off | Leftovers use disk space for days. |
| Evidence | E-037: an interval under 24 hours was refused by Iceberg. |
| Limitation | For drill 1, superseded by DR-38. |

### DR-35: Promotion performance method **ADR-005**
| Item | Explanation |
|---|---|
| Decision | D1: a promotion covers its calendar category (`ALL` = whole store). D2: window from `starts_at_local` to before `ends_at_local`, read as UTC; events by `event_ts`, orders by the corrected `order_ts`. D3: comparison windows are the same window moved back 7, 14, 21 and 28 days; a window is left out if any promotion overlaps it, if it touches 2025-07-12 or 2025-07-13 (the shop was closed), or if it starts before 2024-10-01; baseline = mean of the windows kept; `baseline_windows_used` (0 to 4) is stored. Lift % = (actual − baseline) ÷ baseline × 100, null when no window is kept. D4: revenue net of discount = quantity × unit_price_ghs − discount_ghs after corrections, as delivered, pending and cancelled + returned; primary revenue = delivered + pending. D5: two rows per promotion, with and without the large account. D6: a separate job and check, one atomic write to `lake.kk.promotion_performance`. |
| Reason | Hour of day and day of week drive traffic, so the same clock hours on the same weekday are the fair comparison; four weeks back keeps growth from inflating the lift. |
| Alternative | Hero product only; the 7 previous days or whole-day averages; delivered revenue only; inside `rebuild_all`. |
| Trade-off | A promotion early in the history, or after another, has fewer than 4 comparison windows; the stored count shows it. |
| Evidence | E-039: 148 rows, 9 of 9 checks including independent recounts of three promotions. |
| Limitation | A historical comparison, not a controlled experiment: paydays and holidays are not adjusted for, so a lift does not prove cause. The memo and the page say so. |

### DR-36: Mid-lab change 1: events by day, changed in place; order lines stay by month **ADR-002**
| Item | Explanation |
|---|---|
| Decision | Change `events` from `months(event_ts)` to `days(event_ts)` in place (`evolve_layout.py`); `order_lines` keeps `months(order_ts)`. Later rebuilds write the new layout. No partition by category. |
| Reason | The brief asks for the change without rebuilding two years; an in-place layout change rewrites nothing. Only events are large enough to gain. Category is not a column of `events` (it comes from `products`), and Adwoa groups by category rather than filtering on one, so a category layout would skip nothing. |
| Alternative | (B) Both tables by day. (C) No layout change, rows sorted inside each month. A full rebuild into the new layout, which the brief rules out. |
| Trade-off | Many more, smaller event files; old files keep the month layout until rewritten. |
| Evidence | E-048 (in place, same snapshot, nothing rewritten); E-049, E-062: same answers; on the fully day-partitioned table the 7-day question is 0.25 s faster and the 90-day question 1.42 s slower (medians of the six paired differences); E-052 (compacted to 730 day files). |
| Limitation | The 90-day cost is stated next to the 7-day gain in ADR-002. |

### DR-37: Mid-lab change 2: every corrected line carries Finance's reason, added in place **ADR-003**
| Item | Explanation |
|---|---|
| Decision | Add `correction_reason` to `order_lines` in place, filled by the corrections MERGE with Finance's text exactly as given; NULL on every line not corrected. A correction with a missing or blank reason stops the job. The rebuild and the month job set it too. Before states kept by tags with no expiry. |
| Reason | It is exactly what Finance asked for, in their wording, without a rebuild. |
| Alternative | (B) Also the date raised. (C) A reason code mapped from Finance's text, which could show an auditor a reason Finance never wrote. |
| Trade-off | The original discount is not a column: it is shown by time travel to the tagged before-corrections snapshot. |
| Evidence | E-050: 1,884 lines with a reason, one partition rewritten, totals and figures unchanged. E-060: the rebuild path equals the in-place path on all 21 columns. |
| Limitation | None found. |

### DR-38: A stopped write's leftovers are deleted the same day, through the maintenance job only (supersedes DR-34 for drill 1)
| Item | Explanation |
|---|---|
| Decision | `maintain_tables.py --leftovers --table T` lists the data files under the table's `data/` folder that no snapshot references, judged against Iceberg's own all-snapshots file list; saves the list with its count and SHA-256; deletes nothing. `--confirm` recomputes the list, refuses if it changed, deletes exactly those files, then checks every file any snapshot or tag references is still on disk. One table per run; refuses while another job runs. |
| Reason | The drill asks to clean up what the failed run left behind during the lab; Iceberg's own clean-up would leave them for days. |
| Alternative | (A) Same-day listing only, deletion later (DR-34). (C) Iceberg's Java action with no age check. |
| Trade-off | Our code decides what is unused; reduced to checkable steps (Iceberg's file list, data files only, a saved list with a checksum, every referenced file proven on disk afterwards). |
| Evidence | Smoke steps 11 and 12; E-051, E-052 (0 leftovers on the real tables); E-053 (our own practice of drill 1, twice on dev, before the instructor's drill). |
| Limitation | Same-day deletion of real leftovers is proven only on a throwaway table. A file a running job is still writing looks like a leftover; the guard against another running job protects it. |

## Measurement and tuning decisions

### DR-39: The month job computes its cleaning once and cleans only the order lines near the month (runtime report, tuning rows)
| Item | Explanation |
|---|---|
| Decision | (1) In `reprocess_month.py` only, the shared intermediate results of the cleaning are kept once computed with `localCheckpoint`, so the write, the counts and the rejected-rows comparison use one computation. (2) Before cleaning, the month job keeps only the order lines recorded within one day of the month; every export is still read and contract-checked. The full rebuild uses neither. |
| Reason | The Spark UI showed the month job's rejected-rows comparison re-running the whole cleaning (E-054), and the order-lines stage cleaning all 5,310,290 lines to keep about 203,000. Both are removed without changing any rule, so the month must still equal the full rebuild. |
| Alternative | (B) Move the rejected-rows comparison out of the timed job: reaches the target by moving work outside the timer. (C) Settings only: advisory partition size 16 MiB, within noise (E-056). (D) Choose exports from footer statistics: more code for the same effect. |
| Trade-off | The checkpointed results hold about 5 million rows for the length of the month job; a lost checkpoint ends the job. |
| Evidence | E-055 (247 s to 203 s), E-057 (every copy of a line shares its recorded time), E-058 (August median 182 s to 145 s, beyond the noise; same rows on three months), E-059 (December median 130 s), E-061 (the rebuild path unchanged on the history). |
| Limitation | The events stage (about 110 s, mostly reading the small-file period) is now the largest cost and was not changed. |

### DR-40: Settings left at their defaults
| Item | Explanation |
|---|---|
| Decision | Keep Spark's defaults for adaptive execution (on), the advisory partition size (64 MiB) and the read-task size (128 MiB), and keep zstd compression. |
| Reason | Every change tried was within noise or slower, by a rule fixed before each run. |
| Alternative | Advisory size 16 MiB (E-056, within noise); adaptive execution off (E-074, +43 s); 32 MiB read tasks (E-074, +24 s); snappy or gzip (E-070, 38.7 % larger or 1.2 % smaller, reads not separable). |
| Trade-off | The full rebuild's large read tasks still spill (E-071, E-072); smaller read tasks for the rebuild itself were not tested. |
| Evidence | E-056, E-070, E-074. |
| Limitation | Measured on one month (August 2025) and one compression sample; ADR-004 states what remains untested. |
