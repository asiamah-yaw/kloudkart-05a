# Runtime report: two years of Kloud Kart history on one ordinary machine

- **Author:** Yaw Omari Asiamah
- **Date:** 2026-12-17
- **Status:** Final. Every figure comes from a run on the lab machine and points to its evidence ID (E-0xx, [evidence/register.md](evidence/register.md)) and its report file under [work/reports/](work/reports/).

## Assumptions

1. Only runs inside the provided containers at their pinned limits count: Spark 4 CPUs and 6 GiB, the Pandas and DuckDB container 2 CPUs and 2 GiB, no swap (E-019, E-043).
2. "Stopwatch" is the wall-clock time of the whole command, Spark start-up included, taken by the shell around the command and logged in [wallclock_history.txt](work/reports/wallclock_history.txt). It is the headline figure. "Job total" is the job's own clock.
3. A run during which the laptop locked or slept is void: Windows pauses the virtual machine, so the time is not the job's (E-046). Each timed block on the history was checked for this: stopwatch minus job total stayed at 5 to 15 s. The triple-volume runs have no stopwatch line (not captured), so only their job clock is reported.
4. The full history is 107,923,388 events and 5,310,290 order lines (E-024). "Triple" is the same history copied three times with new ids (E-063).
5. A setting or code change is kept only if its median beats the baseline median by more than the baseline's own spread, with identical answers (rule fixed before the runs).

## Target

| Target (from the brief) | Measured as |
|---|---|
| A full rebuild of the curated tables in **under 20 minutes** (1,200 s) | Stopwatch of `rebuild_all.py --dataset history`, three runs, slowest reported |
| One month reprocessed in **under 3 minutes** (180 s) | Stopwatch of `reprocess_month.py --dataset history --month …`, three runs on the largest month and on the slowest month, slowest reported |
| Where and why the Pandas baseline fails, its peak memory and the largest scale it survives | `measure_pandas_baseline.py` at growing scales, memory sampled every second |

## Method

- **Hardware:** a laptop with an Intel Core i7-10510U (4 cores, 8 logical processors), Windows with Docker on WSL 2 (the Docker VM has 8 CPUs and 15.5 GiB, E-012). Spark runs in local mode in one container limited to 4 CPUs and 6 GiB (E-019): one machine, no cluster.
- **Software:** Spark 4.1.2, Iceberg 1.11.0, Java 21 (E-018); DuckDB 1.5.6 (E-044); the analyst's script unchanged (E-043).
- **What was timed:** from the command's start to its end, including Spark start-up. Per-query times inside a job (layout and compression tests) exclude start-up and come from the job's own clock.
- **Runs:** three runs for each target and each tuning row, in alternating order where two settings are compared. The median and the slowest run are reported. Single runs are labelled as such.
- **Warm or cold:** Spark caches nothing between runs; the operating system's file cache is not controlled, which is why runs alternate.
- **Settings:** Spark's defaults, printed in every report: shuffle partitions 200, adaptive execution on (coalescing on, advisory partition size 64 MiB, skew join on), maxPartitionBytes 128 MiB, openCostInBytes 4 MiB. Three setting changes were measured; none beat the defaults, so none was kept (E-056, E-074).
- **Machine use during runs:** plugged in, screen on; browser, Docker, an editor and a chat window open; Teams, Slack and Outlook closed.
- **How to reproduce:** the commands in each evidence entry, or the README's run order; `work/tools/run_all.sh` runs the rebuild path, README steps B1 to B8, in one command (E-073).

## Results

| Scenario | Runs | Median | p95 | Worst | Target met? |
|---|---|---|---|---|---|
| Full rebuild, history, final code and layout (E-061) | 3 | 1,130 s | n/a (3 runs) | **1,181 s** | **Yes, 19 s under 1,200 s.** Not a comfortable margin |
| Full rebuild, history, before the layout change (E-035, E-045) | 2 | n/a | n/a | 1,205 s (stopwatch) | No: 1,137 s job time once, then 1,205 s stopwatch |
| Month reprocess, December 2025, the largest month (E-059) | 3 | 130 s | n/a (3 runs) | **138 s** | **Yes** |
| Month reprocess, August 2025, the slowest month (small files) (E-058) | 3 | 145 s | n/a (3 runs) | **147 s** | **Yes** |
| Month reprocess, August 2025, final code, defaults, later session (E-074) | 3 | 154 s | n/a (3 runs) | **167 s** | **Yes** |
| Month reprocess, July and November 2025 (E-058) | 1 each | 127 s and 111 s | n/a | n/a | Yes (single runs) |
| Pandas baseline, full history (E-043) | 1 | n/a | n/a | killed after 26.1 s | **Fails**: out of memory while still reading the clickstream |
| Pandas baseline, largest scale that finished: 0.0275 of the history (E-043) | 1 | 36.1 s | n/a | n/a | Survives at 3,116,902 rows, peak 1,963.0 MiB of 2,048 MiB |
| DuckDB, full history, 2 CPUs / 2 GiB (E-046) | 1 valid | 333.8 s (stopwatch 335 s) | n/a | n/a | Same 3,717 figures as Spark; peak 1,961 MiB; 3,280 MiB spilled to disk |
| Full rebuild at triple volume, Spark 4 CPUs / 6 GiB (E-065) | 1 | 3,283 s | n/a | 3,283 s | No, measured against today's 1,200 s target: 2.7 times over |
| December 2025 at triple volume (E-066) | 3 | 326 s | n/a (3 runs) | 338 s | No, measured against today's 180 s target |
| DuckDB at triple volume, 2 CPUs / 2 GiB (E-067, E-068) | 4 | n/a | n/a | stopped after 49 to 85 s | **Fails**: did not fit inside its memory limit (`memory_limit = '1.5GB'`) after 3,622 to 4,478 MiB had spilled to disk |

### Where and why the Pandas baseline fails (E-043)

The analyst's script reads every clickstream file into memory and joins the pieces before it does anything else. Memory grows with the number of rows:

| Scale | Rows (events + order lines) | Outcome | Peak memory (ru_maxrss) |
|---|---|---|---|
| 0.02 | 2,271,096 | finished, 41.1 s | 1,533.0 MiB |
| 0.025 | 2,834,591 | finished, 35.1 s | 1,810.9 MiB |
| **0.0275** | **3,116,902** | **finished, 36.1 s (largest that survives)** | **1,963.0 MiB** |
| 0.03 | 3,395,910 | killed after 38.1 s (out of memory, exit −9) | 2,108.3 MiB |
| 1.0 (full history) | 113,233,678 | killed after 26.1 s, still reading clickstream files | 2,004 MiB of process memory (anon) at the kill |

The largest scale that survives is about **1/36 of today's data**. The script holds every row in memory at once (about 517 bytes per row, a fit on two finished runs, *estimate*), so the 2 GiB limit is reached long before the full history is read. Reports: [pandas_baseline_scale_1.txt](work/reports/pandas_baseline_scale_1.txt), [pandas_baseline_scale_0.0275.txt](work/reports/pandas_baseline_scale_0.0275.txt), [pandas_baseline_runs.csv](work/reports/pandas_baseline_runs.csv).

### The same job in Spark, with Spark UI evidence (E-061, E-071, E-072)

The rebuild spends most of its time in the events stage (948 to 1,034 s of 1,078 to 1,165 s job time). The Spark UI of the slowest rebuild shows why ([work/reports/ui/](work/reports/ui/)):

- **De-duplication plan** ([ui_05a](work/reports/ui/ui_05a_events_plan_scans.png), [ui_05b](work/reports/ui/ui_05b_events_plan_sort_exchange.png), [ui_05c](work/reports/ui/ui_05c_events_plan_window_write.png)): both storefronts are scanned (30 old files, 692.6 MiB, 35,338,244 rows; 9,199 new files, 1,270.9 MiB, 72,585,144 rows). Spark first sorts each read task's rows by event id inside the task to drop copies early, then exchanges 107,922,805 rows into 200 partitions, sorts again and keeps one row per event id: **107,493,310 rows**, the curated count.
- **Read stage** ([ui_02](work/reports/ui/ui_02_read_stage_summary.png), [ui_04](work/reports/ui/ui_04_read_stage_slowest_tasks.png)): 303 tasks; the median task takes 0.5 s and reads 43,059 rows; the largest takes 58 s and reads 5,315,467 rows. The stage spilled 16.4 GiB in memory and 4.4 GiB to disk, **all of it in the large tasks** (median spill 0 B, max 960 MiB): about 5 million rows do not fit in one task's sort memory.
- **Uneven tasks do not lengthen the stage** ([ui_03](work/reports/ui/ui_03_read_stage_task_timeline.png), [task_list_history.txt](work/reports/task_list_history.txt)): in all three rebuilds the stage's wall time equals its total task time divided by the 4 cores (268.5 s = 1,073.9 / 4; 321.0 = 1,284.2 / 4; 275.3 = 1,101.0 / 4). The large tasks start first and finish by about 130 s; small tasks keep the other cores busy.
- **No skew in the shuffles:** no stage's largest shuffle read is over 5 times the median while that task runs over 10 % of the stage (E-071). The large shuffle (22 tasks after adaptive execution merged 200 partitions) has a ratio of 1.1.
- **The raw events are read twice** per rebuild (stages 26 and 32, the same input each time (Spark reports 299.3 MiB, a figure caveat 4 explains is not reliable for these reads), 684 to 738 task-seconds for the second read, E-061). This is the clearest remaining saving (see Caveats).

### Did the targets hold?

- **20 minutes: met on the final layout and code, by a small margin.** The slowest of three rebuilds took 1,181 s, 19 s under 1,200 s (E-061). Before the layout change it was missed once (1,205 s, E-045). The margin is small, and the events stage varies by about 90 s between runs (948 to 1,034 s), so a slower day could miss it.
- **3 minutes: met on every month tested with the final code.** The slowest month (August 2025, small-file period) took 142 to 167 s (E-058, E-074) and the largest month (December 2025) 123 to 138 s (E-059). With the original code it was missed (247 s, E-054).
- **At triple volume, on the same one machine: both are missed** (3,283 s; 320 to 338 s). The brief's targets are for today's volume; whether Kloud Kart could accept these times at triple volume is not known (see [ADR-001](decisions/ADR-001-distributed-processing.md)).

## Before / after

Tuning rows, each on the full history, with identical answers on both sides (month check 6 of 6, rule checks all passing):

| Query / stage | Before | After | Change |
|---|---|---|---|
| Month job: compute the cleaning once, not again for the job's own check (code, August 2025; E-054 → E-055; UI [ui_06](work/reports/ui/ui_06_month_before_option_a.png) / [ui_07](work/reports/ui/ui_07_month_after_option_a.png)) | 247 s (1 run) | 203 s (1 run) | −44 s; the repeated stage (41 s, 453.2 MiB shuffle) gone. Kept |
| Shuffle: advisory partition size 64 MiB (default) against 16 MiB (setting, August 2025, alternating; E-056) | median 186 s (170 to 193) | median 183 s (182 to 194) | −3 s, inside the 23 s spread: **not kept**. De-duplication stage 7 → 29 tasks; a 798 MiB spill disappeared, but the wall time did not move |
| Month job: clean only the order lines recorded within a day of the month (code, August 2025; E-057 → E-058) | median 182 s (180 to 188) | median 145 s (142 to 147) | −37 s, beyond the noise; order-lines stage 51 → 16 s. Kept |
| Adaptive execution on (default) against off (setting, August 2025, final code, 3 settings in rotating order; E-074) | on: median 154 s (148 to 167) | off: median 197 s (186 to 200) | **+43 s with it off**, beyond the 19 s spread. Without it every shuffle keeps 200 partitions: the de-duplication and the write run 200 mostly tiny tasks instead of 5 to 8, and the order-lines stage takes 44 to 51 s instead of 18 to 19 s. **Kept on** |
| Read-task size: maxPartitionBytes 128 MiB (default) against 32 MiB (setting, same session; E-074) | median 154 s; read stage 114 tasks | median 178 s (174 to 181); read stage 456 tasks | **+24 s**, beyond the spread: more, smaller tasks cost more start-up; events stage 112–126 s → 134–137 s. **Not kept**. August has no large old-format files and no spill, so this does not test the spill of the full rebuild's large read tasks |
| Curated events: month partitions → day partitions (layout; full rebuild, E-045 → E-061) | 1,190 s job, 1,205 s stopwatch | 1,095 to 1,181 s stopwatch | Events stage 1,044 s → 948 to 1,034 s |
| Adwoa's 7-day question: month files → day files (layout A/B, 6 alternating pairs; E-062) | median 1.11 s; 5,430,484 rows and 97.5 MiB read | median 0.82 s; 1,191,466 rows and 18.3 MiB read | −0.25 s (median of the six paired differences); 78 % fewer rows read |
| Adwoa's 90-day question: month files → day files (same A/B; E-062) | median 3.65 s; 3 files, 8 tasks | median 5.17 s; 90 files, 50 tasks | **+1.42 s** (median of the six paired differences), slower in 6 of 6 pairs: 90 small day files cost more to open than 3 large month files |
| Small files → compacted (September 2026, 7-day question; E-052) | 3,000 files, 4.45 s | 30 files, 0.72 s | −84 %; same answer |
| Compression: zstd (in use) against snappy and gzip (September 2026, 6 orderings; E-070) | zstd 69.14 MiB; 7-day 0.50 s; whole-month scan 2.23 s | snappy 95.91 MiB (+38.7 %), 0.41 s, 2.04 s; gzip 68.30 MiB (−1.2 %), 0.53 s, 2.46 s | Read times inside the noise: **keep zstd** |

The same maintenance run on the small-files experiment table also expired snapshots and removed orphan files: 31 snapshots to 3, 29 manifest lists removed, 3 orphan files removed ([work/reports/maintain_tables_experiment.txt](work/reports/maintain_tables_experiment.txt), E-052).

## Caveats

1. **Single runs** where stated: the two baseline rebuilds before the layout change, the compute-the-cleaning-once pair (247 s → 203 s, a 44 s gap against a month-run noise of about 30 s, E-056), the triple rebuild, and July and November 2025. Month times drift between sessions: the same code and settings gave a median of 145 s at 10:10 (E-058) and 154 s at 18:12 (E-074), which is why every comparison is made within one session.
2. **One slow block is excluded:** on 2026-12-16 at 13:22 to 13:44 every step ran about twice as long as usual with no change to its work (E-048); its times are not used.
3. **Not tested:** `spark.sql.shuffle.partitions` other than 200 (adaptive execution already merges them, E-072, E-074), and smaller read tasks **in the full rebuild**, where the large old-format files spill (E-074 tested them on one month without large files). Removing the second read of the raw events in the rebuild (about 700 task-seconds) is measured as a cost but not built.
4. **Spark's input-byte figures for the raw reads are not reliable** in this setup (a task reading 5 million rows shows a few KiB), so file sizes and row counts are used instead (E-071, E-072).
5. **Triple volume is a synthetic copy** (E-063): the same customers, products and mix three times. It shows the pipeline stays correct and how time grows with volume; real growth (new customers, more products, different file sizes) may behave differently.
6. **At triple volume the comparison is uneven:** Spark passed on 4 CPUs / 6 GiB, DuckDB failed on 2 CPUs / 2 GiB. The size DuckDB would need is not measured.
7. **The layout A/B can be reproduced only on this catalog:** the month-layout version exists only in this table's history, kept by the tag `pre_m1_month_layout` (E-049).
8. **The laptop is shared with the operating system and an editor.** A dedicated machine of the same size was not measured. Times are what this laptop measured.
