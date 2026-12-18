# ADR-004: Uneven work is measured and left as it is: no salting or repartitioning, adaptive execution kept on

- **Status:** Accepted
- **Date:** 2026-12-17
- **Decision owner:** Yaw Omari Asiamah

## Context

The brief asks how I dealt with uneven work across tasks. Two kinds of unevenness were possible here:

1. **In the data:** one product, 10846, is 14.38 % of all events with a product, and a second, 10043, is 11.55 % (E-032 d). Any step that groups or joins by product could give one task far more rows than the others.
2. **In the files:** the old storefront wrote 30 files, the full ones about 30 MiB and 1.5 million rows each, plus smaller month-end files (692.6 MiB and 35,338,244 rows in all), the new one 9,199 files, most of them tiny (average 1,422 rows in the small-file period) (E-032 b, E-071, E-072).

The full rebuild's slowest stage shows uneven tasks: in the read of the raw events the median task takes 0.5 s and reads 43,059 rows, while the largest takes 58 s and reads 5,315,467 rows (E-071, E-072, [ui_02](../work/reports/ui/ui_02_read_stage_summary.png)).

**Assumptions:**

1. Uneven work matters only if it makes the job slower: a stage whose cores are all busy until it ends is limited by its total work, not by its largest task.
2. A shuffle stage shows skew if its largest task reads over 5 times the median **and** runs for over 10 % of the stage's wall time (rule fixed before the measurement, E-071).
3. Spark's defaults apply unless a measurement shows a better setting (runtime report, Method).

What was measured, from every task of the three history rebuilds and the triple one ([task_list_history.txt](../work/reports/task_list_history.txt), [task_list_triple.txt](../work/reports/task_list_triple.txt), [work/reports/ui/](../work/reports/ui/)):

| Question | Answer | Source |
|---|---|---|
| Which read tasks are slow? | 8 tasks (24 at triple) read at least 100 times the median task's rows: 3.8 to 5.3 million each. By file sizes these are the tasks the large files are packed into (about 4 per 128 MiB task); the server does not list which files each task read, so this is not proven file by file | E-071, [ui_04](../work/reports/ui/ui_04_read_stage_slowest_tasks.png) |
| Why are they slow? | Each sorts its rows by event id inside the task, to drop duplicate copies early; about 5 million rows do not fit in the task's sort memory, so each spills about 1.2 GB, memory and disk spill counted together (at most 960 MiB in memory and 271 MiB on disk per task, E-072). All the stage's spill is in these tasks (median 0 B) | E-072, [ui_05b](../work/reports/ui/ui_05b_events_plan_sort_exchange.png) |
| Do they make the stage longer? | **No.** Stage wall time = total task time ÷ 4 cores in every run (268.5 s = 1,073.9 / 4; 321.0 = 1,284.2 / 4; 275.3 = 1,101.0 / 4; triple 907.1 = 3,628.5 / 4). The large tasks start first and end by about 130 s of 268 to 321 s | E-071, [ui_03](../work/reports/ui/ui_03_read_stage_task_timeline.png) |
| Does product skew show in any shuffle? | **No.** No shuffle stage meets the rule in any history or triple rebuild; the main shuffle (22 tasks) has a ratio of 1.1. The rebuild shuffles events by `event_id` and then for the write, never by product | E-071 |
| What does adaptive execution do? | Merges 200 shuffle partitions into 5 to 22 tasks. Switched off, one month took median 197 s against 154 s with it on (+43 s) | E-072, E-074 |
| Do smaller read tasks help? | On one month: 32 MiB read tasks took median 178 s against 154 s (+24 s), from 4 times as many tasks. That month has no large files, so the rebuild's spilling tasks were not tested | E-074 |

## Decision

I leave the work as Spark divides it: no salting, no extra repartitioning, default read-task size, adaptive execution on. The measured uneven tasks come from file sizes, not from the data's products, and they do not lengthen any stage, because Spark starts them first and keeps all four cores busy to the end. No shuffle stage shows product skew by the rule fixed in advance, so there is nothing for a skew fix to fix.

## Alternatives considered

### Alternative A: Salt the product key

- **How it would work:** add a random number to product 10846's and 10043's keys before any grouping by product, so their rows spread over several tasks, then combine the partial results.
- **Why it is attractive:** it is the standard fix when a few keys hold a large share of the rows, and 14.38 % in one product is that shape.
- **Why rejected:** the rebuild never shuffles by product (it de-duplicates by `event_id`, then writes), and no shuffle stage shows skew (E-071). Salting would add code and a second aggregation for no measured gain. Not measured: the promotion-performance job, which groups by promotion and category; it takes 75 s in total (E-039), so a skew there could cost seconds at most.

### Alternative B: Smaller read tasks (`spark.sql.files.maxPartitionBytes`)

- **How it would work:** cap each read task at 32 MiB instead of 128 MiB, so no task holds four large files, and each task's sort fits in memory without spilling.
- **Why it is attractive:** it attacks the measured cause of the slow tasks, the spill.
- **Why rejected (for now):** on one month it made the job 24 s slower (more, smaller tasks cost more start-up), beyond the noise (E-074). That month has no large files, so the test could not show whether it removes the rebuild's spill. To test it, time three rebuilds with the setting against three without, in one session; it was not run because the rebuild already meets its target and the stage is already fully busy.

### Alternative C: Repartition the raw events evenly right after reading

- **How it would work:** `repartition` the 108 million rows into equal tasks before de-duplicating.
- **Why it is attractive:** every task gets about the same rows.
- **Why rejected:** it adds a full shuffle of every event, about 7.3 GiB at today's volume (the size of the existing shuffle, E-072), to fix tasks that do not lengthen the stage.

### Alternative D: Turn adaptive execution off and set the shuffle partitions by hand

- **How it would work:** fix `spark.sql.shuffle.partitions` to a number matched to the data.
- **Why it is attractive:** predictable task counts.
- **Why rejected:** adaptive execution already merges partitions to the data's size, and switching it off cost 43 s a month (E-074). A hand-tuned number was not tested.

## Consequences

- **What this buys:** no extra code, no extra shuffle, and a measured explanation of every slow task, so the reviewer's question "why are some tasks 100 times slower?" has an answer from Spark's own screens.
- **What this costs:** the large read tasks spill about 1.2 GB each, memory and disk spill counted together (at most 960 MiB in memory and 271 MiB on disk per task; 16.4 GiB in memory and 4.4 GiB on disk for the stage; E-072), work a better task size might avoid; the stage runs as long as its total work, about 270 to 320 s.
- **What it costs the client if I am wrong:** if a future export holds a few very large files, a task could start late and end after all the others; the stage, and the rebuild, would then take longer than its total work divided by four. The rebuild report prints each stage's slowest task, so it would show on the next run.
- **What would make me revisit this:** a stage whose wall time clearly exceeds its total task time ÷ 4; a new step that groups or joins events by product inside the rebuild; the 20-minute target being missed with the read stage among the largest costs; 5B's streaming job, whose small batches behave differently.

## What this survives

- **Three rebuilds and triple volume:** the same 8 slow tasks per read (24 at triple), the same full use of the cores, no shuffle skew (E-071).
- **The product skew of the data (14.38 % in one product):** present in the data, absent from the rebuild's shuffles, because those shuffles are not keyed by product.
- **Not tested:** smaller read tasks in the full rebuild, and skew inside the promotion-performance job.
