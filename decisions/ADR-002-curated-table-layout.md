# ADR-002: Events are stored by day and order lines by month, compacted to about one file per partition, compressed with zstd

- **Status:** Accepted
- **Date:** 2026-12-17
- **Decision owner:** Yaw Omari Asiamah

## Context

The curated history is two Iceberg tables Adwoa queries (`lake.kk.events`, `lake.kk.order_lines`) plus small reference tables. Their layout decides how much each question reads and how fast the month reprocess and the full rebuild run. The first layout put both tables in month partitions (DR-27). Part way through the lab, Adwoa said most of her questions now look at the last 90 days, by day and by category, and the brief required the change on the existing tables without rebuilding two years (mid-lab change M1). The 5B streaming lab will read these tables too, by recent days.

**Assumptions:**

1. Adwoa's question is the one in `work/kloudkart/recent_days.py`: views, cart adds and purchases (events), and lines and revenue (order lines), per day and category, for the last 7 or 90 days of the history.
2. Category is not a column of `events` or `order_lines`; it comes from `products` through a join.
3. Layout comparisons are timed in one Spark session in alternating order, with the order lines asked the same question as a control (E-049, E-062).

What was measured on the full history:

| Question or job | Month files | Day files | Source |
|---|---|---|---|
| 7-day question, events | 1 file, 97.5 MiB, 5,430,484 rows read, median 1.11 s | 7 files, 18.3 MiB, 1,191,466 rows read, median 0.82 s | E-062 |
| 90-day question, events | 3 files, 8 tasks, median 3.65 s | 90 files, 50 tasks, median 5.17 s (+1.42 s, median of the six paired differences, slower in 6 of 6 pairs) | E-062 |
| Full rebuild, events stage | 1,014 to 1,044 s | 948 to 1,034 s | E-035, E-045, E-061 |
| Fragmented month (3,000 files) against compacted (30 files), 7-day question | 4.45 s | 0.72 s, same answer | E-052 |
| Compression of one month, 30 day files | zstd 69.14 MiB; snappy 95.91 MiB (+38.7 %); gzip 68.30 MiB (−1.2 %); read times inside the noise | | E-070 |

## Decision

I store `events` partitioned by day of `event_ts` and `order_lines` by month of the corrected `order_ts`, keep about one file per partition through the maintenance job's compaction, and keep Iceberg's zstd compression. The events table was changed from month to day in place, without rewriting any file; later rebuilds write the day layout directly (DR-36, E-048).

This makes Adwoa's 90-day question, which the brief says is now most of her questions, about 1.4 s slower than on month files (median of the paired differences; medians 5.17 s against 3.65 s, E-062). I accept that cost for three reasons: the 7-day question reads 78 % fewer rows and is faster (0.82 s against 1.11 s, E-062); the 5B pipeline reads recent days, which day partitions let it pick out exactly; and the full rebuild's events stage got faster, not slower (E-061). The 90-day cost comes from opening 90 small files in 50 tasks instead of 3 files in 8 tasks (E-062); reducing it is listed under "What would make me revisit this".

## Alternatives considered

### Alternative A: Keep month partitions for both tables (the first layout)

- **How it would work:** 24 month partitions per table; the month reprocess replaces exactly one.
- **Why it is attractive:** fewer, larger files: the 90-day question reads 3 files in 8 tasks and is 1.42 s faster (median of the paired differences; medians 3.65 s against 5.17 s, E-062); the month reprocess maps to one partition.
- **Why rejected:** Adwoa's short questions read whole months: the 7-day question reads 4.6 times the rows it needs (5,430,484 against 1,191,466, E-062). 5B will read recent days, which a month layout cannot skip to. The 90-day cost of day files is real but small (1.42 s on a 5 s question) and is stated, not hidden.

### Alternative B: Day partitions for order lines too

- **How it would work:** `order_lines` by day, like events.
- **Why it is attractive:** one rule for both tables.
- **Why rejected:** order lines are 92.8 MiB in total (E-047); by day that is about 730 files of about 0.13 MiB (*estimate*), the small-file problem E-052 measured, for a question already answered in 1.1 to 2.1 s (E-047).

### Alternative C: Month partitions, rows sorted by day and category inside each month

- **How it would work:** no new partitions; Iceberg's per-file statistics let a reader skip parts of each month file.
- **Why it is attractive:** no extra files, so no 90-day cost.
- **Why rejected:** weaker skipping than partitions, harder to prove with file counts, and not measured. It was not built, so its numbers are unknown; to test it, write September 2026 sorted this way in `lake.exp` and ask the same two questions.

### Alternative D: Partition by category

- **How it would work:** a partition per category.
- **Why it is attractive:** "by category" is in Adwoa's question.
- **Why rejected:** category is not a column of the tables (it comes through a join), and Adwoa groups by category rather than picking one, so every category would still be read.

### Alternative E: Snappy or gzip instead of zstd

- **How it would work:** set `write.parquet.compression-codec` on the tables.
- **Why it is attractive:** snappy reads slightly faster in some runs; gzip is 1.2 % smaller.
- **Why rejected:** by the rule fixed before the test (at least 20 % smaller and not slower), neither beats zstd: snappy is 38.7 % larger, gzip 1.2 % smaller, and read times are inside the noise (E-070).

## Consequences

- **What this buys:** short questions read about a fifth of the rows (E-062); the full rebuild's events stage got faster, not slower (E-061); the layout change cost no rewrite of history (E-048); 5B can read recent days by partition.
- **What this costs:** about 730 event files of about 2 MiB each (median 2.12 MiB, E-052), so a 90-day question opens 90 files and is 1.42 s slower than on month files (E-062); a month reprocess now writes about 30 files instead of one.
- **What it costs the client if I am wrong:** Adwoa's 90-day questions, which are most of her questions, each take about 1.4 s longer than on month files (E-062). If that matters more to her than the short-period and 5B gains, the month layout can be put back in place with the same kind of change used here (replacing the partition field again, then compaction), with no rebuild of history; this reverse change was not run. The month version also stays readable under the tag `pre_m1_month_layout` (E-049).
- **What would make me revisit this:** a measured way to bring the 90-day question back to month-file speed on day files, for example Iceberg's read-split settings packing the 90 day files into fewer tasks, or Alternative C (month files sorted by day and category; not measured); Adwoa saying the 1.4 s matters more to her than the short-period and 5B gains; daily files shrinking further if traffic drops, which would call for compaction into fewer, larger files.

## What this survives

- **Partition evolution without a rewrite:** month and day files coexisted correctly, and a month reprocess across both layouts wrote no row twice (smoke steps 7 and 8, E-048).
- **Maintenance:** compaction moved all 24 old month files into 669 day files with the same 107,493,310 rows on every column and the same figures (E-052).
- **Repeat rebuilds:** three full rebuilds on the day layout gave the same figures and kept every tag (E-060, E-061).
- **Not measured:** how the layout behaves at triple volume for Adwoa's questions (only the rebuild and one month were timed at triple, E-065, E-066).
