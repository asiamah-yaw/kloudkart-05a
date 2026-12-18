# ADR-001: Kloud Kart does not need a cluster; the history runs on one machine with Spark in local mode

- **Status:** Accepted
- **Date:** 2026-12-17
- **Decision owner:** Yaw Omari Asiamah

## Context

Nana asked for a straight answer: does Kloud Kart need distributed processing at today's volume, and at triple it, and what would the cheaper alternative have been? The brief adds two targets: a full rebuild in under 20 minutes and one month reprocessed in under 3, on ordinary hardware with no cloud budget.

**Assumptions:**

1. Today's volume is the full history: 107,923,388 events and 5,310,290 order lines (E-024).
2. "Triple" is the same history copied three times with new ids (E-063). It tests volume, not new kinds of data.
3. Only runs in the provided containers count: Spark 4 CPUs / 6 GiB; the Pandas and single-machine container 2 CPUs / 2 GiB (E-019, E-043).
4. "Distributed" means a cluster of several machines. Spark in local mode on one machine is not distributed: it uses the cores of one computer.

What was measured (details in [runtime_report.md](../runtime_report.md)):

| Engine and size | Today's volume | Triple volume |
|---|---|---|
| The analyst's Pandas script, 2 CPUs / 2 GiB | Killed after 26.1 s, out of memory; the largest scale that finishes is 0.0275 of the history, about 1/36 (E-043) | Not run: it fails at today's volume |
| DuckDB 1.5.6, one process, 2 CPUs / 2 GiB | **333.8 s**, the same 3,717 figures as Spark (E-046) | **Out of memory** in all 4 runs, with 2 threads and with 1 thread: the duplicate count did not fit in its memory limit (`memory_limit = '1.5GB'`) after 3,622 to 4,478 MiB had spilled to disk (E-067, E-068) |
| Spark 4.1.2 in local mode, one machine, 4 CPUs / 6 GiB | Full rebuild **1,095 to 1,181 s** (target 1,200 s: met); one month 123 to 167 s (target 180 s: met) (E-058, E-059, E-061, E-074) | Full rebuild **3,283 s**; December 320 to 338 s; every figure exactly 3 times today's (E-065, E-066) |

## Decision

I run the pipeline on one ordinary machine, with Spark in local mode writing Iceberg tables, and I recommend that Kloud Kart does not pay for a cluster. At today's volume one machine meets both targets. At triple volume one machine still produces correct results, in 55 minutes for a full rebuild; a cluster is not shown to be needed, but whether 55 minutes is acceptable depends on a batch window Nana has not set.

## Alternatives considered

### Alternative A: A Spark cluster (several machines)

- **How it would work:** the same Spark jobs submitted to a cluster, cloud or on premises, so the events stage runs on more cores than one laptop has.
- **Why it is attractive:** the rebuild's time is almost all in one stage that splits into hundreds of tasks (303 at today's volume, 908 at triple, E-071), work that spreads across machines well; it would leave room for growth.
- **Why rejected:** there is no measured need. One machine meets both targets today (E-061, E-059), and at triple it stays correct. A cluster costs money every month and adds machines to run and secure, against a brief that has no cloud budget. Not tested: a cluster was not run, so its speed here is not known.

### Alternative B: DuckDB on one smaller machine (the single-machine alternative actually run)

- **How it would work:** the same cleaning rules written in SQL for DuckDB, one process, 2 CPUs and 2 GiB, as in `work/jobs/duckdb_rebuild.py`.
- **Why it is attractive:** at today's volume it is the cheapest answer: 333.8 s against Spark's 1,095 to 1,181 s, on half the CPUs and a third of the memory, with the same 3,717 figures, every reconciliation bucket included (E-046).
- **Why rejected:** two reasons. First, the job I built writes one database file, without the Iceberg tables the brief requires for the curated history: no table snapshots, so no time travel for Finance's before-and-after, no in-place layout or column changes, no atomic replace for drill 1 (E-046 note). Building those in DuckDB was not built or tested. Second, at triple volume on the same 2 GiB it did not finish: out of memory in all four runs, including with the settings its own error message suggests (E-067, E-068). The memory it would need is not measured.

### Alternative C: The analyst's Pandas script on a bigger laptop

- **How it would work:** keep the existing script and give it more memory.
- **Why it is attractive:** no new code; the analyst already knows it.
- **Why rejected:** it holds every row in memory at once and fails at 1/36 of today's data within 2 GiB (E-043). By the same measurement (about 517 bytes per row, an *estimate* from two finished runs) the full history would need tens of GiB, and triple three times that; it also does none of the cleaning the diagnosis found necessary.

## Consequences

- **What this buys:** both targets met today on hardware Kloud Kart already has; curated tables that keep their history (time travel, tagged before-and-after states, in-place changes); one code base that a cluster could run unchanged if volume ever demands it.
- **What this costs:** Spark is slower than DuckDB at today's volume (1,095 to 1,181 s against 333.8 s, about 3.3 to 3.5 times) and is given more memory; the 20-minute margin is small (19 s on the slowest of three runs, E-061); at triple volume both targets are missed on this machine.
- **What it costs the client if I am wrong:** if volume triples and Kloud Kart needs the rebuild inside 20 minutes, one 4 CPU / 6 GiB machine would take about 55 minutes and a month about 5.5 minutes (E-065, E-066). The fix would then be a bigger machine, the measured savings below, or a cluster, chosen by a new measurement; until then, reports would arrive later than today.
- **What would make me revisit this:** (1) the rebuild missing 1,200 s on two runs in a row; (2) volume growing by half or more; (3) Nana setting a batch window shorter than the measured time at the volume she expects; (4) the measured savings not yet built (one read of the raw events instead of two, about 700 task-seconds, E-061; smaller read tasks in the rebuild, untested, E-074) failing to bring triple volume inside that window.

## What this survives

- **Triple volume:** correct results, every figure exactly 3 times today's, every rule check passing (E-065).
- **A job stopped part way (drill 1):** each table is replaced in one commit, so readers never see half a result, and recovery was practised on the dev copy before the instructor's drill (E-037, E-053).
- **A changed export (drill 2):** files that do not fit their contract stop the job before Spark reads them (E-038).
- **Run-to-run noise:** the targets are judged on the slowest of three runs, in one session, with a pause check (E-061).
- **Not survived, stated:** a full rebuild inside 20 minutes at triple volume on this machine.
