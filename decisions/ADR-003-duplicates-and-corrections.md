# ADR-003: Duplicates are removed by rule and logged; Finance's corrections are merged once, as their own commit, with Finance's reason on each line

- **Status:** Accepted
- **Date:** 2026-12-17
- **Decision owner:** Yaw Omari Asiamah

## Context

The diagnosis found three kinds of repeated data and one list of corrections ([data_findings.md](../data_findings.md)):

1. **Events delivered twice:** 429,495 events from 9 to 13 February 2026 arrived again in one extra file, every copy identical (F-07; E-028 lead 2, E-032 c).
2. **An export sent twice:** the 2026-01-05 export repeats all 220,811 November 2025 lines from the 2025-12-02 export; 31,012 differ, only where a pending line had since settled (F-04; leads 1, 21).
3. **Finance's corrections:** 1,891 rows. 1,884 match an order line and add 347,582.51 GHS of discount missing from one app promotion on 17 March 2026; 2 rows are repeated; 5 name orders that do not exist (F-06, F-10, F-11; E-031 D).

The brief asks for Finance's corrections to be applied with the numbers showable before and after when an auditor asks, and mid-lab Finance asked that every corrected line say why (M2), without rebuilding the history.

**Assumptions:**

1. An event's identity is its `event_id`: old ids start `E`, new ids `ev`, so the two storefronts cannot share one (E-030).
2. An order line's identity is (`order_id`, `line_no`); the newest export of a line is the most accurate (lead 21).
3. Finance's amounts are authoritative: they match the promotion's percentage on all 1,884 lines, 13 of them within 0.01 GHS (E-031 D).

## Decision

1. **Events:** I keep one row per `event_id`, the copy that arrived first (earliest folder, then file name); every other copy goes to `lake.kk.rejected` as `duplicate_event` (DR-19).
2. **Order lines:** when the same line arrives in more than one export, I keep the one with the latest `exported_at`; older copies go to the rejected table as `superseded_by_newer_export` (DR-18).
3. **Corrections:** I write `order_lines` uncorrected, then MERGE Finance's `correct_discount_ghs` as a separate commit, once per line, with Finance's `reason` copied into `correction_reason`; repeated rows are rejected as `duplicate_correction` and unmatched rows as `correction_order_not_found` (DR-26, DR-31, DR-37). The snapshot before the MERGE is tagged and kept, so "before" is one time-travel query.

Every rule is general: a future re-sent file or export is handled the same way, without code naming the file.

## Alternatives considered

### Alternative A: Drop the re-sent event file by its name

- **How it would work:** skip files whose name contains `resend`.
- **Why it is attractive:** no shuffle over 108 million events to find duplicates, so a faster rebuild.
- **Why rejected:** it depends on a naming habit nobody promised; the next re-send could be named like any other file. De-duplicating by `event_id` catches every copy whatever the file is called, and logs each one.

### Alternative B: Keep the older November 2025 export, or keep both

- **How it would work:** keep the first copy that arrived, or count both.
- **Why it is attractive:** "first arrival wins" would match the events rule.
- **Why rejected:** keeping both counts November, including Black Friday 2025, twice. Keeping the older copy keeps 31,012 statuses that are known to be out of date (lead 21).

### Alternative C: Recalculate the missing discounts ourselves

- **How it would work:** discount = quantity × unit price × the promotion's percentage, for the affected lines.
- **Why it is attractive:** no dependency on Finance's file.
- **Why rejected:** Finance owns the numbers. Their amounts already agree with the recalculation (1,871 exactly, 13 within 0.01 GHS, E-031 D), so recalculating would only replace Finance's rounding with mine.

### Alternative D: Apply the corrections inside the first write of `order_lines`

- **How it would work:** join the corrections in before writing, one commit.
- **Why it is attractive:** one commit per rebuild instead of two.
- **Why rejected:** the table's history would then hold no uncorrected version, so "before and after" would need a second copy of the data. As a separate commit it is one query: total discount 113,329,123.69 GHS before, 113,676,706.20 GHS after (E-035).

### Alternative E: Store a reason code instead of Finance's text (M2)

- **How it would work:** map Finance's text to a short code of our own.
- **Why it is attractive:** tidier for counting.
- **Why rejected:** if the mapping were wrong, an auditor would be shown a reason Finance never wrote. Finance's two reasons are kept exactly as written; a correction with a missing or blank reason stops the job rather than inventing one (DR-37).

## Consequences

- **What this buys:** every raw row is accounted for: raw = curated + rejected for every source, checked by the rebuild on each table after writing it, and a mismatch stops the run as failed (E-035, E-061); the auditor's before and after is one query against a tagged snapshot; Finance's reasons are on all 1,884 corrected lines, added without rebuilding the history (E-050).
- **What this costs:** the event de-duplication is the rebuild's most expensive step: a shuffle of 107,922,805 rows, part of an events stage of 948 to 1,034 s (E-061, E-072); every rebuild makes two commits to `order_lines`; the original discount of a corrected line is not a column, only a time-travel query, which depends on the tag being kept.
- **What it costs the client if I am wrong:** if two different events ever shared an `event_id`, one would be dropped as a duplicate (0 such cases today: every copy is identical, lead 2). If a newer export were ever wrong where the older was right, the wrong copy would win; the older one stays in the rejected table and can be recovered.
- **What would make me revisit this:** an export where copies of the same line differ in more than `status`; Finance sending corrections with a new kind of reason; a re-sent file whose copies are not identical.

## What this survives

- **Re-running:** three rebuilds gave the same 429,495 duplicates, 220,811 superseded lines and 1,884 corrections every time (E-035, E-045, E-061).
- **A month reprocess:** the month job applies the same corrections and reasons; March 2026 equals the full rebuild on all 21 columns, reasons included (E-060).
- **Triple volume:** 1,288,485 duplicates and 662,433 superseded lines, exactly 3 times, with no duplicate created between the copies (E-065).
- **A rollback before M2 (rehearsed on the dev copy):** setting `order_lines` back before the reasons were added was detected by the rule check and repaired by re-running the reason step, which then wrote nothing on a second run (E-053).
- **Not verifiable:** which orders the 5 unmatched refunds belong to (F-10).
