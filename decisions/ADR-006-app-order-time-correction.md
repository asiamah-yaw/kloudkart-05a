# ADR-006: App order times from March 2025 to April 2026 are corrected one order at a time, from each order's own purchase event, and the recorded time is kept

- **Status:** Accepted
- **Date:** 2026-12-18
- **Decision owner:** Yaw Omari Asiamah

## Context

The most dangerous problem the diagnosis found is in the order times, not the order values ([data_findings.md](../data_findings.md), F-01):

1. Every order placed on the app (Android and iOS) from March 2025 to April 2026 is stamped one hour after the moment it was placed. Web and WhatsApp orders are on time (E-029 lead 18).
2. The first shifted order is stamped 2025-03-01 01:02:25 and the last 2026-05-01 00:58:50; inside that period, 1,282,958 of 1,283,000 app purchase events are one hour before their order, and 42 are on time (E-031 A).
3. Promotions last two hours, so an app order in a promotion's last hour is stamped after the promotion ends and counts as an ordinary sale: 39,189 order lines with a promotion code fall outside their window, 11.5 % of the 341,639 lines with a calendar promotion code (8,619 + 30,570; 97,038 + 244,601; E-028 lead 17). Promotions look weaker than they were, and the ordinary weeks they are compared with look stronger.
4. Daily and monthly totals move too: 34,420 lines are on the wrong day and 1,100 in the wrong month (8,553 + 25,867; 315 + 785; E-031 B).

Every order line has a purchase event (E-028 lead 6), and on web and WhatsApp every order agrees with its purchase event to the minute in every month (E-029 lead 18), so the purchase event gives an independent clock for each order.

**Assumptions:**

1. The purchase event's time is right and the order's time is wrong, not the other way round: the events agree with web and WhatsApp orders to the minute, and moving the shifted orders back one hour puts every promotion line inside its window, with 0 before the start and 0 after the end (E-031 B).
2. The error is exactly one hour: every shifted gap is 58 to 62 minutes (lead 18).
3. Event times stored without a zone are UTC; Ghana has no daylight saving (DR-14).

## Decision

For each order whose purchase event is 58 to 62 minutes before its `order_ts`, I subtract one hour from `order_ts`, and I keep the time as recorded in `order_ts_recorded`; a flag `time_corrected` marks the line. Every other order keeps its time. The rule lives once in `work/kloudkart/rules.py` (`APP_SHIFT_GAP_MINUTES = (58, 62)`, `APP_SHIFT_HOURS = 1`) and is applied by the cleaning in both the full rebuild and the month job (DR-20). The month and partition of an order line follow the corrected time.

## Alternatives considered

### Alternative A: Subtract one hour from every app order in the date range

- **How it would work:** for every order with channel `app` stamped from 2025-03-01 01:00 to 2026-05-01 01:00, subtract one hour.
- **Why it is attractive:** no join to the events; simple to explain.
- **Why rejected:** it depends on boundaries read from the data, and the boundary hour is shared: 42 app purchase events inside the period are on time (E-031 A), most likely orders just after the fix that share the last shifted hour. A date rule would shift those wrongly. The per-order rule corrects exactly the orders whose own event shows the shift.

### Alternative B: Use the purchase event's time as the order time for every order

- **How it would work:** replace `order_ts` with the purchase event's time on every line.
- **Why it is attractive:** one rule for all channels, no thresholds.
- **Why rejected:** on the correct orders the event is 0 to 1 minute before the order (lead 13), so every order time in the history would move by up to a minute, including the 3.8 million lines that are right. It changes data that has no error.

### Alternative C: Leave the times as recorded and flag the affected lines

- **How it would work:** keep `order_ts`, add a flag, and let each report decide.
- **Why it is attractive:** nothing is changed in the data.
- **Why rejected:** the promotion table and every daily figure would still count 39,189 promotion lines as ordinary sales, unless every query repeated the correction. The brief asks for a history that is "cleaned once and trusted by everyone".

## Consequences

- **What this buys:** promotion windows count the app orders placed inside them, so the lift is not understated; daily and monthly totals put 34,420 and 1,100 lines where they belong; the original time is still in every row (`order_ts_recorded`), so an auditor can see both.
- **What this costs:** the order cleaning needs the curated purchase events, so the order lines are built after the events in every run; 1,274,179 lines (25 % of the curated order lines) carry a time that differs from the export (E-035).
- **What it costs the client if I am wrong:** if the order clock was right and the event clock wrong, every app promotion from March 2025 to April 2026 would be overstated by the orders placed in the hour after it ended (at most the 39,189 lines above), and 34,420 lines would sit on the wrong day. The recorded time is kept in every row, so the correction can be undone by removing the rule from `rules.py` and running one full rebuild.
- **What would make me revisit this:** Kloud Kart's app team confirming which clock was wrong; a new period with a different gap (the rule acts only on 58 to 62 minutes, and check DR-20 looks only at that range, so a new error of another size would be neither corrected nor flagged; the diagnosis's gap test, lead 13, is what would show it); any order whose purchase event is missing (none today, E-028 lead 6).

## What this survives

- **Four rule checks on every rebuild** (`work/checks/check_curated.py`, DR-20): no order left with its purchase event 58 to 62 minutes before `order_ts`; only app orders corrected; every corrected line's recorded time exactly one hour after its `order_ts`; every uncorrected line's `order_ts` equal to its recorded time. All pass on the full history (E-036, E-061).
- **The month job:** a reprocessed month equals the full rebuild row for row, including the corrected times, on months inside and outside the shifted period (2025-07, 2025-08, 2025-11, 2025-12, 2026-03; E-058, E-059, E-060).
- **The month boundary:** an order corrected across midnight at the end of a month moves to the earlier month; the month job reads order lines recorded within a day of the month for exactly this reason (E-057, DR-39).
- **Not verified:** which 42 on-time app events these are, one by one (E-031 A).
