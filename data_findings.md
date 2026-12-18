# Data findings: Kloud Kart, two years of storefront exports

- **Author:** Yaw Omari Asiamah
- **Date:** 2026-12-17
- **Status:** Final. Every finding is backed by a committed test on the full history, and the reconciliation is measured on the curated tables built by the pipeline. Evidence IDs (E-0xx) refer to the evidence register in [evidence/register.md](evidence/register.md).

## Assumptions

1. The two years are 2024-10-01 00:00 to 2026-09-30 23:59:59. The order exports cover exactly this period ([profile_values_history.txt](work/reports/profile_values_history.txt)).
2. All times are UTC, which is Accra time: Ghana has no daylight saving.
3. Revenue net of discount for an order line = quantity × unit_price_ghs − discount_ghs, in Ghana cedis (GHS).
4. The data is the full history for cohort `cohort_1` at scale 1.0. Numbers from the 2 % development copy are never quoted.
5. **Personal data.** The exports hold no names, e-mail addresses or phone numbers. `customer_id` and `session_id` are pseudonymous: they cannot name a person on their own, but Kloud Kart can link them to its customer records, so they are treated as personal data. They are kept because two findings need them (F-03 groups by customer, F-09 by guest status). They stay in the curated tables; reports show counts, never lists of customers, apart from the one account number F-03 must name.

## Summary

The exports hold 107,923,388 shopper events and 5,310,290 order lines. Twelve problems were confirmed, each with an exact test. The most dangerous for Nana's question "did this promotion work?" is that **every app order from March 2025 to April 2026 is stamped one hour late**: 11.5 % of the order lines that used a promotion code would be counted after their promotion ended, so promotions look weaker than they were. Close behind: the two storefronts **name events differently**; **one customer account carries 35.41 % of all order value**; and **November 2025's orders, including Black Friday, were exported twice**.

Seventeen things that look wrong were tested and are fine; they are listed so nobody "fixes" them. Five things cannot be verified from the data and are listed with what would settle them.

Every test lives in [work/diagnosis/](work/diagnosis/) and is run by `work/jobs/run_diagnosis.py`. Its output is in [diagnosis_history.txt](work/reports/diagnosis_history.txt) (leads 1 to 24) and [diagnosis_only_25_history.txt](work/reports/diagnosis_only_25_history.txt) (lead 25). "Lead N" below refers to those reports.

## Reconciliation

Raw rows are counted from the files themselves ([check_raw_contract_history.txt](work/reports/check_raw_contract_history.txt): Spark row counts equal the file footers for every source, E-027). Curated and rejected rows are **measured** in the tables the pipeline builds: after writing each table, the full rebuild counts its rows and stops unless, for every source, raw = curated + rejected (a stopped run is logged as failed; [runbooks/recovery.md](runbooks/recovery.md) section 4 puts its tables back), and writes every count with its reason to `lake.ops.reconciliation` and every rejected row to `lake.kk.rejected`. The figures below are from the latest rebuild ([rebuild_all_run3_history.txt](work/reports/rebuild_all_run3_history.txt), E-061); every rebuild since the first (E-035) gave the same counts in every bucket. Each rejected count was predicted by the diagnosis before the pipeline existed, and the rebuild matched every prediction.

| Stage | Rows | Delta | Reason |
|---|---|---|---|
| Events, raw: old storefront | 35,338,244 | | |
| Events, raw: new storefront | 72,585,144 | | |
| Events, raw: total | 107,923,388 | | |
| Duplicate event copies (F-07) | | −429,495 | `duplicate_event` |
| Events outside the two years (lead 12) | | −583 | `outside_window` (113 + 470) |
| **Events, curated (`lake.kk.events`)** | **107,493,310** | | 107,923,388 − 429,495 − 583 |
| Order lines, raw: exports 2024-11-02 to 2025-07-02 | 1,594,772 | | |
| Order lines, raw: exports 2025-08-02 to 2026-10-02 | 3,715,518 | | |
| Order lines, raw: total | 5,310,290 | | |
| Older copy of the re-sent November 2025 lines (F-04) | | −220,811 | `superseded_by_newer_export` |
| **Order lines, curated (`lake.kk.order_lines`)** | **5,089,479** | | 5,310,290 − 220,811; equals the count of distinct (order_id, line_no) (lead 25) |
| Finance corrections, raw | 1,891 | | |
| Repeated correction rows (F-11) | | −2 | `duplicate_correction` |
| Corrections with no matching order (F-10) | | −5 | `correction_order_not_found` |
| **Corrections, applied (one per order line)** | **1,884** | | 1,891 − 2 − 5 |
| Products | 1,200 | 0 | |
| Promotions | 74 | 0 | |

No order line falls outside the two years (lead 12). The duplicate events and the edge events do not overlap: the duplicates are all from February 2026 (lead 25c).

Rows kept but flagged (not removed), measured in the same rebuild: order time moved back one hour 1,274,179 lines (F-01); pending, not yet settled 554,092 lines (F-05); bulk account 35,637 lines (F-03). Applying the 1,884 corrections raised the total discount from 113,329,123.69 GHS to 113,676,706.20 GHS, **+347,582.51 GHS** (F-06); the table's snapshot before the corrections is kept and tagged, so an auditor can see both (E-035, E-050).

## Findings, ranked by risk

### F-01: App order times are one hour late, March 2025 to April 2026 (Severity: Critical)

- **What it is:** every order placed on the app (Android and iOS) between 1 March 2025 and 30 April 2026 has an `order_ts` one hour after the moment it was placed. Web and WhatsApp orders are correct.
- **How I detected it:** each purchase event was compared with its order's `order_ts` (lead 13). The gaps fell into two groups: 0 to 1 minute, and 60 to 61 minutes. Splitting the second group (lead 18) showed it only on the app, only on Android and iOS, and only from March 2025 to April 2026, evenly across all ten cities. Lead 24 fixed the boundaries: the first shifted order is stamped 2025-03-01 01:02:25 and the last 2026-05-01 00:58:50. It also tested the direction: moving the shifted orders back one hour puts every promotion line inside its window, with 0 before the start and 0 after the end.
- **Scale:** 1,282,958 of 1,283,000 app purchase events in the period (lead 24). 1,274,179 order lines (314,780 + 959,399, each line once; lead 24).
- **Effect on the client's number:** promotions last two hours. An app order in the last hour is stamped after the promotion ends, so it counts as an ordinary sale. 39,189 order lines with a promotion code fall outside their promotion for this reason (8,619 + 30,570; lead 17). That is 11.5 % of the 341,639 lines with a calendar promotion code (97,038 + 244,601). Promotions look weaker than they were, and the "ordinary" comparison looks stronger. Daily totals also move: 34,420 lines are on the wrong day (8,553 + 25,867) and 1,100 in the wrong month (315 + 785; lead 24).
- **What I did about it:** decision, applied by the cleaning pipeline: for each order whose purchase event is 58 to 62 minutes before `order_ts`, subtract one hour; keep the recorded value in `order_ts_recorded`.
- **Residual risk:** the correction trusts the purchase event's clock. Every web and WhatsApp order agrees with its event to the minute, which supports it. 42 app purchase events inside the period are on time; they are most likely orders just after the fix that share the last shifted hour, but this was not checked one by one.

### F-02: The two storefronts name events differently (Severity: High)

- **What it is:** the old storefront records `page_view` and `cart_add`; the new one records `view` and `add_to_cart`. `search`, `wishlist` and `purchase` are the same in both.
- **How I detected it:** the value profile lists every event type in each source ([profile_values_history.txt](work/reports/profile_values_history.txt)).
- **Scale:** 30,073,452 old-storefront events (26,462,803 `page_view` + 3,610,649 `cart_add`), every view and cart add before 12 July 2025.
- **Effect on the client's number:** a count that filters on the new names finds no views and no cart adds for any promotion before 12 July 2025, so their funnels start at zero.
- **What I did about it:** decision, applied by the cleaning pipeline: one vocabulary using the new names (`page_view` → `view`, `cart_add` → `add_to_cart`).
- **Residual risk:** none found.

### F-03: One customer account carries 35.41 % of order value (Severity: High)

- **What it is:** customer 100001 holds every order line with quantity above 50, buys every month on every channel, and uses promotion codes like other shoppers.
- **How I detected it:** large quantities in the value profile (lead 14), all of them belonging to one customer (lead 23), its size (lead 24), and its browsing compared with other buyers (lead 25).
- **Scale:** 35,637 lines (0.70 % of lines) in 11,849 orders; 29,448 lines with quantity 51 to 200; net 2,251,787,242.48 GHS = 35.41 % of all net order value (all statuses, each line once; lead 24).
- **Effect on the client's number:** a handful of this account's orders landing inside or outside a two-hour window can swing that promotion's revenue lift either way. If the account is a test account, total revenue is overstated by about a third.
- **What I did about it:** decision, applied by the cleaning pipeline: keep its rows, flag them `is_bulk_account`, and show every promotion result with and without it.
- **Residual risk:** whether it is a real wholesale buyer or a test account cannot be told from the data (see "Could not verify"). It browses like other buyers: 2.59 views per purchase against 2.6 for everyone else in sessions that end in a purchase (lead 25).

### F-04: November 2025's orders were exported twice (Severity: High)

- **What it is:** the export of 2026-01-05 is a second copy of every line in the export of 2025-12-02 (orders of November 2025).
- **How I detected it:** the value profile shows both exports with exactly 220,811 rows. Lead 1 found every one of those lines in both exports and in no other. Lead 21 showed the second copy is the newer one and differs only where a pending line had since settled.
- **Scale:** 220,811 extra lines. 31,012 differ, only in `status`: pending → delivered 28,123, pending → cancelled 1,751, pending → returned 1,138 (lead 21).
- **Effect on the client's number:** orders and revenue for November 2025 count twice, including Black Friday 2025 (28 November, store-wide).
- **What I did about it:** decision, applied by the cleaning pipeline: when the same line arrives in more than one export, keep the one with the latest `exported_at`; the older copy goes to the rejected rows as `superseded_by_newer_export`.
- **Residual risk:** none for November. Other months were never refreshed (F-05).

### F-05: "Pending" means "not settled when exported", at the end of every month (Severity: Medium)

- **What it is:** each month's orders are exported on the 2nd of the next month. Lines exported 1 to 6 days after the order are about 70 % pending; lines exported 7 or more days after are never pending.
- **How I detected it:** lead 21 showed pending lines settling between two exports. Lead 25 measured pending by days from order to export: 69.59 % to 71.91 % for 1 to 6 days, 0 % from 7 days (0 of 3,594,724 lines exported 11 or more days after the order).
- **Scale:** 585,104 pending lines, net 733,492,540.04 GHS (lead 25). After F-04 keeps the refreshed November copy, which has no pending lines, 554,092 remain (585,104 − 31,012).
- **Effect on the client's number:** if revenue counts only delivered lines, the last six days of every month look weaker, and so does any promotion in them.
- **What I did about it:** decision, applied by the cleaning pipeline: keep the status as recorded and add `status_settled`; report delivered value, pending value (provisional) and cancelled-and-returned value separately; provisional revenue = delivered + pending. This definition is a reporting choice for Nana and Finance to confirm.
- **Residual risk:** what happened to the pending lines cannot be verified. Lines that had settled ended delivered 90.51 %, cancelled 6.0 %, returned 3.5 % (lead 25); that mix is an estimate for the pending ones, not a measurement.

### F-06: One promotion's app discounts were not recorded (Severity: Medium)

- **What it is:** during one promotion on 17 March 2026, 19:00 to 21:00, app order lines carry the promotion code but a discount of 0.
- **How I detected it:** promotion lines without a discount by channel and month (lead 9): 2,095 on the app in March 2026 against 125 to 716 in other months. Every other calendar promotion line's discount equals its promotion's percentage (lead 22). Finance's correction list covers these exact lines (lead 7), and its amounts match the promotion's percentage: 1,871 exactly, 13 within 0.01 GHS (lead 24).
- **Scale:** 1,884 lines; 347,582.51 GHS of discount missing (lead 24).
- **Effect on the client's number:** that promotion's revenue net of discount is overstated by 347,582.51 GHS until corrected.
- **What I did about it:** decision, applied by the cleaning pipeline: apply Finance's corrected discounts, once per line, with the before and after kept in the table's history. Mid-lab, Finance asked that every corrected line say why: each of the 1,884 lines now carries Finance's reason in `correction_reason`, added to the existing table without rebuilding the history; only March 2026 was rewritten and no amount moved (E-050).
- **Residual risk:** Finance's rounding is used; it differs from a recalculation by at most 0.01 GHS on 13 lines.

### F-07: Five days of events (almost all of them 10 to 12 February 2026) were delivered twice (Severity: Medium)

- **What it is:** events from 9 to 13 February 2026 arrived once in the normal daily folders and again in one extra file in the folder of 16 February 2026.
- **How I detected it:** exact count of distinct `event_id` against rows (lead 2); the copies are identical and always in a different folder. Lead 25 traced every copy to the one extra file and to those event days.
- **Scale:** 429,495 extra rows: views 321,591, cart adds 44,021, searches 26,808, purchases 20,411, wishlist 16,664 (half of the rows sharing an id; lead 2).
- **Effect on the client's number:** views, cart adds and purchases for those days count twice, for any promotion running then.
- **What I did about it:** decision, applied by the cleaning pipeline: keep one row per `event_id`, the first copy to arrive; the others go to the rejected rows as `duplicate_event`.
- **Residual risk:** none found. Old and new event ids cannot collide (old ids start `E`, new ids `ev`), and every repeated id's copies are identical.

### F-08: Event prices are in different units (Severity: Low)

- **What it is:** the old storefront records prices in cedis (`price_ghs`, with decimals); the new one in pesewas (`price_pesewas`, whole numbers, 100 per cedi).
- **How I detected it:** each event price compared with the product's list price (lead 3): every price equals the list price, a promotion price or zero in its own documented unit; 0 rows in the wrong unit.
- **Scale:** every priced event of the new storefront, from 13 July 2025.
- **Effect on the client's number:** none on her measures: revenue comes from the order lines, which are in cedis in both export versions. Any value worked out from events would be 100 times too large.
- **What I did about it:** decision, applied by the cleaning pipeline: all money in cedis, `decimal(12,2)`.
- **Residual risk:** old prices are stored as floating point; rounding to two decimals matched the list price in every tested row.

### F-09: Guest shoppers are recorded two ways (Severity: Low)

- **What it is:** a shopper who is not logged in has no `customer_id` (null) in the old storefront and `customer_id` 0 in the new one.
- **How I detected it:** the value profile (null count old, minimum 0 new), then shares by event type (lead 5): the two match (for example views 33.4 % and 33.44 %); purchases are never by guests in either.
- **Scale:** 22,725,749 new-storefront events with customer 0 (1,592,460 + 1,818,101 + 18,178,365 + 1,136,823); 11,048,623 old-storefront events with none (lead 5).
- **Effect on the client's number:** none on her measures. Any count of customers would make "customer 0" the biggest shopper.
- **What I did about it:** decision, applied by the cleaning pipeline: guests are null in both.
- **Residual risk:** the new export writes customers as text (`C0000123`), turned into the number 123. A badly shaped id would become null and look like a guest. Today there are none (0 badly shaped, lead 6), and the rule check "every customer_id is a number" passes on every rebuild ([check_curated_history.txt](work/reports/check_curated_history.txt)); a future export that breaks the shape would show there first.

### F-10: Five corrections match no order (Severity: Low)

- **What it is:** five rows in Finance's list, all "customer complaint refund", name order ids with 11 characters (for example `KK-97820888`); every real order id has 10.
- **How I detected it:** each correction matched to the order lines (lead 7).
- **Scale:** 5 rows, 1,136.00 GHS (120.00 + 198.00 + 100.00 + 372.00 + 346.00).
- **Effect on the client's number:** none if left out; they cannot be applied.
- **What I did about it:** decision, applied by the cleaning pipeline: not applied; kept in the rejected rows as `correction_order_not_found`.
- **Residual risk:** see "Could not verify".

### F-11: Two corrections appear twice (Severity: Low)

- **What it is:** two order lines each have two identical correction rows.
- **How I detected it:** corrections grouped by order and line (lead 8): 2 repeated, 0 with different amounts or reasons.
- **Scale:** 2 rows.
- **Effect on the client's number:** none if a correction replaces the discount; doubled if a correction were added on.
- **What I did about it:** decision, applied by the cleaning pipeline: one correction per line; the repeat goes to the rejected rows as `duplicate_correction`.
- **Residual risk:** none found.

### F-12: Most new-storefront files are tiny (Severity: Low for the numbers; matters for speed)

- **What it is:** from 13 July to 13 October 2025 the new storefront wrote many small files a day.
- **How I detected it:** files and rows per file by file name (lead 25).
- **Scale:** 8,843 small files holding 12,578,600 rows, 1 to 2,391 rows each (average 1,422), against 355 later files averaging 167,823 rows and the 1 re-sent file of F-07. The small files are 96.1 % of the new storefront's 9,199 files (8,843 ÷ 9,199) and hold 17.3 % of its rows (12,578,600 ÷ 72,585,144).
- **Effect on the client's number:** none. Every read of that period has to open thousands of files, which is slower.
- **What I did about it:** the curated tables are written one file per day for events and one per month for order lines, and the maintenance job compacts any day that has more. Measured: one month in this small-file period takes longer than the largest month (August 2025 145 s against December 2025 130 s, E-058, E-059), and a deliberately fragmented month answered the 7-day question in 4.45 s against 0.72 s after compaction (E-052). Details in [runtime_report.md](runtime_report.md) and [ADR-002](decisions/ADR-002-curated-table-layout.md).
- **Residual risk:** none for the numbers.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| Events with no `product_id` and no price | Millions of rows with missing values | They are exactly the searches: 0 non-search events without a product, 0 searches with one (lead 16) |
| Events with no `order_id` | 33,665,755 old and 69,147,743 new rows missing it | Only purchases have an order: 0 purchases without one, 0 other events with one (lead 16) |
| `app_version` missing on 32,835,744 events | 45 % of new events | Missing exactly on web and desktop events, present on every Android and iOS one (lead 16) |
| Event prices below the list price | Prices that do not match the catalogue | They are the promotion price shown to shoppers: price ÷ list price is 0.6 to 0.9, the promotions' 10 % to 40 % (lead 3) |
| Order lines at price 0 | Free goods | All 11,637 carry the code FREEGIFT (lead 14) |
| Sales before a product's launch | 435 lines dated before `launched_on` | All are FREEGIFT lines at price 0 (lead 20) |
| FREEGIFT is not in the promotion calendar | A code with no promotion | It is a gift added to promotion orders, not a promotion itself (leads 14, 17) |
| Discounts up to 482,491.81 GHS | Implausibly large | 0 discounts exceed their line's value; they are large lines (lead 14) |
| Promotion lines with no discount | 1.4 % to 3 % of them, every month | 11,637 are FREEGIFT and 1,884 are F-06: 13,521 in total, exactly the count found (leads 9, 22) |
| Customer ids `C0000123` and `123` | Two formats | The same customer: every purchase event names the same number as its order (lead 6) |
| Event times without a time zone, and with UTC | Two time types | The same clock: web and WhatsApp orders agree with their events to the minute (leads 13, 18) |
| Events landing in a later folder | Rows "in the wrong month" | Delivery delay, up to 7 days, never before the event (lead 11). 429,495 of the 3 to 7 day group are F-07's copies (lead 25) |
| Almost no events on 12 and 13 July 2025 | Two empty days | The shop was closed for the switch-over: orders stop too, 71 lines on 12 July and none on 13 July (lead 19) |
| Events just outside the two years | 113 before, 470 after | Browsing in sessions inside the window: 25 sessions that go on to buy, 44 that started inside it (lead 25). Cut by time on purpose (Assumption 1) |
| 1,181 product ids for 1,200 products | Looks like duplicates | That was an estimate; the exact count is 1,200 unique, 0 unknown ids anywhere (lead 15) |
| Lagos among Ghana's cities | A city outside Ghana | A steady 5 % in every source: 1,766,250 of 35,338,244 old events, 79,586 of 1,594,772 and 186,359 of 3,715,518 order lines ([profile_values_history.txt](work/reports/profile_values_history.txt)) |
| The two order systems overlap on 1 July 2025 | Possible double counting | A clean handover: the old one ends at 00:58 with 77 lines, the new one starts the same day, 0 order ids in both (lead 10) |

## Could not verify

| Question | Why the data cannot settle it | What would settle it |
|---|---|---|
| Is customer 100001 a real wholesale buyer or a test account? | It behaves like a buyer apart from its quantities and value (F-03) | Kloud Kart's customer records, or Nana |
| Which orders do the five unmatched refunds belong to? | Their order ids do not exist (F-10) | Finance's source spreadsheet |
| What happened to the 554,092 lines still pending? | No later export refreshed them (F-05) | A fresh export of those months |
| Is "delivered + pending" the revenue Finance reports? | A reporting choice, not in the data (F-05) | Finance's definition |
| Are the 42 on-time app events inside the shifted period orders just after the fix? | Not checked one by one (F-01) | A one-by-one check; it changes at most 42 orders |
