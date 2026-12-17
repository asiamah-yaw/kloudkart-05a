# ADR-005: A promotion's lift is measured against the same clock hours on the same weekday in the four weeks before, with and without the bulk account

- **Status:** Accepted
- **Date:** 2026-12-17
- **Decision owner:** Yaw Omari Asiamah

## Context

Nana wants, for every promotion, views, cart adds, purchases, orders and revenue net of discount inside its window, "against comparable ordinary days, so the lift is visible rather than assumed". The calendar holds 74 promotions: 72 two-hour flash sales on one category each, and two store-wide Black Friday days (E-026, lead 17). The data has features that change any comparison: traffic depends on the hour and the weekday; orders grew over the two years; the shop was closed on 12 and 13 July 2025 (lead 19); app order times were one hour late for 14 months (F-01); and one account carries 35.41 % of order value (F-03).

**Assumptions:**

1. Promotion windows are read as UTC, which is Accra time (DR-14).
2. Events are placed by `event_ts`; order lines by the corrected `order_ts` (DR-20).
3. Revenue net of discount = quantity × unit_price_ghs − discount_ghs, after Finance's corrections, in GHS (DR-26).
4. "Primary revenue" = delivered + pending lines (DR-24): pending lines are provisional, so the figure is labelled as such.
5. A promotion covers its calendar category; `ALL` means the whole store (D1).

## Decision

For each promotion I count, inside its window, views, cart adds and purchases (events) and orders and primary revenue (order lines, an order counted once if it has a delivered or pending line in the category). I compare each figure with the average of the same window moved back 7, 14, 21 and 28 days: the same weekday and the same clock hours. A comparison window is left out if any promotion overlaps it, if it touches 12 or 13 July 2025, or if it starts before the history does. Lift % = (actual − baseline) ÷ baseline × 100, left empty when no comparison window is kept. Every promotion has two rows, with and without the bulk account, and each row stores how many comparison windows it used (DR-35, D1 to D6). The table is `lake.kk.promotion_performance`, built by its own job from the curated tables only.

## Alternatives considered

### Alternative A: Compare with the seven days just before

- **How it would work:** the baseline is the same two hours on each of the previous seven days.
- **Why it is attractive:** closest in time, so least affected by growth.
- **Why rejected:** it mixes weekdays, and traffic differs by weekday; it also often lands on the days around another promotion. The same weekday 1 to 4 weeks back keeps the hour and the day equal and is close enough in time that growth over the two years has little room to inflate the lift.

### Alternative B: Compare with whole ordinary days

- **How it would work:** a promotion's two hours against the average whole day without a promotion.
- **Why it is attractive:** simple, and many days to average.
- **Why rejected:** two hours in the evening are not a fair match for a whole day's average; the hour of day drives traffic, so the lift would mostly measure the time of day.

### Alternative C: Count only the promotion's hero product

- **How it would work:** each flash sale names one hero product; count only that product.
- **Why it is attractive:** a sharper signal for the hero.
- **Why rejected:** the discount applies to the whole category (every calendar promotion line's discount equals the promotion's percentage, lead 22), so counting only the hero would miss most of what the promotion sold.

### Alternative D: Count only delivered revenue

- **How it would work:** leave pending lines out.
- **Why it is attractive:** delivered money is certain.
- **Why rejected:** pending is a timing effect (lines exported within six days of the order are about 70 % pending, F-05), so promotions near a month's end would look weaker for reasons that have nothing to do with them. Pending value is labelled provisional instead, and the table also keeps delivered and cancelled-and-returned value separately.

### Alternative E: Leave the bulk account in, or out, without saying

- **How it would work:** one row per promotion.
- **Why it is attractive:** half the rows.
- **Why rejected:** whether the account is a real buyer cannot be verified (F-03), and it moves results a lot: Black Friday 2025's revenue lift is **153.4 % without it and 114.9 % with it** (figures in [figures_spark_history.csv](../work/reports/figures_spark_history.csv)). Nana should see both.

## Consequences

- **What this buys:** every lift is explicit, reproducible and checked: 9 of 9 checks pass, including a plain-Python recalculation of which comparison weeks each of the 74 promotions keeps and independent recounts of three promotions (E-039). Results, bulk account excluded: flash sales lift orders by 676 % to 4,088 % (median 1,741 %) and revenue by 334 % to 13,429 % (median 1,635 %), across the 70 flash sales with a comparison; Black Friday 2024 lifts views 152.3 %, orders 168.0 % and revenue 159.5 % (E-039, figures file).
- **What this costs:** two promotions at the very start of the history (FS2410A, FS2410B) have no comparison window and no lift; Black Friday 2025 keeps only 2 of 4 windows; two rows per promotion.
- **What it costs the client if I am wrong:** lift is a comparison with history, not a controlled experiment. Paydays, holidays or a competitor's sale in the comparison weeks are not adjusted for, so a positive lift does not prove the promotion caused it. If Nana budgets on these lifts as exact causal effects, she may over-invest in the weakest flash sales. The memo says so.
- **What would make me revisit this:** a holiday or payday calendar from Kloud Kart (to leave those weeks out of comparisons); Finance's definition of revenue if it differs from delivered + pending; a decision on the bulk account (then one row per promotion is enough).

## What this survives

- **The app time error:** orders are placed by the corrected time, so the 39,189 promotion lines the error would push outside their window are counted inside it (F-01, lead 17); FS2503A, inside the affected period, was recounted independently (E-039).
- **The shop closure of 12 and 13 July 2025:** comparison windows touching those days are left out.
- **Rebuilds and triple volume:** the table's figures are unchanged by every rebuild (fingerprint `106c047e…`, E-061) and scale exactly at triple volume, lifts unchanged (E-065).
- **Not survived, stated:** cause and effect. The method shows what changed during the promotion, not why.
