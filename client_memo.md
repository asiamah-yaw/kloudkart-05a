# Memo to Nana

**From:** Yaw Omari Asiamah
**Date:** 2026-12-17
**Subject:** What two years of promotions did, and whether you need to pay for a cluster

## What I found

**Your promotions work, and strongly.** A two-hour flash sale typically brought about **18 times** (E-039) the orders its category gets in the same two hours on an ordinary week (8 to 42 times across the 70 flash sales that could be compared). Black Friday 2024 brought **2.7 times** the orders and **2.6 times** the revenue of ordinary Fridays. These figures leave out one very large account (below).

**Five data problems would have misled you (data findings); all are handled:**

1. App orders from March 2025 to April 2026 were stamped one hour late, so about 1 in 9 items sold with a promotion code seemed to be sold after the sale ended.
2. November 2025, Black Friday included, was sent twice and would have counted double.
3. One account holds **35 % of all order value after discount**: Black Friday 2025's revenue uplift is 153 % without it and 115 % with it.
4. The old and new websites name visits differently, so promotions before July 2025 would have shown no visits.
5. Five days of February 2026 activity, almost all of it 10 to 12 February, arrived twice.

**Finance's corrections:** 1,884 (E-035) app order lines from the 17 March 2026 sale had lost their discount. Applying Finance's list adds **347,582.51 GHS** of discount, so that sale's revenue after discount is that much lower. Each corrected line carries Finance's reason; before and after can be shown at any time.

**You do not need a cluster.** One ordinary machine rebuilds the two-year history in under 20 minutes (E-061, E-065) and any month in under 3. At three times today's volume it is still correct, but takes about 55 minutes and 5.5 minutes.

## What I built

| What you asked for | Status | Evidence |
|---|---|---|
| One cleaned history of every shopper action and order line | Done: all 113.2 million rows received accounted for, each removed row with its reason | Data findings (E-061) |
| Every promotion against comparable ordinary days | Done for 74 promotions, with and without the large account; the first 2 have no earlier weeks to compare | E-039 |
| Finance's corrections, before and after on request | Done: 1,884 lines, +347,582.51 GHS of discount | E-035, E-050 |
| Full rebuild under 20 minutes | Met: slowest of three runs 19 min 41 s, 19 s to spare | E-061 |
| One month under 3 minutes | Met on every month tested: slowest run 2 min 47 s | E-058, E-059, E-074 |
| A cluster answer, today and at triple volume | Not needed today; at triple, correct but slower | Decision note 1, E-065 |

## What I recommend

1. **Do not pay for a cluster now.** Look again if your data grows by half, or a full rebuild passes 20 minutes.
2. **Decide what account 100001 is**: a real wholesale buyer or a test account. Until then, read results both ways.
3. **Tell me how long a rebuild may take at triple volume.** If 55 minutes is too long, the next step is a larger single machine, one saving already measured, or one idea not yet tested, not a cluster.
4. **Ask Finance to confirm** revenue counts delivered plus still-pending orders, pending marked provisional.

## What I could not stand behind

- That a promotion caused its uplift: past weeks are compared, paydays and holidays are not adjusted for.
- Whether account 100001 is real.
- Which orders 5 refunds in Finance's list belong to (1,136.00 GHS): their order numbers do not exist, so they were not applied.
- How 554,092 order lines still pending at export ended up.
- Real growth: the triple-volume test used three copies of today's data.
- The 20-minute margin: a slower day could miss it.
