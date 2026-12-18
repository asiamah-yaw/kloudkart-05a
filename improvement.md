# Improvement beyond the brief: a promotion page for Nana

- **Author:** Yaw Omari Asiamah
- **Date:** 2026-12-17
- **Evidence:** E-075 (the page running on the lab machine), E-039 (the promotion-performance table it shows)

**Assumptions:**

1. Nana opens the page on the lab machine; its port is bound to that machine only (127.0.0.1).
2. The page shows the figures as last exported by `export_reference_figures.py --dataset history`; after a rebuild, the export runs again before the page shows new numbers.
3. "Fewer one-off requests for Adwoa" is an expectation, not a measurement.

## The problem it solves

Nana's question is "what did each promotion actually do?". The pipeline answers it in the promotion-performance table: 74 promotions, each measured against the same hours on the same weekday in up to four earlier ordinary weeks, with and without the large account (customer 100001). That table is 148 rows of figures in a table format only Spark can read. Today Nana can only get an answer by asking Adwoa or me to run a query, and she sees one promotion at a time in whatever form we send.

Two parts of the answer are easy to lose in a query result:

1. **The large account changes the story.** For Black Friday 2025 the revenue uplift is +153.4 % without it and +114.9 % with it (E-039). Nana needs to see both, side by side, for any promotion.
2. **What the comparison rests on.** Weeks that held another promotion or a closed day are left out, so some promotions are compared with four ordinary weeks, some with two, and two with none. An uplift is only as good as the weeks behind it.

## What I built

A read-only page, [work/app/promotion_page.py](work/app/promotion_page.py) (250 lines), run in the existing pandas container (2 CPUs, 2 GiB) and opened in a browser on the lab machine. The start command is in the file's header.

- **A promotion picker** for all 74 promotions, by name, date and code.
- **A switch for the large account:** left out (the default, as in the memo) or included. The sentence beside the chart always gives the other answer too.
- **A card for the chosen promotion:** discount, window, the ordinary weeks it is compared with, and tags for its kind (flash sale or whole store), its category and how many weeks the comparison uses.
- **Five tiles:** views, cart adds, purchases, orders and revenue (GHS, net of discount, delivered plus pending), each with its uplift. Hovering shows the ordinary-week average.
- **A chart of the five uplifts,** with revenue split into delivered, pending and cancelled or returned.
- **A table of every promotion** with orders, revenue and both uplifts. Revenue uplift is shaded by quarter of all promotions.
- **A footnote** saying that uplift compares with past weeks and is not proof of cause, and when the figures were last exported.

How it stays honest:

- **It computes nothing new.** It reads the figures the pipeline exported from the promotion-performance table (`work/reports/figures_spark_history.csv`, written by `export_reference_figures.py`) and the promotion calendar. Every number on the page is a number already checked (E-039), and the same numbers the memo uses (E-075).
- **It cannot change anything.** It writes no file and no table.
- **It does not start a second Spark session,** so it cannot slow a timed run.

Screenshots: [the top of the page](work/reports/ui/ui_08a_promotion_page_top.png) and [the table](work/reports/ui/ui_08b_promotion_page_table.png).

## What it is worth to Nana

- **She can answer her own question, for any promotion, without a meeting.** She picks a promotion and reads what it did against ordinary weeks. Before, each answer took a request to Adwoa or me.
- **She sees the large-account effect every time.** The switch makes it impossible to quote one figure without knowing the other exists. This is the single biggest swing in the numbers (Black Friday 2025: +153.4 % or +114.9 %).
- **She can judge how much to trust each uplift.** The card says which weeks were compared, and the two promotions in the first weeks of the history say "no comparison" instead of showing a made-up figure.
- **The page and the memo cannot disagree.** Both come from the same checked table.
- **For Adwoa:** fewer one-off requests for promotion figures. This is an expectation, not measured.

## What it cost

- **Code:** one file, 250 lines. No change to the lab's own files and no new container: it uses the pandas container the brief already provides.
- **Dependencies:** Streamlit 1.68.0 and the 33 packages it needs, pinned in [work/app/requirements.txt](work/app/requirements.txt), installed into `work/.deps/` (460 MB, E-075, not committed). The install command is in [VERSIONS.md](VERSIONS.md); the start command is in the page's header.
- **One start-up flag that is easy to forget:** Streamlit installed outside the usual package folder starts in development mode and shows "Not Found". The run command includes `--global.developmentMode false` (E-075).
- **Speed:** the first load took about a minute on the lab machine, while the libraries are read through the Windows shared folder (observed, not timed). After that the page responds at once.

What it does not do:

- **It shows the figures as last exported.** After a full rebuild, `export_reference_figures.py --dataset history` must run again before the page shows new numbers. The footnote shows the export time so a stale page is visible.
- **It runs on the lab machine only.** Its port is bound to that machine (127.0.0.1), so nobody else on the network can open it. Putting it in front of Nana on her own laptop needs a shared host and a sign-in, which this lab does not provide.
- **It names one account number, customer 100001.** This is the account finding F-03 must name. The page shows no other customer.
