"""Check the promotion-performance table against an independent recalculation (DR-35); exit 1 on any failure.

The job's figures are recalculated a different way, without its code:
  - the comparison weeks kept for every promotion, worked out in plain Python
    from the calendar (D3's three rules);
  - every figure of three sample promotions (the first promotion, the first
    store-wide one, the first in the app time-correction period), re-counted
    with simple time filters on the curated tables, window by window;
plus rules every row must keep, and a boundary test of in_windows() on rows
made by hand (start included, end excluded, category, store-wide).

Run:
    docker compose exec spark spark-submit /home/jovyan/work/checks/check_promotion_performance.py --dataset dev
Output is also saved to work/reports/check_promotion_performance_<dataset>.txt.
"""
import argparse
import sys
import traceback
from datetime import datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal

from pyspark.sql import functions as F

from kloudkart import config, promo_performance, rules, tables as tbl
from kloudkart.reports import Report, error_summary
from kloudkart.session import get_spark

TIME = "%Y-%m-%d %H:%M:%S"
CENT = Decimal("0.01")
APP_PERIOD = ("2025-03-01 00:00:00", "2026-05-01 00:00:00")  # DR-20's period, E-031


def calendar(spark, tables):
    """The promotions as plain Python: code, category, start and end (UTC datetimes), sorted by start."""
    rows = spark.table(tables.promotions).select(
        "promo_code", "category",
        F.date_format("starts_at_local", "yyyy-MM-dd HH:mm:ss").alias("start"),
        F.date_format("ends_at_local", "yyyy-MM-dd HH:mm:ss").alias("end")).collect()
    promos = [(r["promo_code"], r["category"], datetime.strptime(r["start"], TIME),
               datetime.strptime(r["end"], TIME)) for r in rows]
    return sorted(promos, key=lambda p: p[2])


def kept_weeks(promo, promos):
    """D3 in plain Python: the comparison weeks kept for one promotion."""
    _, _, start, end = promo
    closed_start, closed_end = (datetime.strptime(t, TIME) for t in rules.SHOP_CLOSED)
    history_start = datetime.strptime(rules.WINDOW_START, TIME)
    kept = []
    for weeks in rules.COMPARISON_WEEKS:
        w_start, w_end = start - timedelta(weeks=weeks), end - timedelta(weeks=weeks)
        overlaps = any(o_start < w_end and o_end > w_start for _, _, o_start, o_end in promos)
        closed = w_start < closed_end and w_end > closed_start
        if not overlaps and not closed and w_start >= history_start:
            kept.append(weeks)
    return kept


def recount(spark, tables, category, w_start, w_end):
    """One window re-counted with plain filters: {(measure, bulk included): value}."""
    start, end = F.lit(w_start.strftime(TIME)).cast("timestamp"), F.lit(w_end.strftime(TIME)).cast("timestamp")
    products = spark.table(tables.products).select("product_id", "category")
    if category != rules.STORE_WIDE:
        products = products.filter(F.col("category") == category)
    events = (spark.table(tables.events).filter((F.col("event_ts") >= start) & (F.col("event_ts") < end))
              .join(products, "product_id"))
    bulk = F.coalesce(F.col("customer_id") == rules.BULK_ACCOUNT, F.lit(False))
    event_row = events.agg(*[
        F.sum(F.when((F.col("event_type") == kind) & keep, 1).otherwise(0)).alias(f"{name}_{label}")
        for name, kind in rules.PROMOTION_EVENTS.items()
        for label, keep in (("with", F.lit(True)), ("without", ~bulk))]).first()
    lines = (spark.table(tables.order_lines).filter((F.col("order_ts") >= start) & (F.col("order_ts") < end))
             .join(products, "product_id")
             .withColumn("net", F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs")))
    primary = F.col("status").isin(*rules.PRIMARY_STATUSES)
    order_row = lines.agg(*[
        agg.alias(f"{name}_{label}")
        for label, keep in (("with", F.lit(True)), ("without", ~F.col("is_bulk_account")))
        for name, agg in (("orders", F.count_distinct(F.when(primary & keep, F.col("order_id")))),
                          ("revenue_primary_ghs", F.sum(F.when(primary & keep, F.col("net")))))]).first()
    values = {}
    for label, included in (("with", True), ("without", False)):
        for name in rules.PROMOTION_EVENTS:
            values[(name, included)] = event_row[f"{name}_{label}"] or 0
        values[("orders", included)] = order_row[f"orders_{label}"] or 0
        values[("revenue_primary_ghs", included)] = Decimal(order_row[f"revenue_primary_ghs_{label}"] or 0).quantize(CENT)
    return values


def compare_sample(spark, tables, promo, promos, written):
    """Every figure of one promotion, both bulk choices: rows breaking the recalculation."""
    code, category, start, end = promo
    weeks = kept_weeks(promo, promos)
    own = recount(spark, tables, category, start, end)
    comparisons = [recount(spark, tables, category, start - timedelta(weeks=w), end - timedelta(weeks=w)) for w in weeks]
    problems = []
    for included in (True, False):
        row = written[(code, included)]
        for measure in promo_performance.MEASURES:
            actual = own[(measure, included)]
            if measure == "revenue_primary_ghs":
                baseline = (sum((c[(measure, included)] for c in comparisons), Decimal(0)) / len(comparisons)
                            ).quantize(CENT, ROUND_HALF_UP) if comparisons else None
                same_actual = Decimal(row[measure]).quantize(CENT) == actual
                same_baseline = (baseline is None and row[f"baseline_{measure}"] is None) or (
                    baseline is not None and Decimal(row[f"baseline_{measure}"]).quantize(CENT) == baseline)
            else:
                baseline = sum(c[(measure, included)] for c in comparisons) / len(comparisons) if comparisons else None
                same_actual = row[measure] == actual
                same_baseline = (baseline is None and row[f"baseline_{measure}"] is None) or (
                    baseline is not None and abs(row[f"baseline_{measure}"] - baseline) <= 0.006)
            lift = (None if not baseline else round(float((Decimal(actual) - Decimal(baseline)) / Decimal(baseline) * 100), 1))
            stored_lift = row[f"lift_{measure}_pct"]
            same_lift = (lift is None and stored_lift is None) or (
                lift is not None and stored_lift is not None and abs(stored_lift - lift) <= 0.051)
            if not (same_actual and same_baseline and same_lift):
                problems.append(f"{code} bulk {included} {measure}: table {row[measure]} / {row[f'baseline_{measure}']} / "
                                f"{stored_lift}, recount {actual} / {baseline} / {lift}")
    return problems


def boundary_test(spark):
    """in_windows() on rows made by hand: start included, end excluded, category, store-wide."""
    windows = spark.createDataFrame(
        [("CAT", 0, "Fashion", "2025-05-02 20:00:00", "2025-05-02 22:00:00"),
         ("ALL", 0, rules.STORE_WIDE, "2025-05-02 20:00:00", "2025-05-02 22:00:00")],
        "promo_code STRING, offset_weeks INT, w_category STRING, w_start STRING, w_end STRING",
    ).withColumn("w_start", F.col("w_start").cast("timestamp")).withColumn("w_end", F.col("w_end").cast("timestamp"))
    rows = spark.createDataFrame(
        [("2025-05-02 19:59:59", "Fashion"), ("2025-05-02 20:00:00", "Fashion"), ("2025-05-02 21:59:59", "Fashion"),
         ("2025-05-02 22:00:00", "Fashion"), ("2025-05-02 21:00:00", "Electronics")],
        "event_ts STRING, category STRING").withColumn("event_ts", F.col("event_ts").cast("timestamp"))
    counts = {r["promo_code"]: r["count"] for r in
              promo_performance.in_windows(rows, "event_ts", windows).groupBy("promo_code").count().collect()}
    return counts == {"CAT": 2, "ALL": 3}, f"matched per window {counts} (expected CAT 2: 20:00:00 and 21:59:59; ALL 3)"


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=sorted(config.DATASETS), required=True)
    args = parser.parse_args()

    spark = get_spark("check_promotion_performance")
    tables = tbl.for_dataset(args.dataset)
    outcomes = []
    with Report("check_promotion_performance", args.dataset, spark.version) as report:
        report.line(f"Checks of {tables.promotion_performance}\n")

        def check(name, test):
            try:
                ok, detail = test()
                result = "PASS" if ok else "FAIL"
            except Exception as error:
                traceback.print_exc()
                ok, result, detail = False, "ERROR", error_summary(error)
            outcomes.append(ok)
            report.line(f"  {result:<6} {name}")
            report.line(f"         {detail}")

        promos = calendar(spark, tables)
        table_frame = spark.table(tables.promotion_performance)
        rows = table_frame.collect()
        written = {(r["promo_code"], r["bulk_account_included"]): r for r in rows}
        codes = {p[0] for p in promos}

        check("two rows per promotion (bulk account included and not)", lambda: (
            len(rows) == 2 * len(promos) and set(written) == {(c, b) for c in codes for b in (True, False)},
            f"{len(rows)} rows for {len(promos)} promotions"))
        check("comparison weeks kept = plain-Python recalculation of D3, every promotion", lambda: (
            not (wrong := [p[0] for p in promos for b in (True, False)
                           if list(written[(p[0], b)]["baseline_weeks_used"]) != kept_weeks(p, promos)]),
            f"promotions that differ: {wrong[:5] or 'none'}"))
        check("primary revenue = delivered + pending, every row", lambda: (
            not (wrong := [r["promo_code"] for r in rows if r["revenue_primary_ghs"]
                           != r["revenue_delivered_ghs"] + r["revenue_pending_ghs"]]),
            f"rows that differ: {wrong[:5] or 'none'}"))
        check("bulk account included >= excluded, every figure", lambda: (
            not (wrong := [f"{c} {m}" for c in codes for m in promo_performance.COUNTS + promo_performance.REVENUES
                           if written[(c, True)][m] < written[(c, False)][m]]),
            f"figures that break it: {wrong[:5] or 'none'}"))
        check("lift is null exactly when there is no baseline or it is 0", lambda: (
            not (wrong := [f"{r['promo_code']} {m}" for r in rows for m in promo_performance.MEASURES
                           if (r[f"lift_{m}_pct"] is None) != (not r[f"baseline_{m}"])]),
            f"figures that break it: {wrong[:5] or 'none'}"))
        check("window boundaries (rows made by hand)", lambda: boundary_test(spark))

        app_start, app_end = (datetime.strptime(t, TIME) for t in APP_PERIOD)
        samples = {"first promotion": promos[0],
                   "first store-wide promotion": next(p for p in promos if p[1] == rules.STORE_WIDE),
                   "first category promotion in the app time-correction period": next(
                       p for p in promos if p[1] != rules.STORE_WIDE and app_start <= p[2] < app_end)}
        for label, promo in samples.items():
            check(f"recount of the {label} ({promo[0]}, {promo[1]}, {promo[2]:%Y-%m-%d %H:%M})", lambda promo=promo: (
                not (problems := compare_sample(spark, tables, promo, promos, written)),
                f"{len(kept_weeks(promo, promos))} comparison window(s); differences: {problems[:3] or 'none'}"))

        failed = outcomes.count(False)
        report.line(f"\n{'All checks passed' if not failed else f'{failed} check(s) did not pass'}")
    spark.stop()
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
