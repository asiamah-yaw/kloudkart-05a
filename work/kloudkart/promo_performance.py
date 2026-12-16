"""Promotion performance (DR-35): each promotion's window against the same hours on the same weekday in the weeks before.

windows() lists, for every promotion, its own window (offset_weeks 0) and its
comparison windows: the same window moved back 1 to 4 weeks. A comparison
window is kept only if no promotion overlaps it, it does not touch the days
the shop was closed, and it starts inside the history.

in_windows() puts rows (events or order lines) into the windows their time
falls in: start included, end excluded, and in the promotion's category
(every category for a store-wide promotion). Rows and windows are matched on
the hour first, so each row is compared only with the few windows of its own
hour rather than with every window.

build() counts every kept window, then gives one row per promotion and per
bulk-account choice (DR-25): the promotion's own figures, the mean of its kept
comparison windows, and the lift. Everything is built-in Spark: no UDFs.
"""
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from kloudkart import rules

MONEY_TOTAL = DecimalType(18, 2)
SECONDS_PER_WEEK = 7 * 24 * 3600
OFFSETS = (0,) + rules.COMPARISON_WEEKS
COUNTS = tuple(rules.PROMOTION_EVENTS) + ("orders",)
REVENUES = ("revenue_delivered_ghs", "revenue_pending_ghs", "revenue_cancelled_returned_ghs")
# The figures compared with the baseline, in output order.
MEASURES = COUNTS + ("revenue_primary_ghs",)

COLUMNS = (
    ["promo_code", "promo_name", "category", "starts_at", "ends_at", "bulk_account_included"]
    + list(COUNTS) + list(REVENUES) + ["revenue_primary_ghs", "view_to_purchase",
                                       "baseline_windows_used", "baseline_weeks_used"]
    + [f"baseline_{m}" for m in MEASURES] + [f"lift_{m}_pct" for m in MEASURES]
)


def _moved_back(column):
    """The time moved back offset_weeks whole weeks (seconds since 1970, so no time zone is involved)."""
    return F.timestamp_seconds(F.unix_seconds(column) - F.col("offset_weeks") * SECONDS_PER_WEEK)


def windows(promotions):
    """One row per promotion and offset (0 = the promotion itself), with w_start, w_end and kept."""
    # DR-14: the calendar's times have no zone and are Accra time, which is UTC.
    promos = promotions.select(
        "promo_code",
        F.col("category").alias("w_category"),
        F.col("starts_at_local").cast("timestamp").alias("promo_start"),
        F.col("ends_at_local").cast("timestamp").alias("promo_end"),
    )
    every = (promos.withColumn("offset_weeks", F.explode(F.array(*[F.lit(k) for k in OFFSETS])))
             .withColumn("w_start", _moved_back(F.col("promo_start")))
             .withColumn("w_end", _moved_back(F.col("promo_end"))))
    others = promos.select(F.col("promo_start").alias("o_start"), F.col("promo_end").alias("o_end"))
    overlapping = (every.join(F.broadcast(others),
                              (F.col("o_start") < F.col("w_end")) & (F.col("o_end") > F.col("w_start")),
                              "left_semi")
                   .select("promo_code", "offset_weeks", F.lit(True).alias("overlaps_promotion")))
    closed_start, closed_end = [F.lit(moment).cast("timestamp") for moment in rules.SHOP_CLOSED]
    touches_closed = (F.col("w_start") < closed_end) & (F.col("w_end") > closed_start)
    before_history = F.col("w_start") < F.lit(rules.WINDOW_START).cast("timestamp")
    return (every.join(overlapping, ["promo_code", "offset_weeks"], "left")
            .withColumn("kept", (F.col("offset_weeks") == 0)
                        | (F.col("overlaps_promotion").isNull() & ~touches_closed & ~before_history))
            .drop("overlaps_promotion"))


def in_windows(rows, time_column, kept_windows):
    """Rows matched to every kept window their time and category fall in (start included, end excluded).

    rows needs time_column and category; kept_windows needs promo_code,
    offset_weeks, w_category, w_start and w_end.
    """
    hours = kept_windows.select(
        "promo_code", "offset_weeks", "w_category", "w_start", "w_end",
        F.explode(F.expr("sequence(date_trunc('HOUR', w_start), w_end, INTERVAL 1 HOUR)")).alias("hour"),
    )
    return (rows.withColumn("hour", F.date_trunc("hour", F.col(time_column)))
            .join(F.broadcast(hours), "hour")
            .filter((F.col(time_column) >= F.col("w_start")) & (F.col(time_column) < F.col("w_end"))
                    & ((F.col("category") == F.col("w_category")) | (F.col("w_category") == rules.STORE_WIDE))))


def _count(condition):
    return F.sum(F.when(condition, 1).otherwise(0))


def event_counts(events, products, kept_windows):
    """Per promotion and offset: views, cart adds and purchases, with and without the bulk account."""
    wanted = events.filter(F.col("event_type").isin(*rules.PROMOTION_EVENTS.values())).select(
        "event_ts", "event_type", "product_id",
        F.coalesce(F.col("customer_id") == rules.BULK_ACCOUNT, F.lit(False)).alias("bulk"))
    matched = in_windows(wanted.join(F.broadcast(products.select("product_id", "category")), "product_id"),
                         "event_ts", kept_windows)
    figures = []
    for name, event_type in rules.PROMOTION_EVENTS.items():
        is_type = F.col("event_type") == event_type
        figures += [_count(is_type).alias(f"{name}_with"), _count(is_type & ~F.col("bulk")).alias(f"{name}_without")]
    return matched.groupBy("promo_code", "offset_weeks").agg(*figures)


def order_figures(order_lines, products, kept_windows):
    """Per promotion and offset: orders and revenue by status, with and without the bulk account (DR-24, DR-25)."""
    net = (F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs")).cast(MONEY_TOTAL)
    lines = order_lines.select("order_id", "product_id", "order_ts", "status",
                               F.col("is_bulk_account").alias("bulk"), net.alias("net"))
    matched = in_windows(lines.join(F.broadcast(products.select("product_id", "category")), "product_id"),
                         "order_ts", kept_windows)
    status = F.col("status")
    primary = status.isin(*rules.PRIMARY_STATUSES)
    figures = []
    for suffix, keep in (("with", F.lit(True)), ("without", ~F.col("bulk"))):
        figures += [
            F.count_distinct(F.when(primary & keep, F.col("order_id"))).alias(f"orders_{suffix}"),
            F.sum(F.when((status == "delivered") & keep, F.col("net"))).alias(f"revenue_delivered_ghs_{suffix}"),
            F.sum(F.when((status == "pending") & keep, F.col("net"))).alias(f"revenue_pending_ghs_{suffix}"),
            F.sum(F.when(status.isin(*rules.CANCELLED_STATUSES) & keep, F.col("net")))
            .alias(f"revenue_cancelled_returned_ghs_{suffix}"),
        ]
    return matched.groupBy("promo_code", "offset_weeks").agg(*figures)


def _lift(measure):
    """(actual - baseline) / baseline x 100, rounded to 0.1; null with no baseline or a baseline of 0."""
    baseline = F.col(f"baseline_{measure}")
    return F.when(baseline.isNotNull() & (baseline != 0),
                  F.round((F.col(measure) - baseline) / baseline * 100, 1).cast("double"))


def build(promotions, products, events, order_lines):
    """The promotion-performance table: one row per promotion and per bulk-account choice."""
    kept = windows(promotions).filter("kept")
    keys = ["promo_code", "offset_weeks"]
    figures = (kept.select(*keys)
               .join(event_counts(events, products, kept), keys, "left")
               .join(order_figures(order_lines, products, kept), keys, "left"))
    zero_money = F.lit(0).cast(MONEY_TOTAL)
    variants = []
    for included, suffix in ((True, "with"), (False, "without")):
        variants.append(figures.select(
            *keys, F.lit(included).alias("bulk_account_included"),
            *[F.coalesce(F.col(f"{m}_{suffix}"), F.lit(0)).cast("long").alias(m) for m in COUNTS],
            *[F.coalesce(F.col(f"{m}_{suffix}"), zero_money).cast(MONEY_TOTAL).alias(m) for m in REVENUES]))
    per_window = (variants[0].unionByName(variants[1])
                  .withColumn("revenue_primary_ghs",
                              (F.col("revenue_delivered_ghs") + F.col("revenue_pending_ghs")).cast(MONEY_TOTAL)))
    own, comparison = F.col("offset_weeks") == 0, F.col("offset_weeks") > 0
    baselines = [F.round(F.avg(F.when(comparison, F.col(m))), 2).alias(f"baseline_{m}") for m in COUNTS]
    baselines.append(F.round(F.avg(F.when(comparison, F.col("revenue_primary_ghs"))), 2)
                     .cast(MONEY_TOTAL).alias("baseline_revenue_primary_ghs"))
    summary = per_window.groupBy("promo_code", "bulk_account_included").agg(
        *[F.max(F.when(own, F.col(m))).alias(m) for m in COUNTS + REVENUES + ("revenue_primary_ghs",)],
        F.sum(comparison.cast("int")).alias("baseline_windows_used"),
        F.sort_array(F.collect_list(F.when(comparison, F.col("offset_weeks")))).alias("baseline_weeks_used"),
        *baselines,
    )
    calendar = promotions.select("promo_code", "promo_name", "category",
                                 F.col("starts_at_local").alias("starts_at"), F.col("ends_at_local").alias("ends_at"))
    return (summary.join(calendar, "promo_code")
            .withColumn("view_to_purchase",
                        F.when(F.col("views") > 0, F.round(F.col("purchases") / F.col("views"), 4)))
            .select(*[c for c in COLUMNS if not c.startswith("lift_")],
                    *[_lift(m).alias(f"lift_{m}_pct") for m in MEASURES])
            .orderBy("starts_at", F.desc("bulk_account_included")))
