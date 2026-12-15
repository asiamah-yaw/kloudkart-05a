"""Investigations of promotions and timing: discounts by channel, time zones, the calendar, the one-hour orders.

Leads 9, 13, 17, 18 and 22.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from diagnosis.sources import promo_placement, purchase_gap_groups
from kloudkart.findings import CHANNELS
from kloudkart.reports import number, table


def lead_09_discounts_by_channel(report, s):
    """Promo codes and discounts by channel and month: is a discount missing on one channel?"""
    lines = (s.lines.withColumn("has_promo", F.col("promo_code").isNotNull())
             .withColumn("has_discount", F.col("discount_ghs") > 0))
    table(report, lines.groupBy("version", "channel").agg(
        F.count(F.lit(1)).alias("lines"),
        F.sum(F.col("has_promo").cast("long")).alias("promo"),
        F.sum((F.col("has_promo") & ~F.col("has_discount")).cast("long")).alias("promo_no_discount"),
        F.sum((~F.col("has_promo") & F.col("has_discount")).cast("long")).alias("discount_no_promo"),
    ).withColumn("promo_pct", F.round(100 * F.col("promo") / F.col("lines"), 2)).orderBy("version", "channel"))
    report.line("\n  by month: share of lines with a promo code, and promo lines with no discount:")
    aggregates = []
    for channel in CHANNELS:
        aggregates.append(F.round(100 * F.avg(F.when(F.col("channel") == channel, F.col("has_promo").cast("int"))), 2)
                          .alias(f"{channel}_promo_pct"))
    for channel in CHANNELS:
        aggregates.append(F.sum(F.when((F.col("channel") == channel) & F.col("has_promo") & ~F.col("has_discount"), 1)
                                .otherwise(0)).alias(f"{channel}_promo_no_disc"))
    table(report, lines.groupBy(F.date_format("order_ts", "yyyy-MM").alias("month")).agg(*aggregates).orderBy("month"))
    report.line("\n  the order lines Finance corrected:")
    corrected = s.corrections.select("order_id", "line_no").join(lines, ["order_id", "line_no"])
    table(report, corrected.groupBy("version", "channel", "has_promo", "has_discount").agg(
        F.countDistinct("order_id", "line_no").alias("corrected_lines"),
        F.min("order_ts").alias("first_order"),
        F.max("order_ts").alias("last_order"),
    ).orderBy("version", "channel", "has_promo", "has_discount"))


def lead_13_time_zones(report, s):
    """Time zones: does each purchase event happen at the same time as its order?"""
    gap = F.round((F.unix_timestamp("event_ts") - F.unix_timestamp(F.col("order_ts").cast("timestamp"))) / 60)
    gaps = (s.purchases().filter(F.col("order_ts").isNotNull())
            .groupBy("source", "order_version", gap.cast("long").alias("gap_minutes")).count().cache())
    report.line("  minutes from a purchase event to its order's order_ts (both read as UTC), summary:")
    table(report, gaps.groupBy("source", "order_version").agg(
        F.sum("count").alias("purchases"),
        F.min("gap_minutes").alias("min_gap"),
        F.max("gap_minutes").alias("max_gap"),
        F.round(100 * F.sum(F.when(F.abs("gap_minutes") <= 2, F.col("count")).otherwise(0)) / F.sum("count"), 2)
        .alias("within_2_min_pct"),
    ).orderBy("source", "order_version"))
    report.line("  most common gaps:")
    ranked = gaps.withColumn("rank", F.row_number().over(
        Window.partitionBy("source", "order_version").orderBy(F.desc("count"))))
    table(report, ranked.filter("rank <= 8").drop("rank").orderBy("source", "order_version", F.desc("count")))
    gaps.unpersist()


def lead_17_promotions(report, s):
    """The promotions calendar against the order lines."""
    promos = s.promotions
    number(report, "promotion rows", promos.count())
    number(report, "distinct promo_codes (exact)", promos.select("promo_code").distinct().count())
    repeated = promos.groupBy("promo_code").count().filter("count > 1").select("promo_code")
    report.line("  promo_codes listed more than once:")
    table(report, promos.join(repeated, "promo_code", "left_semi").orderBy("promo_code", "starts_at_local"))
    number(report, "promotions that end at or before they start",
           promos.filter(F.col("ends_at_local") <= F.col("starts_at_local")).count())
    used = s.lines.filter(F.col("promo_code").isNotNull()).groupBy("promo_code").agg(
        F.count(F.lit(1)).alias("lines"), F.min("order_ts").alias("first_order"), F.max("order_ts").alias("last_order"))
    report.line("  promo codes on order lines but not in the calendar:")
    table(report, used.join(promos.select("promo_code").distinct(), "promo_code", "left_anti")
          .orderBy(F.desc("lines")))
    report.line("  calendar promotions no order line used:")
    table(report, promos.join(used.select("promo_code"), "promo_code", "left_anti")
          .select("promo_code", "promo_name", "starts_at_local").orderBy("starts_at_local"))
    report.line("  calendar categories that are not product categories:")
    table(report, promos.select("category").distinct()
          .join(s.products.select("category").distinct(), "category", "left_anti"))
    a, b = promos.alias("a"), promos.alias("b")
    overlaps = a.join(b, (F.col("a.category") == F.col("b.category")) & (F.col("a.promo_code") < F.col("b.promo_code"))
                      & (F.col("a.starts_at_local") < F.col("b.ends_at_local"))
                      & (F.col("b.starts_at_local") < F.col("a.ends_at_local")))
    report.line("  promotions in the same category whose windows overlap:")
    table(report, overlaps.select(F.col("a.category").alias("category"), F.col("a.promo_code").alias("promo_a"),
                                  F.col("b.promo_code").alias("promo_b"),
                                  F.col("a.starts_at_local").alias("a_starts"),
                                  F.col("b.starts_at_local").alias("b_starts")).orderBy("a_starts"), limit=20)
    placed = promo_placement(s)
    report.line("  order lines with a calendar promo code, against that promotion's window:")
    table(report, placed.groupBy("version", "where").count().orderBy("version", "where"))
    offset = F.round((F.unix_timestamp(F.col("order_ts").cast("timestamp"))
                      - F.unix_timestamp(F.col("starts_at_local").cast("timestamp"))) / 3600, 1)
    report.line("  hours from promotion start, for lines outside the window (most common):")
    table(report, placed.filter(F.col("where") != "inside window")
          .groupBy("version", offset.cast("double").alias("hours_from_start")).count()
          .orderBy(F.desc("count")), limit=15)


def lead_18_one_hour_orders(report, s):
    """Which orders are stamped one hour after their purchase event? (follow-up to leads 13 and 17)"""
    events = (
        purchase_gap_groups(s)
        .withColumn("order_month", F.date_format("order_ts", "yyyy-MM"))
        .withColumn("order_hour", F.hour(F.col("order_ts").cast("timestamp")))
        .cache()
    )

    def shares(*groups):
        return (events.groupBy(*groups).agg(
                    F.count(F.lit(1)).alias("purchases"),
                    F.sum((F.col("gap_group") == "one hour").cast("long")).alias("one_hour"),
                    F.sum((F.col("gap_group") == "other").cast("long")).alias("other"))
                .withColumn("one_hour_pct", F.round(100 * F.col("one_hour") / F.col("purchases"), 2))
                .orderBy(*groups))

    report.line("  purchase events grouped by gap to their order: on time (0 to -2 min),")
    report.line("  one hour (-58 to -62 min), other (anything else)")
    for title, groups in (("by source and order version", ["source", "order_version"]),
                          ("by channel", ["channel"]), ("by device", ["device"]), ("by city", ["city"]),
                          ("by hour of order_ts", ["order_hour"]), ("by month of order_ts", ["order_month"])):
        report.line(f"\n  {title}:")
        table(report, shares(*groups))
    per_order = events.groupBy("order_id").agg(
        F.max((F.col("gap_group") == "one hour").cast("int")).alias("one_hour"),
        F.max((F.col("gap_group") == "on time").cast("int")).alias("on_time"))
    number(report, "orders with purchase events in both groups",
           per_order.filter("one_hour = 1 and on_time = 1").count())
    placed = promo_placement(s).join(per_order.select("order_id", "one_hour"), "order_id", "left")
    report.line("\n  promo order lines against their promotion's window, by group (1 = one hour):")
    table(report, placed.groupBy("version", "where", "one_hour").count().orderBy("version", "where", "one_hour"))
    moved = F.col("order_ts") - F.expr("INTERVAL 1 HOUR")
    report.line("  one-hour lines outside the window, with order_ts moved back one hour:")
    table(report, placed.filter((F.col("one_hour") == 1) & (F.col("where") != "inside window"))
          .withColumn("after_moving", F.when((moved >= F.col("starts_at_local")) & (moved < F.col("ends_at_local")),
                                             "inside window").otherwise("still outside"))
          .groupBy("version", "after_moving").count().orderBy("version", "after_moving"))
    events.unpersist()


def lead_22_promo_lines_without_discount(report, s):
    """Promo lines with no discount: is the product outside the promotion? (follow-up to 9)"""
    key = ["order_id", "line_no"]
    line_value = F.col("quantity") * F.col("unit_price_ghs")
    scope = (F.when(F.col("product_id") == F.col("hero_product_id"), "hero product")
             .when((F.col("promo_category") == "ALL") | (F.col("promo_category") == F.col("product_category")),
                   "promotion's category")
             .otherwise("other category"))
    amount = (F.when(F.col("discount_ghs") == 0, "no discount")
              .when(line_value == 0, "zero line value")
              .when(F.round(F.col("discount_ghs") / line_value, 2)
                    == F.col("discount_pct").cast("decimal(5,2)") / 100, "discount = promotion %")
              .otherwise("other amount"))
    corrected = s.corrections.select(*key).distinct().withColumn("corrected", F.lit(True))
    lines = (promo_placement(s)
             .join(F.broadcast(s.products.select("product_id", F.col("category").alias("product_category"))),
                   "product_id")
             .join(corrected, key, "left")
             .withColumn("corrected", F.coalesce("corrected", F.lit(False)))
             .withColumn("scope", scope)
             .withColumn("amount", amount))
    report.line("  calendar promo lines (FREEGIFT not included), by product scope, discount and correction:")
    table(report, lines.groupBy("version", "scope", "amount", "corrected").count()
          .orderBy("version", "scope", "amount", "corrected"))
    report.line("  lines with some other amount: discount / line value against the promotion %:")
    table(report, lines.filter(F.col("amount") == "other amount")
          .groupBy("discount_pct", F.round(F.col("discount_ghs") / line_value, 2).cast("double").alias("ratio"))
          .count().orderBy(F.desc("count")), limit=10)
