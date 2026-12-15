"""Checks run before any cleaning rule is written: shift dates, shift direction, the bulk customer, Finance's amounts.

Lead 24. Each part checks something a cleaning rule would rely on, so the rule
rests on a measured fact rather than an assumption.
"""
from pyspark.sql import functions as F

from diagnosis.sources import TIME_FORMAT, promo_placement, purchase_gap_groups
from kloudkart.reports import number, table


def lead_24_rule_checks(report, s):
    """Before the cleaning rules: app shift dates and coverage, direction, the bulk customer, correction amounts."""
    key = ["order_id", "line_no"]
    # The re-sent export holds a second copy of 220,811 lines (lead 1); count each line once here.
    lines = s.lines.dropDuplicates(key)

    # A. When the app shift starts and ends, and whether it covers every app order in between.
    events = purchase_gap_groups(s).cache()
    shifted = F.col("gap_group") == "one hour"
    on_time = F.col("gap_group") == "on time"
    is_app = F.col("channel") == "app"
    report.line("  A. When the one-hour shift starts and ends (order_ts as stamped):")
    bounds = events.filter(shifted).agg(
        F.date_format(F.min("order_ts"), TIME_FORMAT).alias("first"),
        F.date_format(F.max("order_ts"), TIME_FORMAT).alias("last")).first()
    first = F.lit(bounds["first"]).cast("timestamp_ntz")
    last = F.lit(bounds["last"]).cast("timestamp_ntz")
    report.line(f"  first one-hour order: {bounds['first']}")
    report.line(f"  last one-hour order:  {bounds['last']}")
    around = events.filter(is_app & on_time).agg(
        F.date_format(F.max(F.when(F.col("order_ts") < first, F.col("order_ts"))), TIME_FORMAT).alias("before"),
        F.date_format(F.min(F.when(F.col("order_ts") > last, F.col("order_ts"))), TIME_FORMAT).alias("after")).first()
    report.line(f"  last on-time app order before it:  {around['before']}")
    report.line(f"  first on-time app order after it:  {around['after']}")
    in_period = F.col("order_ts").between(first, last)
    number(report, "app purchase events in the period", events.filter(is_app & in_period).count())
    number(report, "of them one hour", events.filter(is_app & in_period & shifted).count())
    number(report, "of them on time", events.filter(is_app & in_period & on_time).count())
    number(report, "one-hour purchase events not on the app", events.filter(shifted & ~is_app).count())

    # B. Direction: move every shifted order back one hour and look where it lands.
    shifted_orders = events.filter(shifted).select("order_id").distinct()
    moved = F.col("order_ts") - F.expr("INTERVAL 1 HOUR")
    report.line("\n  B. Shifted promo lines with order_ts moved back one hour:")
    table(report, promo_placement(s).join(shifted_orders, "order_id", "left_semi")
          .withColumn("after_moving",
                      F.when((moved >= F.col("starts_at_local")) & (moved < F.col("ends_at_local")), "inside window")
                      .when(moved < F.col("starts_at_local"), "before start")
                      .otherwise("after end"))
          .groupBy("version", "where", "after_moving").count().orderBy("version", "where", "after_moving"))
    report.line("  every shifted order line, moved back one hour: does its day or month change?")
    table(report, lines.join(shifted_orders, "order_id", "left_semi").groupBy("version").agg(
        F.count(F.lit(1)).alias("lines"),
        F.sum((F.to_date(moved) != F.to_date("order_ts")).cast("long")).alias("day_changes"),
        F.sum((F.date_format(moved, "yyyy-MM") != F.date_format("order_ts", "yyyy-MM")).cast("long"))
        .alias("month_changes"),
    ).orderBy("version"))
    events.unpersist()

    # C. The customer who holds every line with quantity 51+ (lead 23).
    report.line("\n  C. The customer with the quantity 51+ lines:")
    customer = (s.lines.filter("quantity > 50").groupBy("customer_num").count()
                .orderBy(F.desc("count")).first()["customer_num"])
    report.line(f"  customer_num: {customer}")
    valued = (lines.withColumn("value_ghs", F.col("quantity") * F.col("unit_price_ghs"))
              .withColumn("net_ghs", F.col("quantity") * F.col("unit_price_ghs") - F.col("discount_ghs"))
              .withColumn("bulk_customer", F.col("customer_num") == customer))
    totals = valued.groupBy("bulk_customer").agg(
        F.count(F.lit(1)).alias("lines"),
        F.countDistinct("order_id").alias("orders"),
        F.sum((F.col("quantity") > 50).cast("long")).alias("lines_51_plus"),
        F.sum((F.col("quantity") <= 50).cast("long")).alias("lines_50_or_less"),
        F.sum("value_ghs").alias("gross_ghs"),
        F.sum("net_ghs").alias("net_ghs"),
        F.min("order_ts").alias("first_order"),
        F.max("order_ts").alias("last_order"),
    ).orderBy("bulk_customer")
    report.line("  all statuses, each line counted once:")
    table(report, totals)
    rows = {row["bulk_customer"]: row for row in totals.collect()}
    if True in rows and False in rows:
        whole_net = rows[True]["net_ghs"] + rows[False]["net_ghs"]
        whole_lines = rows[True]["lines"] + rows[False]["lines"]
        report.line(f"  bulk customer share of net value: {100 * float(rows[True]['net_ghs']) / float(whole_net):.2f} %")
        report.line(f"  bulk customer share of lines:     {100 * rows[True]['lines'] / whole_lines:.2f} %")
    bulk = valued.filter("bulk_customer")
    report.line("  its lines by version, channel and promo code use:")
    table(report, bulk.groupBy("version", "channel", F.col("promo_code").isNotNull().alias("has_promo"))
          .count().orderBy("version", "channel", "has_promo"))
    report.line("  its lines and orders per month:")
    table(report, bulk.groupBy(F.date_format("order_ts", "yyyy-MM").alias("month")).agg(
        F.count(F.lit(1)).alias("lines"), F.countDistinct("order_id").alias("orders")).orderBy("month"))
    report.line("  its clickstream events by type:")
    table(report, s.old.filter(F.col("customer_id") == customer).groupBy("event_type").count()
          .withColumn("source", F.lit("CLICKSTREAM_OLD"))
          .unionByName(s.new.filter(F.col("customer_id") == customer).groupBy("event_type").count()
                       .withColumn("source", F.lit("CLICKSTREAM_NEW")))
          .select("source", "event_type", "count").orderBy("source", "event_type"))

    # D. Finance's correct_discount_ghs against quantity x unit price x the promotion's percentage.
    report.line("\n  D. Finance's correct_discount_ghs against the promotion's percentage:")
    expected = F.round(F.col("quantity") * F.col("unit_price_ghs") * F.col("discount_pct") / 100, 2)
    difference = F.col("correct_discount_ghs") - expected
    checked = (s.corrections.dropDuplicates(key)
               .join(lines.select(*key, "quantity", "unit_price_ghs", "discount_ghs", "promo_code"), key)
               .join(s.promotions.select("promo_code", "discount_pct"), "promo_code", "left")
               .withColumn("expected_ghs", expected)
               .withColumn("result", F.when(F.col("discount_pct").isNull(), "no calendar promotion")
                           .when(difference == 0, "equals promotion %")
                           .when(F.abs(difference) <= F.lit(0.01).cast("decimal(4,2)"), "within 0.01")
                           .otherwise("differs"))
               .cache())
    number(report, "corrections (once each) that match an order line", checked.count())
    table(report, checked.groupBy("result").count().orderBy(F.desc("count")))
    report.line("  largest differences:")
    table(report, checked.filter(F.col("result") == "differs")
          .select(*key, "quantity", "unit_price_ghs", "discount_pct", "expected_ghs", "correct_discount_ghs")
          .orderBy(F.desc(F.abs(F.col("correct_discount_ghs") - F.col("expected_ghs")))), limit=10)
    added = checked.agg(F.sum(F.col("correct_discount_ghs") - F.col("discount_ghs"))).first()[0]
    report.line(f"  discount the corrections add (sum of correct minus recorded): {added} GHS")
    checked.unpersist()
