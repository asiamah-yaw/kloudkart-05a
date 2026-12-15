"""Investigations of the catalogue and prices: price units, product ids, sales before launch.

Leads 3, 15 and 20.
"""
from pyspark.sql import functions as F

from kloudkart.reports import number, table


def lead_03_prices(report, s):
    """Prices against the product list price: which unit is each price column really in?"""
    catalogue = F.broadcast(s.products.select("product_id", "list_price_ghs"))
    checks = [
        ("CLICKSTREAM_OLD", s.old, "price_ghs", "cedis", "event_ts", []),
        ("CLICKSTREAM_NEW", s.new, "price_pesewas", "pesewas", "event_ts", []),
        ("ORDERS, both versions", s.lines, "unit_price_ghs", "cedis", "order_ts", ["version"]),
    ]
    for name, frame, column, unit, when, groups in checks:
        price = F.round(F.col(column), 2).cast("decimal(16,2)")
        listed = F.col("list_price_ghs")
        in_ghs = price / 100 if unit == "pesewas" else price
        if unit == "pesewas":
            wrong_unit, wrong_label = price == listed, "holds cedis, not pesewas"
        else:
            wrong_unit, wrong_label = price == listed * 100, "holds pesewas, not cedis"
        result = (
            F.when(listed.isNull(), "product not in catalogue")
            .when(price == 0, "zero")
            .when(in_ghs == listed, "equals list price")
            .when(wrong_unit, wrong_label)
            .when(in_ghs < listed, "below list price")
            .otherwise("above list price")
        )
        summary = (
            frame.filter(F.col(column).isNotNull())
            .join(catalogue, "product_id", "left")
            .groupBy(*groups,
                     result.alias("result"),
                     F.round(in_ghs / listed, 2).cast("double").alias("ratio"),
                     F.date_format(when, "yyyy-MM").alias("month"))
            .count()
            .cache()
        )
        report.line(f"\n  {name}: {column} (documented as {unit})")
        table(report, summary.groupBy(*groups, "result").agg(F.sum("count").alias("rows"))
              .orderBy(*groups, F.desc("rows")))
        report.line("  most common price / list price ratios where they differ:")
        table(report, summary.filter(F.col("result").isin("below list price", "above list price"))
              .groupBy(*groups, "ratio").agg(F.sum("count").alias("rows"))
              .orderBy(F.desc("rows")), limit=10)
        report.line(f"  rows where {column} {wrong_label}, by month:")
        table(report, summary.filter(F.col("result") == wrong_label)
              .groupBy(*groups, "month").agg(F.sum("count").alias("rows")).orderBy(*groups, "month"))
        summary.unpersist()


def lead_15_products(report, s):
    """Products: duplicated ids or names, ids not in the catalogue, sales before launch."""
    p = s.products
    catalogue = p.select("product_id").distinct()
    number(report, "product rows", p.count())
    number(report, "distinct product_ids (exact)", catalogue.count())
    number(report, "product_ids with more than one row", p.groupBy("product_id").count().filter("count > 1").count())
    names = p.groupBy("product_name").agg(F.countDistinct("product_id").alias("product_ids")).filter("product_ids > 1")
    number(report, "product names used by more than one product_id", names.count())
    table(report, names.orderBy(F.desc("product_ids"), "product_name"), limit=10)
    for label, frame in (("CLICKSTREAM_OLD", s.old), ("CLICKSTREAM_NEW", s.new), ("ORDERS", s.lines)):
        number(report, f"{label} rows with a product_id not in the catalogue",
               frame.filter(F.col("product_id").isNotNull())
               .join(F.broadcast(catalogue), "product_id", "left_anti").count())
    number(report, "promotions whose hero_product_id is not in the catalogue",
           s.promotions.join(F.broadcast(catalogue), s.promotions.hero_product_id == catalogue.product_id,
                             "left_anti").count())
    early = (s.lines.join(F.broadcast(p.select("product_id", "launched_on")), "product_id")
             .filter(F.to_date("order_ts") < F.col("launched_on")))
    report.line("  order lines dated before their product's launch:")
    table(report, early.groupBy("version").count().orderBy("version"))
    table(report, early.select("order_id", "line_no", "product_id", "order_ts", "launched_on")
          .orderBy("order_ts"), limit=10)


def lead_20_prelaunch_lines(report, s):
    """Order lines dated before their product's launch: are they free gifts? (follow-up to 15)"""
    lines = (s.lines.join(F.broadcast(s.products.select("product_id", "launched_on")), "product_id")
             .withColumn("before_launch", F.to_date("order_ts") < F.col("launched_on"))
             .withColumn("promo_group", F.when(F.col("promo_code") == "FREEGIFT", "FREEGIFT")
                         .when(F.col("promo_code").isNotNull(), "other promo code")
                         .otherwise("no promo code"))
             .withColumn("price_0", F.col("unit_price_ghs") == 0))
    table(report, lines.groupBy("before_launch", "promo_group", "price_0").count()
          .orderBy("before_launch", "promo_group", "price_0"))
