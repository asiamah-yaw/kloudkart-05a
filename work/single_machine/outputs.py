"""The figures compared with the Spark pipeline's: promotion performance (DR-35) and month totals.

Written in the same sections and with the same names as
jobs/export_reference_figures.py. Promotion windows and per-window totals are
SQL; each promotion's baseline and lift are then worked out in
single_machine.spark_rounding from those totals.
"""
from collections import defaultdict
from decimal import Decimal

from kloudkart import figures, rules
from single_machine.read import ts
from single_machine.spark_rounding import CENT, decimal_lift, decimal_mean, spark_round

COUNTS = tuple(rules.PROMOTION_EVENTS) + ("orders",)
REVENUES = ("revenue_delivered_ghs", "revenue_pending_ghs", "revenue_cancelled_returned_ghs")


def promotion_windows(con):
    """DR-35 D3: each promotion's window and its comparison windows, kept by the same rules as Spark."""
    offsets = ", ".join(str(k) for k in (0,) + rules.COMPARISON_WEEKS)
    closed_start, closed_end = rules.SHOP_CLOSED
    con.execute(f"""
        CREATE TABLE promo_windows AS
        WITH promos AS (SELECT promo_code, category AS w_category, starts_at_local AS promo_start,
                               ends_at_local AS promo_end FROM promotions),
        every AS (SELECT p.*, o.offset_weeks,
                         p.promo_start - to_days(7 * o.offset_weeks) AS w_start,
                         p.promo_end - to_days(7 * o.offset_weeks) AS w_end
                  FROM promos p CROSS JOIN (SELECT unnest([{offsets}]) AS offset_weeks) o)
        SELECT promo_code, offset_weeks, w_category, w_start, w_end FROM every e
        WHERE offset_weeks = 0 OR (
            NOT EXISTS (SELECT 1 FROM promos q WHERE q.promo_start < e.w_end AND q.promo_end > e.w_start)
            AND NOT (e.w_start < {ts(closed_end)} AND e.w_end > {ts(closed_start)})
            AND NOT (e.w_start < {ts(rules.WINDOW_START)}))""")
    con.execute("CREATE TABLE window_hours AS SELECT *, unnest(generate_series(date_trunc('hour', w_start), w_end, "
                "INTERVAL 1 HOUR)) AS hour FROM promo_windows")


def window_match(alias, time_column):
    return (f"JOIN window_hours w ON {alias}.hour = w.hour AND {alias}.{time_column} >= w.w_start "
            f"AND {alias}.{time_column} < w.w_end AND ({alias}.category = w.w_category "
            f"OR w.w_category = '{rules.STORE_WIDE}')")


def per_window_figures(con):
    """{(promo_code, offset_weeks): {figure: value}} for every kept window (no figures = no entry yet)."""
    event_figures = []
    for name, kind in rules.PROMOTION_EVENTS.items():
        event_figures += [f"count(*) FILTER (WHERE e.event_type = '{kind}') AS {name}_with",
                          f"count(*) FILTER (WHERE e.event_type = '{kind}' AND NOT e.bulk) AS {name}_without"]
    kinds = ", ".join(f"'{k}'" for k in rules.PROMOTION_EVENTS.values())
    events = f"""
        SELECT w.promo_code, w.offset_weeks, {', '.join(event_figures)}
        FROM (SELECT ev.event_ts, ev.event_type, coalesce(ev.customer_id = {rules.BULK_ACCOUNT}, false) AS bulk,
                     p.category, date_trunc('hour', ev.event_ts) AS hour
              FROM events ev JOIN products p USING (product_id) WHERE ev.event_type IN ({kinds})) e
        {window_match('e', 'event_ts')}
        GROUP BY w.promo_code, w.offset_weeks"""
    primary = ", ".join(f"'{s}'" for s in rules.PRIMARY_STATUSES)
    cancelled = ", ".join(f"'{s}'" for s in rules.CANCELLED_STATUSES)
    order_figures = []
    for suffix, keep in (("with", "true"), ("without", "NOT l.bulk")):
        order_figures += [
            f"count(DISTINCT CASE WHEN l.status IN ({primary}) AND {keep} THEN l.order_id END) AS orders_{suffix}",
            f"sum(CASE WHEN l.status = 'delivered' AND {keep} THEN l.net END) AS revenue_delivered_ghs_{suffix}",
            f"sum(CASE WHEN l.status = 'pending' AND {keep} THEN l.net END) AS revenue_pending_ghs_{suffix}",
            f"sum(CASE WHEN l.status IN ({cancelled}) AND {keep} THEN l.net END) "
            f"AS revenue_cancelled_returned_ghs_{suffix}"]
    orders = f"""
        SELECT w.promo_code, w.offset_weeks, {', '.join(order_figures)}
        FROM (SELECT ol.order_id, ol.order_ts, ol.status, ol.is_bulk_account AS bulk,
                     CAST(ol.quantity * ol.unit_price_ghs - ol.discount_ghs AS DECIMAL(18,2)) AS net,
                     p.category, date_trunc('hour', ol.order_ts) AS hour
              FROM order_lines ol JOIN products p USING (product_id)) l
        {window_match('l', 'order_ts')}
        GROUP BY w.promo_code, w.offset_weeks"""
    windows = {key: {} for key in con.execute("SELECT promo_code, offset_weeks FROM promo_windows").fetchall()}
    for sql in (events, orders):
        result = con.execute(sql)
        names = [d[0] for d in result.description]
        for row in result.fetchall():
            values = dict(zip(names, row))
            windows[(values.pop("promo_code"), values.pop("offset_weeks"))].update(values)
    return windows


def promotion_figures(windows):
    """Rows for the 'promotion' section: each promotion with and without the bulk account (DR-25, DR-35)."""
    by_promo = defaultdict(dict)
    for (code, offset), values in windows.items():
        by_promo[code][offset] = values
    for code, offsets in by_promo.items():
        comparison = sorted(k for k in offsets if k > 0)
        for included, suffix in ((True, "with"), (False, "without")):
            def count(k, measure):
                return int(offsets[k].get(f"{measure}_{suffix}") or 0)

            def money(k, measure):
                return Decimal(offsets[k].get(f"{measure}_{suffix}") or 0).quantize(CENT)

            def primary(k):
                return money(k, "revenue_delivered_ghs") + money(k, "revenue_pending_ghs")

            values = {m: count(0, m) for m in COUNTS}
            values.update({m: money(0, m) for m in REVENUES})
            values["revenue_primary_ghs"] = primary(0)
            values["view_to_purchase"] = (spark_round(values["purchases"] / values["views"], 4)
                                          if values["views"] > 0 else None)
            values["baseline_windows_used"] = len(comparison)
            values["baseline_weeks_used"] = comparison
            for m in COUNTS:
                values[f"baseline_{m}"] = (spark_round(sum(count(k, m) for k in comparison) / len(comparison), 2)
                                           if comparison else None)
            values["baseline_revenue_primary_ghs"] = decimal_mean([primary(k) for k in comparison]) if comparison else None
            for m in COUNTS:
                base = values[f"baseline_{m}"]
                values[f"lift_{m}_pct"] = (spark_round((float(values[m]) - base) / base * 100, 1)
                                           if base else None)
            base = values["baseline_revenue_primary_ghs"]
            values["lift_revenue_primary_ghs_pct"] = (decimal_lift(values["revenue_primary_ghs"], base)
                                                      if base else None)
            key = f"{code}|{figures.text(included)}"
            for measure, value in values.items():
                yield "promotion", key, measure, value


def month_figures(con):
    for month, rows in con.execute("SELECT strftime(event_ts, '%Y-%m'), count(*) FROM events GROUP BY 1").fetchall():
        yield "events_by_month", month, "rows", rows
    result = con.execute("""
        SELECT strftime(order_ts, '%Y-%m') AS month, status, count(*) AS lines,
               CAST(sum(CAST(quantity * unit_price_ghs - discount_ghs AS DECIMAL(18,2))) AS DECIMAL(18,2)) AS net_ghs,
               CAST(sum(discount_ghs) AS DECIMAL(18,2)) AS discount_ghs,
               sum(CAST(time_corrected AS INTEGER)) AS time_corrected,
               sum(CAST(NOT status_settled AS INTEGER)) AS unsettled,
               sum(CAST(is_bulk_account AS INTEGER)) AS bulk_account
        FROM order_lines GROUP BY 1, 2""")
    names = [d[0] for d in result.description]
    for row in result.fetchall():
        values = dict(zip(names, row))
        key = f"{values.pop('month')}|{values.pop('status')}"
        for measure, value in values.items():
            yield "order_lines_by_month", key, measure, value
