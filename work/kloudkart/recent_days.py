"""Adwoa's recent-days question (mid-lab M1), defined once for every job that asks it.

The question, for the last N days before the end of the history (UTC):
  - events: views, cart adds and purchases, per day and category;
  - order lines: lines and primary revenue (delivered + pending, net of
    discount: quantity x unit_price_ghs - discount_ghs), per day and category.
Category comes from the products table through the join: events and order
lines do not carry it.

The SQL builders take the source to read as text, so the same question can be
asked of a table as it is now ("lake.kk.events") or as it was at a tag
("lake.kk.events VERSION AS OF 'pre_m1_month_layout'"). answer_figures turns
the result into figures rows, so two answers compare by fingerprint.
"""
from datetime import timedelta

from kloudkart import rules, times

DEFAULT_DAYS = 90  # Adwoa's mid-lab request (M1)


def period(days):
    """(first moment, end) of the last days of the history, as text Spark reads as UTC."""
    end = times.parse(rules.WINDOW_END)
    return (end - timedelta(days=days)).strftime(times.PYTHON_FORMAT), end.strftime(times.PYTHON_FORMAT)


def events_sql(events, products, start, end):
    """Views, cart adds and purchases per day and category, read from the source text events."""
    counts = ", ".join(f"count_if(e.event_type = '{kind}') AS {name}" for name, kind in rules.PROMOTION_EVENTS.items())
    return (f"SELECT to_date(e.event_ts) AS day, p.category, {counts} "
            f"FROM {events} e JOIN {products} p ON e.product_id = p.product_id "
            f"WHERE e.event_ts >= TIMESTAMP '{start}' AND e.event_ts < TIMESTAMP '{end}' GROUP BY 1, 2")


def order_lines_sql(order_lines, products, start, end):
    """Lines and primary revenue per day and category, read from the source text order_lines."""
    primary = ", ".join(f"'{s}'" for s in rules.PRIMARY_STATUSES)
    return (f"SELECT to_date(o.order_ts) AS day, p.category, count(*) AS lines, "
            f"CAST(sum(CASE WHEN o.status IN ({primary}) THEN o.quantity * o.unit_price_ghs - o.discount_ghs END) "
            f"AS DECIMAL(18,2)) AS revenue_primary_ghs "
            f"FROM {order_lines} o JOIN {products} p ON o.product_id = p.product_id "
            f"WHERE o.order_ts >= TIMESTAMP '{start}' AND o.order_ts < TIMESTAMP '{end}' GROUP BY 1, 2")


def answer_figures(name, rows):
    """Figures rows (section, key, measure, value) for one query's result: key is day|category."""
    figures = []
    for row in rows:
        values = row.asDict()
        key = f"{values.pop('day')}|{values.pop('category')}"
        figures += [(f"recent_{name}", key, measure, value) for measure, value in values.items()]
    return figures
