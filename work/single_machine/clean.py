"""Events, order lines and Finance's corrections in DuckDB, by the Spark pipeline's rules, plus the reconciliation.

Each stage writes its curated table into the DuckDB database and adds its
(source, measure, reason, rows) counts, so every raw row is accounted for.
Rules applied, as in kloudkart.clean_events, clean_orders and corrections:
events DR-21, DR-22, DR-23, DR-19; order lines DR-21, DR-18, DR-20, DR-23,
DR-24, DR-25; corrections DR-26.
"""
import sys
from collections import Counter

from kloudkart import config, rules, schemas
from single_machine.read import (check_csv_header, csv_sql, files_sql, inside, lines_sql, new_events_sql,
                                 old_events_sql, typed)


def one(con, sql):
    return con.execute(sql).fetchone()[0]


def stage_reference(con, root, products, counts):
    c = typed(schemas.PRODUCTS)
    con.execute(f"CREATE TABLE products AS SELECT {', '.join(f'{e} AS {n}' for n, e in c.items())} "
                f"FROM read_parquet({files_sql(products['PRODUCTS']['files'])}, hive_partitioning = false)")
    check_csv_header(root / config.PROMOTIONS_FILE, schemas.PROMOTIONS)
    time_format = ", timestampformat = '%Y-%m-%d %H:%M'"  # the calendar's times, e.g. 2024-10-07 20:00
    promotions = csv_sql(root / config.PROMOTIONS_FILE, schemas.PROMOTIONS, time_format)
    con.execute(f"CREATE TABLE promotions AS SELECT * FROM {promotions}")
    for table in ("products", "promotions"):
        rows = one(con, f"SELECT count(*) FROM {table}")
        counts += [(table, "raw", None, rows), (table, "curated", None, rows)]


def stage_events(con, clicks, counts):
    con.execute(f"CREATE VIEW raw_events AS {old_events_sql(clicks['CLICKSTREAM_OLD']['files'])} "
                f"UNION ALL {new_events_sql(clicks['CLICKSTREAM_NEW']['files'])}")
    # DR-19 in two steps: find the event_ids seen more than once inside the window (a plain count,
    # which DuckDB can spill to disk), then rank only those rows. Same rows kept as Spark's ranking.
    con.execute(f"CREATE TABLE dup_ids AS SELECT event_id, count(*) AS copies FROM raw_events "
                f"WHERE {inside('event_ts')} GROUP BY event_id HAVING count(*) > 1")
    con.execute(f"""
        CREATE TABLE events AS
        SELECT r.* EXCLUDE (arrived_on) FROM raw_events r LEFT JOIN dup_ids d USING (event_id)
        WHERE {inside('r.event_ts')} AND d.event_id IS NULL
        UNION ALL
        SELECT * EXCLUDE (arrived_on, _copy) FROM (
            SELECT *, row_number() OVER (PARTITION BY event_id ORDER BY arrived_on, source_folder, source_file) AS _copy
            FROM raw_events WHERE {inside('event_ts')} AND event_id IN (SELECT event_id FROM dup_ids))
        WHERE _copy = 1""")
    raw, outside = con.execute(f"SELECT count(*), count(*) FILTER (WHERE NOT ({inside('event_ts')})) "
                               f"FROM raw_events").fetchone()
    duplicates = one(con, "SELECT coalesce(sum(copies - 1), 0) FROM dup_ids")
    counts += [("events", "raw", None, raw), ("events", "curated", None, one(con, "SELECT count(*) FROM events"))]
    counts += [("events", "rejected", reason, n) for reason, n in
               (("duplicate_event", duplicates), ("outside_window", outside)) if n]


def stage_order_lines(con, orders, counts):
    parts = [lines_sql(orders[name]["files"], schema, version)
             for name, schema, version in (("ORDERS_V1", schemas.ORDERS_V1, "V1"), ("ORDERS_V2", schemas.ORDERS_V2, "V2"))
             if orders[name]["files"]]
    con.execute(f"CREATE VIEW raw_lines AS {' UNION ALL '.join(parts)}")
    # DR-18: the newest export of each line wins.
    con.execute("CREATE TABLE lines_ranked AS SELECT *, row_number() OVER "
                "(PARTITION BY order_id, line_no ORDER BY exported_at DESC, source_file DESC) AS _copy FROM raw_lines")
    con.execute("CREATE TABLE purchases AS SELECT order_id, min(event_ts) AS purchase_ts FROM events "
                "WHERE event_type = 'purchase' GROUP BY order_id")
    low, high = rules.APP_SHIFT_GAP_MINUTES
    # DR-20: whole seconds, as Spark's unix_timestamp counts them.
    gap = ("round((epoch_us(p.purchase_ts) // 1000000 - epoch_us(k.order_ts_recorded) // 1000000) / 60)")
    con.execute(f"""
        CREATE TABLE timed AS
        SELECT k.* EXCLUDE (_copy), coalesce({gap} BETWEEN {-high} AND {-low}, false) AS time_corrected
        FROM lines_ranked k LEFT JOIN purchases p USING (order_id) WHERE k._copy = 1""")
    con.execute(f"""
        CREATE TABLE timed_at AS SELECT *, CASE WHEN time_corrected
            THEN order_ts_recorded - INTERVAL {rules.APP_SHIFT_HOURS} HOUR ELSE order_ts_recorded END AS order_ts
        FROM timed""")
    con.execute(f"""
        CREATE TABLE order_lines AS
        SELECT order_id, line_no, customer_id, product_id, quantity, unit_price_ghs, discount_ghs, promo_code,
               order_ts, order_ts_recorded, time_corrected, channel, city, status,
               NOT (status = 'pending' AND date_diff('day', CAST(order_ts AS DATE), export_date)
                    < {rules.SETTLED_AFTER_DAYS}) AS status_settled,
               coalesce(customer_id = {rules.BULK_ACCOUNT}, false) AS is_bulk_account,
               exported_at, export_date, source_version, source_file
        FROM timed_at WHERE {inside('order_ts')}""")
    raw = one(con, "SELECT count(*) FROM raw_lines")
    superseded = one(con, "SELECT count(*) FROM lines_ranked WHERE _copy > 1")
    outside = one(con, f"SELECT count(*) FROM timed_at WHERE NOT ({inside('order_ts')})")
    counts += [("order_lines", "raw", None, raw),
               ("order_lines", "curated", None, one(con, "SELECT count(*) FROM order_lines"))]
    counts += [("order_lines", "rejected", reason, n) for reason, n in
               (("superseded_by_newer_export", superseded), ("outside_window", outside)) if n]


def stage_corrections(con, root, counts):
    path = root / config.CORRECTIONS_FILE
    check_csv_header(path, schemas.CORRECTIONS)
    con.execute(f"CREATE TABLE corrections_raw AS SELECT * FROM {csv_sql(path, schemas.CORRECTIONS)}")
    # DR-26: one correction per line, chosen the same way as Spark; lines in no export are not applied.
    con.execute("CREATE TABLE corrections_ranked AS SELECT *, row_number() OVER (PARTITION BY order_id, line_no "
                "ORDER BY correct_discount_ghs, reason, raised_on) AS _copy FROM corrections_raw")
    con.execute("CREATE TABLE applicable AS SELECT order_id, line_no, correct_discount_ghs FROM corrections_ranked "
                "WHERE _copy = 1 AND (order_id, line_no) IN (SELECT order_id, line_no FROM order_lines)")
    con.execute("UPDATE order_lines SET discount_ghs = a.correct_discount_ghs FROM applicable a "
                "WHERE order_lines.order_id = a.order_id AND order_lines.line_no = a.line_no")
    applied = one(con, "SELECT count(*) FROM order_lines l JOIN applicable a USING (order_id, line_no) "
                       "WHERE l.discount_ghs = a.correct_discount_ghs")
    repeats = one(con, "SELECT count(*) FROM corrections_ranked WHERE _copy > 1")
    not_found = one(con, "SELECT count(*) FROM corrections_ranked WHERE _copy = 1 AND (order_id, line_no) "
                         "NOT IN (SELECT order_id, line_no FROM order_lines)")
    counts += [("corrections", "raw", None, one(con, "SELECT count(*) FROM corrections_raw")),
               ("corrections", "curated", None, applied)]
    counts += [("corrections", "rejected", reason, n) for reason, n in
               (("duplicate_correction", repeats), ("correction_order_not_found", not_found)) if n]


def reconcile(report, counts):
    """raw = curated + rejected for every source, or stop; return the reconciliation figures."""
    report.line(f"  {'source':<14} {'measure':<10} {'reason':<28} {'rows':>14}")
    for source, measure, reason, rows in counts:
        report.line(f"  {source:<14} {measure:<10} {reason or '':<28} {rows:>14,}")
    for source in dict.fromkeys(c[0] for c in counts):
        total = Counter()
        for s, measure, _, rows in counts:
            if s == source:
                total[measure] += rows
        if total["raw"] != total["curated"] + total["rejected"]:
            sys.exit(f"{source}: raw {total['raw']:,} is not curated {total['curated']:,} + rejected {total['rejected']:,}")
    return [("reconciliation", f"{s}|{m}|{r or ''}", "rows", n) for s, m, r, n in counts]
