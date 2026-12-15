"""Profile the values in every raw source: missing values, distinct values, ranges, months.

For each source (each clickstream and order shape separately, because they
are not yet comparable) it reports, per column: how many values are missing,
roughly how many distinct values there are, and the smallest and largest
value (for text, also the shortest and longest length). Columns with few
distinct values get a count of every value. Event and order sources also get
a table of rows by the month the event or order happened against where the
row was delivered, so a misfiled, doubled or missing month stands out.

This asks the same questions of every column, not only those already
suspected. It only reads the exports, through kloudkart.raw.

Run:
    docker compose exec spark spark-submit /home/jovyan/work/jobs/profile_values.py --dataset history
Output is also saved to work/reports/profile_values_<dataset>.txt.
"""
import argparse

from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from kloudkart import config, raw, schemas
from kloudkart.reports import Report
from kloudkart.session import get_spark

# A column with at most this many distinct values gets a count of every value.
FEW_VALUES = 40

# CHANGED: each "where delivered" entry is now a function (lambda) that builds
# the expression when called.
# For each event or order source: the column saying when it happened, and a
# function that builds the expression for where the row was delivered (from
# the folder names). Functions, not expressions: a Spark column expression can
# only be built once the Spark session exists, which happens inside main().
WHEN_AND_WHERE = {
    "CLICKSTREAM_OLD": ("event_ts", lambda: F.format_string("year=%d/month=%02d", "year", "month")),
    "CLICKSTREAM_NEW": ("event_ts", lambda: F.date_format("ingest_date", "'ingest month 'yyyy-MM")),
    "ORDERS_V1": ("order_ts", lambda: F.date_format("export_date", "'export 'yyyy-MM-dd")),
    "ORDERS_V2": ("order_ts", lambda: F.date_format("export_date", "'export 'yyyy-MM-dd")),
}


def short(value, width=40):
    """Text for a value, cut to a fixed width so the report lines stay aligned."""
    text = "null" if value is None else str(value)
    return text if len(text) <= width else text[: width - 3] + "..."


def profile_columns(report, frame):
    """One pass over the source: rows, then per column nulls, distinct, min, max."""
    aggregates = [F.count(F.lit(1)).alias("__rows")]
    for field in frame.schema.fields:
        column = F.col(field.name)
        aggregates += [
            F.sum(column.isNull().cast("long")).alias(f"{field.name}__nulls"),
            F.approx_count_distinct(column).alias(f"{field.name}__distinct"),
            F.min(column).alias(f"{field.name}__min"),
            F.max(column).alias(f"{field.name}__max"),
        ]
        if isinstance(field.dataType, StringType):
            aggregates += [
                F.min(F.length(column)).alias(f"{field.name}__minlen"),
                F.max(F.length(column)).alias(f"{field.name}__maxlen"),
            ]
    stats = frame.agg(*aggregates).first()

    report.line(f"  rows: {stats['__rows']:,}")
    report.line(f"  {'column':<16} {'type':<14} {'nulls':>11} {'distinct~':>11}  {'min':<26} {'max':<26} length")
    few_valued = []
    for field in frame.schema.fields:
        name = field.name
        lengths = ""
        if isinstance(field.dataType, StringType):
            lengths = f"{stats[name + '__minlen']}-{stats[name + '__maxlen']}"
        report.line(
            f"  {name:<16} {field.dataType.simpleString():<14} {stats[name + '__nulls']:>11,} "
            f"{stats[name + '__distinct']:>11,}  {short(stats[name + '__min'], 26):<26} "
            f"{short(stats[name + '__max'], 26):<26} {lengths}"
        )
        if stats[name + "__distinct"] <= FEW_VALUES:
            few_valued.append(name)
    return few_valued


def count_values(report, frame, name):
    """Every value of a column with few distinct values, most frequent first."""
    report.line(f"\n  values of {name}:")
    rows = frame.groupBy(name).count().orderBy(F.desc("count"), F.asc(name)).collect()
    for row in rows:
        report.line(f"    {short(row[name]):<40} {row['count']:>13,}")


def months_against_delivery(report, frame, when_column, where_expression):
    """Rows by month of when it happened, against where the row was delivered."""
    report.line(f"\n  rows by month of {when_column} (left) and where they were delivered (right):")
    rows = (
        frame.groupBy(F.date_format(when_column, "yyyy-MM").alias("happened"),
                      where_expression.alias("delivered"))
        .count()
        .orderBy("happened", "delivered")
        .collect()
    )
    for row in rows:
        report.line(f"    {short(row['happened'], 10):<10}  {row['delivered']:<28} {row['count']:>13,}")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=sorted(config.DATASETS), required=True)
    args = parser.parse_args()

    root = config.dataset_root(args.dataset)
    spark = get_spark("profile_values")

    sources = {}
    sources.update(raw.read_clickstream(spark, root))
    sources.update(raw.read_orders(spark, root))
    sources["PRODUCTS"] = raw.read_products(spark, root)
    sources["PROMOTIONS"] = raw.read_promotions(spark, root).drop(schemas.CORRUPT_RECORD)
    sources["CORRECTIONS"] = raw.read_corrections(spark, root).drop(schemas.CORRUPT_RECORD)

    with Report("profile_values", args.dataset, spark.version) as report:
        report.line(f"Value profile of {root}")
        report.line(f"(distinct~ is an estimate, within about 5 %; columns with at most {FEW_VALUES} get every value counted)")
        for name, frame in sources.items():
            report.line(f"\n== {name}")
            for column in profile_columns(report, frame):
                count_values(report, frame, column)
            if name in WHEN_AND_WHERE:
                # CHANGED: unpack the pair, then call the function to build the
                # expression now that the Spark session exists.
                when_column, build_where = WHEN_AND_WHERE[name]
                months_against_delivery(report, frame, when_column, build_where())

    spark.stop()


if __name__ == "__main__":
    main()
