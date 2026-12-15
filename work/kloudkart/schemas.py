"""Explicit schemas for the raw exports: the contract every read uses.

Each schema copies the columns and types stored in the files' own footers
(evidence E-024, from work/jobs/profile_schemas.py). Spark is never asked to
infer a schema. Timestamps stored without a time zone are declared as
TimestampNTZType (no time zone) so that no zone is assumed on read; the
decision about which zone they are in is made explicitly in the cleaning step.

Partition columns, which come from folder names such as year=2024/, are
declared too, so their types are also fixed rather than guessed.
"""
from pyspark.sql.types import (
    DateType,
    DecimalType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
    TimestampType,
)

MONEY = DecimalType(12, 2)

# Clickstream written by the old storefront: folders year=YYYY/month=MM,
# from year=2024/month=09 to year=2025/month=07.
CLICKSTREAM_OLD = StructType([
    StructField("event_id", StringType()),
    StructField("session_id", StringType()),
    StructField("customer_id", LongType()),
    StructField("product_id", IntegerType()),
    StructField("event_type", StringType()),
    StructField("event_ts", TimestampNTZType()),  # stored without a time zone
    StructField("price_ghs", DoubleType()),       # cedis, floating point
    StructField("device", StringType()),
    StructField("city", StringType()),
    StructField("referrer", StringType()),
    StructField("order_id", StringType()),
    StructField("year", IntegerType()),           # from the folder name
    StructField("month", IntegerType()),          # from the folder name
])

# Clickstream written by the new storefront: folders ingest_date=YYYY-MM-DD,
# from 2025-07-13 to 2026-10-03.
CLICKSTREAM_NEW = StructType([
    StructField("event_id", StringType()),
    StructField("session_id", StringType()),
    StructField("customer_id", LongType()),
    StructField("product_id", IntegerType()),
    StructField("event_type", StringType()),
    StructField("event_ts", TimestampType()),     # stored as UTC
    StructField("price_pesewas", LongType()),     # pesewas: 100 per cedi
    StructField("device", StringType()),
    StructField("city", StringType()),
    StructField("referrer", StringType()),
    StructField("order_id", StringType()),
    StructField("app_version", StringType()),
    StructField("ingest_date", DateType()),       # from the folder name
])


def _order_lines(customer_id_type):
    """Order-line columns; the two export versions differ only in customer_id."""
    return StructType([
        StructField("order_id", StringType()),
        StructField("line_no", IntegerType()),
        StructField("customer_id", customer_id_type),
        StructField("product_id", IntegerType()),
        StructField("quantity", IntegerType()),
        StructField("unit_price_ghs", MONEY),
        StructField("discount_ghs", MONEY),
        StructField("promo_code", StringType()),
        StructField("order_ts", TimestampNTZType()),     # stored without a time zone
        StructField("channel", StringType()),
        StructField("city", StringType()),
        StructField("status", StringType()),
        StructField("exported_at", TimestampNTZType()),  # stored without a time zone
        StructField("export_date", DateType()),          # from the folder name
    ])


# Order exports 2024-11-02 to 2025-07-02: customer_id is a number.
ORDERS_V1 = _order_lines(LongType())
# Order exports 2025-08-02 to 2026-10-02: customer_id is text.
ORDERS_V2 = _order_lines(StringType())

PRODUCTS = StructType([
    StructField("product_id", IntegerType()),
    StructField("product_name", StringType()),
    StructField("category", StringType()),
    StructField("subcategory", StringType()),
    StructField("brand", StringType()),
    StructField("list_price_ghs", MONEY),
    StructField("launched_on", DateType()),
])

# promotions.csv: marketing's calendar. Times are local wall-clock times with
# no zone, written like 2024-10-07 20:00. discount_pct is a whole percentage
# (25 means 25 %). Evidence E-026.
PROMOTIONS = StructType([
    StructField("promo_code", StringType()),
    StructField("promo_name", StringType()),
    StructField("category", StringType()),
    StructField("hero_product_id", IntegerType()),
    StructField("discount_pct", IntegerType()),
    StructField("starts_at_local", TimestampNTZType()),
    StructField("ends_at_local", TimestampNTZType()),
])
PROMOTIONS_TIME_FORMAT = "yyyy-MM-dd HH:mm"

# finance_corrections.csv: one row per order line Finance says is wrong,
# keyed by (order_id, line_no). Evidence E-026.
CORRECTIONS = StructType([
    StructField("order_id", StringType()),
    StructField("line_no", IntegerType()),
    StructField("correct_discount_ghs", MONEY),
    StructField("reason", StringType()),
    StructField("raised_on", DateType()),
])

# Extra text column that keeps any CSV line Spark could not fit to the
# schema, so a bad line is counted and quarantined, never silently dropped.
CORRUPT_RECORD = "_corrupt_record"
