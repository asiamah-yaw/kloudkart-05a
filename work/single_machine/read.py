"""Read the raw exports in DuckDB with the Spark pipeline's contract check and declared types (DR-13).

DuckDB 1.5 cannot read Parquet into a schema given by column name (its schema
option needs field IDs, which these files lack). So every file is first
checked with kloudkart.contracts.classify, the function the Spark pipeline
uses, and every column is then selected by name and cast to its type in
kloudkart.schemas. Values from folder and file names are taken from the path,
as Spark takes them, with no partition guessing.
"""
import sys

from kloudkart import config, contracts, rules, schemas

# Spark type names (kloudkart.schemas) as DuckDB types: the declared types come from one place.
DUCKDB_TYPES = {"string": "VARCHAR", "int": "INTEGER", "bigint": "BIGINT", "double": "DOUBLE",
                "decimal(12,2)": "DECIMAL(12,2)", "timestamp": "TIMESTAMP", "timestamp_ntz": "TIMESTAMP",
                "date": "DATE"}
FILE_NAME = "regexp_extract(filename, '[^/]+$', 0)"
YEAR = "CAST(regexp_extract(filename, 'year=([0-9]+)', 1) AS INTEGER)"
MONTH = "CAST(regexp_extract(filename, 'month=([0-9]+)', 1) AS INTEGER)"
OLD_FOLDER = "regexp_extract(filename, 'year=[0-9]+/month=[0-9]+', 0)"
NEW_FOLDER = "regexp_extract(filename, 'ingest_date=[0-9-]+', 0)"
INGEST_DATE = "CAST(regexp_extract(filename, 'ingest_date=([0-9-]+)', 1) AS DATE)"
EXPORT_DATE = "CAST(regexp_extract(filename, 'export_date=([0-9-]+)', 1) AS DATE)"


def ts(text):
    return f"TIMESTAMP '{text}'"


def inside(column):
    """DR-23: the two years, start included, end excluded."""
    return f"{column} >= {ts(rules.WINDOW_START)} AND {column} < {ts(rules.WINDOW_END)}"


def typed(schema):
    """{column: 'CAST(column AS type)'} for the file columns of a schema, typed as in kloudkart.schemas."""
    return {f.name: f"CAST({f.name} AS {DUCKDB_TYPES[f.dataType.simpleString()]})"
            for f in schema.fields if f.name not in contracts.PARTITION_COLUMNS}


def files_sql(files):
    return "[" + ", ".join(f"'{f}'" for f in files) + "]"


def check_raw(root):
    """DR-13: classify every raw file with the Spark pipeline's own contract check."""
    clicks = contracts.classify(root / config.CLICKSTREAM_DIR,
                                {"CLICKSTREAM_OLD": schemas.CLICKSTREAM_OLD, "CLICKSTREAM_NEW": schemas.CLICKSTREAM_NEW})
    orders = contracts.classify(root / config.ORDERS_DIR,
                                {"ORDERS_V1": schemas.ORDERS_V1, "ORDERS_V2": schemas.ORDERS_V2})
    products = contracts.classify((root / config.PRODUCTS_FILE).parent, {"PRODUCTS": schemas.PRODUCTS})
    return clicks, orders, products


def check_csv_header(path, schema):
    """The CSV's header must name the schema's columns in order (as Spark's enforceSchema off)."""
    with open(path, encoding="utf-8") as handle:
        header = handle.readline().strip().split(",")
    if header != schema.fieldNames():
        sys.exit(f"{path}: header {header} is not {schema.fieldNames()}.")


def event_type(expression):
    """DR-21: old storefront names mapped to the new storefront's."""
    pairs = " ".join(f"WHEN '{old}' THEN '{new}'" for old, new in rules.EVENT_TYPE_NAMES.items())
    return f"CASE {expression} {pairs} ELSE {expression} END"


def old_events_sql(files):
    c = typed(schemas.CLICKSTREAM_OLD)
    return f"""
        SELECT {c['event_id']} AS event_id, {c['session_id']} AS session_id, {c['customer_id']} AS customer_id,
               {c['product_id']} AS product_id, {event_type(c['event_type'])} AS event_type,
               {c['event_ts']} AS event_ts, CAST(round({c['price_ghs']}, 2) AS DECIMAL(12,2)) AS price_ghs,
               {c['device']} AS device, {c['city']} AS city, {c['referrer']} AS referrer,
               {c['order_id']} AS order_id, CAST(NULL AS VARCHAR) AS app_version, 'old' AS source_system,
               {OLD_FOLDER} AS source_folder, {FILE_NAME} AS source_file,
               make_date({YEAR}, {MONTH}, 1) AS arrived_on
        FROM read_parquet({files_sql(files)}, hive_partitioning = false)"""


def new_events_sql(files):
    c = typed(schemas.CLICKSTREAM_NEW)
    guest = f"CASE WHEN {c['customer_id']} = {rules.NEW_STOREFRONT_GUEST_ID} THEN NULL ELSE {c['customer_id']} END"
    price = f"CAST(CAST({c['price_pesewas']} AS DECIMAL(14,0)) / {rules.PESEWAS_PER_CEDI} AS DECIMAL(12,2))"
    return f"""
        SELECT {c['event_id']} AS event_id, {c['session_id']} AS session_id, {guest} AS customer_id,
               {c['product_id']} AS product_id, {c['event_type']} AS event_type,
               {c['event_ts']} AS event_ts, {price} AS price_ghs,
               {c['device']} AS device, {c['city']} AS city, {c['referrer']} AS referrer,
               {c['order_id']} AS order_id, {c['app_version']} AS app_version, 'new' AS source_system,
               {NEW_FOLDER} AS source_folder, {FILE_NAME} AS source_file, {INGEST_DATE} AS arrived_on
        FROM read_parquet({files_sql(files)}, hive_partitioning = false)"""


def lines_sql(files, schema, version):
    c = typed(schema)
    customer = (c["customer_id"] if version == "V1"
                else f"TRY_CAST(regexp_extract({c['customer_id']}, '^C([0-9]+)$', 1) AS BIGINT)")
    return f"""
        SELECT {c['order_id']} AS order_id, {c['line_no']} AS line_no, {customer} AS customer_id,
               {c['product_id']} AS product_id, {c['quantity']} AS quantity,
               {c['unit_price_ghs']} AS unit_price_ghs, {c['discount_ghs']} AS discount_ghs,
               {c['promo_code']} AS promo_code, {c['order_ts']} AS order_ts_recorded, {c['channel']} AS channel,
               {c['city']} AS city, {c['status']} AS status, {c['exported_at']} AS exported_at,
               {EXPORT_DATE} AS export_date, '{version}' AS source_version, {FILE_NAME} AS source_file
        FROM read_parquet({files_sql(files)}, hive_partitioning = false)"""


def csv_sql(path, schema, extra=""):
    columns = ", ".join(f"'{f.name}': '{DUCKDB_TYPES[f.dataType.simpleString()]}'" for f in schema.fields)
    return f"read_csv('{path}', header = true, auto_detect = false, columns = {{{columns}}}{extra})"
