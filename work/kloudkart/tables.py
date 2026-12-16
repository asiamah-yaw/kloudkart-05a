"""Names and layouts of the curated Iceberg tables, defined once (DR-08, DR-27, DR-28, DR-29).

The dev copy builds into lake.kk_dev and lake.ops_dev, the full history into
lake.kk and lake.ops, so building or testing on dev never touches the tables
Adwoa queries.
"""
from dataclasses import dataclass

CATALOG = "lake"
_NAMESPACES = {"dev": ("kk_dev", "ops_dev"), "history": ("kk", "ops")}

# DR-27: month partitions for the two big tables. DR-28: rejected rows by source.
PARTITIONS = {
    "events": "months(event_ts)",
    "order_lines": "months(order_ts)",
    "rejected": "source",
}


@dataclass(frozen=True)
class Tables:
    """Fully qualified table names for one dataset."""

    curated: str
    ops: str

    @property
    def events(self):
        return f"{self.curated}.events"

    @property
    def order_lines(self):
        return f"{self.curated}.order_lines"

    @property
    def products(self):
        return f"{self.curated}.products"

    @property
    def promotions(self):
        return f"{self.curated}.promotions"

    @property
    def rejected(self):
        return f"{self.curated}.rejected"

    @property
    def promotion_performance(self):
        return f"{self.curated}.promotion_performance"

    @property
    def run_log(self):
        return f"{self.ops}.run_log"

    @property
    def reconciliation(self):
        return f"{self.ops}.reconciliation"


def for_dataset(dataset):
    """The table names for "dev" or "history", or stop with a message saying which exist."""
    if dataset not in _NAMESPACES:
        raise ValueError(f"Unknown dataset '{dataset}'. Choose one of: {', '.join(_NAMESPACES)}.")
    curated, ops = _NAMESPACES[dataset]
    return Tables(f"{CATALOG}.{curated}", f"{CATALOG}.{ops}")


def ensure_namespaces(spark, tables):
    """Create the dataset's two namespaces if they do not exist yet."""
    for namespace in (tables.curated, tables.ops):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")


def existing_tables(spark, namespace):
    """Names of the tables in a namespace ('lake.kk'); empty if the namespace does not exist.

    Asks the catalog rather than reading a table, so a missing table gives no
    error output.
    """
    catalog, name = namespace.split(".", 1)
    if name not in {row[0] for row in spark.sql(f"SHOW NAMESPACES IN {catalog}").collect()}:
        return set()
    return {row["tableName"] for row in spark.sql(f"SHOW TABLES IN {namespace}").collect()}


def missing(spark, *table_names):
    """The tables among table_names that do not exist yet."""
    found, absent = {}, []
    for table in table_names:
        namespace, name = table.rsplit(".", 1)
        if namespace not in found:
            found[namespace] = existing_tables(spark, namespace)
        if name not in found[namespace]:
            absent.append(table)
    return absent


def replace_table(spark, frame, table, partition=None):
    """Write a whole table in one atomic commit (DR-29).

    Until the commit succeeds, readers keep seeing the previous version, so a
    run stopped part way never leaves half a table. The table's earlier
    snapshots are kept, so time travel still works.
    """
    view = "_kloudkart_to_write"
    frame.createOrReplaceTempView(view)
    partitioned = f" PARTITIONED BY ({partition})" if partition else ""
    spark.sql(f"CREATE OR REPLACE TABLE {table} USING iceberg{partitioned} AS SELECT * FROM {view}")
    spark.catalog.dropTempView(view)


def latest_snapshot(spark, table):
    """(snapshot_id, parent_id) of the table's newest commit.

    Every write to an Iceberg table makes a new snapshot that points back to
    the one before it (its parent). After the corrections MERGE, the newest
    snapshot is "after" and its parent is "before", which is what an auditor
    asks for (DR-31).
    """
    row = spark.sql(f"SELECT snapshot_id, parent_id FROM {table}.snapshots "
                    f"ORDER BY committed_at DESC LIMIT 1").first()
    return row["snapshot_id"], row["parent_id"]
