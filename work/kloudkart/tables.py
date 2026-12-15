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
