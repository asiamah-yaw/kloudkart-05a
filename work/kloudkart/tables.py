"""Names and layouts of the curated Iceberg tables, and how to find their snapshots, defined once (DR-08, DR-27, DR-28, DR-29, DR-31, DR-36, DR-37).

The dev copy builds into lake.kk_dev and lake.ops_dev, the full history into
lake.kk and lake.ops, and the triple-volume copy into lake.kk_triple and
lake.ops_triple, so building or testing never touches the tables Adwoa queries.
"""
from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import functions as F

from kloudkart import times

CATALOG = "lake"
_NAMESPACES = {"dev": ("kk_dev", "ops_dev"), "history": ("kk", "ops"), "triple": ("kk_triple", "ops_triple")}
# Experiment tables (layout experiments, P-18): never the tables Adwoa queries.
EXPERIMENTS = f"{CATALOG}.exp"

# DR-27: month partitions for the two big tables. DR-36 (mid-lab M1): events by day,
# changed in place on the existing tables by jobs/evolve_layout.py; order lines stay
# by month. DR-28: rejected rows by source. A full rebuild writes these layouts.
PARTITIONS = {
    "events": "days(event_ts)",
    "order_lines": "months(order_ts)",
    "rejected": "source",
}
# The layouts DR-36 replaced, which evolve_layout.py changes in place to PARTITIONS.
EARLIER_PARTITIONS = {
    "events": "months(event_ts)",
}

REBUILD_JOB = "rebuild_all"  # the job name the full rebuild writes to ops.run_log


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
    the one before it (its parent). Use this only right after a write, to name
    the snapshot that write made: any later write (a month reprocess, say)
    becomes the newest. To find the corrections later, use
    corrections_snapshots.
    """
    row = spark.sql(f"SELECT snapshot_id, parent_id FROM {table}.snapshots "
                    f"ORDER BY committed_at DESC LIMIT 1").first()
    return row["snapshot_id"], row["parent_id"]


def current_snapshot_id(spark, table):
    """The snapshot readers see now: the latest made current in the table's history, or None.

    Read from the history, not from the newest snapshot written: after a table
    is set back (set_current_snapshot), a newer snapshot still exists but
    readers no longer see it.
    """
    row = spark.sql(f"SELECT snapshot_id FROM {table}.history ORDER BY made_current_at DESC LIMIT 1").first()
    return row["snapshot_id"] if row else None


def snapshot_at(spark, table, moment):
    """The snapshot that was current at a moment (UTC text, as times.SPARK_TEXT writes it), or None."""
    row = spark.sql(f"SELECT snapshot_id FROM {table}.history WHERE made_current_at <= TIMESTAMP '{moment}' "
                    f"ORDER BY made_current_at DESC LIMIT 1").first()
    return row["snapshot_id"] if row else None


def parent_of(spark, table, snapshot_id):
    """The snapshot a snapshot was written on top of, or None."""
    row = spark.sql(f"SELECT parent_id FROM {table}.snapshots WHERE snapshot_id = {snapshot_id}").first()
    return row["parent_id"] if row else None


def last_success_end(spark, tables, job):
    """When the last successful run of a job ended (UTC text), from ops.run_log, or None."""
    row = (spark.table(tables.run_log).filter((F.col("job") == job) & (F.col("status") == "succeeded"))
           .agg(F.date_format(F.max("logged_at"), times.SPARK_TEXT).alias("ended")).first())
    return row["ended"]


def corrections_snapshots(spark, tables):
    """(after, before) Finance's corrections in the last successful full rebuild, or (None, None) (DR-31).

    The corrections MERGE is the rebuild's last write to order_lines, so
    "after" is the order_lines snapshot current when that rebuild ended, and
    "before" is its parent. Found this way, not as the newest snapshot, so
    month reprocesses written since (DR-30) cannot hide it. Assumes the MERGE
    made a commit, which it does whenever at least one correction applies.
    """
    ended = last_success_end(spark, tables, REBUILD_JOB)
    if ended is None:
        return None, None
    after = snapshot_at(spark, tables.order_lines, ended)
    return after, (parent_of(spark, tables.order_lines, after) if after else None)


def partition_spec(spark, table):
    """The table's current partition fields as Spark shows them, e.g. ['days(event_ts)']; [] if none.

    Read from DESCRIBE TABLE's "# Partitioning" section, which lists the
    current layout only. Files written under an earlier layout keep it: see
    files_by_spec.
    """
    fields, inside = [], False
    for row in spark.sql(f"DESCRIBE TABLE {table}").collect():
        name = (row["col_name"] or "").strip()
        if name == "# Partitioning":
            inside = True
        elif inside and name.startswith("Part "):
            fields.append(row["data_type"].strip())
        elif inside:
            break
    return fields


def files_by_spec(spark, table, as_of=None):
    """Rows (spec_id, files, bytes, records) of the table's data files, one per layout (partition spec).

    The files as the table is now, or, with as_of (a tag name), as they were
    at that tag.
    """
    at = f" VERSION AS OF '{as_of}'" if as_of else ""
    return spark.sql(f"SELECT spec_id, count(*) AS files, sum(file_size_in_bytes) AS bytes, "
                     f"sum(record_count) AS records FROM {table}.files{at} GROUP BY spec_id ORDER BY spec_id").collect()


def replace_partition_field(spark, table, earlier, new):
    """Change one partition field of the table's layout in place (DR-36).

    A metadata change only: no data file is read or rewritten, and no new
    snapshot is made. New writes use the new layout; existing files keep the
    layout they were written with until a later write replaces them.
    """
    spark.sql(f"ALTER TABLE {table} REPLACE PARTITION FIELD {earlier} WITH {new}")


def create_tag(spark, table, name, snapshot_id):
    """Name a snapshot with a tag; nothing happens if the tag already exists.

    A tag made without a retention period is kept until it is dropped, so
    snapshot clean-up (expire_snapshots) never removes the snapshot it names.
    Read it with VERSION AS OF '<name>'.
    """
    spark.sql(f"ALTER TABLE {table} CREATE TAG IF NOT EXISTS `{name}` AS OF VERSION {snapshot_id}")


def tag_snapshot(spark, table, name):
    """(snapshot id, max age in ms or None when kept forever) of the table's tag, or (None, None) if absent."""
    row = spark.sql(f"SELECT snapshot_id, max_reference_age_in_ms FROM {table}.refs "
                    f"WHERE name = '{name}' AND type = 'TAG'").first()
    return (row["snapshot_id"], row["max_reference_age_in_ms"]) if row else (None, None)


def add_column(spark, table, name, sql_type, comment):
    """Add a nullable column in place (DR-37): a metadata change only, existing rows read it as NULL, no snapshot made."""
    spark.sql(f"ALTER TABLE {table} ADD COLUMN {name} {sql_type} COMMENT '{comment}'")


def snapshot_summary(spark, table, snapshot_id):
    """{key: value} Iceberg recorded for one snapshot: what that write added, removed and changed."""
    row = spark.sql(f"SELECT summary FROM {table}.snapshots WHERE snapshot_id = {snapshot_id}").first()
    return dict(row["summary"]) if row else {}


def partitions_at(spark, table, version=None):
    """{data file path: first partition value} of the table's data files now, or at a version (snapshot id or tag)."""
    at = "" if version is None else (f" VERSION AS OF {version}" if isinstance(version, int)
                                     else f" VERSION AS OF '{version}'")
    return {row["file_path"]: row["partition"][0]
            for row in spark.sql(f"SELECT file_path, partition FROM {table}.files{at}").collect()}


def before_corrections_tag(snapshot_id):
    """The tag name that keeps the order_lines snapshot before a rebuild's corrections (DR-31, DR-37, DR-38)."""
    return f"before_corrections_{snapshot_id}"


def inside_catalog(table):
    """'lake.kk.events' -> 'kk.events', the form Iceberg's procedures take."""
    return table.split(".", 1)[1]


def table_folder(spark, table):
    """The table's folder in the warehouse (the lake catalog keeps each table under <warehouse>/<namespace>/<table>)."""
    warehouse = spark.conf.get(f"spark.sql.catalog.{CATALOG}.warehouse").removeprefix("file:")
    _, namespace, name = table.split(".")
    return Path(warehouse) / namespace / name
