"""The smoke test's steps and the throwaway tables they use (run by tools/smoke_test.py).

Each step_<name>(spark, state) returns (passed, detail); state carries what an
earlier step found to a later one. The steps, what each proves and the safety
rules are described in smoke_test.py, which runs them in order.
"""
import shutil
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

from pyspark.errors import IllegalArgumentException
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType, TimestampType

from kloudkart import config, corrections, maintenance, rejects, schemas, tables as tbl

NAMESPACE = f"{tbl.CATALOG}.smoke_test"
SMOKE = tbl.Tables(NAMESPACE, NAMESPACE)
REAL = [tbl.for_dataset(dataset) for dataset in sorted(config.DATASETS)]
WATCHED = ("events", "order_lines", "products", "promotions", "rejected", "run_log", "reconciliation")

LINES = StructType([
    StructField("order_id", StringType()),
    StructField("line_no", IntegerType()),
    StructField("order_ts", TimestampType()),
    StructField("discount_ghs", schemas.MONEY),
    StructField(corrections.REASON, StringType()),
])
LINE_ROWS = [
    ("O1", 1, datetime(2025, 1, 5, 10, 0), Decimal("1.00"), None),
    ("O1", 2, datetime(2025, 1, 5, 10, 0), Decimal("2.00"), None),
    ("O2", 1, datetime(2025, 2, 10, 9, 30), Decimal("3.00"), None),
]
# One correction that applies, the same one again (duplicate_correction),
# and one for a line that does not exist (correction_order_not_found).
CORRECTION_ROWS = [
    ("O1", 1, Decimal("0.50"), "smoke", date(2025, 3, 1)),
    ("O1", 1, Decimal("0.50"), "smoke", date(2025, 3, 1)),
    ("O9", 1, Decimal("9.99"), "smoke", date(2025, 3, 1)),
]
# Step 6: January 2025 replaced by one new row; February's row must stay.
JANUARY = ("2025-01-01 00:00:00", "2025-02-01 00:00:00")
JANUARY_ROWS = [("O1", 9, datetime(2025, 1, 20, 12, 0), Decimal("9.00"), None)]
# Steps 7 and 8: the same change DR-36 makes to events, on this table's time column.
LAYOUT_TABLE = f"{NAMESPACE}.layout"
EARLIER_LAYOUT, NEW_LAYOUT = "months(order_ts)", "days(order_ts)"
# Step 9: a tag kept forever on the snapshot before the MERGE.
SMOKE_TAG = "smoke_before_merge"
# Step 10: a table made without the reason column, which is then added in place.
REASON_TABLE = f"{NAMESPACE}.reason_in_place"
# Steps 11 and 12: a table with a tagged snapshot, a set-back snapshot and a delete file.
MAINT_TABLE = f"{NAMESPACE}.maintenance"
KEPT_TAG = "smoke_kept"
LEFTOVER_COPIES = 2
# Snapshots of that table in step 11: create, two appends, the delete (setting one back makes none).
MAINT_SNAPSHOTS = 4
# Files step 12's compaction rewrites: January holds the created file and the appended one.
MAINT_REWRITTEN = 2
# The start of Iceberg's refusal of an orphan clean-up with an age under 24 hours.
ORPHAN_REFUSAL = "Cannot remove orphan files with an interval less than 24 hours"
APPLICABLE = StructType([
    StructField("order_id", StringType()),
    StructField("line_no", IntegerType()),
    StructField("correct_discount_ghs", schemas.MONEY),
    StructField("reason", StringType()),
])


def guard():
    """Stop before touching anything if the smoke namespace is ever a real one."""
    real_namespaces = {name for tables in REAL for name in (tables.curated, tables.ops)}
    if NAMESPACE in real_namespaces:
        raise SystemExit(f"Refusing to run: {NAMESPACE} is a dev or history namespace.")


def fingerprint(spark):
    """{table: newest snapshot id} for every dev and history table, read only; "absent" if none yet."""
    marks = {}
    for tables in REAL:
        for name in WATCHED:
            table = getattr(tables, name)
            try:
                marks[table] = tbl.latest_snapshot(spark, table)[0]
            except Exception:
                marks[table] = "absent"
    return marks


def warehouse_folder(spark):
    """The smoke namespace's folder inside the Iceberg warehouse."""
    warehouse = spark.conf.get(f"spark.sql.catalog.{tbl.CATALOG}.warehouse").removeprefix("file:")
    return Path(warehouse) / NAMESPACE.split(".", 1)[1]


def clean_up(spark):
    """Drop the smoke tables with their files, then the namespace. Safe when nothing is there."""
    for table in (SMOKE.order_lines, SMOKE.rejected, LAYOUT_TABLE, REASON_TABLE, MAINT_TABLE):
        spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
    spark.sql(f"DROP NAMESPACE IF EXISTS {NAMESPACE}")


def step_setup(spark, state):
    """Start clean (a stopped earlier run may have left tables), then create the namespace."""
    clean_up(spark)
    spark.sql(f"CREATE NAMESPACE {NAMESPACE}")
    return True, f"{NAMESPACE} created empty"


def step_create(spark, state):
    lines = spark.createDataFrame(LINE_ROWS, LINES)
    tbl.replace_table(spark, lines, SMOKE.order_lines, tbl.PARTITIONS["order_lines"])
    tbl.replace_table(spark, lines, SMOKE.order_lines, tbl.PARTITIONS["order_lines"])
    rows = spark.table(SMOKE.order_lines).count()
    snapshots = spark.sql(f"SELECT COUNT(*) AS n FROM {SMOKE.order_lines}.snapshots").first()["n"]
    return rows == 3 and snapshots == 2, (
        f"{rows} rows (expected 3); {snapshots} snapshots after create then replace (expected 2)")


def step_rejected(spark, state):
    def row(source):
        return (source, "duplicate_event", "key", "smoke", "smoke.csv", "{}")

    rejects.ensure_table(spark, SMOKE)
    spark.createDataFrame([row("a"), row("a"), row("b")], rejects.REJECTED_DDL).writeTo(SMOKE.rejected).append()
    rejects.replace_source(spark.createDataFrame([row("a")], rejects.REJECTED_DDL), SMOKE.rejected, "a")
    counts = {r["source"]: r["count"] for r in spark.table(SMOKE.rejected).groupBy("source").count().collect()}
    return counts == {"a": 1, "b": 1}, f"rows per source after replacing 'a': {counts} (expected a: 1, b: 1)"


def step_merge(spark, state):
    raw_corrections = spark.createDataFrame(CORRECTION_ROWS, schemas.CORRECTIONS)
    applicable, rejected = corrections.prepare(raw_corrections, spark.table(SMOKE.order_lines), "smoke")
    # The same two lines as rebuild_all.apply_corrections: compute before the MERGE.
    applicable = applicable.localCheckpoint()
    rejected = rejected.localCheckpoint()
    state["before"] = tbl.latest_snapshot(spark, SMOKE.order_lines)[0]
    corrections.apply(spark, applicable, SMOKE.order_lines)
    state["after"] = tbl.latest_snapshot(spark, SMOKE.order_lines)[0]
    rejects.replace_source(rejected, SMOKE.rejected, corrections.SOURCE)
    discounts = {(r["order_id"], r["line_no"]): (r["discount_ghs"], r[corrections.REASON])
                 for r in spark.table(SMOKE.order_lines).collect()}
    reasons = {r["reason"]: r["count"] for r in spark.table(SMOKE.rejected)
               .filter(F.col("source") == corrections.SOURCE).groupBy("reason").count().collect()}
    expected_discounts = {("O1", 1): (Decimal("0.50"), "smoke"), ("O1", 2): (Decimal("2.00"), None),
                          ("O2", 1): (Decimal("3.00"), None)}
    expected_reasons = {"duplicate_correction": 1, "correction_order_not_found": 1}
    new_commit = state["after"] != state["before"]
    shown = ", ".join(f"{o}/{n}={d} {r!r}" for (o, n), (d, r) in sorted(discounts.items()))
    return (discounts == expected_discounts and reasons == expected_reasons and new_commit), (
        f"discounts and reasons {shown} (expected O1/1=0.50 'smoke', others unchanged with None); "
        f"rejected {reasons}; MERGE made its own commit: {new_commit}")


def step_snapshots(spark, state):
    newest, parent = tbl.latest_snapshot(spark, SMOKE.order_lines)
    return newest == state["after"] and parent == state["before"], (
        f"newest {newest} (the MERGE: {state['after']}); parent {parent} (before it: {state['before']})")


def step_time_travel(spark, state):
    where = "order_id = 'O1' AND line_no = 1"
    then = spark.sql(f"SELECT discount_ghs FROM {SMOKE.order_lines} VERSION AS OF {state['before']} "
                     f"WHERE {where}").first()["discount_ghs"]
    now = spark.table(SMOKE.order_lines).filter(where).first()["discount_ghs"]
    return then == Decimal("1.00") and now == Decimal("0.50"), (
        f"O1/1 discount before the MERGE {then} (expected 1.00), now {now} (expected 0.50)")


def step_month_overwrite(spark, state):
    start, end = [F.lit(moment).cast("timestamp") for moment in JANUARY]
    january = spark.createDataFrame(JANUARY_ROWS, LINES)
    january.writeTo(SMOKE.order_lines).overwrite((F.col("order_ts") >= start) & (F.col("order_ts") < end))
    rows = sorted((r["order_id"], r["line_no"]) for r in spark.table(SMOKE.order_lines).collect())
    return rows == [("O1", 9), ("O2", 1)], (
        f"rows after replacing January 2025: {rows} (expected January's new O1/9, and February's O2/1 untouched)")


def records_by_spec(spark, table):
    """[(spec_id, rows)] of the table's current data files: which layout each row was written with."""
    return [(row["spec_id"], row["records"]) for row in tbl.files_by_spec(spark, table)]


def step_layout_change(spark, state):
    tbl.replace_table(spark, spark.createDataFrame(LINE_ROWS, LINES), LAYOUT_TABLE, EARLIER_LAYOUT)
    before = tbl.partition_spec(spark, LAYOUT_TABLE), tbl.current_snapshot_id(spark, LAYOUT_TABLE)
    tbl.replace_partition_field(spark, LAYOUT_TABLE, EARLIER_LAYOUT, NEW_LAYOUT)
    after = tbl.partition_spec(spark, LAYOUT_TABLE), tbl.current_snapshot_id(spark, LAYOUT_TABLE)
    by_spec = records_by_spec(spark, LAYOUT_TABLE)
    return (before[0] == [EARLIER_LAYOUT] and after[0] == [NEW_LAYOUT] and after[1] == before[1]
            and by_spec == [(0, 3)]), (
        f"layout {before[0]} -> {after[0]} (expected ['{EARLIER_LAYOUT}'] -> ['{NEW_LAYOUT}']); "
        f"snapshot unchanged: {after[1] == before[1]}; rows by layout {by_spec} (expected [(0, 3)]: nothing rewritten)")


def step_layout_month(spark, state):
    start, end = [F.lit(moment).cast("timestamp") for moment in JANUARY]
    january = spark.createDataFrame(JANUARY_ROWS, LINES)
    january.writeTo(LAYOUT_TABLE).overwrite((F.col("order_ts") >= start) & (F.col("order_ts") < end))
    rows = sorted((r["order_id"], r["line_no"]) for r in spark.table(LAYOUT_TABLE).collect())
    by_spec = records_by_spec(spark, LAYOUT_TABLE)
    return rows == [("O1", 9), ("O2", 1)] and by_spec == [(0, 1), (1, 1)], (
        f"rows after replacing January 2025: {rows} (expected O1/9 and O2/1, each once); "
        f"rows by layout {by_spec} (expected [(0, 1), (1, 1)]: February still by month, January's new row by day)")


def step_tag(spark, state):
    tbl.create_tag(spark, SMOKE.order_lines, SMOKE_TAG, state["before"])
    tbl.create_tag(spark, SMOKE.order_lines, SMOKE_TAG, state["before"])  # again: must change nothing
    tagged, max_age = tbl.tag_snapshot(spark, SMOKE.order_lines, SMOKE_TAG)
    then = spark.sql(f"SELECT discount_ghs FROM {SMOKE.order_lines} VERSION AS OF '{SMOKE_TAG}' "
                     f"WHERE order_id = 'O1' AND line_no = 1").first()["discount_ghs"]
    rows_then = sum(row["records"] for row in tbl.files_by_spec(spark, SMOKE.order_lines, as_of=SMOKE_TAG))
    return tagged == state["before"] and max_age is None and then == Decimal("1.00") and rows_then == 3, (
        f"tag on {tagged} (expected {state['before']}); max age {max_age} (expected None: kept forever); "
        f"O1/1 discount at the tag {then} (expected 1.00); rows in the tag's files {rows_then} (expected 3)")


def step_reason_in_place(spark, state):
    tbl.replace_table(spark, spark.createDataFrame(LINE_ROWS, LINES).drop(corrections.REASON), REASON_TABLE,
                      tbl.PARTITIONS["order_lines"])
    before = tbl.current_snapshot_id(spark, REASON_TABLE)
    tbl.add_column(spark, REASON_TABLE, corrections.REASON, "STRING", corrections.REASON_COMMENT)
    same = tbl.current_snapshot_id(spark, REASON_TABLE) == before
    nulls = spark.table(REASON_TABLE).filter(F.col(corrections.REASON).isNull()).count()
    fix = spark.createDataFrame([("O1", 1, Decimal("0.50"), "smoke reason")], APPLICABLE)
    corrections.apply(spark, fix, REASON_TABLE)
    summary = tbl.snapshot_summary(spark, REASON_TABLE, tbl.current_snapshot_id(spark, REASON_TABLE))
    rows = {(r["order_id"], r["line_no"]): (r["discount_ghs"], r[corrections.REASON])
            for r in spark.table(REASON_TABLE).collect()}
    expected = {("O1", 1): (Decimal("0.50"), "smoke reason"), ("O1", 2): (Decimal("2.00"), None),
                ("O2", 1): (Decimal("3.00"), None)}
    changed = summary.get("changed-partition-count")
    return same and nulls == 3 and rows == expected and changed == "1", (
        f"snapshot unchanged by the column: {same}; rows NULL after adding it: {nulls} (expected 3); "
        f"after the MERGE {rows == expected} (O1/1 0.50 'smoke reason', others None); "
        f"partitions changed by the MERGE: {changed} (expected 1)")


def rows_at(spark, table, as_of=None):
    """The table's rows (sorted, read from the data files): a real read, not a count from metadata.

    as_of is a tag or branch name to read the table as it was there; None (the default) reads the
    current snapshot.
    """
    at = f" VERSION AS OF '{as_of}'" if as_of else ""
    return sorted(tuple(r) for r in spark.sql(f"SELECT order_id, line_no, discount_ghs FROM {table}{at}").collect())


def step_leftovers(spark, state):
    tbl.replace_table(spark, spark.createDataFrame(LINE_ROWS, LINES), MAINT_TABLE, tbl.PARTITIONS["order_lines"])
    tbl.create_tag(spark, MAINT_TABLE, KEPT_TAG, tbl.current_snapshot_id(spark, MAINT_TABLE))
    spark.createDataFrame(JANUARY_ROWS, LINES).writeTo(MAINT_TABLE).append()
    kept_back = tbl.current_snapshot_id(spark, MAINT_TABLE)
    spark.createDataFrame([("O3", 1, datetime(2025, 2, 11, 9, 0), Decimal("4.00"), None)], LINES) \
        .writeTo(MAINT_TABLE).append()
    spark.sql(f"CALL {tbl.CATALOG}.system.set_current_snapshot('{tbl.inside_catalog(MAINT_TABLE)}', {kept_back})")
    spark.sql(f"ALTER TABLE {MAINT_TABLE} SET TBLPROPERTIES ('write.delete.mode' = 'merge-on-read')")
    spark.sql(f"DELETE FROM {MAINT_TABLE} WHERE order_id = 'O1' AND line_no = 2")
    delete_files = spark.sql(f"SELECT count(*) AS n FROM {MAINT_TABLE}.all_files WHERE content != 0").first()["n"]
    snapshots = spark.sql(f"SELECT count(*) AS n FROM {MAINT_TABLE}.snapshots").first()["n"]
    data = sorted((tbl.table_folder(spark, MAINT_TABLE) / "data").rglob("*.parquet"))
    copies = []
    for n, path in enumerate(data[:LEFTOVER_COPIES]):
        copy = path.with_name(f"leftover-smoke-{n}.parquet")
        shutil.copy2(path, copy)
        copies.append(str(copy))
    try:
        return check_leftovers(spark, copies=copies, delete_files=delete_files, snapshots=snapshots)
    finally:
        for copy in copies:  # a failed check must not leave copies behind in the smoke namespace
            Path(copy).unlink(missing_ok=True)


def check_leftovers(spark, *, copies, delete_files, snapshots):
    """Step 11's checks, on the copies made: listed exactly, a changed list refused, references intact after deleting.

    copies: paths of the unreferenced data-file copies made; delete_files: delete files in the table's
    all-snapshots file list; snapshots: the table's snapshot count before any clean-up.
    """
    found = [path for path, _, _ in maintenance.leftovers(spark, MAINT_TABLE)]
    in_use = maintenance.referenced(spark, MAINT_TABLE)
    refused, _ = maintenance.saved_list_matches("\n".join(maintenance.list_lines([(copies[0], 1, 0)])), found)
    saved = "\n".join(maintenance.list_lines(maintenance.leftovers(spark, MAINT_TABLE)))
    accepted, _ = maintenance.saved_list_matches(saved, found)
    before = {ref: rows_at(spark, MAINT_TABLE, as_of=ref) for ref in (None, KEPT_TAG)}
    deleted = maintenance.delete_files(found) if accepted and sorted(found) == sorted(copies) else 0
    after = {ref: rows_at(spark, MAINT_TABLE, as_of=ref) for ref in (None, KEPT_TAG)}
    missing = maintenance.missing_referenced(spark, MAINT_TABLE)
    ok = (delete_files > 0 and snapshots == MAINT_SNAPSHOTS and sorted(found) == sorted(copies)
          and not set(found) & in_use
          and all("/data/" in path for path in found) and not refused and accepted and deleted == LEFTOVER_COPIES
          and not missing and after == before and not maintenance.leftovers(spark, MAINT_TABLE))
    return ok, (f"{snapshots} snapshots (one set back), {delete_files} delete file(s) in the all-snapshots list; "
                f"leftovers found {len(found)} = the {len(copies)} copies made: {sorted(found) == sorted(copies)}; "
                f"a changed list refused: {not refused}; deleted {deleted}; referenced files missing after: "
                f"{len(missing)}; rows now and at tag {KEPT_TAG} unchanged: {after == before}")


def current_commit_time(spark, table):
    """When the table's current snapshot was committed, as timestamp text in the Spark session's time zone.

    Formatted by Spark itself, so a TIMESTAMP literal made from it means the same moment.
    """
    return spark.sql(f"SELECT date_format(committed_at, 'yyyy-MM-dd HH:mm:ss.SSS') AS t FROM {table}.snapshots "
                     f"WHERE snapshot_id = {tbl.current_snapshot_id(spark, table)}").first()["t"]


def step_routine_maintenance(spark, state):
    before = maintenance.measure(spark, MAINT_TABLE)
    compacted = maintenance.compact(spark, MAINT_TABLE)
    # Every time below is the compaction's own commit time, not the clock, so a slow run behaves the same.
    compacted_at = current_commit_time(spark, MAINT_TABLE)
    maintenance.expire(spark, MAINT_TABLE, compacted_at, 1)
    after = maintenance.measure(spark, MAINT_TABLE)
    tagged_files = [maintenance.local_path(r["file_path"]) for r in
                    spark.sql(f"SELECT file_path FROM {MAINT_TABLE}.files VERSION AS OF '{KEPT_TAG}'").collect()]
    tag_on_disk = all(Path(path).exists() for path in tagged_files)
    tag_rows = len(rows_at(spark, MAINT_TABLE, as_of=KEPT_TAG))
    dry = maintenance.orphans(spark, MAINT_TABLE, dry_run=True)
    in_use = maintenance.referenced(spark, MAINT_TABLE)
    try:
        maintenance.orphans(spark, MAINT_TABLE, dry_run=True, older_than=compacted_at)
        refusal = "NOT refused"
    except IllegalArgumentException as error:
        refusal = " ".join(str(error).split())
    rewritten = compacted.get("rewritten_data_files_count", 0)
    ok = (rewritten == MAINT_REWRITTEN and after["snapshots"] < before["snapshots"] and KEPT_TAG in after["tags"]
          and tag_on_disk and tag_rows == 3 and not set(dry) & in_use and refusal.startswith(ORPHAN_REFUSAL)
          and not maintenance.missing_referenced(spark, MAINT_TABLE))
    return ok, (f"compaction rewrote {rewritten} file(s); snapshots {before['snapshots']} -> {after['snapshots']}; "
                f"tag {KEPT_TAG} kept: {KEPT_TAG in after['tags']}, its {len(tagged_files)} file(s) on disk: "
                f"{tag_on_disk}, rows at the tag {tag_rows} (expected 3); orphan dry run {len(dry)} file(s), none "
                f"referenced: {not set(dry) & in_use}; age under 24 h: {refusal[:160]}")


def step_cleanup(spark, state):
    clean_up(spark)
    namespaces = sorted(r[0] for r in spark.sql(f"SHOW NAMESPACES IN {tbl.CATALOG}").collect())
    folder = warehouse_folder(spark)
    gone = NAMESPACE.split(".", 1)[1] not in namespaces and not folder.exists()
    return gone, f"namespaces left in {tbl.CATALOG}: {', '.join(namespaces) or 'none'}; {folder} exists: {folder.exists()}"


def step_untouched(spark, state):
    after = fingerprint(spark)
    changed = [table for table in after if after[table] != state["watched"][table]]
    present = sum(mark != "absent" for mark in after.values())
    return not changed, f"{present} of {len(after)} dev and history tables present; changed: {', '.join(changed) or 'none'}"
