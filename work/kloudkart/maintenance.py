"""Table maintenance for the Iceberg tables, defined once (deliverable 2d; DR-34, DR-38).

Routine maintenance uses Iceberg's own procedures, which know which files the
table still needs:
  - compact(): rewrite_data_files (bin-pack), only where a partition holds two
    or more files;
  - expire(): expire_snapshots, keeping snapshots newer than a date and always
    the last N; a snapshot named by a tag is never removed (Iceberg's rule);
  - orphans(): remove_orphan_files at Iceberg's default age (3 days), with a
    dry run first. Iceberg refuses an age under 24 hours (DR-34).

A job stopped part way leaves data files that no snapshot references, minutes
old, so Iceberg's own clean-up will not touch them yet. leftovers() finds them
for drill 1 (DR-38): every data file under the table's data folder that no
snapshot of the table references, judged against the metadata table that lists
the files of every snapshot (all_files: data and delete files, of every
snapshot still in the table's metadata, tagged or not, current or set back).
Only data files are considered: nothing in the metadata folder is ever touched.
They are deleted only by delete_listed(), behind a saved list, a recomputed
checksum and maintain_tables.py's --confirm flag.

measure() and missing_referenced() give the before-and-after evidence: files,
bytes, snapshots, tags, delete files; and whether any file that a snapshot or
tag references is missing from disk (after any deletion it must be none).

run_routine(), list_to_report() and delete_listed() are the three procedures
jobs/maintain_tables.py runs; they write their evidence to its report.
"""
import hashlib
import os
import re
import statistics
from datetime import datetime, timezone

from kloudkart import tables as tbl

DATA_SUFFIX = ".parquet"  # every data file the pipeline writes
MIB = 2 ** 20
COMPACT_MIN_FILES = 2  # compaction rewrites a partition only when it holds at least this many files


def local_path(path):
    """A file path as Iceberg records it ('file:/...' or 'file:///...') as a local path."""
    for prefix in ("file://", "file:"):
        if path.startswith(prefix):
            return path[len(prefix):]
    return path


def disk_bytes(spark, table):
    """Bytes of every file in the table's folder on disk (data and metadata, referenced or not)."""
    folder = tbl.table_folder(spark, table)
    return sum(path.stat().st_size for path in folder.rglob("*") if path.is_file()) if folder.exists() else 0


def measure(spark, table):
    """{data_files, delete_files, bytes, smallest, median, largest, snapshots, tags, on_disk} of the table now."""
    files = spark.sql(f"SELECT content, file_size_in_bytes FROM {table}.files").collect()
    data = [row["file_size_in_bytes"] for row in files if row["content"] == 0]
    tags = sorted(row["name"] for row in spark.sql(f"SELECT name FROM {table}.refs WHERE type = 'TAG'").collect())
    return {
        "data_files": len(data),
        "delete_files": sum(1 for row in files if row["content"] != 0),
        "bytes": sum(row["file_size_in_bytes"] for row in files),
        "smallest": min(data) if data else 0,
        "median": int(statistics.median(data)) if data else 0,
        "largest": max(data) if data else 0,
        "snapshots": spark.sql(f"SELECT count(*) AS n FROM {table}.snapshots").first()["n"],
        "tags": tags,
        "on_disk": disk_bytes(spark, table),
    }


def write_modes(spark, table):
    """{property: value} of the table's row-level write modes; 'not set' means Iceberg's default (copy-on-write)."""
    properties = {row["key"]: row["value"] for row in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
    return {key: properties.get(key, "not set") for key in ("write.merge.mode", "write.update.mode", "write.delete.mode")}


def referenced(spark, table):
    """Local paths of every file any snapshot of the table references (data and delete files, all snapshots)."""
    return {local_path(row["file_path"]) for row in spark.sql(f"SELECT file_path FROM {table}.all_files").collect()}


def leftovers(spark, table):
    """[(path, bytes, modified time)] of the data files under the table's data folder that no snapshot references."""
    in_use = referenced(spark, table)
    folder = tbl.table_folder(spark, table) / "data"
    found = []
    for path in sorted(folder.rglob(f"*{DATA_SUFFIX}")) if folder.exists() else []:
        if str(path) not in in_use:
            stat = path.stat()
            found.append((str(path), stat.st_size, stat.st_mtime))
    return found


def digest(paths):
    """SHA-256 of a list of paths, one per line, sorted: the same list always gives the same digest."""
    return hashlib.sha256("\n".join(sorted(paths)).encode("utf-8")).hexdigest()


LISTED = re.compile(r"files listed: (\d+)")
DIGEST = re.compile(r"list digest \(SHA-256\): ([0-9a-f]{64})")


def list_lines(found):
    """The saved list of leftovers (DR-38): the count, the digest, then one line per file."""
    paths = [path for path, _, _ in found]
    lines = [f"files listed: {len(paths)}", f"list digest (SHA-256): {digest(paths)}",
             f"bytes listed: {sum(size for _, size, _ in found):,}", ""]
    for path, size, modified in found:
        when = datetime.fromtimestamp(modified, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        lines.append(f"  {path}  {size:,} bytes  modified {when} UTC")
    return lines


def saved_list_matches(saved_text, paths):
    """(matches, detail): whether the leftovers found now are exactly the saved list (same count and digest)."""
    listed, saved = LISTED.search(saved_text), DIGEST.search(saved_text)
    if not listed or not saved:
        return False, "the saved list has no file count or digest"
    now = digest(paths)
    matches = len(paths) == int(listed.group(1)) and now == saved.group(1)
    return matches, (f"saved list {listed.group(1)} files, SHA-256 {saved.group(1)}; "
                     f"now {len(paths)} files, SHA-256 {now}")


def delete_files(paths):
    """Delete the given files; return how many were deleted."""
    for path in paths:
        os.remove(path)
    return len(paths)


def missing_referenced(spark, table):
    """Files a snapshot or tag of the table references that are not on disk (must always be none)."""
    return sorted(path for path in referenced(spark, table) if not os.path.exists(path))


def rows_per_ref(spark, table):
    """{ref name: rows} for the table's current state and every branch and tag (information: counts may come from metadata)."""
    counts = {"current": spark.table(table).count()}
    for row in spark.sql(f"SELECT name FROM {table}.refs ORDER BY name").collect():
        counts[row["name"]] = spark.sql(f"SELECT count(*) AS n FROM {table} VERSION AS OF '{row['name']}'").first()["n"]
    return counts


def compact(spark, table):
    """Bin-pack compaction where a partition holds COMPACT_MIN_FILES or more files; returns Iceberg's counts."""
    row = spark.sql(f"CALL {tbl.CATALOG}.system.rewrite_data_files(table => '{tbl.inside_catalog(table)}', "
                    f"options => map('min-input-files', '{COMPACT_MIN_FILES}'))").first()
    return row.asDict() if row else {}


def expire(spark, table, older_than, retain_last):
    """Expire snapshots older than older_than (UTC text), always keeping the last retain_last; returns Iceberg's counts."""
    row = spark.sql(f"CALL {tbl.CATALOG}.system.expire_snapshots(table => '{tbl.inside_catalog(table)}', "
                    f"older_than => TIMESTAMP '{older_than}', retain_last => {retain_last})").first()
    return row.asDict() if row else {}


def orphans(spark, table, dry_run, older_than=None):
    """Iceberg's own orphan clean-up (default age 3 days); returns the file paths it found (or removed)."""
    age = f", older_than => TIMESTAMP '{older_than}'" if older_than else ""
    rows = spark.sql(f"CALL {tbl.CATALOG}.system.remove_orphan_files(table => '{tbl.inside_catalog(table)}', "
                     f"dry_run => {'true' if dry_run else 'false'}{age})").collect()
    return sorted(local_path(row["orphan_file_location"]) for row in rows)


def show(report, when, m):
    """One line of a table's measures (see measure)."""
    report.line(f"  {when}: {m['data_files']:,} data files, {m['delete_files']:,} delete files, "
                f"{m['bytes'] / MIB:,.1f} MiB (files {m['smallest'] / MIB:,.2f} / {m['median'] / MIB:,.2f} / "
                f"{m['largest'] / MIB:,.2f} MiB smallest / median / largest), {m['snapshots']:,} snapshots, "
                f"tags {m['tags'] or 'none'}; table folder on disk {m['on_disk'] / MIB:,.1f} MiB")


def protect_corrections(spark, report, checks, tables):
    """Tag the order_lines snapshot before the last rebuild's corrections, found from the run log, if not tagged yet (DR-31)."""
    _, before = tbl.corrections_snapshots(spark, tables)
    if before is None:
        report.line("  no successful full rebuild in the run log: no before-corrections snapshot to protect")
        return
    name = tbl.before_corrections_tag(before)
    existed = tbl.tag_snapshot(spark, tables.order_lines, name)[0] is not None
    tbl.create_tag(spark, tables.order_lines, name, before)
    tagged, max_age = tbl.tag_snapshot(spark, tables.order_lines, name)
    report.line(f"  before-corrections snapshot {before} (from the run log): tag {name} "
                f"{'already there' if existed else 'created'}, kept {'forever' if max_age is None else f'{max_age} ms'}")
    checks.result(tagged == before and max_age is None,
                  f"{tables.order_lines}: before-corrections snapshot tagged, kept forever")


def run_routine(spark, report, checks, table, older_than, retain_last, tables=None):
    """Routine maintenance of one table: measure, (order_lines: protect), compact, expire, orphans, measure, check."""
    report.line(f"\n== {table}")
    before = measure(spark, table)
    show(report, "before", before)
    report.line(f"  write modes: {write_modes(spark, table)}")
    if tables is not None and table == tables.order_lines:
        protect_corrections(spark, report, checks, tables)
    report.line(f"  compaction: {compact(spark, table)}")
    report.line(f"  snapshot expiry: {expire(spark, table, older_than, retain_last)}")
    in_use = referenced(spark, table)
    would = orphans(spark, table, dry_run=True)
    report.line(f"  orphans, dry run (Iceberg, default age): {len(would)} file(s)")
    for path in would:
        report.line(f"    {path}")
    checks.result(not set(would) & in_use, f"{table}: the orphan dry run lists no file a snapshot references")
    report.line(f"  orphans removed: {len(orphans(spark, table, dry_run=False))} file(s)")
    after = measure(spark, table)
    show(report, "after", after)
    missing = missing_referenced(spark, table)
    checks.result(not missing, f"{table}: every file a snapshot or tag references is on disk ({len(missing)} missing)")
    checks.result(set(before["tags"]) <= set(after["tags"]), f"{table}: every tag kept ({len(after['tags'])} tags)")


def list_to_report(spark, report, table):
    """Drill 1, step 1 (DR-38): write the table's leftovers to the report as the saved list; delete nothing."""
    report.line(f"Leftover data files of {table}: files no snapshot references (nothing deleted)\n")
    for line in list_lines(leftovers(spark, table)):
        report.line(line)
    report.line("\nTo delete exactly these files: the same command with --confirm.")


def delete_listed(spark, report, checks, table, saved_path):
    """Drill 1, step 2 (DR-38): delete the leftovers only if they are exactly the saved list, then prove nothing in use went."""
    if not saved_path.exists():
        checks.result(False, f"no saved list {saved_path}: run with --leftovers first")
        return
    paths = [path for path, _, _ in leftovers(spark, table)]
    matches, detail = saved_list_matches(saved_path.read_text(encoding="utf-8"), paths)
    report.line(f"Leftover data files of {table}, deleted against the saved list {saved_path.name}\n")
    report.line(f"  {detail}")
    if not checks.result(matches, "the list now equals the saved list"):
        report.line("  REFUSED: the files changed since the list was saved. Nothing deleted; list them again.")
        return
    before, rows_before = measure(spark, table), rows_per_ref(spark, table)
    show(report, "before", before)
    deleted = delete_files(paths)
    after, rows_after = measure(spark, table), rows_per_ref(spark, table)
    show(report, "after", after)
    report.line(f"  files: {before['data_files']:,} referenced before, {len(paths):,} listed, {deleted:,} deleted, "
                f"{after['data_files']:,} referenced after; leftovers left: {len(leftovers(spark, table))}")
    report.line(f"  rows per reference before: {rows_before}")
    report.line(f"  rows per reference after:  {rows_after}")
    missing = missing_referenced(spark, table)
    checks.result(not missing, f"every file a snapshot or tag references is on disk ({len(missing)} missing)")
    checks.result(rows_after == rows_before, "every reference reads the same rows as before")
    if missing or rows_after != rows_before:
        report.line("  STOP AND ESCALATE: a referenced file is missing or a reference changed. Do not retry.")
