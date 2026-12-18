"""Prove the raw-file contract check stops a changed export (drill 2), without touching the raw exports.

Drill 2 drops a new export with one column changed beside the history. The
pipeline must stop loudly, never read it with nulls in the changed column or
skip it without a word. The rules forbid adding a file to the generator's
folders, so this check works on copies of one real export in a temporary
folder outside them:

  1. an unchanged copy: the contract check must accept it (the control);
  2. a copy with one column renamed, 3. one with a column dropped, and
     4. one with a column's type changed: the contract check must stop each;
  5. a CSV file dropped beside an unchanged copy, and 6. an unchanged copy in
     a folder with an unexpected name: the check must stop each too, judging
     the files found on disk, not what Spark manages to read;
  7. what the guard prevents: Spark reading the renamed copy directly with the
     explicit schema returns a column of nulls and no error.
Then Finance's correction list (DR-37: the reason column must never be read
as NULL by mistake), on copies in the same temporary folder:
  8. an unchanged copy reads as before (the control);
  9. a copy with the reason column renamed, and 10. one without the reason
     column: reading it the pipeline's way (raw.read_corrections, then
     raw.strict) must stop.

Every stop of the contract check must name the offending file, and cases 2
to 4 must also name the changed column. The raw files are only read: their
SHA-256 is compared before and after. The temporary folder is removed at the
end, even after a failure, and checked gone. Each case runs on its own: one
that crashes is reported as ERROR and the others still run.

Run:
    docker compose exec spark spark-submit /home/jovyan/work/checks/check_contract_guard.py
Output is also saved to work/reports/check_contract_guard_lab.txt.
"""
import csv
import hashlib
import shutil
import sys
import tempfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import functions as F

from kloudkart import config, contracts, corrections, raw
from kloudkart.checklist import Checklist
from kloudkart.reports import Report
from kloudkart.session import get_spark

RENAMED_FROM, RENAMED_TO = "customer_id", "customer_ref"
DROPPED = "discount_ghs"
RETYPED = "quantity"
UNEXPECTED_FOLDER = "new_export"
FINANCE_COLUMN, FINANCE_RENAMED_TO = "reason", "why"


def sha256(path):
    """The file's SHA-256, read in blocks."""
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def first_order_export():
    """The first order export file of the full history (read only)."""
    files = sorted((config.dataset_root("history") / config.ORDERS_DIR).rglob("*.parquet"))
    if not files:
        raise FileNotFoundError("No order export files found in the history copy.")
    return files[0]


def changed_columns(table):
    """{case name: table} for the unchanged copy and the three copies with a changed column."""
    names = table.column_names
    retyped_at = names.index(RETYPED)
    return {
        "unchanged": table,
        "renamed": table.rename_columns([RENAMED_TO if n == RENAMED_FROM else n for n in names]),
        "dropped": table.drop_columns([DROPPED]),
        "retyped": table.set_column(retyped_at, RETYPED, table.column(RETYPED).cast(pa.float64())),
    }


def write_case(scratch, case, table, folder_name):
    """Write a table as orders/<folder_name>/part-0.parquet under its own case folder; return (source folder, file)."""
    folder = scratch / case / config.ORDERS_DIR / folder_name
    folder.mkdir(parents=True)
    path = folder / "part-0.parquet"
    pq.write_table(table, path)
    return folder.parent, path


def prepare_cases(scratch, source):
    """Write every case's files into the temporary folder; return {case: (source folder, offending file)}."""
    table = pq.ParquetFile(source).read()
    day_folder = source.parent.name
    cases = {case: write_case(scratch, case, data, day_folder) for case, data in changed_columns(table).items()}
    stray_base, _ = write_case(scratch, "stray_csv", table, day_folder)
    stray_csv = stray_base / day_folder / "orders_extra.csv"
    stray_csv.write_text("order_id,line_no\nKK-1,1\n", encoding="utf-8")
    cases["stray_csv"] = (stray_base, stray_csv)
    cases["misplaced"] = write_case(scratch, "misplaced", table, UNEXPECTED_FOLDER)
    return cases


def finance_file():
    """Finance's correction list of the full history (read only)."""
    return config.dataset_root("history") / config.CORRECTIONS_FILE


def prepare_finance_cases(scratch, source):
    """Copies of Finance's list, unchanged, with the reason column renamed, and without it: {case: dataset root}."""
    with open(source, newline="", encoding="utf-8") as handle:
        rows = list(csv.reader(handle))
    header, at = rows[0], rows[0].index(FINANCE_COLUMN)
    versions = {
        "finance_unchanged": rows,
        "finance_renamed": [[FINANCE_RENAMED_TO if i == at else name for i, name in enumerate(header)]] + rows[1:],
        "finance_dropped": [row[:at] + row[at + 1:] for row in rows],
    }
    roots = {}
    for case, content in versions.items():
        path = scratch / case / config.CORRECTIONS_FILE
        path.parent.mkdir(parents=True)
        with open(path, "w", newline="", encoding="utf-8") as handle:
            csv.writer(handle, lineterminator="\n").writerows(content)
        roots[case] = scratch / case
    return roots


def read_finance(spark, root):
    """Finance's list read the pipeline's way; returns the row count."""
    return raw.strict(raw.read_corrections(spark, root), corrections.SOURCE_FILE).count()


def expect_finance_read(spark, root):
    rows = read_finance(spark, root)
    return rows > 0, f"read {rows:,} rows"


def expect_finance_stopped(spark, root):
    """Reading the changed list must raise; it must not return rows with a NULL reason."""
    try:
        rows = read_finance(spark, root)
    except Exception as error:
        return True, "stopped: " + " ".join(str(error).split())[:300]
    return False, f"NOT stopped: {rows:,} rows read"


def expect_accepted(base):
    """The contract check accepts the unchanged copy as exactly one known version: (passed, detail, version)."""
    groups = contracts.classify(base, raw.ORDER_SHAPES)
    matched = {name: len(group["files"]) for name, group in groups.items() if group["files"]}
    return sum(matched.values()) == 1, f"accepted as {matched}", next(iter(matched), None)


def expect_stopped(base, path, names=None):
    """The contract check stops, and its message names the offending file (and, if given, the changed column).

    names is text the first problem line must contain, such as "missing customer_id";
    the detail is that line in full, so the report shows the exact message.
    """
    try:
        contracts.classify(base, raw.ORDER_SHAPES)
    except contracts.ContractError as error:
        first_problem = str(error).split("\n  ")[1] if "\n  " in str(error) else str(error)
        return str(path) in str(error) and (names is None or names in first_problem), f"stopped: {first_problem}"
    return False, "NOT stopped: the file was accepted"


def unguarded_read(spark, base, path, shape):
    """Spark alone, given the explicit schema, reads the renamed copy without complaint."""
    frame = raw.read_files(spark, base, raw.ORDER_SHAPES[shape], [str(path)])
    counts = frame.agg(F.count(F.lit(1)).alias("rows"),
                       F.sum(F.col(RENAMED_FROM).isNull().cast("long")).alias("nulls")).first()
    silent = counts["rows"] > 0 and counts["nulls"] == counts["rows"]
    return silent, (f"read {counts['rows']:,} rows with no error; {RENAMED_FROM} is null in "
                    f"{counts['nulls']:,} of them")


def main():
    spark = get_spark("check_contract_guard")
    source, finance = first_order_export(), finance_file()
    fingerprints_before = {path: sha256(path) for path in (source, finance)}
    scratch = Path(tempfile.mkdtemp(prefix="kk_contract_guard_"))
    with Report("check_contract_guard", "lab", spark.version) as report:
        report.line(f"Sources (read only): {source}; {finance}")
        report.line(f"Temporary folder: {scratch}\n")
        checks = Checklist(report)
        try:
            cases = {}
            if checks.run("0. copies written to the temporary folder",
                          lambda: (bool(cases.update(prepare_cases(scratch, source)) or cases),
                                   f"{len(cases)} case folders")):
                version = {}

                def accepted():
                    passed, detail, version["shape"] = expect_accepted(cases["unchanged"][0])
                    return passed, detail
                checks.run("1. unchanged copy accepted (control)", accepted)
                checks.run(f"2. renamed column ({RENAMED_FROM} -> {RENAMED_TO}) stops the read",
                           lambda: expect_stopped(*cases["renamed"], f"missing {RENAMED_FROM}"))
                checks.run(f"3. dropped column ({DROPPED}) stops the read",
                           lambda: expect_stopped(*cases["dropped"], f"missing {DROPPED}"))
                checks.run(f"4. changed type ({RETYPED}: whole numbers -> decimals) stops the read",
                           lambda: expect_stopped(*cases["retyped"], f"{RETYPED} expected"))
                checks.run("5. a CSV dropped beside the exports stops the read",
                           lambda: expect_stopped(*cases["stray_csv"]))
                checks.run(f"6. a Parquet file in an unexpected folder ({UNEXPECTED_FOLDER}/) stops the read",
                           lambda: expect_stopped(*cases["misplaced"]))
                checks.run("7. without the guard, Spark fills the renamed column with nulls silently",
                           lambda: unguarded_read(spark, *cases["renamed"], version.get("shape")))
            roots = {}
            if checks.run("8. Finance's list: unchanged copy reads as before (control)",
                          lambda: (roots.update(prepare_finance_cases(scratch, finance))
                                   or expect_finance_read(spark, roots["finance_unchanged"]))):
                checks.run(f"9. Finance's list with {FINANCE_COLUMN} renamed ({FINANCE_RENAMED_TO}) stops the read",
                           lambda: expect_finance_stopped(spark, roots["finance_renamed"]))
                checks.run(f"10. Finance's list without {FINANCE_COLUMN} stops the read",
                           lambda: expect_finance_stopped(spark, roots["finance_dropped"]))
        finally:
            shutil.rmtree(scratch, ignore_errors=True)
            checks.run("11. temporary folder removed", lambda: (not scratch.exists(), f"{scratch} exists: {scratch.exists()}"))
            checks.run("12. raw files unchanged (SHA-256 before = after)", lambda: (
                all(sha256(path) == digest for path, digest in fingerprints_before.items()),
                "; ".join(f"{path.name} {sha256(path)[:16]}…" for path in fingerprints_before)))
        checks.summary()
    spark.stop()
    sys.exit(checks.exit_code)


if __name__ == "__main__":
    main()
