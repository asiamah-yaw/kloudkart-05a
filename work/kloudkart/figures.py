"""Figures two engines must agree on, written and compared in one plain format (measurement M2).

The Spark pipeline's figures (jobs/export_reference_figures.py) and the DuckDB
rebuild's (jobs/duckdb_rebuild.py) are both written as rows of section, key,
measure and value, with every value turned into text by text() below. A
comparison is then text against text, so two engines can never seem to agree,
or disagree, because of how a number was printed. Every line ends with "\\n"
on every machine, so two files with the same figures have the same
fingerprint (SHA-256), whatever the operating system or Git does with line
endings.

Standard library only, so it runs in both the spark and the pandas containers.
"""
import csv
from decimal import Decimal

COLUMNS = ["section", "key", "measure", "value"]


def text(value):
    """One value as text: whole numbers plain, money with 2 decimals, other decimals as Python prints them."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, Decimal):
        return f"{value:.2f}"
    if isinstance(value, float):
        return repr(value)
    if isinstance(value, (list, tuple)):
        return ",".join(text(item) for item in value)
    return str(value)


def write(path, rows):
    """Write (section, key, measure, value) rows, sorted, with every value as text(); return how many."""
    lines = sorted((section, key, measure, text(value)) for section, key, measure, value in rows)
    with open(path, "w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle, lineterminator="\n")  # the same bytes on every machine, so fingerprints compare
        writer.writerow(COLUMNS)
        writer.writerows(lines)
    return len(lines)


def read(path):
    """{(section, key, measure): value text} from a file written by write()."""
    with open(path, newline="", encoding="utf-8") as handle:
        return {(row["section"], row["key"], row["measure"]): row["value"] for row in csv.DictReader(handle)}


def compare(expected, actual):
    """(how many figures match, [(section, key, measure, expected, actual)] for every one that does not).

    A figure present on one side only counts as a difference, with "missing"
    for the side that lacks it.
    """
    differences = []
    for figure in sorted(set(expected) | set(actual)):
        wanted, got = expected.get(figure, "missing"), actual.get(figure, "missing")
        if wanted != got:
            differences.append((*figure, wanted, got))
    return len(set(expected) | set(actual)) - len(differences), differences
