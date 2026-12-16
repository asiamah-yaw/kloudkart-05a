"""Times and months, defined once.

Every time in this project is UTC (DR-14). Times are written and compared as
text in one fixed format, inside Spark (whose session time zone is UTC), so no
local time zone can creep in through Python's datetime conversions.
"""
from datetime import datetime, timedelta

from pyspark.sql import functions as F

PYTHON_FORMAT = "%Y-%m-%d %H:%M:%S"        # how Python reads and writes a time here
SPARK_TEXT = "yyyy-MM-dd HH:mm:ss.SSSSSS"  # how Spark writes a time to compare it as text


def parse(text):
    """A time written as 'YYYY-MM-DD HH:MM:SS' (anything after the seconds ignored) as a datetime."""
    return datetime.strptime(text[:19], PYTHON_FORMAT)


def month_bounds(month):
    """(first moment of the month, first moment of the next month) for 'YYYY-MM'; a clear error otherwise."""
    try:
        start = datetime.strptime(f"{month}-01", "%Y-%m-%d")
    except ValueError:
        raise ValueError(f"Month '{month}' is not in the form YYYY-MM, for example 2026-02.") from None
    return start, (start + timedelta(days=32)).replace(day=1)


def literal(moment):
    """A Python datetime as a Spark timestamp, read as UTC."""
    return F.lit(moment.strftime(PYTHON_FORMAT)).cast("timestamp")


def in_range(column, start, end):
    """The column (a name or a Column) is from start to before end."""
    value = F.col(column) if isinstance(column, str) else column
    return (value >= literal(start)) & (value < literal(end))
