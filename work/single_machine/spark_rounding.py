"""Baselines and lifts rounded exactly as the Spark pipeline rounds them (DR-35), in plain Python.

Used on the per-window promotion totals only (at most 370 rows), never on
events or order lines. Spark rounds a double half up on its shortest decimal
form, and divides decimals in fixed steps; matching those steps means equal
data gives equal text in the figure comparison.
"""
from decimal import ROUND_HALF_UP, Decimal, localcontext

CENT = Decimal("0.01")


def spark_round(value, places):
    """Spark's round() on a double: half up, on the shortest decimal form of the number."""
    return float(Decimal(repr(value)).quantize(Decimal(1).scaleb(-places), ROUND_HALF_UP))


def decimal_mean(values):
    """Spark's avg() of decimal(18,2) rounded to 2 places: the steps Spark's decimal division takes."""
    with localcontext() as context:
        context.prec = 60
        exact = sum(values, Decimal(0)) / len(values)
        return (exact.quantize(Decimal(1).scaleb(-12), ROUND_HALF_UP)
                .quantize(Decimal(1).scaleb(-6), ROUND_HALF_UP).quantize(CENT, ROUND_HALF_UP))


def decimal_lift(actual, baseline):
    """Spark's (actual - baseline) / baseline x 100 on decimals, rounded to 0.1, as a double."""
    with localcontext() as context:
        context.prec = 60
        ratio = ((actual - baseline) / baseline).quantize(Decimal(1).scaleb(-19), ROUND_HALF_UP)
        return float((ratio * 100).quantize(Decimal("0.1"), ROUND_HALF_UP))
