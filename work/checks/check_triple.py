"""Prove the triple-volume run gives the history's figures at three times the volume, figure by figure (Step 5).

Compares work/reports/figures_spark_history.csv with figures_spark_triple.csv
(both written by jobs/export_reference_figures.py), every figure against a
rule taken from how the figure is computed, because exact copies of the
history must give:
  - unchanged: lifts, conversion (views to purchases), the comparison windows
    used, and the reference tables' rows (products and promotions are not
    copied three times);
  - exactly 3 times: every count, revenue, discount and reconciliation bucket
    (raw, curated and every rejected reason);
  - within rounding only where the figure is rounded after the division:
    lifts to 0.1, conversion to 0.0001, and every baseline average (counts and
    money) to 0.015, because promo_performance.py rounds each average to 2
    decimals and 3 times a rounding of up to 0.005 is up to 0.015.
Any figure outside its rule fails the check, and the triple run's timing is
then void (verdict 5.1). Read only; standard library and kloudkart only.

Run (spark container, plain Python, after export_reference_figures.py --dataset triple):
    docker compose exec spark python /home/jovyan/work/checks/check_triple.py
Output is also saved to work/reports/check_triple_triple.txt.
"""
import sys
from decimal import Decimal

from kloudkart import config, figures
from kloudkart.checklist import Checklist
from kloudkart.reports import Report

COPIES = 3
UNCHANGED = {"baseline_weeks_used", "baseline_windows_used"}
ROUNDED = {"view_to_purchase": Decimal("0.0001")}  # measure: largest difference allowed
LIFT_ROUNDING = Decimal("0.1")
BASELINE_ROUNDING = Decimal("0.015")  # averages rounded to 2 decimals (promo_performance.py), times 3
REFERENCE_KEYS = ("products|", "promotions|")  # reconciliation keys of the tables copied once


def rule(section, key, measure):
    """(what the triple figure must be, allowed difference) for one figure."""
    if measure in UNCHANGED or (section == "reconciliation" and key.startswith(REFERENCE_KEYS)):
        return "unchanged", Decimal(0)
    if measure in ROUNDED:
        return "unchanged", ROUNDED[measure]
    if measure.startswith("lift_"):
        return "unchanged", LIFT_ROUNDING
    if measure.startswith("baseline_"):
        return "3 times", BASELINE_ROUNDING
    return "3 times", Decimal(0)


def holds(wanted, history, triple, allowed):
    """Whether the triple value follows the rule; text that is not a number must be equal."""
    if history == "null" or triple == "null" or not history.replace(".", "", 1).lstrip("-").isdigit():
        return history == triple
    expected = Decimal(history) * (COPIES if wanted == "3 times" else 1)
    return abs(Decimal(triple) - expected) <= allowed


def main():
    history = figures.read(config.REPORTS_DIR / "figures_spark_history.csv")
    triple = figures.read(config.REPORTS_DIR / "figures_spark_triple.csv")
    with Report("check_triple", "triple") as report:
        report.line(f"Triple-volume figures against the history's, {len(history):,} and {len(triple):,} figures")
        checks = Checklist(report)
        checks.result(set(history) == set(triple), "the same figures on both sides (section, key, measure)")
        tally, failures = {}, []
        for figure in sorted(set(history) & set(triple)):
            wanted, allowed = rule(*figure)
            label = f"{wanted}" + (f" (within {allowed})" if allowed else "")
            ok = holds(wanted, history[figure], triple[figure], allowed)
            passed, total = tally.get(label, (0, 0))
            tally[label] = (passed + ok, total + 1)
            if not ok:
                failures.append((*figure, history[figure], triple[figure]))
        for label, (passed, total) in sorted(tally.items()):
            report.line(f"  {label:<32} {passed:>6,} of {total:>6,} figures hold")
        for section, key, measure, before, after in failures[:20]:
            report.line(f"    FAILS: {section} {key} {measure}: history {before}, triple {after}")
        checks.result(not failures, f"every figure follows its rule ({len(failures)} do not)")
        report.line("")
        checks.summary()
    sys.exit(checks.exit_code)


if __name__ == "__main__":
    main()
