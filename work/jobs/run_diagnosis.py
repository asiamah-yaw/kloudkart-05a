"""Run the diagnosis of the raw exports: every lead, or the ones named.

Each lead is one exact test of one question about the exports. The leads live
in work/diagnosis/, one module per subject; this script only chooses which to
run and writes their answers to one report.

Run:
    docker compose exec spark spark-submit /home/jovyan/work/jobs/run_diagnosis.py --dataset history
    docker compose exec spark spark-submit /home/jovyan/work/jobs/run_diagnosis.py --dataset dev --leads 1,7
A full run saves work/reports/diagnosis_<dataset>.txt; a run of some leads
saves work/reports/diagnosis_only_<numbers>_<dataset>.txt.

Until 2026-12-15 leads 1-24 ran from work/jobs/test_leads.py (git tag
pre-diagnosis-refactor); evidence E-028, E-029 and E-031 came from that file.
Lead 25 was added after the split (diagnosis/cross_check.py).
Lead 4 (renamed event types) is fully shown by jobs/profile_values.py.
"""
import argparse
import time

from diagnosis import corrections, cross_check, events, orders, pre_cleaning_checks, products, promotions
from diagnosis.sources import Sources
from kloudkart import config
from kloudkart.reports import Report
from kloudkart.session import get_spark

LEADS = {
    1: orders.lead_01_order_lines_in_several_exports,
    2: events.lead_02_repeated_event_ids,
    3: products.lead_03_prices,
    5: events.lead_05_guests,
    6: orders.lead_06_customers,
    7: corrections.lead_07_corrections_matching,
    8: corrections.lead_08_repeated_corrections,
    9: promotions.lead_09_discounts_by_channel,
    10: events.lead_10_handover,
    11: events.lead_11_late_events,
    12: events.lead_12_outside_window,
    13: promotions.lead_13_time_zones,
    14: orders.lead_14_values,
    15: products.lead_15_products,
    16: events.lead_16_rules,
    17: promotions.lead_17_promotions,
    18: promotions.lead_18_one_hour_orders,
    19: events.lead_19_handover_gap,
    20: products.lead_20_prelaunch_lines,
    21: orders.lead_21_resent_statuses,
    22: promotions.lead_22_promo_lines_without_discount,
    23: orders.lead_23_large_quantities,
    24: pre_cleaning_checks.lead_24_rule_checks,
    25: cross_check.lead_25_cross_check_gaps,
}


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dataset", choices=sorted(config.DATASETS), required=True)
    parser.add_argument("--leads", default="all", help="comma-separated lead numbers, or all (default)")
    args = parser.parse_args()

    if args.leads == "all":
        chosen = sorted(LEADS)
        job = "diagnosis"
    else:
        try:
            chosen = [int(part) for part in args.leads.split(",")]
        except ValueError:
            parser.error("--leads takes numbers separated by commas, such as 1,7")
        unknown = [n for n in chosen if n not in LEADS]
        if unknown:
            parser.error(f"unknown lead(s) {unknown}; choose from {sorted(LEADS)} (lead 4 is in profile_values)")
        job = "diagnosis_only_" + "_".join(str(n) for n in chosen)

    root = config.dataset_root(args.dataset)
    spark = get_spark("diagnosis")
    sources = Sources(spark, root)

    with Report(job, args.dataset, spark.version) as report:
        report.line(f"Lead tests on {root}")
        for n in chosen:
            test = LEADS[n]
            report.line(f"\n== Lead {n}: {test.__doc__.splitlines()[0]}")
            started = time.monotonic()
            test(report, sources)
            report.line(f"  (lead {n} took {time.monotonic() - started:.0f} s)")

    spark.stop()


if __name__ == "__main__":
    main()
