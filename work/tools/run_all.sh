#!/usr/bin/env bash
# The rebuild path in one command (README "Run order", steps B1 to B8): smoke
# test, full rebuild, rule checks, promotion-performance table and its checks,
# table state, table maintenance, figures export. Each step is its own
# spark-submit, in order, and the run stops at the first step that fails, so a
# later step never runs on a broken earlier result. Every job still writes its
# own report to work/reports/<job>_<dataset>.txt; this script adds a short
# summary in work/reports/run_all_<dataset>.txt. Not a timed measurement.
#
# Run (spark container):
#     docker compose exec spark bash /home/jovyan/work/tools/run_all.sh dev
#     docker compose exec spark bash /home/jovyan/work/tools/run_all.sh history   (about 25 minutes, an estimate: not timed on history)
set -u -o pipefail

DATASET="${1:-}"
case "$DATASET" in
  dev|history) ;;
  *) echo "Usage: run_all.sh dev|history"; exit 2 ;;
esac

W=/home/jovyan/work
LOG=/tmp/run_all_step.log
STEPS=(
  "smoke test (every Iceberg operation the pipeline uses)|$W/tools/smoke_test.py"
  "full rebuild of the curated tables|$W/jobs/rebuild_all.py --dataset $DATASET"
  "rule checks on the curated tables|$W/checks/check_curated.py --dataset $DATASET"
  "promotion-performance table|$W/jobs/build_promotion_performance.py --dataset $DATASET"
  "promotion-performance checks|$W/checks/check_promotion_performance.py --dataset $DATASET"
  "table state (nothing half-written)|$W/tools/table_state.py --dataset $DATASET"
  "table maintenance (compaction, snapshot expiry, before-corrections tag)|$W/jobs/maintain_tables.py --dataset $DATASET"
  "figures export (read by the promotion page and the DuckDB comparison)|$W/jobs/export_reference_figures.py --dataset $DATASET"
)

{
  echo "# run_all on dataset '$DATASET'"
  echo "# started $(date -u '+%Y-%m-%d %H:%M:%S') UTC"
  echo
  started=$SECONDS
  status=0
  for step in "${STEPS[@]}"; do
    name=${step%%|*}
    command=${step#*|}
    begin=$SECONDS
    if spark-submit $command > "$LOG" 2>&1; then
      echo "PASS  $name ($((SECONDS - begin)) s)"
    else
      echo "FAIL  $name ($((SECONDS - begin)) s); the last lines it printed:"
      tail -n 8 "$LOG" | sed 's/^/        /'
      echo "STOPPED: the steps after this one did not run"
      status=1
      break
    fi
  done
  echo
  echo "Total $((SECONDS - started)) s. Each step's own report: work/reports/<job>_$DATASET.txt"
  if [ "$status" -eq 0 ]; then echo "ALL PASSED"; else echo "1 FAILED"; fi
  exit "$status"
} 2>&1 | tee "$W/reports/run_all_$DATASET.txt"
exit "${PIPESTATUS[0]}"
