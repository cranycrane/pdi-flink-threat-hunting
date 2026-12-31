#!/usr/bin/env bash
# Experiment: state size and checkpoint duration by the length of the time window.
# An interrupted experiment continues when started again and skips the finished runs.
set -euo pipefail
cd "$(dirname "$0")/.."
. experiments/common.sh

RATE=15000            # events per second, all patterns can handle it
SECONDS_PER_RUN=12    # 2 hours of the record pass in this time
# pattern, engine and window lengths in minutes; the middle or first one is the default of the pattern
SERIES=("scan_horizontal sql 5 15 30" "beaconing sql 30 60 120" "dns_conn sql 5 15 30")
REPEATS=(1 2 3)
OUT=results/state.csv
environment results/state_environment.txt "záznam: první 2 h namnožené na $RATE událostí/s po $SECONDS_PER_RUN s, první 3 s vynechány
flink: paralelita 2, 2 TaskManagery po 2200 MB, stav na haldě, úplný checkpoint každou sekundu"

run_state() {
  quietly tool experiment.py clean || return 1
  submit "WINDOW=$window CHECKPOINT=1s PARALLELISM=2" "$engine" "$pattern" || return 1
  tool performance.py --heartbeat 5 state --pattern "$pattern" --engine "$engine" --parallelism 2 --window "$window" \
    --rate $RATE --seconds $SECONDS_PER_RUN --skip 3 --repeat "$repeat" --out "$1"
}
warm=no
attempt() {
  if [ $warm = no ]; then
    echo "Zahřívací běh, nezapočítává se"
    run_state /tmp/warmup.csv || return 1
    warm=yes
  fi
  run_state "/$OUT"
}

number=0 failed=0
for repeat in "${REPEATS[@]}"; do
  for series in "${SERIES[@]}"; do
    read -r pattern engine windows <<< "$series"
    for window in $windows; do
      number=$((number + 1))
      if [ -f $OUT ] && grep "^$pattern,$engine,$window,$repeat," $OUT >/dev/null; then continue; fi
      wait_for_power
      echo "[$number/27] $pattern $engine, okno $window min, opakování $repeat"
      if ! attempt; then
        show_containers
        warm=no
        if ! restart_cluster || ! attempt; then
          echo "Běh selhal i podruhé, vynechávám ho"; warm=no failed=$((failed + 1))
          [ $failed -lt 3 ] || { echo "Tři běhy selhaly, končím"; exit 1; }
          restart_cluster || true
        fi
      fi
    done
  done
done
quietly tool experiment.py clean
[ $failed -eq 0 ] || { echo "Nepodařilo se $failed běhů. Nové spuštění zkusí jen ty."; exit 1; }
compose run --rm -T --entrypoint python plot /app/plot_state.py /results </dev/null
echo "Výsledky jsou v $OUT"
