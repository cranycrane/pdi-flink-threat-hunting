#!/usr/bin/env bash
# Experiment: throughput and latency of each pattern by input rate and parallelism.
# An interrupted experiment continues when started again and skips the finished runs.
# With the quick parameter, only six trial runs with parallelism 1 are made, as they need the most memory.
set -euo pipefail
cd "$(dirname "$0")/.."
. experiments/common.sh

COPIES=30     # how many times 2 hours of the record are multiplied for the throughput measurement
SERIES=(scan_horizontal:sql beaconing:sql dns_tls:sql dns_conn:sql dns_tls:cep dns_conn:cep)
MAX_PARALLELISM=(1 4)
# Latency: input rate (events/s) and parallelism
RATES=("5000 4" "45000 4" "45000 1")
REPEATS=(1 2 3)
SECONDS_PER_RUN=15
NAME=performance
if [ "${1:-}" = quick ]; then
  SERIES=(scan_horizontal:sql beaconing:sql dns_conn:cep); MAX_PARALLELISM=(1); RATES=("45000 1"); REPEATS=(1)
  NAME=performance_quick
  rm -f "results/${NAME}_max.csv" "results/${NAME}_rate.csv"
fi
environment results/performance_environment.txt "propustnost: prvních 2 h záznamu, $COPIES kopií předem v Kafce
latence: stálá rychlost asi $SECONDS_PER_RUN s, watermark 10 s, prvních 5 s vynecháno
flink: 2 TaskManagery po 4 slotech, topicy po 4 partitions, checkpoint po 30 s
paměť: TaskManager 2200 MB, spravovaná část 15 %"

run_max() {
  quietly tool performance.py cancel || return 1
  submit "BOUNDED=1 PARALLELISM=$parallelism" "$engine" "$pattern" || return 1
  tool performance.py max --pattern "$pattern" --engine "$engine" --parallelism "$parallelism" \
    --repeat "$repeat" --copies $COPIES --expected /results/expected_2h.csv --out "$1"
}
run_rate() {
  quietly tool experiment.py clean || return 1
  submit "PARALLELISM=$parallelism" "$engine" "$pattern" || return 1
  tool performance.py rate --pattern "$pattern" --engine "$engine" --parallelism "$parallelism" \
    --rate "$rate" --seconds $SECONDS_PER_RUN --repeat "$repeat" --expected /results/expected_2h.csv --out "$1"
}
load() { echo "Plním Kafku pro měření propustnosti"; tool performance.py load --copies $COPIES; }
nothing() { :; }

# attempt preparation run file: the preparation and one warm-up run, which is not counted,
# take place before the first run and after every crash.
ready=no
attempt() {
  if [ $ready = no ]; then
    $1 || return 1
    echo "Zahřívací běh, nezapočítává se"
    $2 /tmp/warmup.csv || return 1
    ready=yes
  fi
  $2 "$3"
}
measured=0 spent=0 failed=0 in_row=0
step() {
  wait_for_power
  local started=$SECONDS
  if ! attempt "$@"; then
    show_containers
    ready=no
    if ! restart_cluster || ! attempt "$@"; then
      echo "Běh selhal i podruhé, vynechávám ho"; show_containers
      ready=no failed=$((failed + 1)) in_row=$((in_row + 1))
      [ $in_row -lt 3 ] || { echo "Tři běhy po sobě selhaly, končím"; exit 1; }
      restart_cluster || true
      return 0
    fi
  fi
  in_row=0
  measured=$((measured + 1)); spent=$((spent + SECONDS - started))
  echo "  trvalo $((SECONDS - started)) s"
}
done_before() { [ -f "$1" ] && grep "^$2," "$1" >/dev/null; }

total=$(( ${#REPEATS[@]} * ${#SERIES[@]} * (${#MAX_PARALLELISM[@]} + ${#RATES[@]}) ))
number=0
for repeat in "${REPEATS[@]}"; do
  for series in "${SERIES[@]}"; do
    pattern=${series%:*} engine=${series#*:}
    for parallelism in "${MAX_PARALLELISM[@]}"; do
      number=$((number + 1))
      done_before "results/${NAME}_max.csv" "$pattern,$engine,$parallelism,$repeat" && continue
      echo "[$number/$total] propustnost, $pattern $engine, paralelita $parallelism, opakování $repeat"
      step load run_max "/results/${NAME}_max.csv"
    done
  done
done
ready=no
for repeat in "${REPEATS[@]}"; do
  for series in "${SERIES[@]}"; do
    pattern=${series%:*} engine=${series#*:}
    for condition in "${RATES[@]}"; do
      read -r rate parallelism <<< "$condition"
      number=$((number + 1))
      done_before "results/${NAME}_rate.csv" "$pattern,$engine,$parallelism,$rate,$repeat" && continue
      echo "[$number/$total] latence, $pattern $engine, $rate/s, paralelita $parallelism, opakování $repeat"
      step nothing run_rate "/results/${NAME}_rate.csv"
    done
  done
done
quietly tool experiment.py clean  # frees space in Kafka

if [ $failed -gt 0 ]; then
  echo "Nepodařilo se $failed běhů. Nové spuštění zkusí jen ty."; exit 1
fi
if [ $NAME = performance ]; then
  compose run --rm -T --entrypoint python plot /app/plot_performance.py /results </dev/null
elif [ $measured -gt 0 ]; then
  echo "Celé měření má 90 běhů, odhad $((90 * spent / measured / 60)) min"
fi
echo "Výsledky jsou v results/${NAME}_max.csv a results/${NAME}_rate.csv"
