#!/usr/bin/env bash
# Experiment: propustnost a latence jednotlivých vzorů podle vstupní rychlosti a paralelity.
# Přerušený experiment po novém spuštění pokračuje, hotové běhy přeskočí.
# S parametrem quick proběhnou jen čtyři zkušební běhy.
set -euo pipefail
cd "$(dirname "$0")/.."
. experiments/common.sh

COPIES=100    # kolikrát se namnoží 2 hodiny záznamu při měření propustnosti
SERIES=(scan_horizontal:sql beaconing:sql dns_tls:sql dns_conn:sql dns_tls:cep dns_conn:cep)
MAX_PARALLELISM=(1 2 4)
# Latence: vstupní rychlost (událostí/s) a paralelita
RATES=("5000 2" "15000 2" "45000 1" "45000 2" "45000 4")
REPEATS=(1 2 3)
NAME=performance
if [ "${1:-}" = quick ]; then
  SERIES=(scan_horizontal:sql dns_conn:cep); MAX_PARALLELISM=(2); RATES=("45000 2"); REPEATS=(1)
  NAME=performance_quick
  rm -f "results/${NAME}_max.csv" "results/${NAME}_rate.csv"
fi
environment results/performance_environment.txt "propustnost: prvních 2 h záznamu, $COPIES kopií předem v Kafce
latence: stálá rychlost asi 30 s, watermark 10 s, prvních 5 s vynecháno
flink: 2 TaskManagery po 4 slotech, topicy po 4 partitions, checkpoint po 30 s"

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
    --rate "$rate" --repeat "$repeat" --expected /results/expected_2h.csv --out "$1"
}
load() { echo "Plním Kafku pro měření propustnosti"; tool performance.py load --copies $COPIES; }
nothing() { :; }

# attempt příprava běh soubor: před prvním během a po každém pádu proběhne příprava
# a jeden zahřívací běh, který se nezapočítává.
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
measured=0 spent=0
step() {
  local started=$SECONDS
  if ! attempt "$@"; then
    show_containers
    echo "Spouštím chybějící kontejnery a zkouším běh ještě jednou"
    compose up -d
    ready=no
    attempt "$@" || { echo "Běh selhal i podruhé."; show_containers; exit 1; }
  fi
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
quietly tool experiment.py clean  # uvolní místo v Kafce

if [ $NAME = performance ]; then
  compose run --rm -T --entrypoint python plot /app/plot_performance.py /results </dev/null
elif [ $measured -gt 0 ]; then
  echo "Celé měření má 144 běhů, odhad $(( (144 * spent / measured + 1800) / 3600 )) h"
fi
echo "Výsledky jsou v results/${NAME}_max.csv a results/${NAME}_rate.csv"
