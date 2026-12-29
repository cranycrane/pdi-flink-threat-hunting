#!/usr/bin/env bash
# Experiment: jak pozdní a zpřeházené události ovlivní nálezy a jejich zpoždění.
# Přerušený experiment po novém spuštění pokračuje, hotové běhy přeskočí.
# S parametrem quick proběhnou jen dva zkušební běhy.
set -euo pipefail
cd "$(dirname "$0")/.."

HOURS=2      # začátek záznamu, obsahuje všechny typy nálezů
SPEED=100    # 2 hodiny záznamu za 72 sekund
REACT_MS=5   # Flink musí reagovat rychle, 5 ms je při 100x zrychlení půl sekundy záznamu
PATTERNS=(scan_horizontal:sql beaconing:sql dns_tls:sql dns_conn:sql dns_tls:cep dns_conn:cep)
CONDITIONS=("0 0" "0.1 0" "0 0.01" "0 0.05" "0 0.1")   # podíl zpřeházených, podíl pozdních
WATERMARKS=(10 30 90)
REPEATS=(1 2 3)
OUT=disorder.csv
if [ "${1:-}" = quick ]; then
  CONDITIONS=("0 0" "0 0.1"); WATERMARKS=(10); REPEATS=(1); OUT=disorder_quick.csv
  rm -f "results/$OUT"
fi

compose() { docker compose -f deploy/docker-compose.yml "$@"; }
experiment() { compose run --rm -T --entrypoint python replayer /app/experiment.py "$@" </dev/null; }
submit() {
  if ! compose exec -T -e WATERMARK="$watermark" -e REACT_MS="$REACT_MS" jobmanager \
      sh /opt/flink-sql/submit.sh "$@" >"$log" 2>&1 </dev/null || grep -q '\[ERROR\]' "$log"; then
    cat "$log"; echo "Úlohu se nepodařilo spustit"; return 1
  fi
}
# Jeden běh: čistý stav, spuštění úloh, přehrání a změření. Parametr je výstupní soubor.
run_once() {
  experiment clean >"$log" 2>&1 || { cat "$log"; return 1; }
  submit sql scan_horizontal beaconing dns_tls dns_conn || return 1
  submit cep dns_tls dns_conn || return 1
  experiment measure --jobs 2 --watermark "$watermark" --patterns "${PATTERNS[@]}" \
    --expected /results/expected_2h.csv --out "$1" \
    --hours $HOURS --speed $SPEED --heartbeat 5 --ooo-share "$ooo" --late-share "$late" --seed "$repeat"
}
# Čerstvě spuštěný Flink je pomalý, než se jeho kód zkompiluje, a zkreslil by zpoždění.
# Výsledek zahřívacího běhu zůstane v kontejneru a zahodí se s ním.
warm=no
warm_up() {
  [ "$warm" = no ] || return 0
  echo "Zahřívací běh, nezapočítává se"
  run_once /tmp/warmup.csv || return 1
  warm=yes
}
# Ukáže, který kontejner spadl; kód 137 obvykle znamená nedostatek paměti.
show_containers() { compose ps -a --format '{{.Service}}: {{.Status}}'; }

if [ -n "$(docker ps -q --filter ancestor=pdi-batch)" ]; then
  echo "Běží make batch. Počkej, až skončí, jinak zkreslí měření a může dojít paměť."; exit 1
fi

log=$(mktemp)
trap 'rm -f "$log"' EXIT
compose build -q replayer plot
{
  echo "datum: $(date '+%Y-%m-%d %H:%M')"
  echo "systém: $(uname -srm)"
  docker info --format 'docker: {{.ServerVersion}}, {{.NCPU}} CPU, {{.MemTotal}} B paměti'
  echo "záznam: prvních $HOURS h, zrychlení ${SPEED}x, pozdní události o 60 s, zpřeházené o 0 až 5 s"
  echo "flink: paralelita 2, 2 TaskManagery, watermark a buffery po $REACT_MS ms"
} > results/disorder_environment.txt

total=$(( ${#CONDITIONS[@]} * ${#WATERMARKS[@]} * ${#REPEATS[@]} ))
number=0
for repeat in "${REPEATS[@]}"; do
  for watermark in "${WATERMARKS[@]}"; do
    for condition in "${CONDITIONS[@]}"; do
      read -r ooo late <<< "$condition"
      number=$((number + 1))
      key="$(awk -v a="$ooo" -v b="$late" 'BEGIN { printf "%.6g,%.6g", a, b }'),$watermark,$repeat,"
      if [ -f "results/$OUT" ] && sed 's/\.0,/,/g' "results/$OUT" | grep -qF "$key"; then
        echo "[$number/$total] hotovo dříve"
        continue
      fi
      started=$SECONDS
      warm_up || echo "Zahřívací běh selhal"
      echo "[$number/$total] opakování $repeat, watermark $watermark s, zpřeházeno $ooo, pozdě $late"
      if [ "$warm" = no ] || ! run_once "/results/$OUT"; then
        echo "Běh selhal, stav kontejnerů:"; show_containers
        echo "Spouštím chybějící kontejnery a zkouším běh ještě jednou"
        compose up -d
        warm=no
        { warm_up && run_once "/results/$OUT"; } || { echo "Běh selhal i podruhé, stav kontejnerů:"; show_containers; exit 1; }
      fi
      echo "  trvalo $((SECONDS - started)) s"
    done
  done
done

if [ "$OUT" = disorder.csv ]; then
  compose run --rm -T plot /results/disorder.csv </dev/null
fi
echo "Výsledky jsou v results/$OUT"
