#!/usr/bin/env bash
# Experiment: jak pozdní a zpřeházené události ovlivní nálezy a jejich zpoždění.
# Přerušený experiment po novém spuštění pokračuje, hotové běhy přeskočí.
# S parametrem quick proběhnou jen dva zkušební běhy.
set -euo pipefail
cd "$(dirname "$0")/.."
. experiments/common.sh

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

# Jeden běh: čistý stav, spuštění úloh, přehrání a změření. Parametr je výstupní soubor.
run_once() {
  local settings="WATERMARK=$watermark REACT_MS=$REACT_MS"
  quietly tool experiment.py clean || return 1
  submit "$settings" sql scan_horizontal beaconing dns_tls dns_conn || return 1
  submit "$settings" cep dns_tls dns_conn || return 1
  tool experiment.py measure --jobs 2 --watermark "$watermark" --patterns "${PATTERNS[@]}" \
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
environment results/disorder_environment.txt "záznam: prvních $HOURS h, zrychlení ${SPEED}x, pozdní události o 60 s, zpřeházené o 0 až 5 s
flink: paralelita 2, 2 TaskManagery, watermark a buffery po $REACT_MS ms"

total=$(( ${#CONDITIONS[@]} * ${#WATERMARKS[@]} * ${#REPEATS[@]} ))
number=0
for repeat in "${REPEATS[@]}"; do
  for watermark in "${WATERMARKS[@]}"; do
    for condition in "${CONDITIONS[@]}"; do
      read -r ooo late <<< "$condition"
      number=$((number + 1))
      key="$ooo,$late,$watermark,$repeat,"
      if [ -f "results/$OUT" ] && sed 's/\.0,/,/g' "results/$OUT" | grep -F "$key" >/dev/null; then
        echo "[$number/$total] hotovo dříve"
        continue
      fi
      started=$SECONDS
      warm_up || echo "Zahřívací běh selhal"
      echo "[$number/$total] opakování $repeat, watermark $watermark s, zpřeházeno $ooo, pozdě $late"
      if [ "$warm" = no ] || ! run_once "/results/$OUT"; then
        show_containers
        echo "Spouštím chybějící kontejnery a zkouším běh ještě jednou"
        compose up -d
        warm=no
        { warm_up && run_once "/results/$OUT"; } || { echo "Běh selhal i podruhé."; show_containers; exit 1; }
      fi
      echo "  trvalo $((SECONDS - started)) s"
    done
  done
done

if [ "$OUT" = disorder.csv ]; then
  compose run --rm -T plot /results/disorder.csv </dev/null
fi
echo "Výsledky jsou v results/$OUT"
