#!/usr/bin/env bash
# Druhý běžný záchyt: všechny vzory v dávce i ve Flinku nad samostatným souborem událostí.
# Hlavní záznam events.jsonl a jeho měření se nemění. Topicy v Kafce se vyprázdní.
set -euo pipefail
cd "$(dirname "$0")/.."
. experiments/common.sh

NAME=$1
EVENTS=/data/replay/$NAME/events.jsonl

echo "Referenční dávka"
compose run --rm -T --build batch --events "$EVENTS" --out "/results/expected_$NAME.csv" </dev/null
echo "Přehrávám do Kafky"
tool experiment.py clean
tool replay.py send --events "$EVENTS" --speed 0
# Úlohy zpracují celé topicy a skončí. Nula nálezů tak neznamená, že Flink nedoběhl.
echo "Vzory ve Flinku"
submit "BOUNDED=1" sql scan_horizontal scan_vertical beaconing dns_tls dns_conn
submit "BOUNDED=1" cep dns_tls dns_conn
tool experiment.py finish --jobs 2
tool compare.py collect --idle 10 --out "/results/flink_$NAME.csv"
tool compare.py report --all --expected "/results/expected_$NAME.csv" --found "/results/flink_$NAME.csv" \
  --synthetic "/data/replay/$NAME/synthetic.csv" --out "/results/correctness_$NAME.csv"
echo "Výsledky jsou v results/correctness_$NAME.csv"
