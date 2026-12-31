#!/usr/bin/env bash
# Second benign capture: all patterns in the batch and in Flink over a separate event file.
# The main record events.jsonl and its measurements do not change. The Kafka topics are emptied.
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
# The jobs process the whole topics and finish, so zero detections do not mean that Flink did not get to the end.
echo "Vzory ve Flinku"
submit "BOUNDED=1" sql scan_horizontal scan_vertical beaconing dns_tls dns_conn
submit "BOUNDED=1" cep dns_tls dns_conn
tool experiment.py finish --jobs 2
tool compare.py collect --idle 10 --out "/results/flink_$NAME.csv"
tool compare.py report --all --expected "/results/expected_$NAME.csv" --found "/results/flink_$NAME.csv" \
  --synthetic "/data/replay/$NAME/synthetic.csv" --out "/results/correctness_$NAME.csv"
echo "Výsledky jsou v results/correctness_$NAME.csv"
