#!/bin/sh
# Runs the patterns in the background as one job that writes detections to the alerts table.
#   submit.sh sql scan_horizontal beaconing     queries from the files next to this script
#   submit.sh cep dns_tls dns_conn              the FlinkCEP library
# Environment variables:
#   WATERMARK  how many seconds to wait for late events (10)
#   PARALLELISM  parallelism of the job (cluster default)
#   BOUNDED    1 = process only what is already in Kafka and finish (throughput measurement)
#   WINDOW     length of the time window in minutes (default depends on the pattern)
#   CHECKPOINT  checkpoint interval, for example 2s (cluster default)
#   REACT_MS   how often Flink advances the watermark and sends data, in ms (Flink default)
set -e
cd "$(dirname "$0")"
engine=$1
shift
WATERMARK=${WATERMARK:-10}
tables=/tmp/tables-$engine.sql
sed "s/rt - INTERVAL '10' SECOND/rt - INTERVAL '$WATERMARK' SECOND/" tables.sql > "$tables"
if [ -n "$BOUNDED" ]; then
  sed "/CREATE TABLE conn_raw/,/^-- Real events/ s/'scan.startup.mode' = 'earliest-offset',/& 'scan.bounded.mode' = 'latest-offset',/" \
    "$tables" > "$tables.bounded"
  mv "$tables.bounded" "$tables"
fi

if [ "$engine" = cep ]; then
  /opt/flink/bin/flink run -d ${PARALLELISM:+-p $PARALLELISM} \
    ${BOUNDED:+-Dexecution.checkpointing.checkpoints-after-tasks-finish=false} \
    ${CHECKPOINT:+-Dexecution.checkpointing.interval=$CHECKPOINT} \
    ${REACT_MS:+-Dpipeline.auto-watermark-interval=${REACT_MS}ms} \
    ${REACT_MS:+-Dexecution.buffer-timeout.interval=${REACT_MS}ms} \
    -c cz.pdi.DnsCepJob /opt/flink/lib/pdi.jar "$tables" "$@"
  exit
fi

# SQL allows only two digits in an interval, so whole hours are written as HOUR.
unit=MINUTE
if [ -n "$WINDOW" ] && [ $((WINDOW % 60)) -eq 0 ]; then WINDOW=$((WINDOW / 60)) unit=HOUR; fi

{
  echo "SET 'pipeline.name' = 'sql $*';"
  if [ -n "$PARALLELISM" ]; then echo "SET 'parallelism.default' = '$PARALLELISM';"; fi
  if [ -n "$REACT_MS" ]; then
    echo "SET 'pipeline.auto-watermark-interval' = '$REACT_MS ms';"
    echo "SET 'execution.buffer-timeout.interval' = '$REACT_MS ms';"
  fi
  # A job with an end would otherwise wait for the last regular checkpoint, up to 30 s.
  if [ -n "$BOUNDED" ]; then echo "SET 'execution.checkpointing.checkpoints-after-tasks-finish' = 'false';"; fi
  if [ -n "$CHECKPOINT" ]; then echo "SET 'execution.checkpointing.interval' = '$CHECKPOINT';"; fi
  echo "EXECUTE STATEMENT SET BEGIN"
  for name in "$@"; do
    echo "INSERT INTO alerts"
    # The window length is the last INTERVAL in HOP(...) or in WITHIN.
    sed -E "${WINDOW:+/HOP\(|WITHIN/ s/INTERVAL '[0-9]+' (MINUTE|HOUR)(\)+| *$)/INTERVAL '$WINDOW' $unit\2/}" "$name.sql"
  done
  echo "END;"
} > /tmp/submit.sql
/opt/flink/bin/sql-client.sh -i "$tables" -f /tmp/submit.sql
