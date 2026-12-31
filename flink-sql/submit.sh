#!/bin/sh
# Spustí vzory na pozadí jako jednu úlohu, která nálezy zapisuje do tabulky alerts.
#   submit.sh sql scan_horizontal beaconing     dotazy ze souborů vedle tohoto skriptu
#   submit.sh cep dns_tls dns_conn              knihovna FlinkCEP
# Proměnné prostředí:
#   WATERMARK  na kolik sekund se čeká na opožděné události (10)
#   PARALLELISM  paralelita úlohy (výchozí nastavení clusteru)
#   BOUNDED    1 = zpracovat jen to, co v Kafce už je, a skončit (měření propustnosti)
#   WINDOW     délka časového okna vzoru v minutách (výchozí podle vzoru)
#   CHECKPOINT  interval checkpointů, například 2s (výchozí nastavení clusteru)
#   REACT_MS   jak často Flink posouvá watermark a odesílá data, v ms (výchozí nastavení Flinku)
set -e
cd "$(dirname "$0")"
engine=$1
shift
WATERMARK=${WATERMARK:-10}
tables=/tmp/tables-$engine.sql
sed "s/rt - INTERVAL '10' SECOND/rt - INTERVAL '$WATERMARK' SECOND/" tables.sql > "$tables"
if [ -n "$BOUNDED" ]; then
  sed "/CREATE TABLE conn_raw/,/^-- Skutečné/ s/'scan.startup.mode' = 'earliest-offset',/& 'scan.bounded.mode' = 'latest-offset',/" \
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

# SQL dovolí v intervalu jen dvě číslice, celé hodiny se proto zapisují jako HOUR.
unit=MINUTE
if [ -n "$WINDOW" ] && [ $((WINDOW % 60)) -eq 0 ]; then WINDOW=$((WINDOW / 60)) unit=HOUR; fi

{
  echo "SET 'pipeline.name' = 'sql $*';"
  if [ -n "$PARALLELISM" ]; then echo "SET 'parallelism.default' = '$PARALLELISM';"; fi
  if [ -n "$REACT_MS" ]; then
    echo "SET 'pipeline.auto-watermark-interval' = '$REACT_MS ms';"
    echo "SET 'execution.buffer-timeout.interval' = '$REACT_MS ms';"
  fi
  # Úloha s koncem by jinak čekala na poslední pravidelný checkpoint, až 30 s.
  if [ -n "$BOUNDED" ]; then echo "SET 'execution.checkpointing.checkpoints-after-tasks-finish' = 'false';"; fi
  if [ -n "$CHECKPOINT" ]; then echo "SET 'execution.checkpointing.interval' = '$CHECKPOINT';"; fi
  echo "EXECUTE STATEMENT SET BEGIN"
  for name in "$@"; do
    echo "INSERT INTO alerts"
    # Délka okna je poslední INTERVAL v HOP(...) nebo ve WITHIN.
    sed -E "${WINDOW:+/HOP\(|WITHIN/ s/INTERVAL '[0-9]+' (MINUTE|HOUR)(\)+| *$)/INTERVAL '$WINDOW' $unit\2/}" "$name.sql"
  done
  echo "END;"
} > /tmp/submit.sql
/opt/flink/bin/sql-client.sh -i "$tables" -f /tmp/submit.sql
