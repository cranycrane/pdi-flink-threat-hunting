#!/bin/sh
# Spustí vzory na pozadí jako jednu úlohu, která nálezy zapisuje do tabulky alerts.
#   submit.sh sql scan_horizontal beaconing     dotazy ze souborů vedle tohoto skriptu
#   submit.sh cep dns_tls dns_conn              knihovna FlinkCEP
# Proměnné prostředí:
#   WATERMARK  na kolik sekund se čeká na opožděné události (10)
#   REACT_MS   jak často Flink posouvá watermark a odesílá data, v ms (výchozí nastavení Flinku)
set -e
cd "$(dirname "$0")"
engine=$1
shift
WATERMARK=${WATERMARK:-10}
tables=/tmp/tables-$engine.sql
sed "s/rt - INTERVAL '10' SECOND/rt - INTERVAL '$WATERMARK' SECOND/" tables.sql > "$tables"

if [ "$engine" = cep ]; then
  /opt/flink/bin/flink run -d \
    ${REACT_MS:+-Dpipeline.auto-watermark-interval=${REACT_MS}ms} \
    ${REACT_MS:+-Dexecution.buffer-timeout.interval=${REACT_MS}ms} \
    -c cz.pdi.DnsCepJob /opt/flink/lib/pdi.jar "$tables" "$@"
  exit
fi

{
  echo "SET 'pipeline.name' = 'sql $*';"
  if [ -n "$REACT_MS" ]; then
    echo "SET 'pipeline.auto-watermark-interval' = '$REACT_MS ms';"
    echo "SET 'execution.buffer-timeout.interval' = '$REACT_MS ms';"
  fi
  echo "EXECUTE STATEMENT SET BEGIN"
  for name in "$@"; do
    echo "INSERT INTO alerts"
    cat "$name.sql"
  done
  echo "END;"
} > /tmp/submit.sql
/opt/flink/bin/sql-client.sh -i "$tables" -f /tmp/submit.sql
