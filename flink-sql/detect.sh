#!/bin/sh
# Spustí vybrané vzory (soubory vedle tohoto skriptu) na pozadí jako jednu úlohu,
# která nálezy zapisuje do tabulky alerts. Příklad: detect.sh scan_horizontal beaconing
set -e
cd "$(dirname "$0")"
{
  echo "SET 'pipeline.name' = 'sql $*';"
  echo "EXECUTE STATEMENT SET BEGIN"
  for name in "$@"; do
    echo "INSERT INTO alerts"
    cat "$name.sql"
  done
  echo "END;"
} > /tmp/detect.sql
/opt/flink/bin/sql-client.sh -i tables.sql -f /tmp/detect.sql
