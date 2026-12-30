# Společné funkce experimentů.
compose() { docker compose -f deploy/docker-compose.yml "$@"; }
# Skript z obrazu replayeru, například: tool experiment.py clean
tool() {
  local script=$1; shift
  compose run --rm -T --entrypoint python replayer "/app/$script" "$@" </dev/null
}
# Spustí příkaz potichu, výpis ukáže jen při chybě.
quietly() { "$@" >"$log" 2>&1 </dev/null || { cat "$log"; return 1; }; }
# submit "PROMĚNNÁ=hodnota ..." sql|cep vzory...
submit() {
  local options="" setting
  for setting in $1; do options="$options -e $setting"; done
  shift
  # shellcheck disable=SC2086
  if ! quietly compose exec -T $options jobmanager sh /opt/flink-sql/submit.sh "$@"; then
    echo "Úlohu se nepodařilo spustit"; return 1
  elif grep -q '\[ERROR\]' "$log"; then
    cat "$log"; echo "Úlohu se nepodařilo spustit"; return 1
  fi
}
# Ukáže, který kontejner spadl; kód 137 obvykle znamená nedostatek paměti.
show_containers() { echo "Stav kontejnerů:"; compose ps -a --format '{{.Service}}: {{.Status}}'; }
# environment soubor "řádky o nastavení"
environment() {
  {
    echo "datum: $(date '+%Y-%m-%d %H:%M')"
    echo "systém: $(uname -srm)"
    docker info --format 'docker: {{.ServerVersion}}, {{.NCPU}} CPU, {{.MemTotal}} B paměti'
    echo "$2"
  } > "$1"
}

if [ -n "$(docker ps -q --filter ancestor=pdi-batch)" ]; then
  echo "Běží make batch. Počkej, až skončí, jinak zkreslí měření a může dojít paměť."; exit 1
fi
log=$(mktemp)
trap 'rm -f "$log"' EXIT
compose build -q replayer plot
