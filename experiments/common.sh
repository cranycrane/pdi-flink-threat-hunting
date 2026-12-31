# Shared functions of the experiments.
compose() { docker compose -f deploy/docker-compose.yml "$@"; }
# A script from the replayer image, for example: tool experiment.py clean
tool() {
  local script=$1; shift
  compose run --rm -T --entrypoint python replayer "/app/$script" "$@" </dev/null
}
# Runs a command quietly and shows its output only on failure.
quietly() { "$@" >"$log" 2>&1 </dev/null || { cat "$log"; return 1; }; }
# submit "VARIABLE=value ..." sql|cep patterns...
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
# Shows which container crashed; code 137 usually means it ran out of memory.
show_containers() { echo "Stav kontejnerů:"; compose ps -a --format '{{.Service}}: {{.Status}}'; }
# A TaskManager without memory may stop responding even if its container runs, so Flink is recreated.
restart_cluster() {
  echo "Restartuju Flink"
  quietly compose up -d && quietly compose up -d --force-recreate jobmanager taskmanager
}
# On battery a Mac may run slower and the measurements would not be comparable. Does nothing elsewhere.
wait_for_power() {
  command -v pmset >/dev/null || return 0
  local told=no problem
  while :; do
    problem=""
    if pmset -g batt | grep "Battery Power" >/dev/null; then problem="připoj nabíječku"; fi
    if pmset -g | grep -E "^ *(lowpowermode|powermode) +1" >/dev/null; then problem="vypni režim nízké spotřeby"; fi
    [ -n "$problem" ] || return 0
    [ "$problem" = "$told" ] || echo "Měření čeká: $problem"
    told=$problem
    sleep 10
  done
}
# environment file "lines about the settings"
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
