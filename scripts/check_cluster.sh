#!/usr/bin/env bash
# Start the Docker cluster, check that it replicates, kill the leader, fail
# over, and check again. Uses its own project name, ports and volumes, so it
# doesn't touch a cluster you already have running, and removes them at the end.
#
# Usage: scripts/check_cluster.sh
set -euo pipefail
cd "$(dirname "$0")/.."
export COMPOSE_PROJECT_NAME=rkv-check DB1_PORT=16380 DB2_PORT=16381 DB3_PORT=16382
FAILOVER="-f docker-compose.yml -f docker-compose.failover.yml"

cleanup() {
  local status=$?
  [[ $status -eq 0 ]] || docker compose logs --tail 20 || true
  docker compose down --volumes --timeout 5 >/dev/null 2>&1 || true
  exit $status
}
trap cleanup EXIT

db() { docker compose exec -T "$1" redis-cli -p 6380 "${@:2}" | tr -d '\r'; }

# check <what> <expected> <server> <command...>: retried for 10 s, because
# followers are a moment behind.
check() {
  local what=$1 want=$2 got=
  shift 2
  for _ in $(seq 50); do
    got=$(db "$@" 2>&1 || true)
    [[ "$got" == *"$want"* ]] && { echo "ok    $what"; return; }
    sleep 0.2
  done
  echo "FAIL  $what: wanted '$want', got '$got'"
  exit 1
}

docker compose up --build -d --wait --quiet-pull
check "leader accepts a write"          OK           db1 SET hello world
check "db2 has it"                      world        db2 GET hello
check "db3 has it"                      world        db3 GET hello
check "followers refuse writes"         READONLY     db2 SET hello nope

docker compose stop db3 2>/dev/null
seq 10000 | sed 's/.*/SET key:& &/' | docker compose exec -T db1 redis-cli -p 6380 >/dev/null
docker compose start db3 2>/dev/null
check "db3 catches up on 10,000 keys"   10001        db3 DBSIZE
check "and has the right values"        7777         db3 GET key:7777
check "db2 has them too"                10001        db2 DBSIZE

docker compose kill db1 2>/dev/null
check "db2 notices the leader is gone"  "link:down"  db2 INFO
check "and still answers reads"         world        db2 GET hello
docker compose $FAILOVER up -d --wait 2>/dev/null
check "db2 is the leader"               role:leader  db2 INFO
check "nothing is missing"              10001        db2 DBSIZE
check "db2 accepts a write"             OK           db2 SET after failover
check "db3 follows db2"                 failover     db3 GET after
check "the old leader rejoined"         failover     db1 GET after
check "with everything"                 10002        db1 DBSIZE

started=$SECONDS
docker compose $FAILOVER stop 2>/dev/null
[[ $((SECONDS - started)) -lt 8 ]] || { echo "FAIL  clean stop: took too long"; exit 1; }
codes=$(docker compose ps -a --format '{{.ExitCode}}' | sort -u)
[[ "$codes" == 0 ]] || { echo "FAIL  clean stop: exit codes $codes"; exit 1; }
echo "ok    all three stop cleanly"
