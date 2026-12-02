#!/usr/bin/env bash
# Локальные Postgres 16 (порт 5433) и Redis 7 (порт 6380) без докера.
# Данные — в .devdata/ внутри проекта и переживают пересоздание контейнера;
# сами пакеты из apt при пересоздании пропадают, поэтому start ставит их заново.
#   scripts/dev-services.sh start|stop|status
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DATA="$ROOT/.devdata"
PG_BIN=/usr/lib/postgresql/16/bin
PG_PORT=5433
REDIS_PORT=6380

ensure_packages() {
  if [ ! -x "$PG_BIN/postgres" ] || ! command -v redis-server >/dev/null; then
    echo "ставлю postgresql-16 и redis-server из apt…"
    sudo apt-get update -qq
    sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq postgresql-16 redis-server >/dev/null
  fi
}

start() {
  ensure_packages
  mkdir -p "$DATA/redis"
  if [ ! -f "$DATA/pg/PG_VERSION" ]; then
    "$PG_BIN/initdb" -D "$DATA/pg" -U apart --auth=trust -E UTF8 --locale=C.UTF-8 >/dev/null
  fi
  if ! "$PG_BIN/pg_ctl" -D "$DATA/pg" status >/dev/null 2>&1; then
    "$PG_BIN/pg_ctl" -D "$DATA/pg" -l "$DATA/pg.log" -w \
      -o "-p $PG_PORT -k $DATA -c listen_addresses=localhost" start >/dev/null
  fi
  for db in apart apart_test; do
    "$PG_BIN/psql" -h localhost -p $PG_PORT -U apart -d postgres -tAc \
      "select 1 from pg_database where datname='$db'" | grep -q 1 ||
      "$PG_BIN/createdb" -h localhost -p $PG_PORT -U apart "$db"
  done
  if ! redis-cli -p $REDIS_PORT ping >/dev/null 2>&1; then
    redis-server --port $REDIS_PORT --bind 127.0.0.1 --dir "$DATA/redis" --appendonly yes \
      --daemonize yes --pidfile "$DATA/redis.pid" --logfile "$DATA/redis.log"
  fi
  status
}

stop() {
  redis-cli -p $REDIS_PORT shutdown 2>/dev/null || true
  "$PG_BIN/pg_ctl" -D "$DATA/pg" -m fast stop 2>/dev/null || true
}

status() {
  if "$PG_BIN/pg_ctl" -D "$DATA/pg" status >/dev/null 2>&1; then echo "postgres: localhost:$PG_PORT"; else echo "postgres: остановлен"; fi
  if redis-cli -p $REDIS_PORT ping >/dev/null 2>&1; then echo "redis:    localhost:$REDIS_PORT"; else echo "redis:    остановлен"; fi
}

"${1:-start}"
