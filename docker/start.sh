#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

if docker compose version >/dev/null 2>&1; then
  COMPOSE_CMD="docker compose"
else
  COMPOSE_CMD="docker-compose"
fi

case "${1:-}" in
  stop)
    exec ${COMPOSE_CMD} down
    ;;
  logs)
    exec ${COMPOSE_CMD} logs -f amr_gc250
    ;;
  *)
    exec ${COMPOSE_CMD} up --build
    ;;
esac
