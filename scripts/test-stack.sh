#!/usr/bin/env bash
# Starts / stops the LogiFlow test stack (docker/docker-compose.test.yml).
#
#   scripts/test-stack.sh up                # infra, topics, migrations, then all 7 services
#   scripts/test-stack.sh up --infra-only   # infra, topics, migrations only (component tests)
#   scripts/test-stack.sh up --no-build     # reuse already-built service images
#   scripts/test-stack.sh logs [service]    # follow logs
#   scripts/test-stack.sh down              # stop and delete everything (data is on tmpfs anyway)
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE=(docker compose -f "$ROOT/docker/docker-compose.test.yml")
GATEWAY_URL="${TEST_GATEWAY_URL:-http://localhost:13000}"
PG_HOST_URL="postgresql://logiflow_admin:password123@localhost:15432"

INFRA=(postgres redis redis-component mongodb kafka mailpit)
SERVICES=(identity-service shipment-service dispatch-service driver-service tracking-service notification-service api-gateway)
TOPICS=(shipment.events dispatch.events driver.events tracking.events notification.requests)
PRISMA_SERVICES=(identity shipment dispatch driver notification)

log() { printf '\033[1;34m[test-stack]\033[0m %s\n' "$*"; }

wait_healthy() {
    local svc id status
    for svc in "$@"; do
        for _ in $(seq 1 90); do
            id="$("${COMPOSE[@]}" ps -q "$svc")"
            [[ "$(docker inspect -f '{{.State.Status}}' "$id" 2>/dev/null)" == exited ]] && break
            status="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$id" 2>/dev/null || true)"
            [[ "$status" == healthy ]] && continue 2
            sleep 2
        done
        log "$svc did not become healthy"; "${COMPOSE[@]}" logs --tail 50 "$svc"; exit 1
    done
}

create_topics() {
    local t
    for t in "${TOPICS[@]}"; do
        "${COMPOSE[@]}" exec -T kafka kafka-topics --bootstrap-server localhost:29092 \
            --create --if-not-exists --topic "$t" --partitions 3 --replication-factor 1 >/dev/null
    done
    log "topics: ${TOPICS[*]}"
}

migrate() {
    local s upper
    for s in "${PRISMA_SERVICES[@]}"; do
        # The "_ct" databases are for component tests (test/component/global-setup.ts migrates them).
        "${COMPOSE[@]}" exec -T postgres psql -U logiflow_admin -d postgres -qtAc \
            "SELECT 1 FROM pg_database WHERE datname = 'logiflow_${s}_ct'" | grep -q 1 ||
            "${COMPOSE[@]}" exec -T postgres psql -U logiflow_admin -d postgres -qc "CREATE DATABASE logiflow_${s}_ct" >/dev/null
        upper="$(echo "$s" | tr '[:lower:]' '[:upper:]')"
        env "${upper}_DATABASE_URL=$PG_HOST_URL/logiflow_${s}?schema=public" \
            "$ROOT/node_modules/.bin/prisma" migrate deploy --schema "$ROOT/apps/${s}-service/prisma/schema.prisma" >/dev/null
        log "migrated logiflow_${s}"
    done
}

wait_gateway() {
    log "waiting for all services behind the gateway..."
    for _ in $(seq 1 120); do
        if curl -fsS "$GATEWAY_URL/health/ready" 2>/dev/null | grep -q '"status":"ok"'; then
            log "ready: $GATEWAY_URL (Mailpit UI: http://localhost:18025)"
            return
        fi
        sleep 2
    done
    log "services did not come up:"; curl -sS "$GATEWAY_URL/health/ready" || true; echo
    "${COMPOSE[@]}" ps; exit 1
}

cmd="${1:-up}"; shift || true
case "$cmd" in
    up)
        infra_only=false; build=(--build)
        for arg in "$@"; do
            case "$arg" in
                --infra-only) infra_only=true ;;
                --no-build) build=() ;;
                *) echo "unknown option $arg"; exit 2 ;;
            esac
        done
        "${COMPOSE[@]}" up -d "${INFRA[@]}"
        wait_healthy postgres redis redis-component mongodb kafka
        create_topics
        migrate
        if ! $infra_only; then
            "${COMPOSE[@]}" up -d "${build[@]}" "${SERVICES[@]}"
            wait_gateway
        fi
        ;;
    down) "${COMPOSE[@]}" down -v --remove-orphans ;;
    logs) "${COMPOSE[@]}" logs -f "$@" ;;
    ps) "${COMPOSE[@]}" ps ;;
    *) echo "usage: $0 up [--infra-only] [--no-build] | down | logs [service] | ps"; exit 2 ;;
esac
