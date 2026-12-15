#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

COMPOSE_FILE="${COMPOSE_FILE:-docker-compose.prod.yml}"
ENV_FILE="${ENV_FILE:-.env.prod}"
HEALTH_URL="${HEALTH_URL:-http://127.0.0.1:8000/health}"

usage() {
  cat <<'EOF'
Usage: ./scripts/deploy.sh <command> [args]

Commands:
  deploy                    Build image, run Alembic migrations, start container, and verify /health
  migrate                   Run database migrations (alembic upgrade head) in a one-off container
  gen-kafka-key             Generate a 32-byte urlsafe base64 Fernet key for KAFKA_CONFIG_ENCRYPTION_KEY
  bootstrap-admin [name]    Create an admin service (default: ops) and issue its bearer token
  logs                      Tail container logs
  status                    Show container status
  help                      Show this help message
EOF
}

require_env_file() {
  if [[ ! -f "$ENV_FILE" ]]; then
    echo "Error: $ENV_FILE not found." >&2
    echo "Run: cp .env.prod.example $ENV_FILE  and fill in your cloud MySQL/Redis/Kafka credentials." >&2
    exit 1
  fi
}

cmd_deploy() {
  require_env_file
  echo "[1/4] Building production image..."
  docker compose -f "$COMPOSE_FILE" build

  echo "[2/4] Running database migrations (alembic upgrade head)..."
  docker compose -f "$COMPOSE_FILE" run --rm scheduler alembic upgrade head

  echo "[3/4] Starting scheduler container..."
  docker compose -f "$COMPOSE_FILE" up -d

  echo "[4/4] Waiting for health check at $HEALTH_URL..."
  for _ in $(seq 1 30); do
    if curl -fsS "$HEALTH_URL" >/dev/null 2>&1; then
      echo "Service is healthy."
      docker compose -f "$COMPOSE_FILE" ps
      return 0
    fi
    sleep 1
  done

  echo "Error: Service did not become healthy within 30s." >&2
  docker compose -f "$COMPOSE_FILE" logs --tail=50 scheduler >&2 || true
  exit 1
}

cmd_migrate() {
  require_env_file
  docker compose -f "$COMPOSE_FILE" run --rm scheduler alembic upgrade head
}

cmd_gen_kafka_key() {
  python3 -c 'import base64, secrets; print(base64.urlsafe_b64encode(secrets.token_bytes(32)).decode())'
}

cmd_bootstrap_admin() {
  require_env_file
  local service_name="${1:-ops}"
  echo "Creating admin service '$service_name' (if not already present)..."
  docker compose -f "$COMPOSE_FILE" exec -T scheduler python -m app.admin create-service "$service_name" --admin || true
  echo "Issuing bearer token for '$service_name'..."
  docker compose -f "$COMPOSE_FILE" exec -T scheduler python -m app.admin issue "$service_name"
  echo ""
  echo "IMPORTANT: Save the plaintext token above now — it is displayed only once."
}

cmd_logs() {
  docker compose -f "$COMPOSE_FILE" logs -f --tail=100 scheduler
}

cmd_status() {
  docker compose -f "$COMPOSE_FILE" ps
}

main() {
  local cmd="${1:-help}"
  shift || true

  case "$cmd" in
    deploy)
      cmd_deploy "$@"
      ;;
    migrate)
      cmd_migrate "$@"
      ;;
    gen-kafka-key)
      cmd_gen_kafka_key "$@"
      ;;
    bootstrap-admin)
      cmd_bootstrap_admin "$@"
      ;;
    logs)
      cmd_logs "$@"
      ;;
    status)
      cmd_status "$@"
      ;;
    help|-h|--help)
      usage
      ;;
    *)
      echo "Unknown command: $cmd" >&2
      usage >&2
      exit 1
      ;;
  esac
}

main "$@"
