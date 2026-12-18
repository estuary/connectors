#!/usr/bin/env bash
set -euo pipefail

CONNECTOR_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../materialize-weaviate" && pwd)"

if ! docker network inspect flow-test >/dev/null 2>&1; then
    docker network create flow-test
fi

docker compose -f "$CONNECTOR_DIR/docker-compose.yaml" down -v
if ! docker compose -f "$CONNECTOR_DIR/docker-compose.yaml" up -d --wait --wait-timeout 300; then
    docker compose -f "$CONNECTOR_DIR/docker-compose.yaml" ps -a
    docker compose -f "$CONNECTOR_DIR/docker-compose.yaml" logs --no-color
    exit 1
fi
