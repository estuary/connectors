#!/usr/bin/env bash
set -euo pipefail

CONNECTOR_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../materialize-weaviate" && pwd)"
docker compose -f "$CONNECTOR_DIR/docker-compose.yaml" down -v
