#!/bin/bash

set -e

# The shared runner uses envsubst after sourcing this script.
if ! command -v envsubst >/dev/null 2>&1; then
  function envsubst() {
    python3 tests/source-fleetio/envsubst.py
  }
fi

export RESOURCE='{"name":"accidents","interval":"PT1M"}'
export CONNECTOR_CONFIG='{
  "api_base_url": "http://source-fleetio-db:8000/api",
  "account_token": "fixture-account-token",
  "credentials": {
    "credentials_title": "Private App Credentials",
    "access_token": "fixture-api-key"
  },
  "start_date": "2020-01-01T00:00:00Z"
}'

docker network inspect flow-test >/dev/null 2>&1 || docker network create flow-test >/dev/null || return 1
docker compose -f source-fleetio/docker-compose.yaml up --detach --wait || return 1
