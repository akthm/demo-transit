#!/usr/bin/env bash
set -euo pipefail

CONNECT_URL="http://localhost:8083"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CONNECTORS_DIR="$SCRIPT_DIR/../connectors"

echo "Waiting for Kafka Connect REST API at $CONNECT_URL ..."
for i in $(seq 1 60); do
  if curl -sf "$CONNECT_URL/" > /dev/null; then
    echo "Connect is up."
    break
  fi
  sleep 2
  if [ "$i" -eq 60 ]; then
    echo "Timed out waiting for Connect." >&2
    exit 1
  fi
done

register() {
  local name="$1"
  local file="$2"
  echo "Registering $name ..."
  curl -sf -X POST "$CONNECT_URL/connectors" \
    -H "Content-Type: application/json" \
    -d @"$file" \
  && echo "  -> OK" \
  || {
    echo "  -> may already exist, checking status..."
    curl -s "$CONNECT_URL/connectors/$name/status" | python3 -m json.tool
  }
}

register "transit-source" "$CONNECTORS_DIR/source-connector.json"
register "transit-sink" "$CONNECTORS_DIR/sink-connector.json"

echo
echo "Connector statuses:"
curl -s "$CONNECT_URL/connectors/transit-source/status" | python3 -m json.tool
curl -s "$CONNECT_URL/connectors/transit-sink/status" | python3 -m json.tool
