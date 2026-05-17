#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

docker compose exec -T kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 \
  --topic wikimedia.recentchange.raw \
  --from-beginning \
  --max-messages "${MAX_MESSAGES:-5}"
