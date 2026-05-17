#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

echo "Stopping services and deleting Docker volumes for a clean demo..."
docker compose down -v
echo "Demo data reset. Run docker compose up -d --build again before starting the pipeline."
