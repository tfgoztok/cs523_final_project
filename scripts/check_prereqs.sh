#!/usr/bin/env bash
set -euo pipefail

command -v docker >/dev/null 2>&1 || {
  echo "Docker is not installed or not on PATH." >&2
  exit 1
}

docker compose version >/dev/null 2>&1 || {
  echo "Docker Compose v2 is required." >&2
  exit 1
}

if ! docker info >/dev/null 2>&1; then
  echo "Docker Desktop is installed but the daemon is not running." >&2
  echo "Start Docker Desktop, then rerun this command." >&2
  exit 1
fi

echo "Docker and Docker Compose are ready."
