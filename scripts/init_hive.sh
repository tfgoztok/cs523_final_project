#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

echo "Waiting for HiveServer2..."
until docker compose exec -T hive-server /opt/hive/bin/beeline -u 'jdbc:hive2://localhost:10000/default;auth=noSasl' -e "SHOW DATABASES;" >/dev/null 2>&1; do
  sleep 5
done

echo "Creating Hive database and empty tables..."
docker compose exec -T hive-server /opt/hive/bin/beeline -u 'jdbc:hive2://localhost:10000/default;auth=noSasl' -f /opt/project/hive/init_hive.hql
