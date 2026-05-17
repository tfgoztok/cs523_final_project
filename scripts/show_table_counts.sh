#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

docker compose exec -T hive-server /opt/hive/bin/beeline -u 'jdbc:hive2://localhost:10000/default;auth=noSasl' <<'SQL'
SET hive.compute.query.using.stats=false;
USE wikimedia_analytics;
SELECT 'recentchange_enriched' AS table_name, COUNT(*) AS row_count FROM recentchange_enriched;
SELECT 'wiki_window_metrics' AS table_name, COUNT(*) AS row_count FROM wiki_window_metrics;
SELECT 'top_pages_window' AS table_name, COUNT(*) AS row_count FROM top_pages_window;
SQL
