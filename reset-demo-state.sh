#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DB_PATH="$ROOT_DIR/output/attributed_page_views.db"

echo "Stopping running compose services (if any)..."
docker compose -f "$ROOT_DIR/docker-compose.yml" down >/dev/null 2>&1 || true

rm -f "$DB_PATH"
mkdir -p "$ROOT_DIR/output" "$ROOT_DIR/logs"

echo "Reset complete. Removed persisted state: $DB_PATH"
echo "Next: docker compose up -d --build"
echo "Then: python3 data_generator.py"
