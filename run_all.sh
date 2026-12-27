#!/usr/bin/env bash
# Starts the pipeline from scratch, replays the dataset and checks the results.
# This deletes the pipeline's previous database contents.
# Usage: ./run_all.sh [replay speed; 1 is real time (2 hours), default 30]
set -euo pipefail
cd "$(dirname "$0")"
export REPLAY_SPEED="${1:-30}"

docker ps > /dev/null || { echo "Docker is not running, or needs sudo."; exit 1; }

echo "Clearing the previous run..."
docker compose --progress quiet down --volumes --remove-orphans
echo "Building the image (the first time takes several minutes)..."
docker compose --progress quiet build
echo "Starting Kafka, PostgreSQL, Spark and Grafana (about 30 seconds)..."
docker compose --progress quiet up --detach
dashboard="http://localhost:${GRAFANA_PORT:-3000}/d/server-monitoring"
echo "Open the live dashboard: $dashboard"
docker compose logs --follow --no-log-prefix producer
echo "Checking the results..."
docker compose --progress quiet run --rm --no-deps producer python -m monitoring_pipeline.verify
echo "Dashboard: $dashboard"
echo "The pipeline is still running. Stop it with: docker compose stop"
