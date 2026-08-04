#!/usr/bin/env bash
set -euo pipefail

echo "Starting Docker/Spark..."
make up

echo "Checking Docker containers..."
docker compose ps

echo "Running final zone-focused Spark project..."
docker compose exec pyspark python /home/jovyan/work/10_zone_focused_sleep_project.py

echo "Local output folders:"
ls -lh work/data/zone_focused_output

echo "Done. Outputs are saved in work/data/zone_focused_output"
