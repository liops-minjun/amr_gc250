#!/usr/bin/env bash
set -euo pipefail

if [ "$#" -eq 0 ]; then
  echo "Usage: ./ros2.sh <ros2 args...>"
  echo "Example: ./ros2.sh action info /navigate_and_park"
  exit 1
fi

if ! docker ps --format '{{.Names}}' | grep -qx "amr_gc250"; then
  echo "Container 'amr_gc250' is not running."
  echo "Start it first: docker compose up -d --build"
  exit 1
fi

exec docker exec -it amr_gc250 bash -lc \
  'source /opt/ros/humble/setup.bash && source /ros2_ws/install/setup.bash && ros2 "$@"' \
  bash "$@"

