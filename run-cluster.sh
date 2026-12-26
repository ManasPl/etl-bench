#!/usr/bin/env bash
# Starts dag-scheduler against etl-bench's own scheduler database and DAGs, never a default.
# Usage: ./run-cluster.sh WORKERS SLOTS
set -euo pipefail
cd "$(dirname "$0")"
export DATABASE_URL="postgresql://sched:sched@localhost:5440/sched"
export DAGS_FOLDER="$PWD/dags"
exec .venv/bin/python -m dagsched.cluster --workers "${1:-2}" --slots "${2:-2}" --port 8002
