#!/usr/bin/env bash
# Compatibility entry point; the Python runner performs the verification.
set -euo pipefail
cd "$(dirname "$0")/.."
exec python3 scripts/run_demo.py "$@"
