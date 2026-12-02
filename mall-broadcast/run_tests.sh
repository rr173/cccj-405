#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
exec python3 -I tests/test_service_flow.py "$@"
