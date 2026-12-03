#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

# All standard-library test suites: protocol integration, slot domain and
# advertising-contract billing domain.
python3 -I tests/test_service_flow.py "$@"
python3 -I tests/test_slots.py "$@"
exec python3 -I tests/test_billing.py "$@"
