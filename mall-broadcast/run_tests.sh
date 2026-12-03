#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

# All standard-library test suites: service protocol, slot domain,
# advertising-contract billing and batch rescheduling.
python3 -I tests/test_service_flow.py "$@"
python3 -I tests/test_slots.py "$@"
python3 -I tests/test_billing.py "$@"
exec python3 -I tests/test_reschedules.py "$@"
