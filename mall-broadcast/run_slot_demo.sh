#!/usr/bin/env bash
set -euo pipefail

# Slot allocation/delegation/booking HTTP example plus interval/domain unit tests.
cd "$(dirname "$0")"
python3 -I tests/test_slots.py "$@"
exec python3 -I slot_demo.py "$@"
