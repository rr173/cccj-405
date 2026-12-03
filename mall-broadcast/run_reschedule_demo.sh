#!/usr/bin/env bash
set -euo pipefail

# Batch rescheduling domain tests + full HTTP example (slot swap, move-away /
# move-back playback-licence rule with a real receiver start).
cd "$(dirname "$0")"
python3 -I tests/test_reschedules.py "$@"
exec python3 -I reschedule_demo.py "$@"
