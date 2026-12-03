#!/usr/bin/env bash
set -euo pipefail

# Advertising-contract billing domain tests + full HTTP settlement example.
cd "$(dirname "$0")"
python3 -I tests/test_billing.py "$@"
exec python3 -I billing_demo.py "$@"
