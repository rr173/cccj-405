#!/usr/bin/env bash
set -euo pipefail

# Run the full ordered simulation.  All processes and runtime evidence are
# created under ./run/demo.
cd "$(dirname "$0")"
exec python3 -I simulate.py "$@"
