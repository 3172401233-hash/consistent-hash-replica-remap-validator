#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT"

python3 -m compileall -q hash_ring_validator tests validate.py run_validator.py
python3 -m unittest discover -s tests -v
python3 validate.py "$@"
