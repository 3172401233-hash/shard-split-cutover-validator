#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

python3 -m compileall -q shard_split_validator tests
python3 -m unittest discover -s tests -v
python3 run_validator.py --quick --fail-on-failure
