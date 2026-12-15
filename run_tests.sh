#!/usr/bin/env bash
# Run the xbot plugin test suite (stdlib unittest only).
set -euo pipefail
cd "$(dirname "$0")"
python3 -m unittest discover -s tests -v
