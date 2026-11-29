#!/usr/bin/env bash
# Downloads a slice of the Amazon ESCI product catalog (Apache-2.0) into data/products.jsonl.
# Usage: scripts/download-esci.sh [count]   (default 50000 US-locale products)
set -euo pipefail

count="${1:-50000}"
root="$(cd "$(dirname "$0")/.." && pwd)"
mkdir -p "$root/data"

if command -v uv >/dev/null 2>&1; then
  uv run --quiet --with duckdb==1.4.1 python -I "$root/scripts/esci_extract.py" \
    --limit "$count" --out "$root/data/products.jsonl"
else
  venv="$root/.venv-data"
  python3 -m venv "$venv"
  "$venv/bin/pip" install --quiet duckdb==1.4.1
  "$venv/bin/python" -I "$root/scripts/esci_extract.py" --limit "$count" --out "$root/data/products.jsonl"
fi
