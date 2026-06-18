#!/usr/bin/env bash
#
# run_tests.sh — run the full pg_wal_analyer regression suite.
#
# Runs unit tests (no DB needed) and integration tests (spin up a throwaway
# PostgreSQL cluster). Integration tests skip themselves automatically if no
# PostgreSQL toolset is installed.
#
# Usage:
#   tests/run_tests.sh            # everything
#   tests/run_tests.sh --unit     # unit tests only (fast, no DB)
#
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

if [[ "${1:-}" == "--unit" ]]; then
    exec python3 -m unittest tests.test_core -v
fi

exec python3 -m unittest discover -s tests -p "test_*.py" -v
