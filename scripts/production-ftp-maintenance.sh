#!/usr/bin/env bash
set -euo pipefail
umask 077
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
set -a
source deploy/.env
set +a
result="$(PYTHONDONTWRITEBYTECODE=1 python3 scripts/production-ftp-maintenance.py "$@")"
printf '%s\n' "$result"
jq -e '.status == "COMPLETE" or .status == "PROTECTED" or .status == "NO_CANDIDATES"' <<< "$result" >/dev/null
