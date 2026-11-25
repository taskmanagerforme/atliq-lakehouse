#!/usr/bin/env bash
# One-off first load: the new 'atliq' catalog is empty, so load the full Bronze batch of 14 Nov
# (all 10,020 orders) before the first ADF-triggered run adds only the new ones.
set -euo pipefail
cd "$(dirname "$(readlink -f "$0")")/.."
unset VIRTUAL_ENV
run() { local what="$1"; shift; echo; echo "== $what"; echo ">>> $*"; "$@"; }
run "Run the job on the 14 Nov Bronze batch (fills empty Silver + Gold), wait, print run_audit" uv run tools/run_job.py 2026-11-14
echo; echo "ALL DONE"
