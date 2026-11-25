#!/usr/bin/env bash
# Step 5, part 1: simulate one business day in Azure SQL (20 new orders, 5 existing ones moved forward),
# so tonight's ADF copy has a real incremental batch to carry to Bronze -> Silver -> Gold.
set -euo pipefail
cd "$(dirname "$(readlink -f "$0")")/.."
unset VIRTUAL_ENV
run() { local what="$1"; shift; echo; echo "== $what"; echo ">>> $*"; "$@"; }
[ -f python/.env ] || { echo "python/.env missing: copy python/.env.example and fill it in"; exit 1; }
run "Add 20 new orders + update 5 existing ones in Azure SQL" uv run --env-file python/.env python/daily_order_simulator.py --orders 20 --update-existing 5
echo; echo "ALL DONE"
