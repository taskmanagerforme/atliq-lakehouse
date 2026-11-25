#!/usr/bin/env bash
# Push the notebooks + dbt project to Azure Databricks, then create/update the nightly job.
# Prints each command before running it; stops at the first error.
# Run from anywhere:  bash tools/dbx_up.sh
set -euo pipefail
cd "$(dirname "$(readlink -f "$0")")/.."
unset VIRTUAL_ENV

run() { local what="$1"; shift; echo; echo "== $what"; echo ">>> $*"; "$@"; }

run "Upload the 3 notebooks + dbt project to atliq-dbx" uv run tools/push_notebooks.py
run "Create/update the nightly job (job cluster, emails)" uv run tools/make_job.py
echo; echo "ALL DONE"
