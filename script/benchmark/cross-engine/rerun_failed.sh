#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0
#
# Rerun vector steps recorded in formal failures.txt. Results use a separate
# run id, so the original formal rows stay unchanged.
#
# usage: rerun_failed.sh
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=env.sh
source "$HERE/env.sh"
LS="$LSB_ROOT/venv-ls/bin/python"
PY="$LSB_ROOT/venv/bin/python"
LOG="$LSB_ROOT/log/rerun"
mkdir -p "$LOG"
cd "$HERE/lsb"

run_one() { # run_id system dataset python
    local run=$1 system=$2 dataset=$3 py=$4
    export LSB_RUN_ID=$run
    echo "== $run $system $dataset $(date -u +%T)"
    if ! "$py" vector.py --system "$system" --dataset "$dataset" --queries 1000 \
        >"$LOG/$run.$system.$dataset.out" 2>&1; then
        echo "FAILED $run $system $dataset" | tee -a "$LOG/failures.txt"
    fi
}

need_lakesoul=0
need_pgvector=0
for run in formal-1 formal-2 formal-3; do
    fail="$LSB_ROOT/log/$run/failures.txt"
    [ -f "$fail" ] || continue
    grep -q "C.lakesoul.sift" "$fail" && need_lakesoul=1
    grep -q "C.lakesoul.cohere" "$fail" && need_lakesoul=1
    grep -q "C.pgvector.cohere" "$fail" && need_pgvector=1
done

if [ "$need_lakesoul" = 1 ]; then
    "$HERE/services.sh" stop doris
    "$HERE/services.sh" start lakesoul
    for run in formal-1 formal-2 formal-3; do
        fail="$LSB_ROOT/log/$run/failures.txt"
        [ -f "$fail" ] || continue
        grep -q "C.lakesoul.sift" "$fail" && run_one "$run-retry" lakesoul sift "$LS"
        grep -q "C.lakesoul.cohere" "$fail" && run_one "$run-retry" lakesoul cohere "$LS"
    done
fi

if [ "$need_pgvector" = 1 ]; then
    "$HERE/services.sh" stop lakesoul
    "$HERE/services.sh" start doris
    for run in formal-1 formal-2 formal-3; do
        fail="$LSB_ROOT/log/$run/failures.txt"
        [ -f "$fail" ] || continue
        grep -q "C.pgvector.cohere" "$fail" && run_one "$run-retry" pgvector cohere "$PY"
    done
fi

"$HERE/services.sh" stop doris
"$HERE/services.sh" start lakesoul
echo "rerun done; failures: $(wc -l <"$LOG/failures.txt" 2>/dev/null || echo 0)"
