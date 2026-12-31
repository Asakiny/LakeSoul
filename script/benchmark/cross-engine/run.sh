#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0
#
# usage:
#   run.sh prepare smoke|formal
#   run.sh repeat RUN_ID smoke|formal [TRACK ...]      tracks default to A B E C D
#   run.sh report OUT_DIR RUN_ID [RUN_ID ...]
#
# One repeat runs every system of every track, one system at a time, starting
# and stopping the servers each system needs. Output of each step goes to
# $LSB_ROOT/log/RUN_ID/. A failed step is logged and the repeat continues.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=env.sh
source "$HERE/env.sh"
PY="$LSB_ROOT/venv/bin/python"
LS="$LSB_ROOT/venv-ls/bin/python"
cd "$HERE/lsb"

# interpreter for a system: the LakeSoul SDK needs its own environment
py() { [[ $1 == lakesoul-native ]] && echo "$LS" || echo "$PY"; }

step() { # name command...
    local name=$1; shift
    echo "== $name $(date -u +%T)"
    if ! "$@" >"$LOG/$name.out" 2>&1; then
        echo "FAILED $name (see $LOG/$name.out)" | tee -a "$LOG/failures.txt"
    fi
}

services() { # system
    case $1 in
        lakesoul-native) "$HERE/services.sh" stop doris; "$HERE/services.sh" start lakesoul ;;
        doris-native|pgvector-native) "$HERE/services.sh" stop lakesoul; "$HERE/services.sh" start doris ;;
        *) "$HERE/services.sh" stop lakesoul doris ;;
    esac
}

prepare() {
    local scale=$1
    "$HERE/services.sh" start base lakesoul
    if [[ $scale == smoke ]]; then
        [[ -f $LSB_ROOT/data/upsert_smoke.json ]] ||
            $PY upsert_data.py --name smoke --base 200000 --rounds 3 --rows 50000 --lookups 200
        $PY tpch.py prepare --sf 0.1
        $PY vector_data.py --dataset sift --rows 50000 --queries 200
    else
        [[ -f $LSB_ROOT/data/upsert_main.json ]] ||
            $PY upsert_data.py --name main --base 10000000 --rounds 10 --rows 1000000 --lookups 1000
        $PY tpch.py prepare --sf 1
        $PY tpch.py prepare --sf 10
        $PY vector_data.py --dataset sift
        $PY vector_data.py --dataset cohere
    fi
    $PY text_data.py --dataset scifact
    $PY text_data.py --dataset trec-covid
}

repeat() {
    local run=$1 scale=$2; shift 2
    local tracks=${*:-A B E C D}
    export LSB_RUN_ID=$run
    LOG="$LSB_ROOT/log/$run"; mkdir -p "$LOG"
    local data=smoke sf=0.1 vectors=sift texts=scifact queries=200 warm=1
    if [[ $scale == formal ]]; then
        data=main sf=${LSB_SF:-10} vectors="sift cohere" texts="scifact trec-covid" queries=1000 warm=3
    fi
    local formats="lakesoul-spark paimon-spark iceberg-spark hudi-spark delta-spark"
    local natives="lakesoul-native ducklake-native doris-native lance-native"
    for track in $tracks; do
        case $track in
        A) for s in $formats $natives; do services "$s"
               step "A.$s" "$(py "$s")" upsert.py --system "$s" --dataset "$data" --warm "$warm"
           done ;;
        B) for s in $formats $natives; do services "$s"
               step "B.$s" "$(py "$s")" tpch.py run --system "$s" --sf "$sf" --warm "$warm"
           done ;;
        E) for s in $formats $natives; do services "$s"
               step "E.$s" "$(py "$s")" lookup.py --system "$s" --dataset "$data"
           done ;;
        C) for d in $vectors; do for s in lakesoul lance doris pgvector; do services "$s-native"
               step "C.$s.$d" "$(py "$s-native")" vector.py --system "$s" --dataset "$d" --queries "$queries"
           done; done ;;
        D) for d in $texts; do for s in lakesoul lance doris; do services "$s-native"
               step "D.$s.$d" "$(py "$s-native")" text.py --system "$s" --dataset "$d"
           done; done ;;
        esac
    done
    "$HERE/services.sh" stop doris; "$HERE/services.sh" start lakesoul
    echo "repeat $run done; failures: $(wc -l <"$LOG/failures.txt" 2>/dev/null || echo 0)"
}

case ${1:?prepare|repeat|report} in
    prepare) prepare "${2:?smoke|formal}" ;;
    repeat) shift; repeat "$@" ;;
    report) shift; out=$1; shift; "$PY" report.py "$@" --out "$out" ;;
    *) echo "unknown command $1" >&2; exit 2 ;;
esac
