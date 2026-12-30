#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0
#
# usage: services.sh start|stop|status [base|lakesoul|doris ...]
#
#   base      PostgreSQL (metadata) + RustFS (object store); always needed
#   lakesoul  lakesoul pg_endpoint on $LAKESOUL_PORT
#   doris     one FE + one BE
#
# Run one engine at a time: 16 GB does not hold Doris, Spark and LakeSoul
# together, and an idle neighbour still distorts timings.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=env.sh
source "$HERE/env.sh"

TMUX=(tmux)
[ -f /exec-daemon/tmux.portal.conf ] && TMUX+=(-f /exec-daemon/tmux.portal.conf)
LOG="$LSB_ROOT/log"
mkdir -p "$LOG"

session() { # name command
    "${TMUX[@]}" has-session -t "=$1" 2>/dev/null && return 0
    "${TMUX[@]}" new-session -d -s "$1" -- bash -c "$2"
}
wait_for() { # label seconds command...
    local label=$1 left=$2
    shift 2
    until "$@" >/dev/null 2>&1; do
        left=$((left - 1))
        [ "$left" -gt 0 ] || { echo "$label did not become ready" >&2; return 1; }
        sleep 1
    done
    echo "$label ready"
}
doris_sql() { mysql -h127.0.0.1 -P9030 -uroot -N -e "$1"; }

start_base() {
    pg_isready -q -h 127.0.0.1 || sudo pg_ctlcluster 16 main start
    wait_for postgres 30 pg_isready -h 127.0.0.1
    mkdir -p "$LSB_ROOT/data/rustfs"
    session lsb-rustfs "exec $LSB_ROOT/bin/rustfs server --address 127.0.0.1:9000 \
        --access-key $AWS_ACCESS_KEY_ID --secret-key $AWS_SECRET_ACCESS_KEY \
        $LSB_ROOT/data/rustfs >$LOG/rustfs.log 2>&1"
    wait_for rustfs 30 bash -c '</dev/tcp/127.0.0.1/9000'
    "$LSB_ROOT/venv/bin/python" "$HERE/lsb/s3.py" mkbucket
}

start_lakesoul() {
    session lsb-lakesoul "exec $LAKESOUL_BIN pg_endpoint -p $LAKESOUL_PORT \
        --worker-threads $LSB_CPUS --memory-limit ${LSB_MEM_GB}G \
        --warehouse-prefix $LAKESOUL_WAREHOUSE --endpoint $AWS_ENDPOINT \
        --s3-bucket $AWS_BUCKET --s3-access-key $AWS_ACCESS_KEY_ID \
        --s3-secret-key $AWS_SECRET_ACCESS_KEY >$LOG/lakesoul.log 2>&1"
    wait_for lakesoul 60 pg_isready -h 127.0.0.1 -p "$LAKESOUL_PORT"
}

start_doris() {
    local d="$LSB_ROOT/doris"
    sudo sysctl -qw vm.max_map_count=2000000
    sudo swapoff -a
    "$HERE/doris_conf.sh" "$d"
    if ! doris_sql 'show frontends' >/dev/null 2>&1; then
        (ulimit -n 655350 2>/dev/null || true; "$d/fe/bin/start_fe.sh" --daemon)
    fi
    wait_for doris-fe 120 doris_sql 'show frontends'
    if ! pgrep -f "$d/be/lib/doris_be" >/dev/null; then
        sudo prlimit --pid $$ --nofile=655350:655350
        SKIP_CHECK_ULIMIT=true "$d/be/bin/start_be.sh" --daemon
    fi
    doris_sql 'show backends' | grep -q 127.0.0.1 ||
        doris_sql "alter system add backend '127.0.0.1:9050'"
    wait_for doris-be 120 bash -c \
        "mysql -h127.0.0.1 -P9030 -uroot -e 'show backends\G' | grep -q 'Alive: true'"
}

stop_base() {
    "${TMUX[@]}" kill-session -t =lsb-rustfs 2>/dev/null || true
}
stop_lakesoul() {
    # pg_endpoint daemonizes (setsid), so killing the tmux session leaves it
    # listening on $LAKESOUL_PORT. Stop the leftover process as well.
    "${TMUX[@]}" kill-session -t =lsb-lakesoul 2>/dev/null || true
    pkill -f "lakesoul pg_endpoint" 2>/dev/null || true
    # Bracket the pattern so this waiter does not match its own command line.
    wait_for lakesoul-stopped 30 bash -c "! pgrep -f '[l]akesoul pg_endpoint' >/dev/null"
}
stop_doris() {
    "$LSB_ROOT/doris/be/bin/stop_be.sh" 2>/dev/null || true
    "$LSB_ROOT/doris/fe/bin/stop_fe.sh" 2>/dev/null || true
}

status_base() {
    pg_isready -h 127.0.0.1 || true
    (</dev/tcp/127.0.0.1/9000) 2>/dev/null && echo "rustfs up" || echo "rustfs down"
}
status_lakesoul() { pg_isready -h 127.0.0.1 -p "$LAKESOUL_PORT" || true; }
status_doris() { doris_sql 'select version()' 2>/dev/null || echo "doris down"; }

action="${1:?start|stop|status}"
shift
[ $# -gt 0 ] || set -- base lakesoul doris
for svc in "$@"; do "${action}_${svc}"; done
