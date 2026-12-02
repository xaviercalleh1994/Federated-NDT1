#!/bin/bash
# Copyright (C) 2026 Xavier Calle-Heredia, Xavier Hesselbach
# Universitat Politècnica de Catalunya (UPC)
# SPDX-License-Identifier: GPL-3.0-or-later
#
# run_local.sh — Kubernetes-free reproduction of Experiment 2 (Flow 2).
#
# Runs the REAL dtm.py (--mode upstream), the REAL xrm.py agents and the
# REAL ndt_event_cli.py clients on localhost; only the ONM is replaced by
# mock_onm.py (emulated apply time). Useful to (a) reproduce the
# accounting artefacts reported by the TNSM reviewers and (b) regression-
# test scheduler / client changes before running on the cluster.
#
# Usage:
#   ./run_local.sh OUT_DIR [options]
#     --rate R            per-tenant nominal rate (default 150)
#     --queue K           DTM --max-queue (default 4, 0 = unlimited)
#     --policy P          priority | fifo | drr (default priority)
#     --duration S        seconds (default 60)
#     --apply-ms M        mock ONM median apply time (default 12)
#     --client-extra "…"  extra args for every ndt_event_cli.py
#     --dtm-extra "…"     extra args for dtm.py
#     --prios "10 30 50 70"   per-tenant priorities
set -euo pipefail

OUT="${1:?usage: run_local.sh OUT_DIR [options]}"; shift
RATE=150; QUEUE=4; POLICY=priority; DURATION=60; APPLY_MS=12
CLIENT_EXTRA=""; DTM_EXTRA=""; PRIOS="10 30 50 70"
while [[ $# -gt 0 ]]; do
    case "$1" in
        --rate) RATE="$2"; shift 2;;
        --queue) QUEUE="$2"; shift 2;;
        --policy) POLICY="$2"; shift 2;;
        --duration) DURATION="$2"; shift 2;;
        --apply-ms) APPLY_MS="$2"; shift 2;;
        --client-extra) CLIENT_EXTRA="$2"; shift 2;;
        --dtm-extra) DTM_EXTRA="$2"; shift 2;;
        --prios) PRIOS="$2"; shift 2;;
        *) echo "unknown arg $1"; exit 1;;
    esac
done
read -r -a PR <<< "${PRIOS}"
N=${#PR[@]}

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "${HERE}/../.." && pwd)"
mkdir -p "${OUT}"
PIDS=()
cleanup() { for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null || true; done; wait 2>/dev/null || true; }
trap cleanup EXIT

POLICY_ARG=""
case "${POLICY}" in
    fifo) POLICY_ARG="--disable-priorities";;
    priority) POLICY_ARG="";;
    *) POLICY_ARG="--sched-policy ${POLICY}";;
esac
QARG=""; [ "${QUEUE}" -gt 0 ] && QARG="--max-queue ${QUEUE}"

python3 "${HERE}/mock_onm.py" --apply-ms "${APPLY_MS}" > "${OUT}/mock_onm.out" 2>&1 & PIDS+=($!)
python3 "${ROOT}/DTM/dtm.py" --proto udp --relay-ip 0.0.0.0 --mode upstream \
    --onm-ip 127.0.0.1 --log-file "${OUT}/dtm_upstream.log" ${QARG} ${POLICY_ARG} ${DTM_EXTRA} \
    > "${OUT}/dtm.out" 2>&1 & PIDS+=($!)
for ((i=0;i<N;i++)); do
    python3 "${ROOT}/XRM/xrm.py" --mode agent --ndt-id "$i" --dtm-ip 127.0.0.1 \
        --log-file "${OUT}/xrm_agent${i}.log" > "${OUT}/xrm${i}.out" 2>&1 & PIDS+=($!)
done
sleep 2

CPIDS=()
for ((i=0;i<N;i++)); do
    python3 "${ROOT}/analysis/ndt_event_cli.py" --mode auto --service actuator-control \
        --ndt-id "$i" --pod-ip 127.0.0.1 --priority "${PR[$i]}" --rate "${RATE}" \
        --duration "${DURATION}" --log-file "${OUT}/ndt${i}.log" ${CLIENT_EXTRA} \
        > "${OUT}/cli${i}.out" 2>&1 & CPIDS+=($!)
done
for p in "${CPIDS[@]}"; do wait "$p" || true; done
sleep 1
echo "done: ${OUT}"
