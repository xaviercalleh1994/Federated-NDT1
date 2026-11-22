#!/bin/bash
# Copyright (C) 2026 Xavier Calle-Heredia, Xavier Hesselbach
# Universitat Politècnica de Catalunya (UPC)
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# ============================================================
# run_experiment2_v2.sh — Experiment 2, revised methodology (TNSM revision)
# ============================================================
# Differences w.r.t. run_experiment2.sh:
#   * OPEN-LOOP Poisson clients (ndt_event_cli.py --load-model open):
#     offered load is independent of replies, realized vs nominal rate
#     is recorded per tenant (<log>.summary.json), and commands still
#     outstanding at the end are logged as UNRESOLVED (no silent loss).
#   * Policy sweep: priority | fifo | drr | priority_bounded |
#     drr_bounded | wdrr_bounded (per-tenant buffers via --tenant-bounds,
#     weights via --tenant-weights).
#   * Droppability can be decoupled from priority (--droppable).
#   * Optional queue deadline (--deadline-ms) for SLA-style evaluation.
#   * Host CPU / per-component / DTM-thread CPU sampled every second.
#   * condition.json written per condition (all parameters + seeds).
#   * --ramp: single-tenant capacity ramp of the Flow-2 command path.
#
# Results layout:
#   <OUT>/run<r>/rate<R>_queue<K>_<policy>_n<N>[_<tag>]/
#       ndt<i>.log  ndt<i>.log.summary.json  dtm_upstream.log  onm.log
#       cpu.csv  condition.json
#   <OUT>/ramp/run<r>/rate<R>/...                     (with --ramp)
#
# Examples:
#   # 1) measure capacity of the command path first (sets the load grid)
#   ./run_experiment2_v2.sh --ramp "20 40 60 80 100 140 200" --runs 3 --out /tmp/exp2v2
#   # 2) main sweep, N=4, per-tenant rates chosen around mu/N
#   ./run_experiment2_v2.sh --runs 5 --duration 120 --rate-list "5 10 15 20 25 30" \
#        --policies "priority fifo drr_bounded priority_bounded" --queue-list "8" \
#        --out /tmp/exp2v2
#   # 3) decouple droppability from priority (critical ndt-0 pinned highest)
#   ./run_experiment2_v2.sh --policies priority --droppable "1" --tag drop1 ...
#   # 4) scale the number of competing tenants
#   ./run_experiment2_v2.sh --fanout 16 --rate-list "2 4 6" ...
#
# Analyse:
#   python3 ../analysis/experiment_2_v2_results.py --logs <OUT> --out <OUT>/results
# ============================================================
set -euo pipefail

FANOUT=4
SERVICE="actuator-control"
RUN_COUNT=5
DURATION=120
DRAIN=10
OUT_DIR="/tmp/exp2v2"
NAMESPACE="ndt"
RATE_LIST=(5 10 15 20 25 30)
QUEUE_LIST=(8)
POLICIES=(priority fifo drr_bounded priority_bounded)
TENANT_BOUND=4
WEIGHTS=""           # e.g. "0:3,1:1,2:1,3:1"  (used by wdrr_bounded)
DROPPABLE=""         # e.g. "3" or "1 2" ; empty = legacy prio>=60 rule
DEADLINE_MS=0
PRIORITIES=""        # explicit list, else derived from FANOUT
ARRIVAL="poisson"
TAG=""
RAMP=""

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
ANALYSIS_DIR="${REPO_ROOT}/analysis"
MONITOR="${REPO_ROOT}/monitor_resources/sample_cpu.py"

while [[ $# -gt 0 ]]; do
    case "$1" in
        --runs)        RUN_COUNT="$2"; shift 2 ;;
        --duration)    DURATION="$2"; shift 2 ;;
        --drain)       DRAIN="$2"; shift 2 ;;
        --out)         OUT_DIR="$2"; shift 2 ;;
        --fanout)      FANOUT="$2"; shift 2 ;;
        --rate-list)   IFS=' ' read -r -a RATE_LIST <<< "$2"; shift 2 ;;
        --queue-list)  IFS=' ' read -r -a QUEUE_LIST <<< "$2"; shift 2 ;;
        --policies)    IFS=' ' read -r -a POLICIES <<< "$2"; shift 2 ;;
        --tenant-bound) TENANT_BOUND="$2"; shift 2 ;;
        --weights)     WEIGHTS="$2"; shift 2 ;;
        --droppable)   DROPPABLE="$2"; shift 2 ;;
        --deadline-ms) DEADLINE_MS="$2"; shift 2 ;;
        --priorities)  PRIORITIES="$2"; shift 2 ;;
        --arrival)     ARRIVAL="$2"; shift 2 ;;
        --tag)         TAG="$2"; shift 2 ;;
        --ramp)        RAMP="$2"; shift 2 ;;
        *) echo "Unknown argument: $1"; exit 1 ;;
    esac
done

# ── per-tenant priorities ────────────────────────────────────
if [ -n "${PRIORITIES}" ]; then
    read -r -a NDT_PRIORITIES <<< "${PRIORITIES}"
else
    NDT_PRIORITIES=()
    for ((i=0; i<FANOUT; i++)); do
        # 4 classes (10/30/50/70) spread evenly over the N tenants;
        # N=4 reproduces the original 10 30 50 70 assignment.
        NDT_PRIORITIES+=( $(( 10 + 20 * (4 * i / FANOUT) )) )
    done
fi
if [ "${#NDT_PRIORITIES[@]}" -ne "${FANOUT}" ]; then
    echo "ERROR: --priorities must list ${FANOUT} values"; exit 1
fi

all_bounds() {  # "0:K,1:K,..."
    local s=""
    for ((i=0; i<FANOUT; i++)); do s="${s}${s:+,}${i}:${TENANT_BOUND}"; done
    echo "$s"
}

policy_args() {  # $1 = policy name -> dtm.py upstream extra args
    local p=$1 a=""
    case "$p" in
        priority)          a="" ;;
        fifo)              a="--disable-priorities" ;;
        drr)               a="--sched-policy drr" ;;
        priority_bounded)  a="--tenant-bounds $(all_bounds)" ;;
        drr_bounded)       a="--sched-policy drr --tenant-bounds $(all_bounds)" ;;
        wdrr_bounded)      a="--sched-policy drr --tenant-bounds $(all_bounds) --tenant-weights ${WEIGHTS:?--weights required}" ;;
        *) echo "unknown policy $p" >&2; exit 1 ;;
    esac
    [ -n "${DROPPABLE}" ] && a="$a --droppable-tenants $(echo ${DROPPABLE} | tr ' ' ',')"
    [ "${DEADLINE_MS}" != "0" ] && a="$a --queue-deadline-ms ${DEADLINE_MS}"
    echo "$a"
}

wait_pods_ready() {
    for i in $(seq 1 240); do
        nr=$(kubectl get pods -n "${NAMESPACE}" --no-headers 2>/dev/null | grep -vc "Running" || true)
        [ "${nr}" -eq 0 ] && { echo "    pods Running (${i}s)"; return 0; }
        sleep 1
    done
    echo "    ERROR: pods not ready"; kubectl get pods -n "${NAMESPACE}"; exit 1
}

get_pod_ip() { kubectl get pod "$1" -n "${NAMESPACE}" -o jsonpath='{.status.podIP}' 2>/dev/null || echo ""; }

launch() {  # $1 queue  $2 extra-dtm-args  $3 fanout
    local q=$1 extra=$2 n=$3
    local qa=""; [ "${q}" -gt 0 ] && qa="--max-queue ${q}"
    "${SCRIPT_DIR}/launch_testbed.sh" --mode federated --fanout "${n}" --xrm --upstream \
        ${qa} --dtm-upstream-extra "${extra}" 2>&1 \
        | grep -E "ready|ERROR|TIMEOUT|DTM upstream args" || true
    wait_pods_ready
}

teardown() {
    "${SCRIPT_DIR}/stop_testbed.sh" > /dev/null 2>&1 || true
    for p in 7001 7005 7006 7007; do sudo fuser -k ${p}/udp 2>/dev/null || true; done
    sleep 10
}

collect() {  # $1 log_dir
    kubectl exec pod-dtm -n "${NAMESPACE}" -- cat /tmp/dtm_upstream.log > "$1/dtm_upstream.log" 2>/dev/null || true
    kubectl exec pod-dtm -n "${NAMESPACE}" -- cat /tmp/dtm_upstream_stderr.log > "$1/dtm_upstream_stderr.log" 2>/dev/null || true
    kubectl exec pod-onm -n "${NAMESPACE}" -- cat /tmp/onm.log > "$1/onm.log" 2>/dev/null || true
}

run_clients() {  # $1 rate  $2 log_dir  $3 run  $4 n_active
    local rate=$1 dir=$2 run=$3 nact=$4 pids=()
    local node_ip
    node_ip=$(kubectl get nodes -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}')
    for ((i=0; i<nact; i++)); do
        local pip; pip=$(get_pod_ip "ndt-$(( i + 1 ))")
        [ -z "${pip}" ] && { echo "    WARNING: no IP for ndt-$((i+1))"; continue; }
        local script="${SCRIPT_DIR}/commands_ndt$(( i % 5 )).txt"
        python3 "${ANALYSIS_DIR}/ndt_event_cli.py" --mode auto --service "${SERVICE}" \
            --ndt-id "$i" --node-ip "${node_ip}" --pod-ip "${pip}" \
            --priority "${NDT_PRIORITIES[$i]}" --rate "${rate}" --duration "${DURATION}" \
            --load-model open --arrival "${ARRIVAL}" --drain "${DRAIN}" \
            --seed $(( run * 1000 + i )) --script "${script}" \
            --log-file "${dir}/ndt${i}.log" > "${dir}/cli${i}.out" 2>&1 &
        pids+=($!)
    done
    for p in "${pids[@]}"; do wait "$p" 2>/dev/null || true; done
}

write_condition() {  # dir run rate queue policy extra n
    python3 - "$@" "${NDT_PRIORITIES[*]}" "${DURATION}" "${DRAIN}" "${ARRIVAL}" "${TAG}" <<'PY'
import json, sys
d, run, rate, q, pol, extra, n, prios, dur, drain, arr, tag = sys.argv[1:13]
json.dump({"run": int(run), "rate_per_tenant": float(rate), "max_queue": int(q),
           "policy": pol, "dtm_extra_args": extra, "fanout": int(n),
           "priorities": [int(x) for x in prios.split()], "duration_s": float(dur),
           "drain_s": float(drain), "arrival": arr, "load_model": "open", "tag": tag,
           "seeds": [int(run) * 1000 + i for i in range(int(n))]},
          open(f"{d}/condition.json", "w"), indent=2)
PY
}

one_condition() {  # run rate queue policy n_active log_dir
    local run=$1 rate=$2 q=$3 pol=$4 nact=$5 dir=$6
    mkdir -p "${dir}"
    local extra; extra=$(policy_args "${pol}")
    echo "  ── run=${run} rate=${rate} K=${q} policy=${pol} N=${FANOUT} active=${nact} extra='${extra}'"
    write_condition "${dir}" "${run}" "${rate}" "${q}" "${pol}" "${extra}" "${FANOUT}"
    launch "${q}" "${extra}" "${FANOUT}"
    python3 "${MONITOR}" --out "${dir}/cpu.csv" --interval 1.0 \
        --duration $(( ${DURATION%.*} + ${DRAIN%.*} + 5 )) & local mon=$!
    run_clients "${rate}" "${dir}" "${run}" "${nact}"
    sleep 3
    kill "${mon}" 2>/dev/null || true
    collect "${dir}"
    python3 "${ANALYSIS_DIR}/queueing_model.py" "${dir}" > "${dir}/queueing_model.txt" 2>&1 || true
    teardown
}

mkdir -p "${OUT_DIR}"
echo "Experiment 2 v2 — N=${FANOUT} prios=(${NDT_PRIORITIES[*]}) runs=${RUN_COUNT} D=${DURATION}s"

if [ -n "${RAMP}" ]; then
    read -r -a RAMP_RATES <<< "${RAMP}"
    for run in $(seq 1 "${RUN_COUNT}"); do
        for rate in "${RAMP_RATES[@]}"; do
            one_condition "${run}" "${rate}" 0 fifo 1 "${OUT_DIR}/ramp/run${run}/rate${rate}_queue0_fifo_n${FANOUT}"
        done
    done
    echo "Ramp done → ${OUT_DIR}/ramp"
    exit 0
fi

SUFFIX="_n${FANOUT}${TAG:+_${TAG}}"
for run in $(seq 1 "${RUN_COUNT}"); do
    for pol in "${POLICIES[@]}"; do
        # Per-tenant-buffer policies: the per-tenant bound IS the admission
        # limit, so no shared max-queue is applied (queue0). Otherwise the
        # shared K would still drop the "droppable" tenant before its own
        # bound is reached, re-coupling isolation with priority rank.
        if [[ "${pol}" == *_bounded ]]; then QL=(0); else QL=("${QUEUE_LIST[@]}"); fi
        for q in "${QL[@]}"; do
            for rate in "${RATE_LIST[@]}"; do
                one_condition "${run}" "${rate}" "${q}" "${pol}" "${FANOUT}" \
                    "${OUT_DIR}/run${run}/rate${rate}_queue${q}_${pol}${SUFFIX}"
            done
        done
    done
done
echo "All runs complete → ${OUT_DIR}"
echo "python3 ${ANALYSIS_DIR}/experiment_2_v2_results.py --logs ${OUT_DIR} --out ${OUT_DIR}/results"
