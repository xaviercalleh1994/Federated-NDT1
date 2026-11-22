# Copyright (C) 2026 Xavier Calle-Heredia, Xavier Hesselbach
# Universitat Politècnica de Catalunya (UPC)
# SPDX-License-Identifier: GPL-3.0-or-later
"""
queueing_model.py — analytic reference for the DTM upstream dispatcher.

The DTM upstream dispatch loop is a single server that serves one command
at a time (forward to ONM, wait for its ACK, broadcast): a single-server
queue with non-preemptive service. With open-loop Poisson clients it is an
M/G/1 queue, so the measured per-tenant waits can be checked against
closed-form predictions instead of being presented as a bare observation:

  * FIFO  (Pollaczek–Khinchine):   W = λ E[S²] / (2 (1-ρ))
  * Strict non-preemptive priority (Cobham), class k (1 = highest):
        W_k = W0 / ((1-σ_{k-1}) (1-σ_k)),   W0 = Σ_i λ_i E[S²] / 2,
        σ_k = Σ_{i≤k} ρ_i.
    Class k is STABLE iff σ_k < 1. If σ_k ≥ 1 its wait grows without
    bound for the duration of the run (starvation) — this is the
    falsifiable prediction: a class predicted stable that shows growing
    backlog, or a class predicted unstable that does not, would
    contradict the model (or reveal a dispatcher bug).
  * DRR with per-tenant buffer K_i (unit cost, N backlogged tenants):
        worst-case wait ≲ K_i · Σ_j w_j / w_i · S_max   (for equal
        weights: N · K_i · S), and each backlogged tenant receives
        throughput μ · w_i / Σ_j w_j (μ = 1/E[S]).

Inputs are taken from a run directory (one condition): per-tenant offered
rates from the client summaries (<ndtX.log>.summary.json) and the effective
service-time moments from DTM_UPSTREAM_DONE records (t_fwd → next dispatch
of the dispatcher thread, which includes the broadcast overhead).

Usage:
  python3 queueing_model.py RUN_DIR [--policy priority|fifo|drr]
                                    [--bounds '{"0":4,...}'] [--weights ...]
"""
import argparse
import glob
import json
import os
import re
import statistics as st
from typing import Dict, List


def _jsonl(path: str) -> List[dict]:
    out = []
    if not os.path.exists(path):
        return out
    with open(path, errors="replace") as f:
        for line in f:
            i = line.find("{")
            if i < 0:
                continue
            try:
                out.append(json.loads(line[i:]))
            except Exception:
                pass
    return out


def service_moments(dtm_rows: List[dict]) -> Dict[str, float]:
    """Effective service time of the dispatcher = time from forwarding a
    command to forwarding the next one, measured only for back-to-back
    dispatches (next command already queued), so that idle time is not
    counted. Falls back to service_ms (fwd→ACK) if t_fwd_ns is absent."""
    done = sorted((r for r in dtm_rows if r.get("tag") == "DTM_UPSTREAM_DONE"),
                  key=lambda r: r.get("t_fwd_ns") or r.get("t_done_ns"))
    eff: List[float] = []
    for a, b in zip(done, done[1:]):
        if "t_fwd_ns" not in a or "t_fwd_ns" not in b:
            continue
        if b["t_rx_ns"] <= a["t_done_ns"]:        # b was waiting → busy period
            eff.append((b["t_fwd_ns"] - a["t_fwd_ns"]) / 1e9)
    if not eff:
        eff = [float(r.get("service_ms", r.get("queue_ms", 0))) / 1e3
               for r in done if r.get("service_ms") is not None]
    if not eff:
        return {"n": 0, "ES": float("nan"), "ES2": float("nan")}
    es = st.fmean(eff)
    es2 = st.fmean(x * x for x in eff)
    return {"n": len(eff), "ES": es, "ES2": es2,
            "p95": sorted(eff)[int(0.95 * (len(eff) - 1))]}


def arrival_scv(dtm_rows: List[dict]) -> float:
    """Squared coefficient of variation of inter-arrival times AT THE DTM
    (aggregate of all tenants). 1.0 for Poisson; > 1 if the client/agent
    path batches datagrams (e.g. CPU contention on a small host)."""
    rx = sorted(r["t_rx_ns"] for r in dtm_rows if r.get("tag") == "DTM_UPSTREAM_RX")
    g = [(b - a) / 1e9 for a, b in zip(rx, rx[1:])]
    if len(g) < 10:
        return float("nan")
    m = st.fmean(g)
    return (st.pstdev(g) / m) ** 2 if m > 0 else float("nan")


def predict(lam: Dict[int, float], prio: Dict[int, int], ES: float, ES2: float,
            policy: str, bounds: Dict[int, int] = None,
            weights: Dict[int, float] = None,
            ca2: float = 1.0) -> Dict[int, dict]:
    """M/G/1 predictions, plus a G/G/1 (Kingman-type) correction that
    scales the residual-work term by (c_a² + c_s²)/(1 + c_s²) using the
    measured arrival SCV c_a² — exact for FIFO in heavy traffic, a
    standard approximation for the priority classes."""
    tenants = sorted(lam)
    cs2 = ES2 / (ES * ES) - 1.0 if ES > 0 else 0.0
    f = (ca2 + cs2) / (1.0 + cs2) if ca2 == ca2 else 1.0
    rho = {t: lam[t] * ES for t in tenants}
    out: Dict[int, dict] = {}
    if policy == "fifo":
        R = sum(rho.values())
        W = (sum(lam.values()) * ES2 / (2 * (1 - R))) if R < 1 else float("inf")
        for t in tenants:
            out[t] = {"rho_i": rho[t], "sigma": R, "stable": R < 1,
                      "W_mg1_ms": W * 1e3, "W_gg1_ms": W * f * 1e3}
        return out
    if policy == "priority":
        W0 = sum(lam.values()) * ES2 / 2
        order = sorted(tenants, key=lambda t: (prio[t], t))
        sig_prev = 0.0
        for t in order:
            sig = sig_prev + rho[t]
            stable = sig < 1
            W = W0 / ((1 - sig_prev) * (1 - sig)) if stable else float("inf")
            out[t] = {"rho_i": rho[t], "sigma": sig, "stable": stable,
                      "W_mg1_ms": W * 1e3, "W_gg1_ms": W * f * 1e3}
            sig_prev = sig
        return out
    if policy == "drr":
        weights = weights or {}
        mu = 1.0 / ES
        wsum = sum(weights.get(t, 1.0) for t in tenants)
        for t in tenants:
            share = mu * weights.get(t, 1.0) / wsum
            K = (bounds or {}).get(t)
            bound = (K * wsum / weights.get(t, 1.0) * ES * 1e3) if K else float("inf")
            out[t] = {"rho_i": rho[t], "fair_share_cmd_s": share,
                      "backlogged": lam[t] > share,
                      "W_bound_ms": bound}
        return out
    raise ValueError(policy)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("run_dir")
    ap.add_argument("--policy", default="")
    ap.add_argument("--bounds", default="")
    ap.add_argument("--weights", default="")
    a = ap.parse_args()

    dtm = _jsonl(os.path.join(a.run_dir, "dtm_upstream.log"))
    ctx = dtm[0] if dtm else {}
    policy = a.policy or ctx.get("sched_policy") or (
        "fifo" if ctx.get("disable_priorities") else "priority")
    m = service_moments(dtm)

    lam, prio, meas = {}, {}, {}
    for p in sorted(glob.glob(os.path.join(a.run_dir, "ndt[0-9]*.log.summary.json"))):
        s = json.load(open(p))
        t = int(s["ndt_id"])
        lam[t] = float(s["realized_rate"] or 0)
        prio[t] = int(s.get("priority", 50))
    by_t: Dict[int, List[float]] = {}
    for r in dtm:
        if r.get("tag") == "DTM_UPSTREAM_DONE" and "wait_ms" in r:
            by_t.setdefault(int(r["ndt_id"]), []).append(float(r["wait_ms"]))
    for t, v in by_t.items():
        meas[t] = {"W_meas_ms": st.fmean(v),
                   "W_p95_ms": sorted(v)[int(0.95 * (len(v) - 1))], "n": len(v)}

    bounds = {int(k): int(v) for k, v in json.loads(a.bounds).items()} if a.bounds else {}
    weights = {int(k): float(v) for k, v in json.loads(a.weights).items()} if a.weights else {}
    ca2 = arrival_scv(dtm)
    pred = predict(lam, prio, m["ES"], m["ES2"], policy, bounds, weights, ca2)

    print(f"policy={policy}  E[S]={m['ES']*1e3:.2f} ms  "
          f"E[S^2]^0.5={m['ES2']**0.5*1e3:.2f} ms  mu={1/m['ES']:.1f} cmd/s  "
          f"rho_total={sum(lam.values())*m['ES']:.3f}  ca2={ca2:.2f}  (n={m['n']})")
    res = {"policy": policy, "service": m, "arrival_scv": ca2, "tenants": {}}
    for t in sorted(lam):
        row = {"lambda": lam[t], "priority": prio[t], **pred[t], **meas.get(t, {})}
        res["tenants"][t] = row
        print(f"  ndt-{t}: " + "  ".join(
            f"{k}={v:.3f}" if isinstance(v, float) else f"{k}={v}"
            for k, v in row.items()))
    with open(os.path.join(a.run_dir, "queueing_model.json"), "w") as f:
        json.dump(res, f, indent=2, default=str)


if __name__ == "__main__":
    main()
