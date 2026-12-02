# Copyright (C) 2026 Xavier Calle-Heredia, Xavier Hesselbach
# Universitat Politècnica de Catalunya (UPC)
# SPDX-License-Identifier: GPL-3.0-or-later
"""
experiment_2_v2_results.py — analysis for run_experiment2_v2.sh.

Design choices that answer the TNSM review:
  * Full accounting per tenant and run: sent = ACK + DISCARDED + EXPIRED +
    FAILED + TIMEOUT + UNRESOLVED (+ UNKNOWN). Any mismatch is flagged.
    Latency statistics are reported on ACKed commands AND the share of
    censored (UNRESOLVED/TIMEOUT) commands is reported next to them, so a
    low mean wait can never hide commands that were never served.
  * Nominal vs realized send rate per tenant (from <log>.summary.json).
  * Run-level dispersion: every statistic is first computed per run, then
    aggregated across runs as mean ± 95 % CI (Student t, n = #runs).
  * Capacity of the command path: ACK throughput in the emission window,
    dispatcher utilization (busy fraction from DTM records), effective
    service time E[S] and μ = 1/E[S].
  * Host vs architecture limits: host CPU (mean, max core) and the DTM
    upstream busiest-thread CPU from cpu.csv.
  * Fairness: Jain's index over per-tenant ACK throughput normalized by
    offered rate.

Usage:
  python3 experiment_2_v2_results.py --logs /tmp/exp2v2 --out /tmp/exp2v2/results
"""
import argparse
import glob
import json
import math
import os
import re
from pathlib import Path
from typing import Dict, List

import numpy as np
import pandas as pd

try:
    from scipy import stats as _stats
except Exception:  # pragma: no cover
    _stats = None

STATUSES = ["ACK", "DISCARDED", "EXPIRED", "FAILED", "TIMEOUT", "UNRESOLVED", "UNKNOWN"]
COND_RE = re.compile(r"rate(?P<rate>[\d.]+)_queue(?P<q>\d+)_(?P<pol>[a-z_]+?)_n(?P<n>\d+)(?:_(?P<tag>.+))?$")


def jsonl(path: str) -> List[dict]:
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


def pct(v, q):
    return float(np.percentile(v, q)) if len(v) else np.nan


def ci95(x: List[float]):
    x = [v for v in x if v == v and not math.isinf(v)]
    n = len(x)
    if n == 0:
        return np.nan, np.nan, 0
    m = float(np.mean(x))
    if n == 1:
        return m, np.nan, 1
    s = float(np.std(x, ddof=1))
    t = _stats.t.ppf(0.975, n - 1) if _stats else 1.96
    return m, t * s / math.sqrt(n), n


def condition_meta(d: Path) -> dict:
    meta = {}
    if (d / "condition.json").exists():
        meta = json.load(open(d / "condition.json"))
    m = COND_RE.match(d.name)
    if m:
        meta.setdefault("rate_per_tenant", float(m["rate"]))
        meta.setdefault("max_queue", int(m["q"]))
        meta.setdefault("policy", m["pol"])
        meta.setdefault("fanout", int(m["n"]))
        meta.setdefault("tag", m["tag"] or "")
    run = re.search(r"run(\d+)", str(d))
    meta.setdefault("run", int(run.group(1)) if run else 0)
    meta.setdefault("tag", "")
    return meta


def analyse_dir(d: Path):
    meta = condition_meta(d)
    tenants, summ = [], {}
    for sp in glob.glob(str(d / "ndt[0-9]*.log.summary.json")):
        s = json.load(open(sp))
        summ[int(s["ndt_id"])] = s
    dtm = jsonl(str(d / "dtm_upstream.log"))
    done = [r for r in dtm if r.get("tag") == "DTM_UPSTREAM_DONE"]
    dtm_wait: Dict[int, List[float]] = {}
    for r in done:
        if "wait_ms" in r:
            dtm_wait.setdefault(int(r["ndt_id"]), []).append(float(r["wait_ms"]))

    t_start = min((s["t_start_ns"] for s in summ.values()), default=None)
    window = max((s["emission_window_s"] for s in summ.values()), default=np.nan)

    for lp in sorted(glob.glob(str(d / "ndt[0-9]*.log"))):
        i = int(re.findall(r"ndt(\d+)\.log$", lp)[0])
        rows = jsonl(lp)
        recs = [r for r in rows if "your_status" in r]
        late = sum(1 for r in rows if r.get("record") == "LATE_REPLY")
        cnt = {k: 0 for k in STATUSES}
        for r in recs:
            cnt[r["your_status"] if r["your_status"] in cnt else "UNKNOWN"] += 1
        s = summ.get(i, {})
        sent = s.get("sent", len(recs))
        acked = [r for r in recs if r["your_status"] == "ACK"]
        w = np.array([r["wait_ms"] for r in acked], float)
        e2e = np.array([r["e2e_ms"] for r in acked], float)
        censored = cnt["UNRESOLVED"] + cnt["TIMEOUT"]
        tenants.append({
            **{k: meta.get(k) for k in ("run", "policy", "rate_per_tenant", "max_queue", "fanout", "tag")},
            "ndt": i,
            "priority": s.get("priority"),
            "nominal_rate": s.get("nominal_rate"),
            "realized_rate": s.get("realized_rate"),
            "load_model": s.get("load_model"),
            "sent": sent,
            **{k.lower(): v for k, v in cnt.items()},
            "late_replies": late,
            "accounting_ok": sent == sum(cnt.values()),
            "ack_frac": cnt["ACK"] / sent if sent else np.nan,
            "drop_frac": (cnt["DISCARDED"] + cnt["EXPIRED"]) / sent if sent else np.nan,
            "censored_frac": censored / sent if sent else np.nan,
            "ack_tput": cnt["ACK"] / window if window == window and window > 0 else np.nan,
            "wait_mean_ms": float(w.mean()) if len(w) else np.nan,
            "wait_p50_ms": pct(w, 50), "wait_p95_ms": pct(w, 95), "wait_p99_ms": pct(w, 99),
            "e2e_mean_ms": float(e2e.mean()) if len(e2e) else np.nan,
            "dtm_wait_mean_ms": float(np.mean(dtm_wait.get(i, [np.nan]))),
            "dtm_wait_p95_ms": pct(dtm_wait.get(i, []), 95),
        })

    # condition-level: capacity / utilization / CPU
    cond = {k: meta.get(k) for k in ("run", "policy", "rate_per_tenant", "max_queue", "fanout", "tag")}
    ok_done = [r for r in done if r.get("ok")]
    busy = 0.0
    eff = []
    srt = sorted((r for r in done if "t_fwd_ns" in r), key=lambda r: r["t_fwd_ns"])
    for a, b in zip(srt, srt[1:]):
        if b["t_rx_ns"] <= a["t_done_ns"]:
            eff.append((b["t_fwd_ns"] - a["t_fwd_ns"]) / 1e9)
    if srt:
        busy = sum((r["t_done_ns"] - r["t_fwd_ns"]) for r in srt) / 1e9
        span = (srt[-1]["t_done_ns"] - srt[0]["t_fwd_ns"]) / 1e9
    else:
        span = np.nan
    ES = float(np.mean(eff)) if eff else np.nan
    in_win = [r for r in ok_done if t_start and r["t_done_ns"] <= t_start + window * 1e9]
    snaps = [r for r in dtm if r.get("tag") == "DTM_QUEUE_SNAPSHOT"]
    cond.update({
        "offered_agg": sum(t["realized_rate"] or 0 for t in tenants),
        "ack_tput_agg": len(in_win) / window if window == window and window > 0 else np.nan,
        "ES_ms": ES * 1e3 if ES == ES else np.nan,
        "mu_cmd_s": 1.0 / ES if ES and ES == ES else np.nan,
        "utilization": busy / span if span and span == span and span > 0 else np.nan,
        "qsize_max": max((s.get("qsize", 0) for s in snaps), default=np.nan),
        "stale_acks": sum(1 for r in dtm if r.get("tag") == "DTM_UPSTREAM_STALE_ACK"),
        "ack_timeouts": sum(1 for r in dtm if r.get("tag") == "DTM_UPSTREAM_ACK_TIMEOUT"),
        "accounting_ok": all(t["accounting_ok"] for t in tenants),
    })
    cond["rho"] = cond["offered_agg"] / cond["mu_cmd_s"] if cond["mu_cmd_s"] == cond["mu_cmd_s"] else np.nan
    # Jain fairness over normalized ACK throughput
    x = [t["ack_tput"] / t["realized_rate"] for t in tenants
         if t["realized_rate"] and t["ack_tput"] == t["ack_tput"]]
    cond["jain"] = (sum(x) ** 2 / (len(x) * sum(v * v for v in x))) if x and sum(x) > 0 else np.nan
    cpu_p = d / "cpu.csv"
    if cpu_p.exists():
        c = pd.read_csv(cpu_p)
        if len(c):
            cond.update({
                "host_cpu_mean": c["host_cpu_pct"].mean(),
                "host_cpu_maxcore_p95": c["host_cpu_max_core_pct"].quantile(.95),
                "dtm_cpu_mean": c.get("dtm_cpu_pct", pd.Series([np.nan])).mean(),
                "dtm_thread_max_p95": c.get("dtm_upstream_thread_max_pct", pd.Series([np.nan])).quantile(.95),
                "mininet_cpu_mean": c.get("mininet_cpu_pct", pd.Series([np.nan])).mean(),
            })
    return tenants, cond


def aggregate(df: pd.DataFrame, keys: List[str], cols: List[str]) -> pd.DataFrame:
    out = []
    for k, g in df.groupby(keys, dropna=False):
        row = dict(zip(keys, k if isinstance(k, tuple) else (k,)))
        for c in cols:
            m, h, n = ci95(g[c].tolist())
            row[f"{c}"] = m
            row[f"{c}_ci95"] = h
        row["n_runs"] = g["run"].nunique()
        out.append(row)
    return pd.DataFrame(out)


def plots(ts: pd.DataFrame, cs: pd.DataFrame, out: Path) -> None:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    plt.rcParams.update({"font.family": "serif", "font.size": 10, "axes.grid": True,
                         "grid.alpha": .25, "axes.spines.top": False, "axes.spines.right": False})
    colors = ['#0072B2', '#E69F00', '#009E73', '#D55E00', '#CC79A7', '#56B4E9']
    (out / "png").mkdir(exist_ok=True, parents=True)
    (out / "pdf").mkdir(exist_ok=True, parents=True)
    for (n, q, tag), sub in ts.groupby(["fanout", "max_queue", "tag"], dropna=False):
        pols = sorted(sub["policy"].unique())
        for metric, ylab, logy in (("ack_frac", "ACK share of sent", False),
                                   ("wait_p95_ms", "p95 wait of ACKed (ms)", True)):
            fig, axes = plt.subplots(1, len(pols), figsize=(3.2 * len(pols), 2.8), sharey=True, squeeze=False)
            for ax, pol in zip(axes[0], pols):
                g = sub[sub.policy == pol]
                for j, (ndt, gg) in enumerate(g.groupby("ndt")):
                    gg = gg.sort_values("rate_per_tenant")
                    x = gg["rate_per_tenant"] * n
                    ax.errorbar(x, gg[metric], yerr=gg[f"{metric}_ci95"], marker="o", ms=3,
                                capsize=2, color=colors[j % len(colors)] if n <= 6 else None,
                                label=f"ndt-{ndt} (p={int(gg['priority'].iloc[0])})" if n <= 6 else None)
                ax.set_title(pol)
                ax.set_xlabel("offered load (cmd/s, aggregate)")
                if logy:
                    ax.set_yscale("log")
            axes[0][0].set_ylabel(ylab)
            if n <= 6:
                axes[0][-1].legend(fontsize=7)
            fig.tight_layout()
            stem = f"{metric}_n{n}_q{q}{'_' + tag if tag else ''}"
            fig.savefig(out / "png" / f"{stem}.png", dpi=250)
            fig.savefig(out / "pdf" / f"{stem}.pdf")
            plt.close(fig)
    # capacity curve
    fig, ax = plt.subplots(figsize=(3.6, 2.8))
    for j, (pol, g) in enumerate(cs.groupby("policy")):
        g = g.sort_values("offered_agg")
        ax.errorbar(g["offered_agg"], g["ack_tput_agg"], yerr=g["ack_tput_agg_ci95"], marker="o",
                    ms=3, capsize=2, label=pol, color=colors[j % len(colors)])
    lim = np.nanmax(cs["offered_agg"]) if len(cs) else 1
    ax.plot([0, lim], [0, lim], ":", color="grey", lw=.8)
    ax.set_xlabel("offered load (cmd/s)")
    ax.set_ylabel("ACK throughput (cmd/s)")
    ax.legend(fontsize=7)
    fig.tight_layout()
    fig.savefig(out / "png" / "capacity_curve.png", dpi=250)
    fig.savefig(out / "pdf" / "capacity_curve.pdf")
    plt.close(fig)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--logs", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--no-plots", action="store_true")
    a = ap.parse_args()
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)

    dirs = sorted({Path(p).parent for p in glob.glob(os.path.join(a.logs, "**", "ndt0.log"), recursive=True)})
    T, C = [], []
    for d in dirs:
        t, c = analyse_dir(d)
        T += t
        C.append(c)
    if not T:
        raise SystemExit("no runs found")
    tdf, cdf = pd.DataFrame(T), pd.DataFrame(C)
    tdf.to_csv(out / "per_run_tenant.csv", index=False)
    cdf.to_csv(out / "per_run_condition.csv", index=False)

    keys = ["policy", "rate_per_tenant", "max_queue", "fanout", "tag"]
    tcols = ["realized_rate", "ack_frac", "drop_frac", "censored_frac", "ack_tput",
             "wait_mean_ms", "wait_p50_ms", "wait_p95_ms", "wait_p99_ms", "dtm_wait_mean_ms"]
    ts = aggregate(tdf, keys + ["ndt", "priority"], tcols)
    ccols = [c for c in ["offered_agg", "ack_tput_agg", "ES_ms", "mu_cmd_s", "rho", "utilization",
                         "qsize_max", "jain", "host_cpu_mean", "host_cpu_maxcore_p95",
                         "dtm_cpu_mean", "dtm_thread_max_p95", "mininet_cpu_mean"] if c in cdf]
    cs = aggregate(cdf, keys, ccols)
    ts.to_csv(out / "summary_tenant.csv", index=False)
    cs.to_csv(out / "summary_condition.csv", index=False)

    bad = tdf[~tdf["accounting_ok"]]
    print(f"{len(dirs)} condition-runs, {tdf['run'].nunique()} runs. "
          f"Accounting mismatches: {len(bad)}")
    if len(bad):
        print(bad[["run", "policy", "rate_per_tenant", "ndt", "sent"] + [s.lower() for s in STATUSES]].to_string())
    with pd.option_context("display.width", 200, "display.max_columns", 30):
        print("\nPer-tenant (mean ± CI95 over runs):")
        print(ts[keys + ["ndt", "realized_rate", "ack_frac", "ack_frac_ci95", "censored_frac",
                         "wait_mean_ms", "wait_mean_ms_ci95", "wait_p95_ms", "n_runs"]]
              .round(3).to_string(index=False))
        print("\nPer-condition:")
        print(cs[keys + [c for c in ("offered_agg", "ack_tput_agg", "mu_cmd_s", "rho", "utilization",
                                      "jain", "host_cpu_mean", "dtm_thread_max_p95") if c in cs]]
              .round(3).to_string(index=False))
    if not a.no_plots:
        plots(ts, cs, out)
        print(f"\nfigures → {out}/png, {out}/pdf")


if __name__ == "__main__":
    main()
