# Copyright (C) 2026 Xavier Calle-Heredia, Xavier Hesselbach
# Universitat Politècnica de Catalunya (UPC)
# SPDX-License-Identifier: GPL-3.0-or-later
"""
sample_cpu.py — host-level CPU / memory sampler for experiment runs.

On the single-node cluster all pod processes are visible from the host,
so one sampler separates "the architecture is saturated" (the DTM
dispatcher thread is the bottleneck, host has idle cores) from "the
workstation is saturated" (all cores busy) — reviewer comments R1.4 / C8.

Writes a CSV with one row per interval:
  ts, host_cpu_pct, host_cpu_max_core_pct, load1, mem_used_pct,
  then for every tracked component (dtm, onm, xrm, on_ndt, client, mininet):
  <name>_cpu_pct (sum over matching processes, 100 = one full core),
  <name>_nproc
and a per-thread row set for the DTM upstream process (to show whether
the single dispatch thread is pegged): dtm_thread_max_pct.

Usage:
  python3 sample_cpu.py --out cpu.csv [--interval 1.0] [--duration 0]
"""
import argparse
import csv
import os
import time

try:
    import psutil
except ImportError:  # pragma: no cover
    raise SystemExit("pip install psutil")

GROUPS = {
    "dtm":     ("dtm.py",),
    "onm":     ("onm.py",),
    "xrm":     ("xrm.py",),
    "service": ("actuator_control.py", "node_scanner.py"),
    "on_ndt":  ("on_ndt.py",),
    "client":  ("ndt_event_cli.py",),
    "mininet": ("mininet", "ovs-vswitchd", "ovsdb-server"),
}


def classify(p: "psutil.Process") -> str:
    try:
        cmd = " ".join(p.cmdline())
    except Exception:
        return ""
    for g, pats in GROUPS.items():
        if any(x in cmd for x in pats):
            return g
    return ""


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--interval", type=float, default=1.0)
    ap.add_argument("--duration", type=float, default=0.0)
    a = ap.parse_args()

    procs = {}
    thr_prev = {}
    psutil.cpu_percent(percpu=True)
    t_end = time.time() + a.duration if a.duration > 0 else None
    cols = ["ts", "host_cpu_pct", "host_cpu_max_core_pct", "load1", "mem_used_pct"]
    for g in GROUPS:
        cols += [f"{g}_cpu_pct", f"{g}_nproc"]
    cols += ["dtm_upstream_thread_max_pct"]
    with open(a.out, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(cols)
        while t_end is None or time.time() < t_end:
            time.sleep(a.interval)
            per = psutil.cpu_percent(percpu=True)
            agg = {g: [0.0, 0] for g in GROUPS}
            seen = set()
            for p in psutil.process_iter():
                seen.add(p.pid)
                if p.pid not in procs:
                    g = classify(p)
                    procs[p.pid] = (p, g)
                    if g:
                        try:
                            p.cpu_percent(None)
                        except Exception:
                            pass
                    continue
                pp, g = procs[p.pid]
                if not g:
                    continue
                try:
                    agg[g][0] += pp.cpu_percent(None)
                    agg[g][1] += 1
                except Exception:
                    pass
            for pid in list(procs):
                if pid not in seen:
                    procs.pop(pid, None)
            # per-thread CPU of DTM upstream processes
            thr_max = 0.0
            for pid, (pp, g) in procs.items():
                if g != "dtm":
                    continue
                try:
                    if "upstream" not in " ".join(pp.cmdline()):
                        continue
                    for th in pp.threads():
                        key = (pid, th.id)
                        tot = th.user_time + th.system_time
                        if key in thr_prev:
                            thr_max = max(thr_max, 100.0 * (tot - thr_prev[key]) / a.interval)
                        thr_prev[key] = tot
                except Exception:
                    pass
            row = [round(time.time(), 3), round(sum(per) / len(per), 1),
                   round(max(per), 1), round(os.getloadavg()[0], 2),
                   round(psutil.virtual_memory().percent, 1)]
            for g in GROUPS:
                row += [round(agg[g][0], 1), agg[g][1]]
            row += [round(thr_max, 1)]
            w.writerow(row)
            f.flush()


if __name__ == "__main__":
    main()
