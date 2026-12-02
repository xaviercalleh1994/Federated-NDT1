# Copyright (C) 2026 Xavier Calle-Heredia, Xavier Hesselbach
# Universitat Politècnica de Catalunya (UPC)
# SPDX-License-Identifier: GPL-3.0-or-later
"""
mock_onm.py — stand-in for the ONM upstream server (Flow 2) used by the
local, Kubernetes-free harness in this folder.

Listens on UDP :7006 for XR_SERVICE_CMD from the DTM upstream, sleeps for
an emulated apply time (lognormal around --apply-ms, which approximates
the two on_ndt.py EXEC round trips the real ONM performs), and sends
XR_SERVICE_ACK back to the DTM on UDP :7007 with the same fields as
onm.py's run_upstream_server().

Only used for local reproduction / regression tests — not deployed.
"""
import argparse
import json
import math
import random
import socket
import time

RX_PORT = 7006
ACK_PORT = 7007


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dtm-ip", default="127.0.0.1")
    ap.add_argument("--apply-ms", type=float, default=12.0,
                    help="median emulated apply time (ms)")
    ap.add_argument("--sigma", type=float, default=0.25,
                    help="lognormal shape parameter (0 = deterministic)")
    ap.add_argument("--seed", type=int, default=1)
    args = ap.parse_args()
    rng = random.Random(args.seed)

    rx = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    rx.bind(("0.0.0.0", RX_PORT))
    tx = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    print(f"[MOCK-ONM] Ready :{RX_PORT} apply~{args.apply_ms}ms", flush=True)

    while True:
        data, _ = rx.recvfrom(65535)
        t0 = time.time_ns()
        ev = json.loads(data)
        if ev.get("type") != "XR_SERVICE_CMD":
            continue
        mu = math.log(max(args.apply_ms, 1e-3))
        d_ms = rng.lognormvariate(mu, args.sigma) if args.sigma > 0 else args.apply_ms
        time.sleep(d_ms / 1000.0)
        t_done = time.time_ns()
        tx.sendto(json.dumps({
            "type": "XR_SERVICE_ACK",
            "event_id": str(ev.get("event_id", "")),
            "ndt_id": ev.get("ndt_id"),
            "service": ev.get("service", ""),
            "ok": True,
            "state": ev.get("payload", {}),
            "apply_ms": round((t_done - t0) / 1e6, 3),
            "t_done_ns": t_done,
        }).encode(), (args.dtm_ip, ACK_PORT))


if __name__ == "__main__":
    main()
