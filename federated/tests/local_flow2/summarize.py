# SPDX-License-Identifier: GPL-3.0-or-later
"""Quick per-tenant accounting for one local (or cluster) Exp-2 run dir.

Reads ndt*.log (client) and dtm_upstream.log (DTM) and prints, per tenant:
sent, ACK, DISCARDED, TIMEOUT, unresolved, realized send rate, mean/p95 wait
of ACKed commands, and — from the DTM side — how many commands were still
in the DTM queue/service after the client had already given up on them
("orphans").
"""
import glob
import json
import os
import re
import sys
from collections import defaultdict


def load_jsonl(path):
    out = []
    with open(path, errors="replace") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            m = line.find("{")
            if m < 0:
                continue
            try:
                out.append(json.loads(line[m:]))
            except Exception:
                pass
    return out


def main(d):
    dtm = load_jsonl(os.path.join(d, "dtm_upstream.log")) if os.path.exists(
        os.path.join(d, "dtm_upstream.log")) else []
    done_t = {}
    drops = defaultdict(int)
    for r in dtm:
        tag = r.get("tag") or r.get("event") or ""
        if "DTM_UPSTREAM_DONE" in json.dumps(r)[:200] or tag == "DTM_UPSTREAM_DONE":
            done_t[r.get("event_id")] = r.get("t_done_ns")
    print(f"{'ten':<4}{'sent':>7}{'ack':>7}{'disc':>7}{'exp':>6}{'fail':>5}{'tmo':>6}{'unres':>6}"
          f"{'r_real':>8}{'w_mean':>9}{'w_p95':>9}{'orphan':>7}{'late':>6}")
    for p in sorted(glob.glob(os.path.join(d, "ndt[0-9]*.log"))):
        i = int(re.findall(r"ndt(\d+)\.log", p)[0])
        allrows = load_jsonl(p)
        late = sum(1 for r in allrows if r.get("record") == "LATE_REPLY")
        rows = [r for r in allrows if "your_status" in r]
        if not rows:
            continue
        st = defaultdict(int)
        for r in rows:
            st[r["your_status"]] += 1
        t0 = min(r["t_sent_ns"] for r in rows)
        t1 = max(r["t_sent_ns"] for r in rows)
        rreal = (len(rows) - 1) / ((t1 - t0) / 1e9) if t1 > t0 else float("nan")
        waits = sorted(r["wait_ms"] for r in rows if r["your_status"] == "ACK")
        wm = sum(waits) / len(waits) if waits else float("nan")
        w95 = waits[int(0.95 * (len(waits) - 1))] if waits else float("nan")
        orphans = sum(1 for r in rows if r["your_status"] == "TIMEOUT"
                      and r["event_id"] in done_t)
        unres = st.get("UNRESOLVED", 0)
        print(f"{i:<4}{len(rows):>7}{st['ACK']:>7}{st['DISCARDED']:>7}{st['EXPIRED']:>6}{st['FAILED']:>5}"
              f"{st['TIMEOUT']:>6}{unres:>6}{rreal:>8.1f}{wm:>9.1f}{w95:>9.1f}{orphans:>7}{late:>6}")


if __name__ == "__main__":
    main(sys.argv[1])
