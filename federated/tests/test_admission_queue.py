# SPDX-License-Identifier: GPL-3.0-or-later
"""Unit tests for DTM AdmissionQueue (priority / fifo / drr, droppability,
per-tenant bounds). Run:  python3 -m pytest tests/ -q   (or python3 tests/test_admission_queue.py)
"""
import os
import sys
from collections import Counter

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "DTM"))
import dtm  # noqa: E402

dtm.log_event = lambda *a, **k: None  # silence logging


def _item(eid, ndt):
    return {"event_id": eid, "ndt_id": ndt}


def _push(q, eid, ndt, prio):
    return q.push(_item(eid, ndt), prio, eid, "XR", "t", ndt_id=ndt)


def _drain_all(q):
    out = []
    while True:
        b = q.drain_up_to(1)
        if not b:
            return out
        out.append(b[0])


def test_priority_order():
    q = dtm.AdmissionQueue(0, 60, False)
    for i, (n, p) in enumerate([(3, 70), (0, 10), (2, 50), (1, 30)]):
        _push(q, f"e{i}", n, p)
    assert [it["ndt_id"] for it in _drain_all(q)] == [0, 1, 2, 3]


def test_fifo_order_and_tail_drop():
    q = dtm.AdmissionQueue(2, 60, True)
    assert _push(q, "a", 0, 10) and _push(q, "b", 3, 70)
    assert not _push(q, "c", 0, 10)            # tail drop hits everyone
    assert q.last_drop_reason == "tail_drop"
    assert [it["event_id"] for it in _drain_all(q)] == ["a", "b"]


def test_legacy_droppability_is_priority_rank():
    q = dtm.AdmissionQueue(1, 60, False)
    _push(q, "x", 0, 10)
    assert _push(q, "y", 2, 50)                # p<60 admitted beyond K
    assert not _push(q, "z", 3, 70)            # p>=60 dropped
    assert q.last_drop_reason == "prio_drop"


def test_droppable_tenants_decoupled_from_priority():
    q = dtm.AdmissionQueue(1, 60, False, droppable_tenants={1})
    _push(q, "x", 0, 10)
    assert _push(q, "y", 3, 70)                # lowest priority but not droppable
    assert not _push(q, "z", 1, 30)            # droppable although high priority
    assert q.last_drop_reason == "tenant_drop"


def test_drr_equal_share_under_backlog():
    q = dtm.AdmissionQueue(0, 60, False, policy="drr")
    for t in range(4):
        for k in range(100):
            _push(q, f"{t}-{k}", t, 10 * (t + 1))
    first = [it["ndt_id"] for it in _drain_all(q)[:40]]
    assert Counter(first) == {0: 10, 1: 10, 2: 10, 3: 10}
    # FIFO within a tenant
    q2 = dtm.AdmissionQueue(0, 60, False, policy="drr")
    for k in range(5):
        _push(q2, f"0-{k}", 0, 10)
    assert [it["event_id"] for it in _drain_all(q2)] == [f"0-{k}" for k in range(5)]


def test_drr_weights():
    q = dtm.AdmissionQueue(0, 60, False, policy="drr", tenant_weights={0: 3, 1: 1})
    for t in (0, 1):
        for k in range(200):
            _push(q, f"{t}-{k}", t, 10)
    first = Counter(it["ndt_id"] for it in _drain_all(q)[:80])
    assert first[0] == 60 and first[1] == 20


def test_drr_fractional_weights_terminate():
    q = dtm.AdmissionQueue(0, 60, False, policy="drr", tenant_weights={0: 0.25})
    _push(q, "a", 0, 10)
    assert [it["event_id"] for it in _drain_all(q)] == ["a"]


def test_tenant_bounds_and_mark_done():
    q = dtm.AdmissionQueue(0, 60, False, tenant_bounds={2: 2}, policy="drr")
    assert _push(q, "a", 2, 50) and _push(q, "b", 2, 50)
    assert not _push(q, "c", 2, 50)
    assert q.last_drop_reason == "tenant_bound_exceeded"
    _drain_all(q)
    assert not _push(q, "d", 2, 50)            # still pending until mark_done
    q.mark_done(2)
    assert _push(q, "e", 2, 50)


def test_peek_and_snapshot_all_policies():
    for pol in ("priority", "fifo", "drr"):
        q = dtm.AdmissionQueue(0, 60, False, policy=pol)
        _push(q, "a", 0, 10)
        _push(q, "b", 1, 30)
        assert q.peek_ids() == {"a", "b"}
        snap = q.snapshot()
        assert snap["qsize"] == 2 and snap["queued_by_tenant"] == {"0": 1, "1": 1}


def test_parse_tenant_map():
    assert dtm.parse_tenant_map('{"0": 4, "1": 2}') == {0: 4.0, 1: 2.0}
    assert dtm.parse_tenant_map("0:4,1:2") == {0: 4.0, 1: 2.0}
    assert dtm.parse_tenant_map("") == {}


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
            print("ok", name)
