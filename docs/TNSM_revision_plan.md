# TNSM-2026-12428 — revision plan (code v2.2)

Maps every reviewer comment to (a) what changed in the code, (b) what must be
re-measured on the cluster, (c) what changes in the paper. "Local" numbers
come from `federated/tests/local_flow2` (real DTM + XRM agents + clients,
mock ONM with ≈12 ms apply, 2-core sandbox). They show the mechanisms, they
are **not** paper results: every number in the paper has to come from the cluster.

## 0. Finding that changes the paper's central result

Table III and the "fast death / slow death" regimes were produced by the
closed-loop client, not by the scheduler alone (reproduced locally with the
original v2.1 code):

* `ndt_event_cli.py` gives up after 30 s and sends a new command, but the
  abandoned command stays in the DTM heap → **orphans**. Starved tenants
  accumulate several queued commands, so qsize exceeds K although each client
  "has one in flight". At K=4 the droppable tenant is admitted (and starves)
  for ≈60 s, then is dropped once orphans fill the queue: hence > 99.99 % drop
  at depths where Algorithm 1's discard branch is unreachable for 4 blocking
  clients (exactly R5-C1).
* TIMEOUT commands were excluded from the wait statistics (R5-C2): the starved
  tenant's mean wait is biased downward, and its K-dependence
  (2.1 → 15.0 → 2.8 s) follows orphan accumulation and end-of-run drain, not
  admission (R1-Q4, R5-C7).
* Realized rate ≈ 38 cmd/s per tenant vs nominal 150 (R1-Q2, R4-1, R5-C4).
* Separate bug: ACKs were not matched by event_id, and a timed-out apply was
  reported as ACK.

**Consequence:** Experiment 2 must be re-run with the open-loop client
(`run_experiment2_v2.sh`). The paper should not re-use the old Table III,
Figs. 6–8 or the two-regime narrative.

## 1. New contribution framing (answers R1-1/Q1, R1-3, R5-C9, R5-C5)

Old framing: "strict priority starves low-priority tenants" (expected from
Algorithm 1, hence not a contribution).

Proposed framing: *an open-loop, accounting-complete evaluation of multi-tenant
coordination policies for the DTM command path, validated against queueing
theory, which identifies which policy isolates which tenant*:

1. Measured capacity μ of the Flow-2 command path (ramp) and why it is far below
   the 2,000 events/s of Flow 1 [25]: Flow 2 is a single server with one ONM
   round trip per command, while Flow 1 is fire-and-forget fan-out (R1-Q3, R2-4).
2. Strict priority **matches Cobham's M/G/1 priority model**, including the
   stability boundary σ_k < 1. That boundary is the falsifiable prediction:
   class k must starve iff σ_k ≥ 1 (R1-Q1 "what would falsify").
3. Per-tenant buffers turn unbounded delay into **bounded delay + explicit
   rejection**. DRR + per-tenant buffer K_i gives equal service shares and a
   worst-case wait ≈ N·K_i·E[S]. Locally: bound 209 ms, measured p95 ≈ 197 ms.
4. Weighted DRR protects the critical tenant (telesurgery) without starving the
   others. Locally, weights 3:1:1:1: ndt-0 ACK 94 %, mean wait 54 ms; others
   65–67 % with bounded wait. A queue deadline gives an SLA view: every ACKed
   command meets the deadline, and the rest are explicit `EXPIRED` (R5-C10).

## 2. Comment-by-comment

| # | Comment | Code (v2.2) | Re-measure on cluster | Paper |
|---|---|---|---|---|
| R1-1, Q1, R5-C9 | Starvation is analytically entailed, not new | `queueing_model.py` (P-K, Cobham, G/G/1 correction, DRR bound) | all sweeps | Reframe (§1). Present starvation as model validation; add a Related-Work paragraph on scheduling theory (Cobham 1954; Kleinrock Vol. II; DRR, Shreedhar & Varghese 1996; WFQ, Demers et al. 1989) |
| R1-2, Q2, R4-1, R5-C4 | Closed loop invalidates saturation; realized rates | `--load-model open`, `summary.json` (nominal vs realized) | main sweep | New Exp-2 setup text; table of realized vs nominal rates |
| R1-Q3, R2-4 | 2,000 ev/s vs ~50 % ACK | `--ramp`, `ack_tput_agg`, `mu_cmd_s`, utilization | ramp ×3 runs | Capacity subsection + capacity curve; explain Flow 1 vs Flow 2 |
| R1-Q4, R5-C7 | Non-monotonic wait in K; dispersion | run-level CI95 in `experiment_2_v2_results.py` | ≥5 runs | Explain orphan artefact in the response letter; new figures with CI |
| R1-3 | No remedy/fair baseline | `--sched-policy drr`, `--tenant-weights`, `--tenant-bounds` (now engages), `--queue-deadline-ms` | policies: priority, fifo, priority_bounded, drr_bounded, wdrr_bounded | New results subsection "Isolation policies" |
| R1-Q6, R5-C5 | Droppable = lowest priority; threshold never varied | `--droppable-tenants` | `--droppable "1"` (critical ndt-0 highest, never droppable); vary K list | Separate admission state from rank; or narrow the claim |
| R1-5, Q5, R5-C3 | F_sync cannot measure conflict-freedom | — (no conflict detection) | optional: compare replica states via `SNAPSHOT` at the end of Exp 1 | Redefine F_sync as delivery/apply completeness; drop "correctness decoupled from timing"; state the consistency model (eventual, last-writer by DTM order) and note that XR commands are applied locally before ON confirmation |
| R1-4, R2-1, R5-C8 | Single node, 2014 desktop | `sample_cpu.py` (host, max core, DTM thread) | CPU in every run; if possible a multi-node run (kind/kubeadm 2 nodes) | Report the CPU split: if the DTM thread is pegged while cores are idle, the limit is architectural |
| R4-2 | Only N=4 in contention | priorities auto-spread for any N | `--fanout 16`, `--fanout 32` (≥3 runs) | Scale figure |
| R5-C2, R3-3 | Unresolved commands / pending at end | `UNRESOLVED`, `LATE_REPLY`, accounting check | — | Define statuses; per-tenant accounting table |
| R5-C6 | FIFO per-tenant outcomes; FIFO admission rule | per-tenant output for all policies | — | State FIFO = tail drop for all tenants; per-tenant FIFO table |
| R5-C14 | Wait > E2E inconsistency | client `e2e_ms` now always measured by the client clock; DTM `wait_ms`/`service_ms` separated | — | Define: wait = DTM rx→forward; service = forward→ACK; E2E = client create→reply |
| R3-4 | Fig. 3 shows consistency check / rescheduling not implemented | — | — | Remove or mark as future in Fig. 3 |
| R2-2, R4-3, R4-4 | Simple substrate / XR is key-value | — | optional: larger Mininet topology (3lan.json) | Limitations; rename "XR service" → "XR control-plane actuator commands"; do not claim media streaming |
| R2-3 | CODECO comparison | — | — | Table of orchestration primitives vs CODECO |
| R5-C10 | SLA evaluation | `--queue-deadline-ms` | deadline sweep (e.g. 50/150/500 ms) | Deadline-satisfaction metric per tenant |
| R3-1/2/5/6/7, R5-C11–13, R2-5 | Figures, naming, typos, acronyms | — | — | Editorial pass (DTM Core, NDTs-to-ON, "Fig.", ONM/DT-RAN/PoC, Algorithm-1 threshold, Fig. 1 labels, Fig. 2 typos, cite Fig. 8) |

## 3. Cluster run order (suggested)

```bash
cd federated/kubernetes
# rebuild images so the pods carry the new dtm.py / xrm.py
./run_experiment2_v2.sh --ramp "20 40 60 80 100 140 200" --runs 3 --out ~/exp2v2      # μ
# choose per-tenant rates so aggregate load spans ρ≈0.3–1.6 given μ
./run_experiment2_v2.sh --runs 5 --duration 120 --rate-list "<grid>" \
   --policies "priority fifo priority_bounded drr_bounded" --queue-list "2 4 8" --out ~/exp2v2
./run_experiment2_v2.sh --runs 5 --policies wdrr_bounded --weights "0:3,1:1,2:1,3:1" --rate-list "<grid>" --out ~/exp2v2
./run_experiment2_v2.sh --runs 5 --policies priority --droppable "1" --tag drop1 --rate-list "<grid>" --out ~/exp2v2
./run_experiment2_v2.sh --runs 5 --policies priority --deadline-ms 150 --tag dl150 --rate-list "<grid>" --out ~/exp2v2
./run_experiment2_v2.sh --runs 3 --fanout 16 --rate-list "<grid/4>" --policies "priority drr_bounded" --out ~/exp2v2_n16
python3 ../analysis/experiment_2_v2_results.py --logs ~/exp2v2 --out ~/exp2v2/results
```

Images: `dtm.py` and `xrm.py` are baked into the `dtm:1.0`/`xrm:1.0` images, so they
must be rebuilt and re-imported into containerd before running (see README
"Build Docker images").

## 4. Target venue

With the re-run, policies, model and CPU split, the paper addresses the
substantive points of R1/R5, so a fresh TNSM submission (declaring the earlier
rejection) is defensible. If the cluster re-run or multi-node evaluation is not
feasible, target Computer Networks / JNSM or IEEE Access.
