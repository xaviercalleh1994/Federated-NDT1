# Federated NDT Framework
This framework is a Proof-of-Concept (PoC) for the federation of multiple Network Digital Twin (NDT) instances, as proposed by Xavier Calle-Heredia and Xavier Hesselbach (UPC). 

The proposed federation of multiple NDTs is a novel topic that is envisioned as 

## Overview
Currently, the framework is provided with two operational configurations: 
- The federated Mode (1:N) (***Under development and testing***): 
    The framework considers an existing network deployed with Mininet technology, defined as Original Network (ON), which emulates a simple existing network. With this framework it is possible to deploy multiple Mininet replicas of the ON. The framework relies in two manager entities: the Original Network Manager (ONM) and the Digital Twin Manager (DTM).

    - The ONM oversees the ON and receives events intended to modify the topology of the ON. Then, forwards the event towards the DTM.
    - The DTM is the main entity of the system and is in charge of the synchronization of the NDTs. The DTM is decompossed in two agents: the DTM Core is a centralized agent that receives and distribute ON events. While the DTM distributed agents are in charge of implementing each ON event into the NDT.
    ![Framework_architecture_fed](Images/PoC_fed_XR.drawio.png)
- A conventional mode (1:1): this is the currently analyzed configuration in the literature and considers a sinlge NDT instance derived from an ON. This mode will be further analyzed for the inclusion of Extended Reality (XR) services.
![Framework_architecture_fed_11](Images/PoC_11_arch.png)

## Framework Components
The framework relies in a Kubernetes architecture to support the deployment of each component. Therefore, main components deployed as K8s pods are:
- ONM 
- ON
- DTM-core
- XRM-core
- NDT-i:
  - NDT mininet
  - DTM-agent
  - XRM-agent (optional)
  - Generic XR Services (optional)

The ON as well as the NDTs are created from [topology](federated/topology.json) json file. The current topology is shown next:

<img src="Images/mininet_net.png" alt="net_arch" width="60%">

> **A note on XRM support by mode.** XRM (and the XR services it manages) is currently only functional in **`--mode federated`**. Passing `--xrm` to `launch_testbed.sh --mode 1:1` does not add an XRM container to the 1:1 pod — see [Known limitations](#known-limitations) below.

## Requirements

### Single machine (v1.6 — Kubernetes)
| Component | Version |
|-----------|---------|
| Linux | Ubuntu 24.04 / Linux Mint 22.3 |
| Kubernetes | v1.34+ |
| containerd | v2.1+ |
| Calico CNI | any |
| Docker | 24+ (for building images) |
| Python | 3.10+ |
| Open vSwitch | 3.x |
| Mininet | 2.3+ |

Python dependencies (see `requirements.txt`):
- `orjson` — fast JSON serialization in DTM
- `mininet` — network emulation (inside containers)

---

## Repository Structure
This repository includes the necessary files for supporting the experiments including: python scripts, bash scripts, Dockerfiles and yaml files

```
federated-ndt-framework/
└── federated/
    ├── DTM/
    │   ├── dtm.py                  DTM core + distributed agent + upstream (XRM coordination)
    │   └── Dockerfile
    ├── ONM/
    │   ├── onm.py                  ONM logic + CLI + upstream server (XRM coordination)
    │   ├── on_events_gen.py        Automated event injector (Experiment 1)
    │   ├── onm_commands.txt        Default command set
    │   ├── send_events.sh
    │   └── Dockerfile
    ├── XRM/
    │   ├── xrm.py                  XRM core / agent / cli / 1:1 modes
    │   ├── Dockerfile
    │   └── services/
    │       ├── actuator-control/
    │       │   ├── actuator_control.py
    │       │   └── Dockerfile
    │       └── node-scanner/
    │           └── node_scanner.py  (no Dockerfile yet — see Known limitations)
    ├── on_ndt_creation/
    │   ├── on_ndt.py               Mininet keeper (ON + NDT roles)
    │   ├── Dockerfile
    │   └── entrypoint_on.sh
    ├── ndt_deployment/
    │   ├── mininet_ndts/
    │   │   ├── Dockerfile
    │   │   ├── entrypoint.sh
    │   │   ├── launch_ndts.sh
    │   │   ├── restart_ndt.sh      Pod restart + XR service container injection
    │   │   ├── watch_restarts.sh   Host daemon: detects restart signals, calls restart_ndt.sh
    │   │   └── stop_ndts.sh
    │   └── simulated_ndts/
    │       ├── ndt_gen.py          NDT simulator (Exp. 2, standalone)
    │       └── Dockerfile
    ├── topology.json               Default 2-LAN topology
    ├── kubernetes/
    │   ├── namespace.yaml
    │   ├── on-pod.yaml             Pod ON + Service svc-on
    │   ├── onm-pod.yaml            Pod ONM (hostNetwork)
    │   ├── dtm-pod.yaml            Pod DTM core (hostNetwork, federated)
    │   ├── dtm-ndt-pod.yaml        Pod DTM+NDT (1:1 mode — no XRM)
    │   ├── launch_testbed.sh       Full testbed launcher (--xrm, --upstream flags)
    │   ├── stop_testbed.sh         Full testbed stopper
    │   ├── run_experiment1.sh      Automated Experiment 1
    │   ├── run_experiment2.sh      Automated Experiment 2 (XRM coordination)
    │   ├── run_experiment2_bounded.sh  Bounded-admission validation run
    │   └── commands_ndt{0-4}.txt   Per-tenant command scripts for Experiment 2
    └── analysis/
        ├── experiment_1.py / experiment_1_results.py
        ├── experiment_2_results.py
        ├── analyze_queue_operations.py
        └── ndt_event_cli.py        Generic XR service test client
```

---

## Topology files
 
Topology files define the Mininet network structure loaded by the ON and all NDTs. They are JSON files with the following format:
 
```json
{
  "description": "2-LAN topology",
  "backbone": {"nat_ip": "10.0.0.254/24"},
  "lans": [
    {"id": 1, "subnet": "192.168.10", "hosts": 2},
    {"id": 2, "subnet": "192.168.20", "hosts": 2}
  ]
}
```
 
The default topology (`federated/topology.json`) is a 2-LAN topology. The ONM image includes two topology files available at runtime:
- `/app/2lan.json` — 2-LAN topology (default, 2 routers, 4 hosts)
- `/app/3lan.json` — 3-LAN topology (3 routers, 6 hosts)
To add more topology files, copy them to `ONM/` before building the image — the Dockerfile copies all `.json` files from that directory into `/app/`.
 
The topology is shared between the ON and all NDTs via a hostPath volume (`/tmp/ndt-run`) mounted at `/run` inside each pod. When the ONM writes a new topology, all pods read it from the same path.
 
---


## Prepare the environment
### 1. Build Docker images and import into containerd
 
```bash
cd federated-ndt-framework/federated
 
docker build -t dtm:1.0         DTM/
docker build -t onm:1.0         ONM/
docker build -t on-mininet:1.0  on_ndt_creation/
docker build -t ndt-mininet:1.0 ndt_deployment/mininet_ndts/

# Only needed if you plan to use --xrm
docker build -t xrm:1.0 -f XRM/Dockerfile XRM/
docker build -t actuator-control:1.0 \
    -f XRM/services/actuator-control/Dockerfile \
    XRM/services/actuator-control/
```
 
Then import each image into containerd so Kubernetes can use them:
 
```bash
docker save dtm:1.0         | sudo ctr -n k8s.io images import -
docker save onm:1.0         | sudo ctr -n k8s.io images import -
docker save on-mininet:1.0  | sudo ctr -n k8s.io images import -
docker save ndt-mininet:1.0 | sudo ctr -n k8s.io images import -

# Only if using --xrm
docker save xrm:1.0              | sudo ctr -n k8s.io images import -
docker save actuator-control:1.0 | sudo ctr -n k8s.io images import -
```

### 2. Verify images

```bash
sudo crictl images | grep -E "dtm|onm|mininet|xrm|actuator"
```

## Running the Testbed

### Federated mode (1:N)

```bash
cd federated/kubernetes

# Launch testbed with N=2 NDTs
./launch_testbed.sh --mode federated --fanout 2

# Check all pods are Running
kubectl get pods -n ndt
```

Expected pods:
```
ndt-1     2/2     Running   (ndt + dtm-agent)
ndt-2     2/2     Running   (ndt + dtm-agent)
pod-dtm   1/1     Running   
pod-on    1/1     Running   
pod-onm   1/1     Running   
```

You can check containers in each NDT:
```bash
kubectl get pod ndt-1 -n ndt -o jsonpath='{range .spec.containers[*]}{.name}{"\t"}{.image}{"\n"}{end}'
```

Expected containers:
```
ndt	        ndt-mininet:1.0   -> NDT running with mininet
dtm-agent	dtm:1.0           -> DTM distributed agent
```

To start the experiment, you need to run the ONM:
```bash
kubectl exec -it pod-onm -n ndt -- python3 onm.py \
    --proto udp --relay-ip 127.0.0.1 \
    --relay-port 7001 --relay-kind router \
    --on-ip 10.233.85.156 \
    --log-file /tmp/onm.log
```

You can use multiple windows to oversee the ON and each NDT and execute them:
```bash
# Original network:
kubectl exec -it pod-on -n ndt -- bash
```

```bash
# NDT 1:
kubectl exec -it ndt-1 -n ndt -- bash
```

```bash
# NDT 2:
kubectl exec -it ndt-2 -n ndt -- bash
```

In the ON and NDTs pods you can check connectivity between r1 and r2 routers
```bash
mnexec -a $(pgrep -f "mininet:r1") ping -c 3 10.0.0.22
PING 10.0.0.2 (10.0.0.2) 56(84) bytes of data.
64 bytes from 10.0.0.2: icmp_seq=1 ttl=64 time=2.41 ms
64 bytes from 10.0.0.2: icmp_seq=2 ttl=64 time=0.664 ms
64 bytes from 10.0.0.2: icmp_seq=3 ttl=64 time=0.064 ms
```

Then, in the ONM pod you can disable the link just by introducing the comand in the CLI:
```bash
> set r1 r2 down 0 0 1000
[ONM] Applied locally and sent to DTM
> 
```

Chcek again in the ON and NDTs pods the r1-r2 connectivity:
```bash
mnexec -a $(pgrep -f "mininet:r1") ping -c 3 10.0.0.22
ping: connect: Network is unreachable
```

You can restart the link in the ONM:
```bash
> set r1 r2 down 0 0 1000
[ONM] Applied locally and sent to DTM
> 
```

In the ON and NDTs pods you can check connectivity between r1 and r2 routers
```bash
mnexec -a $(pgrep -f "mininet:r1") ping -c 3 10.0.0.22
PING 10.0.0.2 (10.0.0.2) 56(84) bytes of data.
64 bytes from 10.0.0.2: icmp_seq=1 ttl=64 time=2.41 ms
64 bytes from 10.0.0.2: icmp_seq=2 ttl=64 time=0.664 ms
64 bytes from 10.0.0.2: icmp_seq=3 ttl=64 time=0.064 ms
```

## Dynamic Topology Change
 
The ONM supports changing the network topology at runtime without restarting the testbed. When a new topology is applied, the ON and all NDTs reload Mininet with the new configuration simultaneously.
 
### How it works
 
1. The ONM writes the new topology to `/run/topology_config.json` (shared hostPath volume).
2. The ONM sends a `RELOAD` command to the ON via the control API.
3. The ONM sends a `TOPOLOGY_UPDATE` event to the DTM core.
4. The DTM core forwards the `TOPOLOGY_UPDATE` to each NDT's distributed agent.
5. Each DTM agent writes the new topology to `/run/topology_config.json` and sends a `RELOAD` to its local NDT.
6. All Mininet instances restart with the new topology.
### Topology files in the ONM pod
 
The ONM image includes two topology files at `/app/`:
- `/app/2lan.json` — 2-LAN topology (default)
- `/app/3lan.json` — 3-LAN topology
To add a custom topology permanently, copy the JSON file to `ONM/` and rebuild the image:
 
```bash
cp my_topology.json federated/ONM/
docker build -t onm:1.0 federated/ONM/
docker save onm:1.0 | sudo ctr -n k8s.io images import -
```
 
### Applying a topology change
 
In the ONM CLI:
```
> topology /app/3lan.json
[ONM] New topology saved to /run/topology_config.json
[ONM] ON Mininet reloading...
[ONM] ON reload complete (3 LANs ready)
[ONM] TOPOLOGY_UPDATE sent to DTM (3 LANs)
[ONM] Graph reloaded: 14 nodes
```
 
To revert to 2 LANs:
```
> topology /app/2lan.json
```
 
### Verifying the topology change
 
After applying a new topology, verify that the ON and all NDTs reloaded correctly:
 
```bash
# ON — should show 3 LANs
kubectl logs pod-on -n ndt --since=2m | grep -E "TOPO|LAN"
 
# NDT-1 — should show 3 LANs
kubectl logs ndt-1 -n ndt -c ndt --since=2m | grep -E "TOPO|LAN"
 
# NDT-2 — should show 3 LANs
kubectl logs ndt-2 -n ndt -c ndt --since=2m | grep -E "TOPO|LAN"
```
 
Expected output for each:
```
*** [TOPO] Loaded /run/topology_config.json — 3 LANs, 6 hosts
*** LAN 1: 192.168.10.x, 2 hosts
*** LAN 2: 192.168.20.x, 2 hosts
*** LAN 3: 192.168.30.x, 2 hosts
*** [TOPO] Exported topology to /run/topology.json
```
 
To verify connectivity in the new LAN 3 (from inside the ON or any NDT pod):
```bash
mnexec -a $(pgrep -f "mininet:h3_1") ping -c 3 8.8.8.8
PING 8.8.8.8 (8.8.8.8) 56(84) bytes of data.
64 bytes from 8.8.8.8: icmp_seq=1 ttl=113 time=15.2 ms
64 bytes from 8.8.8.8: icmp_seq=2 ttl=113 time=10.9 ms
64 bytes from 8.8.8.8: icmp_seq=3 ttl=113 time=11.4 ms
```

---

## Experiment 1 — Synchronization Metrics vs Federation Size
 
Experiment 1 measures two metrics as a function of the number of NDTs (N):
 
- **L_dispatch** — time for the DTM to fan out one event to all N NDTs (ms)
- **T_conv** — convergence spread: difference between the first and last NDT to apply the event (ms)
Both metrics are reported as mean ± 95% confidence interval across 5 runs.
 
### Running the automated experiment
 
The script `run_experiment1.sh` fully automates the experiment. For each value of N in `{1, 2, 4, 8, 16, 32, 64}` it launches the testbed, injects events via `on_events_gen.py`, collects the DTM log, and stops the testbed. This is repeated 5 times.
 
```bash
cd federated/kubernetes
./run_experiment1.sh
```
 
By default the experiment uses `rate=0.5 ev/s` and `duration=60s` per run (30 events per run). To use more events for more robust statistics:
 
```bash
./run_experiment1.sh --runs 5 --rate 2 --duration 120 --out /tmp/exp1
```
 
| Argument | Default | Description |
|----------|---------|-------------|
| `--runs` | 5 | Number of runs per N value |
| `--rate` | 0.5 | Event injection rate (ev/s) |
| `--duration` | 60 | Duration per run (seconds) |
| `--out` | `/tmp/exp1` | Output directory for logs |
 
The estimated total duration with defaults is approximately 75–90 minutes (35 testbed launches × ~100–150s each). For a quick validation run before the full experiment:
 
```bash
./run_experiment1.sh --runs 1 --duration 20
```
 
Results are saved with the following structure:
```
/tmp/exp1/
  run1/
    1to1/dtm.log
    1to2/dtm.log
    1to4/dtm.log
    1to8/dtm.log
    1to16/dtm.log
    1to32/dtm.log
    1to64/dtm.log
  run2/
    ...
  run5/
    ...
```
 
### Analysing the results
 
Once all runs are complete, run the analysis script. To run the script, some python packages are required within a venv.
 
```bash
python3 -m venv venv 
source venv/bin/activate
pip install numpy pandas matplotlib scipy tabulate 
 
python3 federated/analysis/experiment_1.py \
    --logs /tmp/exp1 \
    --out  /tmp/exp1/results
```

---

## Experiment 2 — XR Service Coordination (XRM)

Experiment 2 exercises the **NDTs-to-ON** direction: every NDT's tenant issues XR service commands concurrently (e.g. move an actuator on the shared Original Network), and the DTM upstream core has to admit, prioritize, and serialize those commands onto the real ON. This is what the XRM (Extended Reality Manager) subsystem exists for.

### XRM architecture

Three agentic layers work together for this flow:

- **XRM Core** (`pod-xrm`, one per federation): lifecycle only — tracks which XR services are deployed on which NDT, and issues `RESTART_NDT` requests when you `deploy`/`stop` a service. It never touches the actual command traffic.
- **XRM distributed agent** (one per NDT pod, container `xrm-agent`): the real entry point for XR commands. Registers with the core every 10s, receives `XR_SERVICE_CMD` from the client, forwards it to the local service process *and* to the DTM upstream core in parallel, and relays the eventual reply back to the client once the DTM broadcasts the outcome.
- **XR service daemons** (one per NDT pod, e.g. container `actuator-control`): stateless workers that only talk to `xrm-agent` (localhost) and `on_ndt.py` (localhost `:6001`). Two exist today:
  - `actuator-control` — applies `move`/`grip`/`release` commands to a stateful node (`h1_1`) in both the local NDT replica and, via the DTM/ONM path, the real ON.
  - `node-scanner` — read-only: `scan_type=all|node|links|actuator` against the local Mininet instance. **Not yet buildable as a container image** (no Dockerfile) — see [Known limitations](#known-limitations).

Command path (client → applied on ON → broadcast back):
```
ndt_event_cli.py (host)
    │  UDP NodePort :31100+ndt_id
    ▼
xrm-agent (pod ndt-i, :8110+ndt_id)
    ├──▶ local service, localhost UDP :9200/:9201 (applies to this NDT's own replica)
    └──▶ DTM upstream core, UDP :7005
              │  AdmissionQueue: priority heap admission + dispatch
              ▼
         ONM upstream, UDP :7006 → applies on the real ON via on_ndt.py:6001
              │  ACK, UDP :7007
              ▼
         DTM broadcasts ON_STATE_UPDATE, UDP :8115+ndt_id, to ALL xrm-agents
    ◀── xrm-agent relays XR_SERVICE_REPLY to the client, UDP :9210+ndt_id
```

### Port reference

| Port | Direction | Purpose |
|---|---|---|
| 8100 | xrm-core → xrm-agent | lifecycle: deploy/stop signal |
| 8101 | xrm-agent → xrm-core | lifecycle: registration + results |
| 8102 / 8103 | xrm-cli ↔ xrm-core | CLI replies / commands |
| 8110+i | client → xrm-agent | `XR_SERVICE_CMD` (pod-internal) |
| 31100+i | NodePort → :8110+i | external access to the above |
| 8115+i | DTM upstream → xrm-agent | `ON_STATE_UPDATE` broadcast |
| 9200 | xrm-agent → actuator-control | localhost only |
| 9201 | xrm-agent → node-scanner | localhost only |
| 7001 | xrm-core → DTM relay | `RESTART_NDT` events |
| 7005 | xrm-agent → DTM upstream | `XR_SERVICE_CMD` forward |
| 7006 / 7007 | DTM ↔ ONM upstream | apply on ON / ACK |
| 9210+i | xrm-agent → client | reply |

*(`i` = 0-based `ndt_id`.)*

### Launching a testbed with XRM

`--xrm` currently only works with `--mode federated`. Add `--upstream` so the ONM and DTM upstream servers start automatically (otherwise you'd have to start them by hand with `kubectl exec`, as shown in [Manual testing](#manual-testing-of-an-xr-service) below):

```bash
cd federated/kubernetes
./launch_testbed.sh --mode federated --fanout 4 --xrm --upstream
kubectl get pods -n ndt
```

Expected NDT pods now have **3 containers** (`ndt`, `dtm-agent`, `xrm-agent`) — the XR service itself is *not* deployed automatically; deploy it explicitly (next section) unless you pass `--upstream` **together with `--xrm` at `launch_ndts.sh` level**, which `run_experiment2.sh` does for you (4 containers from the start: `ndt`, `dtm-agent`, `xrm-agent`, `actuator-control`).

### Manual testing of an XR service

1. **Deploy `actuator-control` on an NDT** via the XRM CLI:
   ```bash
   kubectl exec -it pod-xrm -n ndt -- python3 xrm.py --mode cli
   [XRM-CLI] > list
   [XRM-CLI] > deploy actuator-control ndt-1
   ```
   This updates `/tmp/xrm-state/ndt-0/state.json` and sends `RESTART_NDT` to the DTM relay — the pod is recreated with the new service container attached (takes ~5–15s). Watch it happen:
   ```bash
   tail -f /tmp/watch_restarts.log
   kubectl get pod ndt-1 -n ndt -w
   ```

2. **Send a command from the host**, using the generic client (no `kubectl` needed):
   ```bash
   NODE_IP=$(kubectl get nodes -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}')
   python3 federated/analysis/ndt_event_cli.py \
       --mode cli --service actuator-control --ndt-id 0 --node-ip "${NODE_IP}"
   [ndt-0|actuator-control] > set action=move angle=45 speed=10
     Sending... ACK  e2e=12.4ms  apply=3.1ms
       node: h1_1
   [ndt-0|actuator-control] > get
     ON context (ndt-0):
       your_status: ACK
       ...
   [ndt-0|actuator-control] > quit
   ```
   If you're connecting from inside the cluster (or NodePort UDP is being NAT'd unreliably by Calico), pass `--pod-ip $(kubectl get pod ndt-1 -n ndt -o jsonpath='{.status.podIP}')` to talk to the pod directly instead of through the NodePort.

3. **Check the XRM CLI's view of state** at any point:
   ```bash
   [XRM-CLI] > state ndt-1
     Services: ['actuator-control']
     ON context:
       your_status: ACK
       ...
   ```

### Automated testing — `run_experiment2.sh`

Fully automates a rate × queue-depth × priority-mode sweep, with one client process per NDT running in parallel:

```bash
cd federated/kubernetes
python3 -m venv venv && source venv/bin/activate
pip install numpy pandas matplotlib scipy tabulate

./run_experiment2.sh
# or, narrower/faster for a first check:
./run_experiment2.sh --runs 1 --rate-list "1" --queue-list "4" --out /tmp/exp2_smoke
```

| Argument | Default | Description |
|---|---|---|
| `--runs` | 3 | Repeats per condition (for 95% CI) |
| `--duration` | 60 | Seconds per condition |
| `--out` | `/tmp/exp2` | Output directory |
| `--rate-list` | `"0.5 1 2 4"` | Commands/s per NDT, space-separated |
| `--queue-list` | `"0 2 4 8"` | `AdmissionQueue` max size (`0` = unlimited) |
| `--priority-modes` | `"priority fifo"` | `priority` = heap dispatch, `fifo` = `--disable-priorities` |

Fixed per run: 4 NDTs, service `actuator-control`, per-tenant priorities `10 30 50 70` (ndt-0 highest urgency, ndt-3 lowest). Per condition, the script: launches the testbed with `--xrm --upstream` (+ the queue/priority flags), waits for all 4 containers per pod to be `Ready`, fires all 4 `ndt_event_cli.py --mode auto` clients in parallel for `--duration` seconds, collects every log, prints a quick per-NDT summary, then tears the testbed down and frees UDP ports 7001/7005/7006/7007 before the next condition.

Results land under `<OUT>/run<N>/rate<R>_queue<Q>_<mode>/{ndt0..3.log, dtm_upstream.log, onm.log, dtm_agent_ndt<1..4>.log}`. Analyse with:
```bash
python3 federated/analysis/experiment_2_results.py --logs /tmp/exp2 --out /tmp/exp2/results
```

### Bounded-admission validation — `run_experiment2_bounded.sh`

The DTM's `AdmissionQueue` exposes an optional **per-tenant backlog bound** (`--tenant-bounds '{"<ndt_id>": <max_pending>}'`), independent of the shared queue depth `K` — intended to cap how long an *always-admitted* (non-droppable) tenant can be made to wait under sustained contention from higher-priority traffic. This script isolates exactly that condition (defaults: `rate=150 queue=4 target-ndt=2 bound=8`):

```bash
./run_experiment2_bounded.sh
./run_experiment2_bounded.sh --runs 5 --bound 8 --target-ndt 2 --out /tmp/exp2_bounded_std8
```

It launches the baseline testbed, then swaps the auto-started DTM for one restarted with `--tenant-bounds` attached, runs the clients, and reports how many `tenant_bound_exceeded` events actually fired.

> **Superseded in v2.2** — use `run_experiment2_v2.sh --policies "priority_bounded drr_bounded"` (open-loop client). Original note: **this mechanism does not engage with the closed-loop client.** `ndt_event_cli.py` is a *synchronous* client: it blocks on each command's reply before sending the next one, so a tenant's in-flight request count never exceeds 1. No `--bound` value can trigger `tenant_bound_exceeded` under this client. Validating the bound requires an **open-loop load generator** (a client that keeps sending at the target rate regardless of pending replies) — not implemented yet.

### Revised methodology (v2.2) — `run_experiment2_v2.sh`

v2.2 replaces the closed-loop client for saturation studies and adds a fair-queueing baseline. **Results obtained with `run_experiment2.sh` at rates above the dispatcher capacity should not be reused** — see *Accounting artefacts of the closed-loop client* below.

What changed:

| Component | Change |
|---|---|
| `ndt_event_cli.py` | `--load-model open` (Poisson/periodic arrivals independent of replies), `--timeout`, `--drain`, `--seed`; statuses `UNRESOLVED` (censored at end) and `LATE_REPLY` records; `<log>.summary.json` with nominal vs **realized** rate and full accounting |
| `dtm.py --mode upstream` | `--sched-policy priority\|fifo\|drr`, `--tenant-weights`, `--droppable-tenants` (droppability decoupled from priority), `--queue-deadline-ms` (`EXPIRED`), `DTM_QUEUE_SNAPSHOT` every second, ACKs matched by `event_id`, failed applies reported as `FAILED` (not `ACK`), drops notified only to the origin agent |
| `launch_testbed.sh` | `--dtm-upstream-extra "..."` pass-through (maps accept `0:4,1:4` to avoid nested quoting) |
| `monitor_resources/sample_cpu.py` | host CPU, max core, per-component CPU, busiest DTM-upstream thread |
| `analysis/experiment_2_v2_results.py` | per-run accounting check, run-level mean ± 95 % CI, capacity, utilization, Jain fairness, CPU |
| `analysis/queueing_model.py` | M/G/1 (P-K, Cobham) and G/G/1-corrected predictions, DRR bound, per condition |
| `tests/local_flow2/` | Kubernetes-free harness: real DTM + XRM agents + clients, mock ONM |

```bash
# 1) capacity of the Flow-2 command path (single tenant ramp)
./run_experiment2_v2.sh --ramp "20 40 60 80 100 140 200" --runs 3 --out /tmp/exp2v2
# 2) policy sweep, N=4, open loop, 5 runs
./run_experiment2_v2.sh --runs 5 --duration 120 --rate-list "5 10 15 20 25 30" \
    --policies "priority fifo drr_bounded priority_bounded" --queue-list "8" --out /tmp/exp2v2
# 3) droppability decoupled from priority / weighted DRR protecting the critical tenant
./run_experiment2_v2.sh --policies priority --droppable "1" --tag drop1 --out /tmp/exp2v2
./run_experiment2_v2.sh --policies wdrr_bounded --weights "0:3,1:1,2:1,3:1" --out /tmp/exp2v2
# 4) scale of contention
./run_experiment2_v2.sh --fanout 16 --rate-list "2 4 6" --out /tmp/exp2v2_n16
# analyse
python3 ../analysis/experiment_2_v2_results.py --logs /tmp/exp2v2 --out /tmp/exp2v2/results
```

For `*_bounded` policies the per-tenant buffer (`--tenant-bound`, default 4) is the only admission limit (`queue0`).

#### Local reproduction without Kubernetes

```bash
cd federated/tests/local_flow2
./run_local.sh /tmp/l2/x --rate 25 --queue 0 --policy drr --duration 40 \
    --dtm-extra "--tenant-bounds 0:4,1:4,2:4,3:4" --client-extra "--load-model open"
python3 summarize.py /tmp/l2/x
python3 ../../analysis/queueing_model.py /tmp/l2/x
python3 ../test_admission_queue.py          # scheduler unit tests
```
(Uses fixed per-NDT ports on one host, so N ≤ 5 locally. On a small host the arrival process seen by the DTM is burstier than Poisson; `queueing_model.py` reports the measured c_a² and a G/G/1-corrected prediction.)

#### Accounting artefacts of the closed-loop client (pre-v2.2)

Reproduced with the harness above (original code, rate 150, K=4, apply ≈ 12 ms):

1. **Orphans.** `ndt_event_cli.py` abandons a command after 30 s and sends the next one, but the abandoned command stays in the DTM heap and may be served much later. Starved tenants therefore accumulate several queued commands although "one is in flight". This is how qsize exceeds K with four blocking clients, and why the droppable tenant only starts being dropped after ≈ 60 s at K=4 (later at K=8): Table III's > 99.99 % drop rates at K=4/8 are produced by orphans, not by the nominal load.
2. **Censoring.** `TIMEOUT` commands were excluded from latency statistics, biasing the starved tenant's mean wait downward. The K-dependence of that wait is driven by orphan accumulation and by end-of-run drain (orphans served after the other clients stopped).
3. **Nominal ≠ realized rate.** The closed-loop rate is capped by the round trip (≈ 38 cmd/s per tenant locally vs nominal 150).
4. **Stale ACKs.** After one ONM ACK timeout, the late ACK was attributed to the next command (no `event_id` check) and every later ACK stayed shifted by one. Timed-out applies were also reported to the tenant as `ACK`.

---

## Known limitations

- **`--mode 1:1 --xrm` does not deploy XRM.** The 1:1 pod manifest (`dtm-ndt-pod.yaml`) has no XRM container defined; `--xrm` is silently ignored in this mode. XRM only works with `--mode federated`.
- **`node-scanner` has no Dockerfile yet.** The service is fully implemented (`XRM/services/node-scanner/node_scanner.py`) and listed as a known service in `xrm.py`, but `deploy node-scanner <ndt>` will fail at pod-restart time because no `node-scanner:1.0` image exists. To use it, add a Dockerfile mirroring `XRM/services/actuator-control/Dockerfile` (swap the script name) and build/import the image first.
- **`--tenant-bounds` needs the open-loop client** (`--load-model open`, v2.2) to engage; with the legacy closed-loop client a tenant never has more than one tracked command in flight.
- If you launch `--xrm` **without** `--upstream` at the `launch_testbed.sh` level (i.e. you start ONM/DTM upstream by hand), pre-writing a service into `/tmp/xrm-state/ndt-<id>/state.json` directly via a shell one-liner risks producing invalid JSON if you're not careful with quoting inside `echo` — prefer the XRM CLI's `deploy` command, or Python's `json.dump()`, over hand-rolled `echo "{...}"` writes.