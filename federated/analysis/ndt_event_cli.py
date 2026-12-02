# Copyright (C) 2026 Xavier Calle-Heredia, Xavier Hesselbach
# Universitat Politècnica de Catalunya (UPC)
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program. If not, see <https://www.gnu.org/licenses/>.
"""
Authors: Xavier Calle-Heredia & Xavier Hesselbach
Date: 2026-04-08

ndt_event_cli.py — Generic NDT XR Service Client
--------------------------------------------------
External client that sends commands to any XR service deployed in
an NDT pod. Connects to xrm-agent via NodePort. Does not require
kubectl — runs on the host or experiment VM.

The client is service-agnostic: it sends key=val fields to the
xrm-agent which routes them to the appropriate service process.

Flow
----
  ndt-event-cli (host)
      ↓ UDP NodePort :8110+ndt_id
  xrm-agent (pod ndt-i)
      ↓ localhost → service process
  actuator-control / node-scanner / ...
      ↓
  xrm-agent → DTM upstream (priority queue)
      ↓
  ONM → ON (h1_1)
      ↓
  DTM broadcast → xrm-agents
      ↓
  ndt-event-cli ← XR_SERVICE_REPLY

Modes
-----
cli:
  Interactive prompt. Operator types commands manually.

  Commands:
    set key=val [key=val ...]
        Send XR_SERVICE_CMD to the service.
        Example (actuator): set action=move angle=45 speed=10
        Example (scanner):  set scan_type=all
                            set scan_type=node node=r1
                            set scan_type=links
                            set scan_type=actuator

    get
        Request current ON context from xrm-agent.

    quit / exit
        Exit the CLI.

auto:
  Automated experiment mode. Sends commands at a given rate
  for a given duration. All replies are logged with full metrics.

  Designed to run in parallel for N NDTs:
    for i in 0 1 2 3; do
        python3 ndt_event_cli.py \\
            --mode auto --service actuator-control \\
            --ndt-id $i --node-ip 10.4.47.50 \\
            --rate 2 --duration 60 --priority 50 \\
            --log-file /tmp/exp2/ndt${i}.log &
    done
    wait

  Command script file (--script):
    Lines of key=val pairs:
      action=move angle=45 speed=10
      action=grip status=busy
      action=release status=idle

Metrics logged per command (auto mode)
---------------------------------------
  {
    "event_id":    "...",
    "ndt_id":      N,
    "service":     "actuator-control",
    "your_status": "ACK|QUEUED|DISCARDED|TIMEOUT",
    "t_create_ns": ...,
    "t_sent_ns":   ...,
    "t_reply_ns":  ...,
    "e2e_ms":      ...,    # t_reply_ns - t_create_ns
    "send_ms":     ...,    # t_sent_ns - t_create_ns
    "wait_ms":     ...,    # t_reply_ns - t_sent_ns
    "apply_ms":    ...,    # time to apply on ON (from DTM/ONM)
    "state":       {...},  # ON state after apply
  }

Ports
-----
  8110+ndt_id  tx to xrm-agent (NodePort)
  9210+ndt_id  rx replies from xrm-agent (local ephemeral)
"""
import json
import os
import time
import uuid
import socket
import argparse
import random
import threading
from typing import Dict, List, Optional, Tuple

# ── Constants ────────────────────────────────────────────────
XRM_AGENT_BASE_PORT = 8110   # xrm-agent pod internal port base (+ ndt_id)
REPLY_BASE_PORT     = 9210   # local reply port base (+ ndt_id)
TIMEOUT_S           = 30.0   # max wait for reply
LOG_FILE_DEFAULT    = "/tmp/ndt_event_cli.log"


# ─────────────────────────────────────────────────────────────
# Logging
# ─────────────────────────────────────────────────────────────

_log_file: str = LOG_FILE_DEFAULT
_log_lock       = threading.Lock()


def log_result(data: dict) -> None:
    line = json.dumps(data)
    with _log_lock:
        try:
            with open(_log_file, "a") as f:
                f.write(line + "\n")
        except Exception:
            pass


# ─────────────────────────────────────────────────────────────
# UDP client
# ─────────────────────────────────────────────────────────────

class XrmAgentClient:
    """
    UDP client for any XR service via xrm-agent NodePort.
    Sends XR_SERVICE_CMD and waits for XR_SERVICE_REPLY.
    One instance per NDT — each binds its own reply port.

    Two ways to send:
      send_cmd()   — blocking (closed loop): waits for the reply or
                     `timeout` seconds.
      send_async() — non-blocking (open loop): returns immediately; the
                     reply is delivered to `on_reply(event_id, msg)` from
                     the rx thread.
    Replies that arrive after send_cmd() already gave up are counted in
    `late_replies` and passed to `on_late` (if set) so that analysis can
    see commands that were still served after the client timed out.
    """
    def __init__(self, node_ip: str, ndt_id: int,
                 service: str,
                 agent_port: Optional[int] = None,
                 pod_ip: Optional[str] = None,
                 timeout: float = TIMEOUT_S,
                 reply_port: Optional[int] = None) -> None:
        # pod_ip: connect directly to pod via Calico (bypasses NodePort)
        # node_ip: fallback via NodePort (may be blocked by Calico UDP NAT)
        self._node_ip    = pod_ip if pod_ip else node_ip
        self._ndt_id     = ndt_id
        self._service    = service
        self._agent_port = agent_port or (XRM_AGENT_BASE_PORT + ndt_id)
        self._reply_port = reply_port or (REPLY_BASE_PORT + ndt_id)
        self._timeout    = timeout if timeout and timeout > 0 else None

        self._tx_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._rx_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._rx_sock.setsockopt(
            socket.SOL_SOCKET, socket.SO_RCVBUF, 8 * 1024 * 1024)
        self._rx_sock.setsockopt(
            socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._rx_sock.bind(("0.0.0.0", self._reply_port))
        self._rx_sock.settimeout(1.0)

        # FIX (2026-11): the outgoing-interface lookup used to run on
        # every send_cmd() call (an extra socket + connect per command).
        self._client_ip = self._discover_client_ip()

        # Pending replies: event_id → {event, result} (blocking) or
        # event_id → {cb} (async)
        self._pending:      dict = {}
        self._pending_lock  = threading.Lock()
        self._abandoned:    set  = set()   # timed-out blocking sends
        self.late_replies   = 0
        self.on_late        = None         # callable(event_id, msg, t_ns)
        self._closed        = False

        threading.Thread(target=self._rx_loop,
                         name=f"cli-rx-{ndt_id}", daemon=True).start()

    @staticmethod
    def _discover_client_ip() -> str:
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.connect(("8.8.8.8", 80))
            ip = s.getsockname()[0]
            s.close()
            return ip
        except Exception:
            return "127.0.0.1"

    def _rx_loop(self) -> None:
        while not self._closed:
            try:
                data, _ = self._rx_sock.recvfrom(65535)
            except socket.timeout:
                continue
            except Exception:
                if self._closed:
                    return
                continue
            t_rx = time.time_ns()
            try:
                msg = json.loads(data)
            except Exception:
                continue
            event_id = str(msg.get("event_id", ""))
            with self._pending_lock:
                entry = self._pending.pop(event_id, None)
                late = entry is None and event_id in self._abandoned
                if late:
                    self._abandoned.discard(event_id)
                    self.late_replies += 1
            if entry is not None:
                entry["t_rx_ns"] = t_rx
                entry["result"] = msg
                if "cb" in entry:
                    entry["cb"](event_id, msg, t_rx)
                else:
                    entry["event"].set()
            elif late and self.on_late:
                self.on_late(event_id, msg, t_rx)

    def _build(self, event_id: str, fields: dict, priority: int,
               t_create: int) -> bytes:
        return json.dumps({
            "type":        "XR_SERVICE_CMD",
            "event_id":    event_id,
            "service":     self._service,
            "ndt_id":      self._ndt_id,
            "priority":    priority,
            "t_create_ns": t_create,
            "reply_port":  self._reply_port,
            "reply_ip":    self._client_ip,
            "payload":     fields,
        }).encode()

    def send_async(self, fields: dict, priority: int, t_create_ns: int,
                   on_reply) -> Tuple[str, int]:
        """Open-loop send. Returns (event_id, t_sent_ns)."""
        event_id = uuid.uuid4().hex[:16]
        with self._pending_lock:
            self._pending[event_id] = {"cb": on_reply, "result": None}
        cmd = self._build(event_id, fields, priority, t_create_ns)
        t_sent = time.time_ns()
        self._tx_sock.sendto(cmd, (self._node_ip, self._agent_port))
        return event_id, t_sent

    def abandon(self, event_id: str) -> bool:
        """Stop waiting for an async command (returns False if it
        already resolved). A reply arriving later counts as late."""
        with self._pending_lock:
            if self._pending.pop(event_id, None) is None:
                return False
            self._abandoned.add(event_id)
            return True

    def send_cmd(self, fields: dict,
                 priority: int = 50,
                 t_create_ns: Optional[int] = None) -> dict:
        """
        Send XR_SERVICE_CMD to xrm-agent and wait for reply.
        Returns result dict with full latency metrics.
        """
        event_id  = uuid.uuid4().hex[:16]
        t_create  = t_create_ns or time.time_ns()
        ev        = threading.Event()
        entry     = {"event": ev, "result": None}

        with self._pending_lock:
            self._pending[event_id] = entry

        cmd = self._build(event_id, fields, priority, t_create)
        t_sent = time.time_ns()
        self._tx_sock.sendto(cmd, (self._node_ip, self._agent_port))

        ev.wait(timeout=self._timeout)

        with self._pending_lock:
            if self._pending.pop(event_id, None) is not None:
                # Gave up. NOTE: the command is NOT withdrawn from the
                # DTM queue — it may still be served later ("orphan").
                self._abandoned.add(event_id)
        result  = entry.get("result")
        t_reply = entry.get("t_rx_ns") or time.time_ns()
        return _make_record(event_id, self._ndt_id, self._service,
                            t_create, t_sent, t_reply, result)

    def close(self) -> None:
        self._closed = True
        try:
            self._tx_sock.close()
            self._rx_sock.close()
        except Exception:
            pass


def _make_record(event_id: str, ndt_id: int, service: str,
                 t_create: int, t_sent: int, t_reply: int,
                 result: Optional[dict],
                 status_if_none: str = "TIMEOUT") -> dict:
    rec = {
        "event_id":    event_id,
        "ndt_id":      ndt_id,
        "service":     service,
        "t_create_ns": t_create,
        "t_sent_ns":   t_sent,
        "t_reply_ns":  t_reply,
        "send_ms":     round((t_sent  - t_create) / 1e6, 3),
    }
    if result is None:
        rec.update({
            "your_status": status_if_none,
            "reason":      "",
            "e2e_ms":      round((t_reply - t_create) / 1e6, 3),
            "wait_ms":     round((t_reply - t_sent)   / 1e6, 3),
            "apply_ms":    None,
            "state":       {},
        })
        return rec
    rec.update({
        "your_status": result.get("your_status", "UNKNOWN"),
        "reason":      result.get("reason", ""),
        # client-side e2e (create -> reply received) is always used, so
        # every status is measured with the same clock and definition.
        "e2e_ms":      round((t_reply - t_create) / 1e6, 3),
        "agent_e2e_ms": result.get("e2e_ms"),
        "wait_ms":     round((t_reply - t_sent)   / 1e6, 3),
        "apply_ms":    result.get("apply_ms"),
        "state":       result.get("state", {}),
    })
    return rec


    def get_context(self) -> dict:
        """Request current ON context from xrm-agent."""
        event_id = uuid.uuid4().hex[:16]
        ev       = threading.Event()

        with self._pending_lock:
            self._pending[event_id] = {"event": ev, "result": None}

        cmd = json.dumps({
            "type":       "XR_SERVICE_GET",
            "event_id":   event_id,
            "service":    self._service,
            "ndt_id":     self._ndt_id,
            "reply_port": self._reply_port,
        }).encode()

        self._tx_sock.sendto(cmd, (self._node_ip, self._agent_port))
        ev.wait(timeout=5.0)

        with self._pending_lock:
            entry = self._pending.pop(event_id, {})

        result = entry.get("result")
        return result.get("context", {}) if result else {}

    def close(self) -> None:
        self._tx_sock.close()
        self._rx_sock.close()


# ─────────────────────────────────────────────────────────────
# CLI mode
# ─────────────────────────────────────────────────────────────

def run_cli(args: argparse.Namespace) -> None:
    client = XrmAgentClient(args.node_ip, args.ndt_id,
                            args.service, args.agent_port,
                            pod_ip=args.pod_ip, timeout=args.timeout)

    target = args.pod_ip if args.pod_ip else args.node_ip
    print(f"[NDT-CLI ndt_id={args.ndt_id}] "
          f"service={args.service}")
    print(f"  → {target}:{client._agent_port}  "
          f"reply :{client._reply_port}")
    print("  Commands:")
    print("    set key=val [key=val ...]")
    print("      actuator: set action=move angle=45 speed=10")
    print("      scanner:  set scan_type=all")
    print("                set scan_type=node node=r1")
    print("                set scan_type=links")
    print("                set scan_type=actuator")
    print("    get   — show current ON context")
    print("    quit\n")

    while True:
        try:
            line = input(f"[ndt-{args.ndt_id}|{args.service}] > ").strip()
        except EOFError:
            break
        if not line:
            continue

        parts = line.split()
        cmd   = parts[0].lower()

        if cmd in ("quit", "exit"):
            break

        elif cmd == "get":
            ctx = client.get_context()
            if ctx:
                print(f"  ON context (ndt-{args.ndt_id}):")
                for k, v in ctx.items():
                    print(f"    {k}: {v}")
            else:
                print("  (no ON context yet)")

        elif cmd == "set":
            if len(parts) < 2:
                print("  Usage: set key=val [key=val ...]")
                continue
            fields = _parse_kv(parts[1:])
            if not fields:
                continue
            print(f"  Sending...", end=" ", flush=True)
            result = client.send_cmd(fields, priority=args.priority)
            status = result["your_status"]
            e2e    = result["e2e_ms"]
            apply  = result["apply_ms"]
            print(f"{status}  e2e={e2e}ms  apply={apply}ms")
            if result.get("state"):
                for k, v in result["state"].items():
                    if k not in ("event_id", "ndt_id", "service",
                                 "t_applied_ns", "t_create_ns"):
                        print(f"    {k}: {v}")
        else:
            print("  Unknown command. Use: set / get / quit")

    client.close()
    print(f"[NDT-CLI ndt_id={args.ndt_id}] Bye.")


# ─────────────────────────────────────────────────────────────
# Auto mode — experiment
# ─────────────────────────────────────────────────────────────

def run_auto(args: argparse.Namespace) -> None:
    """
    Automated experiment mode.

    --load-model closed (legacy): one command in flight; the next command
        is sent after the reply (or after --timeout) and the configured
        --rate is only an upper bound. The REALIZED rate is reported in
        the summary. Caveat: a command abandoned on timeout stays in the
        DTM queue ("orphan"); its late reply is logged as LATE_REPLY.
    --load-model open (recommended for saturation studies): commands are
        emitted on an independent arrival process (--arrival poisson |
        periodic) at --rate, regardless of replies. Commands still
        outstanding --drain seconds after the end of the emission window
        are logged as UNRESOLVED (censored), never silently dropped.

    Besides the per-command JSONL log, a summary is written to
    <log-file>.summary.json with nominal vs realized send rate and the
    full status accounting (sent = Σ statuses + unresolved).
    """
    global _log_file
    _log_file = args.log_file
    rng = random.Random(args.seed if args.seed is not None
                        else (os.getpid() ^ time.time_ns()))

    timeout = args.timeout
    if args.load_model == "open" and args.timeout_open is not None:
        timeout = args.timeout_open
    client = XrmAgentClient(args.node_ip, args.ndt_id,
                            args.service, args.agent_port,
                            pod_ip=args.pod_ip, timeout=timeout)

    commands = _load_commands(args.script) if args.script \
               else _default_commands(args.service)

    counts: Dict[str, int] = {}
    counts_lock = threading.Lock()

    def _account(rec: dict) -> None:
        with counts_lock:
            counts[rec["your_status"]] = counts.get(rec["your_status"], 0) + 1
        log_result(rec)

    def _on_late(event_id: str, msg: dict, t_rx: int) -> None:
        log_result({
            "event_id": event_id, "ndt_id": args.ndt_id,
            "record": "LATE_REPLY", "late_status": msg.get("your_status"),
            "reason": msg.get("reason", ""), "t_reply_ns": t_rx,
            "t_create_ns": msg.get("t_create_ns"),
        })
    client.on_late = _on_late

    print(f"[NDT-AUTO ndt_id={args.ndt_id}] service={args.service} "
          f"load={args.load_model}/{args.arrival} rate={args.rate}/s "
          f"duration={args.duration}s priority={args.priority} "
          f"timeout={timeout}", flush=True)
    print(f"  log → {_log_file}", flush=True)

    start_wall = time.time_ns()
    start = time.monotonic()
    sent = 0
    send_lag_ms: List[float] = []

    if args.load_model == "closed":
        interval = 1.0 / args.rate if args.rate > 0 else 1.0
        while True:
            elapsed = time.monotonic() - start
            if args.duration > 0 and elapsed >= args.duration:
                break
            fields = commands[sent % len(commands)]
            rec = client.send_cmd(fields, priority=args.priority,
                                  t_create_ns=time.time_ns())
            sent += 1
            rec["load_model"] = "closed"
            _account(rec)
            if sent % 100 == 0:
                print(f"[NDT-AUTO ndt_id={args.ndt_id}] sent={sent} "
                      f"{counts} elapsed={elapsed:.1f}s", flush=True)
            next_send = start + sent * interval
            sleep_s = next_send - time.monotonic()
            if sleep_s > 0:
                time.sleep(sleep_s)
        emit_end = time.monotonic()
        # give in-flight late replies a chance to be logged
        time.sleep(min(args.drain, 5.0))
    else:
        outstanding: Dict[str, dict] = {}
        out_lock = threading.Lock()

        def _on_reply(event_id: str, msg: dict, t_rx: int) -> None:
            with out_lock:
                meta = outstanding.pop(event_id, None)
            if meta is None:
                return
            rec = _make_record(event_id, args.ndt_id, args.service,
                               meta["t_create"], meta["t_sent"], t_rx, msg)
            rec["load_model"] = "open"
            _account(rec)

        # optional per-command timeout in open loop (reaper)
        stop_reaper = threading.Event()

        def _reaper() -> None:
            while not stop_reaper.wait(0.2):
                if not timeout:
                    continue
                now = time.time_ns()
                expired = []
                with out_lock:
                    for eid, meta in list(outstanding.items()):
                        if (now - meta["t_sent"]) / 1e9 > timeout:
                            expired.append((eid, outstanding.pop(eid)))
                for eid, meta in expired:
                    if client.abandon(eid):
                        rec = _make_record(eid, args.ndt_id, args.service,
                                           meta["t_create"], meta["t_sent"],
                                           now, None, "TIMEOUT")
                        rec["load_model"] = "open"
                        _account(rec)
        threading.Thread(target=_reaper, daemon=True).start()

        mean_gap = 1.0 / args.rate if args.rate > 0 else 1.0
        next_t = start
        while True:
            gap = rng.expovariate(1.0 / mean_gap) \
                if args.arrival == "poisson" else mean_gap
            next_t += gap
            if args.duration > 0 and next_t - start >= args.duration:
                break
            sleep_s = next_t - time.monotonic()
            if sleep_s > 0:
                time.sleep(sleep_s)
            else:
                send_lag_ms.append(-sleep_s * 1000.0)
            t_create = time.time_ns()
            fields = commands[sent % len(commands)]
            # register under out_lock so a fast reply can't be missed
            with out_lock:
                eid, t_sent = client.send_async(fields, args.priority,
                                                t_create, _on_reply)
                outstanding[eid] = {"t_create": t_create, "t_sent": t_sent}
            sent += 1
            if sent % 500 == 0:
                print(f"[NDT-AUTO ndt_id={args.ndt_id}] sent={sent} "
                      f"{counts} outstanding={len(outstanding)}", flush=True)
        emit_end = time.monotonic()

        # drain: wait for outstanding replies, then censor the rest
        deadline = time.monotonic() + args.drain
        while time.monotonic() < deadline:
            with out_lock:
                if not outstanding:
                    break
            time.sleep(0.05)
        stop_reaper.set()
        now = time.time_ns()
        with out_lock:
            rest = list(outstanding.items())
            outstanding.clear()
        for eid, meta in rest:
            client.abandon(eid)
            rec = _make_record(eid, args.ndt_id, args.service,
                               meta["t_create"], meta["t_sent"], now,
                               None, "UNRESOLVED")
            rec["load_model"] = "open"
            _account(rec)

    window = emit_end - start
    summary = {
        "ndt_id":            args.ndt_id,
        "priority":          args.priority,
        "service":           args.service,
        "load_model":        args.load_model,
        "arrival":           args.arrival if args.load_model == "open" else None,
        "nominal_rate":      args.rate,
        "duration_s":        args.duration,
        "emission_window_s": round(window, 3),
        "timeout_s":         timeout,
        "drain_s":           args.drain,
        "sent":              sent,
        "realized_rate":     round(sent / window, 3) if window > 0 else None,
        "status_counts":     dict(counts),
        "accounted":         sum(counts.values()),
        "late_replies":      client.late_replies,
        "send_lag_ms_max":   round(max(send_lag_ms), 3) if send_lag_ms else 0.0,
        "t_start_ns":        start_wall,
    }
    client.close()
    try:
        with open(_log_file + ".summary.json", "w") as f:
            json.dump(summary, f, indent=2)
    except Exception:
        pass
    print(f"\n[NDT-AUTO ndt_id={args.ndt_id}] Done  {json.dumps(summary)}",
          flush=True)


# ─────────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────────

def _parse_kv(parts: list) -> dict:
    fields = {}
    for kv in parts:
        if "=" not in kv:
            print(f"  [WARN] ignoring malformed param: {kv}")
            continue
        k, v = kv.split("=", 1)
        try:
            fields[k] = float(v) if "." in v else int(v)
        except ValueError:
            fields[k] = v
    return fields


def _load_commands(script_path: str) -> list:
    """Load commands from script file (one set of key=val per line)."""
    commands = []
    with open(script_path) as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            parts = line.split()
            if len(parts) >= 1:
                # Support both "set key=val" and just "key=val"
                if parts[0].lower() == "set":
                    parts = parts[1:]
                fields = _parse_kv(parts)
                if fields:
                    commands.append(fields)
    return commands or _default_commands("unknown")


def _default_commands(service: str) -> list:
    """Default command sequence per service."""
    if service == "actuator-control":
        return [
            {"action": "move",    "angle": 45,  "speed": 10},
            {"action": "grip",    "status": "busy"},
            {"action": "release", "status": "idle"},
            {"action": "move",    "angle": 0,   "speed": 5},
        ]
    elif service == "node-scanner":
        return [
            {"scan_type": "all"},
            {"scan_type": "links"},
            {"scan_type": "actuator"},
        ]
    else:
        return [{"action": "ping"}]


# ─────────────────────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────────────────────

def main() -> None:
    ap = argparse.ArgumentParser(
        description="ndt_event_cli — generic NDT XR service client"
    )
    ap.add_argument("--mode",       choices=["cli", "auto"],
                    default="cli")
    ap.add_argument("--service",    required=True,
                    help="XR service name: actuator-control, node-scanner, ...")
    ap.add_argument("--ndt-id",     type=int, default=0,
                    help="NDT identifier (0-based)")
    ap.add_argument("--node-ip",    default="10.4.47.50",
                    help="Kubernetes node IP")
    ap.add_argument("--pod-ip",     default="",
                    help="Pod IP for direct Calico connection (bypasses NodePort)")
    ap.add_argument("--agent-port", type=int, default=None,
                    help="Override xrm-agent NodePort "
                         "(default: 8110+ndt_id)")
    ap.add_argument("--priority",   type=int, default=50,
                    help="[auto] Command priority (lower = higher)")
    ap.add_argument("--rate",       type=float, default=1.0,
                    help="[auto] Commands per second")
    ap.add_argument("--duration",   type=float, default=60.0,
                    help="[auto] Duration in seconds (0=infinite)")
    ap.add_argument("--script",     default="",
                    help="[auto] Command script file path")
    ap.add_argument("--log-file",   default=LOG_FILE_DEFAULT,
                    help="[auto] Output log file")
    # ── NEW (2026-11, TNSM revision) ──
    ap.add_argument("--load-model", choices=["closed", "open"],
                    default="closed",
                    help="[auto] closed = one command in flight (legacy); "
                         "open = independent arrivals at --rate")
    ap.add_argument("--arrival", choices=["poisson", "periodic"],
                    default="poisson", help="[auto/open] arrival process")
    ap.add_argument("--timeout", type=float, default=TIMEOUT_S,
                    help="[auto/closed, cli] seconds to wait per reply")
    ap.add_argument("--timeout-open", type=float, default=0.0,
                    help="[auto/open] per-command timeout (0 = none; "
                         "outstanding commands become UNRESOLVED at end)")
    ap.add_argument("--drain", type=float, default=10.0,
                    help="[auto] seconds to wait for outstanding replies "
                         "after the emission window")
    ap.add_argument("--seed", type=int, default=None,
                    help="[auto/open] RNG seed for the arrival process")
    args = ap.parse_args()

    if args.mode == "auto":
        run_auto(args)
    else:
        run_cli(args)


if __name__ == "__main__":
    main()