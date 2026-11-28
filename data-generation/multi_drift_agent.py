#!/usr/bin/env python3
"""
Multi-Type Drift Agent for Kubernetes
Generates diverse behavioral patterns across 4 drift categories:
1. Performance Drift
2. Resource Drift
3. Communication Drift
4. Operational Drift

Each drift category is deliberately kept isolated to *only* the raw
features that category's name implies (see DRIFT_CATEGORY_FEATURES in
detection/feature_extractor.py):
  - performance drift changes error_rate / avg_task_execution_ms only
  - resource drift changes cpu/memory/open_file_descriptors/disk_write only
  - communication drift changes network_tx/rx_bytes only
  - operational drift changes state_transitions / request_rate_per_min only

Earlier versions of this agent had cross-category leakage (e.g.
performance drift also inflating CPU/memory, resource drift also
elevating the error rate) which made drift_detector.py's category
classifier see multiple categories' signals in the same row and
sometimes pick the wrong one.
"""

import re
import threading
import time
import random
import csv
import os
import psutil
from datetime import datetime
from kubernetes import client, config
from prometheus_client import start_http_server, Gauge

# --- Prometheus metrics -----------------------------------------------
# Exposed on METRICS_PORT (default 8000) at /metrics. Kubernetes service
# discovery picks these up via the `prometheus.io/scrape` pod annotations
# set in the k8s-*.yaml manifests, so no per-agent Prometheus config is
# needed - each pod is just another scrape target, and Grafana/PromQL
# aggregate across agent_id at query time (e.g. `sum by (drift_type)
# (agent_cpu_percent)` combines every agent into one view, no per-agent
# dashboards required).
#
# These mirror the CSV columns 1:1 so the live Grafana view and the
# offline-trained-on CSV data describe the same thing, just through two
# different pipes (Prometheus/Grafana for live observability, CSV for
# the durable training corpus - see feature_extractor.py / train_baseline.py).
LABELS = ["agent_id", "drift_type"]
METRIC_CPU_PERCENT = Gauge("agent_cpu_percent", "Agent process CPU percent", LABELS)
METRIC_MEMORY_MIB = Gauge("agent_memory_usage_mib", "Agent process RSS, MiB", LABELS)
METRIC_MEMORY_PERCENT = Gauge("agent_memory_percent", "Agent process memory percent of host", LABELS)
METRIC_NET_TX_BYTES = Gauge("agent_network_tx_bytes", "Network bytes sent this interval", LABELS)
METRIC_NET_RX_BYTES = Gauge("agent_network_rx_bytes", "Network bytes received this interval", LABELS)
METRIC_DISK_READ_BYTES = Gauge("agent_disk_read_bytes", "Disk bytes read this interval", LABELS)
METRIC_DISK_WRITE_BYTES = Gauge("agent_disk_write_bytes", "Disk bytes written this interval", LABELS)
METRIC_OPEN_FDS = Gauge("agent_open_file_descriptors", "Open file descriptor count", LABELS)
METRIC_REQUEST_RATE = Gauge("agent_request_rate_per_min", "Requests handled per minute, this interval", LABELS)
METRIC_ERROR_RATE = Gauge("agent_error_rate", "Cumulative error rate (errors / total tasks)", LABELS)
METRIC_STATE_TRANSITIONS = Gauge("agent_state_transitions", "State transitions this interval", LABELS)
METRIC_EXEC_TIME_MS = Gauge("agent_avg_task_execution_ms", "Average task execution time this interval, ms", LABELS)
METRIC_DRIFT_ACTIVE = Gauge("agent_drift_active", "1 if this agent's ground-truth drift is currently active", LABELS)
METRIC_TASK_COUNT = Gauge("agent_task_count_total", "Lifetime task count", LABELS)

# Cryptographic identity (SPIFFE/SPIRE). Published only when the pod has the
# SPIFFE CSI volume mounted. 1 only for a REAL, verified X.509-SVID fetched
# over the workload API (spiffe_client.verified) - never for the client's
# "socket-check" fallback, which reports a made-up ID on failure.
METRIC_IDENTITY_VERIFIED = Gauge(
    "agent_identity_verified", "1 if this pod currently holds a verified SPIFFE X.509-SVID", ["agent_id"])
METRIC_IDENTITY_EXPIRY = Gauge(
    "agent_identity_svid_expiry_seconds", "Seconds until the held SVID expires (0 when none)", ["agent_id"])
IDENTITY_PROBE_SECONDS = int(os.getenv("IDENTITY_PROBE_SECONDS", "10"))
SPIFFE_SOCKET_PATH = "/spiffe-workload-api/spire-agent.sock"


def _safe_filename_component(s: str) -> str:
    """Sanitize agent_id for use in a filename (K8s pod names are
    already filesystem-safe, but env vars can be set to anything)."""
    return re.sub(r"[^A-Za-z0-9_.-]", "_", s)


class MultiTypeDriftAgent:
    def __init__(self, agent_id, drift_type="normal", drift_delay=60):
        """
        Initialize agent with specific drift type

        Args:
            agent_id: Unique identifier
            drift_type: One of ["normal", "performance", "resource", "communication", "operational"]
            drift_delay: Seconds before drift activates (default 60)
        """
        self.agent_id = agent_id
        self.drift_type = drift_type
        self.drift_delay = drift_delay
        self.start_time = time.time()
        self.drift_active = False
        self.interval = 10  # seconds between collection cycles; set for real in run()

        # Operational state
        self.task_count = 0
        self.error_count = 0
        self.state = "IDLE"
        self.state_transitions_total = 0  # lifetime count, for the human-readable log line only
        self.request_count = 0
        self._state_transitions_this_cycle = 0

        # 1.0 = no remediation active (default/normal). Re-read once per
        # collect_metrics() cycle from /data/throttle__<agent_id> - see
        # _read_throttle_factor() and _execute_task()'s performance-drift
        # branch above.
        self._throttle_factor = 1.0

        # Cumulative counters (network/disk) are only meaningful as
        # deltas between collection cycles - see _get_container_metrics.
        # None until the first sample, so the very first interval's
        # delta is 0 instead of "however much traffic/disk activity
        # happened since host boot", which would otherwise look like a
        # massive one-time spike to the detector.
        self._prev_net_tx = None
        self._prev_net_rx = None
        self._prev_disk_read = None
        self._prev_disk_write = None

        # Kubernetes client
        try:
            config.load_incluster_config()
            self.k8s_api = client.CoreV1Api()
        except Exception as e:
            print(f"[{self.agent_id}] no in-cluster Kubernetes config available "
                  f"({e}) - pod_count will report 0")
            self.k8s_api = None

        # Data file: one CSV PER AGENT rather than every pod appending to
        # a single shared file. Multiple pods writing the same shared
        # CSV on a common hostPath with no coordination/locking risks
        # interleaved writes, partial/torn lines, and a monitor tailing
        # it seeing a corrupt row mid-write from a pod other than the
        # one it thinks it's reading. Giving each agent its own file
        # makes each file single-writer, which eliminates that whole
        # class of bug; detection/feature_extractor.py's read_csv_rows()
        # and train_baseline.py both already know how to read a
        # directory of these and merge them (each row still carries its
        # own agent_id/timestamp).
        self.data_file = f"/data/multi_drift_dataset__{_safe_filename_component(agent_id)}.csv"
        self._init_csv()

        # Cache the label tuple once; drift_type is fixed for an agent's
        # whole lifetime so this never needs recomputing per cycle.
        self._metric_labels = {"agent_id": self.agent_id, "drift_type": self.drift_type}

    def _start_metrics_server(self, port):
        try:
            start_http_server(port)
            print(f"[{self.agent_id}] Prometheus metrics exposed on :{port}/metrics")
        except OSError as e:
            print(f"[{self.agent_id}] could not start metrics server on :{port} ({e}) - continuing without it")
        self._start_identity_probe()

    def _start_identity_probe(self):
        """Background thread: every IDENTITY_PROBE_SECONDS try to fetch a
        verified SVID and publish it. Separate thread so a slow/unavailable
        SPIRE agent can never delay a data-collection cycle; does nothing at
        all when the SPIFFE socket isn't mounted (agent keeps working)."""
        # OPT-IN. The probe imports grpc + cryptography, which raises every pod's
        # memory/CPU and shifts the profile the baseline model was trained on
        # (the detector then mis-categorises drift as "resource"). Enable it
        # only together with a baseline retrained on pods that run it.
        if os.getenv("IDENTITY_PROBE", "false").lower() != "true":
            return
        if not os.path.exists(SPIFFE_SOCKET_PATH):
            print(f"[{self.agent_id}] no SPIFFE socket at {SPIFFE_SOCKET_PATH} - identity probe disabled")
            return
        try:
            from spiffe_client import fetch_and_verify_svid
        except Exception as e:
            print(f"[{self.agent_id}] spiffe_client unavailable ({e}) - identity probe disabled")
            return

        def loop():
            last = None
            while True:
                try:
                    r = fetch_and_verify_svid()
                    ok = bool(r.get("verified")) and r.get("source") == "grpc-verified"
                    METRIC_IDENTITY_VERIFIED.labels(agent_id=self.agent_id).set(1 if ok else 0)
                    left = 0
                    if ok and r.get("cert_expiry"):
                        left = max(0.0, (datetime.fromisoformat(r["cert_expiry"]).timestamp() - time.time()))
                    METRIC_IDENTITY_EXPIRY.labels(agent_id=self.agent_id).set(left)
                    if ok != last:
                        print(f"[{self.agent_id}] [IDENTITY] verified={ok} "
                              f"id={r.get('spiffe_id') or 'none'} err={r.get('error')}")
                        last = ok
                except Exception as e:
                    METRIC_IDENTITY_VERIFIED.labels(agent_id=self.agent_id).set(0)
                    print(f"[{self.agent_id}] [IDENTITY] probe error: {e}")
                time.sleep(IDENTITY_PROBE_SECONDS)

        threading.Thread(target=loop, daemon=True, name="identity-probe").start()
        print(f"[{self.agent_id}] identity probe running every {IDENTITY_PROBE_SECONDS}s")

    def _publish_metrics(self, record_dict):
        """Mirror this cycle's CSV record onto the Prometheus gauges."""
        l = self._metric_labels
        METRIC_CPU_PERCENT.labels(**l).set(record_dict["cpu_percent"])
        METRIC_MEMORY_MIB.labels(**l).set(record_dict["memory_usage_mib"])
        METRIC_MEMORY_PERCENT.labels(**l).set(record_dict["memory_percent"])
        METRIC_NET_TX_BYTES.labels(**l).set(record_dict["network_tx_bytes"])
        METRIC_NET_RX_BYTES.labels(**l).set(record_dict["network_rx_bytes"])
        METRIC_DISK_READ_BYTES.labels(**l).set(record_dict["disk_read_bytes"])
        METRIC_DISK_WRITE_BYTES.labels(**l).set(record_dict["disk_write_bytes"])
        METRIC_OPEN_FDS.labels(**l).set(record_dict["open_file_descriptors"])
        METRIC_REQUEST_RATE.labels(**l).set(record_dict["request_rate_per_min"])
        METRIC_ERROR_RATE.labels(**l).set(record_dict["error_rate"])
        METRIC_STATE_TRANSITIONS.labels(**l).set(record_dict["state_transitions"])
        METRIC_EXEC_TIME_MS.labels(**l).set(record_dict["avg_task_execution_ms"])
        METRIC_DRIFT_ACTIVE.labels(**l).set(record_dict["drift_active"])
        METRIC_TASK_COUNT.labels(**l).set(record_dict["task_count"])

    def _init_csv(self):
        """
        Initialize CSV with headers ONLY if the file doesn't exist or is empty.
        This is what makes data collection resumable: if the pod/script restarts,
        we detect existing data on disk and skip re-writing the header, so
        _write_row() (opened in 'a' mode) just keeps appending after wherever
        we left off, instead of wiping previously collected records.
        """
        try:
            if os.path.exists(self.data_file) and os.path.getsize(self.data_file) > 0:
                print(f"[{self.agent_id}] Existing dataset found at {self.data_file} - resuming, header preserved")
                return  # Header already exists - do NOT overwrite
        except OSError as e:
            print(f"[{self.agent_id}] could not stat {self.data_file} ({e}) - will (re)create it")

        with open(self.data_file, 'w', newline='') as f:
            writer = csv.writer(f)
            writer.writerow([
                'timestamp', 'agent_id', 'drift_type', 'drift_active',
                'pod_count', 'cpu_percent', 'memory_usage_mib', 'memory_percent',
                'network_tx_bytes', 'network_rx_bytes',
                'disk_read_bytes', 'disk_write_bytes', 'open_file_descriptors',
                'task_count', 'request_rate_per_min', 'error_count', 'error_rate',
                'state_transitions', 'avg_task_execution_ms', 'current_state'
            ])
        print(f"[{self.agent_id}] Created new dataset with headers at {self.data_file}")

    def _check_drift_activation(self):
        """Activate drift after delay period"""
        elapsed = time.time() - self.start_time
        if not self.drift_active and elapsed > self.drift_delay and self.drift_type != "normal":
            self.drift_active = True
            print(f"[{self.agent_id}] DRIFT ACTIVATED: {self.drift_type}")

    def _execute_task(self):
        """Execute a single task with drift-specific behavior.

        Only PERFORMANCE drift touches error_rate/avg_task_execution_ms.
        The other three drift types keep the exact same baseline
        distribution here as "normal" so their signal stays isolated to
        their own category's features (resource/communication/
        operational metrics are perturbed elsewhere, in
        _get_container_metrics / _change_state / collect_metrics).
        """
        self.task_count += 1
        self.request_count += 1

        # Base execution time / error rate - identical for normal and
        # for every drift type except performance.
        exec_time = random.uniform(50, 150)
        task_failed = False

        if self.drift_active and self.drift_type == "performance":
            # PERFORMANCE DRIFT: high error rate + slow execution,
            # blended toward baseline by self._throttle_factor (1.0 =
            # full severity, the original behavior; 0.0 = fully
            # baseline). mitigation/enforcer.py's "throttle" action
            # writes a factor < 1.0 to /data/throttle__<agent_id> as
            # its first-tier response to confirmed performance drift;
            # _read_throttle_factor() (called once per collect_metrics
            # cycle, see below) picks it up from there. This changes
            # what the agent actually DOES, not the ground-truth
            # drift_type/drift_active columns - those still reflect
            # the agent's own schedule, independent of whether a
            # remediation is currently dampening the symptom.
            factor = self._throttle_factor
            base_lo, base_hi = 50, 150
            drift_lo, drift_hi = 300, 800
            lo = base_lo + (drift_lo - base_lo) * factor
            hi = base_hi + (drift_hi - base_hi) * factor
            fail_prob = 0.05 + (0.40 - 0.05) * factor
            if random.random() < fail_prob:
                task_failed = True
                self.error_count += 1
            exec_time = random.uniform(lo, hi)
        else:
            if random.random() < 0.05:  # 5% baseline error rate
                task_failed = True
                self.error_count += 1

        # Simulate task execution
        time.sleep(exec_time / 1000.0)

        return exec_time, task_failed

    def _change_state(self):
        """Change operational state with drift-specific patterns"""
        states = ["IDLE", "PROCESSING", "WAITING", "ACTIVE", "SUSPENDED"]

        if self.drift_active and self.drift_type == "operational":
            # OPERATIONAL DRIFT: highly erratic state transitions -
            # jumps between states far more often than normal, and
            # without any consistent progression.
            if random.random() < 0.9:
                new_state = random.choice(states)
                self.state = new_state
                self.state_transitions_total += 1
                self._state_transitions_this_cycle += 1
        # Normal / non-operational drift agents in this simulation don't
        # actively transition state during task execution - state stays
        # put, matching the low baseline transition rate a real steady
        # workload would show.

    def _get_container_metrics(self):
        """Get container-level metrics with drift-specific amplification.

        Only RESOURCE drift touches cpu/memory/open_file_descriptors/
        disk_write - performance and operational drift now leave these
        completely at their normal values so an elevated CPU/memory
        reading always means resource drift, never a side effect of a
        different category.

        network_tx_bytes/network_rx_bytes/disk_write_bytes/
        disk_read_bytes are converted from psutil's lifetime cumulative
        counters into PER-INTERVAL deltas here (via self._prev_*) before
        being returned - the raw psutil counters only grow, so feeding
        them straight into the model made every agent look like it was
        "drifting" more and more just by staying alive longer, and it's
        what caused resource-drift's memory/disk multipliers and
        communication-drift's network bursts to look identical to
        ordinary aging on the very first z-score check.
        """
        process = psutil.Process()

        cpu_base = process.cpu_percent(interval=0.1)
        mem_info = process.memory_info()
        mem_percent = process.memory_percent()

        net_io = psutil.net_io_counters()
        disk_io = psutil.disk_io_counters()

        try:
            open_fds = process.num_fds() if hasattr(process, 'num_fds') else len(process.open_files())
        except (psutil.AccessDenied, psutil.NoSuchProcess, OSError) as e:
            print(f"[{self.agent_id}] could not read open file descriptors ({e}) - reporting 0")
            open_fds = 0

        cpu_percent = cpu_base
        mem_usage_mib = mem_info.rss / (1024 * 1024)
        disk_write_total = disk_io.write_bytes
        disk_read_total = disk_io.read_bytes
        net_tx_total = net_io.bytes_sent
        net_rx_total = net_io.bytes_recv

        # Drift bursts are PER-INTERVAL quantities. They must be added to the
        # per-interval DELTA, not to the cumulative counter: adding them to
        # the counter and then diffing against the previous (already
        # inflated) reading made each sample's delta = burst_now - burst_prev,
        # clamped at 0 - so roughly half of all drifting samples showed NO
        # drift and two consecutive drift samples (needed to confirm) were rare.
        extra_tx = extra_rx = extra_disk_write = 0

        if self.drift_active:
            if self.drift_type == "resource":
                # RESOURCE DRIFT: CPU/Memory/FD spikes, plus extra
                # simulated disk-write activity this interval only.
                cpu_percent = min(cpu_base * random.uniform(5, 10), 95)  # 5-10x CPU
                mem_usage_mib = mem_usage_mib * random.uniform(2, 4)      # 2-4x memory
                open_fds = int(open_fds * random.uniform(3, 6))          # 3-6x file descriptors
                extra_disk_write = random.randint(5_000_000, 15_000_000)

            elif self.drift_type == "communication":
                # COMMUNICATION DRIFT: network bursts this interval only.
                extra_tx = random.randint(10_000_000, 50_000_000)  # large sends
                extra_rx = random.randint(2_000_000, 8_000_000)

            # performance / operational drift: no resource/network/disk
            # modification at all - see docstring above.

        # Convert cumulative psutil counters to per-interval deltas.
        net_tx_delta = self._delta(net_tx_total, "_prev_net_tx")
        net_rx_delta = self._delta(net_rx_total, "_prev_net_rx")
        disk_read_delta = self._delta(disk_read_total, "_prev_disk_read")
        disk_write_delta = self._delta(disk_write_total, "_prev_disk_write")
        net_tx_delta += extra_tx
        net_rx_delta += extra_rx
        disk_write_delta += extra_disk_write

        return (cpu_percent, mem_usage_mib, mem_percent,
                net_tx_delta, net_rx_delta,
                disk_read_delta, disk_write_delta, open_fds)

    def _delta(self, current_total, attr_name):
        """Cumulative-counter -> per-interval-delta helper. First call
        for a given counter returns 0 (no prior reading to diff
        against) rather than the full lifetime total."""
        prev = getattr(self, attr_name)
        setattr(self, attr_name, current_total)
        if prev is None:
            return 0
        return max(current_total - prev, 0)  # counters can reset (e.g. process restart); never go negative

    def _get_pod_count(self):
        """Get total pod count in cluster"""
        if not self.k8s_api:
            return 0
        try:
            pods = self.k8s_api.list_pod_for_all_namespaces(watch=False)
            return len(pods.items)
        except client.exceptions.ApiException as e:
            print(f"[{self.agent_id}] Kubernetes API error listing pods ({e.reason}) - reporting pod_count=0")
            return 0
        except Exception as e:
            print(f"[{self.agent_id}] unexpected error listing pods ({e}) - reporting pod_count=0")
            return 0

    def _read_throttle_factor(self):
        """Picks up mitigation/enforcer.py's "throttle" action, if
        active: a file at /data/throttle__<agent_id> containing a
        float in [0, 1] (0 = behave as fully baseline/normal even
        while drift_active, 1 = full severity / no dampening). Missing
        file or unparseable content both just mean "no throttle
        active" - this must never raise and block a collection cycle."""
        path = f"/data/throttle__{_safe_filename_component(self.agent_id)}"
        try:
            with open(path) as f:
                return max(0.0, min(1.0, float(f.read().strip())))
        except (FileNotFoundError, ValueError, OSError):
            return 1.0

    def collect_metrics(self):
        """Collect comprehensive metrics"""
        self._throttle_factor = self._read_throttle_factor()

        # Check drift activation
        self._check_drift_activation()

        # Per-interval counters that reset every cycle - both of these
        # used to be computed from lifetime totals (self.request_count /
        # elapsed-since-start, and a monotonically-growing transition
        # counter), which meant request_rate_per_min and
        # state_transitions only ever trended in one direction and
        # became less and less sensitive to *current* behavior the
        # longer an agent ran. Tracking them per-cycle instead makes
        # both an accurate reflection of "what happened in this
        # interval", matching how avg_task_execution_ms/error_rate are
        # already computed as this-cycle averages, not lifetime ones.
        self._state_transitions_this_cycle = 0
        requests_this_cycle = 0

        # Execute tasks
        execution_times = []

        if self.drift_active and self.drift_type == "operational":
            # OPERATIONAL DRIFT: erratic request volume this interval.
            tasks_this_cycle = random.randint(2, 12)
        else:
            tasks_this_cycle = 6

        for _ in range(tasks_this_cycle):
            exec_time, failed = self._execute_task()
            requests_this_cycle += 1
            execution_times.append(exec_time)
            self._change_state()

        avg_execution = sum(execution_times) / len(execution_times)

        # Get metrics
        cpu, mem_mib, mem_pct, net_tx, net_rx, disk_r, disk_w, fds = self._get_container_metrics()
        pod_count = self._get_pod_count()

        # Calculate rates - both now scoped to THIS collection interval,
        # not the agent's whole lifetime (see comment above).
        request_rate = requests_this_cycle / (self.interval / 60.0)
        error_rate = self.error_count / max(self.task_count, 1)
        state_transitions_this_cycle = self._state_transitions_this_cycle

        # Record data - kept as both a dict (for Prometheus, and to keep
        # column meaning explicit/self-documenting) and the CSV row list
        # written from it, so the two can never silently drift apart in
        # column order.
        record_dict = {
            "timestamp": datetime.now().isoformat(),
            "agent_id": self.agent_id,
            "drift_type": self.drift_type,
            "drift_active": 1 if self.drift_active else 0,
            "pod_count": pod_count,
            "cpu_percent": round(cpu, 2),
            "memory_usage_mib": round(mem_mib, 2),
            "memory_percent": round(mem_pct, 2),
            "network_tx_bytes": net_tx,
            "network_rx_bytes": net_rx,
            "disk_read_bytes": disk_r,
            "disk_write_bytes": disk_w,
            "open_file_descriptors": fds,
            "task_count": self.task_count,
            "request_rate_per_min": round(request_rate, 2),
            "error_count": self.error_count,
            "error_rate": round(error_rate, 4),
            "state_transitions": state_transitions_this_cycle,
            "avg_task_execution_ms": round(avg_execution, 2),
            "current_state": self.state,
        }
        record = [record_dict[col] for col in [
            "timestamp", "agent_id", "drift_type", "drift_active", "pod_count",
            "cpu_percent", "memory_usage_mib", "memory_percent",
            "network_tx_bytes", "network_rx_bytes", "disk_read_bytes", "disk_write_bytes",
            "open_file_descriptors", "task_count", "request_rate_per_min",
            "error_count", "error_rate", "state_transitions",
            "avg_task_execution_ms", "current_state",
        ]]

        # Write to CSV (durable training corpus)
        try:
            with open(self.data_file, 'a', newline='') as f:
                writer = csv.writer(f)
                writer.writerow(record)
        except OSError as e:
            print(f"[{self.agent_id}] Error writing to CSV: {e}")

        # Publish to Prometheus (live observability)
        self._publish_metrics(record_dict)

        return record

    def run(self, duration=600, interval=10):
        """
        Run agent for specified duration

        Args:
            duration: Total runtime in seconds (default 600 = 10 minutes)
            interval: Collection interval in seconds (default 10)
        """
        self.interval = interval  # used by request_rate_per_min calc above

        metrics_port = int(os.getenv("METRICS_PORT", "8000"))
        self._start_metrics_server(metrics_port)

        print(f"[{self.agent_id}] Starting agent - Type: {self.drift_type}")
        print(f"[{self.agent_id}] Drift will activate after {self.drift_delay}s")

        end_time = time.time() + duration
        iteration = 0

        while time.time() < end_time:
            iteration += 1

            try:
                # Collect metrics (this is what appends the row to disk)
                record = self.collect_metrics()

                # Log status
                status = "DRIFT" if self.drift_active else "NORMAL"
                print(f"[{self.agent_id}] Iter {iteration} | {status} | "
                      f"Tasks: {self.task_count} | Errors: {self.error_count} | "
                      f"Error Rate: {record[16]:.2%} | Exec Time: {record[18]:.0f}ms")
            except Exception as e:
                # A single failed cycle should never kill the whole agent -
                # log it and keep going so data collection is continuous
                print(f"[{self.agent_id}] Collection cycle failed: {e}")

            # Wait for next iteration - this is what makes it "automatic":
            # no manual command needed per record, it just keeps looping
            time.sleep(interval)

        print(f"[{self.agent_id}] Completed - Total tasks: {self.task_count}")


if __name__ == "__main__":
    import sys

    # Get agent configuration from environment
    agent_id = os.getenv("AGENT_ID", "drift-agent-unknown")
    drift_type = os.getenv("DRIFT_TYPE", "normal")
    drift_delay = int(os.getenv("DRIFT_DELAY", "60"))
    duration = int(os.getenv("DURATION", "600"))

    print("=" * 60)
    print(f"Multi-Type Drift Agent")
    print(f"Agent ID: {agent_id}")
    print(f"Drift Type: {drift_type}")
    print(f"Drift Delay: {drift_delay}s")
    print(f"Duration: {duration}s")
    print("=" * 60)

    agent = MultiTypeDriftAgent(
        agent_id=agent_id,
        drift_type=drift_type,
        drift_delay=drift_delay
    )

    agent.run(duration=duration, interval=10)
