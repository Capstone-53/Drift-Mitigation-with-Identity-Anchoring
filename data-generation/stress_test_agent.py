#!/usr/bin/env python3
"""
Stress-test agent for the drift detection pipeline.

A normal `multi_drift_agent.py` agent is assigned exactly ONE drift
type for its whole life (or none, if DRIFT_TYPE=normal) - useful for
building the baseline and for simple single-category soak tests, but
it can't exercise the thing a fleet actually needs to survive: agents
that are fine for a while, drift unpredictably, get better (or get
mitigated), and might drift again later, possibly as a different
category.

This module implements exactly that as a state machine on top of the
existing MultiTypeDriftAgent:

    NORMAL --(random dwell)--> maybe enter a random drift type
      --(random duration)--> back to NORMAL --(random dwell)--> ...

Every transition is timestamped and appended to a per-agent
ground-truth CSV (`ground_truth__<agent_id>.csv`), separate from the
per-row `multi_drift_dataset__<agent_id>.csv` the base class already
writes. The two together are the "truth" the stress test is run
against:
  - the per-row CSV already carries drift_type/drift_active on EVERY
    sample (this class just makes those values change over time
    instead of being fixed at construction), so it's already a
    complete fine-grained timeline;
  - ground_truth__<agent_id>.csv is the same information collapsed to
    one row per transition (start/end of each drift episode), which is
    what detection/evaluate_stress_test.py and any other offline
    scorer wants to iterate over, rather than re-deriving episode
    boundaries by diffing 10-second samples.

realtime_monitor.py and drift_detector.py need ZERO changes to handle
this - they already read drift_type/drift_active fresh off each row,
never assuming an agent's type is fixed (see feature_extractor.py /
realtime_monitor.py). monitor/realtime_monitor.py additionally logs
its own predictions to predictions__<agent_id>.csv (see that file),
which is what evaluate_stress_test.py joins against this file's
ground-truth events to score precision/recall/category-accuracy/
detection-latency after a run.

Env vars (all optional, sensible defaults for a several-minutes-long
stress run):
  AGENT_ID              - unique id (k8s sets this to the pod name)
  DRIFT_TYPES            - comma-separated pool to draw from
                            (default: performance,resource,communication,operational)
  MIN_NORMAL_SECONDS      - shortest a NORMAL dwell can be (default 90)
  MAX_NORMAL_SECONDS      - longest a NORMAL dwell can be (default 240)
  MIN_DRIFT_SECONDS       - shortest a drift episode can be (default 60)
  MAX_DRIFT_SECONDS       - longest a drift episode can be (default 180)
  REDRIFT_PROBABILITY     - each time a NORMAL dwell elapses, the
                            probability the agent actually drifts
                            next (vs. staying normal and rolling
                            another dwell later) - default 0.7. This
                            is the "maybe or maybe not" behavior after
                            a return to normal.
  METRICS_PORT, DURATION  - same meaning as multi_drift_agent.py
"""

import csv
import os
import random
import time
from datetime import datetime

from multi_drift_agent import (
    MultiTypeDriftAgent,
    _safe_filename_component,
    METRIC_CPU_PERCENT, METRIC_MEMORY_MIB, METRIC_MEMORY_PERCENT,
    METRIC_NET_TX_BYTES, METRIC_NET_RX_BYTES,
    METRIC_DISK_READ_BYTES, METRIC_DISK_WRITE_BYTES, METRIC_OPEN_FDS,
    METRIC_REQUEST_RATE, METRIC_ERROR_RATE, METRIC_STATE_TRANSITIONS,
    METRIC_EXEC_TIME_MS, METRIC_DRIFT_ACTIVE, METRIC_TASK_COUNT,
)

# Every Gauge in multi_drift_agent.py is labeled {agent_id, drift_type}.
# A stress-test agent keeps the same agent_id for its whole life but
# its drift_type changes many times, so the (agent_id, drift_type)
# label pair from a PAST episode would otherwise linger in the
# Prometheus registry forever at its last value - Grafana would then
# show a single agent simultaneously "still" reporting as e.g.
# resource AND communication long after it moved on. _swap_labels()
# below removes the stale child series whenever drift_type changes.
_ALL_LABELED_GAUGES = [
    METRIC_CPU_PERCENT, METRIC_MEMORY_MIB, METRIC_MEMORY_PERCENT,
    METRIC_NET_TX_BYTES, METRIC_NET_RX_BYTES,
    METRIC_DISK_READ_BYTES, METRIC_DISK_WRITE_BYTES, METRIC_OPEN_FDS,
    METRIC_REQUEST_RATE, METRIC_ERROR_RATE, METRIC_STATE_TRANSITIONS,
    METRIC_EXEC_TIME_MS, METRIC_DRIFT_ACTIVE, METRIC_TASK_COUNT,
]


class StressTestAgent(MultiTypeDriftAgent):
    def __init__(self, agent_id, drift_types, min_normal, max_normal,
                 min_drift, max_drift, redrift_probability):
        # drift_delay/drift_type passed to the base class are irrelevant
        # here - _check_drift_activation is fully overridden below, so
        # the base class's one-shot "activate after drift_delay" logic
        # never runs. Always start life as normal.
        super().__init__(agent_id, drift_type="normal", drift_delay=0)

        self.drift_types = drift_types
        self.min_normal, self.max_normal = min_normal, max_normal
        self.min_drift, self.max_drift = min_drift, max_drift
        self.redrift_probability = redrift_probability

        # Next time (epoch seconds) the state machine should re-evaluate.
        self._next_check_at = self.start_time + random.uniform(min_normal, max_normal)

        self.gt_file = f"/data/ground_truth__{_safe_filename_component(agent_id)}.csv"
        self._init_ground_truth_csv()

    # -- ground truth log ---------------------------------------------------

    def _init_ground_truth_csv(self):
        """Same resumability behavior as the base class's _init_csv:
        only write the header if the file doesn't already exist, so a
        pod restart appends to the existing timeline instead of
        wiping it."""
        try:
            if os.path.exists(self.gt_file) and os.path.getsize(self.gt_file) > 0:
                print(f"[{self.agent_id}] Existing ground-truth log found at "
                      f"{self.gt_file} - resuming, header preserved")
                return
        except OSError as e:
            print(f"[{self.agent_id}] could not stat {self.gt_file} ({e}) - will (re)create it")

        with open(self.gt_file, "w", newline="") as f:
            csv.writer(f).writerow(["event", "agent_id", "drift_type", "timestamp"])
        print(f"[{self.agent_id}] Created new ground-truth log at {self.gt_file}")

    def _log_ground_truth_event(self, event, drift_type):
        try:
            with open(self.gt_file, "a", newline="") as f:
                csv.writer(f).writerow([event, self.agent_id, drift_type, datetime.now().isoformat()])
        except OSError as e:
            print(f"[{self.agent_id}] Error writing ground-truth log: {e}")

    # -- state machine --------------------------------------------------

    def _check_drift_activation(self):
        """Overrides the base class's one-shot delayed activation with
        a repeating NORMAL <-> drift state machine, driven by
        self._next_check_at instead of a fixed drift_delay."""
        now = time.time()
        if now < self._next_check_at:
            return

        if not self.drift_active:
            if random.random() < self.redrift_probability:
                new_type = random.choice(self.drift_types)
                self.drift_type = new_type
                self.drift_active = True
                self._next_check_at = now + random.uniform(self.min_drift, self.max_drift)
                print(f"[{self.agent_id}] STRESS: drift ACTIVATED type={new_type} "
                      f"(will last ~{self._next_check_at - now:.0f}s)")
                self._log_ground_truth_event("drift_start", new_type)
            else:
                # Coin flip said "stay normal" - roll another dwell and
                # check again later. This is the "maybe or maybe not"
                # behavior: coming back to normal doesn't guarantee
                # another drift episode ever happens.
                self._next_check_at = now + random.uniform(self.min_normal, self.max_normal)
                print(f"[{self.agent_id}] STRESS: staying normal this cycle "
                      f"(next check in ~{self._next_check_at - now:.0f}s)")
        else:
            ended_type = self.drift_type
            self.drift_active = False
            self.drift_type = "normal"
            self._next_check_at = now + random.uniform(self.min_normal, self.max_normal)
            print(f"[{self.agent_id}] STRESS: drift ENDED type={ended_type} - back to normal "
                  f"(next check in ~{self._next_check_at - now:.0f}s)")
            self._log_ground_truth_event("drift_end", ended_type)

    # -- Prometheus label hygiene ----------------------------------------

    def _publish_metrics(self, record_dict):
        new_labels = {"agent_id": self.agent_id, "drift_type": self.drift_type}
        if new_labels != self._metric_labels:
            old = self._metric_labels
            for gauge in _ALL_LABELED_GAUGES:
                try:
                    gauge.remove(old["agent_id"], old["drift_type"])
                except KeyError:
                    pass  # nothing published under the old labels yet
            self._metric_labels = new_labels
        super()._publish_metrics(record_dict)

    # -- run loop ---------------------------------------------------------
    # Overridden (rather than reusing MultiTypeDriftAgent.run() as-is)
    # purely so the startup banner reflects the randomized schedule
    # instead of the base class's fixed "drift will activate after
    # drift_delay" message, which doesn't apply here.

    def run(self, duration=3600, interval=10):
        self.interval = interval
        metrics_port = int(os.getenv("METRICS_PORT", "8000"))
        self._start_metrics_server(metrics_port)

        print(f"[{self.agent_id}] Starting STRESS TEST agent")
        print(f"[{self.agent_id}] drift pool={self.drift_types} "
              f"normal_dwell=[{self.min_normal:.0f},{self.max_normal:.0f}]s "
              f"drift_duration=[{self.min_drift:.0f},{self.max_drift:.0f}]s "
              f"redrift_probability={self.redrift_probability}")
        print(f"[{self.agent_id}] ground truth log: {self.gt_file}")

        end_time = time.time() + duration
        iteration = 0
        while time.time() < end_time:
            iteration += 1
            try:
                record = self.collect_metrics()
                status = "DRIFT" if self.drift_active else "NORMAL"
                print(f"[{self.agent_id}] Iter {iteration} | {status} ({self.drift_type}) | "
                      f"Tasks: {self.task_count} | Errors: {self.error_count} | "
                      f"Error Rate: {record[16]:.2%} | Exec Time: {record[18]:.0f}ms")
            except Exception as e:
                print(f"[{self.agent_id}] Collection cycle failed: {e}")
            time.sleep(interval)

        print(f"[{self.agent_id}] Completed - Total tasks: {self.task_count}")


def _parse_drift_types(raw: str):
    types = [t.strip() for t in raw.split(",") if t.strip()]
    valid = {"performance", "resource", "communication", "operational"}
    unknown = [t for t in types if t not in valid]
    if unknown:
        raise ValueError(f"DRIFT_TYPES contains unknown type(s) {unknown}; valid: {sorted(valid)}")
    if not types:
        raise ValueError("DRIFT_TYPES resolved to an empty list")
    return types


if __name__ == "__main__":
    agent_id = os.getenv("AGENT_ID", "stress-agent-unknown")
    drift_types = _parse_drift_types(
        os.getenv("DRIFT_TYPES", "performance,resource,communication,operational"))
    min_normal = float(os.getenv("MIN_NORMAL_SECONDS", "90"))
    max_normal = float(os.getenv("MAX_NORMAL_SECONDS", "240"))
    min_drift = float(os.getenv("MIN_DRIFT_SECONDS", "60"))
    max_drift = float(os.getenv("MAX_DRIFT_SECONDS", "180"))
    redrift_probability = float(os.getenv("REDRIFT_PROBABILITY", "0.7"))
    duration = int(os.getenv("DURATION", "3600"))

    if max_normal < min_normal or max_drift < min_drift:
        raise ValueError("MAX_*_SECONDS must be >= the corresponding MIN_*_SECONDS")
    if not (0.0 <= redrift_probability <= 1.0):
        raise ValueError("REDRIFT_PROBABILITY must be between 0 and 1")

    print("=" * 60)
    print("Stress Test Agent")
    print(f"Agent ID: {agent_id}")
    print(f"Drift pool: {drift_types}")
    print("=" * 60)

    agent = StressTestAgent(
        agent_id=agent_id,
        drift_types=drift_types,
        min_normal=min_normal, max_normal=max_normal,
        min_drift=min_drift, max_drift=max_drift,
        redrift_probability=redrift_probability,
    )
    agent.run(duration=duration, interval=10)
