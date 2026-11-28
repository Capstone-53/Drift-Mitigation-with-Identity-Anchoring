"""
Feature extraction shared by both offline baseline training and the
real-time monitor. Keeping this in one module guarantees the features
used to train the model are computed exactly the same way as the
features used to score live data - a common source of silent bugs in
drift detection pipelines.
"""

import glob
import hashlib
import os
from collections import deque, defaultdict

# Columns straight from multi_drift_agent.py's CSV header
RAW_NUMERIC_COLUMNS = [
    "cpu_percent", "memory_usage_mib", "memory_percent",
    "network_tx_bytes", "network_rx_bytes",
    "disk_read_bytes", "disk_write_bytes", "open_file_descriptors",
    "request_rate_per_min", "error_rate",
    "state_transitions", "avg_task_execution_ms",
]

# The final feature vector fed to the model. Rolling means smooth out
# noise; deltas capture rate-of-change, which is often a stronger drift
# signal than the raw level (a slow climb in error_rate looks different
# from a sudden jump even if both land at the same value).
FEATURE_COLUMNS = [
    "cpu_percent", "memory_usage_mib", "network_tx_bytes", "network_rx_bytes",
    "disk_write_bytes", "open_file_descriptors", "request_rate_per_min",
    "error_rate", "state_transitions", "avg_task_execution_ms",
    "error_rate_rolling_mean", "cpu_percent_rolling_mean",
    "avg_task_execution_ms_rolling_mean",
    "error_rate_delta", "cpu_percent_delta", "avg_task_execution_ms_delta",
]

# Raw columns that are collected in the CSV but deliberately NOT part of
# FEATURE_COLUMNS. Left here (rather than silently dropped) so the
# exclusion reads as a design decision, not an oversight:
#   - memory_percent   : redundant with memory_usage_mib (same signal,
#                         just normalized against total host RAM, which
#                         varies by node and adds noise, not information).
#   - disk_read_bytes  : none of the four synthetic drift types perturb
#                         reads (only writes), so it's baseline noise.
#   - task_count       : monotonically increasing with agent age - same
#                         redundancy problem request_rate_per_min used to
#                         have before it was fixed to be per-interval;
#                         request_rate_per_min already captures the
#                         behavior signal task_count would add.
#   - error_count      : cumulative; error_rate already normalizes it
#                         per task, which is the actual behavioral signal.
#   - pod_count        : cluster-wide, not agent-specific - reflects
#                         what else is scheduled on the node, not this
#                         agent's own behavior.
#   - current_state    : categorical, and its information content is
#                         already captured numerically by state_transitions
#                         (the rate of change, not the specific label, is
#                         what marks operational drift).
INTENTIONALLY_UNUSED_RAW_COLUMNS = [
    "memory_percent", "disk_read_bytes", "task_count",
    "error_count", "pod_count", "current_state",
]

# Which raw features feed each drift category, per the mitigation
# strategy table in the project doc. Used by drift_detector.py to turn
# "this agent is anomalous" into "this looks like a communication drift".
DRIFT_CATEGORY_FEATURES = {
    "performance": ["error_rate", "avg_task_execution_ms"],
    "resource": ["cpu_percent", "memory_usage_mib", "open_file_descriptors"],
    "communication": ["network_tx_bytes", "network_rx_bytes"],
    "operational": ["state_transitions", "request_rate_per_min"],
}

ROLLING_WINDOW = 6  # ~1 minute at the agent's 10s collection interval


def feature_schema_fingerprint() -> str:
    """Short fingerprint of the feature schema, stored in
    baseline_stats.json and checked by DriftDetector at load time. If
    FEATURE_COLUMNS ever changes (columns added/removed/reordered) this
    hash changes too, so a model/stats file trained against the old
    schema is rejected with a clear error instead of silently scoring
    garbage (mismatched vector <-> stats/scaler indices)."""
    return hashlib.sha256(",".join(FEATURE_COLUMNS).encode()).hexdigest()[:16]


def zscore_floor(mean: float) -> float:
    """Minimum std to use when computing z-scores, as a function of a
    feature's own baseline mean magnitude.

    A few raw features (memory_usage_mib, open_file_descriptors, ...)
    are nearly constant during a short, controlled baseline capture -
    their true std can be a tiny fraction of their mean, or even ~0 for
    a counter that just didn't move during the capture window. Dividing
    by that raw std turns completely ordinary fluctuation into a
    meaningless multi-billion z-score and trips the drift threshold on
    pure noise. Flooring at 5% of the feature's own magnitude (rather
    than a fixed tiny epsilon, or the previous 0.1% floor which still
    let single-digit-mebibyte memory noise look like a >4sigma event)
    keeps z-scores numerically sane for near-constant columns while
    staying small enough not to mask genuine drift, which moves these
    features by multiples (2-10x), not by a few percent.

    IMPORTANT: this must be used identically by train_baseline.py (when
    computing baseline_stats.json) and drift_detector.py (when scoring
    live rows) - if the two ever compute the floor differently, live
    z-scores are silently inconsistent with what the model was
    validated against.
    """
    return max(abs(mean), 1.0) * 0.05


class AgentWindow:
    """Rolling history for a single agent_id, used to compute rolling
    mean / delta features as new rows arrive in real time."""

    def __init__(self, window=ROLLING_WINDOW):
        self.window = window
        self.history = defaultdict(lambda: deque(maxlen=window))
        self.last_row = None
        self.samples_seen = 0

    @property
    def warmed_up(self) -> bool:
        """False for an agent's first `window` cycles (e.g. right after
        a pod (re)starts). psutil's cpu_percent() always reads 0.0 on
        its first call, and a fresh process's memory/fd usage is
        naturally lower than steady-state - both look like anomalies
        to the model even though they're just cold-start artifacts,
        not real drift. Callers should skip mitigation until this is
        True, same as the identity layer filters on
        identity_source == "grpc-verified" past its own warmup."""
        return self.samples_seen >= self.window

    def push(self, row: dict) -> dict:
        """Add a new raw row, return the engineered feature dict."""
        self.samples_seen += 1
        for col in ["error_rate", "cpu_percent", "avg_task_execution_ms"]:
            self.history[col].append(float(row[col]))

        features = {col: float(row[col]) for col in RAW_NUMERIC_COLUMNS}

        for col in ["error_rate", "cpu_percent", "avg_task_execution_ms"]:
            hist = self.history[col]
            features[f"{col}_rolling_mean"] = sum(hist) / len(hist)
            prev = float(self.last_row[col]) if self.last_row else float(row[col])
            features[f"{col}_delta"] = float(row[col]) - prev

        self.last_row = row
        return features


def row_to_feature_vector(features: dict):
    """Order a feature dict into the fixed vector the model expects."""
    return [features[c] for c in FEATURE_COLUMNS]


def _valid_row(row: dict, expected_len: int) -> bool:
    if None in row.values() or len(row) != expected_len:
        return False
    try:
        for col in RAW_NUMERIC_COLUMNS:
            float(row[col])
    except (KeyError, ValueError, TypeError):
        return False
    return True


def read_csv_rows(path):
    """Robust CSV row reader - skips malformed rows (partial writes,
    schema mismatches, etc).

    `path` can be either:
      - a single CSV file, or
      - a directory containing one CSV per agent (multi_drift_agent.py
        now writes one file per agent_id rather than every pod
        appending to a single shared CSV - see _init_csv() there for
        why: many pods appending to the same file on a shared hostPath
        risks interleaved/partial writes with no locking). All matching
        files are read and merged; each row already carries its own
        agent_id and timestamp column so downstream per-agent windowing
        doesn't depend on rows being interleaved in file order.

    Yields dicts, sorted by (agent_id, timestamp) so downstream rolling
    window computations (mean/delta) see rows for a given agent in the
    order they actually happened even when merging multiple files.
    """
    import csv

    if os.path.isdir(path):
        paths = sorted(glob.glob(os.path.join(path, "*.csv")))
    elif any(ch in path for ch in "*?["):
        paths = sorted(glob.glob(path))
    else:
        paths = [path]

    all_rows = []
    for p in paths:
        with open(p, newline="") as f:
            reader = csv.DictReader(f)
            expected = reader.fieldnames
            if not expected:
                continue
            for row in reader:
                if _valid_row(row, len(expected)):
                    all_rows.append(row)

    all_rows.sort(key=lambda r: (r.get("agent_id", ""), r.get("timestamp", "")))
    for row in all_rows:
        yield row
