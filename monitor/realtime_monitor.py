#!/usr/bin/env python3
"""
Closed-loop real-time monitor:
    tail per-agent CSVs -> feature_extractor -> drift_detector -> enforcer

Run this as its own pod (see k8s/monitor-deployment.yaml), mounting the
SAME volume the data-generation agents write to.

This process only READS the CSVs - it never writes to them, so it can't
corrupt the data-generation agents' writes. Each agent now writes its
OWN file (multi_drift_dataset__<agent_id>.csv - see
multi_drift_agent.py._init_csv for why: a single shared CSV with many
concurrent writers has no locking and can produce interleaved/torn
rows). The monitor tails DATA_DIR for any file matching that pattern,
picking up new agents as they appear, and tracks a separate byte offset
per file so a restart resumes each one from wherever it left off
instead of re-processing everything.
"""

import csv
import glob
import io
import os
import re
import sys
import time
from datetime import datetime, timezone

from prometheus_client import start_http_server, Gauge

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "detection"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "mitigation"))

from feature_extractor import AgentWindow, RAW_NUMERIC_COLUMNS, DRIFT_CATEGORY_FEATURES, ROLLING_WINDOW
from drift_detector import DriftDetector, StaleModelError
from enforcer import MitigationEnforcer

# --- Prometheus metrics -------------------------------------------------
# This is the more useful Prometheus surface than the raw agent metrics:
# it's the DETECTOR's verdict per agent, not just raw resource usage, so
# a single Grafana panel can show "which agents are drifting, and as
# what category" across the whole fleet without needing to eyeball raw
# CPU/network graphs yourself. Exposed on METRICS_PORT (default 8001).
METRIC_ANOMALY_SCORE = Gauge(
    "agent_drift_anomaly_score", "IsolationForest decision_function output (lower = more anomalous)", ["agent_id"])
METRIC_IS_DRIFT = Gauge(
    "agent_drift_is_drift", "1 if this sample was flagged anomalous (pre-confirmation)", ["agent_id"])
METRIC_CONFIRMED = Gauge(
    "agent_drift_confirmed", "1 if drift is CONFIRMED (>= CONFIRM_SAMPLES consecutive flags)", ["agent_id"])
METRIC_CATEGORY = Gauge(
    "agent_drift_category", "1 for the confirmed category (one gauge per known category, plus 'ambiguous')",
    ["agent_id", "category"])
METRIC_CATEGORY_SCORE = Gauge(
    "agent_drift_category_score", "Raw per-category z-score signal, whether or not drift is confirmed",
    ["agent_id", "category"])

# Live scoring against the ground truth every row already carries
# (drift_active/drift_type, straight from the CSV - see
# data-generation/multi_drift_agent.py and stress_test_agent.py). This
# is what lets Grafana show detector accuracy as it happens during a
# stress test, not just after the fact from the CSVs.
METRIC_PREDICTION_CORRECT = Gauge(
    "agent_drift_prediction_correct",
    "1 if this row's confirmed-drift-or-not verdict matches ground_truth drift_active, else 0",
    ["agent_id"])
METRIC_CATEGORY_CORRECT = Gauge(
    "agent_drift_category_correct",
    "1 if confirmed drift's predicted category matches ground_truth drift_type, else 0. "
    "Only published on rows where drift is confirmed.",
    ["agent_id"])

# DATA_DIR (a directory of per-agent CSVs) is now the primary mode.
# DATA_FILE is kept as a fallback for pointing directly at a single CSV
# (e.g. local testing, or a dataset produced by an older single-file
# agent) - if set, only that one file is tailed.
DATA_DIR = os.getenv("DATA_DIR", "/data")
DATA_FILE = os.getenv("DATA_FILE")  # optional: tail exactly this one file instead of DATA_DIR
DATA_GLOB = os.getenv("DATA_GLOB", "multi_drift_dataset__*.csv")
MODEL_DIR = os.getenv("MODEL_DIR", "/app/models")
POLL_SECONDS = float(os.getenv("POLL_SECONDS", "5"))
DRY_RUN = os.getenv("DRY_RUN", "false").lower() == "true"

# How many *consecutive* is_drift=True samples an agent needs before we
# treat it as confirmed drift (report as DRIFT / call the enforcer).
# A single borderline IsolationForest call (decision_function just
# barely negative, e.g. -0.025) can trip is_drift on an otherwise
# normal agent - that's noise, not drift, and a real drift condition
# stays active for many samples in a row, so requiring 2 in a row costs
# one extra ~POLL_SECONDS of detection latency while filtering out
# exactly this kind of single-sample false positive.
#
# NOTE: this only protects against an isolated blip. If a false-positive
# condition (e.g. an under-floored baseline feature, or a workload change
# that's normal but wasn't in the training data) persists across many
# samples in a row, CONFIRM_SAMPLES=2 does nothing to filter it - that
# class of false positive has to be fixed upstream (baseline coverage,
# z-score floor, contamination) rather than patched here.
CONFIRM_SAMPLES = int(os.getenv("CONFIRM_SAMPLES", "2"))

# The monitor reads every agent CSV from the top on startup (see
# TailedFile), so after any restart it replays the whole backlog -
# potentially tens of thousands of rows from hours or days ago - through
# the detector. Scoring those rows is fine (predictions, metrics, and
# evaluate_stress_test.py all benefit from it), but ACTING on them is
# not: with DRY_RUN=false a restart would delete/isolate/quarantine pods
# because of drift that ended long ago, or against pods that no longer
# exist. Rows older than this are scored and logged as usual but never
# passed to the enforcer. Must comfortably exceed one collection
# interval (10s) + POLL_SECONDS + CONFIRM_SAMPLES worth of lag.
MITIGATION_MAX_ROW_AGE_SECONDS = float(os.getenv("MITIGATION_MAX_ROW_AGE_SECONDS", "120"))

# Where the monitor's own verdicts get persisted, one CSV per agent
# (predictions__<agent_id>.csv), mirroring the per-agent-file pattern
# multi_drift_agent.py already uses for the same reasons (single
# writer per file, no interleaving). Defaults to DATA_DIR so these
# land on the same volume as the agents' CSVs and stress_test_agent.py's
# ground_truth__<agent_id>.csv - detection/evaluate_stress_test.py reads
# all three from one directory.
PREDICTIONS_DIR = os.getenv("PREDICTIONS_DIR", DATA_DIR)

# BACKLOG HANDLING. The original behaviour (REPLAY_BACKLOG=true) replays every
# agent CSV from the top on each start. On a cluster whose agents have been
# writing for weeks that is millions of rows - at ~2,800 rows/minute the
# monitor would take a day to reach live data, and nothing could be mitigated
# or evaluated in the meantime. The default (REPLAY_BACKLOG=false) starts each
# file TAIL_ROWS rows from the end: enough to warm up the rolling window and
# then be live within seconds. Set REPLAY_BACKLOG=true to get the old behaviour.
REPLAY_BACKLOG = os.getenv("REPLAY_BACKLOG", "false").lower() == "true"
TAIL_ROWS = int(os.getenv("TAIL_ROWS", str(ROLLING_WINDOW + 10)))


ALL_CATEGORIES = list(DRIFT_CATEGORY_FEATURES.keys()) + ["ambiguous"]

_FILENAME_SAFE_RE = re.compile(r"[^A-Za-z0-9_.-]")


def _safe_filename_component(s: str) -> str:
    return _FILENAME_SAFE_RE.sub("_", s)


class PredictionLogger:
    """Appends one row per processed sample to
    predictions__<agent_id>.csv - the monitor's own verdict plus the
    same-row ground truth it was compared against, so
    evaluate_stress_test.py (or any other offline scorer) can compute
    precision/recall/category-accuracy/detection-latency after a run
    without re-parsing the monitor's stdout logs."""

    HEADER = [
        "timestamp", "agent_id", "anomaly_score", "is_drift", "confirmed",
        "predicted_category", "ground_truth_drift_active", "ground_truth_drift_type",
        "verdict_match", "category_match",
    ]

    def __init__(self, data_dir):
        self.data_dir = data_dir
        self._writers = {}  # agent_id -> (file handle, csv.writer)

    def _writer_for(self, agent_id):
        if agent_id not in self._writers:
            path = os.path.join(self.data_dir, f"predictions__{_safe_filename_component(agent_id)}.csv")
            needs_header = not (os.path.exists(path) and os.path.getsize(path) > 0)
            f = open(path, "a", newline="")
            writer = csv.writer(f)
            if needs_header:
                writer.writerow(self.HEADER)
                f.flush()
            self._writers[agent_id] = (f, writer)
        return self._writers[agent_id]

    def log(self, timestamp, agent_id, score, is_drift, confirmed, category,
            ground_truth_active, ground_truth_type, verdict_match, category_match):
        f, writer = self._writer_for(agent_id)
        try:
            writer.writerow([
                timestamp, agent_id, f"{score:.6f}", int(is_drift), int(confirmed),
                category or "", int(ground_truth_active), ground_truth_type,
                int(verdict_match), "" if category_match is None else int(category_match),
            ])
            f.flush()
        except OSError as e:
            print(f"[monitor] could not write prediction log for {agent_id}: {e}")


def _publish_metrics(agent_id, score, is_drift, confirmed, category, evidence,
                      ground_truth_active=None, ground_truth_type=None):
    METRIC_ANOMALY_SCORE.labels(agent_id=agent_id).set(score)
    METRIC_IS_DRIFT.labels(agent_id=agent_id).set(1 if is_drift else 0)
    METRIC_CONFIRMED.labels(agent_id=agent_id).set(1 if confirmed else 0)

    if ground_truth_active is not None:
        METRIC_PREDICTION_CORRECT.labels(agent_id=agent_id).set(
            1 if confirmed == bool(ground_truth_active) else 0)
        if confirmed:
            METRIC_CATEGORY_CORRECT.labels(agent_id=agent_id).set(
                1 if category == ground_truth_type else 0)

    # One gauge per known category, so Grafana can do e.g.
    # `sum by (category) (agent_drift_category)` for a fleet-wide
    # breakdown. Only the winning (confirmed) category is set to 1;
    # every other category is explicitly zeroed so a previous cycle's
    # winner doesn't linger as a stale 1 in Grafana.
    for cat in ALL_CATEGORIES:
        METRIC_CATEGORY.labels(agent_id=agent_id, category=cat).set(
            1 if (confirmed and cat == category) else 0)

    # Raw category z-score signal is published every cycle regardless of
    # confirmation - useful for watching a category's score build up
    # towards the confirmation threshold in Grafana before it flips.
    if evidence:
        for cat, cat_zscores in evidence.get("evidence", {}).items():
            avg_z = sum(cat_zscores.values()) / len(cat_zscores)
            METRIC_CATEGORY_SCORE.labels(agent_id=agent_id, category=cat).set(avg_z)


def wait_for_baseline():
    required = ["isolation_forest.pkl", "scaler.pkl", "baseline_stats.json"]
    while not all(os.path.exists(os.path.join(MODEL_DIR, f)) for f in required):
        print(f"[monitor] waiting for baseline model in {MODEL_DIR} "
              f"(run train_baseline.py first) ...")
        time.sleep(10)


def _row_age_seconds(ts_str):
    """Age of a CSV row, in seconds, from its own timestamp column.
    Agents write datetime.now().isoformat() (naive, container-local
    time - UTC in these images, same as this monitor's container), so
    a naive timestamp is compared against naive local now. Returns None
    if the timestamp can't be parsed."""
    try:
        ts = datetime.fromisoformat(ts_str)
    except (TypeError, ValueError):
        return None
    if ts.tzinfo is not None:
        return (datetime.now(timezone.utc) - ts).total_seconds()
    return (datetime.now() - ts).total_seconds()


def _tail_offset(path, n_rows, bytes_per_row=2048):
    """Byte offset of the start of the last `n_rows` complete lines of
    `path` (0 if the file is shorter). Reads only the end of the file."""
    size = os.path.getsize(path)
    start = max(0, size - n_rows * bytes_per_row)
    with open(path, "rb") as f:
        f.seek(start)
        chunk = f.read()
    if start > 0:                       # first line in the chunk is probably partial
        nl = chunk.find(b"\n")
        if nl < 0:
            return size
        start += nl + 1
        chunk = chunk[nl + 1:]
    lines = chunk.splitlines(keepends=True)
    if lines and not lines[-1].endswith(b"\n"):
        lines.pop()                     # the agent may be mid-write
    keep = lines[-n_rows:]
    return start + sum(len(l) for l in chunk.splitlines(keepends=True)[:len(lines) - len(keep)]) if lines else size


class TailedFile:
    """Tracks per-file read offset and header for one agent's CSV."""

    def __init__(self, path):
        self.path = path
        self.header = self._read_header()
        # Byte-exact offset past the header line, computed by actually
        # reading the header line's raw bytes rather than reconstructing
        # its length from the parsed field list (the previous
        # `len(",".join(header)) + 1` assumed no quoting/escaping and a
        # single trailing "\n" - both silently wrong for a header field
        # containing a comma, or a file using "\r\n" line endings).
        with open(path, "rb") as f:
            first_line = f.readline()
        self.offset = len(first_line)
        if not REPLAY_BACKLOG:
            self.offset = max(self.offset, _tail_offset(path, TAIL_ROWS))

    def _read_header(self):
        with open(self.path, newline="") as f:
            return next(csv.reader(f))

    def read_new_rows(self):
        """Read any bytes appended since self.offset, parse complete CSV
        rows out of them, advance self.offset. Returns a list of dicts."""
        try:
            size = os.path.getsize(self.path)
        except OSError:
            return []
        if size <= self.offset:
            return []

        with open(self.path, "r", newline="") as f:
            f.seek(self.offset)
            chunk = f.read()
            new_offset = f.tell()

        # Only keep complete lines - the last line may be a partial
        # write if we're racing the agent's own append.
        lines = chunk.splitlines(keepends=True)
        if lines and not lines[-1].endswith("\n"):
            incomplete = lines.pop()
            new_offset -= len(incomplete.encode())

        if not lines:
            return []
        self.offset = new_offset

        rows = []
        reader = csv.DictReader(io.StringIO("".join(lines)), fieldnames=self.header)
        for row in reader:
            if None in row.values() or len(row) != len(self.header):
                continue
            try:
                for col in RAW_NUMERIC_COLUMNS:
                    float(row[col])
            except (KeyError, ValueError, TypeError):
                continue
            rows.append(row)
        return rows


def discover_files(tailed: dict):
    """Add any new agent CSV files that have appeared since last check.
    Existing TailedFile entries (and their offsets) are left untouched."""
    if DATA_FILE:
        paths = [DATA_FILE] if os.path.exists(DATA_FILE) else []
    else:
        paths = glob.glob(os.path.join(DATA_DIR, DATA_GLOB))

    for path in paths:
        if path in tailed:
            continue
        try:
            tailed[path] = TailedFile(path)
            print(f"[monitor] now tailing {path}")
        except (OSError, StopIteration) as e:
            # File may exist but not have its header line written yet
            # (agent just created it) - try again next poll.
            print(f"[monitor] {path} not ready yet ({e}), will retry")


def wait_for_first_file():
    while True:
        if DATA_FILE:
            if os.path.exists(DATA_FILE):
                return
            print(f"[monitor] waiting for {DATA_FILE} to be created by an agent ...")
        else:
            if glob.glob(os.path.join(DATA_DIR, DATA_GLOB)):
                return
            print(f"[monitor] waiting for an agent to create a dataset file "
                  f"matching {os.path.join(DATA_DIR, DATA_GLOB)} ...")
        time.sleep(10)


def main():
    print("=" * 60)
    print("Real-time drift monitor starting")
    print(f"  data source : {DATA_FILE or os.path.join(DATA_DIR, DATA_GLOB)}")
    print(f"  model dir   : {MODEL_DIR}")
    print(f"  dry run     : {DRY_RUN}")
    print(f"  backlog     : {'replay everything' if REPLAY_BACKLOG else f'tail last {TAIL_ROWS} rows per file'}")
    print("=" * 60)

    metrics_port = int(os.getenv("METRICS_PORT", "8001"))
    try:
        start_http_server(metrics_port)
        print(f"[monitor] Prometheus metrics exposed on :{metrics_port}/metrics")
    except OSError as e:
        print(f"[monitor] could not start metrics server on :{metrics_port} ({e}) - continuing without it")

    wait_for_first_file()
    wait_for_baseline()

    try:
        detector = DriftDetector(MODEL_DIR)
    except StaleModelError as e:
        print(f"[monitor] FATAL: {e}")
        sys.exit(1)

    # Always constructed, even in dry-run: the enforcer's escalation
    # ladder / cooldown / rollback bookkeeping and logging all still
    # run in dry-run mode, just with every cluster-mutating call
    # skipped (see mitigation/enforcer.py's docstring). That means a
    # dry-run stress-test exercises and can be scored against the same
    # decision logic a live run would use.
    enforcer = MitigationEnforcer(dry_run=DRY_RUN)
    pred_logger = PredictionLogger(PREDICTIONS_DIR)

    tailed_files = {}  # path -> TailedFile
    windows = {}        # agent_id -> AgentWindow
    drift_streaks = {}  # agent_id -> count of consecutive is_drift=True samples
    stale_rows_seen = {}   # agent_id -> historical rows scored without mitigation so far
    caught_up = set()      # agents whose backlog replay has reached live data
    warned_bad_timestamp = False

    print("[monitor] baseline loaded, entering watch loop")

    while True:
        discover_files(tailed_files)

        for tf in tailed_files.values():
            rows = tf.read_new_rows()

            for row in rows:
                agent_id = row["agent_id"]
                if agent_id not in windows:
                    windows[agent_id] = AgentWindow()
                window = windows[agent_id]
                features = window.push(row)

                is_drift, score, category, evidence = detector.assess(features)

                if not window.warmed_up:
                    print(f"[monitor] agent={agent_id:28s} WARMING UP "
                          f"({window.samples_seen}/{window.window}) - skipping mitigation")
                    continue

                drift_streaks[agent_id] = drift_streaks.get(agent_id, 0) + 1 if is_drift else 0
                confirmed = drift_streaks[agent_id] >= CONFIRM_SAMPLES

                ground_truth_active = row["drift_active"] == "1"
                ground_truth_type = row.get("drift_type", "")
                verdict_match = confirmed == ground_truth_active
                category_match = (category == ground_truth_type) if confirmed else None

                _publish_metrics(agent_id, score, is_drift, confirmed, category, evidence,
                                  ground_truth_active=ground_truth_active,
                                  ground_truth_type=ground_truth_type)
                pred_logger.log(row["timestamp"], agent_id, score, is_drift, confirmed, category,
                                 ground_truth_active, ground_truth_type, verdict_match, category_match)

                true_label = "DRIFT" if ground_truth_active else "normal"
                verdict = "DRIFT" if confirmed else "normal"
                match = "match" if verdict == true_label else "MISMATCH"

                # Only surface a category once drift is CONFIRMED - an
                # unconfirmed single anomalous sample printing
                # "category=resource" right next to "predicted=normal"
                # read as contradictory/confusing. While unconfirmed we
                # still show the raw per-sample signal, but labeled
                # explicitly as a "candidate" rather than "category" so
                # it's clear it hasn't crossed the CONFIRM_SAMPLES bar.
                if confirmed:
                    print(f"[monitor] category_scores={evidence['category_scores']}")
                    print(f"[monitor] category_evidence={evidence['evidence']}")
                    cat_note = "match" if category_match else "MISMATCH"
                    note = f" [category vs ground_truth={ground_truth_type}: {cat_note}]"
                elif is_drift:
                    note = (f" [unconfirmed, streak={drift_streaks[agent_id]}/{CONFIRM_SAMPLES}, "
                            f"candidate_category={category}]")
                else:
                    note = ""

                display_category = category if confirmed else None
                print(f"[monitor] agent={agent_id:28s} score={score:+.3f} "
                      f"predicted={verdict:6s} category={str(display_category):14s} "
                      f"ground_truth={true_label:6s} ({match}){note}")

                # Every category - including ambiguous - now goes
                # through the enforcer; it has a safe, non-destructive
                # ladder step for ambiguous (flag for human review)
                # rather than the detector silently doing nothing with
                # a confirmed-drift sample. record_normal() is the
                # other half of the loop: it's what lets the enforcer
                # notice sustained recovery and roll back whatever
                # it did, rather than isolation/quarantine state
                # lingering forever once a drift episode ends.
                #
                # Stale-row guard: rows replayed from before this
                # process started (see MITIGATION_MAX_ROW_AGE_SECONDS
                # above) are scored and logged but never acted on.
                age = _row_age_seconds(row["timestamp"])
                if age is None and not warned_bad_timestamp:
                    print(f"[monitor] WARNING: could not parse row timestamp "
                          f"{row['timestamp']!r} - treating such rows as stale "
                          f"(no mitigation). If this persists, mitigation is "
                          f"effectively disabled.")
                    warned_bad_timestamp = True
                is_fresh = age is not None and age <= MITIGATION_MAX_ROW_AGE_SECONDS

                if not is_fresh:
                    stale_rows_seen[agent_id] = stale_rows_seen.get(agent_id, 0) + 1
                else:
                    if agent_id not in caught_up:
                        caught_up.add(agent_id)
                        n = stale_rows_seen.get(agent_id, 0)
                        if n:
                            print(f"[monitor] agent={agent_id} caught up with live data "
                                  f"({n} historical rows scored without mitigation)")
                    if confirmed:
                        enforcer.mitigate(agent_id, category, evidence)
                    elif not is_drift:
                        enforcer.record_normal(agent_id)

        time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    main()
