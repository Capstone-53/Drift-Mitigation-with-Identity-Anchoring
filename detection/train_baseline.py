#!/usr/bin/env python3
"""
Trains the drift-detection baseline from historical data written by
multi_drift_agent.py.

Only rows with drift_type == "normal" are used to fit the model - this
mirrors how you'd do it in production: you don't have "drift" labels
for a live agent, so the model has to learn what NORMAL looks like and
flag deviations from that, rather than being trained to recognize each
drift category directly. The ground-truth drift_type/drift_active
columns in the CSV are only used afterward, in evaluate.py, to check
how well the unsupervised approach did.

Usage:
    python3 train_baseline.py --data /data \
                               --out  /app/models

`--data` may be a single CSV file (legacy) or, since agents now each
write their own file (see multi_drift_agent.py._init_csv), a directory
containing one CSV per agent - all of them are read and merged.
"""

import argparse
import json
import os
import pickle
import sys

import numpy as np
from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import StandardScaler

sys.path.insert(0, os.path.dirname(__file__))
from feature_extractor import (
    FEATURE_COLUMNS, AgentWindow, read_csv_rows, row_to_feature_vector,
    feature_schema_fingerprint, zscore_floor,
)

# A baseline captured from a single short-lived agent under one narrow,
# controlled workload doesn't represent the runtime variability a real
# fleet sees (different nodes, slightly different task mixes, GC pauses,
# etc). Below this many *distinct* normal agents, warn loudly instead of
# silently training a model that will over-fit to one process's
# idiosyncrasies and false-positive on any other agent that looks even
# slightly different.
MIN_NORMAL_AGENTS = 2

# This used to be 60 (~10 minutes/agent at the 10s collection interval)
# and that was a real bug, not just a conservative-but-safe minimum: 60
# rows across even several agents was consistently NOT ENOUGH for the
# per-feature std to clear zscore_floor() for low-magnitude, bursty
# features like network_tx_bytes/network_rx_bytes (their natural
# cycle-to-cycle jitter - e.g. whether a Prometheus scrape happened to
# land in a given 10s window - needs a lot more than 10 samples/agent
# to show its real spread). When that happens, std silently falls back
# to zscore_floor()'s 5%-of-mean value, which is tighter than the real
# background noise, and ordinary live traffic starts tripping z-scores
# of 5-20 purely from that artifact - see the post-training check below
# for the direct version of this same check, which is the one that
# actually matters; this row count is just a cheap first gate.
MIN_NORMAL_ROWS = 300

# Above this many rows, a feature landing on the zscore_floor() fallback
# is NOT a data-shortage signal - the sample is plenty big, so the
# feature is just genuinely very stable in normal operation (memory,
# error_rate, request_rate...). See the post-training check below.
WELL_SAMPLED_ROWS = 5 * MIN_NORMAL_ROWS


def build_feature_matrix(data_path, only_normal=True, since=None):
    """since: optional ISO timestamp (naive UTC, e.g. 2026-10-17T19:08:33).
    Rows older than it are ignored - use it to train only on data produced by
    the CURRENT agent code, when older rows in the same CSVs were written by an
    image whose metrics meant something different (e.g. state_transitions and
    request_rate_per_min used to be lifetime totals, now per-interval)."""
    windows = {}
    rows_out = []
    agent_ids = set()
    for row in read_csv_rows(data_path):
        if only_normal and row["drift_type"] != "normal":
            continue
        if since and str(row.get("timestamp", "")) < since:
            continue
        agent_id = row["agent_id"]
        agent_ids.add(agent_id)
        if agent_id not in windows:
            windows[agent_id] = AgentWindow()
        window = windows[agent_id]
        features = window.push(row)
        if not window.warmed_up:
            continue  # skip cold-start rows - see AgentWindow.warmed_up
        rows_out.append(row_to_feature_vector(features))
    return np.array(rows_out), agent_ids


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", required=True,
                     help="path to a multi_drift_dataset CSV, or a directory of per-agent CSVs")
    ap.add_argument("--out", default="./models", help="output dir for model artifacts")
    ap.add_argument("--contamination", type=float, default=0.01,
                     help="expected fraction of outliers even within 'normal' data. "
                          "Kept low (the training set is *supposed* to be 100%% "
                          "normal) because a high contamination value forces that "
                          "fraction of totally normal rows into the anomalous class "
                          "regardless of how normal they look - a direct source of "
                          "false positives once the same model scores live data. "
                          "This used to default to 0.05; lowered to 0.01.")
    ap.add_argument("--since", default=None,
                     help="only train on rows with timestamp >= this ISO time (naive UTC)")
    args = ap.parse_args()

    os.makedirs(args.out, exist_ok=True)

    print(f"Reading {args.data} ...")
    if args.since:
        print(f"Using only rows with timestamp >= {args.since}")
    X, agent_ids = build_feature_matrix(args.data, only_normal=True, since=args.since)
    if len(X) < MIN_NORMAL_ROWS:
        print(f"ERROR: only {len(X)} normal rows found - need at least "
              f"{MIN_NORMAL_ROWS} before training is meaningful (roughly "
              f"{MIN_NORMAL_ROWS // max(MIN_NORMAL_AGENTS, 1)}+ rows per agent, "
              f"~{MIN_NORMAL_ROWS // max(MIN_NORMAL_AGENTS, 1) * 10 // 60}+ minutes "
              f"each at the default 10s interval). Let the normal-agents "
              f"deployment run longer and try again.")
        sys.exit(1)
    if len(agent_ids) < MIN_NORMAL_AGENTS:
        print(f"WARNING: baseline built from only {len(agent_ids)} distinct "
              f"normal agent(s) ({sorted(agent_ids)}). A baseline this narrow "
              f"under-represents real fleet variability (different nodes, "
              f"timing jitter, etc) and can cause other, equally-normal "
              f"agents to be flagged as drift. Prefer running "
              f"k8s-normal-agents.yaml with multiple replicas for longer "
              f"before training, if possible.")
    print(f"Training on {len(X)} normal-agent rows from {len(agent_ids)} "
          f"agent(s), {X.shape[1]} features")

    scaler = StandardScaler()
    X_scaled = scaler.fit_transform(X)

    model = IsolationForest(
        n_estimators=200,
        contamination=args.contamination,
        random_state=42,
        n_jobs=-1,
    )
    model.fit(X_scaled)

    # Per-feature mean/std of the NORMAL baseline, used later by
    # drift_detector.py to categorize *which* drift type a flagged
    # agent looks like (largest z-score among a category's features).
    # zscore_floor() keeps near-constant columns from collapsing to a
    # ~0 std and turning ordinary noise into billions-scale "anomalies"
    # - see its docstring. It MUST be computed the same way here and in
    # drift_detector.py, which is why it lives in feature_extractor.py
    # instead of being duplicated (and able to silently drift apart) in
    # both places.
    stats = {}
    floored_features = []
    for i, col in enumerate(FEATURE_COLUMNS):
        mean = float(X[:, i].mean())
        raw_std = float(X[:, i].std())
        floor = zscore_floor(mean)
        if raw_std < floor:
            floored_features.append(col)
        stats[col] = {"mean": mean, "std": max(raw_std, floor)}

    with open(os.path.join(args.out, "isolation_forest.pkl"), "wb") as f:
        pickle.dump(model, f)
    with open(os.path.join(args.out, "scaler.pkl"), "wb") as f:
        pickle.dump(scaler, f)
    with open(os.path.join(args.out, "baseline_stats.json"), "w") as f:
        json.dump({
            # Metadata keys are prefixed with "_" so drift_detector.py
            # can tell them apart from real feature-stat entries when
            # it iterates the file.
            "_feature_schema_fingerprint": feature_schema_fingerprint(),
            "_trained_on_agents": sorted(agent_ids),
            "_trained_on_rows": len(X),
            "_floored_features": floored_features,
            "features": stats,
        }, f, indent=2)

    print(f"Saved model artifacts to {args.out}/")
    print("  isolation_forest.pkl, scaler.pkl, baseline_stats.json")

    # This is the check that actually matters - MIN_NORMAL_ROWS above is
    # just a cheap proxy for "was there enough data", this is the direct
    # symptom. A column landing here means its measured std came in
    # UNDER the 5%-of-mean floor, so the floor silently took over as its
    # effective std - meaning normal, real-world jitter in that feature
    # is very likely to produce inflated z-scores and false positives
    # (this is exactly what happened with network_tx_bytes/
    # network_rx_bytes on a too-small baseline sample). It's not
    # necessarily wrong - some features genuinely are that stable - but
    # it's always worth a second look before trusting this baseline.
    if floored_features:
        print("")
        well_sampled = len(X) >= WELL_SAMPLED_ROWS
        if well_sampled:
            # Plenty of data, so this is the benign case: these features
            # really are that stable. When the floor takes over it makes
            # their z-scores SMALLER than the raw std would (less
            # sensitive), so the risk is missing a subtle drift in them,
            # not false alarms.
            print(f"NOTE: {len(floored_features)} feature(s) use the zscore_floor() fallback "
                  f"(measured std < 5%-of-mean floor): {floored_features}")
            print(f"  With {len(X)} training rows this is not a data shortage - these "
                  f"features are simply very stable in normal operation. The floor makes "
                  f"their z-scores smaller (less sensitive), so the thing to watch for is "
                  f"missed subtle drift in them, not false positives.")
        else:
            # Small sample: the measured std itself is suspect, and a
            # too-small baseline is exactly how network_tx_bytes/
            # network_rx_bytes ended up with a std tighter than their
            # real jitter, which produced persistent false positives.
            print(f"WARNING: {len(floored_features)} feature(s) hit the zscore_floor() "
                  f"fallback - their measured std was SMALLER than the 5%-of-mean floor "
                  f"({floored_features}), and only {len(X)} rows (< {WELL_SAMPLED_ROWS}) "
                  f"went into this baseline.")
            print("  With a sample this small, that more likely means the measured variance "
                  "is understated than that the features are truly constant. Let "
                  "normal-agents run longer and retrain before trusting this baseline "
                  "(baseline_stats.json's _floored_features field records the list).")


if __name__ == "__main__":
    main()
