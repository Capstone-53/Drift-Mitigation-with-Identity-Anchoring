#!/usr/bin/env python3
"""
Ablation of the detector's components, re-scored offline from the raw agent CSVs.

Variants (all scored on the SAME rows, so differences are caused only by the component changed):
  A1  Isolation Forest only            flag = IF says anomaly
  A2  z-score only                     flag = max|z| > 6
  A3  Hybrid (proposed)                flag = IF OR z            (k = 2, with abstention)
  A4  Hybrid, no abstention            same flags, always reports the top-scoring category
  A5  Hybrid with k = 1 / 2 / 3        confirmation = k consecutive flags

Metrics are per-row against the ground truth stored in each CSV (drift_active / drift_type):
precision, recall, false-positive rate, category accuracy (among confirmed true positives), plus
episode detection rate and median latency.

Run from the agent-trust-v2 folder, after exporting data and model from the kind node:

    docker cp agent-trust-v2-control-plane:/mnt/agent-data   ./agent-data-export
    docker cp agent-trust-v2-control-plane:/mnt/agent-models ./agent-models-export
    python3 ablation_rescore.py --data ./agent-data-export --models ./agent-models-export \
            --since 2026-10-26T00:00:00

Outputs (in --out, default ./results): ablation.json, ablation.csv, ablation_rows.tex
"""
import argparse
import csv
import glob
import json
import os
import sys
from collections import Counter
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
for cand in (os.path.join(HERE, "detection"), os.path.join(HERE, "..", "detection")):
    if os.path.isdir(cand):
        sys.path.insert(0, cand)
import numpy as np  # noqa: E402
from feature_extractor import (AgentWindow, DRIFT_CATEGORY_FEATURES, FEATURE_COLUMNS,  # noqa: E402
                               RAW_NUMERIC_COLUMNS, row_to_feature_vector)
import drift_detector as dd  # noqa: E402

TAU = dd.STAT_ZSCORE_THRESHOLD
KAPPA = dd.MAX_FEATURE_ZSCORE_CONTRIBUTION
RHO = dd.CATEGORY_MARGIN_RATIO


def read_agent(path, since):
    rows, seen = [], set()
    with open(path, newline="") as f:
        for r in csv.DictReader(f):
            try:
                for c in RAW_NUMERIC_COLUMNS:
                    float(r[c])
                r["drift_active"], r["drift_type"], r["timestamp"]
            except (KeyError, ValueError, TypeError):
                continue
            if r["timestamp"] in seen or (since and r["timestamp"] < since):
                continue
            seen.add(r["timestamp"])
            rows.append(r)
    rows.sort(key=lambda r: r["timestamp"])
    return rows


def score_agent(det, rows):
    """Per-row raw signals after warm-up: iso flag, z flag, category (abstain / forced), truth."""
    win, feats, keep = AgentWindow(), [], []
    for r in rows:
        f = win.push(r)
        if win.warmed_up:
            feats.append(f)
            keep.append(r)
    if not feats:
        return []
    X = det.scaler.transform([row_to_feature_vector(f) for f in feats])
    iso = det.model.predict(X) == -1
    out = []
    for i, f in enumerate(feats):
        z = {c: det._zscore(f, c) for c in det.stats}
        zflag = max(abs(v) for v in z.values()) > TAU
        scores = {}
        for cat, cols in DRIFT_CATEGORY_FEATURES.items():
            capped = [min(max(z[c], 0.0), KAPPA) for c in cols]
            scores[cat] = sum(capped) / len(capped)
        ranked = sorted(scores.items(), key=lambda kv: kv[1], reverse=True)
        best, s1 = ranked[0]
        s2 = ranked[1][1]
        abstain = "ambiguous" if (s1 <= 0 or s1 < s2 * RHO) else best
        out.append({"t": datetime.fromisoformat(keep[i]["timestamp"]), "iso": bool(iso[i]), "z": bool(zflag),
                    "cat_abstain": abstain, "cat_forced": best,
                    "gt": keep[i]["drift_active"] == "1", "gt_type": keep[i]["drift_type"]})
    return out


def evaluate(seqs, flag_fn, k, cat_key, gap_s=60.0):
    c = Counter()
    lat, detected, episodes = [], 0, 0
    for seq in seqs:
        streak, conf = 0, []
        for s in seq:
            streak = streak + 1 if flag_fn(s) else 0
            conf.append(streak >= k)
        for s, cf in zip(seq, conf):
            if s["gt"]:
                if cf:
                    c["tp"] += 1
                    c["cat_total"] += 1
                    c["cat_ok"] += (s[cat_key] == s["gt_type"])
                else:
                    c["fn"] += 1
            else:
                c["fp" if cf else "tn"] += 1
        # episodes: every 0->1 transition of ground truth
        for i, s in enumerate(seq):
            if s["gt"] and (i == 0 or not seq[i - 1]["gt"]):
                episodes += 1
                prev, gap = s["t"], False
                for j in range(i, len(seq)):
                    if not seq[j]["gt"]:
                        break
                    if (seq[j]["t"] - prev).total_seconds() > gap_s:
                        gap = True
                    prev = seq[j]["t"]
                    if conf[j]:
                        detected += 1
                        if not gap:
                            lat.append((seq[j]["t"] - s["t"]).total_seconds())
                        break
    P = c["tp"] + c["fp"]
    return {
        "rows": sum(c[x] for x in ("tp", "fp", "fn", "tn")),
        "precision": 100 * c["tp"] / P if P else None,
        "recall": 100 * c["tp"] / (c["tp"] + c["fn"]) if (c["tp"] + c["fn"]) else None,
        "fpr": 100 * c["fp"] / (c["fp"] + c["tn"]) if (c["fp"] + c["tn"]) else None,
        "cat_acc": 100 * c["cat_ok"] / c["cat_total"] if c["cat_total"] else None,
        "episodes": episodes, "detected": detected,
        "lat_median_s": float(np.median(lat)) if lat else None,
    }


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--data", required=True, help="folder with multi_drift_dataset__*.csv")
    ap.add_argument("--models", required=True, help="folder with isolation_forest.pkl, scaler.pkl, baseline_stats.json")
    ap.add_argument("--prefix", default="stress-test-agents-", help="agent_id prefix to evaluate (stress fleet)")
    ap.add_argument("--since", default=None, help="naive-UTC ISO time; ignore older rows")
    ap.add_argument("--min-rows", type=int, default=30)
    ap.add_argument("--out", default="results")
    a = ap.parse_args()

    det = dd.DriftDetector(a.models)
    seqs = []
    for p in sorted(glob.glob(os.path.join(a.data, "multi_drift_dataset__*.csv"))):
        name = os.path.basename(p)[len("multi_drift_dataset__"):-4]
        if not name.startswith(a.prefix):
            continue
        s = score_agent(det, read_agent(p, a.since))
        if len(s) >= a.min_rows:
            seqs.append(s)
    if not seqs:
        sys.exit(f"No usable rows for prefix '{a.prefix}' in {a.data} (check --prefix / --since).")
    print(f"scored {sum(len(s) for s in seqs)} rows from {len(seqs)} pods")

    hyb = lambda s: s["iso"] or s["z"]
    V = {
        "A1 IsoForest only": evaluate(seqs, lambda s: s["iso"], 2, "cat_abstain"),
        "A2 z-score only": evaluate(seqs, lambda s: s["z"], 2, "cat_abstain"),
        "A3 Hybrid (proposed), k=2": evaluate(seqs, hyb, 2, "cat_abstain"),
        "A4 Hybrid, no abstention": evaluate(seqs, hyb, 2, "cat_forced"),
        "A5 Hybrid, k=1": evaluate(seqs, hyb, 1, "cat_abstain"),
        "A5 Hybrid, k=2": evaluate(seqs, hyb, 2, "cat_abstain"),
        "A5 Hybrid, k=3": evaluate(seqs, hyb, 3, "cat_abstain"),
    }
    f = lambda v, d=1: "n/a" if v is None else f"{v:.{d}f}"
    print(f"\n{'variant':28s}{'prec%':>8s}{'rec%':>8s}{'FPR%':>8s}{'cat%':>8s}{'detected':>10s}{'lat med s':>11s}")
    for n, m in V.items():
        print(f"{n:28s}{f(m['precision']):>8s}{f(m['recall']):>8s}{f(m['fpr']):>8s}{f(m['cat_acc']):>8s}"
              f"{str(m['detected'])+'/'+str(m['episodes']):>10s}{f(m['lat_median_s'], 0):>11s}")

    os.makedirs(a.out, exist_ok=True)
    json.dump(V, open(os.path.join(a.out, "ablation.json"), "w"), indent=2)
    with open(os.path.join(a.out, "ablation.csv"), "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["variant", "precision", "recall", "fpr", "cat_acc", "detected", "episodes", "lat_median_s"])
        for n, m in V.items():
            w.writerow([n, m["precision"], m["recall"], m["fpr"], m["cat_acc"], m["detected"], m["episodes"], m["lat_median_s"]])
    with open(os.path.join(a.out, "ablation_rows.tex"), "w") as fh:
        fh.write("% rows for Table (ablation); generated by ablation_rescore.py\n")
        for n, m in V.items():
            fh.write(f"{n.replace('&', 'and')} & {f(m['precision'])} & {f(m['recall'])} & {f(m['fpr'])} & {f(m['cat_acc'])} \\\\\n")
    print(f"\nwrote {a.out}/ablation.json, ablation.csv, ablation_rows.tex")


if __name__ == "__main__":
    main()
