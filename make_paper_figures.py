#!/usr/bin/env python3
"""
Paper figures for agent-trust-v2 (IEEE single-column size, vector PDF + 300-dpi PNG).

Inputs
  results/individual_results.json   written by evaluate_individual.py            (required)
  results/ablation.json             written by ablation_rescore.py               (optional)
  --mitigation-log PATH             mitigation_log.csv from the exported data    (optional)
  STRESS dict below                 numbers printed by `./run.sh stress 30`      (edit after re-running)

Usage
  pip install matplotlib numpy
  python3 make_paper_figures.py --mitigation-log agent-data-export/mitigation_log.csv
Output: ./figs/*.pdf and ./figs/*.png   (use \\includegraphics{figs/<name>} in the paper)
"""
import argparse
import csv
import json
import math
import os
from collections import Counter, defaultdict

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

# --------------------------------------------------------------------------------------------
# Numbers from the 30-minute stress test (stress-test fleet section of evaluate_stress_test.py).
# Re-run `./run.sh stress 30` on a clean cluster and update these if your numbers change.
# --------------------------------------------------------------------------------------------
STRESS = {
    "precision": 73.1, "precision_grace": 80.6, "recall": 85.7, "fpr": 12.24, "cat_acc": 95.3,
    "episodes_detected": 133, "episodes_total": 144,
    "lat_median": 12.0, "lat_p90": 17.2, "lat_max": 18.0,
    "fp_total": 179, "fp_lag": 60, "fp_spurious": 117,
    "never_drift_fpr": 7.828, "never_drift_rows": 14921, "never_drift_fp": 1168,
    # confusion on confirmed rows during real drift, all agents (% of each true row)
    "confusion": {
        "communication": {"communication": 91.6, "resource": 5.7, "ambiguous": 2.6, "performance": 0.1},
        "operational": {"operational": 89.5, "resource": 7.5, "ambiguous": 2.9, "communication": 0.1},
        "performance": {"performance": 99.5, "ambiguous": 0.5},
        "resource": {"resource": 99.9, "ambiguous": 0.1},
    },
}

CATS = ["performance", "resource", "communication", "operational"]
PRED_COLS = CATS + ["ambiguous"]
ABBR = {"performance": "Perf.", "resource": "Res.", "communication": "Comm.", "operational": "Oper.",
        "ambiguous": "Ambig."}
BLUE, GREEN, ORANGE, RED, GREY, PURPLE = "#2b6cb0", "#2f855a", "#dd8b1a", "#c53030", "#718096", "#6b46c1"

plt.rcParams.update({
    "font.family": "serif", "font.size": 8, "axes.labelsize": 8, "axes.titlesize": 8,
    "xtick.labelsize": 7.5, "ytick.labelsize": 7.5, "legend.fontsize": 7,
    "axes.spines.top": False, "axes.spines.right": False, "pdf.fonttype": 42,
    "figure.dpi": 150, "savefig.bbox": "tight",
})
W1 = (3.45, 2.45)      # one IEEE column
W2 = (7.1, 2.6)        # two columns


def wilson(k, n, z=1.96):
    if n == 0:
        return (0.0, 0.0)
    p = k / n
    d = 1 + z * z / n
    c = (p + z * z / (2 * n)) / d
    h = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / d
    return max(0, c - h) * 100, min(1, c + h) * 100


def save(fig, name):
    os.makedirs("figs", exist_ok=True)
    for ext in ("pdf", "png"):
        fig.savefig(os.path.join("figs", f"{name}.{ext}"), dpi=300)
    plt.close(fig)
    print("saved figs/" + name + ".pdf/.png")


def err(k, n):
    lo, hi = wilson(k, n)
    p = 100 * k / n if n else 0
    return p, [[p - lo], [hi - p]]


# ---------------------------------------------------------------- confusion matrices
def heat(ax, M, rows, cols, title=None, counts=None):
    ax.imshow(M, cmap="Blues", vmin=0, vmax=100, aspect="auto")
    ax.set_xticks(range(len(cols)), [ABBR[c] for c in cols])
    ax.set_yticks(range(len(rows)), [ABBR[r] for r in rows])
    for i in range(M.shape[0]):
        for j in range(M.shape[1]):
            v = M[i, j]
            ax.text(j, i, f"{v:.1f}" if v >= 0.05 else "0", ha="center", va="center", fontsize=7,
                    color="white" if v > 55 else "black")
    ax.set_xlabel("Predicted category")
    ax.set_ylabel("True drift type")
    for s in ax.spines.values():
        s.set_visible(False)
    if title:
        ax.set_title(title)


def fig_confusion(ind):
    # (a) per-row confusion from the fixed-type agents (counts in the JSON)
    cnt = defaultdict(Counter)
    for key, n in ind.get("confusion", {}).items():
        t, p = key.split("->")
        cnt[t][p] += n
    M = np.zeros((4, 5))
    for i, t in enumerate(CATS):
        tot = sum(cnt[t].values()) or 1
        for j, p in enumerate(PRED_COLS):
            M[i, j] = 100 * cnt[t][p] / tot
    fig, ax = plt.subplots(figsize=W1)
    heat(ax, M, CATS, PRED_COLS)
    save(fig, "fig_confusion_individual")
    # (b) all-agent confusion from the stress run
    M2 = np.zeros((4, 5))
    for i, t in enumerate(CATS):
        for j, p in enumerate(PRED_COLS):
            M2[i, j] = STRESS["confusion"].get(t, {}).get(p, 0.0)
    fig, ax = plt.subplots(figsize=W1)
    heat(ax, M2, CATS, PRED_COLS)
    save(fig, "fig_confusion_stress")


# ---------------------------------------------------------------- per-category performance
def fig_per_category(ind):
    pc = ind["per_category"]
    x = np.arange(len(CATS))
    w = 0.26
    fig, ax = plt.subplots(figsize=W1)
    series = [("Recall", "confirmed_tp", "positive_rows", BLUE, ""),
              ("Steady-state recall", "steady_tp", "steady_pos", GREEN, "//"),
              ("Category accuracy", "cat_ok", "cat_total", ORANGE, "..")]
    for i, (lab, kk, nn, col, hatch) in enumerate(series):
        vals, lo, hi = [], [], []
        for c in CATS:
            p, e = err(pc[c][kk], pc[c][nn])
            vals.append(p); lo.append(e[0][0]); hi.append(e[1][0])
        ax.bar(x + (i - 1) * w, vals, w, color=col, hatch=hatch, edgecolor="white", label=lab,
               yerr=[lo, hi], capsize=1.5, error_kw={"lw": 0.7})
    ax.set_xticks(x, [ABBR[c] for c in CATS])
    ax.set_ylim(50, 102)
    ax.set_ylabel("Percent (95% Wilson CI)")
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, 1.2), ncol=3, frameon=False, fontsize=6.3, columnspacing=0.8, handlelength=1.2)
    save(fig, "fig_per_category")


# ---------------------------------------------------------------- latency
def fig_latency(ind):
    pc = ind["per_category"]
    x = np.arange(len(CATS))
    med = [pc[c].get("latency_s_median") or 0 for c in CATS]
    p90 = [pc[c].get("latency_s_p90") or 0 for c in CATS]
    fig, ax = plt.subplots(figsize=W1)
    ax.bar(x - 0.18, med, 0.36, color=BLUE, label="Median")
    ax.bar(x + 0.18, p90, 0.36, color=ORANGE, hatch="//", edgecolor="white", label="p90")
    for xi, v in zip(x - 0.18, med):
        ax.text(xi, v * 1.08, f"{v:.0f}", ha="center", fontsize=6.5)
    for xi, v in zip(x + 0.18, p90):
        ax.text(xi, v * 1.08, f"{v:.0f}", ha="center", fontsize=6.5)
    ax.set_yscale("log")
    ax.set_ylim(5, max(p90 + [50]) * 2.2)
    ax.set_xticks(x, [ABBR[c] for c in CATS])
    ax.set_ylabel("Detection latency (s, log scale)")
    ax.legend(frameon=False, loc="upper left")
    save(fig, "fig_latency")


# ---------------------------------------------------------------- stress headline
def fig_stress_headline():
    names = ["Precision", "Precision\n(60 s grace)", "Recall", "Category\naccuracy", "FPR"]
    vals = [STRESS["precision"], STRESS["precision_grace"], STRESS["recall"], STRESS["cat_acc"], STRESS["fpr"]]
    cols = [BLUE, BLUE, GREEN, ORANGE, RED]
    fig, ax = plt.subplots(figsize=W1)
    bars = ax.bar(names, vals, color=cols)
    for b, v in zip(bars, vals):
        ax.text(b.get_x() + b.get_width() / 2, v + 1.5, f"{v:.1f}", ha="center", fontsize=7)
    ax.set_ylim(0, 112)
    ax.set_ylabel("Percent")
    ax.tick_params(axis="x", labelsize=6.5)
    save(fig, "fig_stress_headline")


# ---------------------------------------------------------------- false positives
def fig_false_positives(ind):
    fp = ind["false_positives"]
    fig, (a1, a2) = plt.subplots(1, 2, figsize=W2, gridspec_kw={"width_ratios": [1.5, 1]})
    labels = ["Healthy agents\n(fixed-type run)", "Pre-onset rows\n(drifting pods)", "Stress fleet", "Never-drifting\n(stress run)"]
    n1, k1 = fp["normal_agents"]["rows"], fp["normal_agents"]["confirmed_fp"]
    n2, k2 = fp["pre_onset"]["rows"], fp["pre_onset"]["confirmed_fp"]
    vals = [100 * k1 / n1 if n1 else 0, 100 * k2 / n2 if n2 else 0, STRESS["fpr"], STRESS["never_drift_fpr"]]
    lo = [0, 0, 0, 0]; hi = [0, 0, 0, 0]
    for i, (k, n) in enumerate([(k1, n1), (k2, n2)]):
        if n:
            l, h = wilson(k, n); lo[i] = vals[i] - l; hi[i] = h - vals[i]
    a1.bar(labels, vals, color=[GREY, GREY, RED, RED], yerr=[lo, hi], capsize=2, error_kw={"lw": 0.7})
    for i, v in enumerate(vals):
        a1.text(i, v + 1.2, f"{v:.1f}", ha="center", fontsize=7)
    a1.set_ylabel("False-positive rate (%)")
    a1.tick_params(axis="x", labelsize=6.3)
    a1.set_ylim(0, max(vals) * 1.25 + 2)
    a1.set_title("(a) FPR by population")
    a2.bar(["Stress-test\nfalse positives"], [STRESS["fp_lag"]], color=ORANGE, label=f"Within 60 s after episode end ({STRESS['fp_lag']})")
    a2.bar(["Stress-test\nfalse positives"], [STRESS["fp_spurious"]], bottom=[STRESS["fp_lag"]], color=RED,
           label=f"Spurious ({STRESS['fp_spurious']})")
    a2.set_ylabel("Count")
    a2.legend(frameon=False, loc="upper right", fontsize=6.3)
    a2.set_ylim(0, STRESS["fp_total"] * 1.35)
    a2.set_title("(b) Timing of stress-test FPs")
    fig.tight_layout()
    save(fig, "fig_false_positives")


# ---------------------------------------------------------------- mitigation actions
def fig_mitigation(path):
    rows = []
    with open(path, newline="") as f:
        rd = csv.reader(f)
        for r in rd:
            if len(r) >= 6 and r[0] != "timestamp":
                rows.append(r)
    cnt = defaultdict(Counter)
    outcomes = Counter()
    for r in rows:
        cat, action, outcome = r[2], r[4], r[5]
        outcomes[outcome] += 1
        if outcome == "applied":
            cnt[cat][action] += 1
    actions = sorted({a for c in cnt.values() for a in c})
    pal = [BLUE, GREEN, ORANGE, RED, PURPLE, GREY, "#319795"]
    fig, ax = plt.subplots(figsize=W1)
    bottom = np.zeros(len(CATS))
    for i, a in enumerate(actions):
        vals = np.array([cnt[c][a] for c in CATS], float)
        ax.bar([ABBR[c] for c in CATS], vals, bottom=bottom, color=pal[i % len(pal)], label=a.replace("_", " "),
               edgecolor="white", linewidth=0.4)
        bottom += vals
    ax.set_ylabel("Applied actions (audit log)")
    ax.legend(frameon=False, fontsize=6.5)
    save(fig, "fig_mitigation_actions")
    print("  audit-log outcomes:", dict(outcomes))


# ---------------------------------------------------------------- ablation
def fig_ablation(path):
    V = json.load(open(path))
    names = [n for n in V if n.startswith(("A1", "A2", "A3", "A4"))]
    short = [n.split(" ")[0] for n in names]
    x = np.arange(len(names))
    w = 0.2
    fig, ax = plt.subplots(figsize=W1)
    for i, (key, lab, col, h) in enumerate([("precision", "Precision", BLUE, ""), ("recall", "Recall", GREEN, "//"),
                                            ("fpr", "FPR", RED, ".."), ("cat_acc", "Cat. acc.", ORANGE, "xx")]):
        ax.bar(x + (i - 1.5) * w, [V[n][key] or 0 for n in names], w, color=col, hatch=h, edgecolor="white", label=lab)
    ax.set_xticks(x, short)
    ax.set_ylabel("Percent")
    ax.legend(frameon=False, ncol=2, fontsize=6.3, loc="upper center", bbox_to_anchor=(0.5, 1.22))
    save(fig, "fig_ablation_components")
    ks = [n for n in V if n.startswith("A5")]
    if ks:
        fig, ax = plt.subplots(figsize=W1)
        kk = [n.split("k=")[1] for n in ks]
        ax.plot(kk, [V[n]["precision"] for n in ks], "o-", color=BLUE, label="Precision")
        ax.plot(kk, [V[n]["recall"] for n in ks], "s--", color=GREEN, label="Recall")
        ax.set_xlabel("Confirmation samples $k$")
        ax.set_ylabel("Percent")
        ax2 = ax.twinx()
        ax2.spines["right"].set_visible(True)
        ax2.plot(kk, [V[n]["lat_median_s"] or 0 for n in ks], "^:", color=ORANGE, label="Median latency")
        ax2.set_ylabel("Median latency (s)")
        h1, l1 = ax.get_legend_handles_labels(); h2, l2 = ax2.get_legend_handles_labels()
        ax.legend(h1 + h2, l1 + l2, frameon=False, fontsize=6.5, loc="lower left")
        save(fig, "fig_ablation_k")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--individual", default="results/individual_results.json")
    ap.add_argument("--ablation", default="results/ablation.json")
    ap.add_argument("--mitigation-log", default=None)
    a = ap.parse_args()

    ind = json.load(open(a.individual))
    fig_confusion(ind)
    fig_per_category(ind)
    fig_latency(ind)
    fig_stress_headline()
    fig_false_positives(ind)
    if a.mitigation_log and os.path.exists(a.mitigation_log):
        fig_mitigation(a.mitigation_log)
    else:
        print("skipped mitigation figure (pass --mitigation-log agent-data-export/mitigation_log.csv)")
    if os.path.exists(a.ablation):
        fig_ablation(a.ablation)
    else:
        print("skipped ablation figures (run ablation_rescore.py first)")


if __name__ == "__main__":
    main()
