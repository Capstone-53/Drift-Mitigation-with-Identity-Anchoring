#!/usr/bin/env python3
"""
Per-category ("individual") evaluation of the drift detector.

"Individual" agents are the fixed-type fleets  <category>-drift-agents-*  (performance, resource,
communication, operational). Each pod behaves normally for DRIFT_DELAY seconds, then drifts with ONE
type until it stops. The normal-agents-* fleet never drifts. Both write ground truth into every row, and
the monitor copies it into predictions__<agent>.csv next to its own verdict, so everything needed is in
predictions__*.csv (+ mitigation_log.csv for a contamination check).

What is reported, per category
  * recall              confirmed drift / rows where drift is really active   (Wilson 95% CI)
  * steady-state recall same, ignoring the first --grace rows after onset (the confirmation lag)
  * single-sample recall  is_drift (before the k-consecutive confirmation) / drift rows
  * category accuracy   predicted category == true type, among confirmed drift rows (Wilson 95% CI)
  * ambiguous rate      confirmed rows whose category was "ambiguous"/empty (the abstention path)
  * detection latency   seconds AND samples from the first real drift row to the first confirmed row
  * confusion           where mis-categorized rows went
and overall
  * false-positive rate on rows with NO real drift: normal agents, and the pre-onset rows of the
    drifting agents (Wilson 95% CI)  - this is the number that makes precision meaningful.

Why precision is not a headline here: a fixed-type agent is drifting for almost its whole life, so nearly
every row is a positive. Precision on such data is ~100% by construction and says little. Use recall,
category accuracy, latency and the false-positive rate; precision/F1 belong to the stress test, where
drift starts AND stops.

Mitigation contamination: the `throttle` action dampens an agent's drift in place. Rows from the first
APPLIED throttle onward measure the closed loop, not the detector, so they are dropped from detector
statistics unless --keep-mitigated is given. (Agents outside the monitor's live allow-list are never
throttled, which is the cleanest setup.)

Assumption: agent timestamps are naive local time of the container (UTC in the default images); the
enforcer logs UTC. They are compared as UTC.

Usage
    docker cp agent-trust-v2-control-plane:/mnt/agent-data ./agent-data-export
    python3 detection/evaluate_individual.py --dir ./agent-data-export --since 2026-10-26T09:00:00
Outputs (in --out, default ./results): individual_results.json, individual_per_category.csv,
individual_tables.tex
"""

import argparse
import csv
import glob
import json
import math
import os
import re
from collections import Counter, defaultdict
from datetime import datetime, timezone

CATEGORIES = ["performance", "resource", "communication", "operational"]
SAMPLE_SECONDS = 10.0


# ------------------------------------------------------------------ helpers
def parse_ts(s):
    t = datetime.fromisoformat(s)
    return t if t.tzinfo else t.replace(tzinfo=timezone.utc)


def read_csv(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def wilson(k, n, z=1.96):
    """95% Wilson score interval for a proportion; (None, None) if n == 0."""
    if n == 0:
        return None, None
    p = k / n
    d = 1 + z * z / n
    c = (p + z * z / (2 * n)) / d
    h = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / d
    return max(0.0, c - h), min(1.0, c + h)


def pct(k, n, digits=1):
    return None if n == 0 else round(100.0 * k / n, digits)


def fmt_rate(k, n, digits=1):
    if n == 0:
        return "n/a"
    lo, hi = wilson(k, n)
    return f"{100*k/n:.{digits}f}% [{100*lo:.{digits}f}, {100*hi:.{digits}f}] (n={n})"


def median(xs):
    if not xs:
        return None
    xs = sorted(xs)
    m = len(xs) // 2
    return xs[m] if len(xs) % 2 else (xs[m - 1] + xs[m]) / 2


def pctile(xs, q):
    if not xs:
        return None
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(q * len(xs)))]


def classify(agent_id):
    """-> ('fixed', category) | ('normal', None) | ('other', None)"""
    for c in CATEGORIES:
        if re.match(rf"^{c}-drift-agents-", agent_id):
            return "fixed", c
    if agent_id.startswith("normal-agents-"):
        return "normal", None
    return "other", None


# ------------------------------------------------------------------ loading
def load_predictions(data_dir, since, until):
    """{agent_id: [rows sorted by time]}, duplicates dropped (monitor restarts re-score history; the
    LAST verdict per (agent, timestamp) wins), plus counters for the data-quality report."""
    by_ts = defaultdict(dict)
    total = 0
    for path in sorted(glob.glob(os.path.join(data_dir, "predictions__*.csv"))):
        for r in read_csv(path):
            total += 1
            by_ts[r["agent_id"]][r["timestamp"]] = r
    out, kept, outside = {}, 0, 0
    for aid, rows in by_ts.items():
        keep = []
        for r in rows.values():
            t = parse_ts(r["timestamp"])
            if (since and t < since) or (until and t > until):
                outside += 1
                continue
            r["_t"] = t
            keep.append(r)
        keep.sort(key=lambda r: r["_t"])
        if keep:
            out[aid] = keep
            kept += len(keep)
    return out, {"raw_rows": total, "duplicates_dropped": total - sum(len(v) for v in by_ts.values()),
                 "outside_time_window": outside, "rows_kept": kept}


def first_applied_throttle(data_dir):
    p = os.path.join(data_dir, "mitigation_log.csv")
    res = {}
    if not os.path.exists(p):
        return res
    for r in read_csv(p):
        if r.get("action") == "throttle" and r.get("outcome") == "applied":
            t = parse_ts(r["timestamp"])
            if r["agent_id"] not in res or t < res[r["agent_id"]]:
                res[r["agent_id"]] = t
    return res


# ------------------------------------------------------------------ evaluation
def eval_run(rows, grace, gap_seconds):
    """Evaluate one pod's row sequence. A pod can contain several drift episodes (a container restart
    resets the agent, which then drifts again after DRIFT_DELAY). Every 0->1 transition of the ground-truth
    flag starts one episode. Returns (counters, confusion, [episode dicts])."""
    gt = [r["ground_truth_drift_active"] == "1" for r in rows]
    conf = [r["confirmed"] == "1" for r in rows]
    flag = [r["is_drift"] == "1" for r in rows]
    onsets = [i for i in range(len(rows)) if gt[i] and (i == 0 or not gt[i - 1])]
    in_grace = set()
    for o in onsets:
        j = o
        while j < len(rows) and gt[j] and j < o + grace:
            in_grace.add(j)
            j += 1

    c = Counter()
    confusion = Counter()
    for i, r in enumerate(rows):
        if gt[i]:
            c["pos"] += 1
            c["flag_pos"] += flag[i]
            if conf[i]:
                c["tp"] += 1
                truth = r["ground_truth_drift_type"]
                pred = r["predicted_category"] or "none"
                confusion[(truth, pred)] += 1
                c["cat_ok"] += (pred == truth)
                c["cat_total"] += 1
                c["ambiguous"] += (pred in ("ambiguous", "none"))
            if i not in in_grace:
                c["ss_pos"] += 1
                c["ss_tp"] += conf[i]
        else:
            c["neg"] += 1
            c["fp"] += conf[i]
            c["flag_neg"] += flag[i]

    episodes = []
    for o in onsets:
        det = None
        spans_gap = False
        prev = rows[o]["_t"]
        for i in range(o, len(rows)):
            if not gt[i]:
                break
            if (rows[i]["_t"] - prev).total_seconds() > gap_seconds:
                spans_gap = True
            prev = rows[i]["_t"]
            if conf[i]:
                det = i
                break
        episodes.append({"detected": det is not None, "spans_gap": spans_gap,
                         "latency_s": (rows[det]["_t"] - rows[o]["_t"]).total_seconds() if det is not None else None,
                         "latency_samples": (det - o + 1) if det is not None else None})
    return c, confusion, episodes


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dir", default="/data", help="folder with predictions__*.csv (+ mitigation_log.csv)")
    ap.add_argument("--since", help="ISO time; only rows at/after it (use the time you deployed the CURRENT "
                                    "agent/monitor/model versions so stale history is excluded)")
    ap.add_argument("--until", help="ISO time; only rows at/before it")
    ap.add_argument("--skip-first", type=int, default=0, help="drop the first N rows of every pod (warm-up)")
    ap.add_argument("--grace", type=int, default=3, help="rows after drift onset ignored for steady-state recall")
    ap.add_argument("--gap-seconds", type=float, default=60.0,
                    help="gap between rows treated as a VM/cluster pause: latency in seconds is then not "
                         "reported for that run (latency in samples still is)")
    ap.add_argument("--min-rows", type=int, default=30, help="ignore pods with fewer scored rows than this")
    ap.add_argument("--keep-mitigated", action="store_true",
                    help="do NOT drop rows after an applied throttle (mixes closed-loop effects into detector stats)")
    ap.add_argument("--out", default="results")
    a = ap.parse_args()

    since = parse_ts(a.since) if a.since else None
    until = parse_ts(a.until) if a.until else None
    preds, dq = load_predictions(a.dir, since, until)
    throttled = {} if a.keep_mitigated else first_applied_throttle(a.dir)

    warn = []
    runs = defaultdict(list)          # category|normal -> list of (agent_id, rows)
    skipped_small, skipped_other, dropped_mitigated_rows = [], [], 0
    for aid, rows in sorted(preds.items()):
        kind, cat = classify(aid)
        if kind == "other":
            skipped_other.append(aid)
            continue
        if a.skip_first:
            rows = rows[a.skip_first:]
        if aid in throttled:
            n0 = len(rows)
            rows = [r for r in rows if r["_t"] < throttled[aid]]
            dropped_mitigated_rows += n0 - len(rows)
        if len(rows) < a.min_rows:
            skipped_small.append((aid, len(rows)))
            continue
        runs["normal" if kind == "normal" else cat].append((aid, rows))

    if not any(runs[c] for c in CATEGORIES) and not runs["normal"]:
        print(f"No usable predictions found under {a.dir} (after filters). "
              f"Check --dir / --since. Pods seen: {sorted(preds)[:6]}")
        return

    # ---------------- per category
    per = {}
    confusion_all = Counter()
    neg_pre = Counter()
    for cat in CATEGORIES:
        agg, lat_s, lat_n, det, undetected, gap_det, no_onset, n_ep = Counter(), [], [], 0, 0, 0, 0, 0
        for aid, rows in runs[cat]:
            c, conf, eps = eval_run(rows, a.grace, a.gap_seconds)
            agg.update(c)
            confusion_all.update(conf)
            neg_pre["rows"] += c["neg"]
            neg_pre["fp"] += c["fp"]
            neg_pre["flag"] += c["flag_neg"]
            if not eps:
                no_onset += 1
            for ep in eps:
                n_ep += 1
                if ep["detected"]:
                    det += 1
                    lat_n.append(ep["latency_samples"])
                    if ep["spans_gap"]:
                        gap_det += 1
                    else:
                        lat_s.append(ep["latency_s"])
                else:
                    undetected += 1
        per[cat] = {
            "runs": len(runs[cat]), "runs_with_onset": len(runs[cat]) - no_onset, "episodes": n_ep,
            "runs_detected": det, "runs_undetected": undetected, "runs_gap_detected": gap_det,
            "positive_rows": agg["pos"], "confirmed_tp": agg["tp"],
            "recall": pct(agg["tp"], agg["pos"]), "recall_ci": wilson(agg["tp"], agg["pos"]),
            "steady_recall": pct(agg["ss_tp"], agg["ss_pos"]), "steady_ci": wilson(agg["ss_tp"], agg["ss_pos"]),
            "steady_pos": agg["ss_pos"], "steady_tp": agg["ss_tp"],
            "single_sample_recall": pct(agg["flag_pos"], agg["pos"]),
            "category_accuracy": pct(agg["cat_ok"], agg["cat_total"]),
            "cat_ci": wilson(agg["cat_ok"], agg["cat_total"]),
            "cat_ok": agg["cat_ok"], "cat_total": agg["cat_total"],
            "ambiguous_rate": pct(agg["ambiguous"], agg["cat_total"]),
            "latency_s_median": median(lat_s), "latency_s_p90": pctile(lat_s, 0.9),
            "latency_samples_median": median(lat_n), "latency_samples_max": max(lat_n) if lat_n else None,
            "pre_onset_rows": agg["neg"], "pre_onset_fp": agg["fp"],
        }

    # ---------------- false positives on rows with no real drift
    normal_c = Counter()
    for aid, rows in runs["normal"]:
        c, conf, _eps = eval_run(rows, a.grace, a.gap_seconds)
        normal_c.update(c)
    fpr = {
        "normal_agents": {"runs": len(runs["normal"]), "rows": normal_c["neg"], "confirmed_fp": normal_c["fp"],
                          "flagged": normal_c["flag_neg"]},
        "pre_onset": {"rows": neg_pre["rows"], "confirmed_fp": neg_pre["fp"], "flagged": neg_pre["flag"]},
    }
    tot_rows = neg_pre["rows"] + normal_c["neg"]
    tot_fp = neg_pre["fp"] + normal_c["fp"]
    tot_flag = neg_pre["flag"] + normal_c["flag_neg"]
    fpr["pooled"] = {"rows": tot_rows, "confirmed_fp": tot_fp, "flagged": tot_flag}

    # ---------------- overall
    P = sum(per[c]["positive_rows"] for c in CATEGORIES)
    TP = sum(per[c]["confirmed_tp"] for c in CATEGORIES)
    CO = sum(per[c]["cat_ok"] for c in CATEGORIES)
    CT = sum(per[c]["cat_total"] for c in CATEGORIES)
    overall = {"positive_rows": P, "confirmed_tp": TP, "recall": pct(TP, P), "recall_ci": wilson(TP, P),
               "category_accuracy": pct(CO, CT), "cat_ci": wilson(CO, CT)}

    # ---------------- data-quality warnings
    for c in CATEGORIES:
        if per[c]["runs"] < 3:
            warn.append(f"{c}: only {per[c]['runs']} run(s) (pods). Aim for >=3 independent pods per category.")
        if per[c]["positive_rows"] < 200:
            warn.append(f"{c}: only {per[c]['positive_rows']} drift rows; intervals will be wide.")
        if per[c]["runs"] and per[c]["runs_with_onset"] < per[c]["runs"]:
            warn.append(f"{c}: {per[c]['runs']-per[c]['runs_with_onset']} run(s) never started drifting in the window.")
    if tot_rows < 1000:
        warn.append(f"only {tot_rows} no-drift rows in total: the false-positive rate is weakly determined "
                    f"(run the normal agents longer; 0 FPs in n rows still only bounds FPR near 3/n).")
    if dropped_mitigated_rows:
        warn.append(f"dropped {dropped_mitigated_rows} rows from pods after an applied throttle (use --keep-mitigated to keep).")
    if not a.since:
        warn.append("no --since given: rows from older agent/baseline versions may be included.")

    # ---------------- print
    print("=" * 78)
    print("INDIVIDUAL DRIFT DETECTOR EVALUATION")
    print("=" * 78)
    print(f"data: {a.dir}   window: {a.since or 'start'} .. {a.until or 'end'}")
    print(f"rows: {dq['raw_rows']} read, {dq['duplicates_dropped']} duplicate(s) dropped, "
          f"{dq['outside_time_window']} outside window, {dq['rows_kept']} kept")
    print(f"pods used: " + ", ".join(f"{c}={per[c]['runs']}" for c in CATEGORIES) + f", normal={len(runs['normal'])}")
    if skipped_small:
        print(f"skipped (fewer than {a.min_rows} rows): " + ", ".join(f"{x}({n})" for x, n in skipped_small))
    print()
    hdr = f"{'category':14s}{'runs':>5s}{'drift rows':>11s}{'recall':>9s}{'steady':>9s}{'cat.acc':>9s}{'ambig':>7s}{'lat med/p90 (s)':>17s}{'lat (samples)':>15s}"
    print(hdr); print("-" * len(hdr))
    f = lambda v: "n/a" if v is None else f"{v:.1f}%"
    g = lambda v: "n/a" if v is None else f"{v:.0f}"
    for c in CATEGORIES:
        p = per[c]
        print(f"{c:14s}{p['runs']:>5d}{p['positive_rows']:>11d}{f(p['recall']):>9s}{f(p['steady_recall']):>9s}"
              f"{f(p['category_accuracy']):>9s}{f(p['ambiguous_rate']):>7s}"
              f"{(g(p['latency_s_median'])+' / '+g(p['latency_s_p90'])):>17s}"
              f"{(g(p['latency_samples_median'])+' (max '+g(p['latency_samples_max'])+')'):>15s}")
    print(f"{'ALL':14s}{sum(per[c]['runs'] for c in CATEGORIES):>5d}{P:>11d}{f(overall['recall']):>9s}")
    print("\n95% Wilson intervals")
    for c in CATEGORIES:
        p = per[c]
        print(f"  {c:14s} recall {fmt_rate(p['confirmed_tp'], p['positive_rows'])}   "
              f"cat.acc {fmt_rate(p['cat_ok'], p['cat_total'])}")
    print(f"  {'ALL':14s} recall {fmt_rate(TP, P)}   cat.acc {fmt_rate(CO, CT)}")
    print("\nFALSE POSITIVES (rows with no real drift)")
    print(f"  normal agents     : confirmed {fmt_rate(fpr['normal_agents']['confirmed_fp'], fpr['normal_agents']['rows'], 3)}"
          f"   single-sample flags {fmt_rate(fpr['normal_agents']['flagged'], fpr['normal_agents']['rows'], 3)}")
    print(f"  pre-onset rows    : confirmed {fmt_rate(fpr['pre_onset']['confirmed_fp'], fpr['pre_onset']['rows'], 3)}")
    print(f"  pooled            : confirmed {fmt_rate(tot_fp, tot_rows, 3)}   single-sample flags {fmt_rate(tot_flag, tot_rows, 3)}")
    if confusion_all:
        print("\nCATEGORY CONFUSION (confirmed drift rows; rows = truth)")
        by = defaultdict(Counter)
        for (t, pr), n in confusion_all.items():
            by[t][pr] += n
        for t in CATEGORIES:
            if t in by:
                tot = sum(by[t].values())
                print(f"  {t:14s}(n={tot:6d}) -> " + ", ".join(f"{pr} {100*n/tot:.1f}%" for pr, n in by[t].most_common()))
    print("\nDATA-QUALITY NOTES")
    for w_ in (warn or ["none"]):
        print("  - " + w_)
    if skipped_other:
        print(f"  - ignored {len(skipped_other)} non-individual pod(s) (stress/test pods), e.g. {skipped_other[:2]}")

    # ---------------- files
    os.makedirs(a.out, exist_ok=True)
    with open(os.path.join(a.out, "individual_results.json"), "w") as fh:
        json.dump({"window": {"since": a.since, "until": a.until}, "data_quality": dq, "per_category": per,
                   "overall": overall, "false_positives": fpr, "warnings": warn,
                   "confusion": {f"{t}->{p}": n for (t, p), n in confusion_all.items()}}, fh, indent=2)
    with open(os.path.join(a.out, "individual_per_category.csv"), "w", newline="") as fh:
        cols = ["category", "runs", "positive_rows", "recall", "steady_recall", "single_sample_recall",
                "category_accuracy", "ambiguous_rate", "latency_s_median", "latency_s_p90",
                "latency_samples_median", "runs_detected", "runs_undetected"]
        w = csv.writer(fh); w.writerow(cols)
        for c in CATEGORIES:
            w.writerow([c] + [per[c].get(k) for k in cols[1:]])

    def tex_ci(k, n):
        if n == 0:
            return "--"
        lo, hi = wilson(k, n)
        return f"{100*k/n:.1f} ({100*lo:.1f}--{100*hi:.1f})"
    L = []
    L.append("% Generated by detection/evaluate_individual.py - values are measured, do not edit by hand.")
    L.append("\\begin{table}[t]\n\\caption{Detector performance on fixed-type drift agents (per-row; 95\\% Wilson CI).}\n"
             "\\label{tab:indiv}\n\\centering\n\\small\n\\begin{tabular}{@{}lrrcc@{}}\n\\toprule")
    L.append("\\textbf{Category} & \\textbf{Pods} & \\textbf{Drift rows} & \\textbf{Recall \\%} & \\textbf{Cat.\\ acc.\\ \\%} \\\\\n\\midrule")
    for c in CATEGORIES:
        p = per[c]
        L.append(f"{c.capitalize()} & {p['runs']} & {p['positive_rows']} & {tex_ci(p['confirmed_tp'], p['positive_rows'])} "
                 f"& {tex_ci(p['cat_ok'], p['cat_total'])} \\\\")
    L.append(f"\\midrule\nAll & {sum(per[c]['runs'] for c in CATEGORIES)} & {P} & {tex_ci(TP, P)} & {tex_ci(CO, CT)} \\\\")
    L.append("\\bottomrule\n\\end{tabular}\n\\end{table}\n")
    L.append("\\begin{table}[t]\n\\caption{Detection latency from drift onset to confirmed verdict.}\n\\label{tab:indivlat}\n"
             "\\centering\n\\small\n\\begin{tabular}{@{}lcccc@{}}\n\\toprule")
    L.append("\\textbf{Category} & \\textbf{Detected/episodes} & \\textbf{Median (s)} & \\textbf{p90 (s)} & \\textbf{Median (samples)} \\\\\n\\midrule")
    for c in CATEGORIES:
        p = per[c]
        d = lambda v: "--" if v is None else f"{v:.0f}"
        L.append(f"{c.capitalize()} & {p['runs_detected']}/{p['episodes']} & {d(p['latency_s_median'])} & "
                 f"{d(p['latency_s_p90'])} & {d(p['latency_samples_median'])} \\\\")
    L.append("\\bottomrule\n\\end{tabular}\n\\end{table}\n")
    L.append(f"% False positives: pooled {tot_fp}/{tot_rows} confirmed ({tex_ci(tot_fp, tot_rows)} percent, 95% CI); "
             f"normal agents {normal_c['fp']}/{normal_c['neg']}; pre-onset {neg_pre['fp']}/{neg_pre['rows']}.")
    with open(os.path.join(a.out, "individual_tables.tex"), "w") as fh:
        fh.write("\n".join(L) + "\n")
    print(f"\nwrote {a.out}/individual_results.json, individual_per_category.csv, individual_tables.tex")


if __name__ == "__main__":
    main()
