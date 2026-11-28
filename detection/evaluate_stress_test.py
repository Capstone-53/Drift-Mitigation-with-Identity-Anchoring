#!/usr/bin/env python3
"""
Offline scoring of the drift detector against a stress test's stored
ground truth.

Reads two families of per-agent CSVs out of the same directory
(--dir, default /data - the same hostPath volume every agent pod and
the monitor pod already mount):

  ground_truth__<agent_id>.csv   written by data-generation/stress_test_agent.py
      columns: event (drift_start/drift_end), agent_id, drift_type, timestamp
      One row per transition - the collapsed "schedule" the agent
      actually followed.

  predictions__<agent_id>.csv    written by monitor/realtime_monitor.py
      columns: timestamp, agent_id, anomaly_score, is_drift, confirmed,
      predicted_category, ground_truth_drift_active, ground_truth_drift_type,
      verdict_match, category_match
      One row per sample the monitor processed - the detector's verdict
      PLUS the same-row ground truth it was compared against live.

Because predictions__*.csv already carries the ground truth for its
OWN row (copied straight off the agent's CSV at the moment the monitor
scored it), precision/recall/category-accuracy only need that one
file. The ground_truth__*.csv event log is used separately, to measure
detection latency per drift EPISODE (time from a drift_start event to
the first confirmed=1 prediction after it) - something you can't get
from per-row matching alone.

Usage:
    python3 evaluate_stress_test.py --dir /data
    python3 evaluate_stress_test.py --dir /data --agent stress-test-agents-abcde

Typical way to run this against a live cluster: both CSV families live
on the monitor pod's own /data mount, so no copying is needed:
    kubectl exec deploy/drift-monitor -- python3 /app/detection/evaluate_stress_test.py --dir /data
"""

import argparse
import csv
import glob
import os
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from datetime import datetime


# A false-positive rate computed from a handful of normal rows is noise (the
# fixed-type drift agents are drifting from ~1 minute after start, so they
# have only a few "normal" rows each and an fpr of 20-80% from 2-5 rows).
MIN_NEGATIVE_ROWS_FOR_FPR = 200


def _read_csv(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def _parse_ts(s):
    # Both files write timestamps via datetime.now().isoformat() -
    # same format everywhere, so a single parser covers both.
    return datetime.fromisoformat(s)


def load_ground_truth_events(data_dir, agent_filter=None):
    events = defaultdict(list)
    for path in sorted(glob.glob(os.path.join(data_dir, "ground_truth__*.csv"))):
        for row in _read_csv(path):
            if agent_filter and row["agent_id"] != agent_filter:
                continue
            events[row["agent_id"]].append((row["event"], row["drift_type"], _parse_ts(row["timestamp"])))
    for agent_id in events:
        events[agent_id].sort(key=lambda e: e[2])
    return events


def load_predictions(data_dir, agent_filter=None):
    """Returns (predictions_by_agent, duplicates_dropped).

    The monitor reads every agent CSV from the top each time it starts
    and predictions__*.csv is append-only, so a restart re-scores
    history and writes a second copy of those rows. Rows are therefore
    de-duplicated on (agent_id, timestamp), keeping the LAST occurrence
    (the most recent verdict, e.g. from a newer model) so replays don't
    double-count anything in precision/recall."""
    by_ts = defaultdict(dict)
    total = 0
    for path in sorted(glob.glob(os.path.join(data_dir, "predictions__*.csv"))):
        for row in _read_csv(path):
            if agent_filter and row["agent_id"] != agent_filter:
                continue
            total += 1
            by_ts[row["agent_id"]][row["timestamp"]] = row
    preds = {}
    kept = 0
    for agent_id, rows in by_ts.items():
        preds[agent_id] = sorted(rows.values(), key=lambda r: r["timestamp"])
        kept += len(rows)
    return defaultdict(list, preds), total - kept


def episode_bounds(gt_events):
    """[(start_ts, end_ts_or_None, drift_type, interrupted)] per drift episode.

    An episode ends at the NEXT ground-truth event of either kind. If that
    next event is another drift_start rather than a drift_end, the first
    episode was cut short - e.g. the agent's container was killed mid-
    episode (cluster paused, OOM, node restart), so its drift_end was never
    written. Bounding it at the next drift_end instead would credit a
    detection hours later, in an unrelated episode, as this one's latency."""
    eps = []
    for i, (event, drift_type, ts) in enumerate(gt_events):
        if event != "drift_start":
            continue
        nxt = gt_events[i + 1] if i + 1 < len(gt_events) else None
        eps.append((ts, nxt[2] if nxt else None, drift_type, bool(nxt and nxt[0] == "drift_start")))
    return eps


def evaluate_agent(agent_id, gt_events, pred_rows, tail_seconds, gap_seconds=60.0):
    times = [_parse_ts(r["timestamp"]) for r in pred_rows]
    end_times = sorted(ts for ev, _t, ts in gt_events if ev == "drift_end")

    tp = fp = fn = tn = 0
    cat_correct = cat_total = 0
    confusion = Counter()          # (true drift_type, predicted category) while drift was real and confirmed
    fp_tail = fp_other = 0         # false positives soon after a real episode ended vs. anywhere else

    for row, t in zip(pred_rows, times):
        gt_active = row["ground_truth_drift_active"] == "1"
        confirmed = row["confirmed"] == "1"

        if confirmed and gt_active:
            tp += 1
            cat_total += 1
            truth = row["ground_truth_drift_type"]
            pred = row["predicted_category"] or "none"
            confusion[(truth, pred)] += 1
            if pred == truth:
                cat_correct += 1
        elif confirmed and not gt_active:
            fp += 1
            if end_times:
                i = bisect_right(end_times, t) - 1
                if i >= 0 and (t - end_times[i]).total_seconds() <= tail_seconds:
                    fp_tail += 1
                else:
                    fp_other += 1
        elif not confirmed and gt_active:
            fn += 1
        else:
            tn += 1

    precision = tp / (tp + fp) if (tp + fp) else None
    recall = tp / (tp + fn) if (tp + fn) else None
    f1 = (2 * precision * recall / (precision + recall)) \
        if (precision is not None and recall is not None and (precision + recall) > 0) else None
    fpr = fp / (fp + tn) if (fp + tn) else None
    category_accuracy = cat_correct / cat_total if cat_total else None

    # Detection latency per ground-truth episode: seconds from drift_start to
    # the first confirmed=1 prediction while the episode was still really
    # going on. Two independent limits on that window, either of which ends it:
    #   - the next ground-truth event (see episode_bounds), and
    #   - the first prediction row whose own ground_truth_drift_active is 0 -
    #     each row carries the agent's truth at that moment, so this stays
    #     correct even for an episode cut short by a container restart (no
    #     drift_end written), where an unrelated false alarm hours later
    #     would otherwise be credited as a "late detection".
    #
    # The detector confirms drift by counting SAMPLES (CONFIRM_SAMPLES in a
    # row), not seconds. If the cluster/VM was paused between those samples,
    # the wall clock jumps (hours, in practice) while the detector still
    # needed the same one or two samples - so such a detection is counted as
    # detected but kept OUT of the latency statistics rather than reported as
    # a multi-hour "latency". A gap is any jump between consecutive rows (or
    # from drift_start to the first row) larger than gap_seconds.
    eps = episode_bounds(gt_events)
    latencies = []
    detected = gap_detected = 0
    for start, end, _dtype, _interrupted in eps:
        i = bisect_left(times, start)
        prev = start
        spans_gap = False
        while i < len(times) and (end is None or times[i] <= end):
            if pred_rows[i]["ground_truth_drift_active"] != "1":
                break
            if (times[i] - prev).total_seconds() > gap_seconds:
                spans_gap = True
            if pred_rows[i]["confirmed"] == "1":
                detected += 1
                if spans_gap:
                    gap_detected += 1
                else:
                    latencies.append((times[i] - start).total_seconds())
                break
            prev = times[i]
            i += 1

    return {
        "agent_id": agent_id,
        "tp": tp, "fp": fp, "fn": fn, "tn": tn,
        "precision": precision, "recall": recall, "f1": f1, "fpr": fpr,
        "category_accuracy": category_accuracy, "cat_correct": cat_correct, "cat_total": cat_total,
        "episodes_detected": detected, "episodes_gap_detected": gap_detected,
        "episodes_total": len(eps),
        "episodes_interrupted": sum(1 for e in eps if e[3]),
        "latencies": latencies,
        "confusion": confusion, "fp_tail": fp_tail, "fp_other": fp_other,
        "has_ground_truth_events": bool(gt_events),
    }


def _fmt(v, pct=False, digits=1):
    if v is None:
        return "n/a"
    return f"{v * 100:.{digits}f}%" if pct else f"{v:.1f}"


def _median(xs):
    if not xs:
        return None
    xs = sorted(xs)
    m = len(xs) // 2
    return xs[m] if len(xs) % 2 else (xs[m - 1] + xs[m]) / 2


def _pctile(xs, q):
    if not xs:
        return None
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(q * len(xs)))]


def _ratio(num, den):
    return num / den if den else None


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dir", default="/data",
                    help="directory containing ground_truth__*.csv and predictions__*.csv (default: /data)")
    ap.add_argument("--agent", default=None, help="only evaluate this agent_id (default: all found)")
    ap.add_argument("--tail-seconds", type=float, default=60.0,
                    help="a false positive within this many seconds after a real episode ended "
                         "is counted as detector lag rather than a spurious alarm (default: 60)")
    ap.add_argument("--gap-seconds", type=float, default=60.0,
                    help="a jump between consecutive prediction rows larger than this is treated as a "
                         "cluster/VM pause; detections spanning one are excluded from latency stats "
                         "(default: 60, i.e. 6x the agents' 10s sample interval)")
    args = ap.parse_args()

    gt = load_ground_truth_events(args.dir, args.agent)
    preds, dupes = load_predictions(args.dir, args.agent)

    agent_ids = sorted(set(gt) | set(preds))
    if not agent_ids:
        print(f"No ground_truth__*.csv / predictions__*.csv found under {args.dir}\n"
              f"  - ground_truth__*.csv is written by data-generation/stress_test_agent.py\n"
              f"  - predictions__*.csv is written by monitor/realtime_monitor.py\n"
              f"Make sure both have had time to run and are mounted at {args.dir}.")
        return

    if dupes:
        print(f"(dropped {dupes} duplicate prediction rows left by monitor restarts/replays)\n")

    results = [evaluate_agent(a, gt.get(a, []), preds.get(a, []), args.tail_seconds, args.gap_seconds) for a in agent_ids]

    # ---- per-agent table --------------------------------------------------
    w = max(len("agent_id"), max(len(r["agent_id"]) for r in results))
    header = (f"{'agent_id':{w}s} {'prec':>7s} {'rec':>7s} {'f1':>7s} {'cat_acc':>8s} "
              f"{'fpr':>7s} {'episodes':>10s} {'med_lat_s':>10s} {'avg_lat_s':>10s}")
    print(header)
    print("-" * len(header))
    for r in results:
        lat = r["latencies"]
        print(f"{r['agent_id']:{w}s} {_fmt(r['precision'], True):>7s} {_fmt(r['recall'], True):>7s} "
              f"{_fmt(r['f1'], True):>7s} {_fmt(r['category_accuracy'], True):>8s} "
              f"{(_fmt(r['fpr'], True, 2) if r['fp'] + r['tn'] >= MIN_NEGATIVE_ROWS_FOR_FPR else 'n/a'):>7s} "
              f"{r['episodes_detected']:>4d}/{r['episodes_total']:<5d} "
              f"{_fmt(_median(lat)):>10s} {_fmt(sum(lat) / len(lat) if lat else None):>10s}")
    print(f"\n  (prec is 0% for agents that never drift: with no real drift, any alarm gives 0% precision - "
          f"see their fpr instead.  fpr shows n/a below {MIN_NEGATIVE_ROWS_FOR_FPR} normal rows: too few to mean anything.)")

    # ---- agents that never drift: the false-positive rate is the number ---------
    never = [r for r in results if r["tp"] + r["fn"] == 0]
    if never:
        fp = sum(r["fp"] for r in never)
        tn = sum(r["tn"] for r in never)
        print(f"\nAGENTS THAT NEVER DRIFT ({len(never)} agents, {fp + tn} scored rows): "
              f"{fp} false alarms -> false-positive rate {_fmt(_ratio(fp, fp + tn), True, 3)}")

    # ---- stress fleet (agents with a ground-truth event log) ---------------------
    stress = [r for r in results if r["has_ground_truth_events"]]
    if stress:
        tp = sum(r["tp"] for r in stress); fp = sum(r["fp"] for r in stress)
        fn = sum(r["fn"] for r in stress); tn = sum(r["tn"] for r in stress)
        lat = [x for r in stress for x in r["latencies"]]
        det = sum(r["episodes_detected"] for r in stress)
        tot = sum(r["episodes_total"] for r in stress)
        intr = sum(r["episodes_interrupted"] for r in stress)
        cc = sum(r["cat_correct"] for r in stress); ct = sum(r["cat_total"] for r in stress)
        ft = sum(r["fp_tail"] for r in stress); fo = sum(r["fp_other"] for r in stress)
        print(f"\nSTRESS-TEST FLEET ({len(stress)} agents - the numbers that matter; the all-agents "
              f"line below is dominated by fixed-drift agents that are always drifting)")
        print(f"  precision {_fmt(_ratio(tp, tp + fp), True)}   recall {_fmt(_ratio(tp, tp + fn), True)}   "
              f"false-positive rate {_fmt(_ratio(fp, fp + tn), True, 2)}   category accuracy {_fmt(_ratio(cc, ct), True)}")
        print(f"  episodes detected {det}/{tot}"
              + (f"  ({intr} cut short by an agent restart; judged only up to the next episode's start)" if intr else ""))
        gap_det = sum(r["episodes_gap_detected"] for r in stress)
        if lat:
            print(f"  detection latency (s): median {_fmt(_median(lat))}   p90 {_fmt(_pctile(lat, 0.9))}   "
                  f"max {_fmt(max(lat))}")
        if gap_det:
            print(f"  ({gap_det} detections spanned a data gap > {args.gap_seconds:.0f}s - a cluster/VM pause "
                  f"between samples - and are excluded from the latency figures above)")
        if fp:
            print(f"  false positives: {fp} total - {ft} ({_fmt(_ratio(ft, fp), True, 0)}) within "
                  f"{args.tail_seconds:.0f}s after a real episode ended (detector lag), "
                  f"{fo} ({_fmt(_ratio(fo, fp), True, 0)}) elsewhere (spurious)")
            print(f"  precision counting that {args.tail_seconds:.0f}s tail as grace (only spurious alarms "
                  f"count against it): {_fmt(_ratio(tp, tp + fo), True)}")

    # ---- category confusion: where the misclassified drift goes -----------------
    confusion = Counter()
    for r in results:
        confusion.update(r["confusion"])
    if confusion:
        print("\nCATEGORY CONFUSION (confirmed rows during real drift, all agents):")
        by_truth = defaultdict(Counter)
        for (truth, pred), n in confusion.items():
            by_truth[truth][pred] += n
        for truth in sorted(by_truth):
            total = sum(by_truth[truth].values())
            parts = ", ".join(f"{pred} {n / total * 100:.1f}%"
                              for pred, n in sorted(by_truth[truth].items(), key=lambda kv: -kv[1]))
            print(f"  true {truth:14s} (n={total:6d}) -> {parts}")

    total_tp = sum(r["tp"] for r in results)
    total_fp = sum(r["fp"] for r in results)
    total_fn = sum(r["fn"] for r in results)
    print(f"\nALL AGENTS (dominated by always-drifting fixed agents)  "
          f"precision={_fmt(_ratio(total_tp, total_tp + total_fp), True)}  "
          f"recall={_fmt(_ratio(total_tp, total_tp + total_fn), True)}")


if __name__ == "__main__":
    main()
