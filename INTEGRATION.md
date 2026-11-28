# Integrated pipeline: data generation -> real-time detection -> mitigation

Identity (SPIFFE/SPIRE, in `agents/` + `identity/` + `k8s/normal-agent-deployment.yaml`)
is a separate layer. Only `agents/normal_agent.py` (image `normal-agent:v1`)
fetches SVIDs; the agents the monitor watches (`normal-agents`, the fixed-type
drift agents, `stress-test-agents`) use a different image with no SPIFFE code,
and the identity agent writes a different format (`/data/dataset.json` on an
emptyDir) that the detector doesn't read - so detection does not yet trigger on
identity-enabled pods. Mitigation can still act on them (see "Going live" below):
`isolate_network` can revoke identity via `IDENTITY_REVOKE_LABEL`, tested by
`mitigation/test_identity_live.sh`. Nothing here requires SPIRE to be running.

## Folder additions

```
agent-trust-v2/
├── agents/, identity/        <- unchanged, your existing identity layer
├── data-generation/          <- your friend's multi_drift_agent.py + k8s yamls
│   ├── multi_drift_agent.py       <- ONE fixed drift type for the agent's whole life
│   ├── stress_test_agent.py       <- NEW: randomized normal<->drift schedule (see below)
│   └── k8s-stress-test-agents.yaml
├── detection/
│   ├── feature_extractor.py  <- shared feature logic (offline + real-time)
│   ├── train_baseline.py     <- fits Isolation Forest on normal-only data
│   ├── drift_detector.py     <- scores live rows, categorizes drift type
│   └── evaluate_stress_test.py  <- NEW: precision/recall/category-accuracy/latency report
├── mitigation/
│   ├── enforcer.py                <- per-category ESCALATION LADDERS, auto-rollback,
│   │                                  persistent action log + alerting (see below)
│   └── test_mitigation_live.sh    <- NEW: live-cluster smoke test, one per category
└── monitor/
    ├── realtime_monitor.py   <- tails the CSV, wires detector -> enforcer,
    │                            now also logs its own verdicts (see below)
    ├── Dockerfile.monitor
    ├── rbac-monitor.yaml
    ├── monitor-deployment.yaml
    └── grafana-dashboard.json  <- now includes a "Stress Test Evaluation" row
```

## Run order

**1. Build and deploy the data generators (your friend's project, unchanged):**

```bash
cd data-generation
docker build -t multi-drift-agent:latest -f Dockerfile.multi-drift .
kind load docker-image multi-drift-agent:latest --name agent-trust-v2
kubectl apply -f k8s-normal-agents.yaml
kubectl apply -f k8s-performance-drift.yaml
kubectl apply -f k8s-resource-drift.yaml
kubectl apply -f k8s-communication-drift.yaml
kubectl apply -f k8s-operational-drift.yaml
```

Let these run for a while so `/mnt/agent-data/` accumulates real rows -
**at least 30-40 minutes**, not ~10. Each agent writes its own file -
`multi_drift_dataset__<agent_id>.csv` - rather than every pod sharing
one CSV (a single file with many concurrent writers and no locking
risked interleaved/torn rows). `train_baseline.py` requires at least
300 `drift_type=normal` rows total from **at least 2** distinct normal
agents before it'll train at all - a baseline built from a single
agent, or too little time, under-represents the variability a real
fleet sees and tends to cause other, equally-normal agents to be
flagged as drift. 300 rows is a floor, not a target: it was raised
from an earlier default of 60 (~10 minutes) after that turned out to
consistently understate the real cycle-to-cycle jitter in low-
magnitude features like `network_tx_bytes`/`network_rx_bytes` (not
enough samples to see the true spread of "did a Prometheus scrape land
in this 10s window or not") - `train_baseline.py` now also explicitly
checks for and warns about this (search its output for `_floored_features`)
rather than silently training on an understated baseline.

**2. Build the monitor image:**

```bash
cd ../  # agent-trust-v2 root - build context needs detection/, mitigation/, monitor/
docker build -t drift-monitor:latest -f monitor/Dockerfile.monitor .
kind load docker-image drift-monitor:latest --name agent-trust-v2
```

**3. Deploy the monitor (trains baseline in an initContainer, then watches):**

```bash
kubectl apply -f monitor/rbac-monitor.yaml
kubectl apply -f monitor/monitor-deployment.yaml
kubectl logs -f deploy/drift-monitor -c train-baseline   # watch training
kubectl logs -f deploy/drift-monitor -c monitor           # watch detection + mitigation
```

You'll see lines like:

```
[monitor] agent=performance-drift-agents-xxx score=-0.183 predicted=DRIFT  category=performance    ground_truth=DRIFT  (match)
[MITIGATION] 2026-08-24T06:03:12+00:00 pod=performance-drift-agents-xxx category=performance/resource action=restart evidence={...}
```

## Mitigation: escalation, rollback, logging & alerting, ambiguous handling

`mitigation/enforcer.py` is no longer "one fixed action per category."
Each category now has its own ESCALATION LADDER - a confirmed-drift
event moves one step further down that pod+category's ladder, rather
than repeating (or giving up after) a single action:

| category      | ladder                        |
|---------------|--------------------------------|
| performance   | `throttle` -> `restart`       |
| resource      | `restart` -> `quarantine`     |
| communication | `isolate_network`             |
| operational   | `quarantine` -> `restart`     |
| ambiguous     | `flag_for_review`              |

- **`throttle`** is a real, working action, not a stub: it writes a
  factor to `/data/throttle__<pod>`, which `multi_drift_agent.py`'s
  `_execute_task()` reads once per cycle and uses to blend
  performance-drift's error-rate/exec-time severity back toward
  baseline - without touching the ground-truth `drift_type`/
  `drift_active` columns, so this plays correctly with
  `evaluate_stress_test.py` (the remediation dampens the *symptom*,
  the ground-truth schedule is unaffected).
- **If the same category keeps recurring after its ladder is
  exhausted**, no further automated action is taken - instead a
  `critical` alert fires (rate-limited by the usual cooldown) asking
  for manual intervention, rather than repeating an action that's
  evidently not working.
- **`ambiguous` is no longer skipped.** It used to just print "skipping
  automated mitigation." Now it gets its own ladder - `flag_for_review`
  labels the pod and alerts, deliberately never anything destructive,
  since the detector isn't confident enough in the category to justify
  restarting/isolating/quarantining automatically.

**Rollback:** `enforcer.record_normal(pod_name)` - called by the
monitor on every confirmed-*normal* sample - tracks a recovery streak
per pod. After `RECOVERY_CONFIRM_SAMPLES` (default 3) consecutive
clean samples, any active auto-recoverable remediation state
(`throttle` file, `quarantined` label, the deny-egress NetworkPolicy)
is automatically undone and that pod's tiers reset to 0, so the next
drift episode starts back at the gentlest action instead of wherever
it left off. The one exception is the `review-needed` label from an
`ambiguous` flag - that's a request for a *human* to look, not a
confidence score, so it's never auto-cleared just because the
statistics calmed down; someone has to actually clear it.

**Logging & alerting:** every action (and non-action, like hitting max
escalation) is appended to `/data/mitigation_log.csv` - one shared
file across all agents, meant as a single audit trail. Three new
Prometheus metrics (`agent_mitigation_actions_total`,
`agent_mitigation_tier`, `agent_mitigation_alerts_total`) feed a new
**Mitigation** row in `grafana-dashboard.json`. `ALERT_WEBHOOK_URL`
(e.g. a Slack incoming webhook) is an optional hook for the alerts
themselves, alongside the existing `REVOKE_WEBHOOK_URL` for identity
revocation - both are commented out in `monitor-deployment.yaml` by
default (logged-only).

**DRY_RUN now runs the full decision logic**, not just a print
statement: ladder position, cooldown, rollback bookkeeping, logging,
and alerting all still happen with `DRY_RUN: "true"` - only the actual
Kubernetes-mutating calls are skipped. That means a dry-run stress
test now exercises (and `evaluate_stress_test.py` can be extended to
score) the exact same escalation/rollback behavior a live run would
have, not a separate code path.

**Restarts: replay, the stale-row guard, and state recovery.** The
monitor reads every agent CSV from the top each time it starts, so a
restart replays the entire backlog (tens of thousands of rows - roughly
2,800 rows/minute, so tens of minutes for a long-running cluster)
through the detector. Three things keep that safe and tidy:

- **Stale-row guard.** Rows older than `MITIGATION_MAX_ROW_AGE_SECONDS`
  (default 120) are scored, logged, and published to Prometheus as
  usual, but never passed to the enforcer. Without this, a restart with
  `DRY_RUN: "false"` would delete/isolate/quarantine pods because of
  drift that ended hours ago, or against pods that no longer exist. The
  monitor prints `agent=... caught up with live data (N historical rows
  scored without mitigation)` when an agent's replay reaches the present.
  If row timestamps ever fail to parse, mitigation is skipped (with a
  one-time warning) rather than acting blindly.
- **State recovery.** At startup (live mode only) the enforcer rebuilds
  what's currently applied from the cluster itself: pods labeled
  `quarantined` / `isolated-pod` / `review-needed`, `quarantine-egress-*`
  NetworkPolicies, and `/data/throttle__*` files. Recovered state is
  rolled back normally once the pod is clean. Orphans (a policy or
  throttle file whose pod no longer exists) are deleted, since a dead
  pod produces no more rows and would never trigger a rollback.
  Escalation tiers and cooldowns are *not* recoverable (nothing in the
  cluster records them), so a recovered pod that drifts again restarts
  at its ladder's first step.
- **Duplicate predictions.** `predictions__*.csv` is append-only, so a
  restart writes a second copy of every replayed row.
  `evaluate_stress_test.py` de-duplicates on (agent, timestamp), keeping
  the most recent verdict, and says how many it dropped.

**Isolation is per pod.** `isolate_network` labels the pod with
`isolated-pod=<pod name>` and its NetworkPolicy selects on that label.
It previously selected the shared `quarantined=true` label, which meant
any active isolation also cut egress for pods that were only
label-quarantined (operational/resource ladders), which are meant to
leave the network alone.

**RBAC note:** rollback needs `delete` on `networkpolicies` (to remove
a deny-egress policy once a pod recovers), which the original
`rbac-monitor.yaml` didn't grant - it's been added.

**Real-world testing on a live cluster:** `mitigation/test_mitigation_live.sh`
deploys one throwaway, single-replica agent per category with a short
`DRIFT_DELAY`, waits for the detector to confirm drift, and checks
(via `kubectl exec` into the monitor pod, so this works against any
reachable cluster, not just a local hostPath) that an `applied` row
actually landed in `/data/mitigation_log.csv` - i.e. a real Kubernetes
API call happened, not a dry-run log line. It refuses to run unless
`drift-monitor` already has `DRY_RUN: "false"` deployed, and cleans up
after itself:

```bash
# first, flip DRY_RUN in monitor/monitor-deployment.yaml and apply it:
#   DRY_RUN: "false"
kubectl apply -f monitor/monitor-deployment.yaml
kubectl rollout restart deploy/drift-monitor

cd mitigation
./test_mitigation_live.sh                      # all 4 categories
./test_mitigation_live.sh performance           # just one
```

## Going live: staged runbook (mitigation + identity)

**What the log means now.** `outcome=applied` in `/data/mitigation_log.csv` means
a real cluster mutation happened. A decision that was only simulated (global
`DRY_RUN=true`, or a pod outside the canary scope) is `outcome=dry-run`.

**Canary scope.** `DRY_RUN=false` alone acts on *every* pod the detector flags,
including healthy ones it occasionally false-alarms on (~0.5% of rows). Set
`MITIGATION_LIVE_ALLOWLIST` to comma-separated pod-name prefixes and only those
pods are mutated; all others still run the full decision logic in per-pod
dry-run. Prefixes are plain `startswith`: `normal-agent-` matches the identity
agent's pods but not the monitored `normal-agents-*`.

**Identity revocation.** SPIRE has no "revoke this pod" call: you delete the
workload's registration entry (or stop it matching) and it can no longer fetch
or renew an SVID. Set `IDENTITY_REVOKE_LABEL` to the pod label your registration
is gated on (a `ClusterSPIFFEID` `podSelector`, or a `k8s:pod-label:<key>:<value>`
selector on a manual entry). `isolate_network` then removes that label - saving
its value in the `drift-monitor.io/revoked-identity-label` annotation so a
monitor restart can't lose it - and rollback puts it back. Caveats: SVIDs
already issued stay valid until their TTL (keep it short if revocation must bite
quickly); and if your registration is by service account (shared by all
replicas) rather than by label, per-pod revocation isn't possible this way.
`spiffe_client.py` reports `svid_valid=True` with a made-up ID whenever a fetch
*fails*, so check `verified`/`source=grpc-verified`, never `spiffe_present`.

**NetworkPolicy must be enforced.** The policy object is created either way, but
only takes effect if the cluster's CNI enforces NetworkPolicy (kind's default
kindnet may not). `test_identity_live.sh` checks that egress is really blocked.

**Stages** - each only after the previous is clean:

1. *Dry-run, new image.* Everything above is inert; confirm `[MITIGATION] enforcer
   initialized` and watch `mitigation_log.csv` for a day of normal operation.
2. *Live, throwaway pods only.* Set `DRY_RUN: "false"` and
   `MITIGATION_LIVE_ALLOWLIST: "mitigation-test-"`, apply, restart the monitor, then
   `mitigation/test_mitigation_live.sh`. Every ladder step lands on a disposable agent.
3. *Identity.* Deploy `identity/rbac.yaml` + `k8s/normal-agent-deployment.yaml`, set
   `MITIGATION_LIVE_ALLOWLIST: "mitigation-test-,normal-agent-"` and `IDENTITY_REVOKE_LABEL`,
   then `mitigation/test_identity_live.sh`. It drives the enforcer directly
   (`mitigation/force_mitigation.py`) because detection can't see identity pods:
   baseline SVID -> apply -> policy + labels + blocked egress + SVID lost -> rollback ->
   everything restored. Without `IDENTITY_REVOKE_LABEL` the SVID steps are skipped.
4. *Whole fleet.* Empty the allowlist. Expect occasional false-alarm mitigations on
   healthy pods (auto-rolled-back after 3 clean samples) - the tier-0 actions are
   mild, but `restart` and `isolate_network` are not.

**Not yet built:** identity-enabled pods being *monitored* (so detection itself
triggers revocation end to end). That needs the SPIFFE client in the drift-agent
image, a CSI mount and SPIRE registration for those pods, and an identity probe
feeding the monitor.

**Forcing a mitigation for testing:** `kubectl exec deploy/drift-monitor -c monitor --
python3 /app/mitigation/force_mitigation.py apply --pod <pod> --category <c> [--step N]`
(also `rollback --pod`, `status`). Same safety rules as the monitor; a missing
`DRY_RUN` means dry-run.

## Stress testing: randomized drift schedules

`multi_drift_agent.py` agents are each locked to one drift type (or
none) for their whole life - good for building the baseline, not
great for testing whether the pipeline actually holds up against a
fleet that drifts unpredictably, gets fixed (or self-recovers), and
maybe drifts again later as a *different* category. `stress_test_agent.py`
is a drop-in agent (same image, same CSV format, same Prometheus
metrics) that instead runs a state machine per pod:

```
NORMAL --(random dwell)--> maybe enter a random drift type
  --(random duration)--> back to NORMAL --(random dwell)--> ...
```

Every transition is timestamped to `ground_truth__<agent_id>.csv` -
that's the stored "truth" the whole point of this is to test against.
The existing per-row CSV (`multi_drift_dataset__<agent_id>.csv`)
already gets the same information on every 10-second sample, since
`drift_type`/`drift_active` now genuinely change over an agent's
life instead of being fixed at startup - `feature_extractor.py` and
`drift_detector.py` needed **no changes** for this, they already read
those columns fresh off each row rather than assuming they're constant.

**1. Deploy stress-test agents (alongside, or instead of, the fixed-type ones):**

```bash
cd data-generation
kubectl apply -f k8s-stress-test-agents.yaml
```

Tune the schedule via env vars in that file: `DRIFT_TYPES`,
`MIN_NORMAL_SECONDS`/`MAX_NORMAL_SECONDS` (how long an agent stays
normal before the next roll), `MIN_DRIFT_SECONDS`/`MAX_DRIFT_SECONDS`
(how long an episode lasts), and `REDRIFT_PROBABILITY` (the odds that,
after returning to normal, the agent goes on to drift again rather
than staying normal - the "maybe or maybe not" behavior).

**2. Let the monitor run against it as usual** (see Run order above -
same baseline, same `drift-monitor` deployment). It now *also* writes
`predictions__<agent_id>.csv` next to the agent CSVs: one row per
processed sample with the detector's verdict (`is_drift`, `confirmed`,
`predicted_category`, `anomaly_score`) alongside the same-row ground
truth it was scored against (`ground_truth_drift_active`,
`ground_truth_drift_type`) and whether they matched. This is what
turns "eyeball the logs" into something you can score after the run.
The monitor's stdout also now prints whether the *category* matched
ground truth, not just drift-vs-normal (previous behavior).

**3. Score the run:**

```bash
kubectl exec deploy/drift-monitor -- python3 /app/detection/evaluate_stress_test.py --dir /data
```

Reads `ground_truth__*.csv` + `predictions__*.csv` straight off the
monitor pod's own `/data` mount (same hostPath every agent already
writes to - nothing to copy out) and prints:

- **per agent:** precision / recall / F1 on drift-vs-normal, category
  accuracy (over confirmed true positives), false-positive rate, and
  detection latency per ground-truth episode (median and mean; drift_start
  -> first `confirmed=1` sample *while that episode was still really
  active*, so an episode cut short by an agent restart can't be credited
  with a detection hours later).
- **agents that never drift:** their false-positive rate (their precision
  is always 0% or n/a, since any alarm is a false one - fpr is the real
  number).
- **stress-test fleet:** pooled precision / recall / fpr / category
  accuracy, episodes detected, median / p90 / max latency, and how many
  false positives fall within `--tail-seconds` (default 60) after a real
  episode ended (detector lag) versus elsewhere (spurious). Quote *these*
  numbers, not the all-agents line, which is dominated by fixed-type
  agents that are always drifting and therefore easy.
- **category confusion:** for each true drift type, what the detector
  called it - this is what explains a low per-agent `cat_acc`.

Duplicate prediction rows (monitor restarts replay history into
append-only files) are dropped automatically, keeping the latest verdict.

To run the current script against a live pod without rebuilding the image:
`kubectl exec -i deploy/drift-monitor -c monitor -- python3 - --dir /data < detection/evaluate_stress_test.py`

Notes:
- If you want to isolate "how good is the detector" from "does
  mitigation work", run with `DRY_RUN: "true"` (monitor-deployment.yaml)
  during stress testing - a real mitigation action (e.g. restarting a
  pod for a performance/resource verdict) kills that pod and starts a
  fresh one with a fresh schedule, which is fine for testing the
  closed loop end-to-end but muddies a clean precision/recall run.
- `REDRIFT_PROBABILITY` is evaluated every time a NORMAL dwell elapses,
  not once per pod lifetime - an agent that "chooses" to stay normal
  still rolls again after another random dwell, it isn't excluded from
  ever drifting again for the rest of its run.

## Observability (Prometheus / Grafana)

Every agent pod and the monitor pod expose a `/metrics` endpoint
(`prometheus_client`) alongside their CSV writes:
  - agents: `:8000/metrics` - raw resource/behavior metrics, labeled by
    `agent_id` and `drift_type` (mirrors the CSV columns 1:1)
  - monitor: `:8001/metrics` - the detector's live verdicts: anomaly
    score, confirmed drift flag, and per-category scores, labeled by
    `agent_id` and `category`

Pods are annotated with `prometheus.io/scrape: "true"` so a
Prometheus configured with standard Kubernetes pod-annotation
discovery picks up every agent automatically - no manual per-agent
scrape config, and no need to monitor each agent's file/endpoint by
hand. Aggregation across the fleet happens at query time in PromQL,
e.g. `sum by (drift_type) (agent_cpu_percent)` or `sum by (category)
(agent_drift_category)`.

Import `monitor/grafana-dashboard.json` into Grafana (point its
`${DS_PROMETHEUS}` variable at your Prometheus datasource) for a
ready-made fleet view: per-agent resource panels, confirmed-drift
count, category breakdown over time, and per-agent anomaly score.

It now includes a **Stress Test Evaluation** row that acts on the same
live data the sections above describe, no CSV export needed: a
state-timeline of the agent's *actual* raw `drift_active` (from
`multi_drift_agent.py`/`stress_test_agent.py` directly, independent of
the detector) to visually compare against the existing "Drift
confirmed" timeline, plus fleet-wide live prediction accuracy and
category accuracy stats/timeseries, backed by two new gauges the
monitor now publishes every cycle: `agent_drift_prediction_correct`
and `agent_drift_category_correct` (both computed against the same
ground truth `predictions__*.csv` and `evaluate_stress_test.py` use
after the fact - the Grafana panels and the offline report are scoring
the exact same thing, just live vs. retrospective).

It also now includes a **Mitigation** row: escalation tier per
agent+category over time, action rate by category/action, and alert
rate by severity - see the "Mitigation" section above for what feeds
those three new metrics.

Note this is a second, parallel pipe to the CSVs, not a replacement:
Prometheus/Grafana are for live observability (and have a retention
window), while the per-agent CSVs remain the durable corpus
`train_baseline.py` trains on.

## Sanity checks

- `ground_truth` in the monitor logs comes straight from the CSV's
  `drift_type`/`drift_active` columns your friend's agent writes - it's
  there so you can eyeball precision/recall live, the same way the
  documented `BehavioralDriftNet` evaluation did offline.
- Start with `DRY_RUN: "true"` in `monitor-deployment.yaml` the first
  time you run this, so you can confirm the detector's calls look right
  before it starts actually deleting/patching pods.
- If you rebuild `multi-drift-agent:latest` or `drift-monitor:latest`,
  bump the tag (like we did for the identity fix) - `imagePullPolicy: Never`
  won't force Kind to notice a same-tag rebuild.
- Before trusting a freshly trained baseline, check `train_baseline.py`'s
  output for a `_floored_features` warning - see the "Mitigation" and
  "Run order" sections above for what it means and why it matters.
- Once you're ready to test mitigation for real (not DRY_RUN), run
  `mitigation/test_mitigation_live.sh` rather than hand-triggering drift
  and eyeballing `kubectl get pods` - it covers all four categories and
  tells you plainly which ones actually worked.
