# Drift Mitigation with Identity Anchoring

**Team 53 Capstone Project**

A Kubernetes-based pipeline that **detects behavioural drift in autonomous agents, automatically mitigates it, and anchors every agent to a cryptographic identity (SPIFFE/SPIRE)** so that a drifting agent can be cut off from the network *and* from its identity.

```
 agents (normal + drifting)  ──►  detector (Isolation Forest)  ──►  enforcer (escalation ladders)
        │                                  │                                  │
        │ CSV + /metrics                   │ verdicts + category              │ restart / throttle / quarantine /
        ▼                                  ▼                                  │ isolate network / revoke SVID
   Prometheus  ◄────────────────  drift-monitor pod  ◄────────────────────────┘
        │
        ▼
     Grafana
```

---

## Table of contents

1. [What it does](#what-it-does)
2. [Repository layout](#repository-layout)
3. [Prerequisites](#prerequisites)
4. [Quick start](#quick-start)
5. [How it works](#how-it-works)
6. [Results](#results)
7. [Reproducing the evaluation](#reproducing-the-evaluation)
8. [Safety modes](#safety-modes)
9. [Further documentation](#further-documentation)

---

## What it does

| Layer | Folder | Purpose |
|---|---|---|
| **Data generation** | `data-generation/` | Fleets of simulated agents. Fixed-type agents (normal, performance, resource, communication, operational drift) build the baseline; *stress-test* agents follow a randomized normal ↔ drift schedule and write their own ground truth. |
| **Detection** | `detection/` | Feature extraction, an Isolation Forest baseline trained on normal-only data, and a detector that scores live rows and **categorizes** the drift type. |
| **Mitigation** | `mitigation/` | The enforcer applies a per-category **escalation ladder**, rolls back automatically after recovery, logs every action and raises alerts. |
| **Identity** | `agents/`, `identity/`, `k8s/` | SPIFFE/SPIRE workload identity. Isolating a pod can also **revoke its identity** so it can no longer fetch or renew an SVID. |
| **Monitor** | `monitor/` | The `drift-monitor` deployment that tails agent CSVs, wires detector → enforcer, exposes Prometheus metrics. |
| **Observability** | `observability/` | Prometheus (pod-annotation discovery) and Grafana with a provisioned datasource and dashboard. |

### Drift categories and mitigation ladders

| Category | Ladder |
|---|---|
| performance | `throttle` → `restart` |
| resource | `restart` → `quarantine` |
| communication | `isolate_network` (deny-egress policy + iptables fence + identity revocation) |
| operational | `quarantine` → `restart` |
| ambiguous | `flag_for_review` (never destructive) |

If a category keeps recurring after its ladder is exhausted, no further automated action is taken and a `critical` alert is raised for manual intervention. After 3 consecutive clean samples, throttle / quarantine / isolation are rolled back automatically and the ladder resets.

---

## Repository layout

```
.
├── agents/                  SPIFFE identity agent (normal_agent.py, spiffe_client.py, Dockerfile)
├── identity/                SPIRE RBAC + enable-revocation.sh (ClusterSPIFFEID patch)
├── k8s/                     normal-agent-deployment.yaml
├── data-generation/         multi_drift_agent.py, stress_test_agent.py, k8s manifests, Dockerfile
├── detection/               feature_extractor.py, train_baseline.py, drift_detector.py, evaluate_stress_test.py
├── mitigation/              enforcer.py, force_mitigation.py, live test scripts
├── monitor/                 realtime_monitor.py, Dockerfile.monitor, deployment + RBAC, Grafana dashboard JSON
├── observability/           prometheus.yaml, grafana.yaml
├── tests/                   test_enforcer_offline.py (offline enforcer checks)
├── agent-models-export/     trained baseline (isolation_forest.pkl, scaler.pkl, baseline_stats.json)
├── agent-data-export/       datasets exported from the cluster (agent CSVs, predictions, ground truth)
├── results/                 evaluation output (JSON, CSV, LaTeX tables)
├── evaluate_individual.py   per-agent evaluation of the detector
├── ablation_rescore.py      ablation study on exported data
├── make_paper_figures.py    figures for the paper
├── run.sh                   one-command orchestrator for the whole cluster
├── diagnose-identity.sh     prints real SVID / SPIRE diagnostics
├── diagnose-revocation.sh   diagnostics for identity revocation
├── INTEGRATION.md           detailed design notes for the integrated pipeline
└── RUNBOOK.md               step-by-step run guide and troubleshooting log
```

---

## Prerequisites

- Docker
- [kind](https://kind.sigs.k8s.io/) cluster named `agent-trust-v2` (kubectl context `kind-agent-trust-v2`)
- `kubectl`
- SPIRE (server, agent, `spire-controller-manager`) installed in the `spire` namespace
- Python 3.12 for the offline tools (evaluation, figures, unit tests)
- A bash shell (Linux, macOS or WSL)

Agent dependencies are pinned in `data-generation/requirements.txt` (`kubernetes`, `psutil`, `prometheus_client`).

---

## Quick start

Everything is driven by `./run.sh` from the repository root.

```bash
chmod +x run.sh *.sh */*.sh     # only needed if the executable bit was lost (e.g. after copying from Windows)

./run.sh preflight              # read-only checks; fix anything marked FAIL
./run.sh test-unit              # offline enforcer tests, no cluster needed
./run.sh build                  # build + kind-load multi-drift-agent:v4, drift-monitor:v4
./run.sh fleet                  # normal + 4 drift agents + SPIFFE identity agent
./run.sh identity               # enable per-pod identity revocation in SPIRE (once)
./run.sh observability          # Prometheus + Grafana in namespace "monitoring"
./run.sh monitor canary         # REAL mitigation, scoped to test pods
./run.sh test-mitigation        # all four ladders on throwaway pods
./run.sh test-identity          # isolate + revoke -> egress blocked, SVID lost -> rollback -> restored
./run.sh monitor stress         # REAL mitigation on stress-test pods too
./run.sh stress 30              # 30 min randomized drift + precision/recall/latency report
./run.sh ui                     # Grafana http://localhost:3000 (admin/admin), Prometheus :9090
```

`./run.sh all 30` chains the whole sequence and stops at the first failure. `./run.sh status` prints a one-screen health summary.

Let the data generators run for **at least 30–40 minutes** before training: the baseline needs ≥ 300 normal rows from ≥ 2 distinct normal agents.

---

## How it works

1. **Generate.** Each agent writes its own `multi_drift_dataset__<agent_id>.csv` every 10 s and exposes `/metrics` on `:8000`.
2. **Baseline.** `detection/train_baseline.py` fits an Isolation Forest (plus scaler and per-feature statistics) on normal-only rows.
3. **Detect.** `monitor/realtime_monitor.py` tails every agent CSV, scores each row, confirms drift over consecutive samples, assigns a category, and writes `predictions__<agent_id>.csv` next to the data (verdict + ground truth for later scoring).
4. **Mitigate.** `mitigation/enforcer.py` moves the pod one step down its category ladder, logs to `mitigation_log.csv`, and fires alerts. Stale rows are scored but never acted on, so a monitor restart cannot punish pods for old drift.
5. **Anchor identity.** The identity agent fetches and verifies an SVID from SPIRE. On `isolate_network`, the enforcer adds an `identity-revoked=true` label; the `ClusterSPIFFEID` selector (`identity-revoked NotIn [true]`) then drops the registration and the pod loses its SVID. Rollback removes the label.
6. **Observe.** Prometheus scrapes agents and the monitor; the Grafana dashboard includes Mitigation, Stress Test Evaluation and Identity & Network Isolation rows.

Notes from live testing: kind's default CNI (kindnet) does **not** enforce `NetworkPolicy`, so isolation also injects an iptables egress fence through an ephemeral container (`NETWORK_ENFORCEMENT=policy|fence|both`, default `both`). See [RUNBOOK.md](RUNBOOK.md) for the full troubleshooting log.

---

## Results

Per-category detection results on the evaluation runs (`results/individual_per_category.csv`):

| Category | Runs | Recall (%) | Category accuracy (%) | Median latency (s) |
|---|---|---|---|---|
| performance | 6 | 99.2 | 99.6 | 13.7 |
| resource | 6 | 99.3 | 99.9 | 10.9 |
| communication | 6 | 93.7 | 92.7 | 11.1 |
| operational | 6 | 80.7 | 90.5 | 11.2 |

Full tables are in `results/individual_tables.tex` and `results/individual_results.json`.

---

## Reproducing the evaluation

The exported cluster data and trained baseline are included, so the offline analysis runs without a cluster.

```bash
# per-agent evaluation of the detector
python3 evaluate_individual.py --dir ./agent-data-export --since 2026-10-26T09:00:00

# ablation study
python3 ablation_rescore.py --data ./agent-data-export --models ./agent-models-export

# paper figures
python3 make_paper_figures.py --mitigation-log agent-data-export/mitigation_log.csv
```

To export fresh data from a running cluster:

```bash
docker cp agent-trust-v2-control-plane:/mnt/agent-data   ./agent-data-export
docker cp agent-trust-v2-control-plane:/mnt/agent-models ./agent-models-export
```

> The export directory contains an `agent-data/` subfolder holding a second copy of the same dataset.

---

## Safety modes

`./run.sh monitor <mode>` controls how much the enforcer is allowed to change:

| Mode | Behaviour |
|---|---|
| `dry` | Full decision logic, nothing is mutated |
| `canary` | Real actions only on `mitigation-test-*` and `normal-agent-*` pods |
| `stress` | Real actions on `stress-test-*`, `mitigation-test-*`, `normal-agent-*` |
| `live` | Real actions on every pod the detector flags (expect occasional false-alarm restarts) |

In `mitigation_log.csv`, `outcome=applied` means a real cluster change happened; `outcome=dry-run` means the action was only simulated.

---

## Further documentation

- [INTEGRATION.md](INTEGRATION.md) – design of the integrated pipeline: detection, escalation/rollback, restart safety, stress testing, observability
- [RUNBOOK.md](RUNBOOK.md) – run order, what a passing run looks like, troubleshooting log
