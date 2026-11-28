# RUNBOOK - agent-trust-v2 on `kind-agent-trust-v2` (no cluster changes)

Everything is driven by `./run.sh` from the project root (WSL shell, context `kind-agent-trust-v2`).

## What changed vs. the zip you sent, and why

| Problem found | Fix |
|---|---|
| kindnet `v20240202` does **not** enforce NetworkPolicy (your probe printed `NOT enforced`), so `isolate_network` created a policy that did nothing | `isolate_network` now also installs an **iptables egress fence** by injecting a NET_ADMIN *ephemeral container* into the pod (shares its netns). New egress is dropped; loopback and replies to inbound traffic (Prometheus scrapes) still work. Rollback injects a second container that removes the chain. Env `NETWORK_ENFORCEMENT=policy|fence|both` (default `both`). No CNI/cluster change. |
| Identity revocation removed a pod label the SPIRE registration is "gated on" - but your `ClusterSPIFFEID` has **no podSelector**, so every pod is registered regardless | `identity/enable-revocation.sh` patches the ClusterSPIFFEID with `podSelector: identity-revoked NotIn [true]`. The enforcer now **adds** `identity-revoked=true` (entry deleted by spire-controller-manager -> no SVID) and rollback removes it. Nothing restarts when you patch. |
| Grafana had no identity data | The dedicated identity agent (`normal-agent`) now exports `agent_identity_verified` / `agent_identity_svid_expiry_seconds` on :8000 and logs the gRPC error when its SVID fetch fails. (An identity probe for the *drift fleet* exists but is **opt-in** via `IDENTITY_PROBE=true`: it loads grpc+cryptography, which shifts pod memory/CPU away from the profile the baseline was trained on and made the detector mis-categorise drift as "resource". Enable it only together with `./run.sh retrain` on pods that run it.) |
| Monitor replays every CSV from the top on start - on a cluster with weeks of data that is *hours* before it reaches live data | `REPLAY_BACKLOG=false` (default): each file is read from its last 16 rows. |
| Monitor lacked RBAC for the fence | `pods/ephemeralcontainers` (patch/update) and `pods/log` (get) added to `rbac-monitor.yaml`. |
| No Prometheus/Grafana in the repo | `observability/` (Prometheus with pod-annotation discovery + Grafana with provisioned datasource and dashboard). Dashboard gained an **Identity & Network Isolation** row. |
| Images tagged `latest` + `imagePullPolicy: Never` (stale-image trap) | New tags `multi-drift-agent:v4`, `drift-monitor:v4`, `normal-agent:v2`. |
| Live-test scripts asserted the old NetworkPolicy/label model | Updated: they now assert fence annotation, **real blocked egress**, marker label, SVID loss and recovery. |

## Run it

```bash
cd agent-trust-v2
./run.sh preflight          # read-only; fix anything it marks FAIL
./run.sh test-unit          # 21 offline enforcer checks (fence script runs against a fake iptables)
./run.sh build              # builds + `kind load`s the images into agent-trust-v2
./run.sh fleet              # normal + 4 drift agents + SPIFFE identity agent
./run.sh identity           # patches the ClusterSPIFFEID once
./run.sh observability      # Prometheus + Grafana in namespace "monitoring"
./run.sh monitor canary     # REAL mitigation, scoped to mitigation-test-* and normal-agent-*
./run.sh test-mitigation    # all 4 ladders on throwaway pods
./run.sh test-identity      # baseline -> isolate+revoke -> egress blocked + SVID lost -> rollback -> restored
./run.sh monitor stress     # REAL mitigation on stress-test-* pods too
./run.sh stress 30          # 30 min randomized drift + precision/recall/latency report
./run.sh ui                 # Grafana http://localhost:3000 (admin/admin), Prometheus :9090
```
`./run.sh all 30` chains the lot and stops at the first failure. `./run.sh status` is a one-screen summary.
`./run.sh monitor live` removes the canary scope (every flagged pod is acted on - expect occasional false-alarm restarts).

## What "pass" looks like
* `test-identity`: every line PASS, including `egress is actually blocked`, `pod loses its verified SVID`, `egress restored`, `pod regains its verified SVID`.
* `test-mitigation`: PASS for performance, resource, communication, operational.
* Grafana > Agent Trust > rows *Mitigation* and *Identity & Network Isolation* move during the stress test.

## If something fails
* **fence**: `kubectl get pod <pod> -o jsonpath='{.status.ephemeralContainerStatuses}'` and the monitor log line `outcome=failed`. Usual causes: image `drift-monitor:v4` not loaded (`./run.sh build`), or no iptables backend accepted the rules (the log shows which).
* **identity not revoked**: `./run.sh preflight` must say the ClusterSPIFFEID honours the marker. Inspect entries: `kubectl exec -n spire spire-server-0 -c spire-server -- /opt/spire/bin/spire-server entry show -selector k8s:pod-uid:<uid>` - the entry should vanish within ~10-20 s of the label appearing and return after rollback.
* `helm upgrade spire ...` overwrites the ClusterSPIFFEID patch - rerun `./run.sh identity`.
* Monitor `CrashLoop` with a StaleModelError: `./run.sh retrain`.
* A kind node/Docker restart recreates pod sandboxes, which drops an active fence while the `isolated-pod` label remains. Rolling the pod (delete it) or `force_mitigation.py rollback` + re-apply fixes it.

## Troubleshooting log (what went wrong on the first live runs)
* `test-mitigation` "PASS" for communication/operational was a false positive (the check accepted *any* applied row). It now requires the category's own first action. Pods were being categorised as *resource* because the fleet image briefly carried the identity probe (see table above) - fixed by v3.
* `test-identity` label checks were silently false (`kubectl get pod NAME -l ...` is invalid) - fixed.
* If the identity agent shows `verified=False`: `./diagnose-identity.sh` prints the real gRPC error, whether SPIRE still has the pod's entry, SPIRE restart counts, clock skew between host/node/pod, and baseline-vs-live memory.
* Communication test pods were `predicted=normal` almost every sample. Cause: the agent added each synthetic network/disk burst to the *cumulative* counter and then differenced it against the previous inflated reading, so a drifting sample's delta was `burst_now - burst_prev` clamped at 0 (about half the samples showed no drift, two in a row - needed to confirm - were rare). Fixed in `multi_drift_agent.py` (bursts now added to the per-interval delta) -> image `multi-drift-agent:v4`.
* Operational ladder flaky (passed on one run, no action on the next): the baseline was trained on data from an OLDER agent image in which `state_transitions` and `request_rate_per_min` were lifetime totals (now per-interval). Check with `./run.sh baseline` (state_transitions mean/std should be near 0, request_rate_per_min near 36). If not: `./run.sh retrain` retrains on normal rows from the currently running normal-agents pods only (`--since` filter in train_baseline.py) and restarts the monitor.
* `./run.sh baseline` showed `state_transitions` mean 126 / std 113 and a baseline trained on 11 agents including 54-day-old pods: the detector was scoring operational drift (2-11 transitions) against a lifetime-counter baseline, so it was invisible. A first `retrain` (kubectl exec into the monitor) left the model unchanged with no visible training output; `retrain` now trains in a throwaway pod (same image + hostPath volumes), prints the training log, fails loudly if training fails, then restarts the monitor and prints the new baseline. After a good retrain `state_transitions` is ~0 (floor 0.05), so any operational drift gives z of 40+.
* Root cause of "retrain does nothing" (twice, silently): the ORIGINAL `detection/train_baseline.py` had no `if __name__ == "__main__": main()` - running it exited 0 with no output and wrote nothing. Fixed; monitor image bumped to `drift-monitor:v4` because the script is baked into it. Verified on synthetic data: stale baseline gives z=-0.9 for 5 state transitions, a baseline retrained with `--since` gives z=100.
