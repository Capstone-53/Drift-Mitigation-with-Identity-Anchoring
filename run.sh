#!/bin/bash
# agent-trust-v2 orchestrator - everything for the kind-agent-trust-v2 cluster.
#
#   ./run.sh preflight            read-only checks of the cluster, SPIRE, data, images
#   ./run.sh test-unit            offline enforcer tests (no cluster needed)
#   ./run.sh build                build + kind-load multi-drift-agent:v4, drift-monitor:v4
#   ./run.sh identity             enable per-pod identity revocation in SPIRE
#   ./run.sh observability        Prometheus + Grafana (namespace "monitoring")
#   ./run.sh fleet                deploy normal + drift agents (and the SPIFFE identity agent)
#   ./run.sh monitor <mode>       deploy the monitor: dry | canary | live | stress
#   ./run.sh test-mitigation      live test of all 4 ladders          (needs canary/live/stress)
#   ./run.sh test-identity        live test of identity+isolation+rollback (needs canary/live/stress)
#   ./run.sh stress [minutes]     randomized drift stress test + evaluation report (default 30)
#   ./run.sh status               one-screen health summary
#   ./run.sh ui                   port-forward Grafana :3000 and Prometheus :9090
#   ./run.sh baseline             print the baseline mean/std the detector scores against
#   ./run.sh retrain [since]      retrain the baseline on rows from the current agent code only
#   ./run.sh all                  the full sequence, stopping at the first failure
#
# Modes:  dry    - decisions logged, nothing mutated
#         canary - REAL actions, only on mitigation-test-* and normal-agent-* pods
#         live   - REAL actions on every pod the detector flags
#         stress - REAL actions on stress-test-*, mitigation-test-*, normal-agent-*
set -euo pipefail
cd "$(dirname "$0")"

CLUSTER="${CLUSTER:-agent-trust-v2}"
CONTEXT="kind-${CLUSTER}"
NS=default
MODE_ALLOW_canary="mitigation-test-,normal-agent-"
MODE_ALLOW_stress="stress-test-,mitigation-test-,normal-agent-"

say()  { printf '\n\033[1;36m== %s ==\033[0m\n' "$*"; }
ok()   { printf '  \033[32mOK\033[0m   %s\n' "$*"; }
warn() { printf '  \033[33mWARN\033[0m %s\n' "$*"; }
die()  { printf '  \033[31mFAIL\033[0m %s\n' "$*"; exit 1; }

need_context() {
    local cur; cur="$(kubectl config current-context 2>/dev/null || true)"
    [ "$cur" = "$CONTEXT" ] || die "kubectl context is '$cur', expected '$CONTEXT'. Run: kubectl config use-context $CONTEXT"
}
node() { kind get nodes --name "$CLUSTER" | head -1; }
mon_env() { kubectl get deploy drift-monitor -n "$NS" -o jsonpath="{.spec.template.spec.containers[?(@.name==\"monitor\")].env[?(@.name==\"$1\")].value}" 2>/dev/null; }

cmd_preflight() {
    say "Preflight (read-only)"
    need_context; ok "context $CONTEXT"
    command -v docker >/dev/null && ok "docker present" || die "docker not found"
    command -v kind   >/dev/null && ok "kind present"   || die "kind not found"
    kind get clusters | grep -x "$CLUSTER" >/dev/null && ok "kind cluster $CLUSTER exists" || die "no kind cluster $CLUSTER"
    local n; n="$(node)"; ok "node container: $n"

    if kubectl get pods -n spire --no-headers | grep -E "spire-server|spire-agent" | grep -v Running >/dev/null; then
        die "SPIRE pods not all Running"; else ok "SPIRE server/agent Running"; fi
    kubectl get clusterspiffeids.spire.spiffe.io >/dev/null 2>&1 && ok "ClusterSPIFFEID CRD present" || die "ClusterSPIFFEID CRD missing"
    if kubectl logs -l app=normal-agent --tail=40 2>/dev/null | grep IDENTITY | tail -1 | grep "verified=True source=grpc-verified" >/dev/null; then
        ok "identity agent holds a verified SVID"
    else warn "identity agent has no verified SVID right now (deploy it: ./run.sh fleet)"; fi
    if kubectl get clusterspiffeids.spire.spiffe.io -o json | grep identity-revoked >/dev/null; then ok "ClusterSPIFFEID honours identity-revoked marker"
    else warn "ClusterSPIFFEID not yet patched for revocation (run: ./run.sh identity)"; fi

    for img in multi-drift-agent:v4 drift-monitor:v4 normal-agent:v2; do
        if docker exec "$n" crictl images 2>/dev/null | awk '{print $1":"$2}' | grep "${img}$" >/dev/null; then ok "image $img loaded in the node"
        else warn "image $img NOT in the node (run: ./run.sh build)"; fi
    done

    local csvs size models
    csvs="$(docker exec "$n" sh -c 'ls /mnt/agent-data/multi_drift_dataset__*.csv 2>/dev/null | wc -l')"
    size="$(docker exec "$n" sh -c 'du -sh /mnt/agent-data 2>/dev/null | cut -f1')"
    models="$(docker exec "$n" sh -c 'ls /mnt/agent-models 2>/dev/null | tr "\n" " "')"
    ok "agent data on the node: $csvs CSV file(s), ${size:-0}"
    if echo "$models" | grep isolation_forest.pkl >/dev/null; then ok "baseline model present ($models)"
    else warn "no baseline model yet - the monitor's init container will train one (needs >=300 normal rows from >=2 agents)"; fi

    local dr; dr="$(mon_env DRY_RUN)"
    echo "  monitor currently: DRY_RUN=${dr:-<not deployed>} allowlist='$(mon_env MITIGATION_LIVE_ALLOWLIST)' network=$(mon_env NETWORK_ENFORCEMENT)"
    echo
    echo "  Note: kindnet does not enforce NetworkPolicy on this cluster (verified earlier);"
    echo "        isolation therefore uses the iptables fence (NETWORK_ENFORCEMENT=both)."
}

cmd_test_unit() {
    say "Offline enforcer tests"
    python3 -c "import kubernetes, prometheus_client" 2>/dev/null || pip install --user --break-system-packages -q kubernetes==29.0.0 prometheus_client==0.20.0
    python3 tests/test_enforcer_offline.py 2>&1 | grep -v '^\[MITIGATION\]\|^\[ALERT'
}

cmd_build() {
    say "Building images"
    need_context
    docker build -t multi-drift-agent:v4 -f data-generation/Dockerfile.multi-drift data-generation
    docker build -t drift-monitor:v4 -f monitor/Dockerfile.monitor .
    docker build -t normal-agent:v2 agents
    for img in multi-drift-agent:v4 drift-monitor:v4 normal-agent:v2; do
        kind load docker-image "$img" --name "$CLUSTER"
    done
    ok "images loaded into $CLUSTER"
}

cmd_identity() {
    say "Identity: enable per-pod revocation"
    need_context
    kubectl apply -f identity/rbac.yaml -f k8s/normal-agent-deployment.yaml
    ./identity/enable-revocation.sh
}

cmd_observability() {
    say "Observability: Prometheus + Grafana"
    need_context
    kubectl apply -f observability/prometheus.yaml
    local tmp; tmp="$(mktemp -d)"
    sed 's/\${DS_PROMETHEUS}/prometheus/g' monitor/grafana-dashboard.json > "$tmp/agent-trust.json"
    kubectl -n monitoring create configmap grafana-dashboards --from-file=agent-trust.json="$tmp/agent-trust.json" \
        --dry-run=client -o yaml | kubectl apply -f -
    kubectl apply -f observability/grafana.yaml
    kubectl -n monitoring rollout status deploy/prometheus --timeout=240s
    kubectl -n monitoring rollout status deploy/grafana --timeout=240s
    ok "Prometheus and Grafana running. Open them with: ./run.sh ui   (Grafana login admin / admin)"
}

cmd_fleet() {
    say "Deploying the agent fleet"
    need_context
    kubectl apply -f data-generation/rbac-agent-sa.yaml
    kubectl apply -f identity/rbac.yaml -f k8s/normal-agent-deployment.yaml
    for f in k8s-normal-agents k8s-performance-drift k8s-resource-drift k8s-communication-drift k8s-operational-drift; do
        kubectl apply -f "data-generation/$f.yaml"
    done
    for d in normal-agent normal-agents performance-drift-agents resource-drift-agents communication-drift-agents operational-drift-agents; do
        kubectl rollout status "deploy/$d" --timeout=240s
    done
    ok "fleet running"
}

wait_monitor_ready() {
    local deadline=$((SECONDS + ${1:-600}))
    while [ $SECONDS -lt $deadline ]; do
        if kubectl logs deploy/drift-monitor -c monitor -n "$NS" 2>/dev/null | grep "entering watch loop" >/dev/null; then return 0; fi
        sleep 5
    done
    return 1
}

cmd_monitor() {
    local mode="${1:-}"
    case "$mode" in dry|canary|live|stress) ;; *) die "usage: ./run.sh monitor <dry|canary|live|stress>";; esac
    say "Deploying monitor in '$mode' mode"
    need_context
    kubectl apply -f monitor/rbac-monitor.yaml -f monitor/monitor-deployment.yaml
    local dry allow
    case "$mode" in
        dry)    dry=true;  allow="";;
        canary) dry=false; allow="$MODE_ALLOW_canary";;
        live)   dry=false; allow="";;
        stress) dry=false; allow="$MODE_ALLOW_stress";;
    esac
    kubectl set env deploy/drift-monitor -n "$NS" -c monitor DRY_RUN="$dry" MITIGATION_LIVE_ALLOWLIST="$allow" >/dev/null
    kubectl rollout status deploy/drift-monitor -n "$NS" --timeout=600s
    echo "  waiting for the detector to load the baseline..."
    wait_monitor_ready 600 || { kubectl logs deploy/drift-monitor -c monitor --tail=30; die "monitor did not reach its watch loop"; }
    ok "monitor live: DRY_RUN=$dry allowlist='${allow:-<all pods>}'"
    kubectl logs deploy/drift-monitor -c monitor -n "$NS" | grep -E "enforcer initialized|identity revocation|network isolation|backlog" | tail -4
}

require_live_monitor() {
    [ "$(mon_env DRY_RUN)" = "false" ] || die "monitor is not live. Run: ./run.sh monitor canary"
}

cmd_test_mitigation() { say "Live test: all four mitigation ladders"; need_context; require_live_monitor; ./mitigation/test_mitigation_live.sh; }
cmd_test_identity()   { say "Live test: identity + isolation + rollback"; need_context; require_live_monitor; ./mitigation/test_identity_live.sh; }

cmd_stress() {
    local minutes="${1:-30}"
    say "Stress test: $minutes minutes of randomized drift, live mitigation"
    need_context
    local dr; dr="$(mon_env DRY_RUN)"
    [ -n "$dr" ] || die "deploy the monitor first: ./run.sh monitor stress"
    [ "$dr" = "false" ] && ok "monitor is live" || warn "monitor is in DRY_RUN - the stress test will score detection but nothing will be mitigated"
    kubectl apply -f data-generation/k8s-stress-test-agents.yaml
    kubectl rollout status deploy/stress-test-agents --timeout=240s
    local end=$((SECONDS + minutes*60))
    while [ $SECONDS -lt $end ]; do
        printf '  [%3d min left] ' $(((end-SECONDS)/60))
        kubectl exec deploy/drift-monitor -c monitor -n "$NS" -- sh -c \
          "awk -F, 'NR>1 && \$6==\"applied\"{n++} END{print n+0\" applied actions in mitigation_log.csv\"}' /data/mitigation_log.csv" 2>/dev/null || echo "(log not readable yet)"
        sleep 60
    done
    say "Evaluation (quote the 'stress-test fleet' section)"
    kubectl exec deploy/drift-monitor -c monitor -n "$NS" -- python3 /app/detection/evaluate_stress_test.py --dir /data
    say "Mitigation audit trail (last 25 rows)"
    kubectl exec deploy/drift-monitor -c monitor -n "$NS" -- tail -25 /data/mitigation_log.csv
}

cmd_status() {
    say "Status"
    need_context
    kubectl get pods -n "$NS" -o wide | grep -E "NAME|monitor|agent" | awk '{print $1,$2,$3,$4}' | column -t
    echo; echo "monitor: DRY_RUN=$(mon_env DRY_RUN) allowlist='$(mon_env MITIGATION_LIVE_ALLOWLIST)' network=$(mon_env NETWORK_ENFORCEMENT) identity-label=$(mon_env IDENTITY_REVOKE_LABEL)"
    echo; echo "pods currently under remediation:"
    kubectl get pods -n "$NS" -l 'quarantined=true' --no-headers 2>/dev/null | awk '{print "  quarantined: "$1}'
    kubectl get pods -n "$NS" -l 'identity-revoked=true' --no-headers 2>/dev/null | awk '{print "  identity-revoked: "$1}'
    kubectl get pods -n "$NS" -l 'review-needed=true' --no-headers 2>/dev/null | awk '{print "  review-needed: "$1}'
    echo; echo "last mitigation actions:"
    kubectl exec deploy/drift-monitor -c monitor -n "$NS" -- tail -8 /data/mitigation_log.csv 2>/dev/null | cut -c1-200 || true
    echo; echo "prometheus targets up:"
    kubectl -n monitoring exec deploy/prometheus -- wget -qO- 'http://localhost:9090/api/v1/query?query=count(up%7Bjob%3D%22agent-trust-pods%22%7D%3D%3D1)' 2>/dev/null | head -c 300 || echo "  (prometheus not deployed)"
    echo
}

cmd_ui() {
    need_context
    echo "Grafana    : http://localhost:3000   (admin / admin)  -> dashboard 'Agent Trust - Fleet & Drift Detection'"
    echo "Prometheus : http://localhost:9090"
    echo "(Ctrl+C to stop)"
    kubectl -n monitoring port-forward svc/prometheus 9090:9090 >/dev/null &
    local p=$!; trap "kill $p 2>/dev/null" EXIT
    kubectl -n monitoring port-forward svc/grafana 3000:3000
}

cmd_baseline() {
    say "Baseline the detector is using"
    need_context
    kubectl exec deploy/drift-monitor -c monitor -n "$NS" -- python3 -c "
import json
d=json.load(open('/app/models/baseline_stats.json'))
meta={k:v for k,v in d.items() if k!='features'}
print({k:meta[k] for k in meta if not k.startswith('_feature')})
f=d.get('features',d)
print('%-26s %14s %14s'%('feature','mean','std'))
for k in f: print('%-26s %14.2f %14.2f'%(k,f[k]['mean'],f[k]['std']))
"
}

# Retrain the baseline on normal rows written by the CURRENT agent code only.
# usage: ./run.sh retrain [ISO-UTC-since]   default = start of the oldest running normal-agents pod
# Trains in a throwaway pod (same image + same hostPath volumes as the monitor) so the training
# output is always visible, then restarts the monitor and verifies the new baseline.
cmd_retrain() {
    need_context
    local since="${1:-}"
    if [ -z "$since" ]; then
        # normal-agents pods carry the generic label app=agent, so select them by name
        since="$(kubectl get pods -n "$NS" --no-headers -o custom-columns=NAME:.metadata.name,START:.status.startTime \
                 | awk '$1 ~ /^normal-agents-/ {print $2}' | sort | head -1 | sed 's/Z$//')"
    fi
    [ -n "$since" ] || die "could not determine a start time; pass one: ./run.sh retrain 2026-10-17T19:08:00"
    local img; img="$(kubectl get deploy drift-monitor -n "$NS" -o jsonpath='{.spec.template.spec.containers[?(@.name=="monitor")].image}')"
    say "Retraining baseline on normal rows since $since (UTC) using image $img"
    kubectl delete pod retrain-baseline -n "$NS" --ignore-not-found --now >/dev/null
    kubectl run retrain-baseline -n "$NS" --restart=Never --image="$img" --image-pull-policy=Never --overrides="{
      \"spec\":{\"restartPolicy\":\"Never\",
        \"containers\":[{\"name\":\"retrain-baseline\",\"image\":\"$img\",\"imagePullPolicy\":\"Never\",
          \"command\":[\"python3\",\"/app/detection/train_baseline.py\",\"--data\",\"/data\",\"--out\",\"/app/models\",\"--since\",\"$since\"],
          \"volumeMounts\":[{\"name\":\"d\",\"mountPath\":\"/data\"},{\"name\":\"m\",\"mountPath\":\"/app/models\"}]}],
        \"volumes\":[{\"name\":\"d\",\"hostPath\":{\"path\":\"/mnt/agent-data\"}},{\"name\":\"m\",\"hostPath\":{\"path\":\"/mnt/agent-models\"}}]}}" >/dev/null
    local phase="" t=0
    while [ $t -lt 600 ]; do
        phase="$(kubectl get pod retrain-baseline -n "$NS" -o jsonpath='{.status.phase}' 2>/dev/null)"
        [ "$phase" = "Succeeded" ] || [ "$phase" = "Failed" ] && break
        sleep 3; t=$((t+3))
    done
    kubectl logs retrain-baseline -n "$NS" | tail -40
    kubectl delete pod retrain-baseline -n "$NS" --now >/dev/null
    [ "$phase" = "Succeeded" ] || die "training pod ended in phase '${phase:-unknown}' (see output above) - the model was NOT changed"
    kubectl rollout restart deploy/drift-monitor -n "$NS"
    kubectl rollout status deploy/drift-monitor -n "$NS" --timeout=600s
    wait_monitor_ready 600 || die "monitor did not reach its watch loop after retraining"
    cmd_baseline
    ok "monitor restarted on the retrained baseline (state_transitions mean should now be ~0)"
}

cmd_all() {
    cmd_preflight
    cmd_test_unit
    cmd_build
    cmd_fleet
    cmd_identity
    cmd_observability
    cmd_monitor canary
    cmd_test_mitigation
    cmd_test_identity
    cmd_monitor stress
    cmd_stress "${1:-30}"
    say "DONE - open Grafana with ./run.sh ui"
}

sub="${1:-}"; shift || true
case "$sub" in
    preflight) cmd_preflight;; test-unit) cmd_test_unit;; build) cmd_build;; identity) cmd_identity;;
    observability) cmd_observability;; fleet) cmd_fleet;; monitor) cmd_monitor "$@";;
    test-mitigation) cmd_test_mitigation;; test-identity) cmd_test_identity;; stress) cmd_stress "$@";;
    status) cmd_status;; ui) cmd_ui;; retrain) cmd_retrain "$@";; baseline) cmd_baseline;; all) cmd_all "$@";;
    *) sed -n '2,24p' "$0"; exit 1;;
esac
