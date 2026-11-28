#!/bin/bash
# Live-cluster smoke test for mitigation/enforcer.py.
#
# Everything else in this project (the offline escalation/rollback
# logic, evaluate_stress_test.py, the Grafana panels) can be verified
# without ever touching a real cluster - this script is the one piece
# that can't be: it deploys one throwaway, single-replica agent per
# drift category with a short DRIFT_DELAY, waits for the detector to
# confirm drift, and checks drift-monitor's own /data/mitigation_log.csv
# (via kubectl exec into the running pod - not a hostPath read, so this
# works against any cluster kubectl can reach, not just a local kind
# node) to confirm the enforcer actually took its first-tier action
# FOR REAL - an actual K8s API call landed, not just a dry-run log line.
#
# REQUIRES drift-monitor already deployed with DRY_RUN=false (and, if you set
# MITIGATION_LIVE_ALLOWLIST to canary-scope live mode, with 'mitigation-test-' in it).
# In the log, outcome=applied means a REAL cluster mutation; a simulated one is
# outcome=dry-run - so this script's check for an 'applied' row is meaningful. This
# script only checks for that and refuses to run otherwise - it won't
# flip DRY_RUN for you. Flipping it is a deliberate, separate decision
# (see monitor/monitor-deployment.yaml), not something a test script
# should do as a side effect.
#
# Usage:
#   ./test_mitigation_live.sh                            # all 4 categories
#   ./test_mitigation_live.sh performance                # just one
#   ./test_mitigation_live.sh "performance resource"      # a subset
#
# Env overrides: AGENT_NAMESPACE (default), IMAGE (multi-drift-agent:v4),
# TIMEOUT_SECONDS (240, how long to wait for each category's action to land).

set -u

NAMESPACE="${AGENT_NAMESPACE:-default}"
IMAGE="${IMAGE:-multi-drift-agent:v4}"
TIMEOUT_SECONDS="${TIMEOUT_SECONDS:-240}"
CATEGORIES="${1:-performance resource communication operational}"
MONITOR_DEPLOY="deploy/drift-monitor"

echo "=========================================="
echo "Mitigation live-cluster smoke test"
echo "namespace=$NAMESPACE  categories=[$CATEGORIES]  timeout=${TIMEOUT_SECONDS}s"
echo "=========================================="

DRY_RUN_VAL=$(kubectl get deploy drift-monitor -n "$NAMESPACE" \
    -o jsonpath='{.spec.template.spec.containers[?(@.name=="monitor")].env[?(@.name=="DRY_RUN")].value}' 2>/dev/null)
if [ "$DRY_RUN_VAL" != "false" ]; then
    echo "!! drift-monitor's DRY_RUN is '${DRY_RUN_VAL:-<not set>}', not 'false'."
    echo "!! This script verifies REAL cluster-mutating actions - with DRY_RUN=true"
    echo "!! nothing it checks for will ever appear. Set DRY_RUN: \"false\" in"
    echo "!! monitor/monitor-deployment.yaml, kubectl apply it, then"
    echo "!! 'kubectl rollout restart deploy/drift-monitor' and try again."
    exit 1
fi
ALLOW=$(kubectl get deploy drift-monitor -n "$NAMESPACE" \
    -o jsonpath='{.spec.template.spec.containers[?(@.name=="monitor")].env[?(@.name=="MITIGATION_LIVE_ALLOWLIST")].value}' 2>/dev/null)
if [ -n "$ALLOW" ] && [[ "$ALLOW" != *mitigation-test-* ]]; then
    echo "!! MITIGATION_LIVE_ALLOWLIST is '$ALLOW', which does not include 'mitigation-test-'."
    echo "!! This script's throwaway agents are named mitigation-test-<category>-..., so the"
    echo "!! enforcer would only SIMULATE actions on them. Add 'mitigation-test-' to the"
    echo "!! allowlist (e.g. MITIGATION_LIVE_ALLOWLIST: \"mitigation-test-\") and restart the monitor."
    exit 1
fi
echo "drift-monitor DRY_RUN=false confirmed (live scope: ${ALLOW:-ALL pods}) - proceeding."
echo ""

deploy_test_agent() {
    local category="$1"
    local name="mitigation-test-${category}"
    cat <<YAML | kubectl apply -n "$NAMESPACE" -f - >/dev/null
apiVersion: apps/v1
kind: Deployment
metadata:
  name: ${name}
  labels: {app: agent, type: mitigation-test, drift-category: ${category}}
spec:
  replicas: 1
  selector:
    matchLabels: {app: agent, type: mitigation-test, drift-category: ${category}}
  template:
    metadata:
      labels: {app: agent, type: mitigation-test, drift-category: ${category}}
      annotations: {prometheus.io/scrape: "true", prometheus.io/port: "8000", prometheus.io/path: "/metrics"}
    spec:
      serviceAccountName: agent-sa
      containers:
      - name: agent
        image: ${IMAGE}
        imagePullPolicy: Never
        ports: [{containerPort: 8000, name: metrics}]
        env:
        - {name: AGENT_ID, valueFrom: {fieldRef: {fieldPath: metadata.name}}}
        - {name: DRIFT_TYPE, value: "${category}"}
        - {name: DRIFT_DELAY, value: "5"}
        - {name: DURATION, value: "600"}
        - {name: METRICS_PORT, value: "8000"}
        volumeMounts: [{name: data-volume, mountPath: /data}]
      volumes:
      - name: data-volume
        hostPath: {path: /mnt/agent-data, type: DirectoryOrCreate}
      restartPolicy: Always
YAML
}

wait_for_pod() {
    local category="$1"
    local deadline=$((SECONDS + 60))
    local pod=""
    while [ $SECONDS -lt $deadline ]; do
        pod=$(kubectl get pods -n "$NAMESPACE" \
            -l "app=agent,type=mitigation-test,drift-category=${category}" \
            -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
        if [ -n "$pod" ]; then
            local phase
            phase=$(kubectl get pod "$pod" -n "$NAMESPACE" -o jsonpath='{.status.phase}' 2>/dev/null)
            if [ "$phase" == "Running" ]; then
                echo "$pod"
                return 0
            fi
        fi
        sleep 3
    done
    return 1
}

# The category's FIRST ladder action. Matching on this (not just "any applied
# row") matters: communication also logs "revoke-identity applied" BEFORE the
# isolate_network row, which would mask a failed network fence.
expected_action() {
    case "$1" in
        performance) echo throttle;; resource) echo restart;;
        communication) echo isolate_network;; operational) echo quarantine;;
    esac
}

wait_for_mitigation_log_entry() {
    local pod="$1" action="$2"
    local deadline=$((SECONDS + TIMEOUT_SECONDS))
    while [ $SECONDS -lt $deadline ]; do
        if kubectl exec -n "$NAMESPACE" "$MONITOR_DEPLOY" -- \
            awk -F, -v p="$pod" -v a="$action" '$2==p && $5==a && $6=="applied" {found=1} END{exit !found}' \
            /data/mitigation_log.csv 2>/dev/null; then
            return 0
        fi
        sleep 5
    done
    return 1
}

spot_check() {
    local category="$1" pod="$2"
    case "$category" in
        performance)
            if kubectl exec -n "$NAMESPACE" "$MONITOR_DEPLOY" -- test -f "/data/throttle__${pod}" 2>/dev/null; then
                echo "    spot-check OK: throttle file present at /data/throttle__${pod}"
            else
                echo "    spot-check: throttle file not found (may already have rolled back - not fatal)"
            fi
            ;;
        communication)
            local fence k8s_ip
            fence=$(kubectl get pod -n "$NAMESPACE" "$pod" -o jsonpath='{.metadata.annotations.drift-monitor\.io/network-fence}' 2>/dev/null)
            k8s_ip=$(kubectl get svc kubernetes -n default -o jsonpath='{.spec.clusterIP}' 2>/dev/null)
            if [ "$fence" == "applied" ]; then
                echo "    spot-check OK: network fence annotation present"
                if kubectl exec -n "$NAMESPACE" "$pod" -- python3 -c \
                    "import socket; socket.create_connection(('${k8s_ip}',443),3)" >/dev/null 2>&1; then
                    echo "    spot-check FAIL: pod can STILL open connections to ${k8s_ip}:443"
                    return 1
                else
                    echo "    spot-check OK: egress to ${k8s_ip}:443 is really blocked"
                fi
            else
                echo "    spot-check: fence annotation absent (NETWORK_ENFORCEMENT may be 'policy', or already rolled back)"
            fi
            ;;
        operational)
            local label
            label=$(kubectl get pod -n "$NAMESPACE" "$pod" -o jsonpath='{.metadata.labels.quarantined}' 2>/dev/null)
            if [ "$label" == "true" ]; then
                echo "    spot-check OK: pod labeled quarantined=true"
            else
                echo "    spot-check: quarantined label not present (may already have rolled back - not fatal)"
            fi
            ;;
        resource)
            echo "    spot-check: resource's first action is a restart (pod recreation, no"
            echo "    lingering state to inspect) - the mitigation_log.csv entry above is"
            echo "    the actual signal for this category."
            ;;
    esac
}

cleanup() {
    local category="$1" pod="$2"
    kubectl delete deployment "mitigation-test-${category}" -n "$NAMESPACE" --ignore-not-found=true >/dev/null 2>&1
    if [ -n "$pod" ]; then
        local policy_name="quarantine-egress-${pod}"
        policy_name="${policy_name:0:63}"
        kubectl delete networkpolicy "$policy_name" -n "$NAMESPACE" --ignore-not-found=true >/dev/null 2>&1
    fi
}

declare -A RESULT

for category in $CATEGORIES; do
    echo "---- $category ----"
    deploy_test_agent "$category"

    pod=$(wait_for_pod "$category")
    if [ -z "$pod" ]; then
        echo "  FAIL: pod never reached Running within 60s"
        RESULT[$category]="FAIL (pod not running)"
        cleanup "$category" ""
        continue
    fi
    echo "  pod: $pod"
    echo "  waiting up to ${TIMEOUT_SECONDS}s for drift to be confirmed and mitigated..."

    if wait_for_mitigation_log_entry "$pod" "$(expected_action "$category")"; then
        echo "  PASS: mitigation_log.csv shows applied $(expected_action "$category") for $pod"
        if spot_check "$category" "$pod"; then
            RESULT[$category]="PASS"
        else
            RESULT[$category]="FAIL (spot-check)"
        fi
    else
        echo "  FAIL: no applied $(expected_action "$category") for $pod within ${TIMEOUT_SECONDS}s"
        kubectl exec -n "$NAMESPACE" "$MONITOR_DEPLOY" -- grep -F "$pod" /data/mitigation_log.csv 2>/dev/null | cut -c1-260 | sed 's/^/    log: /'

        echo "  (check: kubectl logs -f $MONITOR_DEPLOY -c monitor -n $NAMESPACE | grep $pod)"
        RESULT[$category]="FAIL (no action within timeout)"
    fi

    cleanup "$category" "$pod"
    echo ""
done

echo "=========================================="
echo "Summary"
echo "=========================================="
overall=0
for category in $CATEGORIES; do
    status="${RESULT[$category]:-FAIL (no result recorded)}"
    echo "  $category: $status"
    [[ "$status" == PASS ]] || overall=1
done
exit $overall
