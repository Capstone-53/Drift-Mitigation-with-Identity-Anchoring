#!/bin/bash
# Live test of the identity + isolation + rollback path on a REAL SPIFFE-enabled pod.
#
# Why this is separate from test_mitigation_live.sh: that one waits for the
# detector to confirm drift on throwaway drift-simulating agents. Those
# agents have no SPIFFE identity. The agents that DO (agents/normal_agent.py,
# image normal-agent:v1, deployed by k8s/normal-agent-deployment.yaml) write
# a different data format the monitor doesn't read, so the detector can't
# trigger on them. This script therefore bypasses detection and drives the
# enforcer directly (mitigation/force_mitigation.py, run inside the monitor
# pod) to test what happens TO the pod:
#
#   1. baseline: the pod holds a verified SVID and has working egress
#   2. apply communication mitigation (isolate_network + identity revocation)
#   3. NetworkPolicy + labels exist AND egress is really blocked
#   4. the pod can no longer obtain a verified SVID        (needs IDENTITY_REVOKE_LABEL)
#   5. rollback restores labels, removes the policy, restores egress
#   6. the pod gets its verified SVID back                 (needs IDENTITY_REVOKE_LABEL)
#
# Reads the pod's own "[IDENTITY] verified=... source=..." log line (printed
# every ~10s by normal_agent.py). It checks `verified`, never `spiffe_present`:
# spiffe_client.py reports svid_valid=True with a made-up SPIFFE ID whenever the
# fetch FAILS, so spiffe_present stays 1 even for a pod with no identity.
#
# Requires on the drift-monitor Deployment (see monitor/monitor-deployment.yaml):
#   DRY_RUN=false
#   MITIGATION_LIVE_ALLOWLIST including the target's prefix, e.g. "mitigation-test-,normal-agent-"
#   IDENTITY_REVOKE_LABEL=identity-revoked  (marker label; identity/enable-revocation.sh must have been run)  (optional:
#       without it steps 4 and 6 are SKIPPED and only isolation is tested)
#
# Usage: ./test_identity_live.sh [pod-name]     (default: first pod labelled app=normal-agent)
# Env:   AGENT_NAMESPACE (default), IDENTITY_TIMEOUT_SECONDS (180)

set -u
NS="${AGENT_NAMESPACE:-default}"
TIMEOUT="${IDENTITY_TIMEOUT_SECONDS:-180}"
MON="deploy/drift-monitor"
POD="${1:-}"

declare -a NAMES STATUSES
record() { NAMES+=("$1"); STATUSES+=("$2"); printf '  %-4s %s  %s\n' "$2" "$1" "${3:-}"; }

mon_env() {
    kubectl get deploy drift-monitor -n "$NS" \
        -o jsonpath="{.spec.template.spec.containers[?(@.name==\"monitor\")].env[?(@.name==\"$1\")].value}" 2>/dev/null
}
force() { kubectl exec -n "$NS" "$MON" -c monitor -- python3 /app/mitigation/force_mitigation.py "$@" 2>&1; }
identity_line() { kubectl logs "$POD" -n "$NS" --tail=40 2>/dev/null | grep '\[IDENTITY\]' | tail -1; }
identity_ok() { identity_line | grep -q 'verified=True' && identity_line | grep -q 'source=grpc-verified'; }
egress_open() {
    local code="import socket; socket.create_connection(('$K8S_IP', 443), 3)"
    kubectl exec "$POD" -n "$NS" -- sh -c "python3 -c \"$code\" 2>/dev/null || python -c \"$code\" 2>/dev/null" >/dev/null 2>&1
}
wait_until() {  # wait_until <seconds> <command...>
    local deadline=$((SECONDS + $1)); shift
    while [ $SECONDS -lt $deadline ]; do "$@" && return 0; sleep 4; done
    return 1
}
not() { ! "$@"; }
# NB: `kubectl get pod NAME -l SELECTOR` is an error (a name and a selector can't
# be combined), which made every label check silently false. List by selector and
# look for this pod's name instead.
has_label() { kubectl get pods -n "$NS" -l "$1" -o name 2>/dev/null | grep -Fx "pod/$POD" >/dev/null; }
policy_name() { local n="quarantine-egress-$POD"; echo "${n:0:63}"; }
policy_exists() { kubectl get networkpolicy "$(policy_name)" -n "$NS" >/dev/null 2>&1; }
fence_annotated() { [ "$(kubectl get pod "$POD" -n "$NS" -o jsonpath='{.metadata.annotations.drift-monitor\.io/network-fence}' 2>/dev/null)" = "applied" ]; }

echo "=========================================="
echo "Identity + isolation + rollback live test"
echo "=========================================="

DRY="$(mon_env DRY_RUN)"; ALLOW="$(mon_env MITIGATION_LIVE_ALLOWLIST)"; ILABEL="$(mon_env IDENTITY_REVOKE_LABEL)"
NETMODE="$(mon_env NETWORK_ENFORCEMENT)"; NETMODE="${NETMODE:-both}"
if [ "$DRY" != "false" ]; then
    echo "!! drift-monitor DRY_RUN is '${DRY:-<unset>}', not 'false' - nothing here would really happen."
    echo "!! Set DRY_RUN: \"false\" in monitor/monitor-deployment.yaml, apply it, and restart the monitor."; exit 1
fi
if [ -z "$POD" ]; then
    POD=$(kubectl get pods -n "$NS" -l app=normal-agent -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)
fi
if [ -z "$POD" ]; then
    echo "!! no pod labelled app=normal-agent found. Deploy the identity agent first:"
    echo "!!   kubectl apply -f identity/rbac.yaml -f k8s/normal-agent-deployment.yaml"; exit 1
fi
if [ -n "$ALLOW" ]; then
    ok=1; IFS=',' read -ra PFX <<< "$ALLOW"
    for p in "${PFX[@]}"; do [[ "$POD" == "$p"* ]] && ok=0; done
    if [ $ok -ne 0 ]; then
        echo "!! $POD is outside MITIGATION_LIVE_ALLOWLIST='$ALLOW' - the enforcer would only simulate."
        echo "!! Add its prefix (e.g. 'normal-agent-') to the allowlist and restart the monitor."; exit 1
    fi
fi
K8S_IP=$(kubectl get svc kubernetes -n default -o jsonpath='{.spec.clusterIP}' 2>/dev/null)
echo "target pod        : $POD"
echo "identity marker   : ${ILABEL:-<not configured - identity revocation will be SKIPPED>} (ClusterSPIFFEID must exclude ${ILABEL:-label}=true)"
echo "network mode      : $NETMODE"
if [ -n "$ILABEL" ] && ! kubectl get clusterspiffeids.spire.spiffe.io -o json 2>/dev/null | grep "$ILABEL" >/dev/null; then
    echo "!! no ClusterSPIFFEID references '$ILABEL' in its podSelector - revocation cannot work."
    echo "!! run: identity/enable-revocation.sh"; exit 1
fi
echo "SPIRE components  : $(kubectl get pods -A --no-headers 2>/dev/null | grep -ic spire) pod(s) matching 'spire'"
echo ""

echo "-- 1. baseline --"
# SPIRE can need a minute to (re)issue an SVID after a pod/SPIRE restart or heavy
# cluster activity - give it time before declaring the baseline broken.
if ! identity_ok; then
    echo "     (no verified SVID yet - waiting up to 150s for SPIRE to issue one)"
    wait_until 150 identity_ok || true
fi
if identity_ok; then record "baseline: pod holds a verified SVID" PASS "$(identity_line | cut -c1-260)"
else record "baseline: pod holds a verified SVID" FAIL "$(identity_line | cut -c1-260) - identity is not working BEFORE any mitigation; fix that first"; fi
if egress_open; then record "baseline: egress works" PASS "$K8S_IP:443 reachable"
else record "baseline: egress works" FAIL "cannot reach $K8S_IP:443 even before isolation, so the isolation check would be meaningless"; fi
if [ -n "$ILABEL" ]; then
    if has_label "$ILABEL=true"; then record "baseline: pod not already revoked" FAIL "pod already carries $ILABEL=true - run force_mitigation rollback first"
    else record "baseline: pod not already revoked" PASS; fi
fi
for s in "${STATUSES[@]}"; do [ "$s" = FAIL ] && { echo ""; echo "Baseline failed - stopping before changing anything."; exit 1; }; done

echo "-- 2. apply: communication drift -> isolate_network (+ identity revocation) --"
OUT="$(force apply --pod "$POD" --category communication)"; echo "$OUT" | sed 's/^/     | /'
if echo "$OUT" | grep -q "LIVE" && echo "$OUT" | grep -q "applied:"; then record "enforcer applied the mitigation for real" PASS
else record "enforcer applied the mitigation for real" FAIL "see output above"; fi

echo "-- 3. isolation took effect --"
if [ "$NETMODE" != "fence" ]; then
    if policy_exists; then record "NetworkPolicy $(policy_name) exists" PASS; else record "NetworkPolicy exists" FAIL; fi
fi
if [ "$NETMODE" != "policy" ]; then
    if fence_annotated; then record "iptables fence applied (annotation)" PASS; else record "iptables fence applied (annotation)" FAIL "see enforcer output above"; fi
fi
if has_label "quarantined=true" && has_label "isolated-pod=$POD"; then record "pod labelled quarantined + isolated-pod" PASS
else record "pod labelled quarantined + isolated-pod" FAIL; fi
if wait_until 40 not egress_open; then record "egress is actually blocked" PASS
else record "egress is actually blocked" FAIL "$K8S_IP:443 is still reachable. With NETWORK_ENFORCEMENT=$NETMODE: if 'policy' only, kindnet does not enforce NetworkPolicy - use 'fence' or 'both'; otherwise check the fence ephemeral container: kubectl get pod $POD -o jsonpath='{.status.ephemeralContainerStatuses}'"; fi

echo "-- 4. identity revoked --"
if [ -z "$ILABEL" ]; then
    record "pod loses its verified SVID" SKIP "IDENTITY_REVOKE_LABEL not set on drift-monitor"
else
    if has_label "$ILABEL=true"; then record "pod carries revocation marker $ILABEL=true" PASS; else record "pod carries revocation marker $ILABEL=true" FAIL "label missing"; fi
    echo "     (waiting up to ${TIMEOUT}s for SPIRE to stop serving this pod an identity; already-issued SVIDs live until their TTL)"
    if wait_until "$TIMEOUT" not identity_ok; then record "pod loses its verified SVID" PASS "$(identity_line | cut -c1-260)"
    else record "pod loses its verified SVID" FAIL "still verified after ${TIMEOUT}s: $(identity_line | cut -c1-90) - did enable-revocation.sh patch the ClusterSPIFFEID? check: kubectl exec -n spire spire-server-0 -c spire-server -- /opt/spire/bin/spire-server entry show -selector k8s:pod-uid:$(kubectl get pod $POD -o jsonpath={.metadata.uid})"; fi
fi

echo "-- 5. rollback --"
OUT="$(force rollback --pod "$POD")"; echo "$OUT" | sed 's/^/     | /'
if policy_exists; then record "NetworkPolicy removed" FAIL; else record "NetworkPolicy removed" PASS; fi
if fence_annotated; then record "fence annotation removed" FAIL; else record "fence annotation removed" PASS; fi
if has_label "quarantined=true" || has_label "isolated-pod=$POD"; then record "quarantine labels removed" FAIL; else record "quarantine labels removed" PASS; fi
if wait_until 60 egress_open; then record "egress restored" PASS; else record "egress restored" FAIL; fi

echo "-- 6. identity restored --"
if [ -z "$ILABEL" ]; then
    record "pod regains its verified SVID" SKIP "IDENTITY_REVOKE_LABEL not set on drift-monitor"
else
    if has_label "$ILABEL=true"; then record "revocation marker removed" FAIL "still present"; else record "revocation marker removed" PASS; fi
    if wait_until "$TIMEOUT" identity_ok; then record "pod regains its verified SVID" PASS "$(identity_line | cut -c1-260)"
    else record "pod regains its verified SVID" FAIL "not verified again after ${TIMEOUT}s: $(identity_line | cut -c1-90)"; fi
fi

echo ""
echo "=========================================="
fails=0; skips=0
for i in "${!NAMES[@]}"; do
    [ "${STATUSES[$i]}" = FAIL ] && fails=$((fails+1)); [ "${STATUSES[$i]}" = SKIP ] && skips=$((skips+1))
done
echo "$((${#NAMES[@]} - fails - skips)) passed, $fails failed, $skips skipped"
[ $fails -eq 0 ]
