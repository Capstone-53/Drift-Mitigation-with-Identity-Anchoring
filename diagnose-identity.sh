#!/bin/bash
# Read-only diagnostics for "identity agent has verified=False". Paste the whole output.
echo "### time (host vs node vs pod) - a clock jump after WSL/Docker sleep breaks SPIRE certs"
date -u; docker exec agent-trust-v2-control-plane date -u
POD=$(kubectl get pod -l app=normal-agent -o jsonpath='{.items[0].metadata.name}'); UID_=$(kubectl get pod "$POD" -o jsonpath='{.metadata.uid}')
kubectl exec "$POD" -- date -u
echo; echo "### SPIRE pods (restart counts + age)"; kubectl -n spire get pods
echo; echo "### last termination reasons"
kubectl -n spire get pods -o jsonpath='{range .items[*]}{.metadata.name}{" "}{range .status.containerStatuses[*]}{.name}{"="}{.lastState.terminated.reason}{"("}{.lastState.terminated.exitCode}{") "}{end}{"\n"}{end}'
echo; echo "### actual workload-API error seen by the identity agent"
kubectl exec "$POD" -- python -c "import spiffe_client as s; r=s.fetch_and_verify_svid(); print({k:r[k] for k in ('verified','source','error','spiffe_id')})"
echo; echo "### does SPIRE still have an entry for this pod? ($POD $UID_)"
kubectl exec -n spire spire-server-0 -c spire-server -- /opt/spire/bin/spire-server entry show -selector k8s:pod-uid:$UID_ 2>&1 | head -12
echo; echo "### ClusterSPIFFEID status"; kubectl get clusterspiffeids.spire.spiffe.io -o jsonpath='{.items[0].status.stats}{"\n"}'
echo; echo "### spire-agent log (errors/warnings, last 40)"; kubectl -n spire logs ds/spire-agent --tail=300 2>&1 | grep -iE "error|warn|fail|expired|denied" | tail -15
echo; echo "### spire-server log (errors/warnings, last 40)"; kubectl -n spire logs spire-server-0 -c spire-server --tail=300 2>&1 | grep -iE "error|warn|fail|expired" | tail -15
echo; echo "### node memory / load"; docker stats --no-stream agent-trust-v2-control-plane 2>&1 | tail -2
echo; echo "### baseline memory mean vs a current normal-agents row"
kubectl exec deploy/drift-monitor -c monitor -- python3 -c "import json;d=json.load(open('/app/models/baseline_stats.json'));d=d.get('features',d);print('baseline',{k:round(d[k]['mean'],1) for k in ('memory_usage_mib','cpu_percent','open_file_descriptors')})"
P=$(kubectl get pods --no-headers -o custom-columns=NAME:.metadata.name | grep '^normal-agents-' | head -1); echo "normal-agents pod: $P"
kubectl exec deploy/drift-monitor -c monitor -- sh -c "head -1 /data/multi_drift_dataset__${P}.csv | tr ',' '\n' | grep -nE 'memory_usage_mib|cpu_percent|open_file' ; tail -1 /data/multi_drift_dataset__${P}.csv" 2>/dev/null | cut -c1-300
