#!/bin/bash
# Reproduces identity revocation BY HAND and shows which side is stuck:
#   label -> spire-controller-manager deletes the entry -> SPIRE agent stops serving the SVID.
# The marker label is ALWAYS removed again on exit. Paste the whole output.
NS=default; LABEL="${IDENTITY_REVOKE_LABEL:-identity-revoked}"
SRV="kubectl exec -n spire spire-server-0 -c spire-server -- /opt/spire/bin/spire-server"
POD=$(kubectl get pod -n $NS -l app=normal-agent -o jsonpath='{.items[0].metadata.name}'); UID_=$(kubectl get pod -n $NS "$POD" -o jsonpath='{.metadata.uid}')
trap 'kubectl label pod -n $NS "$POD" '"$LABEL"'- >/dev/null 2>&1; echo; echo "(marker label removed)"' EXIT
entries() { $SRV entry show -selector k8s:pod-uid:$UID_ 2>/dev/null | grep -E "^Found" ; }
ident()   { kubectl logs -n $NS "$POD" --tail=5 2>/dev/null | grep IDENTITY | tail -1 | cut -c1-170; }

echo "### clocks (a pause/sleep skews them)"; date -u; docker exec agent-trust-v2-control-plane date -u
echo; echo "### SPIRE pods + restarts"; kubectl -n spire get pods
echo; echo "### ClusterSPIFFEID podSelector (must mention $LABEL)"
kubectl get clusterspiffeids.spire.spiffe.io -o jsonpath='{.items[0].spec.podSelector}{"\n"}'
echo; echo "### controller-manager: last 15 log lines BEFORE the test"
kubectl -n spire logs spire-server-0 -c spire-controller-manager --tail=15 2>&1 | cut -c1-230
echo; echo "### target $POD ($UID_)"; echo "entries now : $(entries)"; echo "identity now: $(ident)"

echo; echo "### labelling the pod $LABEL=true and polling every 3s for 90s"
kubectl label pod -n $NS "$POD" $LABEL=true --overwrite >/dev/null
gone=""; 
for i in $(seq 1 30); do
  sleep 3; n=$(entries)
  printf '  t+%02ds  %s | %s\n' $((i*3)) "$n" "$(ident | cut -c1-60)"
  case "$n" in *"Found 0"*|"") [ -z "$gone" ] && gone=$((i*3));; esac
  [ -n "$gone" ] && [ $((i*3)) -ge $((gone+15)) ] && break
done

echo; echo "### VERDICT"
if [ -z "$gone" ]; then
  echo "A) the registration entry was NEVER deleted -> spire-controller-manager is not acting on the label."
  echo "   Look at its log below; if it is stuck/erroring, restart it (see end)."
  echo; echo "### controller-manager log AFTER the test"; kubectl -n spire logs spire-server-0 -c spire-controller-manager --tail=40 2>&1 | cut -c1-230
else
  echo "entry deleted after ~${gone}s."
  if ident | grep -q "verified=True"; then
    echo "B) entry is gone but the pod STILL has a verified SVID -> the SPIRE AGENT is serving a stale cache (sync problem)."
    echo; echo "### spire-agent log (last 25)"; kubectl -n spire logs ds/spire-agent --tail=25 2>&1 | cut -c1-230
  else
    echo "C) revocation worked end to end (entry deleted, SVID lost)."
  fi
fi
echo; echo "### ClusterSPIFFEID status"; kubectl get clusterspiffeids.spire.spiffe.io -o jsonpath='{.items[0].status.stats}{"\n"}'
cat <<'TXT'

If (A) with a stuck/crashing controller-manager, restart ONLY that sidecar's pod:
    kubectl -n spire delete pod spire-server-0      # StatefulSet recreates it; entries persist; wait ~60s
then rerun ./diagnose-revocation.sh and ./run.sh test-identity.
TXT
