#!/bin/bash
# One-time identity setup: make SPIFFE registration revocable per pod.
#
# Your ClusterSPIFFEID (spire-controller-manager-service-account-based) has NO
# podSelector, so it registers EVERY pod in the selected namespaces and nothing
# a pod label does can remove that. This patches it so pods labelled
#     identity-revoked=true
# are excluded. The mitigation enforcer adds that label on isolate_network
# (communication drift); spire-controller-manager then deletes the pod's
# registration entry and SPIRE stops serving it an SVID. Rollback removes it.
#
# NotIn also matches pods that lack the label entirely, so every existing pod
# keeps its identity - nothing restarts.
#
# NOTE: the ClusterSPIFFEID is Helm-managed (release "spire"). A future
# `helm upgrade spire ...` will overwrite this patch - rerun this script after.
set -euo pipefail
NAME="${CLUSTERSPIFFEID:-spire-controller-manager-service-account-based}"
LABEL="${IDENTITY_REVOKE_LABEL:-identity-revoked}"

kubectl get clusterspiffeids.spire.spiffe.io "$NAME" >/dev/null
kubectl patch clusterspiffeids.spire.spiffe.io "$NAME" --type merge -p \
  "{\"spec\":{\"podSelector\":{\"matchExpressions\":[{\"key\":\"$LABEL\",\"operator\":\"NotIn\",\"values\":[\"true\"]}]}}}"
echo "patched. current podSelector:"
kubectl get clusterspiffeids.spire.spiffe.io "$NAME" -o jsonpath='{.spec.podSelector}{"\n"}'

echo "waiting for the controller to re-reconcile (entries must stay at the pod count)..."
sleep 15
kubectl get clusterspiffeids.spire.spiffe.io "$NAME" -o jsonpath='{.status.stats}{"\n"}'
echo "SVID check on the identity agent:"
kubectl logs -l app=normal-agent --tail=20 2>/dev/null | grep IDENTITY | tail -2 || true
