#!/usr/bin/env python3
"""Offline tests for mitigation/enforcer.py - no cluster needed.
Run:  python3 tests/test_enforcer_offline.py
Uses a fake Kubernetes API and runs the real fence shell scripts against a
fake `iptables` so the script logic itself is exercised."""
import os, sys, tempfile, subprocess, types, stat

TMP = tempfile.mkdtemp()
os.environ.update(DATA_DIR=TMP, DRY_RUN="false", IDENTITY_REVOKE_LABEL="identity-revoked",
                  NETWORK_ENFORCEMENT="both", MITIGATION_COOLDOWN_SECONDS="0",
                  RECOVERY_CONFIRM_SAMPLES="2", FENCE_TIMEOUT_SECONDS="5")
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "mitigation"))

from kubernetes import client, config
config.load_incluster_config = lambda: None
config.load_kube_config = lambda: None
import enforcer as E

# ---- fake cluster -------------------------------------------------------
def merge(dst, patch):
    for k, v in patch.items():
        if v is None: dst.pop(k, None)
        elif isinstance(v, dict): merge(dst.setdefault(k, {}), v)
        else: dst[k] = v

class FakeCore:
    def __init__(self):
        self.pods = {"p1": {"metadata": {"labels": {"app": "agent"}, "annotations": {}}, "eph": []}}
        self.log = {}
    def _meta(self, n):
        if n not in self.pods:
            raise client.exceptions.ApiException(status=404, reason="Not Found")
        m = self.pods[n]["metadata"]
        return types.SimpleNamespace(name=n, labels=m["labels"], annotations=m["annotations"])
    def list_namespaced_pod(self, ns):
        return types.SimpleNamespace(items=[types.SimpleNamespace(metadata=self._meta(n)) for n in self.pods])
    def patch_namespaced_pod(self, name, namespace, body):
        self._meta(name); merge(self.pods[name]["metadata"], body["metadata"])
    def delete_namespaced_pod(self, name, namespace): self.pods.pop(name)
    def read_namespaced_pod(self, name, ns):
        self._meta(name)
        sts = [types.SimpleNamespace(name=c["name"], state=types.SimpleNamespace(
                  terminated=types.SimpleNamespace(exit_code=c["rc"], message=""), waiting=None))
               for c in self.pods[name]["eph"] if c["done"]]
        return types.SimpleNamespace(status=types.SimpleNamespace(ephemeral_container_statuses=sts))
    def patch_namespaced_pod_ephemeralcontainers(self, name, ns, body):
        self._meta(name)
        for c in body["spec"]["ephemeralContainers"]:
            assert c["securityContext"]["capabilities"]["add"] == ["NET_ADMIN"]
            r = subprocess.run(["sh", "-c", c["command"][2]], capture_output=True, text=True,
                               env={**os.environ, "PATH": FAKEBIN + ":" + os.environ["PATH"]})
            self.log[c["name"]] = r.stdout
            self.pods[name]["eph"].append({"name": c["name"], "done": True, "rc": r.returncode})
    def read_namespaced_pod_log(self, name, ns, container): return self.log[container]

class FakeNet:
    def __init__(self): self.pol = {}
    def list_namespaced_network_policy(self, ns):
        return types.SimpleNamespace(items=[types.SimpleNamespace(metadata=types.SimpleNamespace(name=n), spec=p.spec) for n, p in self.pol.items()])
    def create_namespaced_network_policy(self, ns, p): self.pol[p.metadata.name] = p
    def delete_namespaced_network_policy(self, n, ns):
        if n not in self.pol: raise client.exceptions.ApiException(status=404, reason="nf")
        del self.pol[n]

# fake iptables: keeps its chain table in a file so -C/-D/-N behave
FAKEBIN = os.path.join(TMP, "bin"); os.makedirs(FAKEBIN)
STATE = os.path.join(TMP, "ipt.state")
open(os.path.join(FAKEBIN, "iptables-nft"), "w").write(f"""#!/bin/sh
S={STATE}; touch $S
case "$*" in
 "-S") exit 0;;
 "-N DRIFT_FENCE") grep -q '^chain$' $S && exit 1; echo chain >> $S;;
 "-F DRIFT_FENCE") sed -i '/^rule/d' $S;;
 "-X DRIFT_FENCE") sed -i '/^chain$/d' $S;;
 "-I OUTPUT 1 -j DRIFT_FENCE") echo jump >> $S;;
 "-C OUTPUT -j DRIFT_FENCE") grep -q '^jump$' $S || exit 1;;
 "-D OUTPUT -j DRIFT_FENCE") grep -q '^jump$' $S || exit 1; sed -i '0,/^jump$/{{/^jump$/d}}' $S;;
 "-A DRIFT_FENCE"*) echo "rule $*" >> $S;;
 *) exit 2;;
esac
""")
os.chmod(os.path.join(FAKEBIN, "iptables-nft"), 0o755)

fails = []
def check(name, cond):
    print(("PASS " if cond else "FAIL ") + name)
    if not cond: fails.append(name)

core, net = FakeCore(), FakeNet()
def make(dry, c=None, n=None):
    """Construct an enforcer wired to fakes (constructor runs state recovery)."""
    E.client.CoreV1Api = lambda: (c or core)
    E.client.NetworkingV1Api = lambda: (n or net)
    return E.MitigationEnforcer(dry_run=dry)
e = make(False)

# communication -> isolate_network
ok = e.mitigate("p1", "communication", {"category_scores": {"communication": 8}})
meta = core.pods["p1"]["metadata"]
state = open(STATE).read()
check("mitigate returned True", ok)
check("pod labelled quarantined + isolated-pod", meta["labels"].get("quarantined") == "true" and meta["labels"].get("isolated-pod") == "p1")
check("NetworkPolicy created", "quarantine-egress-p1" in net.pol)
check("fence script installed chain+jump+DROP", "chain" in state and "jump" in state and "-j DROP" in state)
check("fence allows loopback and replies", "-o lo -j ACCEPT" in state and "--ctdir REPLY" in state)
check("fence annotation set", meta["annotations"].get("drift-monitor.io/network-fence") == "applied")
check("identity marker label set", meta["labels"].get("identity-revoked") == "true")
check("state tracked", {"network_fence", "network_policy", "identity_revoked"} <= e._active_state["p1"])

# restart recovery: a fresh enforcer rebuilds the state from the cluster
e2 = make(False)
check("state recovered after restart", {"network_fence", "network_policy", "identity_revoked", "quarantine_label"} <= e2._active_state["p1"] or {"network_fence", "network_policy", "identity_revoked"} <= e2._active_state["p1"])

# rollback after 2 clean samples
e.record_normal("p1"); check("no rollback after 1 clean sample", "chain" in open(STATE).read())
e.record_normal("p1")
state = open(STATE).read(); meta = core.pods["p1"]["metadata"]
check("fence removed", "chain" not in state and "jump" not in state)
check("NetworkPolicy deleted", "quarantine-egress-p1" not in net.pol)
check("labels cleared", not ({"quarantined", "isolated-pod", "identity-revoked"} & set(meta["labels"])))
check("fence annotation cleared", "drift-monitor.io/network-fence" not in meta["annotations"])
check("state cleared", not e._active_state["p1"])

# fence failure is reported but identity is still revoked
os.remove(os.path.join(FAKEBIN, "iptables-nft"))
open(os.path.join(FAKEBIN, "iptables-nft"), "w").write("#!/bin/sh\nexit 1\n"); os.chmod(os.path.join(FAKEBIN, "iptables-nft"), 0o755)
ok = e.mitigate("p1", "communication", {"category_scores": {"communication": 8}})
check("failed fence -> mitigate returns False", ok is False)
check("identity still revoked despite fence failure", core.pods["p1"]["metadata"]["labels"].get("identity-revoked") == "true")
log = open(os.path.join(TMP, "mitigation_log.csv")).read()
check("failure logged as outcome=failed", ",failed," in log)

# dry-run mode never touches the cluster
core2 = FakeCore(); e3 = make(True, core2, FakeNet())
e3.mitigate("p1", "communication", {})
check("dry-run changes nothing", core2.pods["p1"]["metadata"]["labels"] == {"app": "agent"} and not core2.pods["p1"]["eph"])

# other ladders still work
e.mitigate("p1", "operational", {}); check("operational -> quarantine label", core.pods["p1"]["metadata"]["labels"].get("quarantined") == "true")
e.mitigate("p1", "performance", {}); check("performance -> throttle file", os.path.exists(os.path.join(TMP, "throttle__p1")))

print("\n%d failed" % len(fails)); sys.exit(1 if fails else 0)
