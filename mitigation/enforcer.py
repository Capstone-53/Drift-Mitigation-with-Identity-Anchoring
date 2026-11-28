"""
Takes corrective action against a pod once the drift detector flags it.

This is an ESCALATION LADDER per category, not a single fixed action.
Each confirmed-drift event for a given (pod, category) moves one step
further down that category's ladder; if the same category keeps
recurring after the ladder is exhausted, no further automated action
is taken - instead a CRITICAL alert is raised asking for manual
intervention, rate-limited by the same cooldown as everything else.

  performance   -> [throttle, restart]
                   throttle dampens the simulated agent's performance-
                   drift severity in place (see multi_drift_agent.py's
                   _execute_task - it reads a throttle factor written
                   to /data/throttle__<pod>) without touching ground
                   truth; if that alone doesn't bring it back to
                   normal, escalate to a restart.
  resource      -> [restart, quarantine]
                   restart first (cheap, usually sufficient given the
                   resource limits already set in the k8s-*-drift.yaml
                   deployments); label-quarantine if it keeps coming
                   back.
  communication -> [isolate_network]
                   deny-egress NetworkPolicy + identity-revocation
                   hook. Already the strongest non-destructive action
                   available for this category, so there's nothing
                   further to escalate TO - recurrence after this
                   means something's wrong beyond what this layer can
                   fix automatically, hence straight to a critical
                   alert on the next confirmation.
  operational   -> [quarantine, restart]
                   label first so the pod stops receiving traffic but
                   stays up for inspection; restart if quarantining
                   alone doesn't stop the erratic behavior.
  ambiguous     -> [flag_for_review]
                   deliberately NEVER destructive - the detector isn't
                   confident enough in the category to justify
                   restarting/isolating/quarantining automatically.
                   Labels the pod for a human and alerts; see the
                   rollback note below for why that label doesn't
                   auto-clear.

ROLLBACK: every action above except "restart" and "flag_for_review"
leaves persistent cluster state behind (a label, a NetworkPolicy, a
throttle file). record_normal(pod_name) should be called by the
monitor on every CONFIRMED-NORMAL sample; once a pod has been clean
for RECOVERY_CONFIRM_SAMPLES samples in a row, that state is
automatically undone and the pod's escalation tier resets to 0, so
the next drift episode starts back at the gentlest action rather than
wherever it left off. The "review-needed" label from an ambiguous
flag is the one exception - it's a request for a HUMAN to look, not a
detector confidence score, so it's never auto-cleared just because
the statistics calmed back down; someone has to actually clear it.

DRY_RUN (dry_run=True) runs the full decision logic above - ladder
position, cooldown, rollback bookkeeping, logging, alerting - with
every actual Kubernetes-mutating call skipped. This means dry-run
stress-test runs exercise and can be scored against the SAME
escalation/rollback behavior a live run would have, not just "would
mitigate" print statements.

CANARY SCOPE (MITIGATION_LIVE_ALLOWLIST, comma-separated pod-name
prefixes). With DRY_RUN=false and the allowlist EMPTY, every pod is
acted on for real. With it set, only pods whose name starts with one of
the prefixes are mutated; every other pod still runs the full decision
logic (ladders, cooldown, logging) in per-pod dry-run. This is what lets
you flip DRY_RUN=false for a first live test without the detector's
occasional false alarm on a healthy pod restarting something you care
about. In the log, outcome=applied now means a real cluster mutation
happened; a decision that was only simulated is outcome=dry-run.

IDENTITY REVOCATION (IDENTITY_REVOKE_LABEL, opt-in). SPIRE has no "revoke
this pod" API: you delete the registration entry (or stop it matching) and
the workload can no longer fetch/renew an SVID. If your workload
registration selects pods by a label (a ClusterSPIFFEID podSelector, or a
`k8s:pod-label:<key>:<value>` selector on a manual entry), set
IDENTITY_REVOKE_LABEL to that label key: isolate_network then removes the
label (the original value is saved in a pod annotation so a restart can't
lose it) and rollback puts it back. Already-issued X.509-SVIDs are NOT
invalidated - they stay valid until their TTL - so keep the SVID TTL short
if you need revocation to bite quickly. REVOKE_WEBHOOK_URL remains as a
separate, independent hook.

Every action (and non-action, like hitting max escalation or a
dry-run no-op) is appended to /data/mitigation_log.csv - a single
shared file across all agents, meant to be read as one audit trail,
not per-agent like the CSVs elsewhere in this project.

Identity revocation remains a stub hook (log + optional webhook)
rather than a hard dependency on identity/, per your request to keep
identity as a separate layer. Wire REVOKE_WEBHOOK_URL (env var) to
point at something in the identity layer if/when you want it live.
ALERT_WEBHOOK_URL (env var, e.g. a Slack incoming webhook) is the
equivalent hook for the alerts described above - unset means
alerts are logged (stdout + mitigation_log.csv) only.

=== v2 CHANGES (kind cluster whose CNI does not enforce NetworkPolicy) ===

NETWORK ISOLATION (NETWORK_ENFORCEMENT = policy | fence | both, default both).
A NetworkPolicy object is accepted by the API server but does NOTHING on a
CNI that doesn't enforce it (kind's kindnet v20240202 is one). So
isolate_network has a second, CNI-independent layer, the "fence": an
EPHEMERAL CONTAINER with NET_ADMIN is injected into the pod. It shares the
pod's network namespace, installs an iptables chain DRIFT_FENCE that drops
all NEW outbound traffic (loopback and replies to inbound connections, i.e.
Prometheus scrapes, still work) and exits. Rollback injects a second
ephemeral container that deletes the chain. The pod is annotated
drift-monitor.io/network-fence=applied so a monitor restart can recover it.

IDENTITY REVOCATION (marker-label model; IDENTITY_REVOKE_LABEL, default
"identity-revoked"). The ClusterSPIFFEID is patched once
(identity/enable-revocation.sh) with a podSelector that EXCLUDES pods
labelled <IDENTITY_REVOKE_LABEL>=true. Revoking = adding that label;
spire-controller-manager then deletes the pod's registration entry and the
SPIRE agent stops serving the pod an SVID. Rollback removes the label. This
replaces the earlier "remove the label the registration is gated on" model,
which cannot work when the ClusterSPIFFEID has no podSelector (yours has
none). Already-issued SVIDs stay valid until TTL, but the workload API stops
returning one immediately, which is what agents observe.
"""

import csv
import glob
import json
import os
import re
import time
from collections import defaultdict
from datetime import datetime, timezone

from kubernetes import client, config
from prometheus_client import Counter, Gauge

NAMESPACE = os.getenv("AGENT_NAMESPACE", "default")
REVOKE_WEBHOOK_URL = os.getenv("REVOKE_WEBHOOK_URL")  # optional
ALERT_WEBHOOK_URL = os.getenv("ALERT_WEBHOOK_URL")  # optional
COOLDOWN_SECONDS = int(os.getenv("MITIGATION_COOLDOWN_SECONDS", "120"))
RECOVERY_CONFIRM_SAMPLES = int(os.getenv("RECOVERY_CONFIRM_SAMPLES", "3"))
DATA_DIR = os.getenv("DATA_DIR", "/data")
THROTTLE_FACTOR = float(os.getenv("MITIGATION_THROTTLE_FACTOR", "0.35"))

DENY_EGRESS_POLICY_PREFIX = "quarantine-egress-"

# Per-pod label the deny-egress NetworkPolicy selects on. This used to
# select the shared "quarantined=true" label instead, which meant ANY
# isolation policy also cut off egress for every pod that was merely
# label-quarantined (the operational/resource ladders are meant to
# leave the network alone). A label whose value is the pod's own name
# keeps each policy scoped to exactly one pod.
ISOLATION_LABEL = "isolated-pod"
THROTTLE_FILE_PREFIX = "throttle__"

# Canary scope for live mode - see module docstring.
LIVE_ALLOWLIST = [p.strip() for p in os.getenv("MITIGATION_LIVE_ALLOWLIST", "").split(",") if p.strip()]

# Pod label whose presence gates SPIFFE registration (opt-in) - see docstring.
IDENTITY_REVOKE_LABEL = os.getenv("IDENTITY_REVOKE_LABEL", "").strip()
IDENTITY_REVOKE_VALUE = "true"

# Network isolation layers - see module docstring.
NETWORK_ENFORCEMENT = os.getenv("NETWORK_ENFORCEMENT", "both").strip().lower()
if NETWORK_ENFORCEMENT not in ("policy", "fence", "both"):
    NETWORK_ENFORCEMENT = "both"
FENCE_IMAGE = os.getenv("FENCE_IMAGE", "drift-monitor:v4")
FENCE_TIMEOUT_SECONDS = int(os.getenv("FENCE_TIMEOUT_SECONDS", "60"))
FENCE_ANNOTATION = "drift-monitor.io/network-fence"

_FENCE_PRELUDE = r"""
pick() {
  for c in iptables-nft iptables-legacy iptables; do
    if command -v $c >/dev/null 2>&1 && $c -S >/dev/null 2>&1; then echo $c; fi
  done
}
"""
# Installs the DRIFT_FENCE chain with the first iptables backend that accepts
# the whole rule set, verifies it, and exits non-zero otherwise.
FENCE_APPLY_SCRIPT = _FENCE_PRELUDE + r"""
for IPT in $(pick); do
  $IPT -D OUTPUT -j DRIFT_FENCE 2>/dev/null
  $IPT -F DRIFT_FENCE 2>/dev/null; $IPT -X DRIFT_FENCE 2>/dev/null
  if $IPT -N DRIFT_FENCE \
     && $IPT -A DRIFT_FENCE -o lo -j ACCEPT \
     && { $IPT -A DRIFT_FENCE -m conntrack --ctstate ESTABLISHED --ctdir REPLY -j ACCEPT \
          || $IPT -A DRIFT_FENCE -m conntrack --ctstate ESTABLISHED,RELATED -j ACCEPT; } \
     && $IPT -A DRIFT_FENCE -j DROP \
     && $IPT -I OUTPUT 1 -j DRIFT_FENCE \
     && $IPT -C OUTPUT -j DRIFT_FENCE; then
    echo "FENCE_APPLIED backend=$IPT"; exit 0
  fi
  $IPT -D OUTPUT -j DRIFT_FENCE 2>/dev/null
  $IPT -F DRIFT_FENCE 2>/dev/null; $IPT -X DRIFT_FENCE 2>/dev/null
done
echo "FENCE_FAILED: no iptables backend accepted the rules"; exit 1
"""
FENCE_REMOVE_SCRIPT = _FENCE_PRELUDE + r"""
for IPT in $(pick); do
  while $IPT -D OUTPUT -j DRIFT_FENCE 2>/dev/null; do :; done
  $IPT -F DRIFT_FENCE 2>/dev/null; $IPT -X DRIFT_FENCE 2>/dev/null
done
echo "FENCE_REMOVED"; exit 0
"""

ESCALATION_LADDERS = {
    "performance": ["throttle", "restart"],
    "resource": ["restart", "quarantine"],
    "communication": ["isolate_network"],
    "operational": ["quarantine", "restart"],
    "ambiguous": ["flag_for_review"],
}

# Which of the concrete, persistent cluster-state markers an action can
# leave behind are safe to auto-undo once a pod's been clean for a
# while. "review_label" is deliberately excluded - see module docstring.
AUTO_RECOVERABLE_STATE = {"throttle", "quarantine_label", "network_policy", "network_fence", "identity_revoked"}

_FILENAME_SAFE_RE = re.compile(r"[^A-Za-z0-9_.-]")


def _safe_filename_component(s: str) -> str:
    return _FILENAME_SAFE_RE.sub("_", s)


def _label_value(pod_name: str) -> str:
    """Pod name as a valid Kubernetes label value (max 63 chars, must
    start/end alphanumeric). Generated pod names already fit; this just
    guards the edge case."""
    return pod_name[:63].rstrip("-_.")


METRIC_MITIGATION_ACTIONS = Counter(
    "agent_mitigation_actions_total",
    "Count of mitigation actions taken (or attempted), by category and action",
    ["agent_id", "category", "action"])
METRIC_MITIGATION_TIER = Gauge(
    "agent_mitigation_tier",
    "Current escalation-ladder position for this agent+category (0 = no active mitigation)",
    ["agent_id", "category"])
METRIC_MITIGATION_ALERTS = Counter(
    "agent_mitigation_alerts_total",
    "Count of mitigation alerts raised, by category and severity",
    ["agent_id", "category", "severity"])


METRIC_IDENTITY_REVOKED = Gauge(
    "agent_identity_revoked",
    "1 while the enforcer has revoked this pod's SPIFFE identity (marker label set)",
    ["agent_id"])
METRIC_NETWORK_ISOLATED = Gauge(
    "agent_network_isolated",
    "1 while this pod is network-isolated (egress fence and/or deny-egress NetworkPolicy)",
    ["agent_id"])


class MitigationError(Exception):
    """A mitigation step that ran but did not achieve its effect."""


class MitigationEnforcer:
    _LOG_HEADER = ["timestamp", "agent_id", "category", "tier", "action", "outcome", "detail", "evidence_summary"]

    def __init__(self, dry_run=False):
        self.dry_run = dry_run
        try:
            config.load_incluster_config()
        except Exception:
            config.load_kube_config()
        self.core = client.CoreV1Api()
        self.networking = client.NetworkingV1Api()

        self._last_action = {}                  # pod_name -> timestamp, cooldown gate
        self._tier = defaultdict(dict)           # pod_name -> {category: tier_index}
        self._active_state = defaultdict(set)    # pod_name -> set of active remediation markers
        self._normal_streak = defaultdict(int)   # pod_name -> consecutive clean-normal samples

        self._log_path = os.path.join(DATA_DIR, "mitigation_log.csv")
        needs_header = not (os.path.exists(self._log_path) and os.path.getsize(self._log_path) > 0)
        self._log_file = open(self._log_path, "a", newline="")
        self._log_writer = csv.writer(self._log_file)
        if needs_header:
            self._log_writer.writerow(self._LOG_HEADER)
            self._log_file.flush()

        if dry_run:
            mode = "DRY RUN (no cluster-mutating calls will be made)"
        elif LIVE_ALLOWLIST:
            mode = (f"LIVE for pods starting with {LIVE_ALLOWLIST} "
                    f"(every other pod: per-pod dry-run)")
        else:
            mode = "LIVE (all pods)"
        print(f"[MITIGATION] enforcer initialized - mode={mode}, log={self._log_path}")
        print(f"[MITIGATION] identity revocation: marker label={IDENTITY_REVOKE_LABEL or '-'} "
              f"webhook={'set' if REVOKE_WEBHOOK_URL else '-'}")
        print(f"[MITIGATION] network isolation: enforcement={NETWORK_ENFORCEMENT} "
              f"fence_image={FENCE_IMAGE}")

        self._recover_state()

    def _live(self, pod_name):
        """True if cluster-mutating calls should really be made for this
        pod: not globally dry-run, and (if an allowlist is set) the pod's
        name starts with an allowlisted prefix."""
        if self.dry_run:
            return False
        if not LIVE_ALLOWLIST:
            return True
        return any(pod_name.startswith(prefix) for prefix in LIVE_ALLOWLIST)

    def _recover_state(self):
        """Rebuild "what have we applied" after a (re)start, from the
        cluster itself rather than from memory the old process took
        with it. Without this, a monitor restart in live mode would
        strand whatever was quarantined/isolated/throttled at that
        moment: nothing would remember it needed rolling back.

        Recovers the rollback markers only (labels, NetworkPolicies,
        throttle files) - NOT escalation tiers or cooldowns, which
        aren't recorded anywhere in the cluster. A recovered pod that
        drifts again starts back at its ladder's first step; that is
        the conservative direction and is re-applied idempotently.

        Also cleans up orphans: isolation policies and throttle files
        belonging to pods that no longer exist, which would otherwise
        never be rolled back (no pod, so no more rows, so no
        record_normal calls).

        Live mode only - dry-run never creates any cluster state."""
        if self.dry_run:
            print("[MITIGATION] dry-run: nothing applied to the cluster, no state to recover")
            return
        try:
            pods = self.core.list_namespaced_pod(NAMESPACE).items
            policies = self.networking.list_namespaced_network_policy(NAMESPACE).items
        except client.exceptions.ApiException as e:
            print(f"[MITIGATION] WARNING: could not list cluster state to recover "
                  f"from ({e.reason}) - starting with empty state")
            return

        live = {p.metadata.name: p.metadata for p in pods}

        for name, meta in live.items():
            if not self._live(name):
                continue   # not ours to manage in this (canary-scoped) run
            labels = meta.labels or {}
            annotations = getattr(meta, "annotations", None) or {}
            if labels.get("quarantined") == "true":
                self._active_state[name].add("quarantine_label")
            if ISOLATION_LABEL in labels:
                self._active_state[name].add("network_policy")
            if annotations.get(FENCE_ANNOTATION) == "applied":
                self._active_state[name].add("network_fence")
            if labels.get("review-needed") == "true":
                self._active_state[name].add("review_label")
            if IDENTITY_REVOKE_LABEL and labels.get(IDENTITY_REVOKE_LABEL) == IDENTITY_REVOKE_VALUE:
                self._active_state[name].add("identity_revoked")
            self._publish_state_metrics(name)

        for policy in policies:
            pname = policy.metadata.name
            if not pname.startswith(DENY_EGRESS_POLICY_PREFIX):
                continue
            selector = (policy.spec.pod_selector.match_labels or {}) if policy.spec and policy.spec.pod_selector else {}
            target = selector.get(ISOLATION_LABEL) or pname[len(DENY_EGRESS_POLICY_PREFIX):]
            # Policy names are truncated to 63 chars, so a name-derived
            # target can be a prefix of the real pod name - match on
            # that too before ever calling something an orphan, since
            # deleting a live pod's policy would silently un-isolate it.
            owner = next((n for n in live if target and (n == target or n.startswith(target))), None)
            if owner is not None and not self._live(owner):
                continue
            if owner is None and not self._live(target):
                continue   # outside the canary scope: never touch it
            if owner is not None:
                self._active_state[owner].add("network_policy")
                self._active_state[owner].add("quarantine_label")
            else:
                try:
                    self.networking.delete_namespaced_network_policy(pname, NAMESPACE)
                    self._log_action(target, "-", 0, "orphan-cleanup", "applied", {},
                                      f"deleted NetworkPolicy {pname} - its pod no longer exists")
                except client.exceptions.ApiException as e:
                    if e.status != 404:
                        self._log_action(target, "-", 0, "orphan-cleanup", "failed", {}, f"k8s error: {e.reason}")

        for path in glob.glob(os.path.join(DATA_DIR, f"{THROTTLE_FILE_PREFIX}*")):
            pod = os.path.basename(path)[len(THROTTLE_FILE_PREFIX):]
            if not self._live(pod):
                continue
            if pod in live:
                self._active_state[pod].add("throttle")
            else:
                try:
                    os.remove(path)
                    self._log_action(pod, "-", 0, "orphan-cleanup", "applied", {},
                                      f"deleted {path} - its pod no longer exists")
                except OSError:
                    pass

        for pod, state in self._active_state.items():
            if state:
                self._log_action(pod, "-", 0, "state-recovered", "applied", {},
                                  f"restored {sorted(state)} from cluster after restart")
        n = sum(1 for st in self._active_state.values() if st)
        print(f"[MITIGATION] state recovery complete - {n} pod(s) with active remediation state")

    def _on_cooldown(self, pod_name):
        last = self._last_action.get(pod_name)
        return last is not None and (time.time() - last) < COOLDOWN_SECONDS

    # -- logging & alerting ---------------------------------------------

    def _log_action(self, pod_name, category, tier, action, outcome, evidence, detail=""):
        ts = datetime.now(timezone.utc).isoformat()
        print(f"[MITIGATION] {ts} pod={pod_name} category={category} tier={tier} "
              f"action={action} outcome={outcome} {detail}")
        summary = ""
        if evidence:
            summary = json.dumps(evidence.get("category_scores", evidence))
        try:
            self._log_writer.writerow([ts, pod_name, category, tier, action, outcome, detail, summary])
            self._log_file.flush()
        except OSError as e:
            print(f"[MITIGATION] could not write mitigation log: {e}")

    def _alert(self, pod_name, category, message, evidence, severity="info"):
        ts = datetime.now(timezone.utc).isoformat()
        print(f"[ALERT:{severity.upper()}] {ts} pod={pod_name} category={category} - {message}")
        METRIC_MITIGATION_ALERTS.labels(agent_id=pod_name, category=category, severity=severity).inc()
        if not ALERT_WEBHOOK_URL:
            return
        import requests
        try:
            requests.post(ALERT_WEBHOOK_URL, json={
                "pod_name": pod_name, "category": category, "severity": severity,
                "message": message, "evidence": evidence, "timestamp": ts,
            }, timeout=5)
        except Exception as e:
            print(f"[ALERT:{severity.upper()}] webhook delivery failed: {e}")

    # -- main entry points (called from monitor/realtime_monitor.py) ----

    def mitigate(self, pod_name: str, category: str, evidence: dict):
        """Call once per CONFIRMED-drift sample. Advances pod_name's
        escalation tier for `category` by one step and applies that
        step's action, unless on cooldown or already at the top of the
        ladder (in which case it just alerts)."""
        self._normal_streak[pod_name] = 0  # any confirmed drift interrupts a recovery streak in progress

        if self._on_cooldown(pod_name):
            return False

        ladder = ESCALATION_LADDERS.get(category, ESCALATION_LADDERS["ambiguous"])
        tier = self._tier[pod_name].get(category, 0)

        if tier >= len(ladder):
            self._log_action(pod_name, category, tier, "none", "max-escalation-reached",
                              evidence, "already at the top of this category's ladder")
            self._alert(pod_name, category,
                        "repeat drift after full escalation - needs manual intervention",
                        evidence, severity="critical")
            self._last_action[pod_name] = time.time()  # cooldown-gate the repeated alert too
            return False

        action_name = ladder[tier]
        handler = self._ACTIONS[action_name]
        try:
            detail = handler(self, pod_name, evidence)
        except (client.exceptions.ApiException, MitigationError) as e:
            why = e.reason if isinstance(e, client.exceptions.ApiException) else str(e)
            self._log_action(pod_name, category, tier, action_name, "failed", evidence, f"error: {why}")
            self._last_action[pod_name] = time.time()   # don't hammer a failing step every sample
            self._publish_state_metrics(pod_name)
            return False

        self._tier[pod_name][category] = tier + 1
        self._last_action[pod_name] = time.time()
        outcome = "applied" if self._live(pod_name) else "dry-run"
        self._log_action(pod_name, category, tier, action_name, outcome, evidence, detail)
        METRIC_MITIGATION_ACTIONS.labels(agent_id=pod_name, category=category, action=action_name).inc()
        METRIC_MITIGATION_TIER.labels(agent_id=pod_name, category=category).set(tier + 1)

        if tier + 1 == len(ladder):
            self._alert(pod_name, category,
                        f"escalated to final tier ({action_name}) - further recurrence "
                        f"will need manual intervention", evidence, severity="warning")
        return True

    def record_normal(self, pod_name: str):
        """Call once per CONFIRMED-NORMAL sample (is_drift == False,
        not just an unconfirmed drift candidate). After
        RECOVERY_CONFIRM_SAMPLES consecutive clean samples, any active
        auto-recoverable remediation state for pod_name is undone and
        its escalation tiers reset to 0."""
        state = self._active_state.get(pod_name)
        if not state or not (state & AUTO_RECOVERABLE_STATE):
            return  # nothing active to recover from - don't bother tracking a streak
        self._normal_streak[pod_name] += 1
        if self._normal_streak[pod_name] >= RECOVERY_CONFIRM_SAMPLES:
            self._rollback(pod_name)

    def rollback_now(self, pod_name: str):
        """Undo whatever auto-recoverable remediation is active for this
        pod immediately, without waiting for RECOVERY_CONFIRM_SAMPLES
        clean samples (used by force_mitigation.py). Returns the
        remediation state still active afterwards."""
        self._rollback(pod_name, reason="forced rollback (rollback_now)")
        return sorted(self._active_state.get(pod_name, set()))

    def _rollback(self, pod_name, reason=None):
        state = self._active_state.get(pod_name, set())
        to_undo = state & AUTO_RECOVERABLE_STATE
        if not to_undo:
            return
        try:
            if self._live(pod_name):
                labels_to_clear = {}
                if "network_fence" in to_undo:
                    self._remove_fence(pod_name)
                if "network_policy" in to_undo:
                    self._delete_egress_policy(pod_name)
                    labels_to_clear[ISOLATION_LABEL] = None
                if "quarantine_label" in to_undo:
                    labels_to_clear["quarantined"] = None
                if labels_to_clear:
                    try:
                        self._patch_labels(pod_name, labels_to_clear)
                    except client.exceptions.ApiException as e:
                        if e.status != 404:  # pod already gone - nothing left to un-label
                            raise
                if "identity_revoked" in to_undo:
                    self._restore_identity_label(pod_name)
                if "throttle" in to_undo:
                    self._remove_throttle_file(pod_name)
        except (client.exceptions.ApiException, MitigationError) as e:
            why = e.reason if isinstance(e, client.exceptions.ApiException) else str(e)
            self._log_action(pod_name, "-", 0, "rollback", "failed", {}, f"error: {why}")
            return

        self._active_state[pod_name] -= to_undo
        self._publish_state_metrics(pod_name)
        for category in list(self._tier.get(pod_name, {})):
            self._tier[pod_name][category] = 0
            METRIC_MITIGATION_TIER.labels(agent_id=pod_name, category=category).set(0)
        self._normal_streak[pod_name] = 0

        self._log_action(pod_name, "-", 0, "rollback", "applied" if self._live(pod_name) else "dry-run", {},
                          f"{reason or f'confirmed normal for {RECOVERY_CONFIRM_SAMPLES} samples'} - undid {sorted(to_undo)}")
        self._alert(pod_name, "-", f"recovered - rolled back {sorted(to_undo)}", {}, severity="info")

    # -- individual actions (each returns a short human-readable detail
    # string for the log, and records what persistent state it left
    # behind in self._active_state so _rollback knows what to undo) ----

    def _h_throttle(self, pod_name, evidence):
        """Performance drift, first tier: dampen the agent's own
        simulated performance-drift severity in place, rather than
        restarting outright. See multi_drift_agent.py's _execute_task
        - it blends its drift-mode error-rate/exec-time distributions
        toward baseline, proportional to this factor, every cycle it
        finds this file present."""
        path = self._throttle_path(pod_name)
        if self._live(pod_name):
            with open(path, "w") as f:
                f.write(str(THROTTLE_FACTOR))
        self._active_state[pod_name].add("throttle")
        return f"wrote throttle_factor={THROTTLE_FACTOR} to {path}"

    def _h_restart(self, pod_name, evidence):
        """Delete the pod; its Deployment/ReplicaSet immediately
        reschedules a fresh one - the K8s-native equivalent of a
        liveness-probe-triggered restart, but on our own signal. No
        persistent state to track - a fresh pod starts clean."""
        if self._live(pod_name):
            self.core.delete_namespaced_pod(name=pod_name, namespace=NAMESPACE)
        return "deleted pod - Deployment will reschedule a fresh one"

    def _h_quarantine(self, pod_name, evidence):
        """Label rather than kill, so the pod is removed from
        consideration (e.g. by a readiness gate or selector elsewhere)
        but stays up for post-mortem inspection."""
        if self._live(pod_name):
            self._patch_label(pod_name, "quarantined", "true")
        self._active_state[pod_name].add("quarantine_label")
        return "labeled quarantined=true"

    def _h_isolate_network(self, pod_name, evidence):
        """Block all egress from the offending pod, then revoke its
        identity. Layers (NETWORK_ENFORCEMENT): a per-pod deny-egress
        NetworkPolicy (selected by the per-pod ISOLATION_LABEL - NOT the
        shared "quarantined" label) and/or the iptables fence injected as
        an ephemeral container (works when the CNI ignores NetworkPolicy).
        Identity revocation runs even if the fence failed; the failure is
        raised afterwards so it is logged as outcome=failed."""
        errors = []
        parts = []
        if self._live(pod_name):
            self._patch_labels(pod_name, {"quarantined": "true",
                                          ISOLATION_LABEL: _label_value(pod_name)})
            if NETWORK_ENFORCEMENT in ("policy", "both"):
                self._ensure_deny_egress_policy(pod_name)
                parts.append(f"NetworkPolicy {DENY_EGRESS_POLICY_PREFIX}{pod_name}"[:90])
            if NETWORK_ENFORCEMENT in ("fence", "both"):
                try:
                    parts.append(self._apply_fence(pod_name))
                except (client.exceptions.ApiException, MitigationError) as e:
                    errors.append("fence: " + (e.reason if isinstance(e, client.exceptions.ApiException) else str(e)))
        else:
            parts.append(f"would apply enforcement={NETWORK_ENFORCEMENT}")
        self._active_state[pod_name].add("quarantine_label")
        self._active_state[pod_name].add("network_policy")
        if NETWORK_ENFORCEMENT in ("fence", "both"):
            self._active_state[pod_name].add("network_fence")
        # Revoke FIRST, then publish: _revoke_identity adds "identity_revoked"
        # to the active state, and mitigate() does not republish after the
        # handler returns, so publishing before it left the Grafana
        # agent_identity_revoked gauge stuck at 0.
        self._revoke_identity(pod_name, evidence)
        self._publish_state_metrics(pod_name)
        if errors:
            raise MitigationError("; ".join(errors))
        return "labeled quarantined=true + egress-denied via " + ", ".join(parts)

    def _h_flag_for_review(self, pod_name, evidence):
        """Ambiguous category: the detector doesn't trust its own
        category call enough to justify an automated restart/isolate/
        quarantine, so this is deliberately non-destructive - label +
        alert, nothing else. See module docstring for why this label
        doesn't auto-clear on recovery."""
        if self._live(pod_name):
            self._patch_label(pod_name, "review-needed", "true")
        self._active_state[pod_name].add("review_label")
        self._alert(pod_name, "ambiguous",
                    "confirmed drift, category unclear - flagged for manual review "
                    "(no automated remediation applied)", evidence, severity="warning")
        return "labeled review-needed=true (no automated remediation - category ambiguous)"

    _ACTIONS = {
        "throttle": _h_throttle,
        "restart": _h_restart,
        "quarantine": _h_quarantine,
        "isolate_network": _h_isolate_network,
        "flag_for_review": _h_flag_for_review,
    }

    # -- k8s / filesystem helpers -----------------------------------------

    def _patch_label(self, pod_name, key, value):
        """value=None removes the label (JSON merge-patch null deletes
        the map key)."""
        self.core.patch_namespaced_pod(
            name=pod_name, namespace=NAMESPACE,
            body={"metadata": {"labels": {key: value}}},
        )

    def _patch_labels(self, pod_name, labels):
        """Several labels in one patch; a None value removes that label."""
        self.core.patch_namespaced_pod(
            name=pod_name, namespace=NAMESPACE,
            body={"metadata": {"labels": labels}},
        )

    def _ensure_deny_egress_policy(self, pod_name):
        policy_name = f"{DENY_EGRESS_POLICY_PREFIX}{pod_name}"[:63]
        policy = client.V1NetworkPolicy(
            metadata=client.V1ObjectMeta(name=policy_name, namespace=NAMESPACE),
            spec=client.V1NetworkPolicySpec(
                pod_selector=client.V1LabelSelector(
                    match_labels={ISOLATION_LABEL: _label_value(pod_name)}),
                policy_types=["Egress"],
                egress=[],  # empty list = deny all egress
            ),
        )
        try:
            self.networking.create_namespaced_network_policy(NAMESPACE, policy)
        except client.exceptions.ApiException as e:
            if e.status != 409:  # already exists is fine
                raise

    def _delete_egress_policy(self, pod_name):
        policy_name = f"{DENY_EGRESS_POLICY_PREFIX}{pod_name}"[:63]
        try:
            self.networking.delete_namespaced_network_policy(policy_name, NAMESPACE)
        except client.exceptions.ApiException as e:
            if e.status != 404:  # already gone is fine
                raise

    # -- network fence (ephemeral-container iptables) ----------------------

    def _run_fence_container(self, pod_name, prefix, script, expect):
        """Inject an ephemeral container (NET_ADMIN, shares the pod's
        network namespace) running `script`; wait for it to terminate and
        require exit code 0 and `expect` in its log."""
        cname = f"{prefix}-{int(time.time())}"[:63]
        body = {"spec": {"ephemeralContainers": [{
            "name": cname,
            "image": FENCE_IMAGE,
            "imagePullPolicy": "IfNotPresent",
            "command": ["sh", "-c", script],
            "securityContext": {"capabilities": {"add": ["NET_ADMIN"]}},
        }]}}
        self.core.patch_namespaced_pod_ephemeralcontainers(pod_name, NAMESPACE, body)
        deadline = time.time() + FENCE_TIMEOUT_SECONDS
        while time.time() < deadline:
            pod = self.core.read_namespaced_pod(pod_name, NAMESPACE)
            for st in (pod.status.ephemeral_container_statuses or []):
                if st.name != cname:
                    continue
                term = st.state.terminated if st.state else None
                if term is not None:
                    try:
                        log = self.core.read_namespaced_pod_log(pod_name, NAMESPACE, container=cname) or ""
                    except client.exceptions.ApiException:
                        log = term.message or ""
                    if term.exit_code != 0 or expect not in log:
                        raise MitigationError(
                            f"{cname} exit={term.exit_code} log={log.strip()[:160]!r}")
                    return log.strip()
                waiting = st.state.waiting if st.state else None
                if waiting is not None and waiting.reason in ("ErrImageNeverPull", "ErrImagePull", "ImagePullBackOff", "InvalidImageName"):
                    raise MitigationError(
                        f"{cname} cannot start: {waiting.reason} - is image {FENCE_IMAGE} "
                        f"loaded into the cluster (kind load docker-image)?")
            time.sleep(1)
        raise MitigationError(f"{cname} did not finish within {FENCE_TIMEOUT_SECONDS}s")

    def _apply_fence(self, pod_name):
        log = self._run_fence_container(pod_name, "drift-fence", FENCE_APPLY_SCRIPT, "FENCE_APPLIED")
        self.core.patch_namespaced_pod(
            name=pod_name, namespace=NAMESPACE,
            body={"metadata": {"annotations": {FENCE_ANNOTATION: "applied"}}})
        return f"iptables fence ({log})"

    def _remove_fence(self, pod_name):
        try:
            self._run_fence_container(pod_name, "drift-unfence", FENCE_REMOVE_SCRIPT, "FENCE_REMOVED")
        except client.exceptions.ApiException as e:
            if e.status == 404:
                return       # pod already gone - its network namespace went with it
            raise
        try:
            self.core.patch_namespaced_pod(
                name=pod_name, namespace=NAMESPACE,
                body={"metadata": {"annotations": {FENCE_ANNOTATION: None}}})
        except client.exceptions.ApiException as e:
            if e.status != 404:
                raise

    def _publish_state_metrics(self, pod_name):
        st = self._active_state.get(pod_name, set())
        METRIC_NETWORK_ISOLATED.labels(agent_id=pod_name).set(
            1 if ({"network_policy", "network_fence"} & st) else 0)
        METRIC_IDENTITY_REVOKED.labels(agent_id=pod_name).set(1 if "identity_revoked" in st else 0)

    def _throttle_path(self, pod_name):
        return os.path.join(DATA_DIR, f"{THROTTLE_FILE_PREFIX}{_safe_filename_component(pod_name)}")

    def _remove_throttle_file(self, pod_name):
        try:
            os.remove(self._throttle_path(pod_name))
        except FileNotFoundError:
            pass

    def _revoke_identity(self, pod_name, evidence):
        """Identity-layer hooks, both opt-in and independent:
        IDENTITY_REVOKE_LABEL (see module docstring) and
        REVOKE_WEBHOOK_URL. Neither configured -> logged as skipped, so
        this module has no hard dependency on SPIRE being present."""
        if not IDENTITY_REVOKE_LABEL and not REVOKE_WEBHOOK_URL:
            self._log_action(pod_name, "communication", 0, "would-revoke-identity", "skipped",
                              evidence, "neither IDENTITY_REVOKE_LABEL nor REVOKE_WEBHOOK_URL configured")
            return
        if IDENTITY_REVOKE_LABEL:
            self._revoke_identity_label(pod_name, evidence)
        if REVOKE_WEBHOOK_URL:
            if not self._live(pod_name):
                self._log_action(pod_name, "communication", 0, "would-revoke-identity", "dry-run",
                                  evidence, f"would POST to {REVOKE_WEBHOOK_URL}")
                return
            import requests
            try:
                requests.post(REVOKE_WEBHOOK_URL, json={"pod_name": pod_name}, timeout=5)
                self._log_action(pod_name, "communication", 0, "revoke-identity-webhook", "applied",
                                  evidence, "webhook called")
            except Exception as e:
                self._log_action(pod_name, "communication", 0, "revoke-identity-webhook", "failed", evidence, str(e))

    def _revoke_identity_label(self, pod_name, evidence):
        key = IDENTITY_REVOKE_LABEL
        if not self._live(pod_name):
            self._active_state[pod_name].add("identity_revoked")
            self._log_action(pod_name, "communication", 0, "revoke-identity", "dry-run", evidence,
                              f"would label pod {key}={IDENTITY_REVOKE_VALUE} (ClusterSPIFFEID excludes it)")
            return
        try:
            self._patch_label(pod_name, key, IDENTITY_REVOKE_VALUE)
        except client.exceptions.ApiException as e:
            self._log_action(pod_name, "communication", 0, "revoke-identity", "failed", evidence,
                              f"k8s error: {e.reason}")
            return
        self._active_state[pod_name].add("identity_revoked")
        self._log_action(pod_name, "communication", 0, "revoke-identity", "applied", evidence,
                          f"labeled pod {key}={IDENTITY_REVOKE_VALUE}; spire-controller-manager removes its "
                          f"registration entry, so SPIRE stops serving this pod an SVID (run "
                          f"identity/enable-revocation.sh once so the ClusterSPIFFEID honours the label)")

    def _restore_identity_label(self, pod_name):
        try:
            self._patch_label(pod_name, IDENTITY_REVOKE_LABEL, None)
        except client.exceptions.ApiException as e:
            if e.status == 404:
                return   # pod already gone; nothing to restore
            raise