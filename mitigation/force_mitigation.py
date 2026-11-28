#!/usr/bin/env python3
"""
Apply or undo a mitigation on ONE named pod, bypassing the detector.

The detector decides *when* to mitigate; this tool lets you test *what
happens* deterministically - every ladder step, identity revocation,
rollback, state recovery - without waiting for a pod to drift. Run it
inside the monitor pod so it uses the same service account, env vars
(DRY_RUN, MITIGATION_LIVE_ALLOWLIST, IDENTITY_REVOKE_LABEL...) and
/data volume as the real enforcer:

  kubectl exec deploy/drift-monitor -c monitor -- \\
      python3 /app/mitigation/force_mitigation.py apply --pod <pod> --category communication
  kubectl exec deploy/drift-monitor -c monitor -- \\
      python3 /app/mitigation/force_mitigation.py status
  kubectl exec deploy/drift-monitor -c monitor -- \\
      python3 /app/mitigation/force_mitigation.py rollback --pod <pod>

It honours the same safety rules as the monitor: nothing is mutated
unless DRY_RUN=false AND the pod matches MITIGATION_LIVE_ALLOWLIST (if
set). Unlike the monitor, a missing DRY_RUN env var means DRY RUN here.
Each invocation is a fresh process: it recovers what is applied from the
cluster (labels, NetworkPolicies, annotations, throttle files), but
escalation tiers start at 0 - use --step to run a later ladder step.

Ladders (--step is 0-based):
  performance: throttle, restart        resource: restart, quarantine
  operational: quarantine, restart      communication: isolate_network
  ambiguous:   flag_for_review
"""

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from enforcer import (ESCALATION_LADDERS, IDENTITY_REVOKE_LABEL, LIVE_ALLOWLIST,  # noqa: E402
                      REVOKE_WEBHOOK_URL, MitigationEnforcer)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)

    a = sub.add_parser("apply", help="apply one ladder step to a pod")
    a.add_argument("--pod", required=True)
    a.add_argument("--category", required=True, choices=sorted(ESCALATION_LADDERS))
    a.add_argument("--step", type=int, default=0, help="0-based ladder step to apply (default 0)")

    r = sub.add_parser("rollback", help="undo everything auto-recoverable on a pod, right now")
    r.add_argument("--pod", required=True)

    sub.add_parser("status", help="list pods that currently carry remediation state")

    args = ap.parse_args()
    dry_run = os.getenv("DRY_RUN", "true").lower() == "true"
    e = MitigationEnforcer(dry_run=dry_run)

    if args.cmd == "status":
        active = {pod: sorted(st) for pod, st in e._active_state.items() if st}
        if not active:
            print("no pod currently carries remediation state (within this process's scope)")
        for pod, st in sorted(active.items()):
            print(f"{pod}: {', '.join(st)}")
        return 0

    live = e._live(args.pod)
    print(f"[force] pod={args.pod} -> {'LIVE: the cluster WILL be changed' if live else 'DRY RUN: nothing will be changed'}"
          + ("" if live else f"  (DRY_RUN={dry_run}, allowlist={LIVE_ALLOWLIST or 'none'})"))
    print(f"[force] identity revocation: label={IDENTITY_REVOKE_LABEL or '-'} webhook={'set' if REVOKE_WEBHOOK_URL else '-'}")

    if args.cmd == "apply":
        ladder = ESCALATION_LADDERS[args.category]
        if not 0 <= args.step < len(ladder):
            print(f"[force] --step must be 0..{len(ladder) - 1} for {args.category} ({ladder})")
            return 2
        e._tier[args.pod][args.category] = args.step
        evidence = {"category_scores": {args.category: 8.0}, "source": "force_mitigation.py"}
        ok = e.mitigate(args.pod, args.category, evidence)
        verdict = ("applied" if live else "simulated only (dry run - cluster unchanged)") if ok else "NOT applied"
        print(f"[force] {verdict}: {args.category} step {args.step} = {ladder[args.step]}")
        return 0 if ok else 1

    left = e.rollback_now(args.pod)
    print(f"[force] rollback done; remediation state still on pod: {left or 'none'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
