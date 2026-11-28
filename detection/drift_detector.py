"""
Loads the offline-trained baseline and scores live feature vectors.

Two independent signals combine to decide "is this drift":
  1. Isolation Forest - good at catching subtler, correlated
     multivariate patterns spread across several features.
  2. A raw z-score safety net - catches the case Isolation Forest can
     miss: one feature wildly off baseline while ~15 others look
     normal. With many features, IsolationForest's random per-node
     feature selection means most tree splits land on the *boring*
     features before ever touching the genuinely anomalous one, so
     the extreme signal gets diluted ("masked") across the ensemble.
     A direct z-score check has no such blind spot.

If EITHER signal fires, it's drift. Verified empirically: a resource-
drift row far off baseline on memory_usage_mib alone was missed by the
Isolation Forest (decision_function stayed positive) but is caught
instantly by the z-score check.

Stage 2 (categorization) stays a simple/interpretable z-score
comparison against the four drift categories' feature groups - for a
mitigation system, being able to say *why* a decision was made matters
more than squeezing out extra ensemble accuracy.
"""

import json
import os
import pickle

from feature_extractor import (
    DRIFT_CATEGORY_FEATURES, row_to_feature_vector,
    feature_schema_fingerprint, zscore_floor,
)

# Any single feature this many standard deviations from baseline counts
# as drift on its own, regardless of what the Isolation Forest says.
#
# Was 4.0. With well-behaved, per-interval (non-cumulative) features and
# a properly floored baseline std (see zscore_floor), 4 sigma is still
# too easily reached by ordinary sampling noise on a handful of tasks
# per interval - it produced a high false-positive rate on agents that
# were never actually drifting. 6 sigma keeps the "one wildly-off
# feature" safety net for genuine, large deviations (drift in this
# system moves features by multiples, e.g. 2-10x baseline) while no
# longer tripping on everyday variance.
STAT_ZSCORE_THRESHOLD = 6.0

# Cap on how much a single feature's z-score can contribute to its
# category's average during categorization (stage 2 only - has no
# effect on STAT_ZSCORE_THRESHOLD or is_drift). Without this, a feature
# like memory_usage_mib - which several drift types could inflate as a
# side effect, not just "resource" drift - can swing many std off
# baseline and single-handedly make "resource" win the category vote
# even when the row's real, distinguishing signal lives in a different
# category's features (e.g. state_transitions for operational drift).
MAX_FEATURE_ZSCORE_CONTRIBUTION = 8.0

# How much higher the winning category's score must be than the
# runner-up's before we're willing to report a specific category. Every
# synthetic drift type in this system manifests as an *increase* in its
# features, and the categories' feature sets don't perfectly overlap in
# a live system (a resource-heavy task can also slow execution time
# down, etc) - when two categories are nearly tied, guessing the higher
# one is often just noise, and a wrong category sends the enforcer down
# the wrong mitigation path (e.g. restarting a pod that actually needs
# network isolation). Below this margin we report category="ambiguous"
# instead, which the enforcer treats as a safe no-op rather than a
# confident (and possibly wrong) automated action.
CATEGORY_MARGIN_RATIO = 1.25


class StaleModelError(RuntimeError):
    """Raised when the loaded baseline_stats.json was trained against a
    different FEATURE_COLUMNS schema than the one this code currently
    uses. Scoring against a mismatched schema doesn't error obviously -
    it silently computes z-scores against the wrong stats and vectors
    against the wrong scaler columns - so we fail loudly instead."""


class DriftDetector:
    def __init__(self, model_dir):
        with open(os.path.join(model_dir, "isolation_forest.pkl"), "rb") as f:
            self.model = pickle.load(f)
        with open(os.path.join(model_dir, "scaler.pkl"), "rb") as f:
            self.scaler = pickle.load(f)
        with open(os.path.join(model_dir, "baseline_stats.json")) as f:
            raw = json.load(f)

        # baseline_stats.json historically was a flat {col: {mean,std}}
        # dict; it now nests those under "features" alongside metadata.
        # Accept both so an already-trained model dir doesn't need to be
        # regenerated just to pick up this change.
        self.stats = raw["features"] if "features" in raw else raw

        expected_fp = raw.get("_feature_schema_fingerprint")
        if expected_fp is not None and expected_fp != feature_schema_fingerprint():
            raise StaleModelError(
                f"baseline model in {model_dir} was trained against a different "
                f"feature schema (fingerprint {expected_fp} != "
                f"{feature_schema_fingerprint()}). Feature extraction has "
                f"changed since this model was trained - re-run "
                f"train_baseline.py to regenerate isolation_forest.pkl, "
                f"scaler.pkl, and baseline_stats.json before scoring live "
                f"data with the new feature code."
            )

    def _zscore(self, features: dict, col: str) -> float:
        s = self.stats[col]
        std = max(s["std"], zscore_floor(s["mean"]))
        return (features[col] - s["mean"]) / std

    def assess(self, features: dict):
        """
        Returns (is_drift: bool, anomaly_score: float, category: str|None, evidence: dict)

        anomaly_score: raw Isolation Forest decision_function output.
        Negative = more anomalous per the ensemble. Note this can stay
        positive even when is_drift is True, if it was the z-score
        safety net (not the ensemble) that fired - it's reported for
        visibility/tuning, not as the sole verdict.

        category: one of DRIFT_CATEGORY_FEATURES' keys, "ambiguous" if
        no category is a clear enough winner (see CATEGORY_MARGIN_RATIO),
        or None if is_drift is False.
        """
        vec = [row_to_feature_vector(features)]
        vec_scaled = self.scaler.transform(vec)

        iso_is_drift = self.model.predict(vec_scaled)[0] == -1
        anomaly_score = float(self.model.decision_function(vec_scaled)[0])

        zscores = {col: self._zscore(features, col) for col in self.stats}
        max_col, max_z = max(zscores.items(), key=lambda kv: abs(kv[1]))
        stat_is_drift = abs(max_z) > STAT_ZSCORE_THRESHOLD

        is_drift = iso_is_drift or stat_is_drift

        if not is_drift:
            return False, anomaly_score, None, {}

        # Categorize: whichever category's features have the highest
        # average z-score against the normal baseline is the best guess.
        #
        # Direction matters: every drift type in this system pushes its
        # features UP (higher error rate, higher CPU/memory, higher
        # network bytes, more erratic/frequent state transitions), never
        # down. Using abs(z) treats a feature that's unusually LOW
        # (almost always just noise, since nothing here simulates
        # "drift" as a decrease) as equally meaningful as a genuine
        # spike, which regularly let baseline noise on an unrelated
        # category outvote the real signal. Clamping to max(z, 0) means
        # only above-baseline deviations count towards a category's
        # score.
        #
        # Each feature's contribution is also capped (see
        # MAX_FEATURE_ZSCORE_CONTRIBUTION) so one extreme feature can't
        # drown out a category whose own features are more moderately,
        # but more distinctively, off baseline. The evidence dict still
        # reports the *raw*, uncapped, signed z-scores for visibility
        # and debugging.
        category_scores = {}
        evidence = {}
        for category, cols in DRIFT_CATEGORY_FEATURES.items():
            cat_zscores = {c: zscores[c] for c in cols}
            capped = [min(max(z, 0.0), MAX_FEATURE_ZSCORE_CONTRIBUTION) for z in cat_zscores.values()]
            category_scores[category] = sum(capped) / len(capped)
            evidence[category] = cat_zscores

        ranked = sorted(category_scores.items(), key=lambda kv: kv[1], reverse=True)
        best_category, best_score = ranked[0]
        runner_up_score = ranked[1][1] if len(ranked) > 1 else 0.0

        # If nothing scored above ~0 (all category features were at or
        # below baseline - the anomaly was elsewhere, e.g. a feature
        # that's not tracked as belonging to any category) or the top
        # two categories are too close to call, don't guess.
        if best_score <= 0 or best_score < runner_up_score * CATEGORY_MARGIN_RATIO:
            best_category = "ambiguous"

        return True, anomaly_score, best_category, {
            "category_scores": category_scores,
            "evidence": evidence,
        }
