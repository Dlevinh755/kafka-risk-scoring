"""Train the baseline model and write the artifacts the pipeline needs.

    python -m src.train                 # cross-validate, fit on all data, write models/
    python -m src.train --experiments   # also run the comparisons that justify the design choices

Evaluation holds out whole accounts: the stream is made of accounts the model has never seen, and labels
are concentrated in a few accounts, so a random split would reward memorising accounts.
"""
from __future__ import annotations

import argparse
import json
import platform
from datetime import datetime, timezone
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
import sklearn
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import average_precision_score, brier_score_loss, precision_recall_curve, roc_auc_score
from sklearn.model_selection import StratifiedGroupKFold, StratifiedKFold
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder

from src import features as F
from src import history as H

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"
MODELS_DIR = ROOT / "models"

MODEL_VERSION = "0.3.0"
SEED = 0
N_SPLITS = 5
N_BOOTSTRAP = 500
TARGET_PRECISION = 0.80  # the flag threshold is the lowest score that keeps this precision on held-out accounts
CLASS_WEIGHT = None      # chosen by the class_weight experiment (see --experiments)
FEATURE_GROUPS = F.DEFAULT_GROUPS


# --- metrics --------------------------------------------------------------------------------------------
def recall_at_precision(y, p, target=TARGET_PRECISION):
    """Highest recall reachable while precision stays at or above `target`, and the score threshold for it."""
    precision, recall, thresholds = precision_recall_curve(y, p)
    ok = precision[:-1] >= target
    if not ok.any():
        return 0.0, float("nan")
    best = np.flatnonzero(ok)[np.argmax(recall[:-1][ok])]
    return float(recall[best]), float(thresholds[best])


def metrics(y, p) -> dict:
    recall, threshold = recall_at_precision(y, p)
    return {"roc_auc": roc_auc_score(y, p), "pr_auc": average_precision_score(y, p),
            "recall_at_precision": recall, "threshold": threshold,
            "brier": brier_score_loss(y, p), "mean_score": float(np.mean(p)), "positive_rate": float(np.mean(y))}


def account_bootstrap(y, p, accounts, n=N_BOOTSTRAP, seed=SEED) -> dict:
    """95% interval from resampling whole accounts (rows of one account are not independent)."""
    rng = np.random.default_rng(seed)
    rows_of = [np.flatnonzero(accounts == a) for a in np.unique(accounts)]
    draws = {"roc_auc": [], "pr_auc": [], "recall_at_precision": []}
    for _ in range(n):
        idx = np.concatenate([rows_of[i] for i in rng.integers(0, len(rows_of), len(rows_of))])
        if y[idx].sum() in (0, len(idx)):
            continue
        draws["roc_auc"].append(roc_auc_score(y[idx], p[idx]))
        draws["pr_auc"].append(average_precision_score(y[idx], p[idx]))
        draws["recall_at_precision"].append(recall_at_precision(y[idx], p[idx])[0])
    return {k: [float(np.percentile(v, 2.5)), float(np.percentile(v, 97.5))] for k, v in draws.items()}


def out_of_fold(make_model, X, y, splits):
    """Score every row with a model that never saw its fold; also the PR-AUC of each fold."""
    oof = np.zeros(len(y))
    per_fold = []
    for train_idx, test_idx in splits:
        model = make_model().fit(X.iloc[train_idx], y[train_idx])
        oof[test_idx] = model.predict_proba(X.iloc[test_idx])[:, 1]
        per_fold.append(float(average_precision_score(y[test_idx], oof[test_idx])))
    return oof, per_fold


# --- models ---------------------------------------------------------------------------------------------
def make_logistic(groups=FEATURE_GROUPS, class_weight=CLASS_WEIGHT):
    return F.make_pipeline(groups, class_weight=class_weight, seed=SEED)


def make_boosting(groups=FEATURE_GROUPS):
    """Comparison only (never shipped): gradient boosting on the same features, default settings, no tuning."""
    cols = F.feature_columns(groups)
    cat = [c for c in cols if c in F.CATEGORICAL_FEATURES]
    num = [c for c in cols if c not in F.CATEGORICAL_FEATURES]
    prep = ColumnTransformer([("num", "passthrough", num),
                              ("cat", OneHotEncoder(handle_unknown="ignore", sparse_output=False), cat)])
    return Pipeline([("features", F.FeatureBuilder(groups)), ("prep", prep),
                     ("clf", HistGradientBoostingClassifier(random_state=SEED))])


# --- experiments (the evidence behind README claims) ------------------------------------------------------------
def run_experiments(X, y, splits) -> dict:
    def evaluate(make_model, use_splits=splits):
        oof, per_fold = out_of_fold(make_model, X, y, use_splits)
        m = metrics(y, oof)
        m["pr_auc_fold_min"], m["pr_auc_fold_max"] = min(per_fold), max(per_fold)
        return m

    default = FEATURE_GROUPS
    random_splits = list(StratifiedKFold(N_SPLITS, shuffle=True, random_state=SEED).split(X, y))
    results = {
        "cv_scheme": {"hold_out_accounts": evaluate(lambda: make_logistic()),
                      "random_rows": evaluate(lambda: make_logistic(), random_splits)},
        "class_weight": {"none": evaluate(lambda: make_logistic(class_weight=None)),
                         "balanced": evaluate(lambda: make_logistic(class_weight="balanced"))},
        "feature_groups": {
            "default": evaluate(lambda: make_logistic(default)),
            "without_history": evaluate(lambda: make_logistic(tuple(g for g in default if g != "history"))),
            "original_19_features": evaluate(lambda: make_logistic(F.ORIGINAL_GROUPS)),
            "without_time": evaluate(lambda: make_logistic(tuple(g for g in default if g != "time"))),
            "without_permission_count": evaluate(lambda: make_logistic(tuple(g for g in default if g != "perms_count"))),
            "with_permission_flags": evaluate(lambda: make_logistic(default + ("perms_flags",))),
            "with_app_version": evaluate(lambda: make_logistic(default + ("ua_version",))),
            "with_categorical": evaluate(lambda: make_logistic(default + ("categorical",))),
            "numeric_columns_only": evaluate(lambda: make_logistic(("numeric",))),
        },
        "model_family": {"logistic_regression": evaluate(lambda: make_logistic()),
                         "gradient_boosting": evaluate(lambda: make_boosting())},
    }
    return results


def show_experiments(results: dict) -> None:
    cols = ["roc_auc", "pr_auc", "recall_at_precision", "brier", "mean_score", "pr_auc_fold_min", "pr_auc_fold_max"]
    for name, block in results.items():
        print(f"\n== {name}")
        print(pd.DataFrame(block).T[cols].round(3).to_string())


def write_json(path: Path, data) -> None:
    """Always LF line endings, so the committed files do not change with the operating system."""
    path.write_bytes((json.dumps(data, indent=2, default=float) + "\n").encode("utf-8"))


# --- main ---------------------------------------------------------------------------------------------------
def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--experiments", action="store_true", help="also run the comparison experiments (about 2 minutes)")
    args = parser.parse_args()

    raw = F.read_raw_csv(DATA_DIR / "sessions_train.csv")
    y = raw["label"].astype(int).to_numpy()
    accounts = raw["account_id"].to_numpy()
    X = raw.drop(columns=["label"])  # the model must never see the label
    X = H.add_history_columns(X)     # dev_* columns: each session against the earlier sessions of its account (no labels used)
    splits = list(StratifiedGroupKFold(N_SPLITS, shuffle=True, random_state=SEED).split(X, y, accounts))

    print(f"{len(X)} sessions, {y.sum()} positives, {len(np.unique(accounts))} accounts; "
          f"{N_SPLITS}-fold cross-validation holding out whole accounts")
    oof, per_fold = out_of_fold(make_logistic, X, y, splits)
    m = metrics(y, oof)
    ci = account_bootstrap(y, oof, accounts)
    print(f"  ROC-AUC {m['roc_auc']:.3f}  (95% {ci['roc_auc'][0]:.3f} to {ci['roc_auc'][1]:.3f})")
    print(f"  PR-AUC  {m['pr_auc']:.3f}  (95% {ci['pr_auc'][0]:.3f} to {ci['pr_auc'][1]:.3f}; chance {m['positive_rate']:.3f})")
    print(f"  recall at precision >= {TARGET_PRECISION:.2f}: {m['recall_at_precision']:.3f} "
          f"(95% {ci['recall_at_precision'][0]:.3f} to {ci['recall_at_precision'][1]:.3f}), flag threshold {m['threshold']:.3f}")
    print(f"  PR-AUC per fold: {', '.join(f'{v:.3f}' for v in per_fold)}")

    # Nearly all positives sit in a few accounts (those with more than half of their sessions labelled 1). Report the
    # held-out score for them and for everyone else separately; this is only a way of looking at the results.
    account_rate = pd.Series(y).groupby(accounts).transform("mean").to_numpy()
    by_group = {}
    for name, mask in [("inside_suspicious_accounts", account_rate > 0.5), ("outside_suspicious_accounts", account_rate <= 0.5)]:
        by_group[name] = {"sessions": int(mask.sum()), "positives": int(y[mask].sum()),
                          "positive_rate": round(float(y[mask].mean()), 4),
                          "roc_auc": round(float(roc_auc_score(y[mask], oof[mask])), 4),
                          "pr_auc": round(float(average_precision_score(y[mask], oof[mask])), 4)}
        g = by_group[name]
        print(f"  {name.replace('_', ' ')}: {g['sessions']} sessions, {g['positives']} positives, "
              f"ROC-AUC {g['roc_auc']:.3f}, PR-AUC {g['pr_auc']:.3f} (chance {g['positive_rate']:.4f})")

    print("Fitting on all training data")
    model = make_logistic().fit(X, y)

    MODELS_DIR.mkdir(exist_ok=True)
    joblib.dump(model, MODELS_DIR / "model.joblib")
    meta = {
        "model_version": MODEL_VERSION,
        "trained_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "python": platform.python_version(),
        "libraries": {"scikit-learn": sklearn.__version__, "numpy": np.__version__,
                      "pandas": pd.__version__, "joblib": joblib.__version__},
        "feature_groups": list(FEATURE_GROUPS),
        "features": F.feature_columns(FEATURE_GROUPS),
        "history_features": list(F.HISTORY_FEATURES),  # the scorer keeps a running mean of these per account (src/history.py)
        "class_weight": CLASS_WEIGHT,
        "threshold": m["threshold"],
        "target_precision": TARGET_PRECISION,
        "training": {"rows": int(len(X)), "positives": int(y.sum()), "accounts": int(len(np.unique(accounts)))},
        "cross_validation": {
            "scheme": f"StratifiedGroupKFold by account_id, {N_SPLITS} folds, seed {SEED}",
            "metrics": {k: round(v, 4) for k, v in m.items()},
            "confidence_95_account_bootstrap": {k: [round(x, 4) for x in v] for k, v in ci.items()},
            "pr_auc_per_fold": [round(v, 4) for v in per_fold],
            "by_account_group": by_group,
        },
    }
    write_json(MODELS_DIR / "model_meta.json", meta)
    print(f"Wrote {MODELS_DIR.name}/model.joblib and {MODELS_DIR.name}/model_meta.json")

    if args.experiments:
        print("Running experiments")
        results = run_experiments(X, y, splits)
        show_experiments(results)
        write_json(MODELS_DIR / "experiments.json", results)
        print(f"\nWrote {MODELS_DIR.name}/experiments.json")


if __name__ == "__main__":
    main()
