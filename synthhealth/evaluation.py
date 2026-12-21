"""Utility on untouched respondents, fidelity on training rows, exploratory overlap checks."""

import numpy as np
import pandas as pd
from scipy.stats import ks_2samp, wasserstein_distance
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    average_precision_score,
    f1_score,
    precision_score,
    recall_score,
    roc_auc_score,
)
from sklearn.neighbors import NearestNeighbors
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from .data import COLUMNS, LIMITS, Y, valid_rows


def predictor(train, test, kind):
    if kind == "logistic":
        clf = make_pipeline(StandardScaler(), LogisticRegression(max_iter=1000))
    elif kind == "forest":
        from sklearn.ensemble import RandomForestClassifier

        clf = RandomForestClassifier(n_estimators=100, random_state=42, n_jobs=2)
    elif kind == "xgb":
        from xgboost import XGBClassifier

        clf = XGBClassifier(n_estimators=100, random_state=42, n_jobs=2)
    else:
        raise ValueError(kind)
    clf.fit(train.drop(columns=Y), train[Y])
    p = clf.predict_proba(test.drop(columns=Y))[:, 1]
    y = test[Y]
    return {
        "roc_auc": roc_auc_score(y, p),
        "average_precision": average_precision_score(y, p),
        "f1": f1_score(y, p >= 0.5, zero_division=0),
        "precision": precision_score(y, p >= 0.5, zero_division=0),
        "recall": recall_score(y, p >= 0.5, zero_division=0),
    }


def overlap(train, query):
    keys = pd.MultiIndex.from_frame(train)
    matches = pd.MultiIndex.from_frame(query)
    single = keys[~keys.duplicated(keep=False)]
    return float(matches.isin(keys).mean()), float(matches.isin(single).mean())


def distances(train, fake, test):
    # Same reference size and query size for both groups. Range-scaled Manhattan distance.
    scale = np.array([hi - lo for lo, hi in LIMITS.values()])

    def subset(d, n):
        return d.sample(n=n, random_state=42).to_numpy() / scale

    n = min(len(train), len(fake), len(test), 500)
    nn = NearestNeighbors(n_neighbors=1, metric="manhattan", algorithm="brute").fit(
        subset(train, min(len(train), 5000))
    )
    return [
        float(np.median(nn.kneighbors(subset(d, n))[0]) / len(scale))
        for d in [fake, test]
    ]


def evaluate(train, fake, test, kind="logistic"):
    bad = 1 - valid_rows(fake).mean()
    if bad > 0 or fake[Y].nunique() != 2:
        raise ValueError(
            f"Sample has {bad:.2%} invalid rows or lacks an outcome class. Inspect training or increase epochs."
        )
    score = {
        "invalid_fraction": float(bad),
        "duplicate_fraction": float(fake.duplicated().mean()),
    }
    tv = {}
    for c in COLUMNS:
        a, b = [d[c].value_counts(normalize=True) for d in [train, fake]]
        tv[c] = float(a.sub(b, fill_value=0).abs().sum() / 2)
    score["mean_total_variation"] = float(np.mean(list(tv.values())))
    score["bmi_ks"] = float(ks_2samp(train.BMI, fake.BMI, method="asymp").statistic)
    score["bmi_wasserstein"] = float(wasserstein_distance(train.BMI, fake.BMI))
    diffs = (train.corr() - fake.corr()).abs().to_numpy()
    pairs = diffs[np.triu_indices(len(COLUMNS), k=1)]
    score["undefined_pairs"] = int(np.isnan(pairs).sum())
    score["correlation_mae"] = (
        float(np.nanmean(pairs)) if np.isfinite(pairs).any() else None
    )
    for key, d in [("synthetic", fake), ("holdout", test)]:
        score[key + "_match"], score[key + "_singleton_match"] = overlap(train, d)
    score["synthetic_distance"], score["holdout_distance"] = distances(
        train, fake, test
    )
    for label, d in [
        ("real", train),
        ("synthetic", fake),
        ("augmented", pd.concat([train, fake], ignore_index=True)),
    ]:
        score.update(
            {label + "_" + k: float(v) for k, v in predictor(d, test, kind).items()}
        )
    score["auc_gap"] = score["real_roc_auc"] - score["synthetic_roc_auc"]
    return score, tv
