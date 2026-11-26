"""Crop recommendation: which crops do a field's soil and climate suit?

Trained on the Crop Recommendation dataset (2,200 samples, 22 crops; N, P, K, temperature,
humidity, pH, rainfall). Evaluated with stratified 5-fold cross-validation; applied to each
field's measured conditions (soil probes for N/P/K/pH, real weather for the climate).
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import accuracy_score, f1_score
from sklearn.model_selection import StratifiedKFold, cross_val_predict

FEATURES = ["N", "P", "K", "temperature", "humidity", "ph", "rainfall"]


@dataclass
class TrainedModel:
    model: RandomForestClassifier
    accuracy: float
    macro_f1: float
    per_crop_f1: dict[str, float]
    importances: dict[str, float]


def train(samples: pd.DataFrame, seed: int = 7) -> TrainedModel:
    x, y = samples[FEATURES], samples["label"]
    model = RandomForestClassifier(n_estimators=300, min_samples_leaf=1, random_state=seed, n_jobs=-1)
    predicted = cross_val_predict(model, x, y, cv=StratifiedKFold(5, shuffle=True, random_state=seed))
    model.fit(x, y)
    labels = sorted(y.unique())
    return TrainedModel(
        model=model,
        accuracy=float(accuracy_score(y, predicted)),
        macro_f1=float(f1_score(y, predicted, average="macro")),
        per_crop_f1=dict(zip(labels, map(float, f1_score(y, predicted, average=None, labels=labels)), strict=True)),
        importances=dict(zip(FEATURES, map(float, model.feature_importances_), strict=True)),
    )


def recommend(model: RandomForestClassifier, conditions: pd.DataFrame, top: int = 3) -> pd.DataFrame:
    """Top crops per field with probabilities. `conditions` has field_id + FEATURES."""
    proba = model.predict_proba(conditions[FEATURES])
    rows = []
    for field_id, p in zip(conditions["field_id"], proba, strict=True):
        for rank, i in enumerate(np.argsort(p)[::-1][:top], start=1):
            rows.append({"field_id": field_id, "rank": rank, "crop": model.classes_[i], "probability": round(float(p[i]), 4)})
    return pd.DataFrame(rows)
