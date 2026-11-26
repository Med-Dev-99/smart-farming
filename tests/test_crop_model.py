from pathlib import Path

import pandas as pd
import pytest

from farm.crop_model import FEATURES, recommend, train

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="module")
def trained():
    return train(pd.read_csv(ROOT / "dbt" / "seeds" / "crop_recommendation.csv"))


def test_cross_validated_accuracy(trained):
    assert trained.accuracy > 0.97
    assert trained.macro_f1 > 0.97
    assert len(trained.per_crop_f1) == 22


def test_recommendations_are_ranked_probabilities(trained):
    conditions = pd.DataFrame(
        [{"field_id": "X", "N": 100, "P": 18, "K": 50, "temperature": 28.7, "humidity": 92, "ph": 6.4, "rainfall": 25}]
    )
    recs = recommend(trained.model, conditions)
    assert list(recs["rank"]) == [1, 2, 3]
    assert recs["probability"].is_monotonic_decreasing
    assert recs.iloc[0]["crop"] == "muskmelon"  # the dataset's muskmelon profile
    assert set(FEATURES) <= set(conditions.columns)
