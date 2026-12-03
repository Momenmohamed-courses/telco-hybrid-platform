"""Compare Filter, Wrapper and Embedded feature selection on the numeric features."""

import json

import pandas as pd
from sklearn.feature_selection import RFE, mutual_info_classif
from sklearn.linear_model import LogisticRegression
from sklearn.preprocessing import StandardScaler

from app.config import NUMERIC, ROOT
from ml.data import load_gold, split_features_and_label, split_train_test

FEATURES_TO_KEEP = 5
SELECTION_PATH = ROOT / "artifacts" / "feature_selection.json"


def select_by_filter(features: pd.DataFrame, label: pd.Series) -> list[str]:
    """Filter: keep the features that tell the most about churn, one at a time."""
    scores = mutual_info_classif(features, label, random_state=42)
    ranking = pd.Series(scores, index=features.columns).sort_values(ascending=False)
    return list(ranking.index[:FEATURES_TO_KEEP])

def select_by_wrapper(features: pd.DataFrame, label: pd.Series) -> list[str]:
    """Wrapper: train a model again and again, dropping the weakest feature each round."""
    scaled = StandardScaler().fit_transform(features)
    model = LogisticRegression(max_iter=1000, class_weight="balanced")
    rfe = RFE(model, n_features_to_select=FEATURES_TO_KEEP).fit(scaled, label)
    return list(features.columns[rfe.support_])


def select_by_embedded(features: pd.DataFrame, label: pd.Series) -> list[str]:
    """Embedded: L1 Logistic Regression pushes useless features' weights to exactly 0."""
    scaled = StandardScaler().fit_transform(features)
    model = LogisticRegression(
        l1_ratio=1.0, solver="liblinear", C=0.001, class_weight="balanced"
    )
    model.fit(scaled, label)
    weights = model.coef_[0]
    return [name for name, weight in zip(features.columns, weights) if weight != 0]


def load_training_numbers() -> tuple[pd.DataFrame, pd.Series]:
    """Return the training customers' 9 number columns, and their churn label."""
    gold = load_gold()
    features, label = split_features_and_label(gold)
    train_features, test_features, train_label, test_label = split_train_test(features, label)
    return train_features[NUMERIC], train_label

 

def count_votes(selected_by: dict[str, list[str]]) -> dict[str, int]:
    """For each number column, count how many methods picked it (0 to 3)."""
    votes = {}
    for feature in NUMERIC:
        votes[feature] = 0
        for chosen_features in selected_by.values():
            if feature in chosen_features:
                votes[feature] += 1
    return votes


def run_feature_selection() -> dict:
    """Run the 3 methods, keep features with 2+ votes, save and return the summary."""
    numbers, label = load_training_numbers()

    selected_by = {
        "filter_mutual_information": select_by_filter(numbers, label),
        "wrapper_rfe": select_by_wrapper(numbers, label),
        "embedded_l1": select_by_embedded(numbers, label),
    }
    votes = count_votes(selected_by)
    final_numeric = [feature for feature in NUMERIC if votes[feature] >= 2]

    summary = {
        "selected_by": selected_by,
        "votes": votes,
        "final_numeric_features": final_numeric,
    }
    SELECTION_PATH.parent.mkdir(parents=True, exist_ok=True)
    SELECTION_PATH.write_text(json.dumps(summary, indent=2))
    return summary


if __name__ == "__main__":
    print(json.dumps(run_feature_selection(), indent=2))