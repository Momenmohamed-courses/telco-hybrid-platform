"""Train the churn model on Gold, evaluate it on the test set, and save it."""

import json
from datetime import datetime, timezone

import joblib
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, f1_score, precision_score, recall_score, roc_auc_score
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

from app.config import CATEGORICAL, METRICS_PATH, MODEL_PATH
from ml.data import load_gold, split_features_and_label, split_train_test
from ml.feature_selection import SELECTION_PATH


def load_selected_numeric() -> list[str]:
    """Read the numeric features that feature selection kept."""
    summary = json.loads(SELECTION_PATH.read_text())
    return summary["final_numeric_features"]


def build_model(numeric: list[str]) -> Pipeline:
    """A pipeline: prepare the columns, then Logistic Regression."""
    preprocess = ColumnTransformer(
        [
            ("categories", OneHotEncoder(handle_unknown="ignore"), CATEGORICAL),
            ("numbers", StandardScaler(), numeric),
        ],
        remainder="drop",
    )
    classifier = LogisticRegression(max_iter=1000, class_weight="balanced")
    return Pipeline([("preprocess", preprocess), ("classifier", classifier)])



def evaluate(model: Pipeline, features: pd.DataFrame, label: pd.Series) -> dict[str, float]:
    """Score the model on data it has never seen."""
    predicted = model.predict(features)
    probability = model.predict_proba(features)[:, 1]
    return {
        "accuracy": round(accuracy_score(label, predicted), 4),
        "precision": round(precision_score(label, predicted), 4),
        "recall": round(recall_score(label, predicted), 4),
        "f1": round(f1_score(label, predicted), 4),
        "roc_auc": round(roc_auc_score(label, probability), 4),
    }


def train_and_save() -> dict:
    """Train on 80%, evaluate on 20%, save the model and its metrics."""
    numeric = load_selected_numeric()
    features, label = split_features_and_label(load_gold())
    train_features, test_features, train_label, test_label = split_train_test(features, label)

    model = build_model(numeric)
    model.fit(train_features, train_label)
    metrics = evaluate(model, test_features, test_label)

    now = datetime.now(timezone.utc)
    model_version = now.strftime("v%Y%m%d-%H%M%S")
    report = {
        "model_version": model_version,
        "trained_at": now.isoformat(),
        "features_used": CATEGORICAL + numeric,
        "train_rows": len(train_features),
        "test_rows": len(test_features),
        "metrics": metrics,
    }
    MODEL_PATH.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump({"model": model, "model_version": model_version}, MODEL_PATH)
    METRICS_PATH.write_text(json.dumps(report, indent=2))
    return report


if __name__ == "__main__":
    print(json.dumps(train_and_save(), indent=2))