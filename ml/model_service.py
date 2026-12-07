"""Load the saved churn model once, and turn customer features into a churn risk."""

from functools import lru_cache

import joblib
import pandas as pd

from app.config import FEATURES, MODEL_PATH

MEDIUM_RISK_FROM = 0.30
HIGH_RISK_FROM = 0.70


def risk_level(probability: float) -> str:
    """Turn a churn probability into Low, Medium or High."""
    if probability >= HIGH_RISK_FROM:
        return "High"
    if probability >= MEDIUM_RISK_FROM:
        return "Medium"
    return "Low"


@lru_cache(maxsize=1)
def load_model() -> dict:
    """Load the model file once. Later calls reuse the same loaded model."""
    return joblib.load(MODEL_PATH)


def predict(customers: pd.DataFrame) -> pd.DataFrame:
    """Return prediction, churn probability, risk level and model version for each row."""
    bundle = load_model()
    probabilities = bundle["model"].predict_proba(customers[FEATURES])[:, 1]
    return pd.DataFrame(
        {
            "prediction": (probabilities >= 0.5).astype(int),
            "churn_probability": probabilities.round(4),
            "risk_level": [risk_level(p) for p in probabilities],
            "model_version": bundle["model_version"],
        },
        index=customers.index,
    )
