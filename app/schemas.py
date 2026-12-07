"""Request and response shapes for the churn API."""

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class CustomerFeatures(BaseModel):
    """The 12 model inputs for one customer. Nothing else is allowed (not even churned)."""

    model_config = ConfigDict(extra="forbid")

    region: Literal["Cairo", "Alex", "Delta", "UpperEgypt"]
    plan_type: Literal["Basic", "Plus", "Premium"]
    contract_type: Literal["Monthly", "Annual"]
    age: int = Field(ge=18, le=100)
    tenure_months: int = Field(ge=0)
    monthly_fee: float = Field(ge=0)
    autopay: Literal[0, 1]
    avg_daily_minutes: float = Field(ge=0)
    avg_daily_data_gb: float = Field(ge=0)
    support_calls_30d: int = Field(ge=0)
    late_payments_30d: int = Field(ge=0)
    days_since_last_activity: int = Field(ge=0, le=30)


class PredictionResponse(BaseModel):
    """What POST /predict returns."""

    prediction: int
    churn_probability: float
    risk_level: str


class StoredPrediction(BaseModel):
    """One row of serving.predictions."""

    customer_id: int
    churn_probability: float
    risk_level: str
    model_version: str
    updated_at: datetime
