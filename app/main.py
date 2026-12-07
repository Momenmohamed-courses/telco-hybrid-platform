"""Churn API: on-demand predictions and stored scores."""

from ml.fresh_features import load_fresh_features
import pandas as pd
from fastapi import FastAPI, HTTPException
from datetime import datetime, timezone
from app.config import connect_db
from app.schemas import CustomerFeatures, PredictionResponse, StoredPrediction
from ml.model_service import load_model, predict
from fastapi import FastAPI, HTTPException, Query
app = FastAPI(title="Telco Churn API")


@app.get("/health")
def health() -> dict:
    """Say the API is alive, and which model it serves."""
    return {"status": "ok", "model_version": load_model()["model_version"]}


@app.post("/predict", response_model=PredictionResponse)
def predict_one(customer: CustomerFeatures) -> PredictionResponse:
    """Predict churn for one customer from the 12 features in the request."""
    features = pd.DataFrame([customer.model_dump()])
    result = predict(features).iloc[0]
    return PredictionResponse(
        prediction=int(result["prediction"]),
        churn_probability=float(result["churn_probability"]),
        risk_level=result["risk_level"],
    )



def fetch_rows(sql: str, params: tuple) -> list[dict]:
    """Run a SELECT and return each row as a dictionary (column name -> value)."""
    connection = connect_db()
    try:
        with connection.cursor() as cursor:
            cursor.execute(sql, params)
            column_names = [column.name for column in cursor.description]
            return [dict(zip(column_names, row)) for row in cursor.fetchall()]
    finally:
        connection.close()


@app.get("/predictions/recent", response_model=list[StoredPrediction])
def recent_predictions(limit: int = Query(default=20, ge=1, le=500)) -> list[dict]:
    """The most recently updated stored scores (path A: read serving.predictions)."""
    return fetch_rows(
        "SELECT customer_id, churn_probability, risk_level, model_version, updated_at "
        "FROM serving.predictions ORDER BY updated_at DESC LIMIT %s",
        (limit,),
    )



@app.get("/customers/{customer_id}/risk", response_model=StoredPrediction)
def customer_risk(customer_id: int) -> StoredPrediction:
    """One customer's churn risk, computed fresh from Gold + live events (path B)."""
    features = load_fresh_features([customer_id])
    if features.empty:
        raise HTTPException(status_code=404, detail=f"Customer {customer_id} not found")
    result = predict(features).iloc[0]
    return StoredPrediction(
        customer_id=customer_id,
        churn_probability=float(result["churn_probability"]),
        risk_level=result["risk_level"],
        model_version=result["model_version"],
        updated_at=datetime.now(timezone.utc),
    )


@app.get("/analytics/summary")
def analytics_summary() -> dict:
    """How many customers are in each risk level, from the stored scores."""
    totals = fetch_rows(
        "SELECT COUNT(*) AS total_customers, MAX(updated_at) AS last_updated "
        "FROM serving.predictions",
        (),
    )[0]
    by_risk_level = fetch_rows(
        "SELECT risk_level, COUNT(*) AS customers "
        "FROM serving.predictions GROUP BY risk_level ORDER BY risk_level",
        (),
    )
    return {
        "total_customers": totals["total_customers"],
        "last_updated": totals["last_updated"],
        "by_risk_level": by_risk_level,
    }