"""API tests that need no database: health and on-demand predictions."""

from fastapi.testclient import TestClient

from app.main import app

client = TestClient(app)

Valid_CUSTOMER = {
    "region": "Cairo",
    "plan_type": "Basic",
    "contract_type": "Monthly",
    "age": 30,
    "tenure_months": 2,
    "monthly_fee": 150.0,
    "autopay": 0,
    "avg_daily_minutes": 20.0,
    "avg_daily_data_gb": 0.5,
    "support_calls_30d": 3,
    "late_payments_30d": 4,
    "days_since_last_activity": 2,
}


def test_health_reports_model_version():
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json()["status"] == "ok"
    assert response.json()["model_version"].startswith("v")


def test_predict_returns_probability_and_risk():
    response = client.post("/predict", json=Valid_CUSTOMER)
    assert response.status_code == 200
    body = response.json()
    assert body["prediction"] in (0, 1)
    assert 0 <= body["churn_probability"] <= 1
    assert body["risk_level"] in ("Low", "Medium", "High")


def test_predict_rejects_churned():
    response = client.post("/predict", json={**Valid_CUSTOMER, "churned": 1})
    assert response.status_code == 422


def test_predict_rejects_unknown_region():
    response = client.post("/predict", json={**Valid_CUSTOMER, "region": "Paris"})
    assert response.status_code == 422
