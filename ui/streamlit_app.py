"""Streamlit screen for the churn platform. It only talks to the API."""

import os

import requests
import streamlit as st

API_URL = os.getenv("API_URL", "http://localhost:8000")


def call_api(path: str, params: dict | None = None):
    """GET an API endpoint and return its JSON. Return None if it fails."""
    try:
        response = requests.get(f"{API_URL}{path}", params=params, timeout=10)
    except requests.RequestException:
        st.error(f"Can't reach the API at {API_URL}. Is it running?")
        return None
    if response.status_code != 200:
        st.warning(response.json().get("detail", f"API error {response.status_code}"))
        return None
    return response.json()


st.set_page_config(page_title="Telco Churn", layout="wide")
st.title("Telco customer churn risk")

summary = call_api("/analytics/summary")
if summary:
    counts = {row["risk_level"]: row["customers"] for row in summary["by_risk_level"]}
    total, high, medium, low = st.columns(4)
    total.metric("Customers scored", f"{summary['total_customers']:,}")
    high.metric("High risk", f"{counts.get('High', 0):,}")
    medium.metric("Medium risk", f"{counts.get('Medium', 0):,}")
    low.metric("Low risk", f"{counts.get('Low', 0):,}")
    st.caption(f"Last updated: {summary['last_updated']}")

st.header("Customer lookup")
st.write("Fresh churn risk for one customer, including today's live events.")

RISK_BOX = {"High": st.error, "Medium": st.warning, "Low": st.success}

customer_id = st.number_input("Customer ID", min_value=1, step=1, value=1024)
if st.button("Check risk"):
    risk = call_api(f"/customers/{int(customer_id)}/risk")
    if risk:
        show_box = RISK_BOX[risk["risk_level"]]
        show_box(f"{risk['risk_level']} risk: {risk['churn_probability']:.0%} chance of churn")
        st.caption(f"Model {risk['model_version']}, computed at {risk['updated_at']}")

st.header("Recently updated scores")
limit = st.slider("How many rows", min_value=5, max_value=100, value=20, step=5)
recent = call_api("/predictions/recent", params={"limit": limit})
if recent:
    st.dataframe(recent, hide_index=True)


st.header("What if? Try a customer")
st.write("Enter the 12 features of an imaginary customer and see the predicted risk.")

with st.form("what_if"):
    left, middle, right = st.columns(3)
    region = left.selectbox("Region", ["Cairo", "Alex", "Delta", "UpperEgypt"])
    plan_type = left.selectbox("Plan", ["Basic", "Plus", "Premium"])
    contract_type = left.selectbox("Contract", ["Monthly", "Annual"])
    autopay = left.selectbox("Autopay", [0, 1], format_func=lambda value: "Yes" if value else "No")
    age = middle.number_input("Age", 18, 100, 35)
    tenure_months = middle.number_input("Tenure (months)", 0, 120, 12)
    monthly_fee = middle.number_input("Monthly fee", 0.0, 1000.0, 250.0)
    days_since_last_activity = middle.number_input("Days since last activity", 0, 30, 1)
    avg_daily_minutes = right.number_input("Avg daily minutes", 0.0, 500.0, 60.0)
    avg_daily_data_gb = right.number_input("Avg daily data (GB)", 0.0, 20.0, 1.0)
    support_calls_30d = right.number_input("Support calls (30 days)", 0, 100, 0)
    late_payments_30d = right.number_input("Late payments (30 days)", 0, 100, 0)
    submitted = st.form_submit_button("Predict")

if submitted:
    customer = {
        "region": region,
        "plan_type": plan_type,
        "contract_type": contract_type,
        "age": age,
        "tenure_months": tenure_months,
        "monthly_fee": monthly_fee,
        "autopay": autopay,
        "avg_daily_minutes": avg_daily_minutes,
        "avg_daily_data_gb": avg_daily_data_gb,
        "support_calls_30d": support_calls_30d,
        "late_payments_30d": late_payments_30d,
        "days_since_last_activity": days_since_last_activity,
    }
    try:
        response = requests.post(f"{API_URL}/predict", json=customer, timeout=10)
    except requests.RequestException:
        st.error(f"Can't reach the API at {API_URL}. Is it running?")
    else:
        if response.status_code == 200:
            result = response.json()
            show_box = RISK_BOX[result["risk_level"]]
            show_box(
                f"{result['risk_level']} risk: {result['churn_probability']:.0%} chance of churn"
            )
        else:
            st.warning(f"The API rejected the input: {response.text}")
