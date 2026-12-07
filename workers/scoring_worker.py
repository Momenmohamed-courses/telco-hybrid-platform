"""Scoring worker: combine Gold with recent live events, score with the model, store results."""

FRESH_FEATURES_SQL = """
with live as (
    select
        customer_id,
        sum(support_call) as live_support_calls,
        sum(late_payment) as live_late_payments
    from raw.live_events
    where created_at >= (select max(snapshot_date) + 1 from analytics.customer_churn_features)
    group by customer_id
)

select
    gold.customer_id,
    gold.region,
    gold.plan_type,
    gold.contract_type,
    gold.age,
    gold.tenure_months,
    gold.monthly_fee,
    gold.autopay,
    gold.avg_daily_minutes,
    gold.avg_daily_data_gb,
    gold.support_calls_30d + coalesce(live.live_support_calls, 0) as support_calls_30d,
    gold.late_payments_30d + coalesce(live.live_late_payments, 0) as late_payments_30d,
    case when live.customer_id is null then gold.days_since_last_activity else 0 end
        as days_since_last_activity
from analytics.customer_churn_features as gold
left join live on live.customer_id = gold.customer_id
"""

from datetime import datetime, timezone

import pandas as pd
from psycopg2.extras import execute_values

from app.config import connect_db
from ml.model_service import predict

import argparse
import time


def load_fresh_features(customer_ids: list[int] | None = None) -> pd.DataFrame:
    """Return customer_id + the 12 fresh features. All customers, or only the ones given."""
    sql = FRESH_FEATURES_SQL
    params = None
    if customer_ids is not None:
        sql += " where gold.customer_id = any(%s)"
        params = (customer_ids,)

    connection = connect_db()
    try:
        with connection.cursor() as cursor:
            cursor.execute(sql, params)
            column_names = [column.name for column in cursor.description]
            rows = cursor.fetchall()
    finally:
        connection.close()
    return pd.DataFrame(rows, columns=column_names)



CREATE_PREDICTIONS_SQL = """
CREATE TABLE IF NOT EXISTS serving.predictions (
    customer_id       INTEGER PRIMARY KEY,
    churn_probability DOUBLE PRECISION,
    risk_level        TEXT,
    model_version     TEXT,
    updated_at        TIMESTAMPTZ
);
"""

UPSERT_PREDICTIONS_SQL = """
INSERT INTO serving.predictions
    (customer_id, churn_probability, risk_level, model_version, updated_at)
VALUES %s
ON CONFLICT (customer_id) DO UPDATE SET
    churn_probability = EXCLUDED.churn_probability,
    risk_level = EXCLUDED.risk_level,
    model_version = EXCLUDED.model_version,
    updated_at = EXCLUDED.updated_at
"""



def save_predictions(customer_ids: pd.Series, predictions: pd.DataFrame) -> None:
    """Create the table if needed, then upsert one row per customer."""
    updated_at = datetime.now(timezone.utc)
    model_version = predictions["model_version"].iloc[0]

    rows = []
    for customer_id, probability, risk in zip(
        customer_ids, predictions["churn_probability"], predictions["risk_level"]
    ):
        rows.append((int(customer_id), float(probability), risk, model_version, updated_at))

    connection = connect_db()
    with connection, connection.cursor() as cursor:
        cursor.execute(CREATE_PREDICTIONS_SQL)
        execute_values(cursor, UPSERT_PREDICTIONS_SQL, rows, page_size=5000)
    connection.close()



def score_customers(customer_ids: list[int] | None = None) -> int:
    """Score customers with fresh features and store the results. Return how many were scored."""
    features = load_fresh_features(customer_ids)
    if features.empty:
        return 0
    predictions = predict(features)
    save_predictions(features["customer_id"], predictions)
    return len(features)



NEW_EVENTS_SQL = """
select distinct customer_id
from raw.live_events
where processed_at > %s
"""


def customers_with_new_events(since: datetime) -> list[int]:
    """Return the IDs of customers whose live events were stored after `since`."""
    connection = connect_db()
    try:
        with connection.cursor() as cursor:
            cursor.execute(NEW_EVENTS_SQL, (since,))
            return [row[0] for row in cursor.fetchall()]
    finally:
        connection.close()



def run_loop(pause_seconds: float) -> None:
    """Forever: every pause_seconds, re-score customers who had new live events."""
    last_check = datetime.now(timezone.utc)
    print(f"scoring worker started, checking every {pause_seconds:.0f} seconds")
    while True:
        time.sleep(pause_seconds)
        check_time = datetime.now(timezone.utc)
        customer_ids = customers_with_new_events(since=last_check)
        last_check = check_time
        if customer_ids:
            scored = score_customers(customer_ids)
            print(f"re-scored {scored} customers with new live events")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Score customers into serving.predictions.")
    parser.add_argument("--all", action="store_true", help="score every customer once, then stop")
    parser.add_argument("--pause", type=float, default=30, help="seconds between checks")
    args = parser.parse_args()
    if args.all:
        print(f"scored {score_customers():,} customers")
    else:
        run_loop(args.pause)        