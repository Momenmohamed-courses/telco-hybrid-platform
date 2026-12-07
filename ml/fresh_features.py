"""Fresh features: Gold plus live events since Gold was built. Shared by the worker and the API."""

import pandas as pd

from app.config import connect_db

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
