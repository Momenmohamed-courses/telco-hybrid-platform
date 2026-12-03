-- One row per activity event, as loaded by the batch pipeline.
select
    event_id,
    customer_id,
    activity_date,
    usage_minutes,
    data_gb,
    support_call,
    late_payment
from {{ source('raw', 'daily_activity') }}