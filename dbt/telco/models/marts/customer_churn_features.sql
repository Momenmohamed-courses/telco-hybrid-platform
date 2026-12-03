-- Gold: one row per customer with the model features, as of the latest activity date.
with

customers as (
    select * from {{ ref('stg_customers') }}
),

activity as (
    select * from {{ ref('stg_daily_activity') }}
),

snapshot as (
    select max(activity_date) as snapshot_date from activity
),

window_activity as (
    select activity.*
    from activity
    cross join snapshot
    where activity.activity_date > snapshot.snapshot_date - 30
),

days_in_window as (
    select count(distinct activity_date) as day_count from window_activity
),

activity_per_customer as (
    select
        customer_id,
        sum(usage_minutes) as total_minutes,
        sum(data_gb) as total_data_gb,
        sum(support_call) as support_calls_30d,
        sum(late_payment) as late_payments_30d,
        max(activity_date) as last_activity_date
    from window_activity
    group by customer_id
)

select
    customers.customer_id,
    snapshot.snapshot_date,
    customers.region,
    customers.plan_type,
    customers.contract_type,
    customers.age,
    customers.tenure_months,
    customers.monthly_fee,
    customers.autopay,
    coalesce(per_customer.total_minutes, 0) / days.day_count as avg_daily_minutes,
    coalesce(per_customer.total_data_gb, 0) / days.day_count as avg_daily_data_gb,
    coalesce(per_customer.support_calls_30d, 0) as support_calls_30d,
    coalesce(per_customer.late_payments_30d, 0) as late_payments_30d,
    coalesce(snapshot.snapshot_date - per_customer.last_activity_date, 30) as days_since_last_activity,
    customers.churned
from customers
cross join snapshot
cross join days_in_window as days
left join activity_per_customer as per_customer
    on per_customer.customer_id = customers.customer_id